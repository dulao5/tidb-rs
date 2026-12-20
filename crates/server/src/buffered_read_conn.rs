//! go-file: pkg/server/internal/util/buffered_read_conn.go
//!
//! Buffered async connection wrapper with split read/write halves, Go-compatible looping
//! `Peek(n)` up to the 16 KiB buffer capacity, and a synchronous, non-blocking liveness
//! probe for `SqlKiller::is_connection_alive`.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use tidb_memory::sqlkiller::AliveFn;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::sync::Mutex;

use crate::proxy_protocol::ProxyAddrSlot;

/// DefaultReaderSize is the default size of the read buffer (16 KiB).
pub const DEFAULT_READER_SIZE: usize = 16 * 1024;

/// Type-erased async read half owned by [`BufferedReadConn`].
pub type DynRead = Box<dyn AsyncRead + Send + Unpin>;
/// Type-erased async write half owned by [`BufferedReadConn`] until handed to [`crate::packetio::PacketIO`].
pub type DynWrite = Box<dyn AsyncWrite + Send + Unpin>;

/// Internal fixed-capacity buffered reader supporting Go `bufio.Reader.Peek(n)` semantics
/// (looping reads until `n` bytes are buffered or EOF) and non-blocking `poll_read` liveness.
pub(crate) struct InnerBufReader {
    inner: DynRead,
    buf: Vec<u8>,
    pos: usize,
    filled: usize,
}

impl InnerBufReader {
    // glue: fixed-capacity buffered reader constructor
    fn new(inner: DynRead, cap: usize) -> Self {
        Self {
            inner,
            buf: vec![0u8; cap],
            pos: 0,
            filled: 0,
        }
    }

    // glue: unread buffered bytes slice
    fn buffer(&self) -> &[u8] {
        &self.buf[self.pos..self.filled]
    }

    // glue: advance buffered read cursor
    fn consume(&mut self, amt: usize) {
        self.pos += amt;
        if self.pos >= self.filled {
            self.pos = 0;
            self.filled = 0;
        }
    }

    // glue: shift unread buffered bytes to offset 0 to reclaim tail space for Peek(n)
    fn compact(&mut self) {
        if self.pos > 0 {
            self.buf.copy_within(self.pos..self.filled, 0);
            self.filled -= self.pos;
            self.pos = 0;
        }
    }

    // glue: buffered async read
    async fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let avail = self.filled - self.pos;
        if avail > 0 {
            let n = avail.min(out.len());
            out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
            self.consume(n);
            return Ok(n);
        }
        if out.len() >= self.buf.len() {
            return self.inner.read(out).await;
        }
        self.pos = 0;
        self.filled = self.inner.read(&mut self.buf).await?;
        let n = self.filled.min(out.len());
        out[..n].copy_from_slice(&self.buf[..n]);
        self.consume(n);
        Ok(n)
    }

    // glue: Go bufio.Reader.Peek(n) — loops until at least n bytes are buffered or EOF
    async fn peek(&mut self, n: usize) -> io::Result<Vec<u8>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        if n > self.buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bufio: buffer full",
            ));
        }
        while self.filled - self.pos < n {
            self.compact();
            let got = self.inner.read(&mut self.buf[self.filled..]).await?;
            if got == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
            }
            self.filled += got;
        }
        Ok(self.buf[self.pos..self.pos + n].to_vec())
    }

    // glue: non-blocking liveness probe preserving any newly read bytes in the buffer
    fn poll_is_alive(&mut self) -> i32 {
        if self.pos < self.filled {
            return 1;
        }
        self.pos = 0;
        self.filled = 0;
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut read_buf = ReadBuf::new(&mut self.buf);
        match Pin::new(&mut self.inner).poll_read(&mut cx, &mut read_buf) {
            Poll::Pending => 1,
            Poll::Ready(Err(_)) => 0,
            Poll::Ready(Ok(())) => {
                let n = read_buf.filled().len();
                if n == 0 {
                    0
                } else {
                    self.filled = n;
                    1
                }
            }
        }
    }

    // glue: extract remaining unread bytes and underlying DynRead for TLS rewind
    fn into_parts(self) -> (Vec<u8>, DynRead) {
        let buffered = self.buf[self.pos..self.filled].to_vec();
        (buffered, self.inner)
    }
}

/// A buffered async connection wrapper supporting split read/write halves,
/// non-blocking liveness checks, and TLS handshake buffer extraction.
pub struct BufferedReadConn {
    reader: Arc<Mutex<InnerBufReader>>,
    writer: parking_lot::Mutex<Option<DynWrite>>,
    addr_slot: Arc<ProxyAddrSlot>,
    is_unix_socket: bool,
    socket_cred_uid: Option<u32>,
}

impl BufferedReadConn {
    /// Creates a buffered connection wrapper from any async bidirectional stream.
    // go: NewBufferedReadConn L1
    pub fn new<S>(conn: S) -> Arc<Self>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        Self::new_with_addr(conn, String::new())
    }

    /// Creates a buffered connection wrapper with an explicit remote address string.
    // glue: constructor preserving peer address for logging and String()
    pub fn new_with_addr<S>(conn: S, remote_addr: impl Into<String>) -> Arc<Self>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        Self::new_with_addrs(conn, remote_addr, "127.0.0.1:4000")
    }

    /// Creates a buffered connection wrapper with explicit remote and local address strings.
    // glue: constructor preserving remote and local addresses for PeerHost
    pub fn new_with_addrs<S>(
        conn: S,
        remote_addr: impl Into<String>,
        local_addr: impl Into<String>,
    ) -> Arc<Self>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (r, w) = tokio::io::split(conn);
        Self::from_split_full(
            Box::new(r),
            Box::new(w),
            remote_addr,
            local_addr,
            false,
            None,
        )
    }

    /// Creates a buffered connection wrapper from pre-split read and write halves
    /// (for example `TcpStream::into_split` with zero read/write lock contention).
    // glue: split-half constructor
    pub fn from_split(
        reader: DynRead,
        writer: DynWrite,
        remote_addr: impl Into<String>,
    ) -> Arc<Self> {
        Self::from_split_full(reader, writer, remote_addr, "127.0.0.1:4000", false, None)
    }

    /// Creates a buffered connection wrapper from pre-split halves with full address and
    /// Unix socket metadata.
    // glue: full split-half constructor preserving local_addr and SO_PEERCRED uid
    pub fn from_split_full(
        reader: DynRead,
        writer: DynWrite,
        remote_addr: impl Into<String>,
        local_addr: impl Into<String>,
        is_unix_socket: bool,
        socket_cred_uid: Option<u32>,
    ) -> Arc<Self> {
        Self::from_split_with_addr_slot(
            reader,
            writer,
            ProxyAddrSlot::new(remote_addr, local_addr),
            is_unix_socket,
            socket_cred_uid,
        )
    }

    /// Creates a buffered connection wrapper from pre-split halves sharing a dynamic
    /// [`ProxyAddrSlot`] (updated lazily on first read when PROXY protocol is active).
    // glue: split-half constructor with shared ProxyAddrSlot
    pub fn from_split_with_addr_slot(
        reader: DynRead,
        writer: DynWrite,
        addr_slot: Arc<ProxyAddrSlot>,
        is_unix_socket: bool,
        socket_cred_uid: Option<u32>,
    ) -> Arc<Self> {
        Arc::new(Self {
            reader: Arc::new(Mutex::new(InnerBufReader::new(reader, DEFAULT_READER_SIZE))),
            writer: parking_lot::Mutex::new(Some(writer)),
            addr_slot,
            is_unix_socket,
            socket_cred_uid,
        })
    }

    /// Creates a buffered connection wrapper from a Tokio TCP stream using true OS split halves.
    // glue: TcpStream constructor with peer and local addresses
    pub fn from_tcp(stream: tokio::net::TcpStream) -> Arc<Self> {
        let remote = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        let local = stream
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        let (r, w) = stream.into_split();
        Self::from_split_full(Box::new(r), Box::new(w), remote, local, false, None)
    }

    /// Creates a buffered connection wrapper from a Tokio Unix domain socket stream, reading
    /// peer credentials (`SO_PEERCRED` `uid`) for `auth_socket`.
    // glue: UnixStream constructor reading peer_cred().uid()
    pub fn from_unix(stream: tokio::net::UnixStream) -> Arc<Self> {
        let uid = stream.peer_cred().ok().map(|cred| cred.uid());
        let local = stream
            .local_addr()
            .ok()
            .and_then(|a| a.as_pathname().map(|p| p.to_string_lossy().into_owned()))
            .unwrap_or_default();
        let (r, w) = stream.into_split();
        Self::from_split_full(Box::new(r), Box::new(w), String::new(), local, true, uid)
    }

    /// Returns the remote peer address string (empty if unavailable).
    // glue: remote address accessor for clientConn.String()
    pub fn remote_addr(&self) -> String {
        self.addr_slot.remote_addr()
    }

    /// Returns the local socket address string (empty if unavailable).
    // glue: local address accessor for clientConn.PeerHost()
    pub fn local_addr(&self) -> String {
        self.addr_slot.local_addr()
    }

    /// Returns the shared [`ProxyAddrSlot`] backing `remote_addr` and `local_addr`.
    // glue: shared ProxyAddrSlot accessor for TLS upgrade preservation
    pub fn addr_slot(&self) -> Arc<ProxyAddrSlot> {
        Arc::clone(&self.addr_slot)
    }

    /// Returns whether this connection arrived over a Unix domain socket.
    // glue: Unix socket flag accessor
    pub fn is_unix_socket(&self) -> bool {
        self.is_unix_socket
    }

    /// Returns the `SO_PEERCRED` peer UID on Unix domain sockets, if available.
    // glue: Unix socket peer UID accessor
    pub fn socket_cred_uid(&self) -> Option<u32> {
        self.socket_cred_uid
    }

    /// Takes ownership of the write half (consumed once when attaching a `PacketIO`).
    // glue: hands the write half to PacketIO::set_buffered_read_conn
    pub(crate) fn take_writer(&self) -> Option<DynWrite> {
        self.writer.lock().take()
    }

    /// Restores a write half back into this connection (used before `into_parts` / TLS rewind).
    // glue: returns the write half from PacketIO before TLS upgrade
    pub(crate) fn put_writer(&self, writer: DynWrite) {
        *self.writer.lock() = Some(writer);
    }

    /// Reads data from the buffered connection.
    // go: BufferedReadConn.Read L1
    pub async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        let mut guard = self.reader.lock().await;
        guard.read(buf).await
    }

    /// Synchronous fast path copying `out.len()` already-buffered bytes without async locking
    /// or timer registration; returns `false` if locked or fewer than `out.len()` bytes are buffered.
    // glue: synchronous fast path copying already-buffered bytes without async lock or timer
    pub(crate) fn try_read_buffered_exact(&self, out: &mut [u8]) -> bool {
        if out.is_empty() {
            return true;
        }
        let Ok(mut guard) = self.reader.try_lock() else {
            return false;
        };
        if guard.filled - guard.pos < out.len() {
            return false;
        }
        out.copy_from_slice(&guard.buf[guard.pos..guard.pos + out.len()]);
        guard.consume(out.len());
        true
    }

    /// Reads exactly `buf.len()` bytes matching Go `io.ReadFull`:
    /// - `Ok(true)` if all `buf.len()` bytes were read,
    /// - `Ok(false)` on EOF with **0 bytes** read (Go `io.EOF`),
    /// - `Err(UnexpectedEof)` on EOF after `0 < n < buf.len()` bytes (Go `io.ErrUnexpectedEOF`).
    // glue: Go io.ReadFull helper distinguishing 0-byte EOF from partial UnexpectedEof
    pub(crate) async fn read_full_or_eof(&self, buf: &mut [u8]) -> io::Result<bool> {
        let mut guard = self.reader.lock().await;
        let mut offset = 0;
        while offset < buf.len() {
            let n = guard.read(&mut buf[offset..]).await?;
            if n == 0 {
                if offset == 0 {
                    return Ok(false);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF",
                ));
            }
            offset += n;
        }
        Ok(true)
    }

    /// Peeks `n` bytes from the buffered connection without consuming them, looping reads
    /// into the internal buffer until `n` bytes are available or EOF (matching Go `bufio.Peek`).
    // go: BufferedReadConn.Peek L1
    pub async fn peek(&self, n: usize) -> io::Result<Vec<u8>> {
        let mut guard = self.reader.lock().await;
        guard.peek(n).await
    }

    /// Detects whether the connection is still alive without blocking.
    ///
    /// - `< 0` (`-1`): unknown (reader lock is currently held by an active read).
    /// - `0`: not alive (EOF or read error).
    /// - `1`: still alive (buffered data available or socket would block / pending).
    // go: BufferedReadConn.IsAlive L2 (non-blocking poll_read with Waker::noop instead of 30us SetReadDeadline + Peek)
    pub fn is_alive(&self) -> i32 {
        let Ok(mut guard) = self.reader.try_lock() else {
            return -1;
        };
        guard.poll_is_alive()
    }

    /// Builds a synchronous [`AliveFn`] probe suitable for `SqlKiller.is_connection_alive`.
    ///
    /// Uses a `Weak<Self>` so persistent installation on `SqlKiller` neither extends the
    /// underlying socket lifetime nor blocks [`Self::into_parts`] during TLS upgrade
    /// (D16.1 Item 1, `rs-native-opt`). Matches Go `clientConn.isConnectionAlive`: treats
    /// unknown (`-1`) as alive (`!= 0`), and a dropped connection as closed (`false`).
    // glue: constructs Weak-backed SqlKiller AliveFn without extending socket lifetime
    pub fn is_alive_probe(self: &Arc<Self>) -> AliveFn {
        let weak = Arc::downgrade(self);
        Box::new(move || weak.upgrade().is_some_and(|conn| conn.is_alive() != 0))
    }

    /// Drains and returns any already-buffered unread bytes without touching the underlying stream.
    /// Used when upgrading a plain connection to TLS so buffered `ClientHello` bytes can be replayed.
    // glue: TLS upgrade buffer extraction
    pub async fn take_buffered(&self) -> Vec<u8> {
        let mut guard = self.reader.lock().await;
        let bytes = guard.buffer().to_vec();
        let len = bytes.len();
        guard.consume(len);
        bytes
    }

    /// Drops the stored write half (if held by this wrapper) so the underlying peer observes EOF.
    // glue: close connection helper for closeConn
    pub fn close(&self) -> io::Result<()> {
        let _ = self.writer.lock().take();
        Ok(())
    }

    /// Consumes this connection when exclusively owned, returning `(buffered_bytes, reader, writer)`.
    /// Used for TLS rewind when upgrading an active connection.
    // glue: TLS upgrade stream deconstruction
    pub fn into_parts(self: Arc<Self>) -> Result<(Vec<u8>, DynRead, Option<DynWrite>), Arc<Self>> {
        let inner = Arc::try_unwrap(self)?;
        let reader_mutex = match Arc::try_unwrap(inner.reader) {
            Ok(m) => m,
            Err(reader) => {
                return Err(Arc::new(Self {
                    reader,
                    writer: inner.writer,
                    addr_slot: inner.addr_slot,
                    is_unix_socket: inner.is_unix_socket,
                    socket_cred_uid: inner.socket_cred_uid,
                }));
            }
        };
        let (buffered, raw_reader) = reader_mutex.into_inner().into_parts();
        let raw_writer = inner.writer.into_inner();
        Ok((buffered, raw_reader, raw_writer))
    }

    /// Exposes the internal reader mutex for tests verifying contention (`is_alive() == -1`).
    // glue: reader mutex accessor for testing try_lock contention
    #[cfg(test)]
    pub(crate) fn reader_mutex(&self) -> &Arc<Mutex<InnerBufReader>> {
        &self.reader
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn read_peek_and_is_alive_states() {
        let (server, mut client) = tokio::io::duplex(4096);
        let conn = BufferedReadConn::new_with_addr(server, "127.0.0.1:4000");
        assert_eq!(conn.remote_addr(), "127.0.0.1:4000");

        // Open idle stream -> Poll::Pending -> alive (1).
        assert_eq!(conn.is_alive(), 1);
        let probe = conn.is_alive_probe();
        assert!(probe());

        // Reader lock held -> try_lock fails -> unknown (-1), probe still treats != 0 as alive.
        {
            let _held = conn.reader_mutex().lock().await;
            assert_eq!(conn.is_alive(), -1);
            assert!(probe());
        }

        // Client writes data -> peek reads without consuming -> is_alive sees buffered data (1).
        client.write_all(b"hello world").await.unwrap();
        let peeked = conn.peek(5).await.unwrap();
        assert_eq!(peeked, b"hello");
        assert_eq!(conn.is_alive(), 1);

        let mut buf = [0u8; 5];
        let n = conn.read(&mut buf).await.unwrap();
        assert_eq!(n, 5);
        assert_eq!(&buf, b"hello");

        // take_buffered extracts remaining buffered bytes (" world") for TLS rewind.
        let rest = conn.take_buffered().await;
        assert_eq!(rest, b" world");

        // Peer closes -> EOF -> is_alive returns 0, probe returns false.
        drop(client);
        assert_eq!(conn.is_alive(), 0);
        assert!(!probe());

        // Drop probe so Arc has refcount 1 and verify into_parts succeeds.
        drop(probe);
        let (buffered, _r, w) = conn.into_parts().ok().expect("exclusive Arc unwinds");
        assert!(buffered.is_empty());
        assert!(w.is_some());
    }

    #[tokio::test]
    async fn peek_loops_across_fragmented_segments_and_rejects_oversized_request() {
        let (server, mut client) = tokio::io::duplex(4096);
        let conn = BufferedReadConn::new(server);

        // First fragment has only 2 bytes, second fragment arrives asynchronously with 4 more.
        client.write_all(b"ab").await.unwrap();
        // Prime the buffer with the first 2 bytes via peek(2).
        assert_eq!(conn.peek(2).await.unwrap(), b"ab");

        let writer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            client.write_all(b"cdef").await.unwrap();
            client
        });

        // Peek(6) must loop until all 6 bytes are buffered without losing "ab".
        assert_eq!(conn.peek(6).await.unwrap(), b"abcdef");
        let mut out = [0u8; 6];
        assert_eq!(conn.read(&mut out).await.unwrap(), 6);
        assert_eq!(&out, b"abcdef");

        // Requesting more than DEFAULT_READER_SIZE returns InvalidInput ("bufio: buffer full").
        let err = conn
            .peek(DEFAULT_READER_SIZE + 1)
            .await
            .expect_err("oversized peek must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let _client = writer.await.unwrap();
    }

    /// D16.1 PR-2 (Item 1): `is_alive_probe` holds only a `Weak<BufferedReadConn>` so
    /// persistent installation on `SqlKiller` neither bumps `Arc::strong_count` nor blocks
    /// `into_parts()` during TLS upgrade, and returns `false` once the connection drops.
    #[tokio::test]
    async fn d161_is_alive_probe_uses_weak_ref_allows_into_parts_and_detects_drop() {
        let (server, _client) = tokio::io::duplex(4096);
        let conn = BufferedReadConn::new(server);
        let probe = conn.is_alive_probe();
        assert_eq!(
            Arc::strong_count(&conn),
            1,
            "is_alive_probe must hold Weak, not Arc"
        );
        assert!(probe(), "open duplex connection must report alive");

        // `into_parts` succeeds even while `probe` is still alive (as during TLS upgrade).
        let (buffered, _r, w) = conn
            .into_parts()
            .ok()
            .expect("into_parts must succeed while Weak probe exists");
        assert!(buffered.is_empty());
        assert!(w.is_some());
        assert!(
            !probe(),
            "probe must report not alive after BufferedReadConn is consumed/dropped"
        );
    }
}
