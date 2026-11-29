//! go-file: pkg/server/internal/util/buffered_read_conn.go
//!
//! Buffered async connection wrapper with split read/write halves and a synchronous,
//! non-blocking liveness probe for `SqlKiller::is_connection_alive`.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use tidb_memory::sqlkiller::AliveFn;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, BufReader};
use tokio::sync::Mutex;

/// DefaultReaderSize is the default size of the read buffer (16 KiB).
pub const DEFAULT_READER_SIZE: usize = 16 * 1024;

/// Type-erased async read half owned by [`BufferedReadConn`].
pub type DynRead = Box<dyn AsyncRead + Send + Unpin>;
/// Type-erased async write half owned by [`BufferedReadConn`] until handed to [`crate::packetio::PacketIO`].
pub type DynWrite = Box<dyn AsyncWrite + Send + Unpin>;

/// A buffered async connection wrapper supporting split read/write halves,
/// non-blocking liveness checks, and TLS handshake buffer extraction.
pub struct BufferedReadConn {
    reader: Arc<Mutex<BufReader<DynRead>>>,
    writer: parking_lot::Mutex<Option<DynWrite>>,
    remote_addr: String,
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
        let (r, w) = tokio::io::split(conn);
        Self::from_split(Box::new(r), Box::new(w), remote_addr)
    }

    /// Creates a buffered connection wrapper from pre-split read and write halves
    /// (for example `TcpStream::into_split` with zero read/write lock contention).
    // glue: split-half constructor
    pub fn from_split(
        reader: DynRead,
        writer: DynWrite,
        remote_addr: impl Into<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            reader: Arc::new(Mutex::new(BufReader::with_capacity(
                DEFAULT_READER_SIZE,
                reader,
            ))),
            writer: parking_lot::Mutex::new(Some(writer)),
            remote_addr: remote_addr.into(),
        })
    }

    /// Creates a buffered connection wrapper from a Tokio TCP stream using true OS split halves.
    // glue: TcpStream constructor with peer address
    pub fn from_tcp(stream: tokio::net::TcpStream) -> Arc<Self> {
        let addr = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        let (r, w) = stream.into_split();
        Self::from_split(Box::new(r), Box::new(w), addr)
    }

    /// Returns the remote peer address string (empty if unavailable).
    // glue: remote address accessor for clientConn.String()
    pub fn remote_addr(&self) -> &str {
        &self.remote_addr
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

    /// Reads exactly `buf.len()` bytes from the buffered connection.
    ///
    /// Returns `Ok(true)` if all bytes were read, `Ok(false)` on clean EOF at byte 0,
    /// or `Err(UnexpectedEof)` if EOF occurs mid-read.
    // glue: exact-read helper distinguishing clean EOF (0 bytes) from UnexpectedEof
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

    /// Peeks `n` bytes from the buffered connection without consuming them.
    // go: BufferedReadConn.Peek L1
    pub async fn peek(&self, n: usize) -> io::Result<Vec<u8>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut guard = self.reader.lock().await;
        if guard.buffer().len() >= n {
            return Ok(guard.buffer()[..n].to_vec());
        }
        if guard.buffer().is_empty() {
            let filled = guard.fill_buf().await?;
            if filled.len() >= n {
                return Ok(filled[..n].to_vec());
            }
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
        }
        // Buffer already holds 1..n bytes; without shifting or consuming we cannot read more
        // from BufReader directly, so report EOF if fewer than n bytes are buffered.
        Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"))
    }

    /// Detects whether the connection is still alive without blocking.
    ///
    /// - `< 0` (`-1`): unknown (reader lock is currently held by an active read).
    /// - `0`: not alive (EOF or read error).
    /// - `1`: still alive (buffered data available or socket would block / pending).
    // go: BufferedReadConn.IsAlive L2 (non-blocking AsyncBufRead::poll_fill_buf with Waker::noop instead of 30us SetReadDeadline + Peek)
    pub fn is_alive(&self) -> i32 {
        let Ok(mut guard) = self.reader.try_lock() else {
            return -1;
        };
        if !guard.buffer().is_empty() {
            return 1;
        }
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match Pin::new(&mut *guard).poll_fill_buf(&mut cx) {
            Poll::Ready(Ok([])) => 0,
            Poll::Ready(Ok(_)) => 1,
            Poll::Ready(Err(_)) => 0,
            Poll::Pending => 1,
        }
    }

    /// Builds a synchronous [`AliveFn`] probe suitable for `SqlKiller.is_connection_alive`.
    ///
    /// Matches Go `clientConn.isConnectionAlive`: treats unknown (`-1`) as alive (`!= 0`).
    // glue: constructs SqlKiller AliveFn sharing only the reader handle
    pub fn is_alive_probe(self: &Arc<Self>) -> AliveFn {
        let conn = Arc::clone(self);
        Box::new(move || conn.is_alive() != 0)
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
                    remote_addr: inner.remote_addr,
                }));
            }
        };
        let buf_reader = reader_mutex.into_inner();
        let buffered = buf_reader.buffer().to_vec();
        let raw_reader = buf_reader.into_inner();
        let raw_writer = inner.writer.into_inner();
        Ok((buffered, raw_reader, raw_writer))
    }

    /// Exposes the internal reader mutex for tests verifying contention (`is_alive() == -1`).
    // glue: reader mutex accessor for testing try_lock contention
    #[cfg(test)]
    pub(crate) fn reader_mutex(&self) -> &Arc<Mutex<BufReader<DynRead>>> {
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
}
