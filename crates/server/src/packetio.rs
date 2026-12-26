//! go-file: pkg/server/internal/packetio.go
//!
//! MySQL wire packet reader/writer with 16 KiB write buffering, `0xffffff` multi-packet
//! splitting/reassembly, dynamic `max_allowed_packet` enforcement, per-packet read timeout,
//! `conn_shutdown` cancellation for `KILL CONNECTION`, and MySQL compressed protocol
//! (zlib / zstd 7-byte framing, `minCompressLength = 50`, `1 MiB` chunking, dual sequence).

use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::Poll;
use std::time::Duration;

use tidb_base::{Error, errors, go_args, mysql, terror};
use tidb_runtime::cancel::ChildToken;
use tidb_sessionctx::variable::tidb_defs::DefMaxAllowedPacket;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::time::{Instant, Sleep, sleep_until};

use crate::buffered_read_conn::{BufferedReadConn, DynWrite};
use crate::compress::{
    DEFAULT_ZSTD_LEVEL, compress_payload_async, decompress_payload_async, validate_algorithm,
};
use crate::err::{ErrInvalidSequence, ErrNetPacketTooLarge};

/// Default write buffer capacity (16 KiB), matching Go `defaultWriterSize`.
pub const DEFAULT_WRITER_SIZE: usize = 16 * 1024;
/// Maximum uncompressed chunk size per compressed packet (1 MiB), matching Go `maxCompressedSize`.
pub const MAX_COMPRESSED_SIZE: usize = 1_048_576;
/// Minimum payload length before compression is applied (50 bytes), matching Go `minCompressLength`.
pub const MIN_COMPRESS_LENGTH: usize = 50;

/// Sentinel error matching Go `io.EOF` (0 bytes read before EOF in `io.ReadFull`).
pub static ERR_EOF: LazyLock<Error> = LazyLock::new(|| errors::new("EOF"));

/// Sentinel error matching Go `io.ErrUnexpectedEOF` (partial read before EOF in `io.ReadFull`).
pub static ERR_UNEXPECTED_EOF: LazyLock<Error> = LazyLock::new(|| errors::new("unexpected EOF"));

/// Sentinel error matching Go `net.Error` timeout (`i/o timeout`).
///
/// Part 2c can wrap this sentinel with address-formatted `read tcp <local>-><remote>: i/o timeout`
/// for the `read packet timeout` log while [`is_timeout_error`] continues matching via
/// `ERR_IO_TIMEOUT.equal(err)`.
pub static ERR_IO_TIMEOUT: LazyLock<Error> = LazyLock::new(|| errors::new("i/o timeout"));

/// Helper for reading and writing MySQL protocol packets over a [`BufferedReadConn`].
pub struct PacketIO {
    buf_read_conn: Option<Arc<BufferedReadConn>>,
    buf_writer: Option<BufWriter<DynWrite>>,
    buf_writer_cap: usize,
    compressed_writer: Option<CompressedWriter>,
    compressed_reader: Option<CompressedReader>,
    read_timeout: Duration,
    read_timer: ReadTimer,
    /// Maximum allowed logical packet payload size in `read_packet`.
    max_allowed_packet: u64,
    /// Accumulated payload bytes across multi-packet fragments of the current `read_packet`.
    accumulated_length: u64,
    compression_algorithm: isize,
    zstd_level: i32,
    sequence: Arc<AtomicU8>,
    compressed_sequence: Arc<AtomicU8>,
    /// Per-connection shutdown token cancelled on `KILL CONNECTION` / `KillAllConnections`.
    /// Never cancelled on `KILL QUERY`, so result-set packet frames are never torn.
    conn_shutdown: Option<ChildToken>,
}

// glue: map std::io::Error into sentinel-preserving tidb_base::Error
fn io_err_to_tidb(err: io::Error) -> Error {
    match err.kind() {
        io::ErrorKind::TimedOut => ERR_IO_TIMEOUT.share(),
        io::ErrorKind::UnexpectedEof => ERR_UNEXPECTED_EOF.share(),
        _ => errors::new(err.to_string()),
    }
}

// glue: cancel an async I/O future on KILL CONNECTION without tearing KILL QUERY frames
async fn io_with_shutdown<T, F>(shutdown: Option<&ChildToken>, fut: F) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
{
    match shutdown {
        Some(tok) => tok
            .run(fut)
            .await
            .unwrap_or_else(|| Err(io::Error::new(io::ErrorKind::TimedOut, "i/o timeout"))),
        None => fut.await,
    }
}

/// The timer for the read timeout of a connection.
///
/// Go moves the deadline of the connection before each packet (`SetReadDeadline`). All timers of
/// a Tokio runtime are behind one lock, so this one stays as it is when a read ends in time, and
/// moves on only when it fires before the deadline of the read that waits then.
#[derive(Default)]
struct ReadTimer(Option<Pin<Box<Sleep>>>);

impl ReadTimer {
    // glue: apply optional read timeout (Duration::ZERO = wait forever) + conn_shutdown cancellation
    async fn run<T, F>(
        &mut self,
        timeout: Duration,
        shutdown: Option<&ChildToken>,
        fut: F,
    ) -> io::Result<T>
    where
        F: Future<Output = io::Result<T>>,
    {
        if timeout.is_zero() {
            return io_with_shutdown(shutdown, fut).await;
        }
        let deadline = Instant::now() + timeout;
        let mut fut = pin!(fut);
        let timed = poll_fn(|cx| {
            if let Poll::Ready(read) = fut.as_mut().poll(cx) {
                return Poll::Ready(read);
            }
            let timer = self
                .0
                .get_or_insert_with(|| Box::pin(sleep_until(deadline)));
            if timer.deadline() > deadline {
                timer.as_mut().reset(deadline);
            }
            while timer.as_mut().poll(cx).is_ready() {
                if Instant::now() >= deadline {
                    let err = io::Error::new(io::ErrorKind::TimedOut, "i/o timeout");
                    return Poll::Ready(Err(err));
                }
                timer.as_mut().reset(deadline);
            }
            Poll::Pending
        });
        io_with_shutdown(shutdown, timed).await
    }
}

/// Returns `true` when `err` is the [`ERR_EOF`] sentinel (Go `io.EOF`).
// glue: structured EOF error predicate
pub fn is_eof_error(err: &Error) -> bool {
    ERR_EOF.equal(err)
}

/// Returns `true` when `err` is the [`ERR_UNEXPECTED_EOF`] sentinel (Go `io.ErrUnexpectedEOF`).
// glue: structured unexpected-EOF error predicate
pub fn is_unexpected_eof_error(err: &Error) -> bool {
    ERR_UNEXPECTED_EOF.equal(err)
}

/// Returns `true` when `err` is (or wraps) the [`ERR_IO_TIMEOUT`] sentinel (`io::ErrorKind::TimedOut`).
// glue: structured timeout error predicate
pub fn is_timeout_error(err: &Error) -> bool {
    ERR_IO_TIMEOUT.equal(err)
}

impl PacketIO {
    /// Creates a new [`PacketIO`] bound to `buf_read_conn` with default `max_allowed_packet`.
    // go: NewPacketIO L1
    pub fn new(buf_read_conn: Arc<BufferedReadConn>) -> Self {
        let mut p = Self {
            buf_read_conn: None,
            buf_writer: None,
            buf_writer_cap: 0,
            compressed_writer: None,
            compressed_reader: None,
            read_timeout: Duration::ZERO,
            read_timer: ReadTimer::default(),
            max_allowed_packet: DefMaxAllowedPacket,
            accumulated_length: 0,
            compression_algorithm: mysql::CompressionNone,
            zstd_level: DEFAULT_ZSTD_LEVEL,
            sequence: Arc::new(AtomicU8::new(0)),
            compressed_sequence: Arc::new(AtomicU8::new(0)),
            conn_shutdown: None,
        };
        p.set_buffered_read_conn(buf_read_conn);
        p.set_max_allowed_packet(DefMaxAllowedPacket);
        p
    }

    /// Creates a [`PacketIO`] backed only by `buf_writer` (for unit tests).
    // go: NewPacketIOForTest L1
    pub fn new_for_test(buf_writer: BufWriter<DynWrite>) -> Self {
        let mut p = Self {
            buf_read_conn: None,
            buf_writer: None,
            buf_writer_cap: 0,
            compressed_writer: None,
            compressed_reader: None,
            read_timeout: Duration::ZERO,
            read_timer: ReadTimer::default(),
            max_allowed_packet: DefMaxAllowedPacket,
            accumulated_length: 0,
            compression_algorithm: mysql::CompressionNone,
            zstd_level: DEFAULT_ZSTD_LEVEL,
            sequence: Arc::new(AtomicU8::new(0)),
            compressed_sequence: Arc::new(AtomicU8::new(0)),
            conn_shutdown: None,
        };
        p.set_buf_writer(buf_writer);
        p
    }

    /// Sets the Zstandard compression level used when `CompressionZstd` is enabled.
    // go: PacketIO.SetZstdLevel L1
    pub fn set_zstd_level(&mut self, level: i32) {
        self.zstd_level = level;
        if let Some(cw) = self.compressed_writer.as_mut() {
            cw.zstd_level = level;
        }
        if let Some(cr) = self.compressed_reader.as_mut() {
            cr.zstd_level = level;
        }
    }

    /// Attaches a per-connection shutdown token cancelled on `KILL CONNECTION` / `KillAllConnections`.
    // glue: binds ConnControl::conn_shutdown to interrupt blocked network I/O
    pub fn set_conn_shutdown(&mut self, token: Option<ChildToken>) {
        self.conn_shutdown = token;
    }

    /// Returns the shared atomic sequence counter handle.
    // glue: accessor for shared sequence counter
    pub fn sequence_handle(&self) -> Arc<AtomicU8> {
        Arc::clone(&self.sequence)
    }

    /// Returns the current packet sequence number.
    // go: PacketIO.Sequence L1
    pub fn sequence(&self) -> u8 {
        self.sequence.load(Ordering::SeqCst)
    }

    /// Sets the current packet sequence number.
    // go: PacketIO.SetSequence L1
    pub fn set_sequence(&mut self, s: u8) {
        self.sequence.store(s, Ordering::SeqCst);
    }

    /// Sets the compressed packet sequence number.
    // go: PacketIO.SetCompressedSequence L1
    pub fn set_compressed_sequence(&mut self, s: u8) {
        self.compressed_sequence.store(s, Ordering::SeqCst);
    }

    /// Returns the current compressed packet sequence number.
    // glue: accessor for compressed sequence counter in tests
    pub fn compressed_sequence(&self) -> u8 {
        self.compressed_sequence.load(Ordering::SeqCst)
    }

    /// Returns the active compression algorithm (`CompressionNone`, `CompressionZlib`, `CompressionZstd`).
    // glue: accessor for active compression algorithm in tests
    pub fn compression_algorithm(&self) -> isize {
        self.compression_algorithm
    }

    /// Sets the underlying buffered writer.
    // go: PacketIO.SetBufWriter L1
    pub fn set_buf_writer(&mut self, buf_writer: BufWriter<DynWrite>) {
        self.buf_writer_cap = 0;
        self.buf_writer = Some(buf_writer);
    }

    /// Replaces the writer wrapped inside the 16 KiB buffered writer.
    // go: PacketIO.ResetBufWriter L1
    pub fn reset_buf_writer(&mut self, writer: DynWrite) {
        self.buf_writer_cap = DEFAULT_WRITER_SIZE;
        self.buf_writer = Some(BufWriter::with_capacity(DEFAULT_WRITER_SIZE, writer));
    }

    /// Enables or switches wire protocol compression on this [`PacketIO`].
    ///
    /// Flushes any remaining buffered uncompressed bytes before switching the write half
    /// into [`CompressedWriter`] and installing [`CompressedReader`].
    // go: PacketIO.SetCompressionAlgorithm L1
    pub async fn set_compression_algorithm(&mut self, ca: isize) {
        if let Some(bw) = self.buf_writer.as_mut() {
            let _ = bw.flush().await;
        }
        self.compression_algorithm = ca;

        let raw_writer = if let Some(bw) = self.buf_writer.take() {
            self.buf_writer_cap = 0;
            Some(bw.into_inner())
        } else {
            self.compressed_writer
                .take()
                .map(CompressedWriter::into_inner)
        };

        if ca == mysql::CompressionNone {
            if let Some(w) = raw_writer {
                self.buf_writer_cap = DEFAULT_WRITER_SIZE;
                self.buf_writer = Some(BufWriter::with_capacity(DEFAULT_WRITER_SIZE, w));
            }
            self.compressed_writer = None;
            self.compressed_reader = None;
            return;
        }

        if let Some(w) = raw_writer {
            let mut cw = new_compressed_writer(w, ca, Arc::clone(&self.compressed_sequence));
            cw.zstd_level = self.zstd_level;
            self.compressed_writer = Some(cw);
        }
        if let Some(conn) = self.buf_read_conn.as_ref() {
            let mut cr =
                new_compressed_reader(Arc::clone(conn), ca, Arc::clone(&self.compressed_sequence));
            cr.zstd_level = self.zstd_level;
            self.compressed_reader = Some(cr);
        }
    }

    /// Binds a new [`BufferedReadConn`] and resets the 16 KiB write buffer onto its write half,
    /// preserving the current packet sequence number.
    // go: PacketIO.SetBufferedReadConn L1
    pub fn set_buffered_read_conn(&mut self, buf_read_conn: Arc<BufferedReadConn>) {
        if let Some(writer) = buf_read_conn.take_writer() {
            self.buf_writer_cap = DEFAULT_WRITER_SIZE;
            self.buf_writer = Some(BufWriter::with_capacity(DEFAULT_WRITER_SIZE, writer));
        }
        self.buf_read_conn = Some(buf_read_conn);
    }

    /// Detaches the write half from the internal `BufWriter` (or `CompressedWriter`) and returns
    /// it back into the bound [`BufferedReadConn`], enabling TLS upgrade rewind.
    // glue: returns write half to BufferedReadConn before TLS upgrade
    pub fn detach_writer_to_conn(&mut self) {
        if let Some(conn) = &self.buf_read_conn {
            if let Some(bw) = self.buf_writer.take() {
                conn.put_writer(bw.into_inner());
            } else if let Some(cw) = self.compressed_writer.take() {
                conn.put_writer(cw.into_inner());
            }
        }
    }

    /// Detaches the write half back into the bound [`BufferedReadConn`] and releases this
    /// `PacketIO`'s `Arc` reference so the caller can unwrap the stream for TLS upgrade.
    // glue: releases PacketIO's Arc<BufferedReadConn> with writer restored for TLS upgrade
    pub fn take_conn_for_upgrade(&mut self) -> Option<Arc<BufferedReadConn>> {
        self.detach_writer_to_conn();
        self.compressed_reader = None;
        self.buf_read_conn.take()
    }

    /// Sets the per-packet read timeout (`Duration::ZERO` disables timeouts and waits indefinitely).
    // go: PacketIO.SetReadTimeout L1
    pub fn set_read_timeout(&mut self, timeout: Duration) {
        self.read_timeout = timeout;
    }

    // glue: io.ReadFull equivalent over CompressedReader distinguishing clean EOF vs unexpected EOF
    async fn read_compressed_full(
        &mut self,
        buf: &mut [u8],
        eof_is_unexpected: bool,
    ) -> Result<bool, Error> {
        let Some(cr) = self.compressed_reader.as_mut() else {
            return Err(errors::new("PacketIO has no compressedReader"));
        };
        let timeout = self.read_timeout;
        let shutdown = self.conn_shutdown.as_ref();
        let mut offset = 0usize;
        let mut empty_reads = 0usize;
        while offset < buf.len() {
            match cr.read(&mut buf[offset..], timeout, shutdown).await {
                Ok(0) => {
                    empty_reads += 1;
                    // go-gap: bounded DoS guard matching Go bufio.Reader maxConsecutiveEmptyReads=100; Go io.ReadFull keeps reading zero-length frames indefinitely
                    if empty_reads >= 100 {
                        return Err(errors::new("multiple Read calls return no data or error"));
                    }
                }
                Ok(n) => {
                    empty_reads = 0;
                    offset += n;
                }
                Err(err) if is_eof_error(&err) => {
                    if offset == 0 && !eof_is_unexpected {
                        return Ok(false);
                    }
                    return Err(ERR_UNEXPECTED_EOF.share());
                }
                Err(err) => return Err(err),
            }
        }
        Ok(true)
    }

    // go: PacketIO.readOnePacket L2 (uses async tokio timeout + conn_shutdown cancellation)
    async fn read_one_packet(&mut self) -> Result<Vec<u8>, Error> {
        let mut data = Vec::new();
        self.read_one_packet_into(&mut data, false).await?;
        Ok(data)
    }

    // glue: read one MySQL frame directly into caller buffer, skipping timer/select when already buffered
    async fn read_one_packet_into(
        &mut self,
        out: &mut Vec<u8>,
        append: bool,
    ) -> Result<usize, Error> {
        let mut header = [0u8; 4];
        if self.compression_algorithm == mysql::CompressionNone {
            if self
                .conn_shutdown
                .as_ref()
                .is_some_and(ChildToken::is_cancelled)
            {
                return Err(ERR_IO_TIMEOUT.share());
            }
            let Some(conn_ref) = self.buf_read_conn.as_ref() else {
                return Err(errors::new("PacketIO has no BufferedReadConn"));
            };
            if !conn_ref.try_read_buffered_exact(&mut header) {
                let conn = Arc::clone(conn_ref);
                let got_header = self
                    .read_timer
                    .run(
                        self.read_timeout,
                        self.conn_shutdown.as_ref(),
                        conn.read_full_or_eof(&mut header),
                    )
                    .await
                    .map_err(io_err_to_tidb)?;
                if !got_header {
                    return Err(ERR_EOF.share());
                }
            }
        } else {
            let got_header = self.read_compressed_full(&mut header, false).await?;
            if !got_header {
                return Err(ERR_EOF.share());
            }
        }

        let length = (u32::from(header[0])
            | (u32::from(header[1]) << 8)
            | (u32::from(header[2]) << 16)) as usize;

        let sequence = header[3];
        let expected = self.sequence();
        if sequence != expected {
            let err = ErrInvalidSequence.gen_with_stack(
                "invalid sequence, received %d while expecting %d",
                go_args!(sequence, expected),
            );
            if self.compression_algorithm == mysql::CompressionNone {
                return Err(err);
            }
            // To be compatible with MariaDB Connector/J 2.x,
            // ignore sequence check and print a log when compression protocol is active.
            terror::log(Some(&err));
        }
        self.sequence.fetch_add(1, Ordering::SeqCst);

        // Accumulated payload length exceeds the limit.
        self.accumulated_length = self.accumulated_length.saturating_add(length as u64);
        if self.accumulated_length > self.max_allowed_packet {
            terror::log(Some(&*ErrNetPacketTooLarge));
            return Err(ErrNetPacketTooLarge.clone());
        }

        let base = if append {
            out.len()
        } else {
            out.clear();
            0
        };
        if length > 0 {
            out.resize(base + length, 0);
            if self.compression_algorithm == mysql::CompressionNone {
                if self
                    .conn_shutdown
                    .as_ref()
                    .is_some_and(ChildToken::is_cancelled)
                {
                    return Err(ERR_IO_TIMEOUT.share());
                }
                let Some(conn_ref) = self.buf_read_conn.as_ref() else {
                    return Err(errors::new("PacketIO has no BufferedReadConn"));
                };
                if !conn_ref.try_read_buffered_exact(&mut out[base..base + length]) {
                    let conn = Arc::clone(conn_ref);
                    let got_body = self
                        .read_timer
                        .run(
                            self.read_timeout,
                            self.conn_shutdown.as_ref(),
                            conn.read_full_or_eof(&mut out[base..base + length]),
                        )
                        .await
                        .map_err(io_err_to_tidb)?;
                    if !got_body {
                        // Match Go `io.ReadFull(r, data)`: EOF after 0 body bytes returns `io.EOF`,
                        // while EOF after 1..len body bytes returns `io.ErrUnexpectedEOF` above.
                        return Err(ERR_EOF.share());
                    }
                }
            } else {
                let got_body = self
                    .read_compressed_full(&mut out[base..base + length], false)
                    .await?;
                if !got_body {
                    return Err(ERR_EOF.share());
                }
            }
        }

        Ok(length)
    }

    /// Sets the maximum allowed logical packet size in bytes.
    // go: PacketIO.SetMaxAllowedPacket L1
    pub fn set_max_allowed_packet(&mut self, max_allowed_packet: u64) {
        self.max_allowed_packet = max_allowed_packet;
    }

    /// Returns the currently configured maximum allowed packet size in bytes.
    // glue: accessor for tests and diagnostics
    pub fn max_allowed_packet(&self) -> u64 {
        self.max_allowed_packet
    }

    /// Reads one complete logical MySQL packet, reassembling multi-packet payloads (`0xffffff`).
    // go: PacketIO.ReadPacket L1
    pub async fn read_packet(&mut self) -> Result<Vec<u8>, Error> {
        self.accumulated_length = 0;
        let mut data = self.read_one_packet().await?;

        let max_payload = mysql::MaxPayloadLen as usize;
        if data.len() < max_payload {
            tidb_metrics::packet_in(data.len());
            return Ok(data);
        }

        // Handle multi-packet payload.
        loop {
            let chunk_len = self.read_one_packet_into(&mut data, true).await?;
            if chunk_len < max_payload {
                break;
            }
        }

        tidb_metrics::packet_in(data.len());
        Ok(data)
    }

    /// Reads one complete logical MySQL packet into `data`, reusing its heap allocation.
    // glue: buffer-reusing read_packet for ClientConn command loop
    pub(crate) async fn read_packet_into(&mut self, data: &mut Vec<u8>) -> Result<(), Error> {
        self.accumulated_length = 0;
        let first_len = self.read_one_packet_into(data, false).await?;

        let max_payload = mysql::MaxPayloadLen as usize;
        if first_len < max_payload {
            tidb_metrics::packet_in(data.len());
            return Ok(());
        }

        // Handle multi-packet payload.
        loop {
            let chunk_len = self.read_one_packet_into(data, true).await?;
            if chunk_len < max_payload {
                break;
            }
        }

        tidb_metrics::packet_in(data.len());
        Ok(())
    }

    /// Writes a packet whose first 4 bytes are reserved for the MySQL packet header.
    ///
    /// Payloads of length `>= MaxPayloadLen` (`0xffffff`) are automatically split across
    /// multiple packets, including a trailing 0-byte packet when the length is an exact multiple.
    // go: PacketIO.WritePacket L2 (honors conn_shutdown cancellation)
    pub async fn write_packet(&mut self, data: &mut [u8]) -> Result<(), Error> {
        debug_assert!(
            data.len() >= 4,
            "write_packet expects 4 reserved header bytes"
        );
        if data.len() < 4 {
            return Err(mysql::ErrBadConn.clone());
        }
        let mut length = data.len() - 4;
        tidb_metrics::packet_out(data.len());

        let max_payload_len = mysql::MaxPayloadLen as usize;
        let compressed = self.compression_algorithm != mysql::CompressionNone;
        let shutdown = self.conn_shutdown.as_ref();
        if !compressed && shutdown.is_some_and(ChildToken::is_cancelled) {
            return Err(mysql::ErrBadConn.clone());
        }
        let mut slice = data;

        let buf_writer_cap = self.buf_writer_cap;
        while length >= max_payload_len {
            let seq = self.sequence.load(Ordering::SeqCst);
            slice[3] = seq;
            slice[0] = 0xff;
            slice[1] = 0xff;
            slice[2] = 0xff;

            if compressed {
                let Some(cw) = self.compressed_writer.as_mut() else {
                    return Err(mysql::ErrBadConn.clone());
                };
                match cw.write(&slice[..4 + max_payload_len], shutdown).await {
                    Ok(n) if n == 4 + max_payload_len => {}
                    _ => return Err(mysql::ErrBadConn.clone()),
                }
            } else {
                let Some(writer) = self.buf_writer.as_mut() else {
                    return Err(mysql::ErrBadConn.clone());
                };
                let frame = &slice[..4 + max_payload_len];
                let res = if writer.buffer().len() + frame.len() < buf_writer_cap {
                    writer.write_all(frame).await
                } else {
                    io_with_shutdown(shutdown, writer.write_all(frame)).await
                };
                if res.is_err() {
                    return Err(mysql::ErrBadConn.clone());
                }
            }
            self.sequence.fetch_add(1, Ordering::SeqCst);
            length -= max_payload_len;
            slice = &mut slice[max_payload_len..];
        }

        let seq = self.sequence.load(Ordering::SeqCst);
        slice[3] = seq;
        slice[0] = (length & 0xff) as u8;
        slice[1] = ((length >> 8) & 0xff) as u8;
        slice[2] = ((length >> 16) & 0xff) as u8;

        if compressed {
            let Some(cw) = self.compressed_writer.as_mut() else {
                return Err(mysql::ErrBadConn.clone());
            };
            match cw.write(slice, shutdown).await {
                Ok(n) if n == slice.len() => {}
                Ok(_) => return Err(mysql::ErrBadConn.clone()),
                Err(err) => {
                    terror::log(Some(&err));
                    return Err(mysql::ErrBadConn.clone());
                }
            }
            self.sequence.fetch_add(1, Ordering::SeqCst);
            return Ok(());
        }

        let Some(writer) = self.buf_writer.as_mut() else {
            return Err(mysql::ErrBadConn.clone());
        };
        let write_res = if writer.buffer().len() + slice.len() < buf_writer_cap {
            writer.write_all(slice).await
        } else {
            io_with_shutdown(shutdown, writer.write_all(slice)).await
        };
        if let Err(io_err) = write_res {
            let err = io_err_to_tidb(io_err);
            terror::log(Some(&err));
            return Err(mysql::ErrBadConn.clone());
        }
        self.sequence.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// Writes `packet_count` pre-framed MySQL packets concatenated in `raw_frames` in a single
    /// buffered write, updating `tidb_metrics::packet_out` and `self.sequence` identically to
    /// calling [`Self::write_packet`] `packet_count` times (`rs-native-opt`, #658).
    ///
    /// Callers must guarantee every packet in `raw_frames` has a valid 4-byte MySQL header with
    /// payload length `< MaxPayloadLen` and contiguous sequence numbers starting at
    /// `self.sequence()`.
    // glue: batched raw write for pre-framed ColumnDefinition41 packets (#658)
    pub async fn write_raw_packets(
        &mut self,
        raw_frames: &[u8],
        packet_count: usize,
    ) -> Result<(), Error> {
        tidb_metrics::packet_out(raw_frames.len());

        let compressed = self.compression_algorithm != mysql::CompressionNone;
        let shutdown = self.conn_shutdown.as_ref();
        let seq_delta = (packet_count & 0xff) as u8;

        if compressed {
            let Some(cw) = self.compressed_writer.as_mut() else {
                return Err(mysql::ErrBadConn.clone());
            };
            match cw.write(raw_frames, shutdown).await {
                Ok(n) if n == raw_frames.len() => {}
                Ok(_) => return Err(mysql::ErrBadConn.clone()),
                Err(err) => {
                    terror::log(Some(&err));
                    return Err(mysql::ErrBadConn.clone());
                }
            }
            self.sequence.fetch_add(seq_delta, Ordering::SeqCst);
            return Ok(());
        }

        if shutdown.is_some_and(ChildToken::is_cancelled) {
            return Err(mysql::ErrBadConn.clone());
        }
        let Some(writer) = self.buf_writer.as_mut() else {
            return Err(mysql::ErrBadConn.clone());
        };
        let write_res = if writer.buffer().len() + raw_frames.len() < self.buf_writer_cap {
            writer.write_all(raw_frames).await
        } else {
            io_with_shutdown(shutdown, writer.write_all(raw_frames)).await
        };
        if let Err(io_err) = write_res {
            let err = io_err_to_tidb(io_err);
            terror::log(Some(&err));
            return Err(mysql::ErrBadConn.clone());
        }
        self.sequence.fetch_add(seq_delta, Ordering::SeqCst);
        Ok(())
    }

    /// Flushes buffered outgoing packets to the underlying network transport.
    ///
    /// When compression is active, synchronizes `sequence = compressed_sequence` after a
    /// successful flush (matching Go `pkg/server/internal/packetio.go:310-312`).
    // go: PacketIO.Flush L2 (honors conn_shutdown cancellation)
    pub async fn flush(&mut self) -> Result<(), Error> {
        if self.compression_algorithm != mysql::CompressionNone {
            let Some(cw) = self.compressed_writer.as_mut() else {
                return Ok(());
            };
            cw.flush(self.conn_shutdown.as_ref()).await?;
            self.sequence.store(
                self.compressed_sequence.load(Ordering::SeqCst),
                Ordering::SeqCst,
            );
            return Ok(());
        }
        let Some(writer) = self.buf_writer.as_mut() else {
            return Ok(());
        };
        io_with_shutdown(self.conn_shutdown.as_ref(), writer.flush())
            .await
            .map_err(io_err_to_tidb)
    }
}

/// Creates a new [`CompressedWriter`] sharing `seq` with [`PacketIO`].
// go: newCompressedWriter L1
pub fn new_compressed_writer(w: DynWrite, ca: isize, seq: Arc<AtomicU8>) -> CompressedWriter {
    CompressedWriter {
        w,
        buf: Vec::new(),
        compressed_sequence: seq,
        compression_algorithm: ca,
        zstd_level: DEFAULT_ZSTD_LEVEL,
    }
}

/// MySQL compressed-protocol packet writer (7-byte header, 1 MiB chunking, `minCompressLength = 50`).
pub struct CompressedWriter {
    w: DynWrite,
    buf: Vec<u8>,
    compressed_sequence: Arc<AtomicU8>,
    compression_algorithm: isize,
    zstd_level: i32,
}

impl CompressedWriter {
    /// Sets the Zstandard compression level on this writer.
    // glue: setter for tests constructing CompressedWriter directly
    pub fn set_zstd_level(&mut self, level: i32) {
        self.zstd_level = level;
    }

    /// Unwraps and returns the underlying async write half.
    // glue: returns write half when disabling/reconfiguring compression or upgrading TLS
    pub fn into_inner(self) -> DynWrite {
        self.w
    }

    /// Buffers `data` and flushes 1 MiB compressed chunks whenever the buffer would exceed
    /// `MAX_COMPRESSED_SIZE` (`1_048_576` bytes).
    // go: compressedWriter.Write L1
    pub async fn write(
        &mut self,
        mut data: &[u8],
        shutdown: Option<&ChildToken>,
    ) -> Result<usize, Error> {
        let mut total = 0usize;
        loop {
            let remaining_len = MAX_COMPRESSED_SIZE.saturating_sub(self.buf.len());
            if data.len() <= remaining_len {
                self.buf.extend_from_slice(data);
                return Ok(total + data.len());
            }
            self.buf.extend_from_slice(&data[..remaining_len]);
            total += remaining_len;
            data = &data[remaining_len..];
            self.flush(shutdown).await?;
        }
    }

    /// Emits one MySQL compressed packet (7-byte header + compressed or raw payload) and flushes
    /// the underlying transport.
    ///
    /// Payloads `<= MIN_COMPRESS_LENGTH` (`50` bytes) are sent uncompressed with
    /// `uncompressed_length = 0`.
    // go: compressedWriter.Flush L1
    pub async fn flush(&mut self, shutdown: Option<&ChildToken>) -> Result<(), Error> {
        let data = std::mem::take(&mut self.buf);
        validate_algorithm(self.compression_algorithm)?;

        let (uncompressed_length, payload) = if data.len() > MIN_COMPRESS_LENGTH {
            let uncomp_len = data.len();
            let compressed =
                compress_payload_async(self.compression_algorithm, self.zstd_level, data).await?;
            (uncomp_len, compressed)
        } else {
            (0usize, data)
        };

        let compressed_length = payload.len();
        let seq = self.compressed_sequence.fetch_add(1, Ordering::SeqCst);

        let mut compressed_packet = Vec::with_capacity(7 + compressed_length);
        compressed_packet.push((compressed_length & 0xff) as u8);
        compressed_packet.push(((compressed_length >> 8) & 0xff) as u8);
        compressed_packet.push(((compressed_length >> 16) & 0xff) as u8);
        compressed_packet.push(seq);
        compressed_packet.push((uncompressed_length & 0xff) as u8);
        compressed_packet.push(((uncompressed_length >> 8) & 0xff) as u8);
        compressed_packet.push(((uncompressed_length >> 16) & 0xff) as u8);
        compressed_packet.extend_from_slice(&payload);

        io_with_shutdown(shutdown, self.w.write_all(&compressed_packet))
            .await
            .map_err(io_err_to_tidb)?;
        io_with_shutdown(shutdown, self.w.flush())
            .await
            .map_err(io_err_to_tidb)?;
        Ok(())
    }
}

/// Creates a new [`CompressedReader`] sharing `seq` with [`PacketIO`].
// go: newCompressedReader L1
pub fn new_compressed_reader(
    r: Arc<BufferedReadConn>,
    ca: isize,
    seq: Arc<AtomicU8>,
) -> CompressedReader {
    CompressedReader {
        r,
        compressed_sequence: seq,
        data: None,
        compression_algorithm: ca,
        zstd_level: DEFAULT_ZSTD_LEVEL,
        pos: 0,
        timer: ReadTimer::default(),
    }
}

/// MySQL compressed-protocol packet reader (7-byte header, strict compressed sequence validation,
/// zlib / zstd decompression into an internal unread buffer).
pub struct CompressedReader {
    r: Arc<BufferedReadConn>,
    compressed_sequence: Arc<AtomicU8>,
    data: Option<Vec<u8>>,
    compression_algorithm: isize,
    zstd_level: i32,
    pos: u64,
    timer: ReadTimer,
}

impl CompressedReader {
    /// Reads uncompressed inner MySQL packet bytes into `out`, fetching and decompressing the
    /// next 7-byte compressed frame from the underlying [`BufferedReadConn`] when the internal
    /// buffer is empty.
    // go: compressedReader.Read L1
    pub async fn read(
        &mut self,
        out: &mut [u8],
        timeout: Duration,
        shutdown: Option<&ChildToken>,
    ) -> Result<usize, Error> {
        if out.is_empty() {
            return Ok(0);
        }

        let n = if let Some(data) = self.data.as_ref() {
            if self.pos > data.len() as u64 {
                return Err(ERR_EOF.share());
            }
            let pos = self.pos as usize;
            let avail = &data[pos..];
            let copied = out.len().min(avail.len());
            out[..copied].copy_from_slice(&avail[..copied]);
            copied
        } else {
            let mut compressed_header = [0u8; 7];
            let got_header = self
                .timer
                .run(
                    timeout,
                    shutdown,
                    self.r.read_full_or_eof(&mut compressed_header),
                )
                .await
                .map_err(io_err_to_tidb)?;
            if !got_header {
                return Err(ERR_EOF.share());
            }

            let compressed_length = (u32::from(compressed_header[0])
                | (u32::from(compressed_header[1]) << 8)
                | (u32::from(compressed_header[2]) << 16))
                as usize;
            let compressed_sequence = compressed_header[3];
            let uncompressed_length = (u32::from(compressed_header[4])
                | (u32::from(compressed_header[5]) << 8)
                | (u32::from(compressed_header[6]) << 16))
                as usize;

            let expected = self.compressed_sequence.load(Ordering::SeqCst);
            if compressed_sequence != expected {
                // go-gap: Go passes `cr.compressedSequence` (*uint8 pointer) to `%d`, printing a memory address; print the dereferenced expected sequence byte instead
                return Err(ErrInvalidSequence.gen_with_stack(
                    "invalid compressed sequence, received %d while expecting %d",
                    go_args!(compressed_sequence, expected),
                ));
            }
            self.compressed_sequence.fetch_add(1, Ordering::SeqCst);

            let mut raw = vec![0u8; compressed_length];
            if compressed_length > 0 {
                let got_body = self
                    .timer
                    .run(timeout, shutdown, self.r.read_full_or_eof(&mut raw))
                    .await
                    .map_err(io_err_to_tidb)?;
                if !got_body {
                    // Match Go `io.ReadFull(cr.r, cr.data)`: 0 bytes read before EOF returns `io.EOF`
                    // (1..compressed_length bytes read before EOF returns `ERR_UNEXPECTED_EOF` above).
                    return Err(ERR_EOF.share());
                }
            }

            let payload = if uncompressed_length > 0 {
                decompress_payload_async(self.compression_algorithm, raw, uncompressed_length)
                    .await?
            } else {
                raw
            };

            let copied = out.len().min(payload.len());
            out[..copied].copy_from_slice(&payload[..copied]);
            self.data = Some(payload);
            copied
        };

        self.pos += n as u64;
        if let Some(data) = self.data.as_ref()
            && self.pos == data.len() as u64
        {
            self.pos = 0;
            self.data = None;
        }
        Ok(n)
    }

    /// Closes this [`CompressedReader`] (no-op matching Go `compressedReader.Close`).
    // go: compressedReader.Close L1
    pub fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn single_packet_roundtrip_and_sequence_mismatch() {
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let mut client = PacketIO::new(BufferedReadConn::new(client_io));

        let mut req = vec![
            0,
            0,
            0,
            0,
            mysql::ComQuery,
            b'S',
            b'E',
            b'L',
            b'E',
            b'C',
            b'T',
        ];
        client.write_packet(&mut req).await.unwrap();
        client.flush().await.unwrap();
        assert_eq!(client.sequence(), 1);

        let got = server.read_packet().await.unwrap();
        assert_eq!(got, b"\x03SELECT");
        assert_eq!(server.sequence(), 1);

        // Wrong sequence must fail with ErrInvalidSequence (8052) and exact Go message.
        client.set_sequence(9);
        let mut bad = vec![0, 0, 0, 0, 0xaa];
        client.write_packet(&mut bad).await.unwrap();
        client.flush().await.unwrap();

        let err = server.read_packet().await.expect_err("sequence mismatch");
        assert_eq!(err.code(), tidb_base::errno::ErrInvalidSequence as isize);
        assert_eq!(
            err.to_string(),
            "[server:8052]invalid sequence, received 9 while expecting 1"
        );
    }

    #[tokio::test]
    async fn eof_and_unexpected_eof_match_go_io_read_full() {
        // 1. 0 bytes before EOF on header -> ERR_EOF.
        let (server_io, client_io) = tokio::io::duplex(64);
        drop(client_io);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let err = server.read_packet().await.unwrap_err();
        assert!(is_eof_error(&err), "expected ERR_EOF, got {err}");
        assert!(!is_unexpected_eof_error(&err));

        // 2. Partial header (2 bytes) before EOF -> ERR_UNEXPECTED_EOF.
        let (server_io, mut client_io) = tokio::io::duplex(64);
        client_io.write_all(&[5, 0]).await.unwrap();
        drop(client_io);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let err = server.read_packet().await.unwrap_err();
        assert!(
            is_unexpected_eof_error(&err),
            "expected ERR_UNEXPECTED_EOF, got {err}"
        );

        // 3. Complete header (len=5) + 0 body bytes before EOF -> Go io.ReadFull returns io.EOF.
        let (server_io, mut client_io) = tokio::io::duplex(64);
        client_io.write_all(&[5, 0, 0, 0]).await.unwrap();
        drop(client_io);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let err = server.read_packet().await.unwrap_err();
        assert!(is_eof_error(&err), "expected ERR_EOF, got {err}");

        // 4. Complete header (len=5) + 2 body bytes before EOF -> ERR_UNEXPECTED_EOF.
        let (server_io, mut client_io) = tokio::io::duplex(64);
        client_io
            .write_all(&[5, 0, 0, 0, b'a', b'b'])
            .await
            .unwrap();
        drop(client_io);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let err = server.read_packet().await.unwrap_err();
        assert!(
            is_unexpected_eof_error(&err),
            "expected ERR_UNEXPECTED_EOF, got {err}"
        );
    }

    #[tokio::test]
    async fn multipacket_exact_multiple_of_max_payload_emits_zero_length_trailer() {
        let max_len = mysql::MaxPayloadLen as usize; // 0xffffff
        // Exact multiple (1 * 0xffffff) MUST emit 2 wire frames: [0xffffff, seq=0] + [0, seq=1].
        let (server_io, mut client_io) = tokio::io::duplex(256 * 1024);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let reader_task = tokio::spawn(async move {
            let mut total_payload = 0usize;
            let mut frames = Vec::new();
            loop {
                let mut hdr = [0u8; 4];
                client_io.read_exact(&mut hdr).await.unwrap();
                let len = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16))
                    as usize;
                let seq = hdr[3];
                let mut body = vec![0u8; len];
                if len > 0 {
                    client_io.read_exact(&mut body).await.unwrap();
                }
                total_payload += len;
                frames.push((len, seq));
                if len < max_len {
                    break;
                }
            }
            (frames, total_payload)
        });

        let mut pkt = vec![0x5a_u8; 4 + max_len];
        server.write_packet(&mut pkt).await.unwrap();
        server.flush().await.unwrap();

        let (frames, total) = reader_task.await.unwrap();
        assert_eq!(frames, vec![(max_len, 0), (0, 1)]);
        assert_eq!(total, max_len);
        assert_eq!(server.sequence(), 2);
    }

    #[tokio::test]
    async fn multipacket_reassembly_and_dynamic_max_allowed_packet() {
        let max_len = mysql::MaxPayloadLen as usize;
        let payload_len = max_len + 128;
        let (server_io, client_io) = tokio::io::duplex(256 * 1024);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let mut client = PacketIO::new(BufferedReadConn::new(client_io));

        let writer_task = tokio::spawn(async move {
            let mut pkt = vec![0x33_u8; 4 + payload_len];
            pkt[4] = 0x11;
            pkt[4 + payload_len - 1] = 0x22;
            client.write_packet(&mut pkt).await.unwrap();
            client.flush().await.unwrap();
            client
        });

        server.set_max_allowed_packet((payload_len + 16) as u64);
        let got = server.read_packet().await.unwrap();
        assert_eq!(got.len(), payload_len);
        assert_eq!(got[0], 0x11);
        assert_eq!(got[payload_len - 1], 0x22);
        assert_eq!(server.sequence(), 2);

        // Now lower max_allowed_packet dynamically and verify 1153 + exact message is returned immediately.
        let mut client = writer_task.await.unwrap();
        server.set_max_allowed_packet(64);
        let mut big = vec![0x77_u8; 4 + 128];
        client.write_packet(&mut big).await.unwrap();
        client.flush().await.unwrap();

        let err = server
            .read_packet()
            .await
            .expect_err("must reject > max_allowed_packet");
        assert_eq!(err.code(), tidb_base::errno::ErrNetPacketTooLarge as isize);
        assert_eq!(
            err.to_string(),
            "[server:1153]Got a packet bigger than 'max_allowed_packet' bytes"
        );
    }

    /// Every read has its own deadline, though all of them use one timer: it moves on when it
    /// fires too early, and back when the timeout gets shorter.
    #[tokio::test]
    async fn each_read_times_out_at_its_own_deadline() {
        for compressed in [false, true] {
            let (server_io, mut client_io) = tokio::io::duplex(4096);
            let mut server = PacketIO::new(BufferedReadConn::new(server_io));
            let mut frame = vec![1, 0, 0, 0, b'x'];
            if compressed {
                server
                    .set_compression_algorithm(mysql::CompressionZlib)
                    .await;
                frame.splice(0..0, [5, 0, 0, 0, 0, 0, 0]);
            }
            server.set_read_timeout(Duration::from_millis(400));
            // Packets that arrive in time, past the deadline of the first read.
            for _ in 0..4 {
                server.set_sequence(0);
                server.set_compressed_sequence(0);
                let (read, ()) = tokio::join!(server.read_packet(), async {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    client_io.write_all(&frame).await.unwrap();
                });
                assert_eq!(read.unwrap(), b"x");
            }
            for timeout in [400, 100, 500] {
                server.set_read_timeout(Duration::from_millis(timeout));
                let start = Instant::now();
                let err = server.read_packet().await.expect_err("must time out");
                assert!(is_timeout_error(&err), "expected ERR_IO_TIMEOUT, got {err}");
                let waited = start.elapsed().as_millis() as u64;
                assert!((timeout..timeout + 280).contains(&waited), "{waited}");
            }
        }
    }

    #[tokio::test]
    async fn read_timeout_and_zero_infinite_and_conn_shutdown() {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));

        // Non-zero read timeout fires with structured ERR_IO_TIMEOUT sentinel.
        server.set_read_timeout(Duration::from_millis(30));
        let err = server.read_packet().await.expect_err("must time out");
        assert!(is_timeout_error(&err), "expected ERR_IO_TIMEOUT, got {err}");

        // Zero read timeout waits indefinitely until data arrives.
        server.set_read_timeout(Duration::ZERO);
        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            client_io
                .write_all(&[2, 0, 0, 0, b'o', b'k'])
                .await
                .unwrap();
            client_io
        });
        let data = server.read_packet().await.unwrap();
        assert_eq!(data, b"ok");
        let _client_io = writer.await.unwrap();

        // conn_shutdown cancels a blocked read_packet immediately with ERR_IO_TIMEOUT.
        let shutdown = ChildToken::new();
        server.set_conn_shutdown(Some(shutdown.clone()));
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            shutdown.cancel();
        });
        let err = server
            .read_packet()
            .await
            .expect_err("conn_shutdown must cancel read");
        assert!(is_timeout_error(&err), "expected ERR_IO_TIMEOUT, got {err}");
        cancel_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_writer_helpers_and_sequence_preservation_on_conn_replace() {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let mut pkt = PacketIO::new_for_test(BufWriter::with_capacity(
            DEFAULT_WRITER_SIZE,
            Box::new(server_io),
        ));
        let mut msg = vec![0, 0, 0, 0, b'a', b'b'];
        pkt.write_packet(&mut msg).await.unwrap();
        pkt.flush().await.unwrap();
        let mut wire = [0u8; 6];
        client_io.read_exact(&mut wire).await.unwrap();
        assert_eq!(&wire, &[2, 0, 0, 0, b'a', b'b']);
        assert_eq!(pkt.sequence(), 1);

        // Replacing BufferedReadConn preserves sequence number (used by TLS upgrade).
        let (server_io2, mut client_io2) = tokio::io::duplex(4096);
        pkt.set_buffered_read_conn(BufferedReadConn::new(server_io2));
        assert_eq!(pkt.sequence(), 1);
        let mut msg2 = vec![0, 0, 0, 0, b'c'];
        pkt.write_packet(&mut msg2).await.unwrap();
        pkt.flush().await.unwrap();
        let mut wire2 = [0u8; 5];
        client_io2.read_exact(&mut wire2).await.unwrap();
        assert_eq!(&wire2, &[1, 0, 0, 1, b'c']);

        // ResetBufWriter replaces writer cleanly.
        let (server_io3, mut client_io3) = tokio::io::duplex(4096);
        pkt.reset_buf_writer(Box::new(server_io3));
        let mut msg3 = vec![0, 0, 0, 0, b'd'];
        pkt.write_packet(&mut msg3).await.unwrap();
        pkt.flush().await.unwrap();
        let mut wire3 = [0u8; 5];
        client_io3.read_exact(&mut wire3).await.unwrap();
        assert_eq!(&wire3, &[1, 0, 0, 2, b'd']);
    }

    #[tokio::test]
    async fn compressed_reader_close_is_noop() {
        let (server_io, _client_io) = tokio::io::duplex(1024);
        let seq = Arc::new(AtomicU8::new(0));
        let mut cr = new_compressed_reader(
            BufferedReadConn::new(server_io),
            mysql::CompressionZlib,
            seq,
        );
        assert!(cr.close().is_ok());
    }

    #[tokio::test]
    async fn write_packet_exact_buf_writer_capacity_honors_conn_shutdown() {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::sync::oneshot;

        /// Never accepts bytes; reports (once) that a write reached it and is now blocked.
        struct StalledWriter {
            blocked: Option<oneshot::Sender<()>>,
        }

        impl tokio::io::AsyncWrite for StalledWriter {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                if let Some(tx) = self.blocked.take() {
                    let _ = tx.send(());
                }
                Poll::Pending
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let (blocked_tx, blocked_rx) = oneshot::channel();
        let mut pkt = PacketIO::new_for_test(BufWriter::with_capacity(
            DEFAULT_WRITER_SIZE,
            Box::new(StalledWriter {
                blocked: Some(blocked_tx),
            }),
        ));
        let shutdown = ChildToken::new();
        pkt.set_conn_shutdown(Some(shutdown.clone()));
        // Cancel only once the write is blocked inside the transport, so the test exercises the
        // cancellation of a blocked write rather than the already-cancelled check on entry.
        let cancel_task = tokio::spawn(async move {
            blocked_rx
                .await
                .expect("write_packet must reach the stalled transport");
            shutdown.cancel();
        });

        let mut frame = vec![0xab_u8; DEFAULT_WRITER_SIZE];
        // The transport never completes, so only the shutdown can end this write; the bound only
        // turns a missed shutdown into a failure instead of a hang.
        let err = tokio::time::timeout(Duration::from_secs(10), pkt.write_packet(&mut frame))
            .await
            .expect("blocked write_packet must observe conn_shutdown")
            .expect_err("exact buf_writer_cap write must cancel on conn_shutdown");
        assert!(
            mysql::ErrBadConn.equal(&err),
            "expected ErrBadConn, got {err}"
        );
        cancel_task.await.unwrap();
    }
}
