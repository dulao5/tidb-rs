//! go-file: pkg/util/checksum/checksum.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/checksum` (block D00.3, ported whole into its lowest user
//! `tidb-chunk`, N0 rank 3): 1024-byte CRC-32 (IEEE) framed writer and random-access reader.

use std::io;
use std::sync::Arc;

/// The size of a whole checksum block (4B CRC-32 header + 1020B payload).
pub const CHECKSUM_BLOCK_SIZE: usize = 1024;
/// The size of the CRC-32 checksum field (little-endian IEEE).
pub const CHECKSUM_SIZE: usize = 4;
/// The size of the payload in one checksum block.
pub const CHECKSUM_PAYLOAD_SIZE: usize = CHECKSUM_BLOCK_SIZE - CHECKSUM_SIZE;

/// Exact Go `errChecksumFail` message (`pkg/util/checksum/checksum.go:145`).
pub const ERR_CHECKSUM_FAIL: &str = "error checksum";

/// Go `io.WriteCloser`: a byte writer with an explicit close operation.
pub trait WriteCloser: io::Write {
    // glue: Go io.Closer
    fn close(&mut self) -> io::Result<()>;
}

impl WriteCloser for std::fs::File {
    // glue: io.WriteCloser for os.File (fd is closed on Drop)
    fn close(&mut self) -> io::Result<()> {
        io::Write::flush(self)
    }
}

/// Go `io.ReaderAt`: positional reads filling `buf` up to EOF.
///
/// Unlike raw `FileExt::read_at` (which may return short reads before EOF), implementations loop
/// until `buf` is filled or underlying EOF is reached; returning `Ok(n)` with `n < buf.len()`
/// signals EOF.
pub trait ReadAt: Send + Sync {
    // glue: Go io.ReaderAt
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize>;
}

impl<T: ReadAt + ?Sized> ReadAt for &T {
    // glue: blanket forwarding
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        (**self).read_at(buf, off)
    }
}

impl<T: ReadAt + ?Sized> ReadAt for Arc<T> {
    // glue: blanket forwarding
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        (**self).read_at(buf, off)
    }
}

impl ReadAt for std::fs::File {
    // glue: Go (*os.File).ReadAt (loops until buf filled or EOF)
    fn read_at(&self, mut buf: &mut [u8], mut off: u64) -> io::Result<usize> {
        let mut total = 0usize;
        while !buf.is_empty() {
            #[cfg(unix)]
            let n = {
                use std::os::unix::fs::FileExt;
                match FileExt::read_at(self, buf, off) {
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            };
            #[cfg(windows)]
            let n = {
                use std::os::windows::fs::FileExt;
                match FileExt::seek_read(self, buf, off) {
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            };
            if n == 0 {
                break;
            }
            total += n;
            off += n as u64;
            buf = &mut buf[n..];
        }
        Ok(total)
    }
}

/// Calculates and prepends a 4-byte little-endian IEEE CRC-32 checksum to each 1020-byte payload
/// block before writing to the underlying [`WriteCloser`].
///
/// Layout for 2100 payload bytes:
/// `| 4B crc | 1020B payload || 4B crc | 1020B payload || 4B crc | 60B payload |`
pub struct Writer<W: WriteCloser> {
    err: Option<(io::ErrorKind, String)>,
    w: W,
    buf: Box<[u8; CHECKSUM_BLOCK_SIZE]>,
    payload_used: usize,
    flushed_user_data_cnt: i64,
}

/// Returns a new [`Writer`] framing writes with 1024-byte CRC-32 checksum blocks.
// go: NewWriter L1
pub fn new_writer<W: WriteCloser>(w: W) -> Writer<W> {
    Writer {
        err: None,
        w,
        buf: Box::new([0u8; CHECKSUM_BLOCK_SIZE]),
        payload_used: 0,
        flushed_user_data_cnt: 0,
    }
}

impl<W: WriteCloser> Writer<W> {
    // glue: sticky error reconstruction
    fn sticky_err(&self) -> Option<io::Error> {
        self.err
            .as_ref()
            .map(|(kind, msg)| io::Error::new(*kind, msg.clone()))
    }

    // glue: inner writer accessor
    pub fn inner(&self) -> &W {
        &self.w
    }

    // glue: mutable inner writer accessor
    pub fn inner_mut(&mut self) -> &mut W {
        &mut self.w
    }

    /// Returns how many payload bytes are unused in the current buffer.
    // go: Writer.AvailableSize L1
    pub fn available_size(&self) -> usize {
        CHECKSUM_PAYLOAD_SIZE - self.payload_used
    }

    /// Returns the number of payload bytes currently buffered and not yet flushed.
    // go: Writer.Buffered L1
    pub fn buffered(&self) -> usize {
        self.payload_used
    }

    /// Writes all buffered payload bytes with a prepended 4-byte CRC-32 to the underlying writer.
    // go: Writer.Flush L1
    pub fn flush_buf(&mut self) -> io::Result<()> {
        if let Some(err) = self.sticky_err() {
            return Err(err);
        }
        if self.payload_used == 0 {
            return Ok(());
        }
        let end = CHECKSUM_SIZE + self.payload_used;
        let checksum = crc32fast::hash(&self.buf[CHECKSUM_SIZE..end]);
        self.buf[..CHECKSUM_SIZE].copy_from_slice(&checksum.to_le_bytes());

        let mut written = 0usize;
        while written < end {
            match self.w.write(&self.buf[written..end]) {
                Ok(0) => {
                    let err = io::Error::new(io::ErrorKind::WriteZero, "short write");
                    self.err = Some((err.kind(), err.to_string()));
                    return Err(err);
                }
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    self.err = Some((e.kind(), e.to_string()));
                    return Err(e);
                }
            }
        }
        self.flushed_user_data_cnt += self.payload_used as i64;
        self.payload_used = 0;
        Ok(())
    }

    /// Returns the buffered payload slice not yet flushed to the underlying writer.
    // go: Writer.GetCache L1
    pub fn get_cache(&self) -> &[u8] {
        &self.buf[CHECKSUM_SIZE..CHECKSUM_SIZE + self.payload_used]
    }

    /// Returns the logical user-data byte offset at which the unflushed cache starts.
    // go: Writer.GetCacheDataOffset L1
    pub fn get_cache_data_offset(&self) -> i64 {
        self.flushed_user_data_cnt
    }
}

impl<W: WriteCloser> io::Write for Writer<W> {
    // go: Writer.Write L1
    fn write(&mut self, mut p: &[u8]) -> io::Result<usize> {
        let mut n = 0usize;
        while p.len() > self.available_size() && self.err.is_none() {
            let avail = self.available_size();
            let copied = avail.min(p.len());
            let start = CHECKSUM_SIZE + self.payload_used;
            self.buf[start..start + copied].copy_from_slice(&p[..copied]);
            self.payload_used += copied;
            self.flush_buf()?;
            n += copied;
            p = &p[copied..];
        }
        if let Some(err) = self.sticky_err() {
            return Err(err);
        }
        let copied = p.len();
        let start = CHECKSUM_SIZE + self.payload_used;
        self.buf[start..start + copied].copy_from_slice(p);
        self.payload_used += copied;
        n += copied;
        Ok(n)
    }

    // glue: io::Write::flush delegates to flush_buf
    fn flush(&mut self) -> io::Result<()> {
        self.flush_buf()
    }
}

impl<W: WriteCloser> WriteCloser for Writer<W> {
    // go: Writer.Close L1
    fn close(&mut self) -> io::Result<()> {
        self.flush_buf()?;
        self.w.close()
    }
}

/// Random-access reader verifying 1024-byte CRC-32 checksum blocks on every read.
pub struct Reader<R: ReadAt> {
    r: R,
}

/// Returns a new [`Reader`] verifying checksum blocks read from `r`.
// go: NewReader L1
pub fn new_reader<R: ReadAt>(r: R) -> Reader<R> {
    Reader { r }
}

impl<R: ReadAt> ReadAt for Reader<R> {
    // go: Reader.ReadAt L1
    fn read_at(&self, mut p: &mut [u8], off: u64) -> io::Result<usize> {
        if p.is_empty() {
            return Ok(0);
        }
        let mut offset_in_payload = (off % CHECKSUM_PAYLOAD_SIZE as u64) as usize;
        let Some(mut cursor) =
            (off / CHECKSUM_PAYLOAD_SIZE as u64).checked_mul(CHECKSUM_BLOCK_SIZE as u64)
        else {
            return Ok(0);
        };
        let mut buf = [0u8; CHECKSUM_BLOCK_SIZE];
        let mut nn = 0usize;

        while !p.is_empty() {
            let n = self.r.read_at(&mut buf, cursor)?;
            if n == 0 {
                return Ok(nn);
            }
            if n < CHECKSUM_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    ERR_CHECKSUM_FAIL,
                ));
            }
            cursor += n as u64;
            let origin_checksum = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
            let checksum = crc32fast::hash(&buf[CHECKSUM_SIZE..n]);
            if origin_checksum != checksum {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    ERR_CHECKSUM_FAIL,
                ));
            }
            let start = CHECKSUM_SIZE + offset_in_payload;
            if start > n {
                return Ok(nn);
            }
            let avail = n - start;
            let n1 = p.len().min(avail);
            p[..n1].copy_from_slice(&buf[start..start + n1]);
            nn += n1;
            p = &mut p[n1..];
            offset_in_payload = 0;
            if n < CHECKSUM_BLOCK_SIZE {
                break;
            }
        }
        Ok(nn)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;

    use parking_lot::Mutex;

    use super::*;
    use crate::encrypt;

    #[derive(Clone, Default)]
    struct FakeFile {
        buf: Arc<Mutex<Vec<u8>>>,
    }

    impl io::Write for FakeFile {
        fn write(&mut self, p: &[u8]) -> io::Result<usize> {
            self.buf.lock().extend_from_slice(p);
            Ok(p.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl WriteCloser for FakeFile {
        fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl ReadAt for FakeFile {
        fn read_at(&self, p: &mut [u8], off: u64) -> io::Result<usize> {
            let guard = self.buf.lock();
            let off = off as usize;
            if off >= guard.len() {
                return Ok(0);
            }
            let avail = guard.len() - off;
            let n = p.len().min(avail);
            p[..n].copy_from_slice(&guard[off..off + n]);
            Ok(n)
        }
    }

    struct MutatingWriter<F> {
        w: FakeFile,
        f: F,
        offset: usize,
    }

    impl<F: FnMut(Vec<u8>, usize) -> Vec<u8>> io::Write for MutatingWriter<F> {
        fn write(&mut self, p: &[u8]) -> io::Result<usize> {
            let n = p.len();
            let mutated = (self.f)(p.to_vec(), self.offset);
            let nn = self.w.write(&mutated)?;
            self.offset += nn;
            Ok(n)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.w.flush()
        }
    }

    impl<F: FnMut(Vec<u8>, usize) -> Vec<u8>> WriteCloser for MutatingWriter<F> {
        fn close(&mut self) -> io::Result<()> {
            self.w.close()
        }
    }

    fn make_pattern(s: &str, reps: usize) -> Vec<u8> {
        s.repeat(reps).into_bytes()
    }

    #[test]
    fn checksum_nested_read_at() {
        let f = FakeFile::default();
        let data = make_pattern("0123456789", 510);

        let mut csw = new_writer(new_writer(new_writer(new_writer(f.clone()))));
        let n1 = csw.write(&data).unwrap();
        let n2 = csw.write(&data).unwrap();
        csw.close().unwrap();

        let cs = new_reader(new_reader(new_reader(new_reader(f))));
        let mut r = [0u8; 10];
        assert_eq!(cs.read_at(&mut r, 0).unwrap(), 10);
        assert_eq!(&r, b"0123456789");

        let mut r = [0u8; 10];
        assert_eq!(cs.read_at(&mut r, 5).unwrap(), 10);
        assert_eq!(&r, b"5678901234");

        let mut r = [0u8; 10];
        assert_eq!(cs.read_at(&mut r, (n1 + n2 - 5) as u64).unwrap(), 5);
        assert_eq!(&r, b"56789\0\0\0\0\0");
    }

    #[test]
    fn checksum_detects_single_byte_modify_add_delete_plain_and_encrypted() {
        for use_encrypt in [false, true] {
            // 1. Modify 1 byte at offset 5000 -> only block 5 fails.
            let f = FakeFile::default();
            let ctr = use_encrypt.then(|| encrypt::new_ctr_cipher().unwrap());
            let mutator = MutatingWriter {
                w: f.clone(),
                offset: 0,
                f: |mut b: Vec<u8>, offset: usize| {
                    if offset < 5000 && offset + b.len() >= 5000 {
                        let pos = 5000 - offset;
                        b[pos - 1] = b[pos - 1].wrapping_sub(1);
                    }
                    b
                },
            };
            let data = make_pattern("0123456789", 510);
            if let Some(c) = &ctr {
                let mut w = new_writer(encrypt::new_writer(mutator, c.clone()));
                w.write_all(&data).unwrap();
                w.write_all(&data).unwrap();
                w.close().unwrap();
            } else {
                let mut w = new_writer(mutator);
                w.write_all(&data).unwrap();
                w.write_all(&data).unwrap();
                w.close().unwrap();
            }

            for i in 0..10u64 {
                let mut r = [0u8; 10];
                let res = if let Some(c) = &ctr {
                    new_reader(encrypt::new_reader(f.clone(), c.clone())).read_at(&mut r, i * 1000)
                } else {
                    new_reader(f.clone()).read_at(&mut r, i * 1000)
                };
                if i == 5 {
                    let err = res.expect_err("tampered block must fail checksum");
                    assert_eq!(err.to_string(), ERR_CHECKSUM_FAIL);
                } else {
                    assert_eq!(res.unwrap(), 10);
                }
            }

            // 2. Insert 1 byte at offset 5000 -> block 5 and all later blocks fail.
            let f_add = FakeFile::default();
            let mutator = MutatingWriter {
                w: f_add.clone(),
                offset: 0,
                f: |mut b: Vec<u8>, offset: usize| {
                    if offset < 5000 && offset + b.len() >= 5000 {
                        b.insert(5000 - offset, 0);
                    }
                    b
                },
            };
            if let Some(c) = &ctr {
                let mut w = new_writer(encrypt::new_writer(mutator, c.clone()));
                w.write_all(&data).unwrap();
                w.write_all(&data).unwrap();
                w.close().unwrap();
            } else {
                let mut w = new_writer(mutator);
                w.write_all(&data).unwrap();
                w.write_all(&data).unwrap();
                w.close().unwrap();
            }
            for i in 0..10u64 {
                let mut r = [0u8; 10];
                let res = if let Some(c) = &ctr {
                    new_reader(encrypt::new_reader(f_add.clone(), c.clone()))
                        .read_at(&mut r, i * 1000)
                } else {
                    new_reader(f_add.clone()).read_at(&mut r, i * 1000)
                };
                if i < 5 {
                    assert_eq!(res.unwrap(), 10);
                } else {
                    assert_eq!(res.unwrap_err().to_string(), ERR_CHECKSUM_FAIL);
                }
            }

            // 3. Delete 1 byte at offset 5000 -> block 5 and all later blocks fail.
            let f_del = FakeFile::default();
            let mutator = MutatingWriter {
                w: f_del.clone(),
                offset: 0,
                f: |mut b: Vec<u8>, offset: usize| {
                    if offset < 5000 && offset + b.len() >= 5000 {
                        b.remove(5000 - offset - 1);
                    }
                    b
                },
            };
            if let Some(c) = &ctr {
                let mut w = new_writer(encrypt::new_writer(mutator, c.clone()));
                w.write_all(&data).unwrap();
                w.write_all(&data).unwrap();
                w.close().unwrap();
            } else {
                let mut w = new_writer(mutator);
                w.write_all(&data).unwrap();
                w.write_all(&data).unwrap();
                w.close().unwrap();
            }
            for i in 0..10u64 {
                let mut r = [0u8; 10];
                let res = if let Some(c) = &ctr {
                    new_reader(encrypt::new_reader(f_del.clone(), c.clone()))
                        .read_at(&mut r, i * 1000)
                } else {
                    new_reader(f_del.clone()).read_at(&mut r, i * 1000)
                };
                if i < 5 {
                    assert_eq!(res.unwrap(), 10);
                } else {
                    assert_eq!(res.unwrap_err().to_string(), ERR_CHECKSUM_FAIL);
                }
            }
        }
    }

    #[test]
    fn checksum_empty_file_and_block_sizes_and_auto_flush() {
        // Empty file returns 0 bytes (EOF) without error.
        let empty = FakeFile::default();
        let ctr = encrypt::new_ctr_cipher().unwrap();
        for i in 0..=10u64 {
            let mut buf = [0u8; 10];
            assert_eq!(
                new_reader(empty.clone())
                    .read_at(&mut buf, i * 1020)
                    .unwrap(),
                0
            );
            assert_eq!(
                new_reader(encrypt::new_reader(empty.clone(), ctr.clone()))
                    .read_at(&mut buf, i * 1020)
                    .unwrap(),
                0
            );
        }

        // Write in one batch vs 100-byte batches produce identical ciphertext/checksummed bytes.
        let data = make_pattern("0123456789", 1020);
        for use_encrypt in [false, true] {
            let f1 = FakeFile::default();
            let f2 = FakeFile::default();
            let c = use_encrypt.then(|| encrypt::new_ctr_cipher().unwrap());

            if let Some(c) = &c {
                let mut w1 = new_writer(encrypt::new_writer(f1.clone(), c.clone()));
                w1.write_all(&data).unwrap();
                w1.close().unwrap();

                let mut w2 = new_writer(encrypt::new_writer(f2.clone(), c.clone()));
                for chunk in data.chunks(100) {
                    w2.write_all(chunk).unwrap();
                }
                w2.close().unwrap();
            } else {
                let mut w1 = new_writer(f1.clone());
                w1.write_all(&data).unwrap();
                w1.close().unwrap();

                let mut w2 = new_writer(f2.clone());
                for chunk in data.chunks(100) {
                    w2.write_all(chunk).unwrap();
                }
                w2.close().unwrap();
            }
            assert_eq!(*f1.buf.lock(), *f2.buf.lock());

            // Cross-block reads and EOF truncation.
            let mut out = vec![0u8; 3000];
            let n = if let Some(c) = &c {
                new_reader(encrypt::new_reader(f1.clone(), c.clone()))
                    .read_at(&mut out, 3005)
                    .unwrap()
            } else {
                new_reader(f1.clone()).read_at(&mut out, 3005).unwrap()
            };
            assert_eq!(n, 3000);
            assert_eq!(out, make_pattern("5678901234", 300));

            let mut out = vec![0u8; 11000];
            let n = if let Some(c) = &c {
                new_reader(encrypt::new_reader(f1.clone(), c.clone()))
                    .read_at(&mut out, 0)
                    .unwrap()
            } else {
                new_reader(f1.clone()).read_at(&mut out, 0).unwrap()
            };
            assert_eq!(n, 10200);
            assert_eq!(&out[..10200], &data[..]);
        }

        // Auto-flush and cache offset check (TestChecksumWriterAutoFlush).
        let f = FakeFile::default();
        let buf = make_pattern("0123456789", 102); // 1020 bytes
        let mut w = new_writer(f.clone());
        assert_eq!(w.write(&buf).unwrap(), 1020);
        assert_eq!(w.buffered(), 1020);
        assert_eq!(w.get_cache_data_offset(), 0);
        assert_eq!(w.get_cache(), &buf[..]);

        // Writing 1 more byte triggers flush of the first 1020 bytes.
        assert_eq!(w.write(b"0").unwrap(), 1);
        assert_eq!(w.get_cache_data_offset(), 1020);
        assert_eq!(w.get_cache(), b"0");
        let mut read_back = vec![0u8; 1020];
        assert_eq!(
            new_reader(f.clone()).read_at(&mut read_back, 0).unwrap(),
            1020
        );
        assert_eq!(read_back, buf);

        // Extreme offset near u64::MAX must return Ok(0) (EOF) without arithmetic overflow.
        let mut eof_buf = [0u8; 8];
        assert_eq!(new_reader(f).read_at(&mut eof_buf, u64::MAX).unwrap(), 0);
    }
}
