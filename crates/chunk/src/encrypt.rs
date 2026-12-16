//! go-file: pkg/util/encrypt/aes_layer.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/encrypt/aes_layer.go` (block D00.3, ported whole into its
//! lowest user `tidb-chunk`, N0 rank 3): 1024-byte AES-128-CTR stream encryption layer for
//! temporary spill files.

use std::io;
use std::sync::Arc;

use aes::Aes128;
use cipher::{BlockEncrypt, KeyInit};

use crate::checksum::{ReadAt, WriteCloser};

/// Default encrypt block size in bytes (64 AES-128 blocks).
pub const DEFAULT_ENCRYPT_BLOCK_SIZE: i64 = 1024;
const AES_BLOCK_SIZE: usize = 16;

/// Exact Go `errInvalidBlockSize` message (`pkg/util/encrypt/aes_layer.go:28`).
pub const ERR_INVALID_BLOCK_SIZE: &str = "invalid encrypt block size";

/// Encrypts and decrypts spill file streams using AES-128 in big-endian counter (CTR) mode,
/// matching Go's `crypto/cipher.NewCTR` byte-for-byte.
pub struct CtrCipher {
    block: Arc<Aes128>,
    nonce: u64,
    encrypt_block_size: i64,
    aes_block_count: i64,
}

impl Clone for CtrCipher {
    // glue: cheap Arc clone of expanded AES-128 key schedule
    fn clone(&self) -> Self {
        Self {
            block: Arc::clone(&self.block),
            nonce: self.nonce,
            encrypt_block_size: self.encrypt_block_size,
            aes_block_count: self.aes_block_count,
        }
    }
}

/// Big-endian 128-bit AES-128-CTR keystream generator matching Go `cipher.NewCTR`.
pub struct CtrStream {
    block: Arc<Aes128>,
    iv: [u8; AES_BLOCK_SIZE],
    keystream: [u8; AES_BLOCK_SIZE],
    ks_pos: usize,
}

impl CtrStream {
    // glue: Go cipher.Stream.XORKeyStream (in-place)
    pub fn xor_key_stream(&mut self, data: &mut [u8]) {
        for byte in data.iter_mut() {
            if self.ks_pos == AES_BLOCK_SIZE {
                let mut block = aes::Block::from(self.iv);
                self.block.encrypt_block(&mut block);
                self.keystream.copy_from_slice(&block);
                // Big-endian 128-bit counter increment (matches Go crypto/cipher/ctr.go).
                let next = u128::from_be_bytes(self.iv).wrapping_add(1);
                self.iv = next.to_be_bytes();
                self.ks_pos = 0;
            }
            *byte ^= self.keystream[self.ks_pos];
            self.ks_pos += 1;
        }
    }
}

/// Returns a [`CtrCipher`] using [`DEFAULT_ENCRYPT_BLOCK_SIZE`] (1024 bytes).
// go: NewCtrCipher L1
pub fn new_ctr_cipher() -> io::Result<CtrCipher> {
    new_ctr_cipher_with_block_size(DEFAULT_ENCRYPT_BLOCK_SIZE)
}

/// Returns a [`CtrCipher`] with a custom `encrypt_block_size` (must be a positive multiple of 16).
// go: NewCtrCipherWithBlockSize L1
pub fn new_ctr_cipher_with_block_size(encrypt_block_size: i64) -> io::Result<CtrCipher> {
    let mut key = [0u8; AES_BLOCK_SIZE];
    getrandom::fill(&mut key).map_err(|e| io::Error::other(e.to_string()))?;
    let block = Aes128::new_from_slice(&key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    if encrypt_block_size <= 0 || encrypt_block_size % (AES_BLOCK_SIZE as i64) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            ERR_INVALID_BLOCK_SIZE,
        ));
    }
    let mut nonce_bytes = [0u8; 8];
    getrandom::fill(&mut nonce_bytes).map_err(|e| io::Error::other(e.to_string()))?;
    // Match Go `rand.Int(rand.Reader, big.NewInt(math.MaxInt64))`: non-negative 63-bit nonce.
    let nonce = u64::from_be_bytes(nonce_bytes) & (i64::MAX as u64);
    Ok(CtrCipher {
        block: Arc::new(block),
        nonce,
        encrypt_block_size,
        aes_block_count: encrypt_block_size / (AES_BLOCK_SIZE as i64),
    })
}

impl CtrCipher {
    /// Returns a [`CtrStream`] positioned at AES block counter `counter`.
    // go: CtrCipher.stream L1
    pub fn stream(&self, counter: u64) -> CtrStream {
        let mut iv = [0u8; AES_BLOCK_SIZE];
        iv[..8].copy_from_slice(&self.nonce.to_be_bytes());
        iv[8..].copy_from_slice(&counter.to_be_bytes());
        CtrStream {
            block: Arc::clone(&self.block),
            iv,
            keystream: [0u8; AES_BLOCK_SIZE],
            ks_pos: AES_BLOCK_SIZE,
        }
    }

    // glue: accessor for block size
    pub fn encrypt_block_size(&self) -> i64 {
        self.encrypt_block_size
    }
}

/// Encrypts buffered blocks using AES-128-CTR before writing to the underlying [`WriteCloser`].
pub struct Writer<W: WriteCloser> {
    err: Option<(io::ErrorKind, String)>,
    w: W,
    cipher_stream: CtrStream,
    buf: Vec<u8>,
    flushed_user_data_cnt: i64,
    n: usize,
}

/// Returns a new encrypting [`Writer`] wrapping `w` with `ctr_cipher`.
// go: NewWriter L1
pub fn new_writer<W: WriteCloser>(w: W, ctr_cipher: CtrCipher) -> Writer<W> {
    let cipher_stream = ctr_cipher.stream(0);
    let buf = vec![0u8; ctr_cipher.encrypt_block_size as usize];
    Writer {
        err: None,
        w,
        cipher_stream,
        buf,
        flushed_user_data_cnt: 0,
        n: 0,
    }
}

impl<W: WriteCloser> Writer<W> {
    // glue: sticky error reconstruction
    fn sticky_err(&self) -> Option<io::Error> {
        self.err
            .as_ref()
            .map(|(kind, msg)| io::Error::new(*kind, msg.clone()))
    }

    /// Returns how many bytes are unused in the encryption buffer.
    // go: Writer.AvailableSize L1
    pub fn available_size(&self) -> usize {
        self.buf.len() - self.n
    }

    /// Returns the number of plaintext bytes buffered and not yet flushed.
    // go: Writer.Buffered L1
    pub fn buffered(&self) -> usize {
        self.n
    }

    /// Encrypts and writes all buffered data to the underlying writer.
    // go: Writer.Flush L1
    pub fn flush_buf(&mut self) -> io::Result<()> {
        if let Some(err) = self.sticky_err() {
            return Err(err);
        }
        if self.n == 0 {
            return Ok(());
        }
        self.cipher_stream.xor_key_stream(&mut self.buf[..self.n]);
        let mut written = 0usize;
        while written < self.n {
            match self.w.write(&self.buf[written..self.n]) {
                Ok(0) => {
                    self.flushed_user_data_cnt += written as i64;
                    let err = io::Error::new(io::ErrorKind::WriteZero, "short write");
                    self.err = Some((err.kind(), err.to_string()));
                    return Err(err);
                }
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    self.flushed_user_data_cnt += written as i64;
                    self.err = Some((e.kind(), e.to_string()));
                    return Err(e);
                }
            }
        }
        self.flushed_user_data_cnt += written as i64;
        self.n = 0;
        Ok(())
    }

    /// Returns the buffered plaintext slice not yet flushed to disk.
    // go: Writer.GetCache L1
    pub fn get_cache(&self) -> &[u8] {
        &self.buf[..self.n]
    }

    /// Returns the byte offset of the unflushed cache in the logical encrypted stream.
    // go: Writer.GetCacheDataOffset L1
    pub fn get_cache_data_offset(&self) -> i64 {
        self.flushed_user_data_cnt
    }
}

impl<W: WriteCloser> io::Write for Writer<W> {
    // go: Writer.Write L1
    fn write(&mut self, mut p: &[u8]) -> io::Result<usize> {
        if let Some(err) = self.sticky_err() {
            return Err(err);
        }
        let mut total = 0usize;
        while p.len() > self.available_size() && self.err.is_none() {
            let copied = self.available_size().min(p.len());
            self.buf[self.n..self.n + copied].copy_from_slice(&p[..copied]);
            self.n += copied;
            self.flush_buf()?;
            total += copied;
            p = &p[copied..];
        }
        let copied = p.len();
        self.buf[self.n..self.n + copied].copy_from_slice(p);
        self.n += copied;
        total += copied;
        Ok(total)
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

/// Random-access decrypting reader for AES-128-CTR encrypted spill files.
pub struct Reader<R: ReadAt> {
    r: R,
    cipher: CtrCipher,
}

/// Returns a new decrypting [`Reader`] wrapping `r` with `ctr_cipher`.
// go: NewReader L1
pub fn new_reader<R: ReadAt>(r: R, ctr_cipher: CtrCipher) -> Reader<R> {
    Reader {
        r,
        cipher: ctr_cipher,
    }
}

impl<R: ReadAt> ReadAt for Reader<R> {
    // go: Reader.ReadAt L1
    fn read_at(&self, mut p: &mut [u8], off: u64) -> io::Result<usize> {
        if p.is_empty() {
            return Ok(0);
        }
        let block_size = self.cipher.encrypt_block_size as u64;
        let mut offset = (off % block_size) as usize;
        let counter = (off / block_size) * (self.cipher.aes_block_count as u64);
        let mut cursor = off - offset as u64;

        let mut buf = vec![0u8; block_size as usize];
        let mut cipher_stream = self.cipher.stream(counter);
        let mut n = 0usize;

        while !p.is_empty() {
            let read_num = self.r.read_at(&mut buf, cursor)?;
            if read_num == 0 {
                return Ok(n);
            }
            cursor += read_num as u64;
            cipher_stream.xor_key_stream(&mut buf[..read_num]);
            if offset > read_num {
                return Ok(n);
            }
            let avail = read_num - offset;
            let copied_num = p.len().min(avail);
            p[..copied_num].copy_from_slice(&buf[offset..offset + copied_num]);
            n += copied_num;
            p = &mut p[copied_num..];
            offset = 0;
            if read_num < buf.len() {
                break;
            }
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;

    use parking_lot::Mutex;

    use super::*;
    use crate::checksum;

    #[derive(Clone, Default)]
    struct MemFile {
        buf: Arc<Mutex<Vec<u8>>>,
    }

    impl io::Write for MemFile {
        fn write(&mut self, p: &[u8]) -> io::Result<usize> {
            self.buf.lock().extend_from_slice(p);
            Ok(p.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl WriteCloser for MemFile {
        fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl ReadAt for MemFile {
        fn read_at(&self, p: &mut [u8], off: u64) -> io::Result<usize> {
            let g = self.buf.lock();
            let off = off as usize;
            if off >= g.len() {
                return Ok(0);
            }
            let n = p.len().min(g.len() - off);
            p[..n].copy_from_slice(&g[off..off + n]);
            Ok(n)
        }
    }

    #[test]
    fn invalid_block_size_rejected() {
        assert_eq!(
            new_ctr_cipher_with_block_size(15)
                .err()
                .unwrap()
                .to_string(),
            ERR_INVALID_BLOCK_SIZE
        );
        assert_eq!(
            new_ctr_cipher_with_block_size(0).err().unwrap().to_string(),
            ERR_INVALID_BLOCK_SIZE
        );
        assert_eq!(
            new_ctr_cipher_with_block_size(-16)
                .err()
                .unwrap()
                .to_string(),
            ERR_INVALID_BLOCK_SIZE
        );
        assert!(new_ctr_cipher_with_block_size(16).is_ok());
    }

    #[test]
    fn aes_ctr_read_at_all_layer_combinations_and_ciphertext_differs() {
        let ctr1 = new_ctr_cipher().unwrap();
        let ctr2 = new_ctr_cipher().unwrap();
        let data = "0123456789".repeat(510).into_bytes();

        // Case 1: encrypt only
        let f = MemFile::default();
        let mut w = new_writer(f.clone(), ctr1.clone());
        let n1 = w.write(&data).unwrap();
        let n2 = w.write(&data).unwrap();
        w.close().unwrap();

        // Ciphertext on disk must not contain the plaintext pattern.
        let raw = f.buf.lock().clone();
        assert_eq!(raw.len(), n1 + n2);
        assert!(
            !raw.windows(10).any(|win| win == b"0123456789"),
            "ciphertext unexpectedly contains plaintext pattern"
        );

        let r = new_reader(f, ctr1.clone());
        assert_read_at(&r, n1 + n2);

        // Case 2: checksum -> encrypt -> file (production SpillFile stack)
        let f = MemFile::default();
        let mut w = checksum::new_writer(new_writer(f.clone(), ctr1.clone()));
        let n1 = w.write(&data).unwrap();
        let n2 = w.write(&data).unwrap();
        w.close().unwrap();
        let r = checksum::new_reader(new_reader(f, ctr1.clone()));
        assert_read_at(&r, n1 + n2);

        // Case 3: encrypt -> checksum -> file
        let f = MemFile::default();
        let mut w = new_writer(checksum::new_writer(f.clone()), ctr1.clone());
        let n1 = w.write(&data).unwrap();
        let n2 = w.write(&data).unwrap();
        w.close().unwrap();
        let r = new_reader(checksum::new_reader(f), ctr1.clone());
        assert_read_at(&r, n1 + n2);

        // Case 4: encrypt(ctr2) -> encrypt(ctr1) -> file
        let f = MemFile::default();
        let mut w = new_writer(new_writer(f.clone(), ctr1.clone()), ctr2.clone());
        let n1 = w.write(&data).unwrap();
        let n2 = w.write(&data).unwrap();
        w.close().unwrap();
        let r = new_reader(new_reader(f, ctr1), ctr2);
        assert_read_at(&r, n1 + n2);
    }

    fn assert_read_at<R: ReadAt>(r: &R, total: usize) {
        let mut buf = [0u8; 10];
        assert_eq!(r.read_at(&mut buf, 0).unwrap(), 10);
        assert_eq!(&buf, b"0123456789");

        let mut buf = [0u8; 10];
        assert_eq!(r.read_at(&mut buf, 5).unwrap(), 10);
        assert_eq!(&buf, b"5678901234");

        // Block boundary 1024B & 16B offsets.
        for off in [15u64, 16, 17, 1020, 1023, 1024, 1025, 2047, 2048] {
            let mut buf = [0u8; 19];
            assert_eq!(r.read_at(&mut buf, off).unwrap(), 19);
            let expected: Vec<u8> = (off..off + 19).map(|i| b'0' + (i % 10) as u8).collect();
            assert_eq!(buf.as_slice(), expected.as_slice(), "mismatch at off={off}");
        }

        let mut buf = [0u8; 10];
        assert_eq!(r.read_at(&mut buf, (total - 5) as u64).unwrap(), 5);
        assert_eq!(&buf, b"56789\0\0\0\0\0");
    }
}
