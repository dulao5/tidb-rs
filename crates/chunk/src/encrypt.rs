//! go-file: pkg/util/encrypt/aes_layer.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/encrypt/aes_layer.go` (block D00.3, ported whole into its
//! lowest user `tidb-chunk`, N0 rank 3): 1024-byte AES-128-CTR stream encryption layer for
//! temporary spill files, backed by RustCrypto `ctr::Ctr128BE<Aes128>`.

use std::io;

use aes::Aes128;
use cipher::{KeyIvInit, StreamCipher, StreamCipherSeek};

use crate::checksum::{ReadAt, WriteCloser};

type Aes128Ctr128BE = ctr::Ctr128BE<Aes128>;

/// Default encrypt block size in bytes (64 AES-128 blocks).
pub const DEFAULT_ENCRYPT_BLOCK_SIZE: i64 = 1024;
const AES_BLOCK_SIZE: usize = 16;

/// Exact Go `errInvalidBlockSize` message (`pkg/util/encrypt/aes_layer.go:28`).
pub const ERR_INVALID_BLOCK_SIZE: &str = "invalid encrypt block size";

/// Encrypts and decrypts spill file streams using AES-128 in 128-bit big-endian counter (CTR)
/// mode (`ctr::Ctr128BE<Aes128>`), matching Go's `crypto/cipher.NewCTR` byte-for-byte.
///
/// Intentionally does not implement `Debug` so key material and nonces are never logged.
#[derive(Clone)]
pub struct CtrCipher {
    key: [u8; AES_BLOCK_SIZE],
    nonce: u64,
    encrypt_block_size: i64,
    aes_block_count: i64,
}

/// Wrapper around audited RustCrypto `ctr::Ctr128BE<Aes128>` exposing Go `cipher.Stream` semantics.
pub struct CtrStream {
    inner: Aes128Ctr128BE,
}

impl CtrStream {
    // glue: Go cipher.Stream.XORKeyStream (in-place)
    pub fn xor_key_stream(&mut self, data: &mut [u8]) {
        self.inner.apply_keystream(data);
    }

    // glue: seek stream position by byte offset relative to initial IV
    pub fn seek_bytes(&mut self, byte_offset: u128) {
        self.inner.seek(byte_offset);
    }
}

/// Returns a [`CtrCipher`] using [`DEFAULT_ENCRYPT_BLOCK_SIZE`] (1024 bytes).
// go: NewCtrCipher L1
pub fn new_ctr_cipher() -> io::Result<CtrCipher> {
    new_ctr_cipher_with_block_size(DEFAULT_ENCRYPT_BLOCK_SIZE)
}

/// Returns a [`CtrCipher`] with a custom `encrypt_block_size` (must be a positive multiple of 16).
// go: NewCtrCipherWithBlockSize L2 (also rejects encrypt_block_size <= 0 to prevent division by zero in Reader::read_at)
pub fn new_ctr_cipher_with_block_size(encrypt_block_size: i64) -> io::Result<CtrCipher> {
    let mut key = [0u8; AES_BLOCK_SIZE];
    getrandom::fill(&mut key).map_err(|e| io::Error::other(e.to_string()))?;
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
        key,
        nonce,
        encrypt_block_size,
        aes_block_count: encrypt_block_size / (AES_BLOCK_SIZE as i64),
    })
}

impl CtrCipher {
    /// Returns a [`CtrStream`] positioned at AES block counter `counter` (using `seek` over
    /// `nonce || 0` so 128-bit big-endian counter arithmetic handles carries identically to Go
    /// `crypto/cipher.NewCTR`).
    // go: CtrCipher.stream L1
    pub fn stream(&self, counter: u64) -> CtrStream {
        let mut iv = [0u8; AES_BLOCK_SIZE];
        iv[..8].copy_from_slice(&self.nonce.to_be_bytes());
        let mut inner = Aes128Ctr128BE::new(&self.key.into(), &iv.into());
        if counter != 0 {
            inner.seek(u128::from(counter) * (AES_BLOCK_SIZE as u128));
        }
        CtrStream { inner }
    }

    // glue: accessor for block size
    pub fn encrypt_block_size(&self) -> i64 {
        self.encrypt_block_size
    }

    #[cfg(test)]
    fn from_fixed_parts(key: [u8; AES_BLOCK_SIZE], nonce: u64, encrypt_block_size: i64) -> Self {
        Self {
            key,
            nonce,
            encrypt_block_size,
            aes_block_count: encrypt_block_size / (AES_BLOCK_SIZE as i64),
        }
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

    use cipher::{BlockEncrypt, KeyInit};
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
    fn nist_sp_800_38a_f5_1_ctr_aes128_known_answer_and_low64_carry() {
        // NIST SP 800-38A Appendix F.5.1 (CTR-AES128.Encrypt):
        // Key:     2b7e151628aed2a6abf7158809cf4f3c
        // InitCtr: f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff
        let key: [u8; 16] = [
            0x2b, 0x7e, 0x15, 0x16, 0x28, 0xae, 0xd2, 0xa6, 0xab, 0xf7, 0x15, 0x88, 0x09, 0xcf,
            0x4f, 0x3c,
        ];
        let nonce: u64 = 0xf0f1_f2f3_f4f5_f6f7;
        let counter: u64 = 0xf8f9_fafb_fcfd_feff;
        let plaintext: [u8; 64] = [
            0x6b, 0xc1, 0xbe, 0xe2, 0x2e, 0x40, 0x9f, 0x96, 0xe9, 0x3d, 0x7e, 0x11, 0x73, 0x93,
            0x17, 0x2a, 0xae, 0x2d, 0x8a, 0x57, 0x1e, 0x03, 0xac, 0x9c, 0x9e, 0xb7, 0x6f, 0xac,
            0x45, 0xaf, 0x8e, 0x51, 0x30, 0xc8, 0x1c, 0x46, 0xa3, 0x5c, 0xe4, 0x11, 0xe5, 0xfb,
            0xc1, 0x19, 0x1a, 0x0a, 0x52, 0xef, 0xf6, 0x9f, 0x24, 0x45, 0xdf, 0x4f, 0x9b, 0x17,
            0xad, 0x2b, 0x41, 0x7b, 0xe6, 0x6c, 0x37, 0x10,
        ];
        let expected_ciphertext: [u8; 64] = [
            0x87, 0x4d, 0x61, 0x91, 0xb6, 0x20, 0xe3, 0x26, 0x1b, 0xef, 0x68, 0x64, 0x99, 0x0d,
            0xb6, 0xce, 0x98, 0x06, 0xf6, 0x6b, 0x79, 0x70, 0xfd, 0xff, 0x86, 0x17, 0x18, 0x7b,
            0xb9, 0xff, 0xfd, 0xff, 0x5a, 0xe4, 0xdf, 0x3e, 0xdb, 0xd5, 0xd3, 0x5e, 0x5b, 0x4f,
            0x09, 0x02, 0x0d, 0xb0, 0x3e, 0xab, 0x1e, 0x03, 0x1d, 0xda, 0x2f, 0xbe, 0x03, 0xd1,
            0x79, 0x21, 0x70, 0xa0, 0xf3, 0x00, 0x9c, 0xee,
        ];

        let ctr = CtrCipher::from_fixed_parts(key, nonce, DEFAULT_ENCRYPT_BLOCK_SIZE);
        let mut buf = plaintext;
        let mut stream = ctr.stream(counter);
        stream.xor_key_stream(&mut buf);
        assert_eq!(buf, expected_ciphertext);

        // Also verify byte-split streaming produces the exact same NIST vector.
        let mut split_buf = plaintext;
        let mut stream2 = ctr.stream(counter);
        stream2.xor_key_stream(&mut split_buf[..7]);
        stream2.xor_key_stream(&mut split_buf[7..25]);
        stream2.xor_key_stream(&mut split_buf[25..]);
        assert_eq!(split_buf, expected_ciphertext);

        // Low-64 -> high-64 carry test (matches Go crypto/cipher.NewCTR 128-bit BE increment):
        // Start at nonce = 0x0000000000000001, counter = u64::MAX - 1.
        // Block 0: counter = 0x0000000000000001_fffffffffffffffe
        // Block 1: counter = 0x0000000000000001_ffffffffffffffff
        // Block 2: counter = 0x0000000000000002_0000000000000000 (carry into high 64 bits!)
        let aes = Aes128::new(&key.into());
        let ecb_block = |hi: u64, lo: u64| -> [u8; 16] {
            let mut iv = [0u8; 16];
            iv[..8].copy_from_slice(&hi.to_be_bytes());
            iv[8..].copy_from_slice(&lo.to_be_bytes());
            let mut b = aes::Block::from(iv);
            aes.encrypt_block(&mut b);
            b.into()
        };

        let carry_ctr = CtrCipher::from_fixed_parts(key, 1, DEFAULT_ENCRYPT_BLOCK_SIZE);
        let mut zeros = [0u8; 48];
        carry_ctr.stream(u64::MAX - 1).xor_key_stream(&mut zeros);
        assert_eq!(&zeros[0..16], &ecb_block(1, u64::MAX - 1));
        assert_eq!(&zeros[16..32], &ecb_block(1, u64::MAX));
        assert_eq!(&zeros[32..48], &ecb_block(2, 0));
    }

    #[test]
    fn fixed_key_nonce_read_at_offset_uses_counter_k_times_64() {
        let key: [u8; 16] = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        let nonce: u64 = 0x0123_4567_89ab_cdef;
        let ctr = CtrCipher::from_fixed_parts(key, nonce, DEFAULT_ENCRYPT_BLOCK_SIZE);

        let plaintext: Vec<u8> = (0..4096usize)
            .map(|i| ((i * 31 + 7) & 0xff) as u8)
            .collect();
        let f = MemFile::default();
        let mut w = new_writer(f.clone(), ctr.clone());
        w.write_all(&plaintext).unwrap();
        w.close().unwrap();

        let raw = f.buf.lock().clone();
        assert_eq!(raw.len(), 4096);

        // Independently verify each 1024-byte encrypt block k uses AES block counter k * 64.
        let aes = Aes128::new(&key.into());
        for k in 0..4u64 {
            let block_start = (k * 1024) as usize;
            let mut expected_block = plaintext[block_start..block_start + 1024].to_vec();
            for blk_idx in 0..64u64 {
                let mut iv = [0u8; 16];
                iv[..8].copy_from_slice(&nonce.to_be_bytes());
                iv[8..].copy_from_slice(&(k * 64 + blk_idx).to_be_bytes());
                let mut ks = aes::Block::from(iv);
                aes.encrypt_block(&mut ks);
                let off = (blk_idx * 16) as usize;
                for j in 0..16 {
                    expected_block[off + j] ^= ks[j];
                }
            }
            assert_eq!(
                &raw[block_start..block_start + 1024],
                expected_block.as_slice(),
                "encrypt block k={k} did not use counter k*64"
            );
        }

        // Verify Reader::read_at at arbitrary offsets k*1024 + r decrypts using counter k*64.
        let reader = new_reader(f, ctr);
        for &(k, r, len) in &[
            (0u64, 0usize, 32usize),
            (1, 0, 64),
            (1, 13, 37),
            (2, 1000, 50), // spans block 2 -> block 3
            (3, 511, 200),
        ] {
            let off = k * 1024 + r as u64;
            let mut out = vec![0u8; len];
            assert_eq!(reader.read_at(&mut out, off).unwrap(), len);
            assert_eq!(
                out.as_slice(),
                &plaintext[off as usize..off as usize + len],
                "ReadAt mismatch at k={k}, r={r}, len={len}"
            );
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
