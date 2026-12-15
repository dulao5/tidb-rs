//! go-file: pkg/util/encrypt/aes.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/encrypt/aes.go` (D00.3, 24 functions):
//! MySQL AES key derivation, PKCS#7 padding/unpadding, and AES ECB/CBC/OFB/CTR/CFB-128 modes.

use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{Aes128, Aes192, Aes256};
use tidb_base::{Error, errors};

/// AES block size in bytes (`crypto/aes.BlockSize`).
pub const AES_BLOCK_SIZE: usize = 16;

/// AES block cipher supporting 128-, 192-, and 256-bit keys (`crypto/aes.NewCipher`).
// glue: RustCrypto AES-128/192/256 block cipher wrapper matching Go crypto/aes.NewCipher
enum AesCipher {
    Aes128(Aes128),
    Aes192(Aes192),
    Aes256(Aes256),
}

impl AesCipher {
    // glue: key-length dispatch for crypto/aes.NewCipher
    fn new(key: &[u8]) -> Result<Self, Error> {
        match key.len() {
            16 => Ok(Self::Aes128(
                Aes128::new_from_slice(key).expect("16-byte AES-128 key"),
            )),
            24 => Ok(Self::Aes192(
                Aes192::new_from_slice(key).expect("24-byte AES-192 key"),
            )),
            32 => Ok(Self::Aes256(
                Aes256::new_from_slice(key).expect("32-byte AES-256 key"),
            )),
            n => Err(errors::new(format!("crypto/aes: invalid key size {n}"))),
        }
    }

    // glue: crypto/cipher.Block.BlockSize
    fn block_size(&self) -> usize {
        AES_BLOCK_SIZE
    }

    // glue: crypto/cipher.Block.Encrypt
    fn encrypt_block(&self, block: &mut [u8; AES_BLOCK_SIZE]) {
        let ga = aes::Block::from_mut_slice(block);
        match self {
            Self::Aes128(c) => c.encrypt_block(ga),
            Self::Aes192(c) => c.encrypt_block(ga),
            Self::Aes256(c) => c.encrypt_block(ga),
        }
    }

    // glue: crypto/cipher.Block.Decrypt
    fn decrypt_block(&self, block: &mut [u8; AES_BLOCK_SIZE]) {
        let ga = aes::Block::from_mut_slice(block);
        match self {
            Self::Aes128(c) => c.decrypt_block(ga),
            Self::Aes192(c) => c.decrypt_block(ga),
            Self::Aes256(c) => c.decrypt_block(ga),
        }
    }
}

/// Minimal `crypto/cipher.BlockMode` trait for `aesEncrypt` / `aesDecrypt`.
// glue: Go crypto/cipher.BlockMode interface
trait BlockMode {
    // glue: Go crypto/cipher.BlockMode.BlockSize
    fn block_size(&self) -> usize;
    // glue: Go crypto/cipher.BlockMode.CryptBlocks
    fn crypt_blocks(&mut self, dst: &mut [u8], src: &[u8]);
}

struct Ecb {
    b: AesCipher,
    block_size: usize,
}

// go: newECB L1
fn new_ecb(b: AesCipher) -> Ecb {
    let block_size = b.block_size();
    Ecb { b, block_size }
}

struct EcbEncrypter(Ecb);

impl BlockMode for EcbEncrypter {
    // go: ecbEncrypter.BlockSize L1
    fn block_size(&self) -> usize {
        self.0.block_size
    }

    // go: ecbEncrypter.CryptBlocks L1
    fn crypt_blocks(&mut self, mut dst: &mut [u8], mut src: &[u8]) {
        assert!(
            src.len().is_multiple_of(self.0.block_size),
            "ECBEncrypter: input not full blocks"
        );
        assert!(
            dst.len() >= src.len(),
            "ECBEncrypter: output smaller than input"
        );
        let bs = self.0.block_size;
        while !src.is_empty() {
            let mut block = [0u8; AES_BLOCK_SIZE];
            block.copy_from_slice(&src[..bs]);
            self.0.b.encrypt_block(&mut block);
            dst[..bs].copy_from_slice(&block);
            src = &src[bs..];
            dst = &mut dst[bs..];
        }
    }
}

// go: newECBEncrypter L1
fn new_ecb_encrypter(b: AesCipher) -> EcbEncrypter {
    EcbEncrypter(new_ecb(b))
}

struct EcbDecrypter(Ecb);

impl BlockMode for EcbDecrypter {
    // go: ecbDecrypter.BlockSize L1
    fn block_size(&self) -> usize {
        self.0.block_size
    }

    // go: ecbDecrypter.CryptBlocks L1
    fn crypt_blocks(&mut self, mut dst: &mut [u8], mut src: &[u8]) {
        assert!(
            src.len().is_multiple_of(self.0.block_size),
            "ECBDecrypter: input not full blocks"
        );
        assert!(
            dst.len() >= src.len(),
            "ECBDecrypter: output smaller than input"
        );
        let bs = self.0.block_size;
        while !src.is_empty() {
            let mut block = [0u8; AES_BLOCK_SIZE];
            block.copy_from_slice(&src[..bs]);
            self.0.b.decrypt_block(&mut block);
            dst[..bs].copy_from_slice(&block);
            src = &src[bs..];
            dst = &mut dst[bs..];
        }
    }
}

// go: newECBDecrypter L1
fn new_ecb_decrypter(b: AesCipher) -> EcbDecrypter {
    EcbDecrypter(new_ecb(b))
}

// glue: Go crypto/cipher.NewCBCEncrypter
struct CbcEncrypter {
    b: AesCipher,
    iv: [u8; AES_BLOCK_SIZE],
}

impl CbcEncrypter {
    // glue: Go crypto/cipher.NewCBCEncrypter
    fn new(b: AesCipher, iv: &[u8]) -> Self {
        assert_eq!(
            iv.len(),
            AES_BLOCK_SIZE,
            "cipher.NewCBCEncrypter: IV length must equal block size"
        );
        let mut iv_arr = [0u8; AES_BLOCK_SIZE];
        iv_arr.copy_from_slice(iv);
        Self { b, iv: iv_arr }
    }
}

impl BlockMode for CbcEncrypter {
    // glue: CBC BlockMode.BlockSize
    fn block_size(&self) -> usize {
        AES_BLOCK_SIZE
    }

    // glue: CBC BlockMode.CryptBlocks
    fn crypt_blocks(&mut self, dst: &mut [u8], src: &[u8]) {
        assert!(
            src.len().is_multiple_of(AES_BLOCK_SIZE),
            "crypto/cipher: input not full blocks"
        );
        assert!(
            dst.len() >= src.len(),
            "crypto/cipher: output smaller than input"
        );
        let (src_chunks, _) = src.as_chunks::<AES_BLOCK_SIZE>();
        let (dst_chunks, _) = dst.as_chunks_mut::<AES_BLOCK_SIZE>();
        for (src_chunk, dst_chunk) in src_chunks.iter().zip(dst_chunks.iter_mut()) {
            let mut block = [0u8; AES_BLOCK_SIZE];
            for j in 0..AES_BLOCK_SIZE {
                block[j] = src_chunk[j] ^ self.iv[j];
            }
            self.b.encrypt_block(&mut block);
            *dst_chunk = block;
            self.iv = block;
        }
    }
}

// glue: Go crypto/cipher.NewCBCDecrypter
struct CbcDecrypter {
    b: AesCipher,
    iv: [u8; AES_BLOCK_SIZE],
}

impl CbcDecrypter {
    // glue: Go crypto/cipher.NewCBCDecrypter
    fn new(b: AesCipher, iv: &[u8]) -> Self {
        assert_eq!(
            iv.len(),
            AES_BLOCK_SIZE,
            "cipher.NewCBCDecrypter: IV length must equal block size"
        );
        let mut iv_arr = [0u8; AES_BLOCK_SIZE];
        iv_arr.copy_from_slice(iv);
        Self { b, iv: iv_arr }
    }
}

impl BlockMode for CbcDecrypter {
    // glue: CBC BlockMode.BlockSize
    fn block_size(&self) -> usize {
        AES_BLOCK_SIZE
    }

    // glue: CBC BlockMode.CryptBlocks
    fn crypt_blocks(&mut self, dst: &mut [u8], src: &[u8]) {
        assert!(
            src.len().is_multiple_of(AES_BLOCK_SIZE),
            "crypto/cipher: input not full blocks"
        );
        assert!(
            dst.len() >= src.len(),
            "crypto/cipher: output smaller than input"
        );
        let (src_chunks, _) = src.as_chunks::<AES_BLOCK_SIZE>();
        let (dst_chunks, _) = dst.as_chunks_mut::<AES_BLOCK_SIZE>();
        for (src_chunk, dst_chunk) in src_chunks.iter().zip(dst_chunks.iter_mut()) {
            let ct = *src_chunk;
            let mut block = ct;
            self.b.decrypt_block(&mut block);
            for j in 0..AES_BLOCK_SIZE {
                dst_chunk[j] = block[j] ^ self.iv[j];
            }
            self.iv = ct;
        }
    }
}

/// Pads `data` using PKCS#7 (RFC 2315).
// go: PKCS7Pad L1
pub fn pkcs7_pad(data: &[u8], block_size: usize) -> Result<Vec<u8>, Error> {
    let length = data.len();
    let pad_len = block_size - (length % block_size);
    let mut out = Vec::with_capacity(length + pad_len);
    out.extend_from_slice(data);
    out.resize(length + pad_len, pad_len as u8);
    Ok(out)
}

/// Unpads `data` using PKCS#7 (RFC 2315).
// go: PKCS7Unpad L1
pub fn pkcs7_unpad(data: &[u8], block_size: usize) -> Result<Vec<u8>, Error> {
    let length = data.len();
    if length == 0 {
        return Err(errors::new("Invalid padding size"));
    }
    if !length.is_multiple_of(block_size) {
        return Err(errors::new("Invalid padding size"));
    }
    let pad = data[length - 1];
    let pad_len = usize::from(pad);
    if pad_len > block_size || pad_len == 0 {
        return Err(errors::new("Invalid padding size"));
    }
    for &v in &data[length - pad_len..length - 1] {
        if v != pad {
            return Err(errors::new("Invalid padding"));
        }
    }
    Ok(data[..length - pad_len].to_vec())
}

/// Encrypts `data` using AES-ECB with PKCS#7 padding.
// go: AESEncryptWithECB L1
pub fn aes_encrypt_with_ecb(data: &[u8], key: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    let mut mode = new_ecb_encrypter(cb);
    aes_encrypt(data, &mut mode)
}

/// Decrypts `crypt_str` using AES-ECB with PKCS#7 unpadding.
// go: AESDecryptWithECB L1
pub fn aes_decrypt_with_ecb(crypt_str: &[u8], key: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    let mut mode = new_ecb_decrypter(cb);
    aes_decrypt(crypt_str, &mut mode)
}

/// Derives an AES key of `block_size` bytes from `key` using the MySQL XOR folding algorithm.
// go: DeriveKeyMySQL L1
pub fn derive_key_mysql(key: &[u8], block_size: usize) -> Vec<u8> {
    let mut r_key = vec![0u8; block_size];
    let mut r_idx = 0;
    for &k in key {
        if r_idx == block_size {
            r_idx = 0;
        }
        r_key[r_idx] ^= k;
        r_idx += 1;
    }
    r_key
}

/// Encrypts `data` using AES-CBC with PKCS#7 padding.
// go: AESEncryptWithCBC L1
pub fn aes_encrypt_with_cbc(data: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    let mut mode = CbcEncrypter::new(cb, iv);
    aes_encrypt(data, &mut mode)
}

/// Decrypts `crypt_str` using AES-CBC with PKCS#7 unpadding.
// go: AESDecryptWithCBC L1
pub fn aes_decrypt_with_cbc(crypt_str: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    let mut mode = CbcDecrypter::new(cb, iv);
    aes_decrypt(crypt_str, &mut mode)
}

// go: aesCryptWithOFB L1
fn aes_crypt_with_ofb(src: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    assert_eq!(
        iv.len(),
        AES_BLOCK_SIZE,
        "cipher.NewOFB: IV length must equal block size"
    );
    let mut state = [0u8; AES_BLOCK_SIZE];
    state.copy_from_slice(iv);
    let mut crypt_str = Vec::with_capacity(src.len());
    for chunk in src.chunks(AES_BLOCK_SIZE) {
        cb.encrypt_block(&mut state);
        for (j, &b) in chunk.iter().enumerate() {
            crypt_str.push(b ^ state[j]);
        }
    }
    Ok(crypt_str)
}

/// Encrypts `plain_str` using AES-OFB.
// go: AESEncryptWithOFB L1
pub fn aes_encrypt_with_ofb(plain_str: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    aes_crypt_with_ofb(plain_str, key, iv)
}

/// Decrypts `cipher_str` using AES-OFB.
// go: AESDecryptWithOFB L1
pub fn aes_decrypt_with_ofb(cipher_str: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    aes_crypt_with_ofb(cipher_str, key, iv)
}

// go: aesCryptWithCTR L1
fn aes_crypt_with_ctr(src: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    assert_eq!(
        iv.len(),
        AES_BLOCK_SIZE,
        "cipher.NewCTR: IV length must equal block size"
    );
    let mut iv_arr = [0u8; AES_BLOCK_SIZE];
    iv_arr.copy_from_slice(iv);
    let mut counter = u128::from_be_bytes(iv_arr);
    let mut crypt_str = Vec::with_capacity(src.len());
    for chunk in src.chunks(AES_BLOCK_SIZE) {
        let mut ks = counter.to_be_bytes();
        cb.encrypt_block(&mut ks);
        counter = counter.wrapping_add(1);
        for (j, &b) in chunk.iter().enumerate() {
            crypt_str.push(b ^ ks[j]);
        }
    }
    Ok(crypt_str)
}

/// Encrypts `plain_str` using AES-CTR.
// go: AESEncryptWithCTR L1
pub fn aes_encrypt_with_ctr(plain_str: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    aes_crypt_with_ctr(plain_str, key, iv)
}

/// Decrypts `crypted_str` using AES-CTR.
// go: AESDecryptWithCTR L1
pub fn aes_decrypt_with_ctr(crypted_str: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    aes_crypt_with_ctr(crypted_str, key, iv)
}

/// Encrypts `src` using AES-CFB-128 (`crypto/cipher.NewCFBEncrypter`).
// go: AESEncryptWithCFB L1
pub fn aes_encrypt_with_cfb(src: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    assert_eq!(
        iv.len(),
        AES_BLOCK_SIZE,
        "cipher.NewCFBEncrypter: IV length must equal block size"
    );
    let mut prev = [0u8; AES_BLOCK_SIZE];
    prev.copy_from_slice(iv);
    let mut crypted = Vec::with_capacity(src.len());
    for chunk in src.chunks(AES_BLOCK_SIZE) {
        let mut ks = prev;
        cb.encrypt_block(&mut ks);
        for (j, &b) in chunk.iter().enumerate() {
            let c = b ^ ks[j];
            crypted.push(c);
            prev[j] = c;
        }
    }
    Ok(crypted)
}

/// Decrypts `crypt_str` using AES-CFB-128 (`crypto/cipher.NewCFBDecrypter`).
// go: AESDecryptWithCFB L1
pub fn aes_decrypt_with_cfb(crypt_str: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>, Error> {
    let cb = AesCipher::new(key)?;
    assert_eq!(
        iv.len(),
        AES_BLOCK_SIZE,
        "cipher.NewCFBDecrypter: IV length must equal block size"
    );
    let mut prev = [0u8; AES_BLOCK_SIZE];
    prev.copy_from_slice(iv);
    let mut dst = Vec::with_capacity(crypt_str.len());
    for chunk in crypt_str.chunks(AES_BLOCK_SIZE) {
        let mut ks = prev;
        cb.encrypt_block(&mut ks);
        for (j, &c) in chunk.iter().enumerate() {
            dst.push(c ^ ks[j]);
            prev[j] = c;
        }
    }
    Ok(dst)
}

// go: aesDecrypt L1
fn aes_decrypt(crypt_str: &[u8], mode: &mut dyn BlockMode) -> Result<Vec<u8>, Error> {
    let block_size = mode.block_size();
    if !crypt_str.len().is_multiple_of(block_size) {
        return Err(errors::new("Corrupted data"));
    }
    let mut data = vec![0u8; crypt_str.len()];
    mode.crypt_blocks(&mut data, crypt_str);
    pkcs7_unpad(&data, block_size)
}

// go: aesEncrypt L1
fn aes_encrypt(data: &[u8], mode: &mut dyn BlockMode) -> Result<Vec<u8>, Error> {
    let block_size = mode.block_size();
    let padded = pkcs7_pad(data, block_size)?;
    let mut crypted = vec![0u8; padded.len()];
    mode.crypt_blocks(&mut crypted, &padded);
    Ok(crypted)
}
