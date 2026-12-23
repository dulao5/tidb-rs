//! go-file: pkg/parser/auth/caching_sha2.go
//! go-file: pkg/parser/auth/mysql_native_password.go
//! go-file: pkg/parser/auth/tidb_sm3.go
//!
//! Cryptographic password verification and hashing helpers for MySQL / TiDB authentication
//! plugins (`mysql_native_password`, `caching_sha2_password`, and `tidb_sm3_password`).
//!
//! Includes a pure-Rust, `#![deny(unsafe_code)]` implementation of the GB/T 32905 SM3
//! cryptographic hash algorithm matching Go `pkg/parser/auth/{tidb_sm3,caching_sha2,mysql_native_password}.go`.

// go-exception: M-STD Sha1Hash (inlined via sha1::Sha1::digest)
// go-exception: M-STD leftRotate (inlined as u32::rotate_left)

use sha1::{Digest as _, Sha1};
use sha2::Sha256;
use subtle::ConstantTimeEq as _;
use tidb_base::{Error, errors, mysql};

/// Number of digest bytes mixed per iteration in SHA-256 / SM3 crypt (`MIXCHARS`).
const MIXCHARS: usize = 32;
/// Salt byte length in `$A$<rounds>$<salt><digest>` hashes (`SALT_LENGTH`).
pub const SALT_LENGTH: usize = 20;
/// Iteration multiplier for `$A$` hex round counts (`ITERATION_MULTIPLIER`).
pub const ITERATION_MULTIPLIER: usize = 1000;
/// Default round multiplier for newly generated `$A$` hashes (5 * 1000 = 5000).
#[cfg(test)]
const DEFAULT_ROUNDS: usize = 5;
/// Upper bound on parsed `$A$` iteration count to prevent CPU DoS from malformed hashes
/// (matches MySQL `MAX_ITERATIONS` = 0xFFF * 1000 = 4,095,000).
const MAX_ITERATIONS: usize = 0xFFF * ITERATION_MULTIPLIER;

const B64T: &[u8; 64] = b"./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

// ---------------------------------------------------------------------------
// mysql_native_password
// ---------------------------------------------------------------------------

/// Decodes a `mysql_native_password` stored hash (`[*]<40 hex chars>`) into 20 raw SHA-1 bytes.
// go: pkg/parser/auth/mysql_native_password.go DecodePassword L1
pub fn decode_password(pwd: &str) -> Result<[u8; 20], Error> {
    let bytes = pwd.as_bytes();
    if bytes.is_empty() {
        return Ok([0u8; 20]);
    }
    let hex_part = bytes.strip_prefix(b"*").unwrap_or(bytes);
    if hex_part.len() != (mysql::PWDHashLen as usize) {
        return Err(errors::new("invalid password hash format"));
    }
    let mut out = [0u8; 20];
    for (i, chunk) in hex_part.as_chunks::<2>().0.iter().enumerate() {
        let hi = hex_nibble(chunk[0]).ok_or_else(|| errors::new("invalid hex in password hash"))?;
        let lo = hex_nibble(chunk[1]).ok_or_else(|| errors::new("invalid hex in password hash"))?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

// glue: ASCII hex nibble decoder
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Encodes a plaintext password as a `mysql_native_password` stored hash (`*<40 UPPER HEX>`).
// go: pkg/parser/auth/mysql_native_password.go EncodePassword L2 (#[cfg(test)]: read-only server verifies stored hashes; SQL PASSWORD() uses EncodePasswordBytes in tidb-expression)
#[cfg(test)]
pub(crate) fn encode_native_password(pwd: &str) -> String {
    if pwd.is_empty() {
        return String::new();
    }
    let stage1 = Sha1::digest(pwd.as_bytes());
    let stage2 = Sha1::digest(stage1);
    let mut out = String::with_capacity(41);
    out.push('*');
    for b in stage2 {
        out.push_str(&format!("{b:02X}"));
    }
    out
}

/// Computes the 20-byte `mysql_native_password` client scramble for `pwd` and `salt`.
// glue: client-side scramble helper (SHA1(pwd) XOR SHA1(salt || SHA1(SHA1(pwd))))
#[cfg(test)]
pub(crate) fn scramble_native_password(salt: &[u8], pwd: &str) -> [u8; 20] {
    let stage1 = Sha1::digest(pwd.as_bytes());
    let stage2 = Sha1::digest(stage1);
    let mut hasher = Sha1::new();
    hasher.update(salt);
    hasher.update(stage2);
    let mask = hasher.finalize();
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = stage1[i] ^ mask[i];
    }
    out
}

/// Verifies a `mysql_native_password` client response against the 20-byte `salt` and
/// 20-byte decoded stored `hpwd` (`SHA1(SHA1(password))`).
// go: pkg/parser/auth/mysql_native_password.go CheckScrambledPassword L1
pub fn check_scrambled_password(salt: &[u8], hpwd: &[u8], auth: &[u8]) -> bool {
    if auth.len() != 20 || hpwd.len() != 20 {
        return false;
    }
    let mut hasher = Sha1::new();
    hasher.update(salt);
    hasher.update(hpwd);
    let mut scramble = hasher.finalize();
    for i in 0..20 {
        scramble[i] ^= auth[i];
    }
    let candidate = Sha1::digest(scramble);
    bool::from(candidate.as_slice().ct_eq(hpwd))
}

// ---------------------------------------------------------------------------
// GB/T 32905 SM3 cryptographic hash (pure Rust, zero unsafe)
// ---------------------------------------------------------------------------

// go: pkg/parser/auth/tidb_sm3.go ff0 L1
#[inline]
fn sm3_ff0(x: u32, y: u32, z: u32) -> u32 {
    x ^ y ^ z
}

// go: pkg/parser/auth/tidb_sm3.go ff1 L1
#[inline]
fn sm3_ff1(x: u32, y: u32, z: u32) -> u32 {
    (x & y) | (x & z) | (y & z)
}

// go: pkg/parser/auth/tidb_sm3.go gg0 L1
#[inline]
fn sm3_gg0(x: u32, y: u32, z: u32) -> u32 {
    x ^ y ^ z
}

// go: pkg/parser/auth/tidb_sm3.go gg1 L1
#[inline]
fn sm3_gg1(x: u32, y: u32, z: u32) -> u32 {
    (x & y) | (!x & z)
}

// go: pkg/parser/auth/tidb_sm3.go p0 L1
#[inline]
fn sm3_p0(x: u32) -> u32 {
    x ^ x.rotate_left(9) ^ x.rotate_left(17)
}

// go: pkg/parser/auth/tidb_sm3.go p1 L1
#[inline]
fn sm3_p1(x: u32) -> u32 {
    x ^ x.rotate_left(15) ^ x.rotate_left(23)
}

/// SM3 initial value `IV` (GB/T 32905 §4.1).
const SM3_IV: [u32; 8] = [
    0x7380_166f,
    0x4914_b2b9,
    0x1724_42d7,
    0xda8a_0600,
    0xa96f_30bc,
    0x1631_38aa,
    0xe38d_ee4d,
    0xb0fb_0e4e,
];

/// Streaming GB/T 32905 SM3 hash state (Go `pkg/parser/auth/tidb_sm3.go` `sm3`).
#[derive(Clone, Debug)]
pub struct Sm3 {
    /// Partial evaluation of V.
    digest: [u32; 8],
    /// Length of the message written so far, in bits.
    length: u64,
    unhandle_msg: Vec<u8>,
    block_size: usize,
    size: usize,
}

impl Sm3 {
    // go: sm3.pad L1
    fn pad(&self) -> Vec<u8> {
        let mut msg = Vec::with_capacity(self.unhandle_msg.len() + 72);
        msg.extend_from_slice(&self.unhandle_msg);
        // Append '1'.
        msg.push(0x80);
        // Append until the resulting message length (in bits) is congruent to 448 (mod 512).
        let block_size = 64;
        while msg.len() % block_size != 56 {
            msg.push(0x00);
        }
        // Append message length.
        msg.extend_from_slice(&self.length.to_be_bytes());
        msg
    }

    /// Compresses every whole 64-byte block of `msg` into a copy of the current digest and
    /// returns it; a trailing partial block is ignored.
    // go: sm3.update L1
    fn update(&self, msg: &[u8]) -> [u32; 8] {
        let mut digest = self.digest;
        let mut w = [0u32; 68];
        let mut w1 = [0u32; 64];

        for block in msg.as_chunks::<64>().0 {
            for i in 0..16 {
                w[i] = u32::from_be_bytes([
                    block[4 * i],
                    block[4 * i + 1],
                    block[4 * i + 2],
                    block[4 * i + 3],
                ]);
            }
            for i in 16..68 {
                w[i] = sm3_p1(w[i - 16] ^ w[i - 9] ^ w[i - 3].rotate_left(15))
                    ^ w[i - 13].rotate_left(7)
                    ^ w[i - 6];
            }
            for i in 0..64 {
                w1[i] = w[i] ^ w[i + 4];
            }

            let [
                mut a1,
                mut b1,
                mut c1,
                mut d1,
                mut e1,
                mut f1,
                mut g1,
                mut h1,
            ] = digest;

            for i in 0..16u32 {
                let a_rot12 = a1.rotate_left(12);
                let ss1 = a_rot12
                    .wrapping_add(e1)
                    .wrapping_add(0x79cc_4519u32.rotate_left(i))
                    .rotate_left(7);
                let ss2 = ss1 ^ a_rot12;
                let tt1 = sm3_ff0(a1, b1, c1)
                    .wrapping_add(d1)
                    .wrapping_add(ss2)
                    .wrapping_add(w1[i as usize]);
                let tt2 = sm3_gg0(e1, f1, g1)
                    .wrapping_add(h1)
                    .wrapping_add(ss1)
                    .wrapping_add(w[i as usize]);
                d1 = c1;
                c1 = b1.rotate_left(9);
                b1 = a1;
                a1 = tt1;
                h1 = g1;
                g1 = f1.rotate_left(19);
                f1 = e1;
                e1 = sm3_p0(tt2);
            }

            for i in 16..64u32 {
                let a_rot12 = a1.rotate_left(12);
                let ss1 = a_rot12
                    .wrapping_add(e1)
                    .wrapping_add(0x7a87_9d8au32.rotate_left(i % 32))
                    .rotate_left(7);
                let ss2 = ss1 ^ a_rot12;
                let tt1 = sm3_ff1(a1, b1, c1)
                    .wrapping_add(d1)
                    .wrapping_add(ss2)
                    .wrapping_add(w1[i as usize]);
                let tt2 = sm3_gg1(e1, f1, g1)
                    .wrapping_add(h1)
                    .wrapping_add(ss1)
                    .wrapping_add(w[i as usize]);
                d1 = c1;
                c1 = b1.rotate_left(9);
                b1 = a1;
                a1 = tt1;
                h1 = g1;
                g1 = f1.rotate_left(19);
                f1 = e1;
                e1 = sm3_p0(tt2);
            }

            digest[0] ^= a1;
            digest[1] ^= b1;
            digest[2] ^= c1;
            digest[3] ^= d1;
            digest[4] ^= e1;
            digest[5] ^= f1;
            digest[6] ^= g1;
            digest[7] ^= h1;
        }

        digest
    }

    /// Returns the hash's underlying block size (64).
    // go: sm3.BlockSize L1
    pub fn block_size(&self) -> usize {
        self.block_size
    }

    /// Returns the number of bytes `sum` returns (32).
    // go: sm3.Size L1
    pub fn size(&self) -> usize {
        self.size
    }

    /// Clears the internal state.
    // go: sm3.Reset L1
    pub fn reset(&mut self) {
        self.digest = SM3_IV;
        self.length = 0;
        self.unhandle_msg = Vec::new();
        self.block_size = 64;
        self.size = 32;
    }

    /// Adds more data to the running hash. Completes a buffered block first, then processes
    /// whole blocks directly from `p` and buffers only the tail, so repeated writes cost time
    /// and memory linear in their own length (not in everything written so far).
    // go: sm3.Write L1
    // go-fix: master commit 54f06aa594 (upstream PR `73240`, R107)
    pub fn write(&mut self, p: &[u8]) -> usize {
        let to_write = p.len();
        self.length = self.length.wrapping_add((p.len() as u64).wrapping_mul(8));
        let mut p = p;
        if !self.unhandle_msg.is_empty() {
            let n = (self.block_size() - self.unhandle_msg.len()).min(p.len());
            self.unhandle_msg.extend_from_slice(&p[..n]);
            p = &p[n..];
            if self.unhandle_msg.len() < self.block_size() {
                return to_write;
            }
            self.digest = self.update(&self.unhandle_msg);
            self.unhandle_msg.clear();
        }
        let n = p.len() / self.block_size() * self.block_size();
        self.digest = self.update(&p[..n]);
        self.unhandle_msg.extend_from_slice(&p[n..]);
        to_write
    }

    /// Returns the current hash without changing the state.
    // go: sm3.Sum L2 (every caller passes nil, so the `in` argument Go writes and appends to is dropped)
    pub fn sum(&self) -> [u8; 32] {
        let msg = self.pad();
        // Finalize.
        let digest = self.update(&msg);
        let mut out = [0u8; 32];
        for (i, word) in digest.iter().enumerate() {
            out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }
}

/// Returns a new SM3 hash state.
// go: NewSM3 L1
pub fn new_sm3() -> Sm3 {
    let mut h = Sm3 {
        digest: SM3_IV,
        length: 0,
        unhandle_msg: Vec::new(),
        block_size: 64,
        size: 32,
    };
    h.reset();
    h
}

/// Computes the 32-byte GB/T 32905 SM3 digest of `input`.
// go: pkg/parser/auth/tidb_sm3.go Sm3Hash L1
pub fn sm3_hash(input: &[u8]) -> [u8; 32] {
    let mut h = new_sm3();
    h.write(input);
    h.sum()
}

/// A running 32-byte hash, the part of Go's `hash.Hash` that `hashCrypt` uses.
// glue: Go passes `func() hash.Hash` (`sha256.New` / `NewSM3`) to `hashCrypt`; this trait is that interface
pub trait Hash32 {
    /// Adds `p` to the running hash.
    fn write(&mut self, p: &[u8]);
    /// Returns the digest of everything written so far.
    fn sum(&self) -> [u8; 32];
}

impl Hash32 for Sm3 {
    // glue: forwards to Sm3::write
    fn write(&mut self, p: &[u8]) {
        Sm3::write(self, p);
    }
    // glue: forwards to Sm3::sum
    fn sum(&self) -> [u8; 32] {
        Sm3::sum(self)
    }
}

impl Hash32 for Sha256 {
    // glue: forwards to sha2::Digest::update
    fn write(&mut self, p: &[u8]) {
        sha2::Digest::update(self, p);
    }
    // glue: finalizes a copy, as Go's hash.Hash.Sum does not change the state
    fn sum(&self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out.copy_from_slice(&self.clone().finalize());
        out
    }
}

/// Returns a new boxed SHA-256 state (Go `sha256.New`), the `new_hash` of `caching_sha2_password`.
// glue: Go passes the standard library's `sha256.New` to `hashCrypt`
pub fn new_sha256_hash() -> Box<dyn Hash32> {
    Box::new(Sha256::new())
}

/// Returns a new boxed SM3 state (Go `NewSM3`), the `new_hash` of `tidb_sm3_password`.
// glue: boxes `new_sm3` as the `hash.Hash` Go's `NewSM3` returns
pub fn new_sm3_hash() -> Box<dyn Hash32> {
    Box::new(new_sm3())
}

/// Computes the 32-byte SHA-256 digest of `input`.
// go: pkg/parser/auth/caching_sha2.go Sha256Hash L1
pub fn sha256_hash(input: &[u8]) -> [u8; 32] {
    let d = Sha256::digest(input);
    let mut out = [0u8; 32];
    out.copy_from_slice(&d);
    out
}

// ---------------------------------------------------------------------------
// caching_sha2_password & tidb_sm3_password ($A$ crypt format)
// ---------------------------------------------------------------------------

// go: pkg/parser/auth/caching_sha2.go b64From24bit L1
fn b64_from_24bit(b0: u8, b1: u8, b2: u8, n: usize, out: &mut Vec<u8>) {
    let mut w = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
    for _ in 0..n {
        out.push(B64T[(w & 0x3f) as usize]);
        w >>= 6;
    }
}

/// Implements the MySQL/TiDB `$A$<rounds>$<salt><b64digest>` SHA-crypt algorithm parameterized
/// by a 32-byte hash function (SHA-256 for `caching_sha2_password`, SM3 for `tidb_sm3_password`).
/// `hash` and `new_hash` must compute the same 32-byte digest. `plaintext` is raw bytes, as a Go
/// `string` is.
// go: pkg/parser/auth/caching_sha2.go hashCrypt L1
// go-fix: master commit 54f06aa594 (upstream PR `73240`, R107)
pub fn hash_crypt(
    plaintext: &[u8],
    salt: &[u8],
    iterations: usize,
    hash: fn(&[u8]) -> [u8; 32],
    new_hash: fn() -> Box<dyn Hash32>,
) -> Vec<u8> {
    let pwd = plaintext;

    // Steps 1-3: digest A input.
    let mut buf_a = Vec::with_capacity(pwd.len().saturating_mul(2) + salt.len() + 64);
    buf_a.extend_from_slice(pwd);
    buf_a.extend_from_slice(salt);

    // Steps 4-8: digest B = H(password || salt || password).
    let mut buf_b = Vec::with_capacity(pwd.len().saturating_mul(2) + salt.len());
    buf_b.extend_from_slice(pwd);
    buf_b.extend_from_slice(salt);
    buf_b.extend_from_slice(pwd);
    let sum_b = hash(&buf_b);

    // Steps 9-10: append sum_b repeating up to len(password).
    let mut rem = pwd.len();
    while rem > MIXCHARS {
        buf_a.extend_from_slice(&sum_b[..MIXCHARS]);
        rem -= MIXCHARS;
    }
    buf_a.extend_from_slice(&sum_b[..rem]);

    // Step 11: bit scan over len(password).
    let mut bits = pwd.len();
    while bits > 0 {
        if bits & 1 == 0 {
            buf_a.extend_from_slice(pwd);
        } else {
            buf_a.extend_from_slice(&sum_b);
        }
        bits >>= 1;
    }

    // Step 12: digest A.
    let mut sum_a = hash(&buf_a);
    buf_a.clear();

    // Steps 13-15: digest DP. Hash the repeated password without materializing
    // len(plaintext)^2 bytes (upstream fix `73240`; v8.5.8 builds the whole buffer, so a
    // pre-auth 200 KB password allocated about 40 GB).
    let mut hasher = new_hash();
    for _ in 0..pwd.len() {
        hasher.write(pwd);
    }
    let sum_dp = hasher.sum();

    // Step 16: byte sequence P.

    let mut p = Vec::with_capacity(pwd.len());
    let mut rem = pwd.len();
    while rem > 0 {
        if rem > MIXCHARS {
            p.extend_from_slice(&sum_dp);
            rem -= MIXCHARS;
        } else {
            p.extend_from_slice(&sum_dp[..rem]);
            rem = 0;
        }
    }

    // Steps 17-20: digest DS and byte sequence S.
    for _ in 0..(16 + usize::from(sum_a[0])) {
        buf_a.extend_from_slice(salt);
    }
    let sum_ds = hash(&buf_a);
    buf_a.clear();

    let mut s = Vec::with_capacity(salt.len());
    let mut rem = salt.len();
    while rem > 0 {
        if rem > MIXCHARS {
            s.extend_from_slice(&sum_ds);
            rem -= MIXCHARS;
        } else {
            s.extend_from_slice(&sum_ds[..rem]);
            rem = 0;
        }
    }

    // Step 21: iterations rounds.
    let mut sum_c = sum_a;
    for i in 0..iterations {
        buf_a.clear();
        if i & 1 != 0 {
            buf_a.extend_from_slice(&p);
        } else {
            buf_a.extend_from_slice(&sum_a);
        }
        if i % 3 != 0 {
            buf_a.extend_from_slice(&s);
        }
        if i % 7 != 0 {
            buf_a.extend_from_slice(&p);
        }
        if i & 1 != 0 {
            buf_a.extend_from_slice(&sum_a);
        } else {
            buf_a.extend_from_slice(&p);
        }
        sum_c = hash(&buf_a);
        sum_a = sum_c;
    }

    // Step 22: format `$A$<3-char upper hex>$<salt><43-char b64>`.
    let mut out = Vec::with_capacity(7 + salt.len() + 43);
    out.extend_from_slice(b"$A$");
    let rounds_hex = format!("{:03X}", iterations / ITERATION_MULTIPLIER);
    out.extend_from_slice(rounds_hex.as_bytes());
    out.push(b'$');
    out.extend_from_slice(salt);

    b64_from_24bit(sum_c[0], sum_c[10], sum_c[20], 4, &mut out);
    b64_from_24bit(sum_c[21], sum_c[1], sum_c[11], 4, &mut out);
    b64_from_24bit(sum_c[12], sum_c[22], sum_c[2], 4, &mut out);
    b64_from_24bit(sum_c[3], sum_c[13], sum_c[23], 4, &mut out);
    b64_from_24bit(sum_c[24], sum_c[4], sum_c[14], 4, &mut out);
    b64_from_24bit(sum_c[15], sum_c[25], sum_c[5], 4, &mut out);
    b64_from_24bit(sum_c[6], sum_c[16], sum_c[26], 4, &mut out);
    b64_from_24bit(sum_c[27], sum_c[7], sum_c[17], 4, &mut out);
    b64_from_24bit(sum_c[18], sum_c[28], sum_c[8], 4, &mut out);
    b64_from_24bit(sum_c[9], sum_c[19], sum_c[29], 4, &mut out);
    b64_from_24bit(0, sum_c[31], sum_c[30], 3, &mut out);

    out
}

/// Checks whether a `caching_sha2_password` or `tidb_sm3_password` stored `$A$` hash matches
/// `password`. Malformed hashes fail closed with `Err(...)`.
// go: pkg/parser/auth/caching_sha2.go CheckHashingPassword L2 (bounds-checks salt length and rejects zero/excessive iterations so malformed `$A$` fails closed without panicking)
pub fn check_hashing_password(pwhash: &[u8], password: &str, plugin: &str) -> Result<bool, Error> {
    let parts: Vec<&[u8]> = pwhash.split(|&b| b == b'$').collect();
    if parts.len() != 4 || !parts[0].is_empty() {
        return Err(errors::new("failed to decode hash parts"));
    }
    if parts[1] != b"A" {
        return Err(errors::new("digest type is incompatible"));
    }
    let iter_str =
        std::str::from_utf8(parts[2]).map_err(|_| errors::new("failed to decode iterations"))?;
    if iter_str.len() != 3 || !iter_str.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(errors::new("failed to decode iterations"));
    }
    let raw_iters = usize::from_str_radix(iter_str, 16)
        .map_err(|_| errors::new("failed to decode iterations"))?;
    let iterations = raw_iters
        .checked_mul(ITERATION_MULTIPLIER)
        .ok_or_else(|| errors::new("failed to decode iterations"))?;
    if iterations == 0 || iterations > MAX_ITERATIONS {
        return Err(errors::new("failed to decode iterations"));
    }
    if parts[3].len() != SALT_LENGTH + 43 {
        return Err(errors::new("failed to decode hash parts"));
    }
    let salt = &parts[3][..SALT_LENGTH];

    let computed = match plugin {
        mysql::AuthCachingSha2Password => hash_crypt(
            password.as_bytes(),
            salt,
            iterations,
            sha256_hash,
            new_sha256_hash,
        ),
        mysql::AuthTiDBSM3Password => hash_crypt(
            password.as_bytes(),
            salt,
            iterations,
            sm3_hash,
            new_sm3_hash,
        ),
        _ => return Err(errors::new("unsupported hashing plugin")),
    };

    Ok(bool::from(pwhash.ct_eq(&computed)))
}

/// Async wrapper around [`check_hashing_password`] that runs the CPU-intensive
/// `password_len × rounds` hashing loop on Tokio's blocking thread pool (`spawn_blocking`)
/// so full authentication never pins an async worker thread (especially under
/// `--runtime-topology no-steal`, `#1293`).
// glue: spawn_blocking wrapper around check_hashing_password (#1293)
pub async fn check_hashing_password_async(
    pwhash: Vec<u8>,
    password: String,
    plugin: String,
) -> Result<bool, Error> {
    tokio::task::spawn_blocking(move || check_hashing_password(&pwhash, &password, &plugin))
        .await
        .map_err(|err| errors::new(format!("password verification task failed: {err}")))?
}

/// Generates a new `$A$005$...` password hash for `caching_sha2_password` or `tidb_sm3_password`.
// go: pkg/parser/auth/caching_sha2.go NewHashPassword L2 (#[cfg(test)]: read-only server verifies stored hashes)
#[cfg(test)]
pub(crate) fn new_hash_password(pwd: &str, plugin: &str) -> String {
    let mut salt = [0u8; SALT_LENGTH];
    getrandom::fill(&mut salt).expect("OS RNG failed in test new_hash_password");
    for b in &mut salt {
        *b &= 0x7f;
        while *b == b'$' || *b == 0 {
            let mut tmp = [0u8; 1];
            getrandom::fill(&mut tmp).expect("OS RNG failed in test new_hash_password");
            *b = tmp[0] & 0x7f;
        }
    }
    let bytes = match plugin {
        mysql::AuthCachingSha2Password => hash_crypt(
            pwd.as_bytes(),
            &salt,
            DEFAULT_ROUNDS * ITERATION_MULTIPLIER,
            sha256_hash,
            new_sha256_hash,
        ),
        mysql::AuthTiDBSM3Password => hash_crypt(
            pwd.as_bytes(),
            &salt,
            DEFAULT_ROUNDS * ITERATION_MULTIPLIER,
            sm3_hash,
            new_sm3_hash,
        ),
        _ => return String::new(),
    };
    String::from_utf8(bytes).expect("7-bit ASCII salt + b64 digest is valid UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_hex(s: &str) -> Vec<u8> {
        s.as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| (hex_nibble(c[0]).unwrap() << 4) | hex_nibble(c[1]).unwrap())
            .collect()
    }

    #[test]
    fn sm3_gb_t_32905_standard_vectors() {
        assert_eq!(
            sm3_hash(b"abc").as_slice(),
            decode_hex("66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0")
                .as_slice()
        );
        assert_eq!(
            sm3_hash(b"abcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcd")
                .as_slice(),
            decode_hex("debe9ff92275b8a138604889c18e5a4d6fdb70e5387e5765293dcba39c0c5732")
                .as_slice()
        );
    }

    #[test]
    fn tidb_sm3_password_go_vector() {
        // Go pkg/parser/auth/tidb_sm3_test.go foobarPwdSM3Hash
        let foobar_sm3 = decode_hex(
            "24412430303524031a69251c34295c4b35167c7f1e5a7b63091349536c72627066426a635061762e556e6c63533159414d7762317261324a5a3047756b4244664177434e3043",
        );
        assert!(check_hashing_password(&foobar_sm3, "foobar", mysql::AuthTiDBSM3Password).unwrap());
        assert!(
            !check_hashing_password(&foobar_sm3, "not_foobar", mysql::AuthTiDBSM3Password).unwrap()
        );

        let generated = new_hash_password("testpwd", mysql::AuthTiDBSM3Password);
        assert_eq!(generated.len(), mysql::SM3PWDHashLen as usize);
        assert!(
            check_hashing_password(generated.as_bytes(), "testpwd", mysql::AuthTiDBSM3Password)
                .unwrap()
        );
    }

    #[test]
    fn caching_sha2_password_go_vector_and_malformed_fail_closed() {
        // Go pkg/parser/auth/caching_sha2.go comment vector for 'foobar'.
        let foobar_sha2 = decode_hex(
            "24412430303524031A69251C34295C4B35167C7F1E5A7B63091349503974624D34504B5A424679354856336868686F52485A736E4A733368786E427575516C73446469496537",
        );
        assert!(
            check_hashing_password(&foobar_sha2, "foobar", mysql::AuthCachingSha2Password).unwrap()
        );
        assert!(
            !check_hashing_password(&foobar_sha2, "wrong", mysql::AuthCachingSha2Password).unwrap()
        );

        // Short / malformed / incompatible digest type / invalid iterations all fail closed.
        assert!(check_hashing_password(b"aaaaaaaa", "x", mysql::AuthCachingSha2Password).is_err());
        assert!(check_hashing_password(b"$A$005$short", "x", mysql::AuthTiDBSM3Password).is_err());
        assert!(
            check_hashing_password(
                b"$B$005$123456789012345678901234567890123456789012345678901234567890123",
                "x",
                mysql::AuthTiDBSM3Password
            )
            .is_err()
        );
        assert!(
            check_hashing_password(
                b"$A$00G$123456789012345678901234567890123456789012345678901234567890123",
                "x",
                mysql::AuthTiDBSM3Password
            )
            .is_err()
        );
        assert!(
            check_hashing_password(
                b"$A$000$123456789012345678901234567890123456789012345678901234567890123",
                "x",
                mysql::AuthTiDBSM3Password
            )
            .is_err()
        );
    }

    /// Go `TestSM3` chunked writes (upstream fix `73240`): feeding the input in chunks of any
    /// size gives the one-shot digest.
    #[test]
    fn sm3_chunked_writes_match_one_shot() {
        for (text, expect) in [
            (
                &b"abc"[..],
                "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0",
            ),
            (
                &b"abcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcd"[..],
                "debe9ff92275b8a138604889c18e5a4d6fdb70e5387e5765293dcba39c0c5732",
            ),
        ] {
            let expect = decode_hex(expect);
            assert_eq!(sm3_hash(text).as_slice(), expect.as_slice());
            for chunk_size in [1usize, 3, 31, 63, 64, 65] {
                let mut h = new_sm3();
                for chunk in text.chunks(chunk_size) {
                    assert_eq!(h.write(chunk), chunk.len());
                }
                assert_eq!(
                    h.sum().as_slice(),
                    expect.as_slice(),
                    "chunk size {chunk_size}"
                );
            }
        }
    }

    /// Go `TestHashCryptCompatibility` (upstream fix `73240`): fixed fixtures with salt
    /// 01234567890123456789 and 1000 rounds, covering digest/block boundaries and byte-oriented
    /// passwords (NUL, UTF-8, invalid UTF-8).
    #[test]
    fn hash_crypt_compatibility_fixtures() {
        let cases: [(usize, &str, &str); 10] = [
            (
                0,
                "$A$001$01234567890123456789DNqfbUS3KF2i3eAp7mzNRoCNpPERpdYQN3rQulIHZjA",
                "$A$001$01234567890123456789QIhtDy6HqozOF2YkdnqZmKm/FimFA/YwhDlrZIhTh8/",
            ),
            (
                1,
                "$A$001$01234567890123456789mn.jPpkj5fgNLGBjhW02eOGU4FYNmuSVCJn4ZhLV6QD",
                "$A$001$01234567890123456789y7/yy2T1er.VDIWjHV4v2.hg1y8Trdwj63QnTaR5OJ6",
            ),
            (
                31,
                "$A$001$01234567890123456789IqMNZ9VR2Mr17N7dAiWB1Q2KvjaI/M2MK34R0CheMT/",
                "$A$001$01234567890123456789Q/b3t9dqfnq3qSkMsSIHyPaiauSh8YojAhu4sDKkpR6",
            ),
            (
                32,
                "$A$001$01234567890123456789H.6MH6ooQ5i/wfQExqCV86vdMMB5.aswRG6oa6oGS52",
                "$A$001$01234567890123456789noOsZ4CEqaBqJbWc4i3DhGF56KXtLShrQO1TKAspEE8",
            ),
            (
                33,
                "$A$001$01234567890123456789Hf2TH6ARa.mRB9YprCQvFcfehFH4zAhn5Jhc/TNgmhA",
                "$A$001$01234567890123456789yZzcfLx2tJrts8.l4kpzAoxLpwhTAh8AkA5/xMsS/36",
            ),
            (
                63,
                "$A$001$01234567890123456789w.7bA9.cpGMq8r.efwn6ks5nzIf3T9hwk7HOlKTiT4/",
                "$A$001$01234567890123456789ZALXIPD6tfilBSDbbS5xqq5tx9c.KAu8U.0Lme.DRp.",
            ),
            (
                64,
                "$A$001$01234567890123456789VFwC5AGFuEe.noCCbST3TEzXE7/ECfBvWfaCZxXu9J4",
                "$A$001$01234567890123456789QTmv3U9Of1BBXmCEtuwZq21GxVbiE61mVnRQ/IZJJ/3",
            ),
            (
                65,
                "$A$001$01234567890123456789VNi4DnJ3GgqbOaKSOOuSW8V9G1FTHxhq7niEXF7eVwC",
                "$A$001$01234567890123456789LaZxsx33EfYJ0LDjEB4HPHiQvf67ww87iWlwiZu1Ft/",
            ),
            (
                255,
                "$A$001$01234567890123456789hH6mCDzdkKSw.M6r62/nSrr6TNv95/Iy1cpxB5flIkC",
                "$A$001$01234567890123456789typDgvTgD6I2CIxUz4EamttedRN6/tA4boDZRbjNME6",
            ),
            (
                256,
                "$A$001$01234567890123456789cTMpT04nI.0hwMsiFiBsqI.IuTmZKakq3Sese5VBOB6",
                "$A$001$01234567890123456789Ho0PX1frZX9DCX/vUAb7JXE4z46VYcsiDW3zhRZyocC",
            ),
        ];
        let salt = b"01234567890123456789";
        for (length, sha2, sm3) in cases {
            let password: Vec<u8> = b"\x00\xc3\xa9\xff"
                .iter()
                .copied()
                .cycle()
                .take(length)
                .collect();
            let got_sha2 = hash_crypt(&password, salt, 1000, sha256_hash, new_sha256_hash);
            assert_eq!(String::from_utf8(got_sha2).unwrap(), sha2, "sha2/{length}");
            let got_sm3 = hash_crypt(&password, salt, 1000, sm3_hash, new_sm3_hash);
            assert_eq!(String::from_utf8(got_sm3).unwrap(), sm3, "sm3/{length}");
        }
    }

    /// Go `TestHashingPasswordLength` (upstream fix `73240`): passwords longer than 256 bytes
    /// keep working and are hashed in full, without truncation.
    #[test]
    fn hashing_password_length_is_not_truncated() {
        for (plugin, legacy) in [
            (
                mysql::AuthCachingSha2Password,
                "$A$001$01234567890123456789Upag/MxAud6snDfLlZtpcfcUH6KrG49kq78PIQlaR77",
            ),
            (
                mysql::AuthTiDBSM3Password,
                "$A$001$01234567890123456789cSAm/xjpP6pWCxom0/CiaMY/jThLKK3miAlzMPJtu35",
            ),
        ] {
            // Preserve authentication of existing passwords longer than 256 bytes.
            assert!(check_hashing_password(legacy.as_bytes(), &"p".repeat(257), plugin).unwrap());
            for password in ["p".repeat(257), "界".repeat(86), "p".repeat(512)] {
                let digest = new_hash_password(&password, plugin);
                assert!(!digest.is_empty());
                assert!(check_hashing_password(digest.as_bytes(), &password, plugin).unwrap());
                // A long password must be hashed in full: its first 256 bytes do not match.
                // ("界" * 86 cut at 256 bytes is not UTF-8, so hash the bytes directly.)
                let salt = &digest.as_bytes()[7..7 + SALT_LENGTH];
                let truncated = match plugin {
                    mysql::AuthCachingSha2Password => hash_crypt(
                        &password.as_bytes()[..256],
                        salt,
                        DEFAULT_ROUNDS * ITERATION_MULTIPLIER,
                        sha256_hash,
                        new_sha256_hash,
                    ),
                    _ => hash_crypt(
                        &password.as_bytes()[..256],
                        salt,
                        DEFAULT_ROUNDS * ITERATION_MULTIPLIER,
                        sm3_hash,
                        new_sm3_hash,
                    ),
                };
                assert_ne!(truncated, digest.as_bytes(), "{plugin}/{}", password.len());
            }
        }
    }

    #[test]
    fn native_password_roundtrip() {
        let encoded = encode_native_password("secret");
        let hpwd = decode_password(&encoded).unwrap();
        let salt = *b"12345678901234567890";
        let auth = scramble_native_password(&salt, "secret");
        assert!(check_scrambled_password(&salt, &hpwd, &auth));
        assert!(!check_scrambled_password(&salt, &hpwd, &[0u8; 20]));
    }

    #[test]
    fn check_hashing_password_async_matches_sync_on_current_thread_runtime() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            for plugin in [mysql::AuthCachingSha2Password, mysql::AuthTiDBSM3Password] {
                let digest = new_hash_password("async_secret", plugin);
                assert!(
                    check_hashing_password_async(
                        digest.as_bytes().to_vec(),
                        "async_secret".to_owned(),
                        plugin.to_owned(),
                    )
                    .await
                    .unwrap()
                );
                assert!(
                    !check_hashing_password_async(
                        digest.as_bytes().to_vec(),
                        "wrong_secret".to_owned(),
                        plugin.to_owned(),
                    )
                    .await
                    .unwrap()
                );
                assert!(
                    check_hashing_password_async(
                        b"malformed".to_vec(),
                        "x".to_owned(),
                        plugin.to_owned(),
                    )
                    .await
                    .is_err()
                );
            }
        });
    }
}
