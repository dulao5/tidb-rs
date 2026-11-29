//! Cryptographic password verification and hashing helpers for MySQL / TiDB authentication
//! plugins (`mysql_native_password`, `caching_sha2_password`, and `tidb_sm3_password`).
//!
//! Includes a pure-Rust, `#![deny(unsafe_code)]` implementation of the GB/T 32905 SM3
//! cryptographic hash algorithm matching Go `pkg/parser/auth/{tidb_sm3,caching_sha2,auth}.go`.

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
// go: pkg/parser/auth/auth.go DecodePassword L1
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
// go: pkg/parser/auth/auth.go EncodePassword L1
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
// go: pkg/parser/auth/auth.go CheckScrambledPassword L1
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

#[inline]
fn sm3_ff0(x: u32, y: u32, z: u32) -> u32 {
    x ^ y ^ z
}

#[inline]
fn sm3_ff1(x: u32, y: u32, z: u32) -> u32 {
    (x & y) | (x & z) | (y & z)
}

#[inline]
fn sm3_gg0(x: u32, y: u32, z: u32) -> u32 {
    x ^ y ^ z
}

#[inline]
fn sm3_gg1(x: u32, y: u32, z: u32) -> u32 {
    (x & y) | (!x & z)
}

#[inline]
fn sm3_p0(x: u32) -> u32 {
    x ^ x.rotate_left(9) ^ x.rotate_left(17)
}

#[inline]
fn sm3_p1(x: u32) -> u32 {
    x ^ x.rotate_left(15) ^ x.rotate_left(23)
}

/// Computes the 32-byte GB/T 32905 SM3 digest of `input`.
// go: pkg/parser/auth/tidb_sm3.go Sm3Hash L1
pub fn sm3_hash(input: &[u8]) -> [u8; 32] {
    let mut digest: [u32; 8] = [
        0x7380_166f,
        0x4914_b2b9,
        0x1724_42d7,
        0xda8a_0600,
        0xa96f_30bc,
        0x1631_38aa,
        0xe38d_ee4d,
        0xb0fb_0e4e,
    ];

    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(input.len() + 72);
    padded.extend_from_slice(input);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0x00);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 68];
    let mut w1 = [0u32; 64];

    for block in padded.as_chunks::<64>().0 {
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

    let mut out = [0u8; 32];
    for (i, word) in digest.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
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
// go: pkg/parser/auth/caching_sha2.go hashCrypt L1
pub fn hash_crypt(
    plaintext: &str,
    salt: &[u8],
    iterations: usize,
    hash: fn(&[u8]) -> [u8; 32],
) -> Vec<u8> {
    let pwd = plaintext.as_bytes();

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

    // Steps 13-16: digest DP and byte sequence P.
    for _ in 0..pwd.len() {
        buf_a.extend_from_slice(pwd);
    }
    let sum_dp = hash(&buf_a);
    buf_a.clear();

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
        mysql::AuthCachingSha2Password => hash_crypt(password, salt, iterations, sha256_hash),
        mysql::AuthTiDBSM3Password => hash_crypt(password, salt, iterations, sm3_hash),
        _ => return Err(errors::new("unsupported hashing plugin")),
    };

    Ok(bool::from(pwhash.ct_eq(&computed)))
}

/// Generates a new `$A$005$...` password hash for `caching_sha2_password` or `tidb_sm3_password`.
// go: pkg/parser/auth/caching_sha2.go NewHashPassword L1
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
            pwd,
            &salt,
            DEFAULT_ROUNDS * ITERATION_MULTIPLIER,
            sha256_hash,
        ),
        mysql::AuthTiDBSM3Password => {
            hash_crypt(pwd, &salt, DEFAULT_ROUNDS * ITERATION_MULTIPLIER, sm3_hash)
        }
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

    #[test]
    fn native_password_roundtrip() {
        let encoded = encode_native_password("secret");
        let hpwd = decode_password(&encoded).unwrap();
        let salt = *b"12345678901234567890";
        let auth = scramble_native_password(&salt, "secret");
        assert!(check_scrambled_password(&salt, &hpwd, &auth));
        assert!(!check_scrambled_password(&salt, &hpwd, &[0u8; 20]));
    }
}
