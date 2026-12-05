//! go-file: pkg/util/mvmap/fnv.go
//!
//! The FNV-1 64-bit hash of `MVMap` (util block D00.3), ported with its first user, the
//! index lookup join (D12.7).

// Go names for package-level constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

const offset64: u64 = 14695981039346656037;
const prime64: u64 = 1099511628211;

/// fnvHash64 is ported from go library, which is thread-safe.
// go: fnvHash64 L1
pub fn fnv_hash64(data: &[u8]) -> u64 {
    let mut hash = offset64;
    for &c in data {
        hash = hash.wrapping_mul(prime64);
        hash ^= c as u64;
    }
    hash
}
