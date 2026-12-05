//! The part of Go's `hash/fnv` TiDB uses: the 64-bit FNV-1 hash of `fnv.New64` (the hash of the
//! join keys of hash join v1, `pkg/executor/join/hash_table_v1.go`).

/// `offset64` of `hash/fnv`.
const OFFSET64: u64 = 14695981039346656037;
/// `prime64` of `hash/fnv`.
const PRIME64: u64 = 1099511628211;

/// `fnv.sum64`: the 64-bit FNV-1 hash state, also a [`std::hash::Hasher`] (`hash.Hash64`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sum64(u64);

impl Default for Sum64 {
    // glue: fnv.New64 as the Rust default value
    fn default() -> Sum64 {
        new64()
    }
}

/// New64 returns a new 64-bit FNV-1 hash.Hash.
// go-std: hash/fnv.New64 L1
pub fn new64() -> Sum64 {
    Sum64(OFFSET64)
}

impl Sum64 {
    // go-std: hash/fnv.(*sum64).Reset L1
    pub fn reset(&mut self) {
        self.0 = OFFSET64;
    }

    // go-std: hash/fnv.(*sum64).Sum64 L1
    pub fn sum64(&self) -> u64 {
        self.0
    }
}

impl std::hash::Hasher for Sum64 {
    // glue: std::hash::Hasher over Go's hash.Hash64 (Sum64)
    fn finish(&self) -> u64 {
        self.sum64()
    }

    // go-std: hash/fnv.(*sum64).Write L1
    fn write(&mut self, data: &[u8]) {
        let mut hash = self.0;
        for &c in data {
            hash = hash.wrapping_mul(PRIME64);
            hash ^= u64::from(c);
        }
        self.0 = hash;
    }
}

impl std::io::Write for Sum64 {
    /// `hash.Hash64` is an `io.Writer` (`codec.HashChunkRow` writes the encoded keys into it).
    // glue: io.Writer of hash.Hash64 (the index hash join hashes its keys through codec)
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        std::hash::Hasher::write(self, data);
        Ok(data.len())
    }

    // glue: io.Writer has no flush
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::hash::Hasher;

    use super::*;

    /// Go: `h := fnv.New64(); h.Write([]byte("hello")); h.Sum64()` = 0x7b495389bdbdd4c7.
    #[test]
    fn known_values() {
        let mut h = new64();
        assert_eq!(h.sum64(), 0xcbf29ce484222325);
        h.write(b"hello");
        assert_eq!(h.sum64(), 0x7b495389bdbdd4c7);
        h.reset();
        h.write(b"");
        assert_eq!(h.finish(), 0xcbf29ce484222325);
        h.write(b"a");
        assert_eq!(h.sum64(), 0xaf63bd4c8601b7be);
    }

    /// Writing through `io::Write` hashes the same bytes as `Hasher::write`.
    #[test]
    fn io_write_matches_hasher_write() {
        use std::io::Write;
        let mut h = new64();
        h.write_all(b"hello").unwrap();
        assert_eq!(h.sum64(), 0x7b495389bdbdd4c7);
    }
}
