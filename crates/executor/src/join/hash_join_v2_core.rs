//! go-file: pkg/executor/join/hash_join_v2.go
//!
//! The computing part of Go's `pkg/executor/join/hash_join_v2.go` (hash join v2, block D12.6;
//! spec `specs/D12.6-hash-join/v2-spec.md`). Only the predicate that decides whether v2 can run
//! at all is ported so far (Part 0); the row table, hash table, probe and the
//! `HashJoinV2Exec` executor are later parts of the spec.

/// IsHashJoinV2Supported return true if hash join v2 is supported in current env
///
/// Go checks `!heapObjectsCanMove() && sizeOfUintptr >= sizeOfUnsafePointer`: v2 hides row
/// addresses in `uintptr`, which is only safe while the garbage collector never moves heap
/// objects. Rust has no moving collector, and the Rust port addresses rows by index instead
/// of by pointer (spec §4.3), so both conditions hold by construction.
// go: IsHashJoinV2Supported L2 (Rust has no moving GC and stores row references as indexes, so Go's runtime check is constant true)
// go: pkg/executor/join/join_row_table.go heapObjectsCanMove L2 (Go's runtime linkname; Rust has no moving GC, folded into the constant above)
pub fn is_hash_join_v2_supported() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's 64-bit platforms always return true (`heapObjectsCanMove` is false for the Go
    /// 1.2x collector and `uintptr` is as wide as `unsafe.Pointer`); so does Rust.
    #[test]
    fn hash_join_v2_is_supported() {
        assert!(is_hash_join_v2_supported());
    }
}
