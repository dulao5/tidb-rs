//! go-file: pkg/executor/join/joinversion/join_version.go
//!
//! The hash join version names (D12.6). In Go the package sits under `pkg/executor/join`
//! and `sessionctx/variable` imports it (the `tidb_hash_join_version` system variable), so
//! it is in the sessionctx crate here (N0 layering).

// Go identifiers for the constants (M-GONAME).
#![allow(non_upper_case_globals)]

use tidb_base::gostd;

/// HashJoinVersionLegacy means hash join v1
pub const HashJoinVersionLegacy: &str = "legacy";
/// HashJoinVersionOptimized means hash join v2
pub const HashJoinVersionOptimized: &str = "optimized";

/// IsOptimizedVersion returns true if hashJoinVersion equals to HashJoinVersionOptimized
// go: IsOptimizedVersion L1
pub fn is_optimized_version(hash_join_version: &str) -> bool {
    gostd::to_lower(hash_join_version) == HashJoinVersionOptimized
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optimized_version_ignores_case() {
        assert!(is_optimized_version("optimized"));
        assert!(is_optimized_version("OPTIMIZED"));
        assert!(!is_optimized_version(HashJoinVersionLegacy));
        assert!(!is_optimized_version("optimized "));
    }
}
