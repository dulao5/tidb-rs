//! Go package `pkg/planner/cardinality` (block D10.6): cardinality estimation.
//!
//! Covers D10.6 part 1 (VS1-29: pseudo estimation, NDV, average row sizes) and D10.6 part 2
//! (VS2-05: real-statistics column/index row counts v1 & v2, out-of-range, exponential
//! backoff, `GetSelectivityByFilter`, correlation-based cross estimation, and
//! `recordUsedItemStatsStatus`). Ranges are built by `crate::ranger` (D10.4, VS1-25).

pub mod cross_estimation;
pub mod join;
pub mod ndv;
pub mod pseudo;
pub mod row_count_column;
pub mod row_count_index;
pub mod row_size;
pub mod selectivity;
pub(crate) mod trace;

pub use cross_estimation::{
    adjust_row_count_for_index_scan_by_limit, adjust_row_count_for_table_scan_by_limit,
};
pub use join::estimate_full_join_row_count;
pub use ndv::*;
pub use pseudo::pseudo_avg_count_per_value;
pub use row_count_column::*;
pub use row_count_index::get_row_count_by_index_ranges;
pub use row_size::*;
pub use selectivity::{
    ColType, IndexType, PkType, StatsNode, calc_total_selectivity_for_mv_idx_path,
    get_selectivity_by_filter, get_usable_sets_by_greedy,
    is_last_bucket_end_value_underrepresented, selectivity,
};

/// Go's `mathutil.Clamp(n, minv, maxv)`: checks `n >= maxv` first (so `minv > maxv` returns
/// `maxv`, never panics like `f64::clamp`).
// glue: Go pkg/util/mathutil.Clamp
#[inline(always)]
pub(crate) fn clamp_f64(n: f64, minv: f64, maxv: f64) -> f64 {
    if n >= maxv {
        maxv
    } else if n <= minv {
        minv
    } else {
        n
    }
}

/// `z + x * y` the way Go gc compiles row_size.go:89 and cross_estimation.go:110: fused on
/// arm64, ppc64le, s390x, riscv64, loong64, not on amd64 (GOAMD64=v1) (mapping rule `M-FMA`,
/// per the tracker's `go_fma_sites.tsv`). Rust never contracts by itself.
// glue: M-FMA helper
#[inline(always)]
pub(crate) fn madd(z: f64, x: f64, y: f64) -> f64 {
    #[cfg(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    ))]
    {
        x.mul_add(y, z)
    }
    #[cfg(not(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    )))]
    {
        z + x * y
    }
}
