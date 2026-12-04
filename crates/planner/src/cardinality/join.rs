//! go-file: pkg/planner/cardinality/join.go
//!
//! `EstimateFullJoinRowCount`: the row count of a join before the outer side is padded (block
//! D10.6, cardinality estimation). Ported early with the join reorder (D09.10, spec §3.2):
//! the reorder derives the statistics of every new join it builds.

use std::sync::Arc;

use tidb_expression::{Column, Schema};

use crate::cardinality::ndv::estimate_cols_ndv_with_matched_len;
use crate::planctx::PlanCtx;
use crate::property::StatsInfo;

/// EstimateFullJoinRowCount estimates the row count of a full join.
// go: EstimateFullJoinRowCount L1
#[allow(clippy::too_many_arguments)]
pub fn estimate_full_join_row_count(
    sctx: &PlanCtx<'_>,
    is_cartesian: bool,
    left_profile: &StatsInfo,
    right_profile: &StatsInfo,
    left_join_keys: &[Arc<Column>],
    right_join_keys: &[Arc<Column>],
    left_schema: &Schema,
    right_schema: &Schema,
    left_na_join_keys: &[Arc<Column>],
    right_na_join_keys: &[Arc<Column>],
) -> f64 {
    if is_cartesian {
        return left_profile.row_count * right_profile.row_count;
    }
    let (left_key_ndv, left_col_cnt, right_key_ndv, right_col_cnt);
    if !left_join_keys.is_empty() || !right_join_keys.is_empty() {
        (left_key_ndv, left_col_cnt) =
            estimate_cols_ndv_with_matched_len(left_join_keys, left_schema, left_profile);
        (right_key_ndv, right_col_cnt) =
            estimate_cols_ndv_with_matched_len(right_join_keys, right_schema, right_profile);
    } else {
        (left_key_ndv, left_col_cnt) =
            estimate_cols_ndv_with_matched_len(left_na_join_keys, left_schema, left_profile);
        (right_key_ndv, right_col_cnt) =
            estimate_cols_ndv_with_matched_len(right_na_join_keys, right_schema, right_profile);
    }
    // Go's builtin `max` of two float64s.
    let count = left_profile.row_count * right_profile.row_count
        / tidb_base::gostd::math::max(left_key_ndv, right_key_ndv);
    if sctx.vars.tidb_opt_join_reorder_threshold <= 0 {
        return count;
    }
    // If we enable the DP choice, we multiple the 0.9 for each remained join key supposing that 0.9 is the correlation factor between them.
    // This estimation logic is referred to Presto.
    let remained = left_join_keys.len() as isize - left_col_cnt.max(right_col_cnt) as isize;
    count * tidb_base::gostd::math::pow(0.9, remained as f64)
}
