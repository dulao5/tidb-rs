//! go-file: pkg/planner/core/partition_prune.go
//!
//! Dynamic partition pruning entry point (`D09.12`, Deep Line A3 `PART2`).

#![allow(non_upper_case_globals)]

use tidb_base::Error;
use tidb_expression::column::Column;
use tidb_expression::expression::ExprRef;
use tidb_infoschema::table::PartitionedTable;
use tidb_model::PartitionInfo;
use tidb_parser::model::{
    CIStr, PartitionTypeHash, PartitionTypeKey, PartitionTypeList, PartitionTypeRange,
};
use tidb_types::field_name::FieldName;

use crate::core::rule_partition_processor::{FullRange, PartitionProcessor};
use crate::planctx::PlanCtx;

/// PartitionPruning finds all used partitions according to query conditions; it returns
/// empty if conditions match none of the partitions, `[FullRange]` (`[-1]`) if all
/// non-dropping partitions are needed, or sorted indices into `pi.definitions`.
// go: PartitionPruning L1
pub fn partition_pruning(
    ctx: &PlanCtx<'_>,
    tbl: &dyn PartitionedTable,
    conds: &[ExprRef],
    partition_names: &[CIStr],
    columns: &[std::sync::Arc<Column>],
    names: &[std::sync::Arc<FieldName>],
) -> Result<Vec<isize>, Error> {
    let s = PartitionProcessor;
    let Some(pi) = tbl.meta().get_partition_info() else {
        return Ok(vec![FullRange]);
    };
    match pi.type_ {
        PartitionTypeHash | PartitionTypeKey => {
            s.prune_hash_or_key_partition(ctx, tbl, partition_names, conds, columns, names)
        }
        PartitionTypeRange => {
            let range_or = s.prune_range_partition(ctx, pi, tbl, conds, columns, names)?;
            let ret = s.convert_to_int_slice(&range_or, pi, partition_names);
            Ok(handle_dropping_for_range(pi, partition_names, ret))
        }
        PartitionTypeList => s.prune_list_partition(ctx, tbl, partition_names, conds, columns),
        _ => Ok(vec![FullRange]),
    }
}

// go: handleDroppingForRange L1
pub(crate) fn handle_dropping_for_range(
    pi: &PartitionInfo,
    partition_names: &[CIStr],
    mut used_partitions: Vec<isize>,
) -> Vec<isize> {
    let defs = pi.definitions.as_deref().unwrap_or(&[]);
    if pi.can_have_overlapping_dropping_partition() {
        if used_partitions.len() == 1 && used_partitions[0] == FullRange {
            used_partitions = (0..defs.len() as isize).collect();
        }
        let mut ret = Vec::with_capacity(used_partitions.len());
        for i in 0..used_partitions.len() {
            let idx = pi.get_overlapping_dropping_partition_idx(used_partitions[i]);
            if idx == -1 {
                // dropped without overlapping partition, skip it
                continue;
            }
            if idx == used_partitions[i] {
                // non-dropped partition
                ret.push(idx);
                continue;
            }
            // partition being dropped, remove the consecutive range of dropping partitions
            // and add the overlapping partition.
            let mut end = i + 1;
            while end < used_partitions.len() && used_partitions[end] < idx {
                end += 1;
            }
            // add the overlapping partition, if not already included
            if end >= used_partitions.len() || used_partitions[end] != idx {
                // It must also match partitionNames if explicitly given
                let s = PartitionProcessor;
                if partition_names.is_empty()
                    || s.find_by_name(partition_names, &defs[idx as usize].name.l)
                {
                    ret.push(idx);
                }
            }
            if end < used_partitions.len() {
                ret.extend_from_slice(&used_partitions[end..]);
            }
            break;
        }
        used_partitions = ret;
    }
    if used_partitions.len() == defs.len() {
        return vec![FullRange];
    }
    used_partitions
}
