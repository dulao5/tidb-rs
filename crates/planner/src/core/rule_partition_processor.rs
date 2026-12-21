//! go-file: pkg/planner/core/rule_partition_processor.go
//!
//! Dynamic partition pruning algorithms (`D09.12`, Deep Line A3 `PART2`).
//!
//! Ports all 55 dynamic-pruning functions reachable from `PartitionPruning`
//! (`pkg/planner/core/partition_prune.go`). The 17 static-mode-only functions
//! (`Optimize`, `Name`, `rewriteDataSource`, `prune`, `process{HashOrKey,Range,List}Partition`,
//! `makeUnionAllChildren`, `resolveAccessPaths`, `resolveOptimizeHint`,
//! `checkHintsApplicable`, `checkTableHintsApplicableForPartition`,
//! `appendWarnForUnknownPartitions`, `reconstructTableColNames`, `convertToRangeOr`,
//! `appendMakeUnionAllChildrenTranceStep`, `appendNoPartitionChildTraceStep`) are excluded
//! under architecture exception B1 (`EXC.B`, `specs/exceptions/fences.md`).

#![allow(non_upper_case_globals)]

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::mysql::{
    PartitionCountLimit, TypeBit, TypeDate, TypeDatetime, TypeDuration, TypeLonglong,
    has_not_null_flag, has_unsigned_flag,
};
use tidb_chunk::Row;
use tidb_chunk::mutrow::mut_row_from_datums;
use tidb_expression::ast_funcs;
use tidb_expression::column::Column;
use tidb_expression::constant::Constant;
use tidb_expression::expression::{
    EvalState, Expr, ExprRef, flatten_cnf_conditions, flatten_dnf_conditions,
};
use tidb_expression::scalar_function::{ScalarFunction, new_function, new_function_base};
use tidb_expression::schema::new_schema;
use tidb_expression::simple_rewriter::{BuildOptions, parse_simple_expr};
use tidb_expression::util::{extract_column_set, extract_columns};
use tidb_infoschema::table::PartitionedTable;
use tidb_infoschema::tables::partition::{
    ForKeyPruning, ForListColumnPruning, ForListPruning, ForRangeColumnsPruning,
    ListPartitionGroup, ListPartitionLocation, PartitionExpr, new_list_partition_location_helper,
};
use tidb_model::PartitionInfo;
use tidb_parser::model::{CIStr, PartitionType, PartitionTypeHash};
use tidb_parser::types::{ETDatetime, ETInt, ETString, UnspecifiedLength};
use tidb_sessionctx::exprctx::BuildContextRef;
use tidb_sessionctx::ranger::Range;
use tidb_types::collate::{Collator, is_bin_collation};
use tidb_types::compare::compare_int;
use tidb_types::convert::integer_signed_lower_bound;
use tidb_types::datum::{Datum, KindInt64, KindMysqlTime, KindNull, KindString, KindUint64};
use tidb_types::errors::ErrOverflow;
use tidb_types::field_type::new_field_type;
use tipb::ScalarFuncSig;

use crate::planctx::PlanCtx;
use crate::ranger::detacher::detach_cond_and_build_range_for_partition;

// go-exception: EXC.B PartitionProcessor.Optimize (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.Name (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.rewriteDataSource (static partition pruning B1)
// go-exception: EXC.B convertToRangeOr (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.reconstructTableColNames (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.processHashOrKeyPartition (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.prune (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.processRangePartition (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.processListPartition (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.resolveAccessPaths (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.resolveOptimizeHint (static partition pruning B1)
// go-exception: EXC.B checkTableHintsApplicableForPartition (static partition pruning B1)
// go-exception: EXC.B appendWarnForUnknownPartitions (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.checkHintsApplicable (static partition pruning B1)
// go-exception: EXC.B PartitionProcessor.makeUnionAllChildren (static partition pruning B1)
// go-exception: EXC.B appendMakeUnionAllChildrenTranceStep (static partition pruning B1)
// go-exception: EXC.B appendNoPartitionChildTraceStep (static partition pruning B1)

/// FullRange represents that all partitions are used (`-1`).
pub const FullRange: isize = -1;

/// PartitionProcessor hosts the dynamic partition pruning helpers.
#[derive(Clone, Copy, Debug, Default)]
pub struct PartitionProcessor;

// ---------------------------------------------------------------- HASH / KEY

// go: generateHashPartitionExpr L1
fn generate_hash_partition_expr(
    ctx: &PlanCtx<'_>,
    pi: &PartitionInfo,
    columns: &[Arc<Column>],
    names: &[Arc<tidb_types::field_name::FieldName>],
) -> Result<ExprRef, Error> {
    let schema = new_schema(columns.to_vec());
    // Match Go's PlanID increment (`rule_partition_processor.go:140`).
    ctx.vars.state.plan_id.0.fetch_add(1, Ordering::SeqCst);
    let opts = BuildOptions::with_input_schema_and_names(Some(&schema), Some(names), None);
    let bctx: BuildContextRef = Arc::clone(&ctx.expr_ctx) as BuildContextRef;
    let expr = parse_simple_expr(&bctx, &pi.expr, &opts)?;
    let _ = expr.hash_code();
    Ok(expr)
}

// go: getPartColumnsForHashPartition L2 (returns re-indexed columns + resolved expr for immutable ExprRef)
fn get_part_columns_for_hash_partition(
    hash_expr: &ExprRef,
) -> (Vec<Arc<Column>>, Vec<isize>, ExprRef) {
    let part_cols = extract_columns(hash_expr);
    let mut col_len = Vec::with_capacity(part_cols.len());
    let mut ret_cols = Vec::with_capacity(part_cols.len());
    let mut filled: HashSet<i64> = HashSet::new();
    for col in part_cols {
        if filled.insert(col.unique_id) {
            let mut c = (*col).clone();
            c.index = (filled.len() - 1) as isize;
            col_len.push(UnspecifiedLength);
            ret_cols.push(Arc::new(c));
        }
    }
    let schema = new_schema(ret_cols.clone());
    let resolved = hash_expr
        .resolve_indices(&schema)
        .unwrap_or_else(|_| Arc::clone(hash_expr));
    (ret_cols, col_len, resolved)
}

impl PartitionProcessor {
    // go: PartitionProcessor.getUsedHashPartitions L1
    fn get_used_hash_partitions(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        columns: &[Arc<Column>],
        conds: &[ExprRef],
        names: &[Arc<tidb_types::field_name::FieldName>],
    ) -> Result<Vec<isize>, Error> {
        let pi = tbl.meta().get_partition_info().expect("partitioned table");
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        let hash_expr = generate_hash_partition_expr(ctx, pi, columns, names)?;
        let (part_cols, col_len, hash_expr) = get_part_columns_for_hash_partition(&hash_expr);
        let rctx = ctx.ranger_ctx();
        let detached = detach_cond_and_build_range_for_partition(
            &rctx,
            conds,
            &part_cols,
            &col_len,
            ctx.vars.range_max_size,
        )?;
        let ranges = detached.ranges;
        let mut used: Vec<isize> = Vec::with_capacity(ranges.len());
        let tc = ctx.vars.stmt_ctx().type_ctx();
        let ectx = ctx.eval_ctx();

        for r in &ranges {
            if !r.is_point_nullable(&tc) {
                if let Expr::Column(col) = hash_expr.as_ref()
                    && col.ret_type.eval_type() == ETInt
                {
                    let num_partitions = defs.len();
                    let high_row = mut_row_from_datums(&r.high_val);
                    let pos_high_opt =
                        hash_expr.eval_int(ectx.as_ref(), &EvalState::new(), high_row.to_row())?;
                    let low_row = mut_row_from_datums(&r.low_val);
                    let pos_low_opt =
                        hash_expr.eval_int(ectx.as_ref(), &EvalState::new(), low_row.to_row())?;

                    let high_is_null = pos_high_opt.is_none();
                    let low_is_null = pos_low_opt.is_none();
                    let mut pos_high = pos_high_opt.unwrap_or(0);
                    let mut pos_low = pos_low_opt.unwrap_or(0);

                    if r.low_exclude {
                        pos_low = pos_low.wrapping_add(1);
                    }
                    if r.high_exclude {
                        pos_high = pos_high.wrapping_sub(1);
                    }

                    let range_scalar: u64 = if has_unsigned_flag(col.ret_type.get_flag()) {
                        if (pos_high as u64) < (pos_low as u64) {
                            0
                        } else {
                            (pos_high as u64).wrapping_sub(pos_low as u64)
                        }
                    } else if pos_high < pos_low {
                        0
                    } else {
                        pos_high.wrapping_sub(pos_low) as u64
                    };

                    if range_scalar < (num_partitions as u64) && !high_is_null && !low_is_null {
                        for i in 0..=(range_scalar as i64) {
                            let idx = (pos_low.wrapping_add(i) % (num_partitions as i64))
                                .unsigned_abs() as usize;
                            if !partition_names.is_empty()
                                && !self.find_by_name(partition_names, &defs[idx].name.l)
                            {
                                continue;
                            }
                            used.push(idx as isize);
                        }
                        continue;
                    }

                    // issue:#22619
                    if col.ret_type.get_type() == TypeBit {
                        let max_bits = (PartitionCountLimit as f64).log2() as isize;
                        if col.ret_type.get_flen() > 0 && col.ret_type.get_flen() < max_bits {
                            let max_used_partitions = 1usize << (col.ret_type.get_flen() as usize);
                            if max_used_partitions < num_partitions {
                                for i in 0..max_used_partitions {
                                    used.push(i as isize);
                                }
                                continue;
                            }
                        }
                    }
                }

                used = vec![FullRange];
                break;
            }

            if r.high_val.len() != part_cols.len() {
                used = vec![FullRange];
                break;
            }
            let row = mut_row_from_datums(&r.high_val);
            let pos = match hash_expr.eval_int(ectx.as_ref(), &EvalState::new(), row.to_row()) {
                Ok(Some(v)) => v,
                Ok(None) => 0,
                Err(_) => continue,
            };
            let idx = (pos % (pi.num as i64)).unsigned_abs() as usize;
            if !partition_names.is_empty() && !self.find_by_name(partition_names, &defs[idx].name.l)
            {
                continue;
            }
            used.push(idx as isize);
        }
        Ok(used)
    }

    // go: PartitionProcessor.getUsedKeyPartitions L1
    fn get_used_key_partitions(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        columns: &[Arc<Column>],
        conds: &[ExprRef],
        _names: &[Arc<tidb_types::field_name::FieldName>],
    ) -> Result<Vec<isize>, Error> {
        let pi = tbl.meta().get_partition_info().expect("partitioned table");
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        let Some(part_expr) = tbl.partition_expr()? else {
            return Ok(vec![FullRange]);
        };
        let (part_cols, col_len) = part_expr.get_part_columns_for_key_partition(columns);
        let pe = ForKeyPruning {
            key_part_cols: part_cols.clone(),
        };
        let rctx = ctx.ranger_ctx();
        let detached = detach_cond_and_build_range_for_partition(
            &rctx,
            conds,
            &part_cols,
            &col_len,
            ctx.vars.range_max_size,
        )?;
        let ranges = detached.ranges;
        let mut used: Vec<isize> = Vec::with_capacity(ranges.len());
        let tc = ctx.vars.stmt_ctx().type_ctx();
        let ectx = ctx.eval_ctx();

        for r in &ranges {
            if !r.is_point_nullable(&tc) {
                if part_cols.len() == 1 && part_cols[0].ret_type.eval_type() == ETInt {
                    let col = &part_cols[0];
                    let high_row = mut_row_from_datums(&r.high_val);
                    let pos_high_opt = col.eval_int(ectx.as_ref(), high_row.to_row())?;
                    let low_row = mut_row_from_datums(&r.low_val);
                    let pos_low_opt = col.eval_int(ectx.as_ref(), low_row.to_row())?;

                    let high_is_null = pos_high_opt.is_none();
                    let low_is_null = pos_low_opt.is_none();
                    let mut pos_high = pos_high_opt.unwrap_or(0);
                    let mut pos_low = pos_low_opt.unwrap_or(0);

                    if r.low_exclude {
                        pos_low = pos_low.wrapping_add(1);
                    }
                    if r.high_exclude {
                        pos_high = pos_high.wrapping_sub(1);
                    }

                    let range_scalar: u64 = if has_unsigned_flag(col.ret_type.get_flag()) {
                        if (pos_high as u64) < (pos_low as u64) {
                            0
                        } else {
                            (pos_high as u64).wrapping_sub(pos_low as u64)
                        }
                    } else if pos_high < pos_low {
                        0
                    } else {
                        pos_high.wrapping_sub(pos_low) as u64
                    };

                    if range_scalar < pi.num && !high_is_null && !low_is_null {
                        let mut seen: HashSet<isize> = HashSet::new();
                        for i in 0..=(range_scalar as usize) {
                            let d = if has_unsigned_flag(col.ret_type.get_flag()) {
                                tidb_types::datum::new_uint_datum(
                                    (pos_low as u64).wrapping_add(i as u64),
                                )
                            } else {
                                tidb_types::datum::new_int_datum(pos_low.wrapping_add(i as i64))
                            };
                            let Ok(idx) = pe.locate_key_partition(pi.num, &[d]) else {
                                continue;
                            };
                            if !seen.insert(idx) {
                                continue;
                            }
                            if !partition_names.is_empty()
                                && !self.find_by_name(partition_names, &defs[idx as usize].name.l)
                            {
                                continue;
                            }
                            used.push(idx);
                        }
                        continue;
                    }
                }
                used = vec![FullRange];
                break;
            }

            if r.high_val.len() != part_cols.len() {
                used = vec![FullRange];
                break;
            }

            let Ok(idx) = pe.locate_key_partition(pi.num, &r.high_val) else {
                continue;
            };
            if !partition_names.is_empty()
                && !self.find_by_name(partition_names, &defs[idx as usize].name.l)
            {
                continue;
            }
            used.push(idx);
        }
        Ok(used)
    }

    // go: PartitionProcessor.getUsedPartitions L1
    #[allow(clippy::too_many_arguments)]
    fn get_used_partitions(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        columns: &[Arc<Column>],
        conds: &[ExprRef],
        names: &[Arc<tidb_types::field_name::FieldName>],
        part_type: PartitionType,
    ) -> Result<Vec<isize>, Error> {
        if part_type == PartitionTypeHash {
            self.get_used_hash_partitions(ctx, tbl, partition_names, columns, conds, names)
        } else {
            self.get_used_key_partitions(ctx, tbl, partition_names, columns, conds, names)
        }
    }

    // go: PartitionProcessor.findUsedPartitions L1
    fn find_used_partitions(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        conds: &[ExprRef],
        columns: &[Arc<Column>],
        names: &[Arc<tidb_types::field_name::FieldName>],
    ) -> Result<Vec<isize>, Error> {
        let pi = tbl.meta().get_partition_info().expect("partitioned table");
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        let mut used =
            self.get_used_partitions(ctx, tbl, partition_names, columns, conds, names, pi.type_)?;
        if !partition_names.is_empty() && used.len() == 1 && used[0] == FullRange {
            let or = PartitionRangeOR(vec![PartitionRange {
                start: 0,
                end: defs.len(),
            }]);
            return Ok(self.convert_to_int_slice(&or, pi, partition_names));
        }
        used.sort_unstable();
        used.dedup();
        Ok(used)
    }

    // go: PartitionProcessor.convertToIntSlice L1
    pub(crate) fn convert_to_int_slice(
        &self,
        or: &PartitionRangeOR,
        pi: &PartitionInfo,
        partition_names: &[CIStr],
    ) -> Vec<isize> {
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        if or.0.len() == 1
            && or.0[0].start == 0
            && or.0[0].end == defs.len()
            && partition_names.is_empty()
        {
            if defs.len() == 1 {
                return vec![0];
            }
            return vec![FullRange];
        }
        let mut ret = Vec::with_capacity(or.0.len());
        for r in &or.0 {
            for (pos, def) in defs.iter().enumerate().take(r.end).skip(r.start) {
                if !partition_names.is_empty() && !self.find_by_name(partition_names, &def.name.l) {
                    continue;
                }
                ret.push(pos as isize);
            }
        }
        ret
    }

    // go: PartitionProcessor.pruneHashOrKeyPartition L1
    pub(crate) fn prune_hash_or_key_partition(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        conds: &[ExprRef],
        columns: &[Arc<Column>],
        names: &[Arc<tidb_types::field_name::FieldName>],
    ) -> Result<Vec<isize>, Error> {
        self.find_used_partitions(ctx, tbl, partition_names, conds, columns, names)
    }

    // go: PartitionProcessor.findByName L1
    pub(crate) fn find_by_name(&self, partition_names: &[CIStr], partition_name: &str) -> bool {
        partition_names.iter().any(|s| s.l == partition_name)
    }
}

// ---------------------------------------------------------------- LIST / LIST COLUMNS

struct ListPartitionPruner<'a> {
    processor: PartitionProcessor,
    ctx: &'a PlanCtx<'a>,
    pi: &'a PartitionInfo,
    partition_names: &'a [CIStr],
    full_range: HashSet<isize>,
    list_prune: ForListPruning,
}

// go: newListPartitionPruner L1
fn new_list_partition_pruner<'a>(
    ctx: &'a PlanCtx<'a>,
    tbl: &'a dyn PartitionedTable,
    partition_names: &'a [CIStr],
    s: PartitionProcessor,
    prune_list: &ForListPruning,
    columns: &[Arc<Column>],
) -> ListPartitionPruner<'a> {
    let mut lp = prune_list.clone();
    for pcol in &mut lp.prune_expr_cols {
        for col in columns {
            if col.id == pcol.id {
                let mut cloned = (**pcol).clone();
                cloned.unique_id = col.unique_id;
                *pcol = Arc::new(cloned);
                break;
            }
        }
    }
    for cp in &mut lp.col_prunes {
        for col in columns {
            if col.id == cp.expr_col.id {
                let mut cloned = (*cp.expr_col).clone();
                cloned.unique_id = col.unique_id;
                cp.expr_col = Arc::new(cloned);
                break;
            }
        }
    }
    let mut full_range = HashSet::new();
    full_range.insert(FullRange);
    ListPartitionPruner {
        processor: s,
        ctx,
        pi: tbl.meta().get_partition_info().expect("partitioned table"),
        partition_names,
        full_range,
        list_prune: lp,
    }
}

impl<'a> ListPartitionPruner<'a> {
    // go: listPartitionPruner.locatePartition L1
    fn locate_partition(&self, cond: &ExprRef) -> Result<(ListPartitionLocation, bool), Error> {
        match cond.as_ref() {
            Expr::Constant(c) => {
                let tc = self.ctx.vars.stmt_ctx().type_ctx();
                let (b, err) = c.value.to_bool(&tc);
                if err.is_ok() && b == 0 {
                    return Ok((ListPartitionLocation::default(), false));
                }
            }
            Expr::ScalarFunction(sf) => {
                if sf.func_name.l == ast_funcs::LogicOr {
                    let dnf_items = flatten_dnf_conditions(sf);
                    return self.locate_partition_by_dnf_condition(&dnf_items);
                } else if sf.func_name.l == ast_funcs::LogicAnd {
                    let cnf_items = flatten_cnf_conditions(sf);
                    return self.locate_partition_by_cnf_condition(&cnf_items);
                }
                return self.locate_partition_by_column(sf, cond);
            }
            _ => {}
        }
        Ok((ListPartitionLocation::default(), true))
    }

    // go: listPartitionPruner.locatePartitionByCNFCondition L1
    fn locate_partition_by_cnf_condition(
        &self,
        conds: &[ExprRef],
    ) -> Result<(ListPartitionLocation, bool), Error> {
        if conds.is_empty() {
            return Ok((ListPartitionLocation::default(), true));
        }
        let mut count_full = 0usize;
        let mut helper = new_list_partition_location_helper();
        for cond in conds {
            let (cnf_loc, is_full) = self.locate_partition(cond)?;
            if is_full {
                count_full += 1;
                continue;
            }
            if cnf_loc.is_empty() {
                return Ok((ListPartitionLocation::default(), false));
            }
            if !helper.intersect(&cnf_loc) {
                return Ok((ListPartitionLocation::default(), false));
            }
        }
        if count_full == conds.len() {
            return Ok((ListPartitionLocation::default(), true));
        }
        Ok((helper.into_location(), false))
    }

    // go: listPartitionPruner.locatePartitionByDNFCondition L1
    fn locate_partition_by_dnf_condition(
        &self,
        conds: &[ExprRef],
    ) -> Result<(ListPartitionLocation, bool), Error> {
        if conds.is_empty() {
            return Ok((ListPartitionLocation::default(), true));
        }
        let mut helper = new_list_partition_location_helper();
        for cond in conds {
            let (dnf_loc, is_full) = self.locate_partition(cond)?;
            if is_full {
                return Ok((ListPartitionLocation::default(), true));
            }
            helper.union(&dnf_loc);
        }
        Ok((helper.into_location(), false))
    }

    // go: listPartitionPruner.locatePartitionByColumn L1
    fn locate_partition_by_column(
        &self,
        _sf: &ScalarFunction,
        cond: &ExprRef,
    ) -> Result<(ListPartitionLocation, bool), Error> {
        let cond_cols = extract_columns(cond);
        if cond_cols.len() != 1 {
            return Ok((ListPartitionLocation::default(), true));
        }
        let col_prune = self
            .list_prune
            .col_prunes
            .iter()
            .find(|cp| cp.expr_col.id == cond_cols[0].id);
        let Some(col_prune) = col_prune else {
            return Ok((ListPartitionLocation::default(), true));
        };
        self.locate_column_partitions_by_condition(cond, col_prune)
    }

    // go: listPartitionPruner.locateColumnPartitionsByCondition L1
    fn locate_column_partitions_by_condition(
        &self,
        cond: &ExprRef,
        col_prune: &ForListColumnPruning,
    ) -> Result<(ListPartitionLocation, bool), Error> {
        let ranges = self.detach_cond_and_build_range(
            std::slice::from_ref(cond),
            std::slice::from_ref(&col_prune.expr_col),
        )?;
        let sc = self.ctx.vars.stmt_ctx();
        let (tc, ec) = (sc.type_ctx(), sc.err_ctx());
        let defs = self.pi.definitions.as_deref().unwrap_or(&[]);
        let mut helper = new_list_partition_location_helper();

        for r in &ranges {
            if r.low_val.len() != 1 || r.high_val.len() != 1 {
                return Ok((ListPartitionLocation::default(), true));
            }
            let mut locations: Vec<ListPartitionLocation> = Vec::new();
            if r.is_point_nullable(&tc) {
                let location = match col_prune.locate_partition(&tc, &ec, &r.high_val[0]) {
                    Ok(loc) => loc,
                    Err(err) if ErrOverflow.equal(&err) => {
                        return Ok((ListPartitionLocation::default(), true));
                    }
                    Err(err) => return Err(err),
                };
                if col_prune.has_default() {
                    if location.is_empty() || self.list_prune.col_prunes.len() > 1 {
                        if !location.is_empty() {
                            locations.push(location);
                        }
                        locations.push(ListPartitionLocation(vec![ListPartitionGroup {
                            part_idx: self.list_prune.get_default_idx() as usize,
                            group_idxs: vec![-1],
                        }]));
                    } else if !location.is_empty() {
                        locations.push(location);
                    }
                } else if !location.is_empty() {
                    locations.push(location);
                }
            } else {
                locations =
                    match col_prune.locate_ranges(&tc, &ec, r, self.list_prune.get_default_idx()) {
                        Ok(locs) => locs,
                        Err(err) if ErrOverflow.equal(&err) => {
                            return Ok((ListPartitionLocation::default(), true));
                        }
                        Err(err) => return Err(err),
                    };
                if col_prune.has_default() {
                    locations.push(ListPartitionLocation(vec![ListPartitionGroup {
                        part_idx: self.list_prune.get_default_idx() as usize,
                        group_idxs: vec![-1],
                    }]));
                }
            }

            for location in &locations {
                for pg in &location.0 {
                    let idx = self
                        .pi
                        .get_overlapping_dropping_partition_idx(pg.part_idx as isize);
                    if idx == -1 {
                        continue;
                    }
                    let effective_pg = if idx != pg.part_idx as isize {
                        ListPartitionGroup {
                            part_idx: idx as usize,
                            group_idxs: vec![-1],
                        }
                    } else {
                        pg.clone()
                    };
                    if !self.partition_names.is_empty() {
                        if self
                            .processor
                            .find_by_name(self.partition_names, &defs[effective_pg.part_idx].name.l)
                        {
                            helper.union_partition_group(&effective_pg);
                        }
                    } else {
                        helper.union_partition_group(&effective_pg);
                    }
                }
            }
        }
        Ok((helper.into_location(), false))
    }

    // go: listPartitionPruner.detachCondAndBuildRange L1
    fn detach_cond_and_build_range(
        &self,
        conds: &[ExprRef],
        expr_cols: &[Arc<Column>],
    ) -> Result<Vec<Range>, Error> {
        let cols: Vec<Arc<Column>> = expr_cols.iter().map(|c| Arc::new((**c).clone())).collect();
        let col_len = vec![UnspecifiedLength; cols.len()];
        let rctx = self.ctx.ranger_ctx();
        let detached = detach_cond_and_build_range_for_partition(
            &rctx,
            conds,
            &cols,
            &col_len,
            self.ctx.vars.range_max_size,
        )?;
        Ok(detached.ranges)
    }

    // go: listPartitionPruner.findUsedListColumnsPartitions L1
    fn find_used_list_columns_partitions(
        &self,
        conds: &[ExprRef],
    ) -> Result<HashSet<isize>, Error> {
        if conds.is_empty() {
            return Ok(self.full_range.clone());
        }
        let (location, is_full) = self.locate_partition_by_cnf_condition(conds)?;
        if is_full {
            return Ok(self.full_range.clone());
        }
        let mut used = HashSet::with_capacity(location.0.len());
        for pg in &location.0 {
            used.insert(pg.part_idx as isize);
        }
        Ok(used)
    }

    // go: listPartitionPruner.findUsedListPartitions L1
    fn find_used_list_partitions(&self, conds: &[ExprRef]) -> Result<HashSet<isize>, Error> {
        if conds.is_empty() {
            return Ok(self.full_range.clone());
        }
        let expr_cols = &self.list_prune.prune_expr_cols;
        let Some(prune_expr) = self.list_prune.prune_expr.as_ref() else {
            return Ok(self.full_range.clone());
        };
        let ranges = self.detach_cond_and_build_range(conds, expr_cols)?;
        let mut used = HashSet::with_capacity(ranges.len());
        let tc = self.ctx.vars.stmt_ctx().type_ctx();
        let ectx = self.ctx.eval_ctx();
        let defs = self.pi.definitions.as_deref().unwrap_or(&[]);

        for r in &ranges {
            if r.high_val.len() != expr_cols.len() || r.is_full_range(false) {
                return Ok(self.full_range.clone());
            }
            let idxs: HashSet<isize> = if !r.is_point_nullable(&tc) {
                if !matches!(prune_expr.as_ref(), Expr::Column(_)) {
                    return Ok(self.full_range.clone());
                }
                self.list_prune
                    .locate_partition_by_range(ectx.as_ref(), r)?
            } else {
                let row = mut_row_from_datums(&r.high_val);
                let val_opt =
                    prune_expr.eval_int(ectx.as_ref(), &EvalState::new(), row.to_row())?;
                let (value, is_null) = match val_opt {
                    Some(v) => (v, false),
                    None => (0, true),
                };
                let mut m = HashSet::new();
                m.insert(
                    self.list_prune
                        .locate_partition(ectx.as_ref(), value, is_null),
                );
                m
            };
            for idx in idxs {
                let idx = self.pi.get_overlapping_dropping_partition_idx(idx);
                if idx == -1 {
                    continue;
                }
                if !self.partition_names.is_empty()
                    && !self
                        .processor
                        .find_by_name(self.partition_names, &defs[idx as usize].name.l)
                {
                    continue;
                }
                used.insert(idx);
            }
        }
        Ok(used)
    }
}

impl PartitionProcessor {
    // go: PartitionProcessor.findUsedListPartitions L1
    fn find_used_list_partitions(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        conds: &[ExprRef],
        columns: &[Arc<Column>],
    ) -> Result<Vec<isize>, Error> {
        let pi = tbl.meta().get_partition_info().expect("partitioned table");
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        let Some(part_expr) = tbl.partition_expr()? else {
            return Ok(vec![FullRange]);
        };
        let Some(flp) = part_expr.for_list_pruning.as_ref() else {
            return Ok(vec![FullRange]);
        };
        let list_pruner = new_list_partition_pruner(ctx, tbl, partition_names, *self, flp, columns);
        let used = if flp.col_prunes.is_empty() {
            list_pruner.find_used_list_partitions(conds)?
        } else {
            list_pruner.find_used_list_columns_partitions(conds)?
        };
        if used.contains(&FullRange) {
            let mut ret = Vec::with_capacity(defs.len());
            for (i, def) in defs.iter().enumerate() {
                if !partition_names.is_empty()
                    && !list_pruner
                        .processor
                        .find_by_name(partition_names, &def.name.l)
                {
                    continue;
                }
                if (i as isize) != pi.get_overlapping_dropping_partition_idx(i as isize) {
                    continue;
                }
                ret.push(i as isize);
            }
            if ret.len() == defs.len() {
                return Ok(vec![FullRange]);
            }
            return Ok(ret);
        }
        if used.len() == defs.len() {
            return Ok(vec![FullRange]);
        }
        let mut ret: Vec<isize> = used.into_iter().collect();
        ret.sort_unstable();
        Ok(ret)
    }

    // go: PartitionProcessor.pruneListPartition L1
    pub(crate) fn prune_list_partition(
        &self,
        ctx: &PlanCtx<'_>,
        tbl: &dyn PartitionedTable,
        partition_names: &[CIStr],
        conds: &[ExprRef],
        columns: &[Arc<Column>],
    ) -> Result<Vec<isize>, Error> {
        self.find_used_list_partitions(ctx, tbl, partition_names, conds, columns)
    }
}

// ---------------------------------------------------------------- RANGE / RANGE COLUMNS

#[derive(Clone, Debug)]
struct LessThanDataInt {
    data: Vec<i64>,
    unsigned: bool,
    maxvalue: bool,
}

impl LessThanDataInt {
    // go: lessThanDataInt.length L1
    fn length(&self) -> usize {
        self.data.len()
    }

    // go: lessThanDataInt.compare L1
    fn compare(&self, ith: usize, v: i64, unsigned: bool) -> isize {
        if ith + 1 == self.length() && self.maxvalue {
            return 1;
        }
        compare_int(self.data[ith], self.unsigned, v, unsigned)
    }
}

/// partitionRange represents `[start, end)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartitionRange {
    pub(crate) start: usize,
    pub(crate) end: usize,
}

/// partitionRangeOR represents `OR(range1, range2, ...)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PartitionRangeOR(pub(crate) Vec<PartitionRange>);

// go: fullRange L1
fn full_range(end: usize) -> PartitionRangeOR {
    PartitionRangeOR(vec![PartitionRange { start: 0, end }])
}

impl PartitionRangeOR {
    // go: partitionRangeOR.intersectionRange L1
    fn intersection_range(&self, start: usize, end: usize) -> PartitionRangeOR {
        let mut ret = Vec::with_capacity(self.0.len());
        for r1 in &self.0 {
            let (new_start, new_end) = intersection_range(r1.start, r1.end, start, end);
            if new_end > new_start {
                ret.push(PartitionRange {
                    start: new_start,
                    end: new_end,
                });
            }
        }
        PartitionRangeOR(ret)
    }

    // go: partitionRangeOR.Len L1
    fn len(&self) -> usize {
        self.0.len()
    }

    // go: partitionRangeOR.Less L1
    #[allow(dead_code)]
    fn less(&self, i: usize, j: usize) -> bool {
        self.0[i].start < self.0[j].start
    }

    // go: partitionRangeOR.Swap L1
    #[allow(dead_code)]
    fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    // go: partitionRangeOR.union L1
    fn union(mut self, x: PartitionRangeOR) -> PartitionRangeOR {
        self.0.extend(x.0);
        self.simplify()
    }

    // go: partitionRangeOR.simplify L1
    fn simplify(mut self) -> PartitionRangeOR {
        if self.0.is_empty() {
            return self;
        }
        // Preserve Go `sort.Sort` ordering by `start`.
        let _ = self.len();
        self.0.sort_by_key(|r| r.start);
        let mut res = Vec::with_capacity(self.0.len());
        res.push(self.0[0]);
        for curr in self.0.into_iter().skip(1) {
            let last = res.last_mut().expect("non-empty");
            if curr.start > last.end {
                res.push(curr);
            } else if curr.end > last.end {
                last.end = curr.end;
            }
        }
        PartitionRangeOR(res)
    }

    // go: partitionRangeOR.intersection L1
    fn intersection(self, x: PartitionRangeOR) -> PartitionRangeOR {
        if self.len() == 1 {
            return x.intersection_range(self.0[0].start, self.0[0].end);
        }
        if x.len() == 1 {
            return self.intersection_range(x.0[0].start, x.0[0].end);
        }
        let (big, small) = if self.len() > x.len() {
            (self, x)
        } else {
            (x, self)
        };
        let mut res = Vec::with_capacity(small.len());
        for r in &small.0 {
            let tmp = big.intersection_range(r.start, r.end);
            res.extend(tmp.0);
        }
        PartitionRangeOR(res).simplify()
    }
}

// go: intersectionRange L1
fn intersection_range(
    start: usize,
    end: usize,
    new_start: usize,
    new_end: usize,
) -> (usize, usize) {
    (start.max(new_start), end.min(new_end))
}

impl PartitionProcessor {
    // go: PartitionProcessor.pruneRangePartition L1
    pub(crate) fn prune_range_partition(
        &self,
        ctx: &PlanCtx<'_>,
        pi: &PartitionInfo,
        tbl: &dyn PartitionedTable,
        conds: &[ExprRef],
        columns: &[Arc<Column>],
        names: &[Arc<tidb_types::field_name::FieldName>],
    ) -> Result<PartitionRangeOR, Error> {
        let Some(part_expr) = tbl.partition_expr()? else {
            return Ok(full_range(pi.definitions.as_deref().unwrap_or(&[]).len()));
        };
        let defs = pi.definitions.as_deref().unwrap_or(&[]);

        // Partition by range columns.
        if !pi.columns.as_deref().unwrap_or(&[]).is_empty() {
            return self.prune_range_columns_partition(ctx, conds, pi, &part_expr, columns);
        }

        // Partition by range.
        let (col, fn_opt, mono) = make_partition_by_fn_col(ctx, columns, names, &pi.expr)?;
        let result = full_range(defs.len());
        let Some(col) = col else {
            return Ok(result);
        };
        let Some(frp) = part_expr.for_range_pruning.as_ref() else {
            return Ok(result);
        };

        let mut pruner = PartitionRangePruner::Range(Box::new(RangePruner {
            less_than: LessThanDataInt {
                data: frp.less_than.clone(),
                unsigned: has_unsigned_flag(col.get_static_type().get_flag()),
                maxvalue: frp.max_value,
            },
            col,
            part_fn: fn_opt,
            monotonous: mono,
        }));
        Ok(partition_range_for_cnf_expr(
            ctx,
            conds,
            &mut pruner,
            result,
        ))
    }

    // go: PartitionProcessor.pruneRangeColumnsPartition L1
    fn prune_range_columns_partition(
        &self,
        ctx: &PlanCtx<'_>,
        conds: &[ExprRef],
        pi: &PartitionInfo,
        pe: &PartitionExpr,
        columns: &[Arc<Column>],
    ) -> Result<PartitionRangeOR, Error> {
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        let mut result = full_range(defs.len());
        if pi.columns.as_deref().unwrap_or(&[]).is_empty() {
            return Ok(result);
        }
        let Some(frcp) = pe.for_range_columns_pruning.as_ref() else {
            return Ok(result);
        };
        if let Ok(pruner) = make_range_column_pruner(columns, pi, frcp, &pe.column_offset) {
            let mut pruner = PartitionRangePruner::RangeColumns(pruner);
            result = partition_range_for_cnf_expr(ctx, conds, &mut pruner, result);
        }
        Ok(result)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MonotoneMode {
    Invalid,
    Strict,
    NonStrict,
}

// go: getMonotoneMode L1
fn get_monotone_mode(fn_name: &str) -> MonotoneMode {
    match fn_name {
        ast_funcs::Year | ast_funcs::ToDays => MonotoneMode::NonStrict,
        ast_funcs::UnixTimestamp | ast_funcs::Plus | ast_funcs::Minus => MonotoneMode::Strict,
        _ => MonotoneMode::Invalid,
    }
}

type PartitionByFnCol = (Option<Arc<Column>>, Option<ScalarFunction>, MonotoneMode);

// go: makePartitionByFnCol L1
fn make_partition_by_fn_col(
    sctx: &PlanCtx<'_>,
    columns: &[Arc<Column>],
    names: &[Arc<tidb_types::field_name::FieldName>],
    partition_expr: &str,
) -> Result<PartitionByFnCol, Error> {
    let mut monotonous = MonotoneMode::Invalid;
    let schema = new_schema(columns.to_vec());
    // Match Go's PlanID increment (`rule_partition_processor.go:1112`).
    sctx.vars.state.plan_id.0.fetch_add(1, Ordering::SeqCst);
    let opts = BuildOptions::with_input_schema_and_names(Some(&schema), Some(names), None);
    let bctx: BuildContextRef = Arc::clone(&sctx.expr_ctx) as BuildContextRef;
    let part_expr = parse_simple_expr(&bctx, partition_expr, &opts)?;
    let mut col: Option<Arc<Column>> = None;
    let mut fn_out: Option<ScalarFunction> = None;

    match part_expr.as_ref() {
        Expr::ScalarFunction(raw) => {
            let args = raw.get_args();
            if raw.func_name.l == ast_funcs::Floor {
                if let Some(Expr::ScalarFunction(ut)) = args.first().map(Arc::as_ref)
                    && ut.func_name.l == ast_funcs::UnixTimestamp
                {
                    let args1 = ut.get_args();
                    if args1.len() == 1
                        && let Expr::Column(c) = args1[0].as_ref()
                    {
                        return Ok((
                            Some(Arc::new(c.clone())),
                            Some(raw.clone()),
                            MonotoneMode::NonStrict,
                        ));
                    }
                }
            } else if raw.func_name.l == ast_funcs::Extract
                && args.len() >= 2
                && let Expr::Constant(con) = args[0].as_ref()
            {
                let extracted_col: Option<&Column> = match args[1].as_ref() {
                    Expr::Column(c) => Some(c),
                    Expr::ScalarFunction(expr)
                        if expr.function.pb_code() == ScalarFuncSig::CastTimeAsDuration as i32 =>
                    {
                        match expr.get_args().first().map(Arc::as_ref) {
                            Some(Expr::Column(c)) => Some(c),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                if let Some(c) = extracted_col
                    && con.value.kind() == KindString
                {
                    let val = con.value.get_string();
                    let col_type = c.get_static_type().get_type();
                    match col_type {
                        TypeDate | TypeDatetime => {
                            let mode = if val == b"YEAR" || val == b"YEAR_MONTH" {
                                MonotoneMode::NonStrict
                            } else {
                                monotonous
                            };
                            return Ok((Some(Arc::new(c.clone())), Some(raw.clone()), mode));
                        }
                        TypeDuration => {
                            let mode = matches!(
                                val,
                                b"HOUR" | b"HOUR_MINUTE" | b"HOUR_SECOND" | b"HOUR_MICROSECOND"
                            );
                            return Ok((
                                Some(Arc::new(c.clone())),
                                Some(raw.clone()),
                                if mode {
                                    MonotoneMode::NonStrict
                                } else {
                                    monotonous
                                },
                            ));
                        }
                        _ => {}
                    }
                }
            }

            fn_out = Some(raw.clone());
            monotonous = get_monotone_mode(&raw.func_name.l);
            if extract_column_set(args).len() == 1
                && let Some(Expr::Column(col1)) = args.first().map(Arc::as_ref)
            {
                col = Some(Arc::new(col1.clone()));
            }
        }
        Expr::Column(raw) => {
            col = Some(Arc::new(raw.clone()));
        }
        _ => {}
    }

    Ok((col, fn_out, monotonous))
}

enum PartitionRangePruner {
    Range(Box<RangePruner>),
    RangeColumns(RangeColumnsPruner),
}

impl PartitionRangePruner {
    // glue: enum dispatch replacing Go partitionRangePruner interface
    fn partition_range_for_expr(
        &mut self,
        sctx: &PlanCtx<'_>,
        expr: &ExprRef,
    ) -> (usize, usize, bool) {
        match self {
            PartitionRangePruner::Range(p) => p.partition_range_for_expr(sctx, expr),
            PartitionRangePruner::RangeColumns(p) => p.partition_range_for_expr(sctx, expr),
        }
    }

    // glue: enum dispatch replacing Go partitionRangePruner interface
    fn full_range(&self) -> PartitionRangeOR {
        match self {
            PartitionRangePruner::Range(p) => p.full_range(),
            PartitionRangePruner::RangeColumns(p) => p.full_range(),
        }
    }
}

struct RangePruner {
    less_than: LessThanDataInt,
    col: Arc<Column>,
    part_fn: Option<ScalarFunction>,
    monotonous: MonotoneMode,
}

#[derive(Default)]
struct DataForPrune {
    op: &'static str,
    c: i64,
    unsigned: bool,
}

impl RangePruner {
    // go: rangePruner.partitionRangeForExpr L1
    fn partition_range_for_expr(&self, sctx: &PlanCtx<'_>, expr: &ExprRef) -> (usize, usize, bool) {
        if let Expr::Constant(const_expr) = expr.as_ref() {
            let tc = sctx.vars.stmt_ctx().type_ctx();
            let (b, err) = const_expr.value.to_bool(&tc);
            if err.is_ok() && b == 0 {
                return (0, 0, true);
            }
        }
        let Some(data) = self.extract_data_for_prune(sctx, expr) else {
            return (0, 0, false);
        };
        let (start, end) = prune_use_binary_search(&self.less_than, &data);
        (start, end, true)
    }

    // go: rangePruner.fullRange L1
    fn full_range(&self) -> PartitionRangeOR {
        full_range(self.less_than.length())
    }

    // go: rangePruner.extractDataForPrune L1
    fn extract_data_for_prune(&self, sctx: &PlanCtx<'_>, expr: &ExprRef) -> Option<DataForPrune> {
        let Expr::ScalarFunction(op) = expr.as_ref() else {
            return None;
        };
        let mut ret = DataForPrune::default();
        match op.func_name.l.as_str() {
            ast_funcs::EQ => ret.op = ast_funcs::EQ,
            ast_funcs::LT => ret.op = ast_funcs::LT,
            ast_funcs::GT => ret.op = ast_funcs::GT,
            ast_funcs::LE => ret.op = ast_funcs::LE,
            ast_funcs::GE => ret.op = ast_funcs::GE,
            ast_funcs::NullEQ => ret.op = ast_funcs::NullEQ,
            ast_funcs::IsNull => {
                if let Some(Expr::Column(arg0)) = op.get_args().first().map(Arc::as_ref)
                    && arg0.id == self.col.id
                {
                    ret.op = ast_funcs::IsNull;
                    return Some(ret);
                }
                return None;
            }
            _ => return None,
        }

        let args = op.get_args();
        if args.len() < 2 {
            return None;
        }
        let con_ref: Option<&ExprRef> = if let Expr::Column(arg0) = args[0].as_ref()
            && arg0.id == self.col.id
            && matches!(args[1].as_ref(), Expr::Constant(_))
        {
            Some(&args[1])
        } else if let Expr::Column(arg1) = args[1].as_ref()
            && arg1.id == self.col.id
            && matches!(args[0].as_ref(), Expr::Constant(_))
        {
            ret.op = opposite(ret.op);
            Some(&args[0])
        } else {
            None
        };
        let con_ref = con_ref?;

        let const_expr: ExprRef = if let Some(part_fn) = self.part_fn.as_ref() {
            if self.monotonous == MonotoneMode::Invalid && ret.op != ast_funcs::EQ {
                return None;
            }
            let replaced = replace_column_with_const(part_fn, con_ref);
            if self.monotonous == MonotoneMode::NonStrict {
                ret.op = relax_op(ret.op);
            }
            Expr::ScalarFunction(replaced).into_ref()
        } else {
            Arc::clone(con_ref)
        };

        let ectx = sctx.eval_ctx();
        let eval_res = const_expr
            .eval_int(ectx.as_ref(), &EvalState::new(), Row::default())
            .ok()?;
        match eval_res {
            Some(c) => {
                if ret.op == ast_funcs::NullEQ {
                    ret.op = ast_funcs::EQ;
                }
                ret.c = c;
                ret.unsigned = has_unsigned_flag(const_expr.get_type(ectx.as_ref()).get_flag());
                Some(ret)
            }
            None if ret.op == ast_funcs::NullEQ => {
                ret.op = ast_funcs::IsNull;
                Some(ret)
            }
            None => None,
        }
    }
}

// go: replaceColumnWithConst L2 (clones ScalarFunction instead of mutating shared ExprRef)
fn replace_column_with_const(part_fn: &ScalarFunction, con: &ExprRef) -> ScalarFunction {
    let mut cloned = part_fn.clone();
    if cloned.func_name.l == ast_funcs::Floor {
        if let Some(Expr::ScalarFunction(ut)) = cloned.function.args.first().map(Arc::as_ref)
            && ut.func_name.l == ast_funcs::UnixTimestamp
        {
            let mut ut_cloned = ut.clone();
            if !ut_cloned.function.args.is_empty() {
                ut_cloned.function.args[0] = Arc::clone(con);
                ut_cloned.clean_hash_code();
                cloned.function.args[0] = Expr::ScalarFunction(ut_cloned).into_ref();
                cloned.clean_hash_code();
                return cloned;
            }
        }
    } else if cloned.func_name.l == ast_funcs::Extract && cloned.function.args.len() >= 2 {
        if let Expr::ScalarFunction(expr) = cloned.function.args[1].as_ref()
            && expr.function.pb_code() == ScalarFuncSig::CastTimeAsDuration as i32
        {
            let mut expr_cloned = expr.clone();
            if !expr_cloned.function.args.is_empty() {
                expr_cloned.function.args[0] = Arc::clone(con);
                expr_cloned.clean_hash_code();
                cloned.function.args[1] = Expr::ScalarFunction(expr_cloned).into_ref();
                cloned.clean_hash_code();
                return cloned;
            }
        }
        cloned.function.args[1] = Arc::clone(con);
        cloned.clean_hash_code();
        return cloned;
    }

    if !cloned.function.args.is_empty() {
        cloned.function.args[0] = Arc::clone(con);
        cloned.clean_hash_code();
    }
    cloned
}

// go: opposite L1
fn opposite(op: &'static str) -> &'static str {
    match op {
        ast_funcs::EQ => ast_funcs::EQ,
        ast_funcs::LT => ast_funcs::GT,
        ast_funcs::GT => ast_funcs::LT,
        ast_funcs::LE => ast_funcs::GE,
        ast_funcs::GE => ast_funcs::LE,
        ast_funcs::NullEQ => ast_funcs::NullEQ,
        other => panic!("invalid input parameter {other}"),
    }
}

// go: relaxOP L1
fn relax_op(op: &'static str) -> &'static str {
    match op {
        ast_funcs::LT => ast_funcs::LE,
        ast_funcs::GT => ast_funcs::GE,
        other => other,
    }
}

// go: pruneUseBinarySearch L1
fn prune_use_binary_search(less_than: &LessThanDataInt, data: &DataForPrune) -> (usize, usize) {
    let length = less_than.length();
    let (start, mut end) = match data.op {
        ast_funcs::EQ => {
            let pos =
                binary_search_usize(length, |i| less_than.compare(i, data.c, data.unsigned) > 0);
            (pos, pos + 1)
        }
        ast_funcs::LT => {
            let pos =
                binary_search_usize(length, |i| less_than.compare(i, data.c, data.unsigned) >= 0);
            (0, pos + 1)
        }
        ast_funcs::GE => {
            let pos =
                binary_search_usize(length, |i| less_than.compare(i, data.c, data.unsigned) > 0);
            (pos, length)
        }
        ast_funcs::GT => {
            let pos = binary_search_usize(length, |i| {
                less_than.compare(i, data.c.wrapping_add(1), data.unsigned) > 0
            });
            (pos, length)
        }
        ast_funcs::LE => {
            let pos =
                binary_search_usize(length, |i| less_than.compare(i, data.c, data.unsigned) > 0);
            (0, pos + 1)
        }
        ast_funcs::IsNull => (0, 1),
        _ => (0, length),
    };
    if end > length {
        end = length;
    }
    (start, end)
}

/// Go `sort.Search(n, f)` equivalent on `[0, n)`.
// glue: Go stdlib sort.Search helper
fn binary_search_usize(n: usize, mut f: impl FnMut(usize) -> bool) -> usize {
    let mut i = 0usize;
    let mut j = n;
    while i < j {
        let h = i + (j - i) / 2;
        if !f(h) {
            i = h + 1;
        } else {
            j = h;
        }
    }
    i
}

// go: partitionRangeForCNFExpr L1
fn partition_range_for_cnf_expr(
    sctx: &PlanCtx<'_>,
    exprs: &[ExprRef],
    pruner: &mut PartitionRangePruner,
    mut result: PartitionRangeOR,
) -> PartitionRangeOR {
    if let PartitionRangePruner::RangeColumns(columns_pruner) = pruner
        && columns_pruner.part_cols.len() > 1
    {
        return multi_column_range_columns_pruner(sctx, exprs, columns_pruner, result);
    }
    for expr in exprs {
        result = partition_range_for_expr(sctx, expr, pruner, result);
    }
    result
}

// go: partitionRangeForExpr L1
fn partition_range_for_expr(
    sctx: &PlanCtx<'_>,
    expr: &ExprRef,
    pruner: &mut PartitionRangePruner,
    result: PartitionRangeOR,
) -> PartitionRangeOR {
    if let Expr::ScalarFunction(op) = expr.as_ref() {
        if op.func_name.l == ast_funcs::LogicAnd {
            return partition_range_for_cnf_expr(sctx, op.get_args(), pruner, result);
        } else if op.func_name.l == ast_funcs::LogicOr {
            let args = op.get_args();
            let new_range = partition_range_for_or_expr(sctx, &args[0], &args[1], pruner);
            return result.intersection(new_range);
        } else if op.func_name.l == ast_funcs::In {
            let new_range = match pruner {
                PartitionRangePruner::Range(p) => {
                    partition_range_for_in_expr(sctx, op.get_args(), p)
                }
                PartitionRangePruner::RangeColumns(p) => {
                    partition_range_column_for_in_expr(sctx, op.get_args(), p)
                }
            };
            return result.intersection(new_range);
        }
    }

    let (start, end, ok) = pruner.partition_range_for_expr(sctx, expr);
    if !ok {
        return result;
    }
    result.intersection_range(start, end)
}

// go: partitionRangeForOrExpr L1
fn partition_range_for_or_expr(
    sctx: &PlanCtx<'_>,
    expr1: &ExprRef,
    expr2: &ExprRef,
    pruner: &mut PartitionRangePruner,
) -> PartitionRangeOR {
    let full1 = pruner.full_range();
    let tmp1 = partition_range_for_expr(sctx, expr1, pruner, full1);
    let full2 = pruner.full_range();
    let tmp2 = partition_range_for_expr(sctx, expr2, pruner, full2);
    tmp1.union(tmp2)
}

// go: partitionRangeColumnForInExpr L1
fn partition_range_column_for_in_expr(
    sctx: &PlanCtx<'_>,
    args: &[ExprRef],
    pruner: &RangeColumnsPruner,
) -> PartitionRangeOR {
    let Some(Expr::Column(col)) = args.first().map(Arc::as_ref) else {
        return pruner.full_range();
    };
    if col.id != pruner.part_cols[0].id {
        return pruner.full_range();
    }

    let mut result = Vec::new();
    for arg in &args[1..] {
        let Expr::Constant(const_expr) = arg.as_ref() else {
            return pruner.full_range();
        };
        match const_expr.value.kind() {
            KindInt64 | KindUint64 | KindMysqlTime | KindString => {}
            KindNull => {
                result.push(PartitionRange { start: 0, end: 1 });
                continue;
            }
            _ => return pruner.full_range(),
        }
        let Ok(sf) = new_function(
            sctx.expr_ctx.as_ref(),
            ast_funcs::EQ,
            new_field_type(KindInt64),
            vec![Arc::clone(&args[0]), Arc::clone(arg)],
        ) else {
            return pruner.full_range();
        };
        let (start, end, ok) = pruner.partition_range_for_expr(sctx, &sf);
        if !ok {
            return pruner.full_range();
        }
        result.push(PartitionRange { start, end });
    }
    PartitionRangeOR(result).simplify()
}

// go: partitionRangeForInExpr L1
fn partition_range_for_in_expr(
    sctx: &PlanCtx<'_>,
    args: &[ExprRef],
    pruner: &RangePruner,
) -> PartitionRangeOR {
    let Some(Expr::Column(col)) = args.first().map(Arc::as_ref) else {
        return pruner.full_range();
    };
    if col.id != pruner.col.id {
        return pruner.full_range();
    }

    let ectx = sctx.eval_ctx();
    let mut result = Vec::new();
    for arg in &args[1..] {
        let Expr::Constant(const_expr) = arg.as_ref() else {
            return pruner.full_range();
        };
        if const_expr.value.kind() == KindNull {
            result.push(PartitionRange { start: 0, end: 1 });
            continue;
        }
        let (val, unsigned) = if let Some(part_fn) = pruner.part_fn.as_ref() {
            let part_fn_const = replace_column_with_const(part_fn, arg);
            let Ok(v_opt) =
                part_fn_const.eval_int(ectx.as_ref(), &EvalState::new(), Row::default())
            else {
                return pruner.full_range();
            };
            (
                v_opt.unwrap_or(0),
                has_unsigned_flag(part_fn_const.get_static_type().get_flag()),
            )
        } else {
            let Ok(v_opt) = const_expr.eval_int(ectx.as_ref(), &EvalState::new(), Row::default())
            else {
                return pruner.full_range();
            };
            (
                v_opt.unwrap_or(0),
                has_unsigned_flag(
                    const_expr
                        .get_type(ectx.as_ref())
                        .map_or(0, |t| t.get_flag()),
                ),
            )
        };
        let (start, end) = prune_use_binary_search(
            &pruner.less_than,
            &DataForPrune {
                op: ast_funcs::EQ,
                c: val,
                unsigned,
            },
        );
        result.push(PartitionRange { start, end });
    }
    PartitionRangeOR(result).simplify()
}

// ---------------------------------------------------------------- RANGE COLUMNS

struct RangeColumnsPruner {
    less_than: Vec<Vec<Option<ExprRef>>>,
    part_cols: Vec<Arc<Column>>,
}

// go: makeRangeColumnPruner L1
fn make_range_column_pruner(
    columns: &[Arc<Column>],
    pi: &PartitionInfo,
    from: &ForRangeColumnsPruning,
    offsets: &[usize],
) -> Result<RangeColumnsPruner, Error> {
    let defs = pi.definitions.as_deref().unwrap_or(&[]);
    if defs.len() != from.less_than.len() {
        return Err(tidb_base::errors::new(format!(
            "internal error len(pi.Definitions) != len(from.LessThan) {} != {}",
            defs.len(),
            from.less_than.len()
        )));
    }
    let part_cols: Vec<Arc<Column>> = offsets.iter().map(|&o| Arc::clone(&columns[o])).collect();
    let less_than = from.less_than.clone();
    Ok(RangeColumnsPruner {
        less_than,
        part_cols,
    })
}

impl RangeColumnsPruner {
    // go: rangeColumnsPruner.fullRange L1
    fn full_range(&self) -> PartitionRangeOR {
        full_range(self.less_than.len())
    }

    // go: rangeColumnsPruner.getPartCol L1
    fn get_part_col(&self, col_id: i64) -> Option<&Arc<Column>> {
        self.part_cols.iter().find(|c| c.id == col_id)
    }

    // go: rangeColumnsPruner.partitionRangeForExpr L1
    fn partition_range_for_expr(&self, sctx: &PlanCtx<'_>, expr: &ExprRef) -> (usize, usize, bool) {
        let length = self.less_than.len();
        let Expr::ScalarFunction(op) = expr.as_ref() else {
            return (0, length, false);
        };
        let mut op_name: &'static str = match op.func_name.l.as_str() {
            ast_funcs::EQ => ast_funcs::EQ,
            ast_funcs::LT => ast_funcs::LT,
            ast_funcs::GT => ast_funcs::GT,
            ast_funcs::LE => ast_funcs::LE,
            ast_funcs::GE => ast_funcs::GE,
            ast_funcs::NullEQ => ast_funcs::NullEQ,
            ast_funcs::IsNull => {
                if let Some(Expr::Column(arg0)) = op.get_args().first().map(Arc::as_ref)
                    && self.part_cols.len() == 1
                    && arg0.id == self.part_cols[0].id
                {
                    return (0, 1, true);
                }
                return (0, length, false);
            }
            _ => return (0, length, false),
        };

        let args = op.get_args();
        if args.len() < 2 {
            return (0, length, false);
        }
        let (col, con_ref, con): (&Column, &ExprRef, &Constant) =
            if let (Expr::Column(c), Expr::Constant(k)) = (args[0].as_ref(), args[1].as_ref()) {
                (c, &args[1], k)
            } else if let (Expr::Constant(k), Expr::Column(c)) =
                (args[0].as_ref(), args[1].as_ref())
            {
                op_name = opposite(op_name);
                (c, &args[0], k)
            } else {
                return (0, length, false);
            };
        let Some(part_col) = self.get_part_col(col.id) else {
            return (0, length, false);
        };

        if op_name == ast_funcs::NullEQ {
            if con.value.is_null() {
                return (0, 1, true);
            }
            op_name = ast_funcs::EQ;
        }

        let (_, expr_coll) = expr.charset_and_collation();
        let col_coll = part_col.ret_type.get_collate();
        if expr_coll != col_coll && (op_name != ast_funcs::EQ || !is_bin_collation(expr_coll)) {
            return (0, length, true);
        }

        let (start, end) = self.prune_use_binary_search(sctx, op_name, con_ref);
        (start, end, true)
    }

    // go: rangeColumnsPruner.pruneUseBinarySearch L1
    fn prune_use_binary_search(
        &self,
        sctx: &PlanCtx<'_>,
        op: &str,
        data: &ExprRef,
    ) -> (usize, usize) {
        let length = self.less_than.len();
        if self.part_cols.len() > 1 {
            return (0, length);
        }
        let char_set = self.part_cols[0].ret_type.get_charset().to_owned();
        let collation = self.part_cols[0].ret_type.get_collate().to_owned();
        let bctx = sctx.expr_ctx.as_ref();
        let ectx = sctx.eval_ctx();

        let mut saved_error: Option<Error> = None;
        let mut is_null = false;

        let mut compare = |ith: usize, cmp_op: &str| -> bool {
            for i in 0..self.part_cols.len() {
                let Some(lt_expr) = self.less_than[ith].get(i).and_then(|o| o.as_ref()) else {
                    return true;
                };
                let mut expr = match new_function_base(
                    bctx,
                    cmp_op,
                    new_field_type(TypeLonglong),
                    vec![Arc::clone(lt_expr), Arc::clone(data)],
                ) {
                    Ok(e) => e,
                    Err(err) => {
                        saved_error = Some(err);
                        return true;
                    }
                };
                if let Expr::ScalarFunction(sf) = Arc::make_mut(&mut expr) {
                    sf.set_charset_and_collation(&char_set, &collation);
                }
                match expr.eval_int(ectx.as_ref(), &EvalState::new(), Row::default()) {
                    Ok(Some(val)) => {
                        is_null = false;
                        if val > 0 {
                            return true;
                        }
                    }
                    Ok(None) => {
                        is_null = true;
                    }
                    Err(err) => {
                        saved_error = Some(err);
                        return true;
                    }
                }
            }
            false
        };

        let (start, mut end) = match op {
            ast_funcs::EQ => {
                let pos = binary_search_usize(length, |i| compare(i, ast_funcs::GT));
                (pos, pos + 1)
            }
            ast_funcs::LT => {
                let pos = binary_search_usize(length, |i| compare(i, ast_funcs::GE));
                (0, pos + 1)
            }
            ast_funcs::GE | ast_funcs::GT => {
                let pos = binary_search_usize(length, |i| compare(i, ast_funcs::GT));
                (pos, length)
            }
            ast_funcs::LE => {
                let pos = binary_search_usize(length, |i| compare(i, ast_funcs::GT));
                (0, pos + 1)
            }
            _ => (0, length),
        };

        if saved_error.is_some() || is_null {
            return (0, length);
        }
        if end > length {
            end = length;
        }
        (start, end)
    }
}

// go: minCmp L1
fn min_cmp<'a>(
    ctx: &'a PlanCtx<'a>,
    low_val: &'a [Datum],
    columns_pruner: &'a RangeColumnsPruner,
    comparer: &'a [&'static dyn Collator],
    low_exclude: bool,
    got_error: &'a mut bool,
) -> impl FnMut(usize) -> bool + 'a {
    move |i: usize| -> bool {
        let tc = ctx.vars.stmt_ctx().type_ctx();
        for j in 0..low_val.len() {
            let Some(expr) = columns_pruner.less_than[i].get(j).and_then(|o| o.as_ref()) else {
                return true;
            };
            let Expr::Constant(con) = expr.as_ref() else {
                return true;
            };
            let (cmp, err) = con.value.compare(&tc, &low_val[j], comparer[j]);
            if err.is_err() {
                *got_error = true;
            }
            if cmp > 0 {
                return true;
            }
            if cmp < 0 {
                return false;
            }
        }
        if low_val.len() < columns_pruner.less_than[i].len() {
            if low_exclude {
                return false;
            }
            let col_idx = low_val.len();
            let col = &columns_pruner.part_cols[col_idx];
            let Some(con_expr) = columns_pruner.less_than[i][col_idx].as_ref() else {
                return true;
            };
            if !has_not_null_flag(col.ret_type.get_flag()) {
                return true;
            }
            if let Expr::Constant(con) = con_expr.as_ref() {
                match col.ret_type.eval_type() {
                    ETInt => {
                        if has_unsigned_flag(col.ret_type.get_flag()) {
                            if con.value.get_uint64() == 0 {
                                return false;
                            }
                        } else if con.value.get_int64()
                            == integer_signed_lower_bound(col.get_static_type().get_type())
                        {
                            return false;
                        }
                    }
                    ETDatetime if con.value.get_mysql_time().is_zero() => {
                        return false;
                    }
                    ETString if con.value.get_string().is_empty() => {
                        return false;
                    }
                    _ => {}
                }
            }
            return true;
        }
        false
    }
}

// go: maxCmp L1
fn max_cmp<'a>(
    ctx: &'a PlanCtx<'a>,
    hi_val: &'a [Datum],
    columns_pruner: &'a RangeColumnsPruner,
    comparer: &'a [&'static dyn Collator],
    hi_exclude: bool,
    got_error: &'a mut bool,
) -> impl FnMut(usize) -> bool + 'a {
    move |i: usize| -> bool {
        let tc = ctx.vars.stmt_ctx().type_ctx();
        for j in 0..hi_val.len() {
            let Some(expr) = columns_pruner.less_than[i].get(j).and_then(|o| o.as_ref()) else {
                return true;
            };
            let Expr::Constant(con) = expr.as_ref() else {
                return false;
            };
            let (cmp, err) = con.value.compare(&tc, &hi_val[j], comparer[j]);
            if err.is_err() {
                *got_error = true;
            }
            if cmp > 0 {
                return true;
            }
            if cmp < 0 {
                return false;
            }
        }
        if hi_val.len() < columns_pruner.less_than[i].len()
            && columns_pruner.less_than[i][hi_val.len()].is_none()
        {
            return true;
        }
        hi_exclude
    }
}

// go: multiColumnRangeColumnsPruner L1
fn multi_column_range_columns_pruner(
    sctx: &PlanCtx<'_>,
    exprs: &[ExprRef],
    columns_pruner: &RangeColumnsPruner,
    result: PartitionRangeOR,
) -> PartitionRangeOR {
    let lens: Vec<isize> = columns_pruner
        .part_cols
        .iter()
        .map(|c| c.ret_type.get_flen())
        .collect();
    let rctx = sctx.ranger_ctx();
    let Ok(res) = detach_cond_and_build_range_for_partition(
        &rctx,
        exprs,
        &columns_pruner.part_cols,
        &lens,
        sctx.vars.range_max_size,
    ) else {
        return full_range(columns_pruner.less_than.len());
    };
    if res.ranges.is_empty() {
        if res.access_conds.is_empty() && res.remained_conds.is_empty() {
            return PartitionRangeOR::default();
        }
        return full_range(columns_pruner.less_than.len());
    }

    let mut range_or = Vec::with_capacity(res.ranges.len());
    let mut got_error = false;
    for r in &res.ranges {
        let start = {
            let min_comparer = min_cmp(
                sctx,
                &r.low_val,
                columns_pruner,
                &r.collators,
                r.low_exclude,
                &mut got_error,
            );
            binary_search_usize(columns_pruner.less_than.len(), min_comparer)
        };
        if got_error {
            return full_range(columns_pruner.less_than.len());
        }
        let mut end = {
            let max_comparer = max_cmp(
                sctx,
                &r.high_val,
                columns_pruner,
                &r.collators,
                r.high_exclude,
                &mut got_error,
            );
            binary_search_usize(columns_pruner.less_than.len(), max_comparer)
        };
        if got_error {
            return full_range(columns_pruner.less_than.len());
        }
        if end < columns_pruner.less_than.len() {
            end += 1;
        }
        range_or.push(PartitionRange { start, end });
    }
    result.intersection(PartitionRangeOR(range_or)).simplify()
}
