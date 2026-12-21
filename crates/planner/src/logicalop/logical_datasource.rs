//! go-file: pkg/planner/core/operator/logicalop/logical_datasource.go
//!
//! `DataSource`, a table scan before access paths are chosen. Fields that only the plan
//! builder's hint and statistics handling fill (`AstIndexHints`, `IndexHints`,
//! `IndexMergeHints`, `StatisticTable`, `TblColHists`, `PreferPartitions`,
//! `IS`) join with the builder (VS1-21) and the statistics (VS1-29): no function here reads
//! them. `Table table.Table` is read only for `Type().IsClusterTable()`, kept as the flag
//! `is_cluster_table` (the plan builder sets it from the table).

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use tidb_base::Error;
use tidb_base::intset::new_fast_int_set;
use tidb_base::kv;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, TypeLonglong, has_not_null_flag, has_pri_key_flag,
};
use tidb_expr_pushdown::infer_pushdown::push_down_exprs;
use tidb_expression::constant_propagation::propagate_constant;
use tidb_expression::util::{
    extract_columns, extract_columns_from_expressions, extract_cor_columns,
};
use tidb_expression::{
    Column, CorrelatedColumn, ExprRef, Schema, column2_exprs, gc_column_expr_is_tidb_shard,
    get_used_list, new_schema,
};
use tidb_model::{
    ColInfos, ColumnInfo, ExtraHandleID, ExtraHandleName, TableInfo, new_extra_handle_col_info,
};
use tidb_parser::model::CIStr;
use tidb_types::CowVec;
use tidb_types::field_name::FieldName;
use tidb_types::field_type::new_field_type;

use crate::arena::PlanId;
use crate::base::LogicalPlan;
use crate::core::constraint::delete_true_exprs;
use crate::core::rule_predicate_push_down::add_prefix4_shard_indexes;
use crate::core::rule_predicate_simplification::apply_predicate_simplification;
use crate::logicalop::{
    BaseLogicalPlan, LogicalProjection, LogicalSchemaProducer, new_base_logical_plan,
};
use crate::planctx::PlanCtx;
use crate::util::logicaltrace;
use crate::util::optimizetrace::LogicalOptimizeOp;
use crate::util::{AccessPath, HandleCols};

/// DataSource represents a tableScan without condition push down.
pub struct DataSource {
    /// The embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// The embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,
    /// `Table.Type().IsClusterTable()` (see the module doc).
    pub is_cluster_table: bool,
    /// Table (`table.Table`, populated when resolved via InfoSchemaLookup).
    pub table: Option<tidb_infoschema::table::TableRef>,
    /// TableInfo.
    pub table_info: Arc<TableInfo>,
    /// Columns.
    pub columns: ColInfos,
    /// DBName.
    pub db_name: CIStr,
    /// TableAsName.
    pub table_as_name: Option<CIStr>,
    /// PushedDownConds are the conditions that will be pushed down to coprocessor.
    pub pushed_down_conds: Vec<ExprRef>,
    /// AllConds contains all the filters on this table. For now it's maintained
    /// in predicate push down and used in partition pruning/index merge.
    pub all_conds: Vec<ExprRef>,
    /// PossibleAccessPaths stores all the possible access path for one specific logical
    /// alternative.
    pub possible_access_paths: Vec<AccessPath>,
    /// AllPossibleAccessPaths stores all the possible access paths before pruning.
    pub all_possible_access_paths: Vec<AccessPath>,
    /// The data source may be a partition, rather than a real table.
    pub partition_def_idx: Option<usize>,
    /// PhysicalTableID.
    pub physical_table_id: i64,
    /// PartitionNames.
    pub partition_names: Vec<CIStr>,
    /// handleCol represents the handle column for the datasource, either the
    /// int primary key column or extra handle column.
    pub handle_cols: Option<HandleCols>,
    /// UnMutableHandleCols.
    pub un_mutable_handle_cols: Option<HandleCols>,
    /// TblCols contains the original columns of table before being pruned, and it
    /// is used for estimating table scan cost.
    pub tbl_cols: CowVec<Arc<Column>>,
    /// Cached COW copy of `output_names` for `PhysPlanPartInfo` so candidate physical plans
    /// share one `Arc` instead of cloning `Vec<Arc<FieldName>>` per access path (`rs-native-opt`).
    pub cached_part_names: OnceLock<CowVec<Arc<FieldName>>>,
    /// TblColsByID.
    pub tbl_cols_by_id: HashMap<i64, Arc<Column>>,
    /// CommonHandleCols and CommonHandleLens save the info of primary key which is the
    /// clustered index.
    pub common_handle_cols: Vec<Arc<Column>>,
    /// CommonHandleLens.
    pub common_handle_lens: Vec<isize>,
    /// PreferStoreType means the DataSource is enforced to which storage.
    pub prefer_store_type: isize,
    /// PreferPartitions stores the partition list for each preferred store type (`PreferTiKV` / `PreferTiFlash`).
    pub prefer_partitions: HashMap<isize, Vec<CIStr>>,
    /// SampleInfo (TABLESAMPLE).
    pub sample_info: Option<Arc<crate::util::tablesampler::TableSampleInfo>>,
    /// IndexHints holds comment-style index hints from `PlanHints::index_hint_list`.
    pub index_hints: Vec<crate::hint::HintedIndex>,
    /// IndexMergeHints holds matched `USE_INDEX_MERGE` hints for this DataSource.
    pub index_merge_hints: Vec<crate::hint::HintedIndex>,
    /// IsForUpdateRead should be true in either of the following situations
    /// 1. use `inside insert`, `update`, `delete` or `select for update` statement
    /// 2. isolation level is RC
    pub is_for_update_read: bool,
    /// contain unique index and the first field is tidb_shard(),
    /// such as (tidb_shard(a), a ...), the fields are more than 2
    pub contain_expr_prefix_uk: bool,
    /// ColsRequiringFullLen is the columns that must be fetched with full length.
    pub cols_requiring_full_len: Vec<Arc<Column>>,
    /// Whether `ColsRequiringFullLen` was set (Go: the slice is not nil); column pruning
    /// sets it.
    pub cols_requiring_full_len_set: bool,
    /// AccessPathMinSelectivity is the minimal selectivity among the access paths.
    pub access_path_min_selectivity: f64,
    /// InterestingColumns stores columns from this DataSource that are used in the query.
    pub interesting_columns: Vec<Arc<Column>>,
    /// StatisticTable is the statistics of the table (`getStatsTable`, read by `initStats`).
    pub statistic_table: Option<Arc<tidb_statistics::Table>>,
    /// TableStats is the statistics of the whole table (`initStats`).
    pub table_stats: Option<Arc<crate::property::StatsInfo>>,
    /// TblColHists contains the Histogram of all original table columns,
    /// it is converted from StatisticTable, and used for IO/network cost estimating.
    pub tbl_col_hists: Option<Arc<tidb_statistics::HistColl>>,
}

impl DataSource {
    /// IsSingleScan checks whether the access path can be a single scan.
    // go: DataSource.IsSingleScan L1 [M-PLAN]
    pub fn is_single_scan(
        &self,
        ctx: &PlanCtx<'_>,
        cols: &[Option<Arc<Column>>],
        col_lens: &[isize],
    ) -> bool {
        crate::core::find_best_task::is_single_scan(self, ctx, cols, col_lens)
    }

    /// Init initializes DataSource. The fields are the struct literal Go's builder writes
    /// before `Init`; the schema is set right after (`SetSchema`).
    // go: DataSource.Init L1 [M-SELF]
    pub fn init(
        ctx: &PlanCtx<'_>,
        table_info: Arc<TableInfo>,
        db_name: CIStr,
        columns: impl Into<ColInfos>,
        schema: Schema,
        offset: isize,
    ) -> DataSource {
        DataSource {
            base: new_base_logical_plan(ctx, "DataSource", offset),
            sp: LogicalSchemaProducer::new(Some(schema)),
            is_cluster_table: false,
            table: None,
            physical_table_id: table_info.id,
            table_info,
            columns: columns.into(),
            db_name,
            table_as_name: None,
            pushed_down_conds: Vec::new(),
            all_conds: Vec::new(),
            possible_access_paths: Vec::new(),
            all_possible_access_paths: Vec::new(),
            partition_def_idx: None,
            partition_names: Vec::new(),
            handle_cols: None,
            un_mutable_handle_cols: None,
            tbl_cols: CowVec::new(),
            cached_part_names: OnceLock::new(),
            tbl_cols_by_id: HashMap::new(),
            common_handle_cols: Vec::new(),
            common_handle_lens: Vec::new(),
            prefer_store_type: 0,
            prefer_partitions: HashMap::new(),
            sample_info: None,
            index_hints: Vec::new(),
            index_merge_hints: Vec::new(),
            is_for_update_read: false,
            contain_expr_prefix_uk: false,
            cols_requiring_full_len: Vec::new(),
            cols_requiring_full_len_set: false,
            access_path_min_selectivity: 0.0,
            interesting_columns: Vec::new(),
            statistic_table: None,
            table_stats: None,
            tbl_col_hists: None,
        }
    }

    /// GetPKIsHandleCol gets the handle column if the PKIsHandle is true, otherwise,
    /// returns the ExtraHandleColumn.
    // go: DataSource.GetPKIsHandleCol L1
    pub fn get_pk_is_handle_col(&self, ctx: &PlanCtx<'_>) -> Option<Arc<Column>> {
        get_pk_is_handle_col_from_schema(
            &self.columns,
            self.schema(&ctx.arena),
            self.table_info.pk_is_handle,
        )
    }

    /// NewExtraHandleSchemaCol creates a new column for extra handle.
    // go: DataSource.NewExtraHandleSchemaCol L1 [M-CTX]
    pub fn new_extra_handle_schema_col(&self, ctx: &PlanCtx<'_>) -> Column {
        let mut tp = new_field_type(TypeLonglong);
        tp.set_flag(NotNullFlag | PriKeyFlag);
        Column {
            ret_type: Arc::new(tp),
            unique_id: ctx.vars.alloc_plan_column_id(),
            id: ExtraHandleID as i64,
            orig_name: format!(
                "{}.{}.{}",
                self.db_name.o, self.table_info.name.o, ExtraHandleName.o
            ),
            ..Column::default()
        }
    }

    /// AppendTableCol appends a column to the original columns of the table before pruning,
    /// accessed through ds.TblCols and ds.TblColsByID.
    // go: DataSource.AppendTableCol L1
    pub fn append_table_col(&mut self, col: Arc<Column>) {
        self.tbl_cols_by_id.insert(col.id, Arc::clone(&col));
        self.tbl_cols.push(col);
    }

    /// Returns a COW handle to `output_names` for `PhysPlanPartInfo`, cloning `NameSlice` at most
    /// once per `DataSource` across all candidate physical plans (`rs-native-opt`).
    // glue: cached CowVec<Arc<FieldName>> for PhysPlanPartInfo (rs-native-opt)
    pub fn part_column_names(&self, arena: &crate::PlanArena) -> CowVec<Arc<FieldName>> {
        self.cached_part_names
            .get_or_init(|| CowVec::from(self.output_names(arena).clone()))
            .clone()
    }
}

// go-exception: EXC.B DataSource.Hash64 (cascades base.HashEquals; D08.1 spec §4 item 2)
// go-exception: EXC.B DataSource.Equals (cascades base.HashEquals; D08.1 spec §4 item 2)
// go-exception: EXC.B3 DataSource.Convert2Gathers (only the old cascades planner calls it, exception B3)
// go-exception: EXC.B3 DataSource.buildTableGather (only the old cascades planner reaches it, exception B3)
// go-exception: EXC.B3 DataSource.buildIndexGather (only the old cascades planner reaches it, exception B3)
impl LogicalPlan for DataSource {
    crate::logical_plan_boilerplate!(DataSource, producer);

    /// ExplainInfo implements Plan interface.
    // go: DataSource.ExplainInfo L1
    fn explain_info(&self, _ctx: &PlanCtx<'_>) -> Result<String, Error> {
        let mut buffer = String::new();
        let mut tbl_name = &self.table_info.name.o;
        if let Some(as_name) = &self.table_as_name
            && !as_name.o.is_empty()
        {
            tbl_name = &as_name.o;
        }
        buffer.push_str(&format!("table:{tbl_name}"));
        if let Some(idx) = self.partition_def_idx
            && let Some(pi) = self.table_info.get_partition_info()
        {
            let defs = pi.definitions.as_deref().unwrap_or_default();
            buffer.push_str(&format!(", partition:{}", defs[idx].name.o));
        }
        Ok(buffer)
    }

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface.
    // go: DataSource.PredicatePushDown L1
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        predicates = propagate_constant(&ctx.expr_ctx, &predicates);
        predicates = delete_true_exprs(ctx, &predicates);
        // Add tidb_shard() prefix to the condtion for shard index in some scenarios
        // TODO: remove it to the place building logical plan
        predicates = add_prefix4_shard_indexes(self, ctx, predicates);
        self.all_conds = predicates.clone();
        let pctx = ctx.push_down_ctx()?;
        (self.pushed_down_conds, predicates) = push_down_exprs(&pctx, &predicates, kv::UnSpecified);
        append_data_source_predicate_push_down_trace_step(self, ctx, opt);
        Ok((predicates, this))
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: DataSource.PruneColumns L1 [M-PLAN]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let ectx = ctx.eval_ctx();
        let used = get_used_list(&*ectx, &parent_used_cols, self.schema(&ctx.arena));

        let expr_cols = extract_columns_from_expressions(Vec::new(), &self.all_conds, None);
        let expr_used = get_used_list(&*ectx, &expr_cols, self.schema(&ctx.arena));
        let mut pruned_columns = Vec::new();

        // Go keeps the two slice headers; the in-place `append(s[:i], s[i+1:]...)` below
        // shifts elements of the shared backing arrays, but `preferKeyColumnFromTable` reads
        // them only when every column was removed, and removing from the back of a slice
        // whose tail is already gone moves nothing. Only capture the originals when every
        // column would be pruned (avoids cloning 147+ Arcs twice per query on wide tables).
        let mut will_prune_all = !used.is_empty();
        if will_prune_all {
            let schema_cols = &self.sp.schema(&self.base.children, &ctx.arena).columns;
            for i in 0..used.len() {
                if used[i]
                    || expr_used[i]
                    || (self.contain_expr_prefix_uk
                        && gc_column_expr_is_tidb_shard(schema_cols[i].virtual_expr.as_deref()))
                {
                    will_prune_all = false;
                    break;
                }
            }
        }
        let origin_schema_columns = if will_prune_all {
            self.schema(&ctx.arena).columns.clone()
        } else {
            Vec::new()
        };
        let origin_columns = if will_prune_all {
            self.columns.clone()
        } else {
            ColInfos::Empty
        };

        self.cols_requiring_full_len = Vec::with_capacity(used.len());
        self.cols_requiring_full_len_set = true;
        // N1 (borrow B2): `self.schema()` borrows all of `self`; the loop pushes into another
        // field, so the schema is reached through the embedded producer (a disjoint field).
        for (i, col) in self
            .sp
            .schema(&self.base.children, &ctx.arena)
            .columns
            .iter()
            .enumerate()
        {
            if used[i]
                || (self.contain_expr_prefix_uk
                    && gc_column_expr_is_tidb_shard(col.virtual_expr.as_deref()))
            {
                self.cols_requiring_full_len.push(Arc::clone(col));
            }
        }

        for i in (0..used.len()).rev() {
            if !used[i] && !expr_used[i] {
                // If ds has a shard index, and the column is generated column by `tidb_shard()`
                // it can't prune the generated column of shard index
                if self.contain_expr_prefix_uk
                    && gc_column_expr_is_tidb_shard(
                        self.schema(&ctx.arena).columns[i].virtual_expr.as_deref(),
                    )
                {
                    continue;
                }
                pruned_columns.push(Arc::clone(&self.schema(&ctx.arena).columns[i]));
                self.schema_mut(&mut ctx.arena).columns.remove(i);
                self.columns.remove(i);
            }
        }
        logicaltrace::append_column_prune_trace_step(self, ctx, &pruned_columns, opt);
        let mut add_one_handle = false;
        // For SQL like `select 1 from t`, tikv's response will be empty if no column is in schema.
        // So we'll force to push one if schema doesn't have any column.
        if self.schema(&ctx.arena).is_empty() {
            let (handle_col, handle_col_info) =
                prefer_key_column_from_table(self, ctx, &origin_schema_columns, &origin_columns);
            self.columns.push(handle_col_info);
            self.schema_mut(&mut ctx.arena).append(vec![handle_col]);
            add_one_handle = true;
        }
        // ref: `44579` (upstream issue)
        // when first entering columnPruner, we kept a column-a in datasource since upper agg function count(a) is used.
        //		then we mark the HandleCols as nil here.
        // when second entering columnPruner, the count(a) is eliminated since it always not null. we should fill another
        // 		extra col, in this way, handle col is useful again, otherwise, _tidb_rowid will be filled.
        if let Some(handle_cols) = &self.handle_cols
            && handle_cols.is_int()
            && let Some(c) = handle_cols.get_col(0)
            && self.schema(&ctx.arena).column_index(c) == -1
        {
            self.handle_cols = None;
        }
        // Current DataSource operator contains all the filters on this table, and the columns used by these filters are always included
        // in the output schema. Even if they are not needed by DataSource's parent operator. Thus add a projection here to prune useless columns
        // Limit to MPP tasks, because TiKV can't benefit from this now(projection can't be pushed down to TiKV now).
        // If the parent operator need no columns from the DataSource, we return the smallest column. Don't add the empty proj.
        if !add_one_handle
            && self.schema(&ctx.arena).len() > parent_used_cols.len()
            && !parent_used_cols.is_empty()
            && ctx.vars.is_mpp_enforced()
            && self.table_info.tiflash_replica.is_some()
        {
            let mut proj = LogicalProjection::init(
                column2_exprs(&parent_used_cols),
                ctx,
                self.query_block_offset(),
            );
            proj.base
                .plan
                .set_stats(self.base.plan.stats_info().cloned());
            proj.sp.set_schema(Some(new_schema(parent_used_cols)));
            proj.set_children(vec![this]);
            return Ok(ctx.arena.alloc(Box::new(proj)));
        }
        Ok(this)
    }

    /// PredicateSimplification implements the base.LogicalPlan.<7th> interface.
    // go: DataSource.PredicateSimplification L1
    fn predicate_simplification(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        self.pushed_down_conds = apply_predicate_simplification(ctx, &self.pushed_down_conds)?;
        self.all_conds = apply_predicate_simplification(ctx, &self.all_conds)?;
        Ok(this)
    }

    /// FindBestTask implements the base.LogicalPlan.<3rd> interface.
    // go: DataSource.FindBestTask L1
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        memo: &mut crate::logicalop::base_logical_plan::TaskMap,
        prop: &crate::property::PhysicalProperty,
        plan_counter: &mut tidb_sessionctx::planbase::PlanCounterTp,
        opt: &crate::util::optimizetrace::PhysicalOptimizeOp,
    ) -> Result<(crate::core::task_base::Task, i64), Error> {
        crate::core::find_best_task::find_best_task4_logical_data_source(
            self,
            ctx,
            this,
            memo,
            prop,
            plan_counter,
            opt,
        )
    }

    /// DeriveStats implements LogicalPlan.<11th> interface.
    // go: DataSource.DeriveStats L1
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<crate::property::StatsInfo>],
        col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<crate::property::StatsInfo>, Error> {
        crate::core::stats::derive_stats4_data_source(self, ctx, col_groups)
    }

    /// PreparePossibleProperties implements base.LogicalPlan.<13th> interface.
    // go: DataSource.PreparePossibleProperties L1 [M-PLAN]
    fn prepare_possible_properties(
        &mut self,
        arena: &crate::PlanArena,
        _children_properties: Vec<Vec<Vec<Arc<Column>>>>,
    ) -> Vec<Vec<Arc<Column>>> {
        let mut result = Vec::with_capacity(self.all_possible_access_paths.len());
        for path in &self.all_possible_access_paths {
            if path.is_int_handle_path {
                let col = get_pk_is_handle_col_from_schema(
                    &self.columns,
                    self.schema(arena),
                    self.table_info.pk_is_handle,
                );
                if let Some(col) = col {
                    result.push(vec![col]);
                }
                continue;
            }

            if path.idx_cols.is_empty() {
                continue;
            }
            result.push(path.idx_cols.clone());
            let mut i = 0;
            while (i as isize) < path.eq_cond_count && i + 1 < path.idx_cols.len() {
                result.push(path.idx_cols[i + 1..].to_vec());
                i += 1;
            }
        }
        result
    }

    /// ExtractCorrelatedCols implements base.LogicalPlan.<15th> interface.
    // go: DataSource.ExtractCorrelatedCols L1
    fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        let mut cor_cols = Vec::with_capacity(self.pushed_down_conds.len());
        for expr in &self.pushed_down_conds {
            cor_cols.extend(extract_cor_columns(expr));
        }
        cor_cols
    }

    /// BuildKeyInfo implements base.LogicalPlan.<4th> interface.
    ///
    /// L2: propagates `N0` synchronous SIEVE cache miss (`ErrLatestTableNotResident`),
    /// incompatible-metadata (`1105`), and `blocked-by:*` errors from `get_latest_index_info`
    /// so `tidb-session` can asynchronously warm the table and retry planning; falls back to
    /// `Ok(())` on `domain not found for ctx` (mock/govec contexts), matching Go's `if err != nil { return }`.
    // go: DataSource.BuildKeyInfo L2 (M-PLAN; propagates ErrLatestTableNotResident / incompatible-metadata / blocked-by errors from get_latest_index_info)
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        self.schema_mut(&mut ctx.arena).keys.clear();
        let check = (ctx.vars.is_isolation("READ-COMMITTED") || self.is_for_update_read)
            && ctx.vars.connection_id > 0;
        let mut latest_indexes = None;
        let mut changed = false;
        if check {
            match crate::util::domainmisc::get_latest_index_info(
                ctx.domain_accessor.as_deref(),
                self.table_info.id,
                0,
            ) {
                Ok((indexes, ch)) => {
                    latest_indexes = indexes;
                    changed = ch;
                }
                Err(err)
                    if crate::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                        || tidb_base::blocked::blocked_by(&err).is_some()
                        || tidb_base::incompatible_metadata::is_incompatible_metadata(&err) =>
                {
                    return Err(err);
                }
                Err(_) => return Ok(()),
            }
        }
        let table_info = Arc::clone(&self.table_info);
        let columns = self.columns.clone();
        let is_for_update_read = self.is_for_update_read;
        let self_schema = self.schema_mut(&mut ctx.arena);
        for index in table_info.indices.iter().flatten() {
            if is_for_update_read && changed {
                let Some(latest_index) = latest_indexes.as_ref().and_then(|m| m.get(&index.id))
                else {
                    continue;
                };
                if latest_index.state != tidb_model::StatePublic {
                    continue;
                }
            } else if index.state != tidb_model::StatePublic {
                continue;
            }
            let (unique_key, new_key) =
                crate::core::rule::util::build_key_info_misc::check_index_can_be_key(
                    index,
                    &columns,
                    self_schema,
                );
            if let Some(new_key) = new_key {
                self_schema.keys.push(new_key);
            } else if let Some(unique_key) = unique_key {
                self_schema.unique_keys.push(unique_key);
            }
        }
        if table_info.pk_is_handle {
            for (i, col) in columns.iter().enumerate() {
                if has_pri_key_flag(col.get_flag()) {
                    self_schema
                        .keys
                        .push(vec![Arc::clone(&self_schema.columns[i])]);
                    break;
                }
            }
        }
        Ok(())
    }

    /// ExtractFD implements the base.LogicalPlan.<22nd> interface.
    ///
    /// L2: propagates `N0` synchronous SIEVE cache miss (`ErrLatestTableNotResident`),
    /// incompatible-metadata (`1105`), and `blocked-by:*` errors from `get_latest_index_info`
    /// (matching `DataSource::build_key_info`), and propagates blocked errors from
    /// `extract_not_null_from_conds`.
    // go: DataSource.ExtractFD L2 (M-PLAN; propagates get_latest_index_info cache-miss/blocked errors and is_null_rejected errors)
    fn extract_fd(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
    ) -> Result<crate::funcdep::FDSet, Error> {
        // FD in datasource (leaf node) can be cached and reused.
        // Once the all conditions are not empty, build it again.
        if self.base.fds().is_none() || !self.all_conds.is_empty() {
            let mut fds = crate::funcdep::FDSet::default();
            let mut all_cols = new_fast_int_set(&[]);
            // should use the column's unique ID avoiding fdSet conflict.
            for col in &self.tbl_cols {
                all_cols.insert(col.unique_id as isize);
            }
            // int pk doesn't store its index column in indexInfo.
            if self.table_info.pk_is_handle {
                let mut key_cols = new_fast_int_set(&[]);
                for col in &self.tbl_cols {
                    if has_pri_key_flag(col.ret_type.get_flag()) {
                        key_cols.insert(col.unique_id as isize);
                    }
                }
                fds.add_strict_functional_dependency(key_cols.clone(), all_cols.clone());
                fds.make_not_null(key_cols);
            }
            // we should check index valid while forUpdateRead (see upstream PR `22152`).
            let mut latest_indexes = None;
            let mut changed = false;
            let check = (ctx.vars.is_isolation("READ-COMMITTED") || self.is_for_update_read)
                && ctx.vars.connection_id > 0;
            if check {
                match crate::util::domainmisc::get_latest_index_info(
                    ctx.domain_accessor.as_deref(),
                    self.table_info.id,
                    0,
                ) {
                    Ok((indexes, ch)) => {
                        latest_indexes = indexes;
                        changed = ch;
                    }
                    Err(err)
                        if crate::util::domainmisc::is_latest_table_not_resident(&err)
                            .is_some()
                            || tidb_base::blocked::blocked_by(&err).is_some()
                            || tidb_base::incompatible_metadata::is_incompatible_metadata(&err) =>
                    {
                        return Err(err);
                    }
                    Err(_) => {
                        self.base.set_fds(fds.clone());
                        return Ok(fds);
                    }
                }
            }
            let tbl_cols_info = self.table_info.columns.as_deref().unwrap_or(&[]);
            // other indices including common handle.
            for idx in self.table_info.indices.iter().flatten() {
                let mut key_cols = new_fast_int_set(&[]);
                let mut all_col_is_not_null = true;
                if self.is_for_update_read && changed {
                    let Some(latest_index) = latest_indexes.as_ref().and_then(|m| m.get(&idx.id))
                    else {
                        continue;
                    };
                    if latest_index.state != tidb_model::StatePublic {
                        continue;
                    }
                }
                if idx.state != tidb_model::StatePublic {
                    continue;
                }
                for idx_col in idx.columns.iter().flatten() {
                    // Note: even the prefix column can also be the FD. For example:
                    // unique(char_column(10)), will also guarantee the prefix to be
                    // the unique which means the whole column is unique too.
                    let offset = idx_col.offset as usize;
                    let ref_col = &tbl_cols_info[offset];
                    if !has_not_null_flag(ref_col.get_flag()) {
                        all_col_is_not_null = false;
                    }
                    if let Some(tbl_col) = self.tbl_cols_by_id.get(&ref_col.id) {
                        key_cols.insert(tbl_col.unique_id as isize);
                    } else if let Some(tbl_col) = self.tbl_cols.get(offset) {
                        key_cols.insert(tbl_col.unique_id as isize);
                    }
                }
                if idx.primary {
                    fds.add_strict_functional_dependency(key_cols.clone(), all_cols.clone());
                    fds.make_not_null(key_cols);
                } else if idx.unique {
                    if all_col_is_not_null {
                        fds.add_strict_functional_dependency(key_cols.clone(), all_cols.clone());
                        fds.make_not_null(key_cols);
                    } else {
                        // unique index:
                        // 1: normal value should be unique
                        // 2: null value can be multiple
                        // for this kind of lax to be strict, we need to make the determinant not-null.
                        fds.add_lax_functional_dependency(key_cols, all_cols.clone());
                    }
                }
            }
            // handle the datasource conditions (maybe pushed down from upper layer OP)
            if !self.all_conds.is_empty() {
                // extract the not null attributes from selection conditions.
                let notnull_cols_unique_ids =
                    crate::util::funcdep_misc::extract_not_null_from_conds(
                        &self.all_conds,
                        ctx,
                        self.schema(&ctx.arena),
                    )?;

                // extract the constant cols from selection conditions.
                let const_unique_ids = crate::util::funcdep_misc::extract_constant_cols(
                    &self.all_conds,
                    ctx,
                    &mut fds,
                );

                // extract equivalence cols.
                let equiv_unique_ids = crate::util::funcdep_misc::extract_equivalence_cols(
                    &self.all_conds,
                    ctx,
                    &mut fds,
                );

                // apply conditions to FD.
                fds.make_not_null(notnull_cols_unique_ids);
                fds.add_constants(&const_unique_ids);
                for equiv in &equiv_unique_ids {
                    fds.add_equivalence(&equiv[0], &equiv[1]);
                }
            }
            // build the dependency for generated columns.
            // the generated column is sequentially dependent on the forward column.
            // a int, b int as (a+1), c int as (b+1), here we can build the strict FD down:
            // {a} -> {b}, {b} -> {c}, put the maintenance of the dependencies between generated columns to the FD graph.
            let mut not_null_cols = new_fast_int_set(&[]);
            for col in &self.tbl_cols {
                if let Some(ref virtual_expr) = col.virtual_expr {
                    let mut dependencies = new_fast_int_set(&[]);
                    dependencies.insert(col.unique_id as isize);
                    // dig out just for 1 level.
                    let direct_base_col = extract_columns(virtual_expr);
                    let mut determinant = new_fast_int_set(&[]);
                    for base_col in direct_base_col {
                        determinant.insert(base_col.unique_id as isize);
                    }
                    fds.add_strict_functional_dependency(determinant, dependencies);
                }
                if has_not_null_flag(col.ret_type.get_flag()) {
                    not_null_cols.insert(col.unique_id as isize);
                }
            }
            fds.make_not_null(not_null_cols);
            self.base.set_fds(fds);
        }
        Ok(self.base.fds().cloned().unwrap_or_default())
    }
}

impl DataSource {
    /// CheckPartialIndexes checks partial index access paths against `pushed_down_conds` and
    /// prunes invalid paths (or non-forced paths when a partial index hint is active).
    ///
    /// Updates both `possible_access_paths` and `all_possible_access_paths` before `PathAliases`
    /// runs so `aliases.rebuild(ds)` preserves `part_idx_cond_not_always_valid` and pruned paths.
    // go: DataSource.CheckPartialIndexes L1
    pub fn check_partial_indexes(&mut self, ctx: &PlanCtx<'_>) {
        let mut removed_paths: std::collections::HashSet<i64> = std::collections::HashSet::new();
        let mut not_always_valid_ids: std::collections::HashMap<i64, bool> =
            std::collections::HashMap::new();
        let mut partial_index_used_hint = false;
        let mut has_partial_index = false;
        let use_cache = ctx.vars.stmt_ctx().plan_cache_tracker.use_cache();

        for i in 0..self.possible_access_paths.len() {
            let Some(index) = self.possible_access_paths[i].index.as_ref().map(Arc::clone) else {
                continue;
            };
            if !index.has_condition() {
                continue;
            }
            has_partial_index = true;
            let (valid, not_always_valid) =
                self.check_partial_index_by_filters(ctx, &index, &self.pushed_down_conds);
            if !valid {
                removed_paths.insert(index.id);
                continue;
            }
            if self.possible_access_paths[i].forced {
                partial_index_used_hint = true;
            }
            // A special handler for plan cache.
            // We only do it for single IS NOT NULL constraint now.
            if use_cache {
                self.possible_access_paths[i].part_idx_cond_not_always_valid = not_always_valid;
                not_always_valid_ids.insert(index.id, not_always_valid);
            }
        }
        if use_cache && !not_always_valid_ids.is_empty() {
            for path in &mut self.all_possible_access_paths {
                if let Some(index) = &path.index
                    && let Some(&nav) = not_always_valid_ids.get(&index.id)
                {
                    path.part_idx_cond_not_always_valid = nav;
                }
            }
        }
        // 1. No partial index,
        // 2. Or no partial index is removed and no partial index is used by hint.
        // In these cases, we don't need to do anything.
        if !has_partial_index || (removed_paths.is_empty() && !partial_index_used_hint) {
            return;
        }
        let check_index = |path: &AccessPath, check_forced: bool| -> bool {
            let is_removed = path
                .index
                .as_ref()
                .is_some_and(|idx| removed_paths.contains(&idx.id));
            is_removed || (check_forced && !path.forced)
        };
        self.all_possible_access_paths
            .retain(|path| !check_index(path, partial_index_used_hint));
        self.possible_access_paths
            .retain(|path| !check_index(path, partial_index_used_hint));
    }

    /// CheckPartialIndexByFilters checks if filters can prove the partial index condition.
    /// The second return value indicates whether the condition cannot be guaranteed for all
    /// parameter values.
    // go: DataSource.CheckPartialIndexByFilters L1
    pub fn check_partial_index_by_filters(
        &self,
        ctx: &PlanCtx<'_>,
        index: &tidb_model::IndexInfo,
        filters: &[ExprRef],
    ) -> (bool, bool) {
        if !index.has_condition() {
            return (true, false);
        }
        let Some(schema) = self.sp.schema_opt() else {
            return (false, false);
        };
        let mut column_names: Vec<Arc<tidb_types::field_name::FieldName>> =
            Vec::with_capacity(schema.len());
        for i in 0..schema.columns.len() {
            column_names.push(Arc::new(tidb_types::field_name::FieldName {
                tbl_name: self.table_info.name.clone(),
                col_name: self.columns[i].name.clone(),
                ..Default::default()
            }));
        }
        let bctx: tidb_sessionctx::exprctx::BuildContextRef =
            Arc::clone(&ctx.expr_ctx) as tidb_sessionctx::exprctx::BuildContextRef;
        let opts = tidb_expression::simple_rewriter::BuildOptions::with_input_schema_and_names(
            Some(schema),
            Some(&column_names),
            Some(&self.table_info),
        );
        let Ok(expr) = tidb_expression::simple_rewriter::parse_simple_expr(
            &bctx,
            &index.condition_expr_string,
            &opts,
        ) else {
            return (false, false);
        };
        let cnf_exprs = tidb_expression::split_cnf_items(&expr);
        let normalized_filters: Vec<ExprRef> = filters
            .iter()
            .map(|filter| {
                let pushed = tidb_expression::util::push_down_not(ctx.expr_ctx.as_ref(), filter)
                    .unwrap_or_else(|| Arc::clone(filter));
                tidb_expression::util::eliminate_no_precision_loss_cast(
                    ctx.expr_ctx.as_ref(),
                    &pushed,
                )
                .unwrap_or(pushed)
            })
            .collect();
        if !crate::core::partidx::check_constraints(ctx, &cnf_exprs, &normalized_filters) {
            return (false, false);
        }
        (
            true,
            !crate::core::partidx::always_meet_constraints(ctx, &cnf_exprs, &normalized_filters),
        )
    }
}

// go: getPKIsHandleColFromSchema L1
fn get_pk_is_handle_col_from_schema(
    cols: &[Arc<ColumnInfo>],
    schema: &Schema,
    pk_is_handle: bool,
) -> Option<Arc<Column>> {
    if !pk_is_handle {
        // If the PKIsHandle is false, return the ExtraHandleColumn.
        for (i, col) in cols.iter().enumerate() {
            if col.id == ExtraHandleID as i64 {
                return Some(Arc::clone(&schema.columns[i]));
            }
        }
        return None;
    }
    for (i, col) in cols.iter().enumerate() {
        if has_pri_key_flag(col.get_flag()) {
            return Some(Arc::clone(&schema.columns[i]));
        }
    }
    None
}

// go: appendDataSourcePredicatePushDownTraceStep L1 [M-CTX]
fn append_data_source_predicate_push_down_trace_step(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    opt: &LogicalOptimizeOp,
) {
    if ds.pushed_down_conds.is_empty() {
        return;
    }
    let reason = String::new;
    let action = || {
        let ectx = ctx.eval_ctx();
        let mut buffer = String::from("The conditions[");
        for (i, cond) in ds.pushed_down_conds.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            buffer.push_str(&String::from_utf8_lossy(
                &cond.string_with_ctx(&*ectx, tidb_base::errors::RedactLogDisable),
            ));
        }
        buffer.push_str(&format!("] are pushed down across {}_{}", ds.tp(), ds.id()));
        buffer
    };
    opt.append_step_to_current(ds.id() as isize, ds.tp(), reason, action);
}

/// preferKeyColumnFromTable. Go's parameter names are swapped relative to the call site
/// (`originColumns []*expression.Column, originSchemaColumns []*model.ColumnInfo` receive
/// `originSchemaColumns, originColumns`); the Rust names follow the types.
// go: preferKeyColumnFromTable L1 [M-CTX]
fn prefer_key_column_from_table(
    data_source: &DataSource,
    ctx: &PlanCtx<'_>,
    origin_schema_columns: &[Arc<Column>],
    origin_columns: &[Arc<ColumnInfo>],
) -> (Arc<Column>, Arc<ColumnInfo>) {
    let result_column_info;
    let result_column;
    if data_source.is_cluster_table && !origin_schema_columns.is_empty() {
        // use the first column.
        result_column_info = Arc::clone(&origin_columns[0]);
        result_column = Arc::clone(&origin_schema_columns[0]);
    } else if let Some(handle_cols) = &data_source.handle_cols {
        result_column = Arc::clone(handle_cols.get_col(0).expect("handle column"));
        result_column_info = Arc::new(result_column.to_info());
    } else if data_source.table_info.pk_is_handle {
        // dataSource.HandleCols = nil doesn't mean datasource doesn't have a intPk handle.
        // since datasource.HandleCols will be cleared in the first columnPruner.
        result_column = Arc::clone(
            data_source
                .un_mutable_handle_cols
                .as_ref()
                .and_then(|h| h.get_col(0))
                .expect("UnMutableHandleCols of a PKIsHandle table"),
        );
        result_column_info = Arc::new(result_column.to_info());
    } else {
        result_column = Arc::new(data_source.new_extra_handle_schema_col(ctx));
        result_column_info = Arc::new(new_extra_handle_col_info());
    }
    (result_column, result_column_info)
}
