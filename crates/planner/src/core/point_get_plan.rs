//! go-file: pkg/planner/core/point_get_plan.go
//!
//! The point get fast path (block D10.8, VS1-11): `TryFastPlan` recognises a single-table
//! `SELECT` whose `WHERE` is an equality on the int handle (or `_tidb_rowid`) or on every
//! column of a unique index and builds a `PointGetPlan` without the optimizer
//! (`specs/D10.8-point-get/spec.md`).
//!
//! Mapping:
//! - **The context (`M-CTX`).** Go's plan keeps `ctx base.PlanContext`; a plan node keeps no
//!   context here (N1 §7 item 2), so the methods that read it (`OperatorInfo`,
//!   `PrunePartitions`) take what they read.
//! - **Shared metadata (N13).** `TblInfo` / `IndexInfo` are the info schema's `Arc`s
//!   (`plan-cache-clone:"shallow"`). `handleFieldType` / `ColsFieldType` point into the
//!   column's `FieldType` in Go; `ColumnInfo.field_type` is a value here, so they are a copy
//!   in an `Arc` taken when the plan is built (never written afterwards).
//! - **The embedding (`M-SELF`).** Go's `PointGetPlan` embeds `baseimpl.Plan` and implements
//!   every `PhysicalPlan` method itself; it embeds a `BasePhysicalPlan` here for the trait's
//!   accessors (its `plan` is the `baseimpl.Plan`), and overrides each method Go defines.
//! - **The batch point get (VSJ-06).** `BatchPointGetPlan`, `newBatchPointGetPlan` and
//!   `tryWhereIn2BatchPointGet` are ported (`specs/D10.8-point-get/spec.md` §9). Go's
//!   executor writes the pruned values back into the plan (`PrunePartitionsAndValues`); the
//!   plan is shared here, so the pruned values are returned to the executor. Its explain
//!   text (`ExplainInfo`, `OperatorInfo`; `AccessObject` in `access_object.rs`) is ported
//!   with the join EXPLAIN (VSJ-07).
//! - **Not ported here (stubs):** point UPDATE / DELETE (`blocked-by:X`); the optimizer trace of
//!   the fast plan (`blocked-by:D10.9`).
//!   (The latest-schema index check of `FOR UPDATE` / read-committed sessions goes through the
//!   domain accessor, `domainmisc::get_latest_index_info`.)

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_base::config::get_global_config;
use tidb_base::dbterror::plannererrors::{ErrColumnaccessDenied, ErrTableaccessDenied};
use tidb_base::errors::RedactLogEnable;
use tidb_base::mysql::{
    self, SelectPriv, TypeBit, TypeLonglong, TypeString, has_pri_key_flag, has_unsigned_flag,
};
use tidb_base::redact;
use tidb_chunk::Row;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::constant::Constant;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_expression::util::param_marker_expression;
use tidb_expression::{Column, Schema, new_schema};
use tidb_infoschema::metadef::is_mem_db;
use tidb_infoschema::table::{ErrNoPartitionForGivenValue, PartitionedTable, TableRef};
use tidb_kv::key::{Handle, IntHandle, new_handle_map};
use tidb_model::{
    ColInfos, ColumnInfo, ExtraHandleName, ExtraRowChecksumID, IndexInfo, PartitionInfo,
    StatePublic, TableInfo, find_column_info, new_extra_handle_col_info,
};
use tidb_parser::ast::{
    self, BinaryOperationExpr, ColumnName, Expr, IndexHint, IndexHintScope, IndexHintType, Op,
    ResultSetNode, SelectField, SelectLockInfo, SelectLockType, SelectStmt, Stmt, TableRefsClause,
};
use tidb_parser::auth::get_user_and_host_name;
use tidb_parser::gocharset::CollationBin;
use tidb_parser::model::{CIStr, PartitionTypeHash, PartitionTypeKey};
use tidb_parser::types::{ETString, FieldType};
use tidb_sessionctx::stmtctx::{StatementContext, TableEntry};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::CowVec;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::collate;
use tidb_types::datum::{
    Datum, KindBinaryLiteral, KindFloat32, KindFloat64, KindInt64, KindMysqlDecimal, KindString,
    KindUint64,
};
use tidb_types::errors as terr;
use tidb_types::field_name::{FieldName, NameSlice};
use tidb_types::field_type::{default_charset_for_type, new_field_type};
use tidb_types::mydecimal::MyDecimal;

use crate::base::PhysicalPlan;
use crate::baseimpl::new_base_plan;
use crate::core::logical_plan_builder::extract_limit_count_offset;
use crate::core::optimizer::{check_stable_result_mode, check_table_lock};
use crate::core::physical_plans::PhysicalTableDual;
use crate::core::plan::{
    get_actual_probe_cnt_from_probe_parents, get_estimated_probe_cnt_from_probe_parents,
};
use crate::core::planbuilder::VisitInfo;
use crate::core::planbuilder::is_for_update_read_select_lock;
use crate::core::resolve::{ContextRef, NodeW, TableNameW};
use crate::logicalop::logical_lock::is_supported_select_lock_type;
use crate::physicalop::{BasePhysicalPlan, PhysicalPlanRef};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo, TaskType};
use crate::util::costusage::CostVer2;
use crate::util::fixcontrol::{self, Fix52592};
use crate::util::handle_cols::{HandleCols, new_common_handle_cols, new_int_handle_cols};

/// GlobalWithoutColumnPos marks the index has no partition column.
pub const GlobalWithoutColumnPos: isize = -1;

/// `plancodec.TypePointGet`.
pub(crate) const TypePointGet: &str = "Point_Get";

/// `unsafe.Sizeof(PointGetPlan{})` on 64-bit Go (`emptyPointGetPlanSize`).
const EMPTY_POINT_GET_PLAN_SIZE: i64 = 528;
/// `size.SizeOfInt`, `size.SizeOfPointer`.
const SIZE_OF_INT: i64 = 8;
const SIZE_OF_POINTER: i64 = 8;

/// The parser's `CIStr` (the Rust AST keeps the original text) as the model's.
// glue: the AST's CIStr is the model's in Go
fn ci(s: &ast::CIStr) -> CIStr {
    CIStr::new(&s.o)
}

/// Go's nil slice of the metadata is an empty one.
// glue: Go nil slice
fn sl<T>(s: &Option<Vec<T>>) -> &[T] {
    s.as_deref().unwrap_or(&[])
}

/// PointGetPlan is a fast plan for simple point get.
/// When we detect that the statement has a unique equal access condition, this plan is used.
/// This plan is much faster to build and to execute because it avoids the optimization and coprocessor cost.
///
/// Go's unexported fields are public here: the executor (D12.1) and its tests build plans.
#[derive(Clone, Default)]
pub struct PointGetPlan {
    /// Go embeds `baseimpl.Plan` (`base.plan`); see the module doc.
    pub base: BasePhysicalPlan,

    /// probeParents records the IndexJoins and Applys with this operator in their inner children.
    /// Please see comments in PhysicalPlan for details.
    pub probe_parents: Vec<crate::physicalop::base_physical_plan::ProbeParent>,
    /// explicit partition selection
    pub partition_names: Vec<CIStr>,

    pub db_name: String,
    pub schema: Schema,
    pub tbl_info: Arc<TableInfo>,
    pub index_info: Option<Arc<IndexInfo>>,
    /// Go's `*int`.
    pub partition_idx: Option<isize>,
    pub handle: Option<Handle>,
    pub handle_constant: Option<Arc<Constant>>,
    pub handle_field_type: Option<Arc<FieldType>>,
    pub handle_col_offset: usize,
    pub index_values: Vec<Datum>,
    /// Go's `[]*expression.Constant` with nil entries (no parameter marker).
    pub index_constants: CowVec<Option<Arc<Constant>>>,
    pub cols_field_type: CowVec<Arc<FieldType>>,
    pub idx_cols: CowVec<Arc<Column>>,
    pub idx_col_lens: CowVec<isize>,
    pub access_conditions: CowVec<ExprRef>,
    pub unsigned_handle: bool,
    pub is_table_dual: bool,
    pub lock: bool,
    pub output_names: NameSlice,
    pub lock_wait_time: i64,
    pub columns: ColInfos,
    pub cost: f64,

    /// unfoldFromWildCard indicates whether the FieldName in 'outputNames' is unfolded from wildcard
    /// It is used by checking column privileges. Why do not add the field name to visitInfo onsite?
    /// Because if the PointGetPlan is inside UPDATE or DELETE, we need not to check the SelectPriv of
    /// all output names. In the above two statements, only columns in WHERE clause are needed to check.
    pub unfold_from_wild_card: CowVec<bool>,
    pub cols_in_where_clause: CowVec<String>,

    // required by cost model
    // (Go's `planCostInit`, `planCost` and `planCostVer2` are the memo of the embedded
    // `BasePhysicalPlan`, written through `&self` like the other operators'.)
    /// accessCols represents actual columns the PointGet will access, which are used to calculate row-size
    pub access_cols: CowVec<Arc<Column>>,
}

/// `nameValuePair`: a `column = constant` condition of the WHERE clause.
#[derive(Clone, Debug, Default)]
pub struct NameValuePair {
    pub col_name: String,
    pub col_field_type: Option<Arc<FieldType>>,
    pub value: Datum,
    pub con: Option<Arc<Constant>>,
}

impl PhysicalPlan for PointGetPlan {
    crate::physical_plan_boilerplate!(PointGet);

    /// CloneForPlanCache of the instance plan cache: Go clones the probe parents; they are
    /// records of the parents' outer child here, which always clone (A3 spec §3.3).
    // go: pkg/planner/core/plan_clone_generated.go PointGetPlan.CloneForPlanCache L2 (A3 spec §3.3: instance plan cache shares immutable Arc plans and only checks admissibility)
    fn instance_cacheable(&self) -> bool {
        true
    }

    /// `GetPlanCostVer2` (`plan_cost_ver2.go`).
    // glue: dispatch (Go PointGetPlan.GetPlanCostVer2, ported in core/plan_cost_ver2.rs)
    fn get_plan_cost_ver2(
        &self,
        ctx: &PlanCtx<'_>,
        task_type: TaskType,
        option: &crate::util::optimizetrace::PlanCostOption,
    ) -> Result<CostVer2, Error> {
        PointGetPlan::get_plan_cost_ver2(self, ctx, task_type, option)
    }

    /// Schema implements the Plan interface.
    // go: PointGetPlan.Schema L1
    fn schema(&self) -> &Schema {
        &self.schema
    }
    /// Freezes both `sealed_ret_field_types` and `ChunkDecoderMeta` once after planning
    /// completes (`rs-native-opt`).
    // glue: immutable post-planning execution metadata finalizer (rs-native-opt)
    fn seal_exec_meta(&self) {
        self.base.seal_ret_field_types(&self.schema);
        self.base
            .seal_row_decoder_meta(|| build_chunk_decoder_meta(&self.schema, &self.tbl_info));
    }
    /// The schema field (Go writes `p.schema`; `SetSchema` is not a method of the plan).
    // glue: accessor (Go writes PointGetPlan.schema)
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }
    /// OutputNames returns the outputting names of each column.
    // go: PointGetPlan.OutputNames L1
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }
    /// SetOutputNames sets the outputting name by the given slice.
    // go: PointGetPlan.SetOutputNames L1
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }
    /// ExplainInfo implements Plan interface.
    // go: PointGetPlan.ExplainInfo L1 [M-CTX]
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> String {
        let access_object = self.access_object().to_string();
        let operator_info = self.operator_info(false, &ctx.vars.enable_redact_log);
        if operator_info.is_empty() {
            return access_object;
        }
        format!("{access_object}, {operator_info}")
    }
    /// ExplainNormalizedInfo implements Plan interface.
    // go: PointGetPlan.ExplainNormalizedInfo L1 [M-CTX]
    fn explain_normalized_info(&self, ctx: &PlanCtx<'_>) -> String {
        let access_object = self.access_object().normalized_string();
        let operator_info = self.operator_info(true, &ctx.vars.enable_redact_log);
        if operator_info.is_empty() {
            return access_object;
        }
        format!("{access_object}, {operator_info}")
    }
    /// GetChildReqProps gets the required property by child index.
    // go: PointGetPlan.GetChildReqProps L1
    fn get_child_req_props(&self, _idx: isize) -> Option<&Arc<PhysicalProperty>> {
        None
    }
    /// StatsCount will return the RowCount of property.StatsInfo for this plan.
    // go: PointGetPlan.StatsCount L1
    fn stats_count(&self) -> f64 {
        1.0
    }
    /// StatsInfo will return the RowCount of property.StatsInfo for this plan.
    ///
    /// Go sets `{RowCount: 1}` on first read when the plan has none; `newPointGetPlan` always
    /// sets it, and a read through `&self` cannot (a plan built otherwise must set it).
    // go: PointGetPlan.StatsInfo L2 (the lazy default is set by newPointGetPlan, the read is &self)
    fn stats_info(&self) -> Option<&Arc<StatsInfo>> {
        self.base.stats_info()
    }
    /// ExtractCorrelatedCols implements PhysicalPlan interface.
    // go: PointGetPlan.ExtractCorrelatedCols L1
    fn extract_correlated_cols(&self) -> Vec<Arc<tidb_expression::column::CorrelatedColumn>> {
        Vec::new()
    }
    /// Children gets all the children.
    // go: PointGetPlan.Children L1
    fn children(&self) -> &[PhysicalPlanRef] {
        &[]
    }
    /// SetChildren sets the children for the plan.
    // go: PointGetPlan.SetChildren L1
    fn set_children(&mut self, _children: Vec<PhysicalPlanRef>) {}
    /// SetChild sets a specific child for the plan.
    // go: PointGetPlan.SetChild L1
    fn set_child(&mut self, _i: isize, _child: PhysicalPlanRef) {}
    /// ResolveIndices resolves the indices for columns. After doing this, the columns can evaluate the rows by their indices.
    // go: PointGetPlan.ResolveIndices L1 [M-CTX]
    fn resolve_indices(&mut self, _ctx: &PlanCtx<'_>) -> Result<(), Error> {
        // resolveIndicesForVirtualColumn(p.schema.Columns, p.schema): the schema is read
        // through a shallow copy while its columns are written (column lookup reads only
        // the unique ids, never a virtual expression). Without a virtual column Go's loop
        // writes nothing, so the copy is skipped (the point-select path plans this often).
        if !self.schema.columns.iter().any(|c| c.virtual_expr.is_some()) {
            return Ok(());
        }
        let schema = self.schema.clone();
        crate::core::resolve_indices::resolve_indices_for_virtual_column(
            &mut self.schema.columns,
            &schema,
        )
    }
    /// Clone implements PhysicalPlan interface.
    // go: PointGetPlan.Clone L1 [M-ERR]
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Err(Error::plain(
            "*core.PointGetPlan doesn't support cloning".to_owned(),
        ))
    }
    /// AppendChildCandidate implements PhysicalPlan interface.
    // go: PointGetPlan.AppendChildCandidate L1
    fn append_child_candidate(
        &self,
        _ctx: &PlanCtx<'_>,
        _op: &crate::util::optimizetrace::PhysicalOptimizeOp,
    ) {
    }
    /// MemoryUsage return the memory usage of PointGetPlan
    // go: PointGetPlan.MemoryUsage L1
    fn memory_usage(&self) -> i64 {
        let mut sum = EMPTY_POINT_GET_PLAN_SIZE
            + self.base.plan.memory_usage()
            + self.db_name.len() as i64
            + self.idx_col_lens.capacity() as i64 * SIZE_OF_INT
            + (self.index_constants.capacity()
                + self.cols_field_type.capacity()
                + self.idx_cols.capacity()
                + self.output_names.capacity()
                + self.columns.capacity()
                + self.access_cols.capacity()) as i64
                * SIZE_OF_POINTER;
        // p.schema != nil
        sum += self.schema.memory_usage();
        if self.partition_idx.is_some() {
            sum += SIZE_OF_INT;
        }
        if let Some(c) = &self.handle_constant {
            sum += c.memory_usage();
        }
        if let Some(ft) = &self.handle_field_type {
            sum += ft.memory_usage();
        }

        for datum in &self.index_values {
            sum += datum.mem_usage();
        }
        for idx_const in self.index_constants.iter().flatten() {
            sum += idx_const.memory_usage();
        }
        for ft in &self.cols_field_type {
            sum += ft.memory_usage();
        }
        for col in &self.idx_cols {
            sum += col.memory_usage();
        }
        for cond in &self.access_conditions {
            sum += cond.memory_usage();
        }
        for name in &self.output_names {
            sum += name.memory_usage();
        }
        for col in &self.access_cols {
            sum += col.memory_usage();
        }
        sum
    }
    /// SetProbeParents implements PhysicalPlan interface.
    // go: PointGetPlan.SetProbeParents L1
    fn set_probe_parents(
        &mut self,
        probe_parents: Vec<crate::physicalop::base_physical_plan::ProbeParent>,
    ) {
        self.probe_parents = probe_parents;
    }
    /// GetEstRowCountForDisplay implements PhysicalPlan interface.
    // go: PointGetPlan.GetEstRowCountForDisplay L1
    fn get_est_row_count_for_display(&self) -> f64 {
        let row_count = self.stats_info().map_or(1.0, |s| s.row_count);
        row_count * get_estimated_probe_cnt_from_probe_parents(&self.probe_parents)
    }
    /// GetActualProbeCnt implements PhysicalPlan interface.
    // go: PointGetPlan.GetActualProbeCnt L1
    fn get_actual_probe_cnt(&self, stats_coll: &RuntimeStatsColl) -> i64 {
        get_actual_probe_cnt_from_probe_parents(&self.probe_parents, stats_coll)
    }
}

impl PointGetPlan {
    /// Returns the frozen [`tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta`] if populated
    /// (`rs-native-opt`).
    // glue: lock-free post-planning ChunkDecoderMeta accessor (rs-native-opt)
    #[inline]
    pub fn sealed_row_decoder_meta(
        &self,
    ) -> Option<&Arc<tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta>> {
        self.base.sealed_row_decoder_meta()
    }

    /// Cost implements PhysicalPlan interface
    // go: PointGetPlan.Cost L1
    pub fn cost(&self) -> f64 {
        self.cost
    }

    /// SetCost implements PhysicalPlan interface
    // go: PointGetPlan.SetCost L1
    pub fn set_cost(&mut self, cost: f64) {
        self.cost = cost;
    }

    /// Attach2Task makes the current physical plan as the father of task's physicalPlan and updates the cost of
    /// current task. If the child's task is cop task, some operator may close this task and return a new rootTask.
    ///
    /// A point get attaches to no task: Go returns nil, which is `None`.
    // go: PointGetPlan.Attach2Task L1
    pub fn attach2_task(&self) -> Option<crate::core::task_base::Task> {
        None
    }

    /// ToPB converts physical plan to tipb executor.
    // go: PointGetPlan.ToPB L1
    pub fn to_pb(&self) -> Result<Option<tipb::Executor>, Error> {
        Ok(None)
    }

    /// OperatorInfo implements dataAccesser interface.
    ///
    /// `enable_redact_log` is `p.SCtx().GetSessionVars().EnableRedactLog` (`M-CTX`).
    // go: PointGetPlan.OperatorInfo L1 [M-CTX]
    pub fn operator_info(&self, normalized: bool, enable_redact_log: &str) -> String {
        if self.handle.is_none() && !self.lock {
            return String::new();
        }
        let mut buffer: Vec<u8> = Vec::new();
        if let Some(handle) = &self.handle {
            if normalized {
                buffer.extend_from_slice(b"handle:?");
            } else {
                let redact_mode = enable_redact_log;
                let redact_on = redact_mode == RedactLogEnable;
                buffer.extend_from_slice(b"handle:");
                if redact_on {
                    buffer.push(b'?');
                } else if self.unsigned_handle {
                    redact::write_redact(
                        &mut buffer,
                        (handle.int_value() as u64).to_string().as_bytes(),
                        redact_mode,
                    );
                } else {
                    redact::write_redact(&mut buffer, handle.string().as_bytes(), redact_mode);
                }
            }
        }
        if self.lock {
            if self.handle.is_some() {
                buffer.extend_from_slice(b", lock");
            } else {
                buffer.extend_from_slice(b"lock");
            }
        }
        String::from_utf8_lossy(&buffer).into_owned()
    }

    /// LoadTableStats preloads the stats data for the physical table
    // go: PointGetPlan.LoadTableStats L1
    pub fn load_table_stats(&self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        let mut table_id = self.tbl_info.id;
        if let Some(idx) = self.partition_idx {
            if idx < 0 {
                // No matching partitions
                return Ok(());
            }
            if let Some(pi) = self.tbl_info.get_partition_info() {
                table_id = sl(&pi.definitions)[idx as usize].id;
            }
        }
        crate::core::stats::load_table_stats(ctx, &self.tbl_info, table_id)
    }

    /// PrunePartitions will check which partition to use
    /// returns true if no matching partition
    // go: PointGetPlan.PrunePartitions L1 [M-CTX]
    pub fn prune_partitions(
        &mut self,
        ctx: &PlanCtx<'_>,
        pt_override: Option<&dyn PartitionedTable>,
    ) -> Result<bool, Error> {
        let Some(pi) = self.tbl_info.get_partition_info() else {
            return Ok(false);
        };
        if self.index_info.as_ref().is_some_and(|i| i.global) {
            // reading for the Global Index / table id
            return Ok(false);
        }
        // _tidb_rowid + specify a partition
        if self.index_info.is_none()
            && !self.tbl_info.has_clustered_index()
            && self.partition_names.len() == 1
        {
            for (i, def) in sl(&pi.definitions).iter().enumerate() {
                if def.name.l == self.partition_names[0].l {
                    self.partition_idx = Some(i as isize);
                    break;
                }
            }
            return Ok(false);
        }
        // If tryPointGetPlan did generate the plan,
        // then PartitionIdx is not set and needs to be set here!
        // There are two ways to get here from static mode partition pruning:
        // 1) Converting a set of partitions into a Union scan
        //    - This should NOT be cached and should already be having PartitionIdx set!
        // 2) Converted to PointGet from checkTblIndexForPointPlan
        //    and it does not have the PartitionIdx set
        if !ctx.vars.stmt_ctx().plan_cache_tracker.use_cache() && self.partition_idx.is_some() {
            return Ok(false);
        }
        let owned_tbl: Option<TableRef>;
        let pt: &dyn PartitionedTable = if let Some(pt) = pt_override {
            pt
        } else {
            let tbl = match ctx.domain_info_schema.as_deref() {
                Some(is) => is.full_table_by_id(self.tbl_info.id)?,
                None => tidb_infoschema::table::mock_table_from_meta(Arc::clone(&self.tbl_info)),
            };
            let Some(tbl) = tbl else {
                return Err(tidb_base::errors::new(format!(
                    "table {} not found",
                    self.tbl_info.id
                )));
            };
            owned_tbl = Some(tbl);
            owned_tbl
                .as_ref()
                .unwrap()
                .get_partitioned_table()
                .ok_or_else(|| {
                    tidb_base::errors::new(format!("table {} is not partitioned", self.tbl_info.id))
                })?
        };
        let mut row = vec![Datum::default(); sl(&self.tbl_info.columns).len()];
        if self.handle_constant.is_none() && !self.index_values.is_empty() {
            let mut owned_index_values: Option<Vec<Datum>> = None;
            // If the plan is created via the fast path, `IdxCols` will be nil here,
            // and the fast path does not convert the values to `sortKey`.
            for col in &self.idx_cols {
                // TODO: We could check whether `col` belongs to the partition columns to avoid unnecessary ranger building.
                if !collate::is_bin_collation(col.ret_type.get_collate()) {
                    // If a non-binary collation is used, the values in `p.IndexValues` are sort keys and cannot be used for partition pruning.
                    let rctx = ctx.ranger_ctx();
                    let r = crate::ranger::detacher::detach_cond_and_build_range_for_partition(
                        &rctx,
                        &self.access_conditions,
                        &self.idx_cols,
                        &self.idx_col_lens,
                        ctx.vars.range_max_size,
                    )?;
                    if r.ranges.len() != 1 || !r.ranges[0].is_point(&rctx) {
                        return Err(tidb_base::errors::new(
                            "internal error, build ranger for PointGet failed",
                        ));
                    }
                    owned_index_values = Some(r.ranges[0].low_val.clone());
                    break;
                }
            }
            let index_values: &[Datum] = owned_index_values
                .as_deref()
                .unwrap_or(self.index_values.as_slice());
            if let Some(idx_info) = &self.index_info {
                for (i, ic) in sl(&idx_info.columns).iter().enumerate() {
                    // TODO: Skip copying non-partitioning columns?
                    row[ic.offset as usize] = index_values[i].clone();
                }
            }
        } else {
            let h = self.handle.as_ref().expect("PointGetPlan handle");
            let d_val = if self.unsigned_handle {
                tidb_types::datum::new_uint_datum(h.int_value() as u64)
            } else {
                tidb_types::datum::new_int_datum(h.int_value())
            };
            row[self.handle_col_offset] = d_val;
        }
        let eval_ctx = ctx.eval_ctx();
        let (part_idx, err) = match pt.get_partition_idx_by_row(eval_ctx.as_ref(), &row) {
            Ok(idx) => (idx, None),
            Err(e) => (-1, Some(e)),
        };
        if let Some(ref e) = err
            && blocked_by(e).is_some()
        {
            return Err(e.clone());
        }
        let (part_idx, err) = pt
            .meta()
            .partition
            .as_ref()
            .map(|p| p.replace_with_overlapping_partition_idx(part_idx, err))
            .unwrap_or((part_idx, None));
        let no_match = !is_in_explicit_partitions(Some(pi), part_idx, &self.partition_names);
        if err.is_some() || no_match || part_idx < 0 {
            // TODO: check BatchPointGet as well!
            self.partition_idx = Some(-1);
            if let Some(e) = err {
                if ErrNoPartitionForGivenValue.equal(&e) || no_match {
                    return Ok(true);
                }
                return Err(e);
            }
            return Ok(true);
        }
        self.partition_idx = Some(part_idx);
        Ok(false)
    }
}

/// `unsafe.Sizeof(BatchPointGetPlan{})` on 64-bit Go (`emptyBatchPointGetPlanSize`, measured
/// with Go 1.25 on the v8.5.8 tree).
const EMPTY_BATCH_POINT_GET_PLAN_SIZE: i64 = 576;
/// `size.SizeOfInterface`, `size.SizeOfSlice`.
const SIZE_OF_INTERFACE: i64 = 16;
const SIZE_OF_SLICE: i64 = 24;

/// `plancodec.TypeBatchPointGet`.
pub(crate) const TypeBatchPointGet: &str = "Batch_Point_Get";

/// BatchPointGetPlan represents a physical plan which contains a bunch of
/// keys reference the same table and use the same `unique key`
///
/// Go embeds `baseSchemaProducer` (the schema, the output names and `baseimpl.Plan`): the
/// plan is `base.plan`, as in [`PointGetPlan`]. Go's unexported fields are public here: the
/// executor (D12.1) and its tests read them. Go's `ctx` is not kept (`M-CTX`).
#[derive(Clone, Default)]
pub struct BatchPointGetPlan {
    /// Go embeds `baseimpl.Plan` through `baseSchemaProducer` (`base.plan`).
    pub base: BasePhysicalPlan,
    /// `baseSchemaProducer.schema`.
    pub schema: Schema,
    /// `baseSchemaProducer.names`.
    pub names: NameSlice,

    /// probeParents records the IndexJoins and Applys with this operator in their inner children.
    /// Please see comments in PhysicalPlan for details.
    pub probe_parents: Vec<crate::physicalop::base_physical_plan::ProbeParent>,
    /// explicit partition selection
    pub partition_names: Vec<CIStr>,

    pub db_name: String,
    pub tbl_info: Arc<TableInfo>,
    pub index_info: Option<Arc<IndexInfo>>,
    pub handles: Vec<Handle>,
    /// Go points into the handle column's `FieldType`; a copy in an `Arc` here (module doc).
    pub handle_type: Option<Arc<FieldType>>,
    /// record all Parameters for Plan-Cache (Go's nil entries are `None`)
    pub handle_params: CowVec<Option<Arc<Constant>>>,
    pub index_values: Vec<Vec<Datum>>,
    /// record all Parameters for Plan-Cache (Go's nil entries are `None`)
    pub index_value_params: CowVec<Vec<Option<Arc<Constant>>>>,
    /// Go's `[]*types.FieldType` with nil entries (a literal value has no type here).
    pub index_col_types: CowVec<Option<Arc<FieldType>>>,
    pub access_conditions: CowVec<ExprRef>,
    pub idx_cols: CowVec<Arc<Column>>,
    pub idx_col_lens: CowVec<isize>,
    /// Offset to column used for handle
    pub handle_col_offset: usize,
    /// Static prune mode converted to BatchPointGet
    pub single_partition: bool,
    /// pre-calculated partition definition indexes
    /// for Handles or IndexValues
    pub partition_idxs: Vec<isize>,
    pub keep_order: bool,
    pub desc: bool,
    pub lock: bool,
    pub lock_wait_time: i64,
    pub columns: ColInfos,
    pub cost: f64,

    /// unfoldFromWildCard indicates whether the FieldName in 'outputNames' is unfolded from wildcard
    /// It is used by checking column privileges. Why do not add the field name to visitInfo onsite?
    /// Because if the BatchPointGetPlan is inside UPDATE or DELETE, we need not to check the SelectPriv of
    /// all output names. In the above two statements, only columns in WHERE clause are needed to check.
    pub unfold_from_wild_card: CowVec<bool>,
    /// columns in the where clause should be check privilege
    pub cols_in_where_clause: CowVec<String>,

    // required by cost model
    // (Go's `planCostInit`, `planCost` and `planCostVer2` are the memo of the embedded
    // `BasePhysicalPlan`, as for the point get.)
    /// accessCols represents actual columns the PointGet will access, which are used to calculate row-size
    pub access_cols: CowVec<Arc<Column>>,
}

/// What `PrunePartitionsAndValues` leaves for the executor: Go writes the pruned values back
/// into the plan (`p.Handles`, `p.IndexValues`, `p.PartitionIdxs`), which is shared here
/// (N1 §3.4), so they are returned.
#[derive(Clone, Debug, Default)]
pub struct BatchPointGetValues {
    /// `p.Handles` after the deduplication (the handle path); Go's returned handles are
    /// `handles` (nil for a unique index that is not the clustered primary key).
    pub handles: Vec<Handle>,
    /// `p.IndexValues` without the NULL values and the values that match no row.
    pub index_values: Vec<Vec<Datum>>,
    /// `p.PartitionIdxs` after pruning.
    pub partition_idxs: Vec<isize>,
}

impl PhysicalPlan for BatchPointGetPlan {
    crate::physical_plan_boilerplate!(BatchPointGet);

    /// CloneForPlanCache of the instance plan cache: Go clones the probe parents; they are
    /// records of the parents' outer child here, which always clone (A3 spec §3.3).
    // go: pkg/planner/core/plan_clone_generated.go BatchPointGetPlan.CloneForPlanCache L2 (A3 spec §3.3: instance plan cache shares immutable Arc plans and only checks admissibility)
    fn instance_cacheable(&self) -> bool {
        true
    }

    /// `GetPlanCostVer2` (`plan_cost_ver2.go`).
    // glue: dispatch (Go BatchPointGetPlan.GetPlanCostVer2, ported in core/plan_cost_ver2.rs)
    fn get_plan_cost_ver2(
        &self,
        ctx: &PlanCtx<'_>,
        task_type: TaskType,
        option: &crate::util::optimizetrace::PlanCostOption,
    ) -> Result<CostVer2, Error> {
        BatchPointGetPlan::get_plan_cost_ver2(self, ctx, task_type, option)
    }

    /// `baseSchemaProducer.Schema`.
    // glue: dispatch (Go baseSchemaProducer.Schema, promoted)
    fn schema(&self) -> &Schema {
        &self.schema
    }
    /// Freezes both `sealed_ret_field_types` and `ChunkDecoderMeta` once after planning
    /// completes (`rs-native-opt`).
    // glue: immutable post-planning execution metadata finalizer (rs-native-opt)
    fn seal_exec_meta(&self) {
        self.base.seal_ret_field_types(&self.schema);
        self.base
            .seal_row_decoder_meta(|| build_chunk_decoder_meta(&self.schema, &self.tbl_info));
    }
    /// `baseSchemaProducer.SetSchema`.
    // glue: dispatch (Go baseSchemaProducer.SetSchema, promoted)
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }
    /// OutputNames returns the outputting names of each column.
    // go: BatchPointGetPlan.OutputNames L1
    fn output_names(&self) -> NameSlice {
        self.names.clone()
    }
    /// SetOutputNames sets the outputting name by the given slice.
    // go: BatchPointGetPlan.SetOutputNames L1
    fn set_output_names(&mut self, names: NameSlice) {
        self.names = names;
    }
    /// ExplainInfo implements Plan interface.
    // go: BatchPointGetPlan.ExplainInfo L1 [M-CTX]
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> String {
        self.access_object().to_string()
            + ", "
            + &self.operator_info(false, &ctx.vars.enable_redact_log)
    }
    /// ExplainNormalizedInfo implements Plan interface.
    // go: BatchPointGetPlan.ExplainNormalizedInfo L1 [M-CTX]
    fn explain_normalized_info(&self, ctx: &PlanCtx<'_>) -> String {
        self.access_object().normalized_string()
            + ", "
            + &self.operator_info(true, &ctx.vars.enable_redact_log)
    }
    /// GetChildReqProps gets the required property by child index.
    // go: BatchPointGetPlan.GetChildReqProps L1
    fn get_child_req_props(&self, _idx: isize) -> Option<&Arc<PhysicalProperty>> {
        None
    }
    /// StatsCount will return the RowCount of property.StatsInfo for this plan.
    // go: BatchPointGetPlan.StatsCount L1
    fn stats_count(&self) -> f64 {
        self.base
            .stats_info()
            .expect("runtime error: invalid memory address or nil pointer dereference")
            .row_count
    }
    /// StatsInfo will return the StatsInfo of property.StatsInfo for this plan.
    // go: BatchPointGetPlan.StatsInfo L1
    fn stats_info(&self) -> Option<&Arc<StatsInfo>> {
        self.base.stats_info()
    }
    /// ExtractCorrelatedCols implements PhysicalPlan interface.
    // go: BatchPointGetPlan.ExtractCorrelatedCols L1
    fn extract_correlated_cols(&self) -> Vec<Arc<tidb_expression::column::CorrelatedColumn>> {
        Vec::new()
    }
    /// Children gets all the children.
    // go: BatchPointGetPlan.Children L1
    fn children(&self) -> &[PhysicalPlanRef] {
        &[]
    }
    /// SetChildren sets the children for the plan.
    // go: BatchPointGetPlan.SetChildren L1
    fn set_children(&mut self, _children: Vec<PhysicalPlanRef>) {}
    /// SetChild sets a specific child for the plan.
    // go: BatchPointGetPlan.SetChild L1
    fn set_child(&mut self, _i: isize, _child: PhysicalPlanRef) {}
    /// ResolveIndices resolves the indices for columns. After doing this, the columns can evaluate the rows by their indices.
    // go: BatchPointGetPlan.ResolveIndices L1 [M-CTX]
    fn resolve_indices(&mut self, _ctx: &PlanCtx<'_>) -> Result<(), Error> {
        // resolveIndicesForVirtualColumn(p.schema.Columns, p.schema): as the point get's, the
        // schema is read through a shallow copy, which is skipped without a virtual column
        // (Go's loop writes nothing then).
        if !self.schema.columns.iter().any(|c| c.virtual_expr.is_some()) {
            return Ok(());
        }
        let schema = self.schema.clone();
        crate::core::resolve_indices::resolve_indices_for_virtual_column(
            &mut self.schema.columns,
            &schema,
        )
    }
    /// Clone implements PhysicalPlan interface.
    // go: BatchPointGetPlan.Clone L1 [M-ERR]
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Err(Error::plain(
            "*core.BatchPointGetPlan doesn't support cloning".to_owned(),
        ))
    }
    /// AppendChildCandidate implements PhysicalPlan interface.
    // go: BatchPointGetPlan.AppendChildCandidate L1
    fn append_child_candidate(
        &self,
        _ctx: &PlanCtx<'_>,
        _op: &crate::util::optimizetrace::PhysicalOptimizeOp,
    ) {
    }
    /// MemoryUsage return the memory usage of BatchPointGetPlan
    // go: BatchPointGetPlan.MemoryUsage L1
    fn memory_usage(&self) -> i64 {
        // p.baseSchemaProducer.MemoryUsage() (`core/util.rs` BaseSchemaProducer::memory_usage;
        // the schema is never nil here).
        let mut base_schema_producer = SIZE_OF_POINTER
            + SIZE_OF_SLICE
            + self.names.capacity() as i64 * SIZE_OF_POINTER
            + self.base.plan.memory_usage()
            + self.schema.memory_usage();
        for name in &self.names {
            base_schema_producer += name.memory_usage();
        }
        let mut sum = EMPTY_BATCH_POINT_GET_PLAN_SIZE
            + base_schema_producer
            + self.db_name.len() as i64
            + (self.idx_col_lens.capacity() + self.partition_idxs.capacity()) as i64 * SIZE_OF_INT
            + self.handles.capacity() as i64 * SIZE_OF_INTERFACE
            + (self.handle_params.capacity()
                + self.index_col_types.capacity()
                + self.idx_cols.capacity()
                + self.columns.capacity()
                + self.access_cols.capacity()) as i64
                * SIZE_OF_POINTER;
        if let Some(ft) = &self.handle_type {
            sum += ft.memory_usage();
        }

        for constant in self.handle_params.iter().flatten() {
            sum += constant.memory_usage();
        }
        for values in &self.index_values {
            for value in values {
                sum += value.mem_usage();
            }
        }
        for params in &self.index_value_params {
            for param in params.iter().flatten() {
                sum += param.memory_usage();
            }
        }
        for idx_type in self.index_col_types.iter().flatten() {
            sum += idx_type.memory_usage();
        }
        for cond in &self.access_conditions {
            sum += cond.memory_usage();
        }
        for col in &self.idx_cols {
            sum += col.memory_usage();
        }
        for col in &self.access_cols {
            sum += col.memory_usage();
        }
        sum
    }
    /// SetProbeParents implements PhysicalPlan interface.
    // go: BatchPointGetPlan.SetProbeParents L1
    fn set_probe_parents(
        &mut self,
        probe_parents: Vec<crate::physicalop::base_physical_plan::ProbeParent>,
    ) {
        self.probe_parents = probe_parents;
    }
    /// GetEstRowCountForDisplay implements PhysicalPlan interface.
    // go: BatchPointGetPlan.GetEstRowCountForDisplay L1
    fn get_est_row_count_for_display(&self) -> f64 {
        let row_count = self
            .stats_info()
            .expect("runtime error: invalid memory address or nil pointer dereference")
            .row_count;
        row_count * get_estimated_probe_cnt_from_probe_parents(&self.probe_parents)
    }
    /// GetActualProbeCnt implements PhysicalPlan interface.
    // go: BatchPointGetPlan.GetActualProbeCnt L1
    fn get_actual_probe_cnt(&self, stats_coll: &RuntimeStatsColl) -> i64 {
        get_actual_probe_cnt_from_probe_parents(&self.probe_parents, stats_coll)
    }
}

/// Builds the immutable column/handle template used by
/// [`tidb_tablecodec::rowcodec::decoder::ChunkDecoder`] for `PointGetPlan` / `BatchPointGetPlan`
/// / `PhysicalUnionScan` (`rs-native-opt`).
///
/// Mirrors `tidb_executor::builder::new_row_decoder`'s column and PK/handle extraction logic
/// so finalized plans can share one `Arc<ChunkDecoderMeta>` across concurrent executor builds
/// without cloning `Arc<FieldType>` per column. Records `tbl.id` (the logical table ID shared
/// across all partitions of a partitioned table), `tbl.revision`, and `tbl.update_ts` so callers
/// can validate schema identity before reusing the cached template.
// glue: shared immutable ChunkDecoderMeta template for PointGetPlan / BatchPointGetPlan / PhysicalUnionScan (rs-native-opt)
pub fn build_chunk_decoder_meta(
    schema: &Schema,
    tbl: &TableInfo,
) -> tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta {
    use tidb_infoschema::tables::try_get_common_pk_column_ids;
    use tidb_model::ExtraHandleID;
    use tidb_tablecodec::rowcodec::decoder::{ChunkDecoderMeta, ColInfo};

    let mut pk_cols: Vec<i64> = Vec::new();
    let mut req_cols: Vec<ColInfo> = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        let is_pk = (tbl.pk_is_handle && has_pri_key_flag(col.ret_type.get_flag()))
            || col.id == ExtraHandleID as i64;
        if is_pk {
            pk_cols.push(col.id);
        }
        req_cols.push(ColInfo {
            id: col.id,
            virtual_gen_col: col.virtual_expr.is_some(),
            ft: Arc::clone(&col.ret_type),
            ..ColInfo::default()
        });
    }
    if pk_cols.is_empty() {
        pk_cols = try_get_common_pk_column_ids(tbl).unwrap_or_default();
        if pk_cols.is_empty() {
            pk_cols = vec![-1];
        }
    }
    ChunkDecoderMeta {
        columns: req_cols.into_boxed_slice(),
        handle_col_ids: pk_cols.into_boxed_slice(),
        table_id: tbl.id,
        table_revision: tbl.revision,
        table_update_ts: tbl.update_ts,
    }
}

impl BatchPointGetPlan {
    /// Returns the frozen [`tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta`] if populated
    /// (`rs-native-opt`).
    // glue: lock-free post-planning ChunkDecoderMeta accessor (rs-native-opt)
    #[inline]
    pub fn sealed_row_decoder_meta(
        &self,
    ) -> Option<&Arc<tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta>> {
        self.base.sealed_row_decoder_meta()
    }

    /// Cost implements PhysicalPlan interface
    // go: BatchPointGetPlan.Cost L1
    pub fn cost(&self) -> f64 {
        self.cost
    }

    /// SetCost implements PhysicalPlan interface
    // go: BatchPointGetPlan.SetCost L1
    pub fn set_cost(&mut self, cost: f64) {
        self.cost = cost;
    }

    /// Attach2Task makes the current physical plan as the father of task's physicalPlan and updates the cost of
    /// current task. If the child's task is cop task, some operator may close this task and return a new rootTask.
    ///
    /// A batch point get attaches to no task: Go returns nil, which is `None`.
    // go: BatchPointGetPlan.Attach2Task L1
    pub fn attach2_task(&self) -> Option<crate::core::task_base::Task> {
        None
    }

    /// ToPB converts physical plan to tipb executor.
    // go: BatchPointGetPlan.ToPB L1
    pub fn to_pb(&self) -> Result<Option<tipb::Executor>, Error> {
        Ok(None)
    }

    /// OperatorInfo implements dataAccesser interface.
    ///
    /// `enable_redact_log` is `p.SCtx().GetSessionVars().EnableRedactLog` (`M-CTX`).
    ///
    /// Difference from Go v8.5.8 (security, ruling R105): the handles are redacted under
    /// `tidb_redact_log` (`?` for `ON`, `‹h›` for `MARKER`), as `PointGetPlan.OperatorInfo`
    /// already does; v8.5.8 writes them raw. Ported from the later upstream fix `61069`.
    // go: BatchPointGetPlan.OperatorInfo L1 [M-CTX]
    // go-fix: pingcap/tidb@fb99c74752 #61069
    pub fn operator_info(&self, normalized: bool, enable_redact_log: &str) -> String {
        let mut buffer: Vec<u8> = Vec::new();
        if self.index_info.is_none() {
            if normalized {
                buffer.extend_from_slice(b"handle:?, ");
            } else {
                let redact_mode = enable_redact_log;
                let redact_on = redact_mode == RedactLogEnable;
                buffer.extend_from_slice(b"handle:[");
                for (i, handle) in self.handles.iter().enumerate() {
                    if i != 0 {
                        buffer.push(b' ');
                    }
                    if redact_on {
                        buffer.push(b'?');
                    } else {
                        redact::write_redact(&mut buffer, handle.string().as_bytes(), redact_mode);
                    }
                }
                buffer.extend_from_slice(b"], ");
            }
        }
        buffer.extend_from_slice(b"keep order:");
        buffer.extend_from_slice(if self.keep_order { b"true" } else { b"false" });
        buffer.extend_from_slice(b", desc:");
        buffer.extend_from_slice(if self.desc { b"true" } else { b"false" });
        if self.lock {
            buffer.extend_from_slice(b", lock");
        }
        String::from_utf8(buffer).expect("operator info is UTF-8")
    }

    /// LoadTableStats preloads the stats data for the physical table
    // go: BatchPointGetPlan.LoadTableStats L1
    pub fn load_table_stats(&self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        // as a `BatchPointGet` can access multiple partitions, and we cannot distinguish how many rows come from each
        // partitions in the existing statistics information, we treat all index usage through a `BatchPointGet` just
        // like a normal global index.
        crate::core::stats::load_table_stats(ctx, &self.tbl_info, self.tbl_info.id)
    }

    /// Map each index value to Partition ID
    // go: BatchPointGetPlan.getPartitionIdxs L1 [M-CTX]
    fn get_partition_idxs(
        &self,
        ctx: &PlanCtx<'_>,
        pt: &dyn PartitionedTable,
        rows: &[Vec<Datum>],
    ) -> Result<Vec<isize>, Error> {
        let Some(idx_info) = &self.index_info else {
            return Ok(Vec::new());
        };
        let pi = pt
            .meta()
            .get_partition_info()
            .expect("BatchPointGetPlan.getPartitionIdxs requires partitioned table");
        let idx_cols = sl(&idx_info.columns);
        let mut r = vec![Datum::default(); pt.cols().len()];
        let mut idxs = Vec::with_capacity(rows.len());
        let eval_ctx = ctx.eval_ctx();
        for row in rows {
            for (j, d) in row.iter().enumerate() {
                r[idx_cols[j].offset as usize] = d.clone();
            }
            let (p_idx, err) = match pt.get_partition_idx_by_row(eval_ctx.as_ref(), &r) {
                Ok(idx) => (idx, None),
                Err(e) => (-1, Some(e)),
            };
            if let Some(ref e) = err
                && blocked_by(e).is_some()
            {
                return Err(e.clone());
            }
            let (p_idx, err) = pi.replace_with_overlapping_partition_idx(p_idx, err);
            if err.is_some() {
                // Skip on any error, like No matching partition, overflow etc.
                idxs.push(-1);
                continue;
            }
            idxs.push(p_idx);
        }
        Ok(idxs)
    }

    /// PrunePartitionsAndValues will check which partition to use
    /// returns:
    /// slice of non-duplicated handles (or empty if IndexValues is used)
    /// true if no matching partition (TableDual plan can be used)
    ///
    /// Go writes the pruned `Handles` / `IndexValues` / `PartitionIdxs` into the plan; the plan
    /// is shared (N1 §3.4), so they go into the returned [`BatchPointGetValues`].
    // go: BatchPointGetPlan.PrunePartitionsAndValues L2 (returns the pruned values instead of writing the shared plan, N1)
    pub fn prune_partitions_and_values(
        &self,
        ctx: &PlanCtx<'_>,
        pt_override: Option<&dyn PartitionedTable>,
    ) -> Result<(BatchPointGetValues, bool), Error> {
        let mut pi = self.tbl_info.get_partition_info();
        if self.index_info.as_ref().is_some_and(|i| i.global) {
            // Reading from a global index, i.e. base table ID
            // Skip pruning partitions here
            pi = None;
        }
        let mut out = BatchPointGetValues {
            handles: Vec::new(),
            index_values: self.index_values.clone(),
            partition_idxs: self.partition_idxs.clone(),
        };
        // reset the PartitionIDs
        if pi.is_some() && !self.single_partition {
            out.partition_idxs.clear();
        }

        // glue: resolve PartitionedTable from optional executor override or domain InfoSchema
        fn resolve_pt<'a>(
            ctx: &PlanCtx<'_>,
            tbl_info: &Arc<TableInfo>,
            pt_override: Option<&'a dyn PartitionedTable>,
            owned: &'a mut Option<TableRef>,
        ) -> Result<&'a dyn PartitionedTable, Error> {
            if let Some(pt) = pt_override {
                return Ok(pt);
            }
            let tbl = match ctx.domain_info_schema.as_deref() {
                Some(is) => is.full_table_by_id(tbl_info.id)?,
                None => tidb_infoschema::table::mock_table_from_meta(Arc::clone(tbl_info)),
            };
            let Some(tbl) = tbl else {
                return Err(tidb_base::errors::new(format!(
                    "table {} not found",
                    tbl_info.id
                )));
            };
            *owned = Some(tbl);
            owned
                .as_ref()
                .unwrap()
                .get_partitioned_table()
                .ok_or_else(|| {
                    tidb_base::errors::new(format!("table {} is not partitioned", tbl_info.id))
                })
        }

        if let Some(idx_info) = &self.index_info
            && !(self.tbl_info.is_common_handle && idx_info.primary)
        {
            // For all x, 'x IN (null)' evaluate to null, so the query get no result.
            out.index_values
                .retain(|idx_vals| !tidb_types::datum::datums_contain_null(idx_vals));
            if let Some(pi) = pi {
                let mut owned = None;
                let pt = resolve_pt(ctx, &self.tbl_info, pt_override, &mut owned)?;
                let mut part_idxs = self.get_partition_idxs(ctx, pt, &out.index_values)?;
                let mut partitions_found = 0usize;
                for idx in &mut part_idxs {
                    if *idx < 0
                        || (self.single_partition && *idx != self.partition_idxs[0])
                        || !is_in_explicit_partitions(Some(pi), *idx, &self.partition_names)
                    {
                        *idx = -1;
                    } else {
                        partitions_found += 1;
                    }
                }
                if partitions_found == 0 {
                    return Ok((out, true));
                }
                let mut new_vals = Vec::with_capacity(partitions_found);
                for (val, idx) in out.index_values.into_iter().zip(part_idxs) {
                    if idx >= 0 {
                        new_vals.push(val);
                        if !self.single_partition {
                            out.partition_idxs.push(idx);
                        }
                    }
                }
                out.index_values = new_vals;
            }
            return Ok((out, false));
        }

        let sc = ctx.vars.stmt_ctx();
        let sql_mode = tidb_base::mysql::SQLMode(ctx.vars.sql_mode);
        let connection_id = ctx.vars.connection_id;
        let mut handles: Vec<Handle> = Vec::with_capacity(self.handles.len());
        let mut dedup = new_handle_map::<bool>();
        if self.index_info.is_none() {
            for handle in &self.handles {
                if dedup.get(handle).is_some() {
                    continue;
                }
                dedup.set(handle, true);
                handles.push(handle.clone());
            }
            if let Some(pi) = pi {
                let mut owned = None;
                let pt = resolve_pt(ctx, &self.tbl_info, pt_override, &mut owned)?;
                let eval_ctx = ctx.eval_ctx();
                let mut r = vec![Datum::default(); self.handle_col_offset + 1];
                let cols = sl(&self.tbl_info.columns);
                let is_unsigned = has_unsigned_flag(cols[self.handle_col_offset].get_flag());
                let mut part_idxs = Vec::with_capacity(handles.len());
                let mut partitions_found = 0usize;
                for handle in &handles {
                    r[self.handle_col_offset] = if is_unsigned {
                        tidb_types::datum::new_uint_datum(handle.int_value() as u64)
                    } else {
                        tidb_types::datum::new_int_datum(handle.int_value())
                    };
                    let (p_idx, err) = match pt.get_partition_idx_by_row(eval_ctx.as_ref(), &r) {
                        Ok(idx) => (idx, None),
                        Err(e) => (-1, Some(e)),
                    };
                    if let Some(ref e) = err
                        && blocked_by(e).is_some()
                    {
                        return Err(e.clone());
                    }
                    let (mut p_idx, err) = pi.replace_with_overlapping_partition_idx(p_idx, err);
                    if let Some(e) = err {
                        if ErrNoPartitionForGivenValue.equal(&e) {
                            p_idx = -1;
                        } else {
                            return Err(e);
                        }
                    } else if !is_in_explicit_partitions(Some(pi), p_idx, &self.partition_names)
                        || (self.single_partition && self.partition_idxs[0] != p_idx)
                    {
                        p_idx = -1;
                    } else if p_idx >= 0 {
                        partitions_found += 1;
                    }
                    part_idxs.push(p_idx);
                }
                if partitions_found == 0 {
                    return Ok((out, true));
                }
                let mut new_handles = Vec::with_capacity(partitions_found);
                for (h, idx) in handles.into_iter().zip(part_idxs) {
                    if idx >= 0 {
                        new_handles.push(h);
                        if !self.single_partition {
                            out.partition_idxs.push(idx);
                        }
                    }
                }
                handles = new_handles;
            }
            out.handles = handles;
        } else {
            let Some(idx_info) = &self.index_info else {
                unreachable!("checked above");
            };
            let mut used_values = vec![false; out.index_values.len()];
            for (i, value) in out.index_values.iter_mut().enumerate() {
                if tidb_types::datum::datums_contain_null(value) {
                    continue;
                }
                let handle_bytes = match crate::core::util::encode_unique_index_values_for_key(
                    sc,
                    sql_mode,
                    connection_id,
                    &self.tbl_info,
                    idx_info,
                    value,
                ) {
                    Ok(b) => b,
                    Err(err) => {
                        if tidb_kv::error::ErrNotExist.equal(&err) {
                            continue;
                        }
                        return Err(err);
                    }
                };
                let handle =
                    Handle::Common(Arc::new(tidb_kv::key::new_common_handle(handle_bytes)?));
                if dedup.get(&handle).is_some() {
                    continue;
                }
                dedup.set(&handle, true);
                handles.push(handle);
                used_values[i] = true;
            }
            let mut used = used_values.into_iter();
            out.index_values
                .retain(|_| used.next().expect("one flag per value"));
            if let Some(pi) = pi {
                let mut owned = None;
                let pt = resolve_pt(ctx, &self.tbl_info, pt_override, &mut owned)?;
                let part_idxs = self.get_partition_idxs(ctx, pt, &out.index_values)?;
                let mut new_handles = Vec::with_capacity(handles.len());
                let mut new_vals = Vec::with_capacity(out.index_values.len());
                let mut partitions_found = 0usize;
                for ((h, val), idx) in handles.into_iter().zip(out.index_values).zip(part_idxs) {
                    if idx < 0
                        || (self.single_partition && idx != self.partition_idxs[0])
                        || !is_in_explicit_partitions(Some(pi), idx, &self.partition_names)
                    {
                        continue;
                    }
                    if !self.single_partition {
                        out.partition_idxs.push(idx);
                    }
                    new_handles.push(h);
                    new_vals.push(val);
                    partitions_found += 1;
                }
                if partitions_found == 0 {
                    out.index_values = new_vals;
                    return Ok((out, true));
                }
                handles = new_handles;
                out.index_values = new_vals;
            }
            out.handles = handles;
        }
        Ok((out, false))
    }

    /// Writes what `PrunePartitionsAndValues` writes into Go's plan: the non-NULL index
    /// values that match a row, the pruned partition indexes, and (on the handle path only,
    /// Go's `p.Handles = handles` when not table-dual) the de-duplicated handles.
    // glue: the plan writes of BatchPointGetPlan.PrunePartitionsAndValues (the values are returned instead, N1 §3.4)
    pub fn set_pruned_values(&mut self, values: BatchPointGetValues, is_table_dual: bool) {
        let BatchPointGetValues {
            handles,
            index_values,
            partition_idxs,
        } = values;
        if !is_table_dual && self.index_info.is_none() {
            self.handles = handles;
        }
        self.index_values = index_values;
        self.partition_idxs = partition_idxs;
    }
}

// go: isInExplicitPartitions L1
pub fn is_in_explicit_partitions(pi: Option<&PartitionInfo>, idx: isize, names: &[CIStr]) -> bool {
    if names.is_empty() {
        return true;
    }
    // partIdx can be -1 more to check issue #62458
    let Some(pi) = pi else {
        return false;
    };
    let defs = sl(&pi.definitions);
    if idx < 0 || idx as usize >= defs.len() {
        return false;
    }
    let s = &defs[idx as usize].name.l;
    for name in names {
        if *s == name.l {
            return true;
        }
    }
    false
}

/// Pre-`open()` guard for partitioned tables in `try_fast_plan` (A3 `PART3` / `PART5`):
/// Static pruning mode (`EXC.B`, B1).
// glue: pre-open partitioned fast-plan guard (A3 PART3/PART5)
fn check_partitioned_fast_plan(ctx: &PlanCtx<'_>, tbl_info: &TableInfo) -> Result<(), Error> {
    if tbl_info.get_partition_info().is_none() {
        return Ok(());
    }
    if !ctx.vars.is_dynamic_partition_prune_enabled() {
        return Err(blocked("EXC.B", "static partition pruning mode (B1)"));
    }
    Ok(())
}

/// TryFastPlan tries to use the PointGetPlan for the query.
///
/// Go returns a `base.Plan` (nil: no fast plan); here `Ok(None)` is nil and `Ok(Some(p))` the
/// point get, batch point get, or `PhysicalTableDual` for an impossible point-get condition. The
/// other results of Go are boundary stubs (`Err(blocked)`): the point UPDATE / DELETE plans and
/// the optimizer trace (see the module doc).
// go: TryFastPlan L2 (point UPDATE / DELETE and the optimizer trace are stubs)
pub fn try_fast_plan(
    ctx: &mut PlanCtx<'_>,
    node: &NodeW<'_>,
) -> Result<Option<PhysicalPlanRef>, Error> {
    if check_stable_result_mode(ctx.vars)
        || fixcontrol::get_bool_with_default(&ctx.vars.state.optimizer_fix_control, Fix52592, false)
    {
        // the rule of stabilizing results has not taken effect yet, so cannot generate a plan here in this mode
        // or Fix52592 is turn on to disable fast path for select, update and delete
        return Ok(None);
    }

    ctx.vars
        .state
        .plan_id
        .0
        .store(0, std::sync::atomic::Ordering::SeqCst);
    ctx.vars
        .state
        .plan_column_id
        .0
        .store(0, std::sync::atomic::Ordering::SeqCst);
    let (user_name, host_name) = get_user_and_host_name(ctx.vars.user.as_ref());
    match &*node.node {
        Stmt::Select(x) => {
            if x.select_into_opt.is_some() {
                return Ok(None);
            }
            let mut p: Option<PhysicalPlanRef> = None;
            // Try to convert the `SELECT a, b, c FROM t WHERE (a, b, c) in ((1, 2, 4), (1, 3, 5))` to
            // `PhysicalUnionAll` which children are `PointGet` if exists an unique key (a, b, c) in table `t`
            if let Some(mut fp) =
                try_where_in2_batch_point_get(ctx, x, &node.get_resolve_context())?
            {
                let Some(visit_infos) = get_visit_info(
                    &user_name,
                    &host_name,
                    &fp.db_name,
                    &fp.tbl_info.name.l,
                    &fp.names,
                    &fp.unfold_from_wild_card,
                    &fp.cols_in_where_clause,
                ) else {
                    return Ok(None);
                };
                if check_fast_plan_privilege(ctx, &visit_infos).is_err() {
                    return Ok(None);
                }
                if is_mem_db(&fp.db_name) {
                    return Ok(None);
                }
                (fp.lock, fp.lock_wait_time) =
                    get_lock_wait_time(ctx.vars, x.lock_info.as_deref())?;
                p = Some(Arc::new(fp));
            } else if let Some(mut fp) = try_point_get_plan(
                ctx,
                x,
                &node.get_resolve_context(),
                is_for_update_read_select_lock(x.lock_info.as_deref()),
            )? {
                let Some(visit_infos) = get_visit_info(
                    &user_name,
                    &host_name,
                    &fp.db_name,
                    &fp.tbl_info.name.l,
                    &fp.output_names,
                    &fp.unfold_from_wild_card,
                    &fp.cols_in_where_clause,
                ) else {
                    return Ok(None);
                };
                if check_fast_plan_privilege(ctx, &visit_infos).is_err() {
                    return Ok(None);
                }
                if is_mem_db(&fp.db_name) {
                    return Ok(None);
                }
                if fp.is_table_dual {
                    let schema = fp.schema().clone();
                    let mut table_dual = PhysicalTableDual {
                        names: fp.output_names,
                        ..PhysicalTableDual::default()
                    };
                    table_dual.sp.set_schema(Some(schema));
                    p = Some(Arc::new(table_dual.init(
                        ctx,
                        Some(Arc::new(StatsInfo::default())),
                        0,
                    )));
                } else {
                    (fp.lock, fp.lock_wait_time) =
                        get_lock_wait_time(ctx.vars, x.lock_info.as_deref())?;
                    p = Some(Arc::new(fp));
                }
            }
            // The deferred function of Go.
            if ctx.vars.select_limit != u64::MAX && p.is_some() {
                ctx.vars
                    .stmt_ctx()
                    .append_warning(tidb_base::errors::new_no_stack_error(
                        "sql_select_limit is set, so point get plan is not activated".to_owned(),
                    ));
                p = None;
            }
            if ctx.vars.stmt_ctx().enable_optimize_trace
                && let Some(ref plan) = p
            {
                let trace = plan.build_plan_trace(ctx);
                let opt_tracer = ctx
                    .vars
                    .stmt_ctx_mut()
                    .optimize_tracer
                    .get_or_insert_with(|| {
                        Arc::new(parking_lot::Mutex::new(
                            tidb_execdetails::tracing::opt_trace::OptimizeTracer::default(),
                        ))
                    });
                opt_tracer.lock().set_fast_plan(&trace);
            }
            if let Some(ref plan) = p {
                if let Some(pg) = plan.as_any().downcast_ref::<PointGetPlan>() {
                    check_partitioned_fast_plan(ctx, &pg.tbl_info)?;
                } else if let Some(bpg) = plan.as_any().downcast_ref::<BatchPointGetPlan>() {
                    check_partitioned_fast_plan(ctx, &bpg.tbl_info)?;
                }
            }
            Ok(p)
        }
        Stmt::Unported(n) if n.kind.starts_with("Update") || n.kind.starts_with("Delete") => {
            // tryUpdatePointPlan / tryDeletePointPlan: the write path.
            Err(blocked("X", "the point UPDATE / DELETE plans"))
        }
        _ => Ok(None),
    }
}

/// `SessionVars.PessimisticLockEligible` (D05.2) indicates whether pessimistic lock should
/// not be ignored for the current statement execution. There are cases the `for update`
/// clause should not take effect, like autocommit statements with "pessimistic-auto-commit
/// disabled.
///
/// `BulkDMLEnabled` (`tidb_dml_type = bulk`) is a write-path field the Rust session vars do
/// not keep (D05.2 scoped it to block X): with `pessimistic-auto-commit` on (off by default)
/// the answer needs it and is a boundary stub.
// go: pkg/sessionctx/variable/session.go SessionVars.PessimisticLockEligible L2 (BulkDMLEnabled is the write path, X: with pessimistic-auto-commit on it is a boundary stub)
fn pessimistic_lock_eligible(s: &SessionVars) -> Result<bool, Error> {
    if s.stmt_ctx().for_share_lock_enabled_by_noop {
        return Ok(false);
    }
    if !s.is_autocommit() || s.in_txn() {
        return Ok(true);
    }
    if get_global_config()
        .pessimistic_txn
        .pessimistic_auto_commit
        .load()
    {
        // && !s.BulkDMLEnabled
        // glue: blocked-by:X (SessionVars.BulkDMLEnabled)
        return Err(blocked(
            "X",
            "SessionVars.BulkDMLEnabled (tidb_dml_type) with pessimistic-auto-commit",
        ));
    }
    Ok(false)
}

/// `ast.ReadCommitted`.
const ReadCommitted: &str = "READ-COMMITTED";

/// `tikvstore.LockNoWait` (client-go `kv`).
const LockNoWait: i64 = -1;

/// getVisitInfo collects 3 sources of visitInfos for SELECT PointGet plans:
///  0. table-read `SELECT` (`column = "*"`, error `1142`, specs/D04.1-privilege/spec.md §5.2 item 5,
///     rulings R29 and R30), checked before column-level entries;
///  1. output names. To distinguish between table-level and column-level privilege error report, unfoldFromWildCard is needed.
///     If the PointPlan is inside UPDATE or DELETE statements, the checking of output names should be ignored.
///  2. columns in WHERE clause.
// go: getVisitInfo L2 (the intest panic of a length mismatch is the logged branch; R29/R30 prepends table-read SelectPriv)
pub fn get_visit_info(
    user: &str,
    host: &str,
    db: &str,
    tbl: &str,
    output_names: &NameSlice,
    unfold: &[bool],
    cols_in_where: &[String],
) -> Option<Vec<VisitInfo>> {
    if output_names.len() != unfold.len() {
        let stack =
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture());
        tidb_base::log_error!(
            "outputNames length %d not equal to unfold length %d",
            "outputNames" => output_names.len() as i64,
            "unfold" => unfold.len() as i64,
            "stack" => stack.as_str(),
        );
        return None;
    }
    let mut res = Vec::with_capacity(1 + output_names.len() + cols_in_where.len());
    // Single-point table-read SELECT privilege (R29/R30): must precede column entries so users
    // with zero privilege on the table receive 1142 consistently instead of 1143.
    let tbl_err =
        ErrTableaccessDenied.fast_gen_by_args(vec![gs("SELECT"), gs(user), gs(host), gs(tbl)]);
    res.push(VisitInfo {
        db: db.to_owned(),
        table: tbl.to_owned(),
        column: "*".to_owned(),
        privilege: SelectPriv.0,
        err: Some(tbl_err),
        table_read_check_only: true,
        ..Default::default()
    });
    for (i, name) in output_names.iter().enumerate() {
        let auth_err = if !unfold[i] {
            ErrColumnaccessDenied.fast_gen_by_args(vec![
                gs("SELECT"),
                gs(user),
                gs(host),
                gs(&name.orig_col_name.l),
                gs(tbl),
            ])
        } else {
            ErrTableaccessDenied.fast_gen_by_args(vec![gs("SELECT"), gs(user), gs(host), gs(tbl)])
        };
        // R32 (D5 option A): hidden `_tidb_rowid` requires full-table SELECT (`column = ""`).
        let check_col = if name.orig_col_name.l == ExtraHandleName.l {
            String::new()
        } else {
            name.orig_col_name.l.clone()
        };
        res.push(VisitInfo {
            db: db.to_owned(),
            table: tbl.to_owned(),
            column: check_col,
            privilege: SelectPriv.0,
            err: Some(auth_err),
            ..Default::default()
        });
    }
    for col in cols_in_where {
        let err = ErrColumnaccessDenied.fast_gen_by_args(vec![
            gs("SELECT"),
            gs(user),
            gs(host),
            gs(col),
            gs(tbl),
        ]);
        // R32 (D5 option A): hidden `_tidb_rowid` in WHERE requires full-table SELECT (`column = ""`).
        let check_col = if *col == ExtraHandleName.l {
            String::new()
        } else {
            col.clone()
        };
        res.push(VisitInfo {
            db: db.to_owned(),
            table: tbl.to_owned(),
            column: check_col,
            privilege: SelectPriv.0,
            err: Some(err),
            ..Default::default()
        });
    }
    Some(res)
}

/// A Go string argument of an error message.
// glue: fmt argument
fn gs(s: &str) -> tidb_base::Arg {
    tidb_base::Arg::go_string(s.as_bytes().to_vec())
}

// go: getLockWaitTime L1 [M-CTX]
fn get_lock_wait_time(
    sess_vars: &SessionVars,
    lock_info: Option<&SelectLockInfo>,
) -> Result<(bool, i64), Error> {
    let mut lock = false;
    let mut wait_time = 0;
    if let Some(lock_info) = lock_info
        && is_supported_select_lock_type(lock_info.lock_type)
    {
        // Locking of rows for update using SELECT FOR UPDATE only applies when autocommit
        // is disabled (either by beginning transaction with START TRANSACTION or by setting
        // autocommit to 0. If autocommit is enabled, the rows matching the specification are not locked.
        // See https://dev.mysql.com/doc/refman/5.7/en/innodb-locking-reads.html
        if pessimistic_lock_eligible(sess_vars)? {
            lock = true;
            wait_time = sess_vars.lock_wait_timeout;
            if lock_info.lock_type == SelectLockType::ForUpdateWaitN {
                wait_time = (lock_info.wait_sec * 1000) as i64;
            } else if lock_info.lock_type == SelectLockType::ForUpdateNoWait
                || lock_info.lock_type == SelectLockType::ForShareNoWait
            {
                wait_time = LockNoWait;
            }
        }
    }
    Ok((lock, wait_time))
}

/// A value of a batch point get's `IN` list and its parameter marker constant, if any.
type BatchOperand = (Datum, Option<Arc<Constant>>);

/// A literal's datum or a parameter marker's value (`expression.ParamMarkerExpression(ctx,
/// x, true)`, then `con.Eval`) for `newBatchPointGetPlan`. `Ok(None)` is Go's `return nil`
/// (an expression of another kind, or building / evaluating the marker failed); a boundary
/// error is returned as it is.
// go-part: newBatchPointGetPlan (the switch on a *driver.ValueExpr / *driver.ParamMarkerExpr item)
fn batch_point_get_operand(ctx: &PlanCtx<'_>, e: &Expr) -> Result<Option<BatchOperand>, Error> {
    match e {
        Expr::Value(x) => Ok(Some((value_expr_datum(x), None))),
        Expr::ParamMarker(x) => {
            let con = match param_marker_expression(&*ctx.expr_ctx, x.order(), true) {
                Ok(con) => con,
                Err(err) if blocked_by(&err).is_some() => return Err(err),
                Err(_) => return Ok(None),
            };
            let eval_ctx = ctx.eval_ctx();
            match con.eval(&*eval_ctx, &EvalState::new(), Row::default()) {
                Ok(d) => Ok(Some((d, Some(Arc::new(con))))),
                Err(err) if blocked_by(&err).is_some() => Err(err),
                Err(_) => Ok(None),
            }
        }
        _ => Ok(None),
    }
}

/// `newBatchPointGetPlan` (Go's nil is `Ok(None)`).
// go: newBatchPointGetPlan L1
#[allow(clippy::too_many_arguments)]
fn new_batch_point_get_plan(
    ctx: &PlanCtx<'_>,
    pattern_in_expr: &ast::PatternInExpr,
    handle_col: Option<&Arc<ColumnInfo>>,
    tbl: &Arc<TableInfo>,
    schema: Schema,
    names: NameSlice,
    where_col_names: &[String],
    index_hints: &[IndexHint],
    db_name: &str,
    tbl_alias: &str,
    tbl_hints: &[ast::TableOptimizerHint],
) -> Result<Option<BatchPointGetPlan>, Error> {
    let stats_info = Arc::new(StatsInfo {
        row_count: pattern_in_expr.list.len() as f64,
        ..Default::default()
    });
    if tbl.get_partition_info().is_some() {
        // TODO: remove this limitation
        // Only keeping it for now to limit impact of
        // enable plan cache for partitioned tables PR.
        let Some(is) = ctx.domain_info_schema.as_deref() else {
            return Ok(None);
        };
        let Some(full_tbl) = is.full_table_by_id(tbl.id)? else {
            return Ok(None);
        };
        let Some(pt) = full_tbl.get_partitioned_table() else {
            return Ok(None);
        };
        // PartitionExpr don't need columns and names for hash partition.
        let Some(part_expr) = pt.partition_expr()? else {
            return Ok(None);
        };
        let Some(expr) = &part_expr.expr else {
            return Ok(None);
        };
        if !matches!(expr.as_ref(), tidb_expression::Expr::Column(_)) {
            return Ok(None);
        }
    }

    if let Some(handle_col) = handle_col {
        // condition key of where is primary key
        let mut handles: Vec<Handle> = Vec::with_capacity(pattern_in_expr.list.len());
        let mut handle_params: Vec<Option<Arc<Constant>>> =
            Vec::with_capacity(pattern_in_expr.list.len());
        for item in &pattern_in_expr.list {
            // SELECT * FROM t WHERE (key) in ((1), (2))
            let mut item = item;
            if let Expr::Paren(p) = item {
                item = p;
            }
            let Some((mut d, con)) = batch_point_get_operand(ctx, item)? else {
                return Ok(None);
            };
            if d.is_null() {
                return Ok(None);
            }
            let Some(int_datum) = get_point_get_value(ctx.vars.stmt_ctx(), handle_col, &mut d)
            else {
                return Ok(None);
            };
            handles.push(Handle::Int(IntHandle(int_datum.get_int64())));
            handle_params.push(con);
        }

        let p = BatchPointGetPlan {
            tbl_info: Arc::clone(tbl),
            handles,
            handle_params: CowVec::from(handle_params),
            handle_type: Some(Arc::new(handle_col.field_type.clone())),
            handle_col_offset: handle_col.offset as usize,
            ..Default::default()
        };

        return Ok(Some(p.init(ctx, Some(stats_info), schema, names, 0)));
    }

    // The columns in where clause should be covered by unique index
    let mut match_idx_info: Option<&Arc<IndexInfo>> = None;
    let mut permutations: Vec<usize> = vec![0; where_col_names.len()];
    let mut col_infos: Vec<Option<&Arc<ColumnInfo>>> = vec![None; where_col_names.len()];
    for (i, inner_col) in where_col_names.iter().enumerate() {
        for col in sl(&tbl.columns) {
            if col.name.l == *inner_col {
                col_infos[i] = Some(col);
            }
        }
    }
    for idx_info in sl(&tbl.indices) {
        if !idx_info.unique
            || idx_info.state != StatePublic
            || (idx_info.invisible && !ctx.vars.optimizer_use_invisible_indexes)
            || idx_info.mv_index
            || idx_info.has_condition()
            || !index_is_available_by_hints(
                &ctx.vars.current_db,
                db_name,
                tbl_alias,
                Some(idx_info),
                tbl_hints,
                index_hints,
            )?
        {
            continue;
        }
        if sl(&idx_info.columns).len() != where_col_names.len() || idx_info.has_prefix_index() {
            continue;
        }
        // TODO: not sure is there any function to reuse
        let mut matched = true;
        for (where_col_index, inner_col) in where_col_names.iter().enumerate() {
            let mut found = false;
            for (i, col) in sl(&idx_info.columns).iter().enumerate() {
                if *inner_col == col.name.l {
                    permutations[where_col_index] = i;
                    found = true;
                    break;
                }
            }
            if !found {
                matched = false;
                break;
            }
        }
        if matched {
            match_idx_info = Some(idx_info);
            break;
        }
    }
    let Some(match_idx_info) = match_idx_info else {
        return Ok(None);
    };
    // A where column always names a column of the table here: the matched index's columns
    // are table columns (Go dereferences colInfos[i] below).
    let col_info = |i: usize| -> &Arc<ColumnInfo> {
        col_infos[i].expect("runtime error: invalid memory address or nil pointer dereference")
    };

    let mut index_values: Vec<Vec<Datum>> = Vec::with_capacity(pattern_in_expr.list.len());
    let mut index_value_params: Vec<Vec<Option<Arc<Constant>>>> =
        Vec::with_capacity(pattern_in_expr.list.len());

    // Go's nil `indexTypes` is `None`.
    let mut index_types: Option<Vec<Option<Arc<FieldType>>>> = None;
    for item in &pattern_in_expr.list {
        // SELECT * FROM t WHERE (key) in ((1), (2)) or SELECT * FROM t WHERE (key1, key2) in ((1, 1), (2, 2))
        let mut item = item;
        if let Expr::Paren(p) = item {
            item = p;
        }
        let values: Vec<Datum>;
        let values_params: Vec<Option<Arc<Constant>>>;
        match item {
            Expr::Row(x) => {
                // The `len(values) == len(valuesParams)` should be satisfied in this mode
                if x.values.len() != where_col_names.len() {
                    return Ok(None);
                }
                let mut vals = vec![Datum::default(); x.values.len()];
                let mut params: Vec<Option<Arc<Constant>>> = vec![None; x.values.len()];
                let mut init_types = false;
                if index_types.is_none() {
                    // only init once
                    index_types = Some(vec![None; x.values.len()]);
                    init_types = true;
                }
                for (index, inner) in x.values.iter().enumerate() {
                    // permutations is used to match column and value.
                    let perm_index = permutations[index];
                    match inner {
                        Expr::Value(inner_x) => {
                            let mut d = value_expr_datum(inner_x);
                            let Some(dval) =
                                get_point_get_value(ctx.vars.stmt_ctx(), col_info(index), &mut d)
                            else {
                                return Ok(None);
                            };
                            vals[perm_index] = dval;
                        }
                        Expr::ParamMarker(_) => {
                            let Some((mut d, con)) = batch_point_get_operand(ctx, inner)? else {
                                return Ok(None);
                            };
                            let Some(dval) =
                                get_point_get_value(ctx.vars.stmt_ctx(), col_info(index), &mut d)
                            else {
                                return Ok(None);
                            };
                            vals[perm_index] = dval;
                            params[perm_index] = con;
                            if init_types {
                                index_types.as_mut().expect("initialised above")[perm_index] =
                                    Some(Arc::new(col_info(index).field_type.clone()));
                            }
                        }
                        _ => return Ok(None),
                    }
                }
                values = vals;
                values_params = params;
            }
            Expr::Value(x) => {
                // if any item is `ValueExpr` type, `Expr` should contain only one column,
                // otherwise column count doesn't match and no plan can be built.
                if where_col_names.len() != 1 {
                    return Ok(None);
                }
                let mut d = value_expr_datum(x);
                let Some(dval) = get_point_get_value(ctx.vars.stmt_ctx(), col_info(0), &mut d)
                else {
                    return Ok(None);
                };
                values = vec![dval];
                values_params = vec![None];
            }
            Expr::ParamMarker(_) => {
                if where_col_names.len() != 1 {
                    return Ok(None);
                }
                let Some((mut d, con)) = batch_point_get_operand(ctx, item)? else {
                    return Ok(None);
                };
                let Some(dval) = get_point_get_value(ctx.vars.stmt_ctx(), col_info(0), &mut d)
                else {
                    return Ok(None);
                };
                values = vec![dval];
                values_params = vec![con];
                if index_types.is_none() {
                    // only init once
                    index_types = Some(vec![Some(Arc::new(col_info(0).field_type.clone()))]);
                }
            }
            _ => return Ok(None),
        }
        index_values.push(values);
        index_value_params.push(values_params);
    }

    let p = BatchPointGetPlan {
        tbl_info: Arc::clone(tbl),
        index_info: Some(Arc::clone(match_idx_info)),
        index_values,
        index_value_params: CowVec::from(index_value_params),
        index_col_types: CowVec::from(index_types.unwrap_or_default()),
        ..Default::default()
    };

    Ok(Some(p.init(ctx, Some(stats_info), schema, names, 0)))
}

/// `tryWhereIn2BatchPointGet`: a `WHERE (cols) IN (...)` on the int handle or a unique key
/// becomes a `BatchPointGetPlan` (Go's nil is `Ok(None)`).
// go: tryWhereIn2BatchPointGet L1
fn try_where_in2_batch_point_get(
    ctx: &PlanCtx<'_>,
    sel_stmt: &SelectStmt,
    resolve_ctx: &ContextRef,
) -> Result<Option<BatchPointGetPlan>, Error> {
    if sel_stmt.order_by.is_some()
        || sel_stmt.group_by.is_some()
        || sel_stmt.limit.is_some()
        || sel_stmt.having.is_some()
        || sel_stmt.distinct
        || !sel_stmt.window_specs.is_empty()
    {
        return Ok(None);
    }
    // `expr1 in (1, 2) and expr2 in (1, 2)` isn't PatternInExpr, so it can't use tryWhereIn2BatchPointGet.
    // (expr1, expr2) in ((1, 1), (2, 2)) can hit it.
    let Some(Expr::PatternIn(in_)) = &sel_stmt.where_ else {
        return Ok(None);
    };
    if in_.not || in_.list.is_empty() {
        return Ok(None);
    }

    let (Some(tbl_name), tbl_alias) = get_single_table_name_and_alias(sel_stmt.from.as_deref())
    else {
        return Ok(None);
    };
    // tnW might be nil, in some ut, query is directly 'optimized' without pre-process
    let Some(tn_w) = resolve_ctx.lock().get_table_name(tbl_name).cloned() else {
        return Ok(None);
    };
    let tbl = &tn_w.table_info;
    // Skip the optimization with partition selection.
    // TODO: Add test and remove this!
    if !tbl_name.partition_names.is_empty() {
        return Ok(None);
    }

    for col in sl(&tbl.columns) {
        if col.is_generated() || col.state != StatePublic {
            return Ok(None);
        }
    }

    let Some((schema, names, unfold)) = build_schema_from_fields(
        &ci(&tbl_name.schema),
        tbl,
        &tbl_alias,
        &sel_stmt.fields.fields,
    ) else {
        return Ok(None);
    };

    let mut handle_col: Option<&Arc<ColumnInfo>> = None;
    let mut where_col_names: Vec<String> = Vec::new();

    // SELECT * FROM t WHERE (key) in ((1), (2))
    let mut col_expr = &in_.expr;
    if let Expr::Paren(p) = col_expr {
        col_expr = p;
    }
    match col_expr {
        Expr::Column(col_name) => {
            let name = col_name.table.l();
            if !name.is_empty() && name != tbl_alias.l {
                return Ok(None);
            }
            // Try use handle
            if tbl.pk_is_handle {
                for col in sl(&tbl.columns) {
                    if has_pri_key_flag(col.get_flag()) && col.name.l == col_name.name.l() {
                        handle_col = Some(col);
                        where_col_names.push(col.name.l.clone());
                        break;
                    }
                }
            }
            if handle_col.is_none() {
                // Downgrade to use unique index
                where_col_names.push(col_name.name.l());
            }
        }
        Expr::Row(row) => {
            for col in &row.values {
                let Expr::Column(c) = col else {
                    return Ok(None);
                };
                let name = c.table.l();
                if !name.is_empty() && name != tbl_alias.l {
                    return Ok(None);
                }
                where_col_names.push(c.name.l());
            }
        }
        _ => return Ok(None),
    }

    let mut db_name = ci(&tbl_name.schema).l;
    if db_name.is_empty() {
        db_name = ctx.vars.current_db.clone();
    }
    let Some(mut p) = new_batch_point_get_plan(
        ctx,
        in_,
        handle_col,
        tbl,
        schema,
        names,
        &where_col_names,
        &tbl_name.index_hints,
        &db_name,
        &tbl_alias.l,
        &sel_stmt.table_hints,
    )?
    else {
        return Ok(None);
    };
    p.db_name = db_name;
    p.unfold_from_wild_card = CowVec::from(unfold);
    p.cols_in_where_clause = CowVec::from(where_col_names);
    Ok(Some(p))
}

/// tryPointGetPlan determine if the SelectStmt can use a PointGetPlan.
/// Returns nil if not applicable.
/// To use the PointGetPlan the following rules must be satisfied:
/// 1. For the limit clause, the count should at least 1 and the offset is 0.
/// 2. It must be a single table select.
/// 3. All the columns must be public and not generated.
/// 4. The condition is an access path that the range is a unique key.
/// 5. The condition is an equal condition on a unique key or the handle.
// go: tryPointGetPlan L1
pub fn try_point_get_plan(
    ctx: &mut PlanCtx<'_>,
    sel_stmt: &SelectStmt,
    resolve_ctx: &ContextRef,
    check: bool,
) -> Result<Option<PointGetPlan>, Error> {
    if sel_stmt.having.is_some() || sel_stmt.order_by.is_some() {
        return Ok(None);
    } else if let Some(limit) = &sel_stmt.limit {
        match extract_limit_count_offset(
            &*ctx.expr_ctx,
            limit,
            ctx.vars.stmt_ctx().in_prepared_plan_building,
        ) {
            Ok((count, offset)) => {
                if count == 0 || offset > 0 {
                    return Ok(None);
                }
            }
            Err(_) => {
                return Ok(None);
            }
        }
    }
    let (Some(tbl_name), tbl_alias) = get_single_table_name_and_alias(sel_stmt.from.as_deref())
    else {
        return Ok(None);
    };
    // tnW might be nil, in some ut, query is directly 'optimized' without pre-process
    let Some(tn_w) = resolve_ctx.lock().get_table_name(tbl_name).cloned() else {
        return Ok(None);
    };
    let tbl = Arc::clone(&tn_w.table_info);

    let mut pk_col_offset = 0;
    for (i, col) in sl(&tbl.columns).iter().enumerate() {
        // Do not handle generated columns.
        if col.is_generated() {
            return Ok(None);
        }
        // Only handle tables that all columns are public.
        if col.state != StatePublic {
            return Ok(None);
        }
        if has_pri_key_flag(col.get_flag()) {
            pk_col_offset = i;
        }
    }
    let Some((schema, names, unfold)) = build_schema_from_fields(
        &ci(&tbl_name.schema),
        &tbl,
        &tbl_alias,
        &sel_stmt.fields.fields,
    ) else {
        return Ok(None);
    };
    let tbl_name_schema = ci(&tbl_name.schema);
    let tbl_name_partition_names: Vec<CIStr> = tbl_name.partition_names.iter().map(ci).collect();
    let mut db_name = tbl_name_schema.l.clone();
    if db_name.is_empty() {
        db_name = ctx.vars.current_db.clone();
    }

    let pairs: Vec<NameValuePair> = Vec::with_capacity(4);
    let (pairs, is_table_dual) =
        get_name_value_pairs(ctx, &tbl, &tbl_alias, pairs, sel_stmt.where_.as_ref())?;
    let Some(pairs) = (if pairs.is_none() && !is_table_dual {
        None
    } else {
        Some(pairs.unwrap_or_default())
    }) else {
        return Ok(None);
    };
    // The deferred function of Go: colsInWhereClause and unfoldFromWildCard of the result.
    // When `is_table_dual` is triggered by an overflow inside `LogicAnd`, Go's `getNameValuePairs`
    // drops `pairs` (returning `nil, true`), which would skip privilege checks on WHERE columns
    // (specs/D04.1-privilege/spec.md §2.2 item 9, §5.2 item 5, R29). Collect all column names
    // referenced in `sel_stmt.where_` when `is_table_dual` is true; if the WHERE clause contains
    // an expression shape we cannot exhaustively inspect (e.g. a subquery), fall back to the
    // regular planner (`None`) rather than risking an unchecked column.
    let mut table_dual_where_cols: Option<Vec<String>> = None;
    if is_table_dual {
        let mut cols = Vec::new();
        if let Some(where_expr) = sel_stmt.where_.as_ref()
            && !collect_where_col_names(where_expr, &tbl_alias, &mut cols)
        {
            return Ok(None);
        }
        table_dual_where_cols = Some(cols);
    }
    let finish = |mut p: PointGetPlan| {
        p.cols_in_where_clause = CowVec::from(if p.is_table_dual {
            table_dual_where_cols.clone().unwrap_or_default()
        } else {
            pairs_to_column_names(&pairs)
        });
        p.unfold_from_wild_card = CowVec::from(unfold.clone());
        Some(p)
    };

    let (handle_pair, field_type) = find_pk_handle(&tbl, &pairs);
    if !handle_pair.value.is_null()
        && pairs.len() == 1
        && index_is_available_by_hints(
            &ctx.vars.current_db,
            &db_name,
            &tbl_alias.l,
            None,
            &sel_stmt.table_hints,
            &tbl_name.index_hints,
        )?
    {
        if is_table_dual {
            // R29 (spec §5.2 item 5): use resolved lowercase `db_name` rather than possibly empty `tbl_name_schema.o`.
            let mut p = new_point_get_plan(ctx, &db_name, schema, &tbl, names);
            p.is_table_dual = true;
            return Ok(finish(p));
        }

        let mut p = new_point_get_plan(ctx, &db_name, schema, &tbl, names);
        p.handle = Some(Handle::Int(IntHandle(handle_pair.value.get_int64())));
        let field_type = field_type.expect("the handle pair has a field type");
        p.unsigned_handle = has_unsigned_flag(field_type.get_flag());
        p.handle_field_type = Some(field_type);
        p.handle_constant = handle_pair.con.clone();
        p.handle_col_offset = pk_col_offset;
        p.partition_names = tbl_name_partition_names.clone();
        return Ok(finish(p));
    } else if !handle_pair.value.is_null() {
        return Ok(None);
    }

    let p = check_tbl_index_for_point_plan(
        ctx,
        &tn_w,
        &tbl_name_schema,
        &tbl_name_partition_names,
        &tbl_name.index_hints,
        schema,
        &tbl_alias.l,
        &sel_stmt.table_hints,
        names,
        &pairs,
        is_table_dual,
        check,
    )?;
    Ok(p.and_then(finish))
}

// go: pairsToColumnNames L1
fn pairs_to_column_names(pairs: &[NameValuePair]) -> Vec<String> {
    pairs.iter().map(|pair| pair.col_name.clone()).collect()
}

/// Collects lower-case column names referenced in a PointGet `WHERE` expression for privilege
/// checking when `is_table_dual` short-circuits `get_name_value_pairs` (R29, spec §5.2 item 5).
/// Returns `false` if an expression shape cannot be exhaustively inspected (e.g. a subquery),
/// signaling the caller to fall back to the regular planner.
// glue: R29 WHERE column collector for PointGet IsTableDual overflow
fn collect_where_col_names(expr: &Expr, tbl_alias: &CIStr, out: &mut Vec<String>) -> bool {
    match expr {
        Expr::Column(c) => {
            if !c.table.o.is_empty() && c.table.l() != tbl_alias.l {
                return false;
            }
            let col = c.name.l();
            if !out.contains(&col) {
                out.push(col);
            }
            true
        }
        Expr::Value(_) | Expr::ParamMarker(_) | Expr::TimeUnit(_) => true,
        Expr::Binary(b) => {
            collect_where_col_names(&b.l, tbl_alias, out)
                && collect_where_col_names(&b.r, tbl_alias, out)
        }
        Expr::Paren(inner) => collect_where_col_names(inner, tbl_alias, out),
        Expr::Unary(u) => collect_where_col_names(&u.v, tbl_alias, out),
        Expr::FuncCall(f) => f
            .args
            .iter()
            .all(|a| collect_where_col_names(a, tbl_alias, out)),
        Expr::FuncCast(c) => collect_where_col_names(&c.expr, tbl_alias, out),
        Expr::Between(b) => {
            collect_where_col_names(&b.expr, tbl_alias, out)
                && collect_where_col_names(&b.left, tbl_alias, out)
                && collect_where_col_names(&b.right, tbl_alias, out)
        }
        Expr::IsNull(n) => collect_where_col_names(&n.expr, tbl_alias, out),
        Expr::IsTruth(t) => collect_where_col_names(&t.expr, tbl_alias, out),
        Expr::PatternIn(p) => {
            p.sel.is_none()
                && collect_where_col_names(&p.expr, tbl_alias, out)
                && p.list
                    .iter()
                    .all(|e| collect_where_col_names(e, tbl_alias, out))
        }
        Expr::PatternLike(p) => {
            collect_where_col_names(&p.expr, tbl_alias, out)
                && collect_where_col_names(&p.pattern, tbl_alias, out)
        }
        Expr::PatternRegexp(p) => {
            collect_where_col_names(&p.expr, tbl_alias, out)
                && collect_where_col_names(&p.pattern, tbl_alias, out)
        }
        Expr::Case(c) => {
            c.value
                .as_ref()
                .is_none_or(|v| collect_where_col_names(v, tbl_alias, out))
                && c.when_clauses.iter().all(|w| {
                    collect_where_col_names(&w.expr, tbl_alias, out)
                        && collect_where_col_names(&w.result, tbl_alias, out)
                })
                && c.else_clause
                    .as_ref()
                    .is_none_or(|e| collect_where_col_names(e, tbl_alias, out))
        }
        Expr::Row(r) => r
            .values
            .iter()
            .all(|v| collect_where_col_names(v, tbl_alias, out)),
        Expr::SetCollation(s) => collect_where_col_names(&s.expr, tbl_alias, out),
        _ => false,
    }
}

/// `tblName *resolve.TableNameW` of Go is the resolved name plus the AST fields Go reads
/// through the embedded `*ast.TableName` (`Schema`, `PartitionNames`, `IndexHints`).
// go: checkTblIndexForPointPlan L1
#[allow(clippy::too_many_arguments)]
fn check_tbl_index_for_point_plan(
    ctx: &mut PlanCtx<'_>,
    tbl_name: &TableNameW,
    tbl_name_schema: &CIStr,
    tbl_name_partition_names: &[CIStr],
    tbl_name_index_hints: &[IndexHint],
    schema: Schema,
    tbl_alias: &str,
    tbl_hints: &[ast::TableOptimizerHint],
    names: NameSlice,
    pairs: &[NameValuePair],
    is_table_dual: bool,
    check: bool,
) -> Result<Option<PointGetPlan>, Error> {
    let mut check = check || ctx.vars.is_isolation(ReadCommitted);
    check = check && ctx.vars.connection_id > 0;
    let mut latest_indexes: Option<std::collections::HashMap<i64, Arc<IndexInfo>>> = None;

    let tbl = &tbl_name.table_info;
    let mut db_name = tbl_name_schema.l.clone();
    if db_name.is_empty() {
        db_name = ctx.vars.current_db.clone();
    }
    for idx_info in sl(&tbl.indices) {
        if !idx_info.unique
            || idx_info.state != StatePublic
            || (idx_info.invisible && !ctx.vars.optimizer_use_invisible_indexes)
            || idx_info.mv_index
            || idx_info.has_condition()
            || !index_is_available_by_hints(
                &ctx.vars.current_db,
                &db_name,
                tbl_alias,
                Some(idx_info),
                tbl_hints,
                tbl_name_index_hints,
            )?
        {
            continue;
        }
        if idx_info.global {
            let pi = tbl.get_partition_info();
            // Go reads the partition info of a table with a global index without a nil check.
            let pi = pi.expect("invalid memory address or nil pointer dereference");
            if !sl(&pi.adding_definitions).is_empty()
                || !sl(&pi.new_partition_ids).is_empty()
                || !sl(&pi.dropping_definitions).is_empty()
            {
                continue;
            }
        }
        if is_table_dual {
            if check && latest_indexes.is_none() {
                match crate::util::domainmisc::get_latest_index_info(
                    ctx.domain_accessor.as_deref(),
                    tbl.id,
                    0,
                ) {
                    Ok((indexes, should_check)) => {
                        latest_indexes = indexes;
                        check = should_check;
                    }
                    Err(err)
                        if crate::util::domainmisc::is_latest_table_not_resident(&err)
                            .is_some() =>
                    {
                        return Err(err);
                    }
                    Err(err) => {
                        tidb_base::log_warn!("get information schema failed", "error" => &err);
                        return Ok(None);
                    }
                }
            }
            if check {
                let ok = latest_indexes
                    .as_ref()
                    .and_then(|m| m.get(&idx_info.id))
                    .is_some_and(|latest_idx| latest_idx.state == StatePublic);
                if !ok {
                    continue;
                }
            }
            // R29 (spec §5.2 item 5): use resolved lowercase `db_name` rather than possibly empty `tbl_name_schema.o`.
            let mut p = new_point_get_plan(ctx, &db_name, schema, tbl, names);
            p.is_table_dual = true;
            return Ok(Some(p));
        }
        let Some((idx_values, idx_constant, cols_field_type)) = get_index_values(idx_info, pairs)
        else {
            continue;
        };
        if check && latest_indexes.is_none() {
            match crate::util::domainmisc::get_latest_index_info(
                ctx.domain_accessor.as_deref(),
                tbl.id,
                0,
            ) {
                Ok((indexes, should_check)) => {
                    latest_indexes = indexes;
                    check = should_check;
                }
                Err(err)
                    if crate::util::domainmisc::is_latest_table_not_resident(&err).is_some() =>
                {
                    return Err(err);
                }
                Err(err) => {
                    tidb_base::log_warn!("get information schema failed", "error" => &err);
                    return Ok(None);
                }
            }
        }
        if check {
            let ok = latest_indexes
                .as_ref()
                .and_then(|m| m.get(&idx_info.id))
                .is_some_and(|latest_idx| latest_idx.state == StatePublic);
            if !ok {
                continue;
            }
        }
        let mut p = new_point_get_plan(ctx, &db_name, schema, tbl, names);
        p.index_info = Some(Arc::clone(idx_info));
        p.index_values = idx_values;
        p.index_constants = CowVec::from(idx_constant);
        p.cols_field_type = CowVec::from(cols_field_type);
        p.partition_names = tbl_name_partition_names.to_vec();
        return Ok(Some(p));
    }
    Ok(None)
}

/// `hint.HintUseIndex` & co.
const HintUseIndex: &str = "use_index";
const HintIgnoreIndex: &str = "ignore_index";
const HintForceIndex: &str = "force_index";

/// indexIsAvailableByHints checks whether this index is filtered by these specified index hints.
/// idxInfo is PK if it's nil.
// go: indexIsAvailableByHints L1
fn index_is_available_by_hints(
    current_db: &str,
    db_name: &str,
    tbl_alias: &str,
    idx_info: Option<&Arc<IndexInfo>>,
    tbl_hints: &[ast::TableOptimizerHint],
    idx_hints: &[IndexHint],
) -> Result<bool, Error> {
    // Handle *ast.TableOptimizerHint, which is from the comment style hint in the SQL.
    // In normal planner code path, it's processed by ParsePlanHints() + getPossibleAccessPaths().
    // ParsePlanHints() converts the use/force/ignore index hints in []*ast.TableOptimizerHint into *ast.IndexHint, and
    // put it into *hint.PlanHints.
    // getPossibleAccessPaths() receives the *hint.PlanHints, matches the table names, and combines the hints with the
    // USE/IGNORE/FORCE INDEX () syntax hint.
    // Here we try to remove the logic that is not needed in the fast path, and implement a faster and simpler version
    // to fit the fast path.
    let mut extra_hints: Vec<IndexHint> = Vec::new();
    for h in tbl_hints {
        let hint_type = match h.hint_name.l.as_str() {
            HintUseIndex => IndexHintType::Use,
            HintIgnoreIndex => IndexHintType::Ignore,
            HintForceIndex => IndexHintType::Force,
            _ => continue,
        };
        if h.tables.len() != 1 {
            // This should not happen. See HintIndexList in hintparser.y.
            debug_assert!(false, "expected 1 table in index hint");
            continue;
        }
        let hint_db_l = if h.tables[0].db_name.l.is_empty() {
            tidb_parser::model::CIStr::new(current_db).l
        } else {
            h.tables[0].db_name.l.clone()
        };
        // The table name matching logic from getPossibleAccessPaths()
        if h.tables[0].table_name.l == tbl_alias && (hint_db_l == db_name || hint_db_l == "*") {
            extra_hints.push(IndexHint {
                index_names: h
                    .indexes
                    .iter()
                    .map(|idx| ast::CIStr::new(idx.o.clone()))
                    .collect(),
                hint_type,
                hint_scope: IndexHintScope::ForScan,
                unported: None,
            });
        }
    }

    if idx_hints.is_empty() && extra_hints.is_empty() {
        return Ok(true);
    }
    let matches = |name: &ast::CIStr| -> bool {
        match idx_info {
            None => name.l() == "primary",
            Some(idx_info) => idx_info.name.l == name.l(),
        }
    };
    // NOTICE: it's supposed that ignore hints and use/force hints will not be applied together since the effect of
    // the former will be eliminated by the latter.
    let mut is_ignore = false;
    for hint in idx_hints.iter().chain(extra_hints.iter()) {
        if hint.hint_scope != IndexHintScope::ForScan {
            continue;
        }
        // `hint.IndexNames != nil`: the parser's list is nil for `USE INDEX ()`.
        let has_names = !hint.index_names.is_empty();
        if hint.hint_type == IndexHintType::Ignore && has_names {
            is_ignore = true;
            for name in &hint.index_names {
                if matches(name) {
                    return Ok(false);
                }
            }
        }
        if (hint.hint_type == IndexHintType::Force || hint.hint_type == IndexHintType::Use)
            && has_names
        {
            for name in &hint.index_names {
                if matches(name) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(is_ignore)
}

/// A `BasePhysicalPlan` holding Go's embedded `baseimpl.Plan` (see the module doc).
// glue: M-SELF
fn base_with_plan(plan: crate::baseimpl::Plan) -> BasePhysicalPlan {
    let mut base = BasePhysicalPlan::default();
    base.plan = plan;
    base
}

// go: newPointGetPlan L1
fn new_point_get_plan(
    ctx: &mut PlanCtx<'_>,
    db_name: &str,
    schema: Schema,
    tbl: &Arc<TableInfo>,
    names: NameSlice,
) -> PointGetPlan {
    let mut p = PointGetPlan {
        base: base_with_plan(new_base_plan(ctx, TypePointGet, 0)),
        db_name: db_name.to_owned(),
        schema,
        tbl_info: Arc::clone(tbl),
        output_names: names,
        lock_wait_time: ctx.vars.lock_wait_timeout,
        ..Default::default()
    };
    p.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 1.0,
        ..Default::default()
    })));
    ctx.vars.stmt_ctx_mut().tables = vec![TableEntry {
        db: db_name.to_owned(),
        table: tbl.name.l.clone(),
    }];
    p
}

/// checkFastPlanPrivilege checks two types of privilege:
/// 1. user meets all visitInfos requirement
/// 2. all tables can pass the check in CheckTableLock
// go: checkFastPlanPrivilege L1 [M-CTX]
fn check_fast_plan_privilege(ctx: &PlanCtx<'_>, visit_infos: &[VisitInfo]) -> Result<(), Error> {
    if let Some(pm) = ctx.privilege_manager.as_deref() {
        crate::core::optimizer::check_privilege(&ctx.vars.active_roles, pm, visit_infos)?;
    }
    let mut lock_visit_infos = Vec::with_capacity(visit_infos.len());
    for vs in visit_infos {
        // This visitInfo is only for table lock check, so we do not need to set column field.
        lock_visit_infos.push(VisitInfo {
            privilege: vs.privilege,
            db: vs.db.clone(),
            table: vs.table.clone(),
            ..Default::default()
        });
    }
    check_table_lock(&lock_visit_infos)
}

/// The schema, output names and `unfold` flags of the select fields (Go's nil schema is
/// `None`).
// go: buildSchemaFromFields L1
pub fn build_schema_from_fields(
    db_name: &CIStr,
    tbl: &TableInfo,
    tbl_name: &CIStr,
    fields: &[SelectField],
) -> Option<(Schema, NameSlice, Vec<bool>)> {
    let n = sl(&tbl.columns).len() + 1;
    let mut columns: Vec<Arc<Column>> = Vec::with_capacity(n);
    let mut names: NameSlice = NameSlice::with_capacity(n);
    let mut unfold: Vec<bool> = Vec::with_capacity(n);
    if !fields.is_empty() {
        for field in fields {
            if let Some(wild_card) = &field.wild_card {
                if !wild_card.table.o.is_empty() && wild_card.table.l() != tbl_name.l {
                    return None;
                }
                for col in sl(&tbl.columns) {
                    names.push(Arc::new(FieldName {
                        db_name: db_name.clone(),
                        orig_tbl_name: tbl.name.clone(),
                        tbl_name: tbl_name.clone(),
                        orig_col_name: col.name.clone(),
                        col_name: col.name.clone(),
                        ..Default::default()
                    }));
                    unfold.push(true);
                    columns.push(Arc::new(col_info_to_column(col, columns.len())));
                }
                continue;
            }
            if let Some((name, column)) = try_extract_row_checksum_column(field, columns.len()) {
                names.push(Arc::new(name));
                unfold.push(false);
                columns.push(Arc::new(column));
                continue;
            }
            let Some(Expr::Column(col_name_expr)) = &field.expr else {
                return None;
            };
            if !col_name_expr.table.o.is_empty() && col_name_expr.table.l() != tbl_name.l {
                return None;
            }
            let col = find_col(tbl, col_name_expr)?;
            let mut as_name = ci(&col_name_expr.name);
            let mut raw_col_name = None;
            if !field.as_name.o.is_empty() {
                as_name = ci(&field.as_name);
                raw_col_name = field.as_name_raw.clone();
            }
            names.push(Arc::new(FieldName {
                db_name: db_name.clone(),
                orig_tbl_name: tbl.name.clone(),
                tbl_name: tbl_name.clone(),
                orig_col_name: col.name.clone(),
                col_name: as_name,
                raw_col_name,
                ..Default::default()
            }));
            unfold.push(false);
            columns.push(Arc::new(col_info_to_column(&col, columns.len())));
        }
        return Some((new_schema(columns), names, unfold));
    }
    // fields len is 0 for update and delete.
    for col in sl(&tbl.columns) {
        names.push(Arc::new(FieldName {
            db_name: db_name.clone(),
            orig_tbl_name: tbl.name.clone(),
            tbl_name: tbl_name.clone(),
            orig_col_name: col.name.clone(),
            col_name: col.name.clone(),
            ..Default::default()
        }));
        unfold.push(false);
        let column = col_info_to_column(col, columns.len());
        columns.push(Arc::new(column));
    }
    Some((new_schema(columns), names, unfold))
}

// go: tryExtractRowChecksumColumn L1
fn try_extract_row_checksum_column(field: &SelectField, idx: usize) -> Option<(FieldName, Column)> {
    let Some(Expr::FuncCall(f)) = &field.expr else {
        return None;
    };
    if f.fn_name.l() != ast::funcs::TiDBRowChecksum || !f.args.is_empty() {
        return None;
    }
    let mut orig_name = ci(&f.fn_name);
    orig_name.l.push_str("()");
    orig_name.o.push_str("()");
    let mut as_name = orig_name.clone();
    let mut raw_col_name = None;
    if !field.as_name.o.is_empty() {
        as_name = ci(&field.as_name);
        raw_col_name = field.as_name_raw.clone();
    }
    let (cs, cl) = default_charset_for_type(TypeString);
    let mut ftype = new_field_type(TypeString);
    ftype.set_charset(cs);
    ftype.set_collate(cl);
    ftype.set_flen(mysql::MaxBlobWidth);
    ftype.set_decimal(0);
    let name = FieldName {
        orig_col_name: orig_name.clone(),
        col_name: as_name,
        raw_col_name,
        ..Default::default()
    };
    let column = Column {
        ret_type: Arc::new(ftype),
        id: ExtraRowChecksumID as i64,
        unique_id: ExtraRowChecksumID as i64,
        index: idx as isize,
        orig_name: orig_name.l,
        ..Default::default()
    };
    Some((name, column))
}

/// getSingleTableNameAndAlias return the ast node of queried table name and the alias string.
/// `tblName` is `nil` if there are multiple tables in the query.
/// `tblAlias` will be the real table name if there is no table alias in the query.
// go: getSingleTableNameAndAlias L1
pub fn get_single_table_name_and_alias(
    table_refs: Option<&TableRefsClause>,
) -> (Option<&ast::TableName>, CIStr) {
    let tbl_alias = CIStr::default();
    let Some(table_refs) = table_refs else {
        return (None, tbl_alias);
    };
    if table_refs.table_refs.right.is_some() {
        return (None, tbl_alias);
    }
    let Some(ResultSetNode::TableSource(tbl_src)) = &table_refs.table_refs.left else {
        return (None, tbl_alias);
    };
    let ResultSetNode::TableName(tbl_name) = &tbl_src.source else {
        return (None, tbl_alias);
    };
    let mut tbl_alias = ci(&tbl_src.as_name);
    if tbl_src.as_name.o.is_empty() {
        tbl_alias = ci(&tbl_name.name);
    }
    (Some(tbl_name), tbl_alias)
}

/// The `Datum` of a `driver.ValueExpr`: the Rust AST keeps the literal (`ast::Datum`), Go's
/// node holds the datum `SetValue` made of it (strings take the expression's collation,
/// hexadecimal and bit literals are binary literals, `TRUE` / `FALSE` are int64).
// glue: driver.ValueExpr.Datum (the Rust AST keeps the literal)
pub fn value_expr_datum(v: &ast::ValueExpr) -> Datum {
    let mut d = Datum::default();
    match &v.datum {
        ast::Datum::Null => {}
        ast::Datum::Bool(b) => d.set_int64(i64::from(*b)),
        ast::Datum::Int(i) => d.set_int64(*i),
        ast::Datum::Uint(u) => d.set_uint64(*u),
        ast::Datum::Float(f) => d.set_float64(*f),
        ast::Datum::Decimal(s) => {
            let mut dec = MyDecimal::default();
            let _ = dec.from_string(s.as_bytes());
            d.set_mysql_decimal(dec);
        }
        ast::Datum::Str(s) => d.set_string(s.as_bytes().to_vec(), v.collate),
        ast::Datum::RawBytes(b) => d.set_string(b.clone(), v.collate),
        ast::Datum::Hex(b) | ast::Datum::Bit(b) => d.set_binary_literal(BinaryLiteral(b.clone())),
    }
    d
}

/// getNameValuePairs extracts `column = constant/paramMarker` conditions from expr as name value pairs.
///
/// Go's nil pairs are `None`.
// go: getNameValuePairs L1
pub fn get_name_value_pairs(
    ctx: &PlanCtx<'_>,
    tbl: &TableInfo,
    tbl_name: &CIStr,
    mut nv_pairs: Vec<NameValuePair>,
    expr: Option<&Expr>,
) -> Result<(Option<Vec<NameValuePair>>, bool), Error> {
    let eval_ctx = ctx.eval_ctx();
    let Some(Expr::Binary(bin_op)) = expr else {
        return Ok((None, false));
    };
    let bin_op: &BinaryOperationExpr = bin_op;
    match bin_op.op {
        Op::LogicAnd => {
            let (pairs, is_table_dual) =
                get_name_value_pairs(ctx, tbl, tbl_name, nv_pairs, Some(&bin_op.l))?;
            let Some(pairs) = pairs.filter(|_| !is_table_dual) else {
                return Ok((None, is_table_dual));
            };
            let (pairs, is_table_dual) =
                get_name_value_pairs(ctx, tbl, tbl_name, pairs, Some(&bin_op.r))?;
            let Some(pairs) = pairs.filter(|_| !is_table_dual) else {
                return Ok((None, is_table_dual));
            };
            Ok((Some(pairs), is_table_dual))
        }
        Op::EQ => {
            // Views' columns have no FieldType.
            if tbl.is_view() {
                return Ok((None, false));
            }
            let mut d: Datum;
            let con: Option<Arc<Constant>>;
            let col_name: &ColumnName;
            let operand = if let Expr::Column(c) = &bin_op.l {
                col_name = c;
                name_value_operand(ctx, &bin_op.r)?
            } else if let Expr::Column(c) = &bin_op.r {
                col_name = c;
                name_value_operand(ctx, &bin_op.l)?
            } else {
                return Ok((None, false));
            };
            match operand {
                Some((v, c)) => {
                    d = v;
                    con = c;
                }
                None => return Ok((None, false)),
            }
            if d.is_null() {
                return Ok((None, false));
            }
            if !col_name.table.o.is_empty() && col_name.table.l() != tbl_name.l {
                return Ok((None, false));
            }
            // tbl.Cols(): every column is public here (tryPointGetPlan returned otherwise).
            let Some(col) = find_column_info(sl(&tbl.columns), &col_name.name.l()) else {
                // Partition table can't use `_tidb_rowid` to generate PointGet Plan.
                if tbl.get_partition_info().is_some() && col_name.name.l() == ExtraHandleName.l {
                    return Ok((None, false));
                }
                nv_pairs.push(NameValuePair {
                    col_name: col_name.name.l(),
                    col_field_type: Some(Arc::new(new_field_type(TypeLonglong))),
                    value: d,
                    con,
                });
                return Ok((Some(nv_pairs), false));
            };

            // As in buildFromBinOp in util/ranger, when we build key from the expression to do range scan or point get on
            // a string column, we should set the collation of the string datum to collation of the column.
            if col.field_type.eval_type() == ETString
                && (d.kind() == KindString || d.kind() == KindBinaryLiteral)
            {
                let s = d.get_string().to_vec();
                d.set_string(s, col.field_type.get_collate());
            }

            if !check_can_convert_in_point_get(col, &d) {
                return Ok((None, false));
            }
            let col_ft = Arc::new(col.field_type.clone());
            if col.get_type() == TypeString && col.get_collate() == CollationBin {
                // This type we needn't to pad `\0` in here.
                nv_pairs.push(NameValuePair {
                    col_name: col_name.name.l(),
                    col_field_type: Some(col_ft),
                    value: d,
                    con,
                });
                return Ok((Some(nv_pairs), false));
            }
            let tc = eval_ctx.type_ctx();
            let (d_val, err) = d.convert_to(&tc, &col.field_type);
            if let Err(err) = err {
                if terr::ErrOverflow.equal(&err) {
                    nv_pairs.push(NameValuePair {
                        col_name: col_name.name.l(),
                        col_field_type: Some(col_ft),
                        value: d,
                        con,
                    });
                    return Ok((Some(nv_pairs), true));
                }
                // Some scenarios cast to int with error, but we may use this value in point get.
                if !terr::ErrTruncatedWrongVal.equal(&err) {
                    return Ok((None, false));
                }
            }
            // The converted result must be same as original datum.
            let (cmp, err) = d_val.compare(&tc, &d, collate::get_collator(col.get_collate()));
            if err.is_err() || cmp != 0 {
                return Ok((None, false));
            }
            nv_pairs.push(NameValuePair {
                col_name: col_name.name.l(),
                col_field_type: Some(col_ft),
                value: d_val,
                con,
            });
            Ok((Some(nv_pairs), false))
        }
        _ => Ok((None, false)),
    }
}

/// A `column = constant` condition's value and, for a parameter marker, its constant.
type NameValueOperand = (Datum, Option<Arc<Constant>>);

/// The constant side of a `column = constant/paramMarker` condition in `getNameValuePairs`:
/// a literal's datum, or a parameter marker's constant (`expression.ParamMarkerExpression`)
/// and its value (`con.Eval`). Any other expression is Go's zero datum (NULL, so no pair).
/// `None` is Go's `return nil, false` when building or evaluating the marker fails; a
/// boundary error is returned as it is (never a silent "no point get").
// go-part: getNameValuePairs (the switch on binOp.R / binOp.L)
fn name_value_operand(ctx: &PlanCtx<'_>, e: &Expr) -> Result<Option<NameValueOperand>, Error> {
    match e {
        Expr::Value(x) => Ok(Some((value_expr_datum(x), None))),
        Expr::ParamMarker(x) => {
            let con = match param_marker_expression(&*ctx.expr_ctx, x.order(), false) {
                Ok(con) => con,
                Err(err) if blocked_by(&err).is_some() => return Err(err),
                Err(_) => return Ok(None),
            };
            let eval_ctx = ctx.eval_ctx();
            match con.eval(&*eval_ctx, &EvalState::new(), Row::default()) {
                Ok(d) => Ok(Some((d, Some(Arc::new(con))))),
                Err(err) if blocked_by(&err).is_some() => Err(err),
                Err(_) => Ok(None),
            }
        }
        _ => Ok(Some((Datum::default(), None))),
    }
}

/// The value of `col = d` for a batch point get (Go's nil is `None`).
// go: getPointGetValue L1
pub fn get_point_get_value(
    stmt_ctx: &StatementContext,
    col: &ColumnInfo,
    d: &mut Datum,
) -> Option<Datum> {
    if !check_can_convert_in_point_get(col, d) {
        return None;
    }
    // As in buildFromBinOp in util/ranger, when we build key from the expression to do range scan or point get on
    // a string column, we should set the collation of the string datum to collation of the column.
    if col.field_type.eval_type() == ETString
        && (d.kind() == KindString || d.kind() == KindBinaryLiteral)
    {
        let s = d.get_string().to_vec();
        d.set_string(s, col.field_type.get_collate());
    }
    let tc = stmt_ctx.type_ctx();
    let (d_val, err) = d.convert_to(&tc, &col.field_type);
    if err.is_err() {
        return None;
    }
    // The converted result must be same as original datum.
    let (cmp, err) = d_val.compare(&tc, d, collate::get_collator(col.get_collate()));
    if err.is_err() || cmp != 0 {
        return None;
    }
    Some(d_val)
}

// go: checkCanConvertInPointGet L1
fn check_can_convert_in_point_get(col: &ColumnInfo, d: &Datum) -> bool {
    let kind = d.kind();
    if col.field_type.eval_type() == ETString {
        match kind {
            KindInt64 | KindUint64 | KindFloat32 | KindFloat64 | KindMysqlDecimal => {
                // column type is String and constant type is numeric
                return false;
            }
            _ => {}
        }
    }
    if col.field_type.get_type() == TypeBit && kind == KindString {
        // column type is Bit and constant type is string
        return false;
    }
    true
}

/// The handle pair and its field type (Go's zero pair and nil type when there is none).
// go: findPKHandle L1
fn find_pk_handle(
    tbl_info: &TableInfo,
    pairs: &[NameValuePair],
) -> (NameValuePair, Option<Arc<FieldType>>) {
    if !tbl_info.pk_is_handle {
        let row_id_idx = find_in_pairs("_tidb_rowid", pairs);
        if row_id_idx != -1 {
            return (
                pairs[row_id_idx as usize].clone(),
                Some(Arc::new(new_field_type(TypeLonglong))),
            );
        }
        return (NameValuePair::default(), None);
    }
    for col in sl(&tbl_info.columns) {
        if has_pri_key_flag(col.get_flag()) {
            let i = find_in_pairs(&col.name.l, pairs);
            if i == -1 {
                return (NameValuePair::default(), None);
            }
            return (
                pairs[i as usize].clone(),
                Some(Arc::new(col.field_type.clone())),
            );
        }
    }
    (NameValuePair::default(), None)
}

/// The index values, their constants and field types (Go's nil slices are `None`).
#[allow(clippy::type_complexity)]
// go: getIndexValues L1
fn get_index_values(
    idx_info: &IndexInfo,
    pairs: &[NameValuePair],
) -> Option<(Vec<Datum>, Vec<Option<Arc<Constant>>>, Vec<Arc<FieldType>>)> {
    let mut idx_values = Vec::with_capacity(4);
    let mut idx_constants = Vec::with_capacity(4);
    let mut cols_field_type = Vec::with_capacity(4);
    let idx_columns = sl(&idx_info.columns);
    if idx_columns.len() != pairs.len() {
        return None;
    }
    if idx_info.has_prefix_index() {
        return None;
    }
    for idx_col in idx_columns {
        let i = find_in_pairs(&idx_col.name.l, pairs);
        if i == -1 {
            return None;
        }
        let pair = &pairs[i as usize];
        idx_values.push(pair.value.clone());
        idx_constants.push(pair.con.clone());
        cols_field_type.push(Arc::clone(
            pair.col_field_type
                .as_ref()
                .expect("a pair has a field type"),
        ));
    }
    if !idx_values.is_empty() {
        return Some((idx_values, idx_constants, cols_field_type));
    }
    None
}

// go: findInPairs L1
fn find_in_pairs(col_name: &str, pairs: &[NameValuePair]) -> isize {
    for (i, pair) in pairs.iter().enumerate() {
        if pair.col_name == col_name {
            return i as isize;
        }
    }
    -1
}

/// `subQueryChecker` / `isExprHasSubQuery`: whether an expression of a point UPDATE / DELETE
/// has a subquery. Only the write path calls them (`tryUpdatePointPlan`,
/// `checkIfAssignmentListHasSubQuery`); the Rust AST has no visitor yet.
// glue: stub of subQueryChecker.Enter, blocked-by:X (point UPDATE / DELETE)
// glue: stub of subQueryChecker.Leave, blocked-by:X (point UPDATE / DELETE)
// glue: stub of isExprHasSubQuery, blocked-by:X (point UPDATE / DELETE)
pub fn is_expr_has_sub_query(expr: &Expr) -> Result<bool, Error> {
    let _ = expr;
    Err(blocked(
        "X",
        "the subquery check of a point UPDATE / DELETE",
    ))
}

// go: findCol L1
fn find_col(tbl: &TableInfo, col_name: &ColumnName) -> Option<Arc<ColumnInfo>> {
    if col_name.name.l() == ExtraHandleName.l && !tbl.pk_is_handle {
        let mut col_info = new_extra_handle_col_info();
        col_info.offset = sl(&tbl.columns).len() as isize - 1;
        return Some(Arc::new(col_info));
    }
    for col in sl(&tbl.columns) {
        if col.name.l == col_name.name.l() {
            return Some(Arc::clone(col));
        }
    }
    None
}

/// `colInfoToColumn`: `UniqueID` is the column's offset (the fast plan allocates no column
/// IDs; `TryFastPlan` reset `PlanColumnID`), `RetType` a copy of the column's type.
// go: colInfoToColumn L1
pub fn col_info_to_column(col: &ColumnInfo, idx: usize) -> Column {
    Column {
        ret_type: Arc::new(col.field_type.clone()),
        id: col.id,
        unique_id: col.offset as i64,
        index: idx as isize,
        orig_name: col.name.l.clone(),
        ..Default::default()
    }
}

/// The handle columns of a point UPDATE / DELETE (`fields len is 0`): the int handle, the
/// clustered index, or `_tidb_rowid` appended to the schema and the output names.
// go: buildHandleCols L1
pub fn build_handle_cols(
    db_name: &str,
    tbl: &Arc<TableInfo>,
    pointget: &mut PointGetPlan,
) -> HandleCols {
    // fields len is 0 for update and delete.
    if tbl.pk_is_handle {
        for (i, col) in sl(&tbl.columns).iter().enumerate() {
            if has_pri_key_flag(col.get_flag()) {
                return new_int_handle_cols(Arc::clone(&pointget.schema.columns[i]));
            }
        }
    }

    if tbl.is_common_handle {
        let pk_idx = tidb_infoschema::tables::find_primary_index(tbl)
            .cloned()
            .expect("a clustered table has a primary index");
        return HandleCols::Common(new_common_handle_cols(
            Arc::clone(tbl),
            pk_idx,
            &pointget.schema.columns,
        ));
    }

    let handle_col = Arc::new(col_info_to_column(
        &new_extra_handle_col_info(),
        pointget.schema.len(),
    ));
    pointget.schema.append([Arc::clone(&handle_col)]);
    let mut new_output_names = tidb_types::field_name::shallow(&pointget.output_names);
    let mut table_alias_name = tbl.name.clone();
    if !pointget.schema.is_empty() {
        table_alias_name = pointget.output_names[0].tbl_name.clone();
    }
    new_output_names.push(Arc::new(FieldName {
        db_name: CIStr::new(db_name),
        tbl_name: table_alias_name,
        orig_tbl_name: tbl.name.clone(),
        col_name: ExtraHandleName.clone(),
        ..Default::default()
    }));
    pointget.output_names = new_output_names;
    new_int_handle_cols(handle_col)
}

/// The partition column of a hash / key partitioned table for the batch point get.
// go: getHashOrKeyPartitionColumnName L1
pub fn get_hash_or_key_partition_column_name(
    ctx: &PlanCtx<'_>,
    tbl: &TableInfo,
) -> Result<Option<CIStr>, Error> {
    let Some(pi) = tbl.get_partition_info() else {
        return Ok(None);
    };
    if pi.type_ != PartitionTypeHash && pi.type_ != PartitionTypeKey {
        return Ok(None);
    }
    let Some(is) = ctx.domain_info_schema.as_deref() else {
        return Ok(None);
    };
    let Some(full_tbl) = is.full_table_by_id(tbl.id)? else {
        return Ok(None);
    };
    let Some(pt) = full_tbl.get_partitioned_table() else {
        return Ok(None);
    };
    let part_expr = pt.partition_expr()?;
    if pi.type_ == PartitionTypeKey {
        // used to judge whether the key partition contains only one field
        let cols = sl(&pi.columns);
        if cols.len() != 1 {
            return Ok(None);
        }
        return Ok(Some(cols[0].clone()));
    }
    let Some(pe) = part_expr else {
        return Ok(None);
    };
    let Some(orig) = &pe.orig_expr else {
        return Ok(None);
    };
    if let Expr::Column(col_name) = orig.as_ref() {
        return Ok(Some(CIStr::new(&col_name.name.o)));
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
