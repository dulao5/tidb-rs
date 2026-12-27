//! go-file: pkg/planner/core/common_plans.go
//!
//! Common non-relational plans (`Simple`, `Execute`, `Explain`) and the point-get autocommit
//! helpers of `pkg/planner/core/common_plans.go` (block D10.1).

#![allow(non_upper_case_globals)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::json::{append_string, append_string_opts, encode_float};
use tidb_base::gostd::strconv::format_float;
use tidb_base::kv;
use tidb_base::mysql::{MaxBlobWidth, TypeString};
use tidb_base::texttree::pretty_identifier;
use tidb_chunk::Row;
use tidb_execdetails::execdetails::{
    BasicRuntimeStats, CopRuntimeStats, RootRuntimeStats, RuntimeStatsColl,
};
use tidb_expression::{ExprRef, Schema, new_schema};
use tidb_infoschema::tables::find_primary_index;
use tidb_memory::tracker::Tracker;
use tidb_model::TableCacheStatusDisable;
use tidb_observe::plancodec::codec::compress;
use tidb_observe::tipb_explain::marshal_explain_data;
use tidb_parser::ast::{
    self, BeginStmt, CommitStmt, DropQueryWatchStmt, KillStmt, RollbackStmt, SetResourceGroupStmt,
    SetRoleStmt, SetRoleStmtType, SetSessionStatesStmt, UseStmt,
};
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::{SessionVars, SharedGlobalVarAccessor};
use tidb_sessionctx::variable::session_fields::SessionVarsFields;
use tidb_types::explain_format::{
    ExplainFormatBinary, ExplainFormatBrief, ExplainFormatCostTrace, ExplainFormatDOT,
    ExplainFormatHint, ExplainFormatPlanCache, ExplainFormatROW, ExplainFormatTiDBJSON,
    ExplainFormatTraditional, ExplainFormatTrueCardCost, ExplainFormatVerbose,
};
use tidb_types::field_name::NameSlice;

use crate::PhysicalPlanRef;
use crate::base::{AccessObject, PhysicalKind, PhysicalPlan};
use crate::core::explain::{index_scan_operator_info, table_scan_operator_info};
use crate::core::flat_plan::{FlatOperator, FlatPhysicalPlan, FlatPlanTree, OperatorLabel};
use crate::core::physical_plans::{
    BatchCop, Cop, MPP, PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader,
    PhysicalIndexScan, PhysicalProjection, PhysicalShuffle, PhysicalShuffleReceiverStub,
    PhysicalTableReader, PhysicalTableScan,
};
use crate::core::plan_cache_utils::PlanCacheStmtRef;
use crate::core::plan_cost_ver2::{defaultVer2Factors, get_plan_cost, get_plan_cost_impl};
use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use crate::core::resolve::ContextRef;
use crate::physicalop::BasePhysicalPlan;
use crate::planctx::PlanCtx;
use crate::property::RootTaskType;
use crate::util::costusage::{CostFlagRecalculate, CostFlagTrace, CostFlagUseTrueCardinality};
use crate::util::optimizetrace::new_default_plan_cost_option;

/// Cost model version 2 constant (Go `modelVer2 = 2`).
const MODEL_VER2: i64 = 2;

/// Lowered fields of `ast.KillStmt` carried by [`Simple`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleKillStmt {
    pub query: bool,
    pub connection_id: u64,
    pub tidb_extension: bool,
    /// `Some(lower_name)` when a function expression (`CONNECTION_ID()`, etc.) was supplied.
    pub expr_func_name: Option<String>,
    /// True when the `KILL` expression was not a zero-arg function call.
    pub expr_invalid: bool,
}

/// Lowered fields of `ast.BeginStmt` carried by [`Simple`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleBeginStmt {
    pub mode: &'static str,
    pub causal_consistency_only: bool,
    pub read_only: bool,
    pub has_as_of: bool,
}

/// Lowered fields of `ast.CommitStmt` carried by [`Simple`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleCommitStmt {
    pub completion_type: ast::CompletionType,
}

/// Lowered fields of `ast.RollbackStmt` carried by [`Simple`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleRollbackStmt {
    pub completion_type: ast::CompletionType,
    pub savepoint_name: String,
}

/// Lowered fields of `ast.UseStmt` carried by [`Simple`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleUseStmt {
    pub db_name: String,
}

/// Lowered fields of `ast.SetRoleStmt` carried by [`Simple`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleSetRoleStmt {
    pub set_role_opt: SetRoleStmtType,
    pub role_list: Vec<tidb_parser::auth::RoleIdentity>,
}

/// Statements handled directly by `SimpleExec`.
#[derive(Clone, Debug)]
pub enum SimpleStmt {
    Kill(SimpleKillStmt),
    SetSessionStates(String),
    SetResourceGroup(tidb_parser::model::CIStr),
    DropQueryWatch(i64),
    Begin(SimpleBeginStmt),
    Commit(SimpleCommitStmt),
    Rollback(SimpleRollbackStmt),
    Use(SimpleUseStmt),
    SetRole(SimpleSetRoleStmt),
}

/// `plannercore.Simple`: non-relational utility statement plan (`KILL`, `SET SESSION_STATES`,
/// `BEGIN`, `COMMIT`, `ROLLBACK`, `USE`, `SET ROLE`, etc.; `SET`/ACL remain on their paths).
#[derive(Clone)]
pub struct Simple {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub stmt: SimpleStmt,
    pub stale_txn_start_ts: u64,
    pub is_from_remote: bool,
    pub is_refreshed: bool,
    pub resolve_ctx: Option<ContextRef>,
}

/// The embedded base of the plans Go builds with a struct literal (`&Simple{...}`, `&Set{}`,
/// `&ShowDDL{}`, ...), without `Init`: no operator type and ID 0. `flattenSingle` skips them, so
/// they have no row in `EXPLAIN FOR CONNECTION` and no encoded plan.
// glue: Go's zero value of the embedded baseSchemaProducer
pub(crate) fn uninitialized_base_plan() -> BasePhysicalPlan {
    BasePhysicalPlan::default()
}

impl Simple {
    /// Constructs a [`Simple`] plan from an already-lowered [`SimpleStmt`].
    // glue: constructor of plannercore.Simple
    pub fn from_stmt(
        stmt: SimpleStmt,
        stale_txn_start_ts: u64,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Simple {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            stmt,
            stale_txn_start_ts,
            is_from_remote: false,
            is_refreshed: false,
            resolve_ctx,
        }
    }

    /// Constructs a [`Simple`] plan from an `ast::KillStmt`.
    // glue: constructor of plannercore.Simple for KillStmt
    pub fn from_kill(raw: &KillStmt) -> Simple {
        let (expr_func_name, expr_invalid) = match &raw.expr {
            None => (None, false),
            Some(ast::Expr::FuncCall(fc)) => (Some(fc.fn_name.l()), false),
            Some(_) => (None, true),
        };
        Self::from_stmt(
            SimpleStmt::Kill(SimpleKillStmt {
                query: raw.query,
                connection_id: raw.connection_id,
                tidb_extension: raw.tidb_extension,
                expr_func_name,
                expr_invalid,
            }),
            0,
            None,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::BeginStmt`.
    // glue: constructor of plannercore.Simple for BeginStmt
    pub fn from_begin(
        raw: &BeginStmt,
        stale_txn_start_ts: u64,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Self::from_stmt(
            SimpleStmt::Begin(SimpleBeginStmt {
                mode: raw.mode,
                causal_consistency_only: raw.causal_consistency_only,
                read_only: raw.read_only,
                has_as_of: raw.as_of.is_some(),
            }),
            stale_txn_start_ts,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::CommitStmt`.
    // glue: constructor of plannercore.Simple for CommitStmt
    pub fn from_commit(raw: &CommitStmt, resolve_ctx: Option<ContextRef>) -> Simple {
        Self::from_stmt(
            SimpleStmt::Commit(SimpleCommitStmt {
                completion_type: raw.completion_type,
            }),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::RollbackStmt`.
    // glue: constructor of plannercore.Simple for RollbackStmt
    pub fn from_rollback(raw: &RollbackStmt, resolve_ctx: Option<ContextRef>) -> Simple {
        Self::from_stmt(
            SimpleStmt::Rollback(SimpleRollbackStmt {
                completion_type: raw.completion_type,
                savepoint_name: raw.savepoint_name.clone(),
            }),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::UseStmt`.
    // glue: constructor of plannercore.Simple for UseStmt
    pub fn from_use(raw: &UseStmt, resolve_ctx: Option<ContextRef>) -> Simple {
        Self::from_stmt(
            SimpleStmt::Use(SimpleUseStmt {
                db_name: raw.db_name.clone(),
            }),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::SetRoleStmt`.
    // glue: constructor of plannercore.Simple for SetRoleStmt
    pub fn from_set_role(raw: &SetRoleStmt, resolve_ctx: Option<ContextRef>) -> Simple {
        Self::from_stmt(
            SimpleStmt::SetRole(SimpleSetRoleStmt {
                set_role_opt: raw.set_role_opt,
                role_list: raw.role_list.clone(),
            }),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::SetSessionStatesStmt`.
    // glue: Go PlanBuilder.buildSimple / Simple constructor for SET SESSION_STATES
    pub fn from_set_session_states(raw: &SetSessionStatesStmt) -> Simple {
        Simple {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            stmt: SimpleStmt::SetSessionStates(raw.session_states.clone()),
            stale_txn_start_ts: 0,
            is_from_remote: false,
            is_refreshed: false,
            resolve_ctx: None,
        }
    }

    /// Constructs a [`Simple`] plan from an `ast::SetResourceGroupStmt`.
    // glue: constructor of plannercore.Simple for SetResourceGroupStmt
    pub fn from_set_resource_group(
        raw: &SetResourceGroupStmt,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Self::from_stmt(
            SimpleStmt::SetResourceGroup(tidb_parser::model::CIStr::new(&raw.name.o)),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::DropQueryWatchStmt` (D15.2 Option 1B).
    // glue: constructor of plannercore.Simple for DropQueryWatchStmt
    pub fn from_drop_query_watch(
        raw: &DropQueryWatchStmt,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Self::from_stmt(SimpleStmt::DropQueryWatch(raw.int_value), 0, resolve_ctx)
    }
}

impl PhysicalPlan for Simple {
    crate::physical_plan_boilerplate!(Simple);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }

    /// MemoryUsage return the memory usage of Simple
    // go: Simple.MemoryUsage L1
    fn memory_usage(&self) -> i64 {
        const SIZE_OF_POINTER: i64 = 8;
        const SIZE_OF_SLICE: i64 = 24;
        const SIZE_OF_INTERFACE: i64 = 16;
        const SIZE_OF_BOOL: i64 = 1;
        const SIZE_OF_UINT64: i64 = 8;
        let mut base_schema_producer = SIZE_OF_POINTER
            + SIZE_OF_SLICE
            + self.output_names.capacity() as i64 * SIZE_OF_POINTER
            + self.base.plan.memory_usage()
            + self.schema.memory_usage();
        for name in &self.output_names {
            base_schema_producer += name.memory_usage();
        }
        base_schema_producer + SIZE_OF_INTERFACE + SIZE_OF_BOOL + SIZE_OF_UINT64
    }
}

/// PhysicalSimpleWrapper is a wrapper of `Simple` to implement physical plan interface.
///
/// Used for simple statements executing in coprocessor (`pkg/planner/core/common_plans.go:361`).
#[derive(Clone)]
pub struct PhysicalSimpleWrapper {
    pub base: BasePhysicalPlan,
    pub inner: Simple,
}

impl PhysicalSimpleWrapper {
    /// MemoryUsage return the memory usage of PhysicalSimpleWrapper
    // go: PhysicalSimpleWrapper.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        self.base.memory_usage() + self.inner.memory_usage()
    }
}

/// Set represents a plan for set stmt (`pkg/planner/core/common_plans.go:255`).
#[derive(Clone)]
pub struct Set {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub var_assigns: Vec<tidb_expression::VarAssignment>,
}

impl Set {
    /// Constructs an empty [`Set`] plan.
    // glue: constructor of plannercore.Set
    pub fn new(var_assigns: Vec<tidb_expression::VarAssignment>) -> Set {
        Set {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            var_assigns,
        }
    }
}

impl PhysicalPlan for Set {
    crate::physical_plan_boilerplate!(Set);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// Prepare represents prepare plan (`pkg/planner/core/common_plans.go:214`).
#[derive(Clone)]
pub struct Prepare {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub name: String,
    pub sql_text: String,
}

impl Prepare {
    /// Constructs a [`Prepare`] plan.
    // glue: constructor of plannercore.Prepare
    pub fn new(name: String, sql_text: String) -> Prepare {
        Prepare {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            name,
            sql_text,
        }
    }
}

impl PhysicalPlan for Prepare {
    crate::physical_plan_boilerplate!(Prepare);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// Deallocate represents deallocate plan (`pkg/planner/core/common_plans.go:248`).
#[derive(Clone)]
pub struct Deallocate {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub name: String,
}

impl Deallocate {
    /// Constructs a [`Deallocate`] plan.
    // glue: constructor of plannercore.Deallocate
    pub fn new(name: String) -> Deallocate {
        Deallocate {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            name,
        }
    }
}

impl PhysicalPlan for Deallocate {
    crate::physical_plan_boilerplate!(Deallocate);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// Lowered index key part for session-local hypothetical index creation (`CREATE INDEX ... TYPE HYPO`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HypoIndexPartSpec {
    pub col_name: Option<String>,
    pub length: i64,
    pub has_expr: bool,
}

/// Lowered index options for session-local hypothetical index creation (`CREATE INDEX ... TYPE HYPO`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HypoIndexOptionSpec {
    pub tp: tidb_parser::model::IndexType,
    pub comment: String,
    pub visibility: tidb_parser::ast::IndexVisibility,
    pub global: bool,
    pub has_condition: bool,
}

/// Lowered fields of `ast.CreateIndexStmt` (`TYPE HYPO`) carried by [`DDL`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateHypoIndexSpec {
    pub schema: tidb_parser::model::CIStr,
    pub table: tidb_parser::model::CIStr,
    pub index_name: tidb_parser::model::CIStr,
    pub key_type: tidb_parser::ast::IndexKeyType,
    pub if_not_exists: bool,
    pub parts: Vec<HypoIndexPartSpec>,
    pub option: HypoIndexOptionSpec,
}

/// Lowered fields of `ast.DropIndexStmt` (`IsHypo = true`) carried by [`DDL`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropHypoIndexSpec {
    pub schema: tidb_parser::model::CIStr,
    pub table: tidb_parser::model::CIStr,
    pub index_name: tidb_parser::model::CIStr,
    pub if_exists: bool,
}

/// Session-only DDL statements handled by `DDLExec`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DDLStmt {
    CreateHypoIndex(CreateHypoIndexSpec),
    DropHypoIndex(DropHypoIndexSpec),
}

/// `plannercore.DDL`: DDL statement plan (`pkg/planner/core/common_plans.go:228`;
/// carries session-only hypothetical index DDL, cluster DDL stays out of scope).
#[derive(Clone)]
pub struct DDL {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub stmt: DDLStmt,
}

impl DDL {
    /// Constructs a [`DDL`] plan for `CREATE [UNIQUE] INDEX ... TYPE HYPO`.
    // glue: constructor of plannercore.DDL for CreateIndexStmt (TYPE HYPO)
    pub fn from_create_hypo_index(raw: &tidb_parser::ast::CreateIndexStmt) -> DDL {
        let parts = raw
            .index_part_specifications
            .iter()
            .map(|p| HypoIndexPartSpec {
                col_name: p.column.as_ref().map(|c| c.name.o.clone()),
                length: p.length,
                has_expr: p.expr.is_some(),
            })
            .collect();
        let option = raw
            .index_option
            .as_ref()
            .map_or_else(HypoIndexOptionSpec::default, |opt| HypoIndexOptionSpec {
                tp: opt.tp,
                comment: opt.comment.clone(),
                visibility: opt.visibility,
                global: opt.global,
                has_condition: opt.condition.is_some(),
            });
        DDL {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            stmt: DDLStmt::CreateHypoIndex(CreateHypoIndexSpec {
                schema: tidb_parser::model::CIStr::new(&raw.table.schema.o),
                table: tidb_parser::model::CIStr::new(&raw.table.name.o),
                index_name: tidb_parser::model::CIStr::new(&raw.index_name),
                key_type: raw.key_type,
                if_not_exists: raw.if_not_exists,
                parts,
                option,
            }),
        }
    }

    /// Constructs a [`DDL`] plan for `DROP HYPO INDEX`.
    // glue: constructor of plannercore.DDL for DropIndexStmt (IsHypo)
    pub fn from_drop_hypo_index(raw: &tidb_parser::ast::DropIndexStmt) -> DDL {
        DDL {
            base: uninitialized_base_plan(),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            stmt: DDLStmt::DropHypoIndex(DropHypoIndexSpec {
                schema: tidb_parser::model::CIStr::new(&raw.table.schema.o),
                table: tidb_parser::model::CIStr::new(&raw.table.name.o),
                index_name: tidb_parser::model::CIStr::new(&raw.index_name),
                if_exists: raw.if_exists,
            }),
        }
    }
}

impl PhysicalPlan for DDL {
    crate::physical_plan_boilerplate!(DDL);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ShowNextRowID is for showing the next global row ID (`pkg/planner/core/common_plans.go:81`).
#[derive(Clone)]
pub struct ShowNextRowID {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub table_schema: tidb_parser::model::CIStr,
    pub table_name: tidb_parser::model::CIStr,
}

impl PhysicalPlan for ShowNextRowID {
    crate::physical_plan_boilerplate!(ShowNextRowID);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// Trace represents a `TRACE` / `TRACE PLAN` plan (`pkg/planner/core/common_plans.go` / `trace.go`).
#[derive(Clone)]
pub struct Trace {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    /// Inner statement AST moved from `TraceStmt.stmt` during `build_trace` (wrapped in
    /// `Arc<parking_lot::Mutex<Option<Stmt>>>` so `Trace` implements `Clone` without cloning `Stmt`).
    pub stmt_node: Arc<parking_lot::Mutex<Option<tidb_parser::ast::Stmt>>>,
    pub resolve_ctx: Option<ContextRef>,
    pub format: String,
    pub optimizer_trace: bool,
    pub optimizer_trace_target: String,
    /// Byte offset where the inner traceable statement starts in the raw SQL text (D14.3).
    pub inner_start_offset: usize,
    /// Collected runtime `TRACE` spans populated by `Session::run_stmt` before `build_trace`
    /// constructs `TraceExec` (N2: `TraceExec` runs without a `&mut Session`, D14.3).
    pub runtime_trace:
        Arc<parking_lot::Mutex<Option<Vec<tidb_execdetails::tracing::util::RawSpan>>>>,
}

impl PhysicalPlan for Trace {
    crate::physical_plan_boilerplate!(Trace);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ShowDDL is for showing DDL information (`pkg/planner/core/common_plans.go:88`).
#[derive(Clone)]
pub struct ShowDDL {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
}

impl PhysicalPlan for ShowDDL {
    crate::physical_plan_boilerplate!(ShowDDL);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ShowDDLJobQueries is for showing DDL job queries (`pkg/planner/core/common_plans.go:93`).
#[derive(Clone)]
pub struct ShowDDLJobQueries {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub job_ids: Vec<i64>,
}

impl PhysicalPlan for ShowDDLJobQueries {
    crate::physical_plan_boilerplate!(ShowDDLJobQueries);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ShowDDLJobQueriesWithRange is for showing DDL job queries with offset/limit
/// (`pkg/planner/core/common_plans.go:100`).
#[derive(Clone)]
pub struct ShowDDLJobQueriesWithRange {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub limit: u64,
    pub offset: u64,
}

impl PhysicalPlan for ShowDDLJobQueriesWithRange {
    crate::physical_plan_boilerplate!(ShowDDLJobQueriesWithRange);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// `SQLBindOpType` represents the SQL bind operation type (`pkg/planner/core/common_plans.go`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SQLBindOpType {
    OpSQLBindCreate,
    OpSQLBindDrop,
    OpSQLBindDropByDigest,
    OpFlushBindings,
    OpCaptureBindings,
    OpEvolveBindings,
    OpReloadBindings,
    OpSetBindingStatus,
    OpSetBindingStatusByDigest,
}

/// One binding operation detail inside [`SQLBindPlan`] (`pkg/planner/core/common_plans.go`).
#[derive(Clone, Debug, Default)]
pub struct SQLBindOpDetail {
    pub normd_orig_sql: String,
    pub bind_sql: String,
    pub db: String,
    pub charset: String,
    pub collation: String,
    pub source: String,
    pub sql_digest: String,
    pub plan_digest: String,
    pub new_status: String,
}

/// `SQLBindPlan` represents a plan for SQL binding admin/DDL statements (`pkg/planner/core/common_plans.go`).
#[derive(Clone)]
pub struct SQLBindPlan {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub sql_bind_op: SQLBindOpType,
    pub is_global: bool,
    pub details: Vec<SQLBindOpDetail>,
}

impl PhysicalPlan for SQLBindPlan {
    crate::physical_plan_boilerplate!(SQLBindPlan);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// AdminShowBDRRole is for showing the cluster BDR role (`pkg/planner/core/common_plans.go`).
#[derive(Clone)]
pub struct AdminShowBDRRole {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
}

impl PhysicalPlan for AdminShowBDRRole {
    crate::physical_plan_boilerplate!(AdminShowBDRRole);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ReloadExprPushdownBlacklist reloads the data from expr_pushdown_blacklist table
/// (`pkg/planner/core/common_plans.go`).
#[derive(Clone)]
pub struct ReloadExprPushdownBlacklist {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
}

impl PhysicalPlan for ReloadExprPushdownBlacklist {
    crate::physical_plan_boilerplate!(ReloadExprPushdownBlacklist);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ReloadOptRuleBlacklist reloads the data from opt_rule_blacklist table
/// (`pkg/planner/core/common_plans.go`).
#[derive(Clone)]
pub struct ReloadOptRuleBlacklist {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
}

impl PhysicalPlan for ReloadOptRuleBlacklist {
    crate::physical_plan_boilerplate!(ReloadOptRuleBlacklist);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// ShowSlow is for showing the slow queries (`pkg/planner/core/common_plans.go:59`).
#[derive(Clone)]
pub struct ShowSlow {
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,
    pub show_slow: tidb_parser::ast::ShowSlow,
}

impl PhysicalPlan for ShowSlow {
    crate::physical_plan_boilerplate!(ShowSlow);

    // glue: baseimpl.Plan.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: accessor for schema mutation
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseimpl.Plan.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseimpl.Plan.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// Execute represents prepare plan (`pkg/planner/core/common_plans.go:222`).
///
/// - `params`: Go's `[]expression.Expression` of the arguments (`Constant` for binary
///   protocol `COM_STMT_EXECUTE`, `ScalarFunction(GetVar)` for text protocol `EXECUTE ... USING`).
/// - `stmt_text`: the prepared statement's SQL text (Go `executePlan.Stmt.Text()`), copied into
///   `QueryString` by `inherit_context_from_execute_stmt`.
/// - `prep_stmt`: the `PlanCacheStmt` holding the prepared AST.
pub struct Execute {
    pub name: String,
    pub params: Vec<ExprRef>,
    pub prep_stmt: PlanCacheStmtRef,
    pub plan: Option<PhysicalPlanRef>,
    pub output_names: NameSlice,
    pub stmt_text: String,
}

/// Returns whether `expr` is a `GetVar` call whose user variable currently holds a
/// `KindBinaryLiteral` datum (`pkg/planner/core/common_plans.go:234`).
// go: isGetVarBinaryLiteral L1
pub fn is_get_var_binary_literal(
    vars: &SessionVars,
    eval_ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
    expr: &ExprRef,
) -> bool {
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    let mut res = false;
    if let tidb_expression::Expr::ScalarFunction(sf) = expr.as_ref()
        && sf.func_name.l == tidb_parser::ast::funcs::GetVar
        && let Some(arg0) = sf.get_args().first()
        && let Ok(Some(name_bytes)) = arg0.eval_string(
            eval_ctx,
            &tidb_expression::EvalState::default(),
            Row::default(),
        )
    {
        let name = String::from_utf8_lossy(&name_bytes);
        if let Some(dt) = vars.state.user_vars.get_user_var_val(&name) {
            res = dt.kind() == tidb_types::datum::KindBinaryLiteral;
        }
    }
    res
}

/// ExplainInfoForEncode store explain info for JSON encode.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExplainInfoForEncode {
    pub id: String,
    pub est_rows: String,
    pub act_rows: String,
    pub task_type: String,
    pub access_object: String,
    pub execute_info: String,
    pub operator_info: String,
    pub est_cost: String,
    pub cost_formula: String,
    pub memory_info: String,
    pub disk_info: String,
    pub total_memory_consumed: String,
    pub sub_operators: Vec<ExplainInfoForEncode>,
    /// The id of the plan whose runtime fields (`actRows`, `executeInfo`, `memoryInfo`,
    /// `diskInfo`) are still to be filled from the runtime stats (not encoded; see
    /// [`ExplainRendered`]).
    pub runtime_plan_id: Option<i64>,
}

/// Write a single `ExplainInfoForEncode` object indented to `depth` levels of 4 spaces,
/// matching Go's `json.Encoder` with `SetEscapeHTML(false)` and `SetIndent("", "    ")`.
// glue: helper for JSONToString
fn write_explain_json_obj(out: &mut String, obj: &ExplainInfoForEncode, depth: usize) {
    let write_indent = |buf: &mut String, d: usize| {
        for _ in 0..d {
            buf.push_str("    ");
        }
    };
    let mut first = true;
    let mut push_str_field = |buf: &mut String, key: &str, val: &str, omitempty: bool| {
        if omitempty && val.is_empty() {
            return;
        }
        if !first {
            buf.push_str(",\n");
        }
        first = false;
        write_indent(buf, depth + 1);
        buf.push('"');
        buf.push_str(key);
        buf.push_str("\": ");
        append_string_opts(buf, val, false);
    };

    out.push_str("{\n");
    push_str_field(out, "id", &obj.id, false);
    push_str_field(out, "estRows", &obj.est_rows, false);
    push_str_field(out, "actRows", &obj.act_rows, true);
    push_str_field(out, "taskType", &obj.task_type, false);
    push_str_field(out, "accessObject", &obj.access_object, true);
    push_str_field(out, "executeInfo", &obj.execute_info, true);
    push_str_field(out, "operatorInfo", &obj.operator_info, true);
    push_str_field(out, "estCost", &obj.est_cost, true);
    push_str_field(out, "costFormula", &obj.cost_formula, true);
    push_str_field(out, "memoryInfo", &obj.memory_info, true);
    push_str_field(out, "diskInfo", &obj.disk_info, true);
    push_str_field(out, "totalMemoryConsumed", &obj.total_memory_consumed, true);
    if !obj.sub_operators.is_empty() {
        if !first {
            out.push_str(",\n");
        }
        write_indent(out, depth + 1);
        out.push_str("\"subOperators\": [\n");
        for (i, sub) in obj.sub_operators.iter().enumerate() {
            if i > 0 {
                out.push_str(",\n");
            }
            write_indent(out, depth + 2);
            write_explain_json_obj(out, sub, depth + 2);
        }
        out.push('\n');
        write_indent(out, depth + 1);
        out.push(']');
    }
    out.push('\n');
    write_indent(out, depth);
    out.push('}');
}

/// JSONToString convert json to string.
// go: JSONToString L1
pub fn json_to_string(j: Option<&[ExplainInfoForEncode]>) -> Result<String, Error> {
    let Some(items) = j else {
        return Ok("null\n".to_owned());
    };
    if items.is_empty() {
        return Ok("[]\n".to_owned());
    }
    let mut out = String::new();
    out.push_str("[\n");
    for (i, obj) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(",\n");
        }
        out.push_str("    ");
        write_explain_json_obj(&mut out, obj, 1);
    }
    out.push_str("\n]\n");
    Ok(out)
}

/// Whether `p` is a `base.PhysicalPlan` in Go (`Explain`, `Simple`, `Set`, `Prepare`,
/// `Deallocate`, `DDL`, and `ShowNextRowID` implement only `base.Plan`). `CTEDefinition` is one:
/// `type CTEDefinition PhysicalCTE` keeps the methods of the embedded `physicalSchemaProducer`.
// glue: Go type assertion `p.(base.PhysicalPlan)`
pub(crate) fn is_physical_plan(p: &dyn PhysicalPlan) -> bool {
    !matches!(
        p.kind(),
        PhysicalKind::Explain
            | PhysicalKind::Simple
            | PhysicalKind::Set
            | PhysicalKind::Prepare
            | PhysicalKind::Deallocate
            | PhysicalKind::DDL
            | PhysicalKind::ShowNextRowID
            | PhysicalKind::Trace
            | PhysicalKind::ShowDDL
            | PhysicalKind::ShowDDLJobQueries
            | PhysicalKind::ShowDDLJobQueriesWithRange
            | PhysicalKind::AdminShowBDRRole
            | PhysicalKind::ShowSlow
            | PhysicalKind::ReloadExprPushdownBlacklist
            | PhysicalKind::ReloadOptRuleBlacklist
            | PhysicalKind::SQLBindPlan
            | PhysicalKind::ScalarSubQuery
    )
}

/// Deep-clones `p` into a fresh, private, unsealed plan tree (`sealed = false`, private cost
/// memo per node) so `EXPLAIN ANALYZE FORMAT='true_card_cost'` can recalculate costs with
/// `CostFlagRecalculate | CostFlagUseTrueCardinality | CostFlagTrace` after execution without
/// mutating shared/sealed `Arc` plan nodes (CLAUDE.md rule 9 / A3 spec §3.6).
// glue: private unsealed plan tree for post-execution true_card_cost recalculation (N13 / A3 §3.6)
fn deep_clone_unsealed(p: &PhysicalPlanRef) -> PhysicalPlanRef {
    let mut cloned = p.clone_node();
    crate::physicalop::map_children(&mut cloned, |child| deep_clone_unsealed(&child));
    match cloned.kind() {
        PhysicalKind::TableReader => {
            if let Some(tr) = crate::physicalop::make_mut_plan(&mut cloned)
                .as_any_mut()
                .downcast_mut::<PhysicalTableReader>()
                && let Some(tp) = tr.table_plan.as_ref()
            {
                tr.table_plan = Some(deep_clone_unsealed(tp));
            }
        }
        PhysicalKind::IndexReader => {
            if let Some(ir) = crate::physicalop::make_mut_plan(&mut cloned)
                .as_any_mut()
                .downcast_mut::<PhysicalIndexReader>()
                && let Some(ip) = ir.index_plan.as_ref()
            {
                ir.index_plan = Some(deep_clone_unsealed(ip));
            }
        }
        PhysicalKind::IndexLookUpReader => {
            if let Some(ilr) = crate::physicalop::make_mut_plan(&mut cloned)
                .as_any_mut()
                .downcast_mut::<PhysicalIndexLookUpReader>()
            {
                if let Some(ip) = ilr.index_plan.as_ref() {
                    ilr.index_plan = Some(deep_clone_unsealed(ip));
                }
                if let Some(tp) = ilr.table_plan.as_ref() {
                    ilr.table_plan = Some(deep_clone_unsealed(tp));
                }
            }
        }
        PhysicalKind::IndexMergeReader => {
            if let Some(imr) = crate::physicalop::make_mut_plan(&mut cloned)
                .as_any_mut()
                .downcast_mut::<PhysicalIndexMergeReader>()
            {
                imr.partial_plans = imr.partial_plans.iter().map(deep_clone_unsealed).collect();
                if let Some(tp) = imr.table_plan.as_ref() {
                    imr.table_plan = Some(deep_clone_unsealed(tp));
                }
            }
        }
        PhysicalKind::Shuffle => {
            if let Some(sh) = crate::physicalop::make_mut_plan(&mut cloned)
                .as_any_mut()
                .downcast_mut::<PhysicalShuffle>()
            {
                sh.data_sources = sh.data_sources.iter().map(deep_clone_unsealed).collect();
            }
        }
        PhysicalKind::ShuffleReceiverStub => {
            if let Some(stub) = crate::physicalop::make_mut_plan(&mut cloned)
                .as_any_mut()
                .downcast_mut::<PhysicalShuffleReceiverStub>()
                && let Some(ds) = stub.data_source.as_ref()
            {
                stub.data_source = Some(deep_clone_unsealed(ds));
            }
        }
        _ => {}
    }
    cloned
}

/// Go `encoding/json.Marshal(map[string]float64)`: sorted keys, Go float formatting, and Go's
/// unsupported-value error on NaN / ±Inf.
// glue: Go json.Marshal(map[string]float64) for true_card_cost calibration warnings
fn marshal_float_map(map: &BTreeMap<&str, f64>) -> Result<String, String> {
    let mut out = String::new();
    out.push('{');
    for (i, (&k, &v)) in map.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        append_string(&mut out, k);
        out.push(':');
        encode_float(&mut out, v)?;
    }
    out.push('}');
    Ok(out)
}

/// Deferred state for `EXPLAIN ANALYZE FORMAT='true_card_cost'` post-execution cost calibration
/// (`common_plans.go:931-969`). Captured at build time from `PlanCtx` and executed in
/// [`ExplainRendered::finish`] once the target plan's runtime stats have been recorded.
#[derive(Clone)]
struct TrueCardCostDeferred {
    /// Private deep-cloned unsealed copy of `Explain.target_plan`.
    target_plan: PhysicalPlanRef,
    /// Snapshot of scalar session variables read by `get_plan_cost` / `GetPlanCostVer2`.
    vars_fields: Box<SessionVarsFields>,
    /// Snapshot of `SessionVars.state.mem_tracker_bytes_limit` (read by `PhysicalSort` cost).
    mem_tracker_bytes_limit: i64,
    /// Shared global-var accessor handle for constructing the temporary `SessionVars`.
    global_vars_accessor: SharedGlobalVarAccessor,
    /// Shared expression context (interior-mutable, `Send + Sync`).
    expr_ctx: ExprContextRef,
    /// `(row_idx, operator_ref)` inside `target_plan` whose `estCost` (col 2) and `costFormula`
    /// (col 3) are refreshed from the recalculated cost memo in `finish`.
    cost_slots: Vec<(usize, PhysicalPlanRef)>,
}

impl std::fmt::Debug for TrueCardCostDeferred {
    // glue: Debug impl for TrueCardCostDeferred
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrueCardCostDeferred")
            .field("target_plan", &self.target_plan)
            .field("cost_slots_len", &self.cost_slots.len())
            .finish()
    }
}

/// Where the runtime columns of one rendered `EXPLAIN ANALYZE` row go: the row, the plan
/// whose runtime stats fill it, and the column of `actRows` (`execution info` is 3 columns
/// later, `memory` 5 and `disk` 6, as `prepareOperatorInfo` appends them).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RuntimeRowSlot {
    row: usize,
    plan_id: i64,
    act_rows_col: usize,
}

/// The result of `Explain.RenderResult` before the runtime columns are read: the static
/// columns are rendered with the session (`PlanCtx`) when the executor is built, the runtime
/// ones (`getRuntimeInfoStr`) and `true_card_cost` cost calibration from the statement context
/// once the target plan ran (spec D12.12 §4.1 "渲染时机": the executor does not hold the
/// session, N2).
#[derive(Clone, Debug, Default)]
pub struct ExplainRendered {
    rows: Vec<Vec<String>>,
    row_slots: Vec<RuntimeRowSlot>,
    /// `tidb_json`: the encode trees, serialized (`JSONToString`) by `finish`.
    json: Option<Option<Vec<ExplainInfoForEncode>>>,
    /// `EXPLAIN ANALYZE FORMAT='true_card_cost'`: post-execution cost recalculation & warnings.
    true_card_cost: Option<TrueCardCostDeferred>,
}

impl ExplainRendered {
    /// The rows, with `true_card_cost` cost calibration (when applicable) and the runtime columns
    /// read from `sc` (and `runtime_stats_coll`, Go's `e.RuntimeStatsColl`, when given) as
    /// `Explain.RenderResult` / `getRuntimeInfoStr` read them.
    // glue: the true_card_cost recalc + warnings, getRuntimeInfoStr calls of Explain.prepareOperatorInfo / prepareOperatorInfoForJSONFormat, and JSONToString of Explain.RenderResult, after the target plan ran
    pub fn finish(
        mut self,
        sc: &Arc<StatementContext>,
        runtime_stats_coll: Option<&Arc<RuntimeStatsColl>>,
    ) -> Result<Vec<Vec<String>>, Error> {
        if let Some(tcc) = self.true_card_cost.take() {
            if is_physical_plan(tcc.target_plan.as_ref()) {
                let mut temp_vars = SessionVars::new(Box::new(tcc.global_vars_accessor));
                temp_vars.fields = *tcc.vars_fields;
                temp_vars.state.mem_tracker_bytes_limit = tcc.mem_tracker_bytes_limit;
                temp_vars.set_stmt_ctx(Arc::clone(sc));
                let cost_ctx = PlanCtx::new(&mut temp_vars, tcc.expr_ctx);
                let mut recalc_opt = new_default_plan_cost_option();
                recalc_opt.with_cost_flag(
                    CostFlagRecalculate | CostFlagUseTrueCardinality | CostFlagTrace,
                );
                get_plan_cost(
                    &cost_ctx,
                    tcc.target_plan.as_ref(),
                    RootTaskType,
                    &recalc_opt,
                )?;
                let default_opt = new_default_plan_cost_option();
                if cost_ctx.vars.cost_model_version == MODEL_VER2 {
                    // output cost formula and factor costs through warning under model ver2 and
                    // true_card_cost mode for cost calibration (common_plans.go:939-965).
                    if let Ok(cost) =
                        tcc.target_plan
                            .get_plan_cost_ver2(&cost_ctx, RootTaskType, &default_opt)
                        && let Some(trace) = cost.get_trace()
                    {
                        sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                            "cost formula: {}",
                            trace.get_formula()
                        )));
                        let sorted_costs: BTreeMap<&str, f64> = trace
                            .get_factor_costs()
                            .iter()
                            .map(|(k, &v)| (k.as_str(), v))
                            .collect();
                        let data = match marshal_float_map(&sorted_costs) {
                            Ok(s) => s,
                            Err(err) => {
                                sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                                    "marshal factor costs error {err}"
                                )));
                                String::new()
                            }
                        };
                        sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                            "factor costs: {data}"
                        )));

                        // output cost factor weights for cost calibration
                        let factors = defaultVer2Factors.tolist();
                        let mut weights: BTreeMap<&str, f64> = BTreeMap::new();
                        for factor in &factors {
                            if let Some(&factor_cost) = trace.get_factor_costs().get(&factor.name)
                                && factor.value > 0.0
                            {
                                // cost = [factors] * [weights]
                                weights.insert(factor.name.as_str(), factor_cost / factor.value);
                            }
                        }
                        match marshal_float_map(&weights) {
                            Err(err) => {
                                sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                                    "marshal weights error {err}"
                                )));
                            }
                            Ok(wstr) => {
                                sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                                    "factor weights: {wstr}"
                                )));
                            }
                        }
                    }
                }
                // Go copies a PhysicalCTE into its CTEDefinition after the recalculation, so the
                // definition shows the recalculated cost of the plan with the same ID. Here the
                // copy is older; the row of the PhysicalCTE comes first.
                let mut cte_costs: HashMap<isize, (String, String)> = HashMap::new();
                for (row_idx, op_ref) in &tcc.cost_slots {
                    if op_ref.kind() == PhysicalKind::CTEDefinition
                        && let Some((cost, formula)) = cte_costs.get(&(op_ref.id() as isize))
                    {
                        self.rows[*row_idx][2] = cost.clone();
                        self.rows[*row_idx][3] = formula.clone();
                        continue;
                    }
                    if cost_ctx.vars.cost_model_version == MODEL_VER2 {
                        let cost_ver2 = op_ref
                            .get_plan_cost_ver2(&cost_ctx, RootTaskType, &default_opt)
                            .unwrap_or_default();
                        self.rows[*row_idx][2] = format_float(cost_ver2.get_cost(), b'f', 2, 64);
                        self.rows[*row_idx][3] = cost_ver2
                            .get_trace()
                            .map(|t| t.get_formula().to_owned())
                            .unwrap_or_else(|| "N/A".to_owned());
                    } else {
                        let plan_cost =
                            get_plan_cost(&cost_ctx, op_ref.as_ref(), RootTaskType, &default_opt)
                                .unwrap_or(0.0);
                        self.rows[*row_idx][2] = format_float(plan_cost, b'f', 2, 64);
                    }
                    if op_ref.kind() == PhysicalKind::CTE {
                        let row = &self.rows[*row_idx];
                        cte_costs.insert(op_ref.id() as isize, (row[2].clone(), row[3].clone()));
                    }
                }
            } else {
                sc.append_warning(tidb_base::errors::new_no_stack_error(
                    "'explain format=true_card_cost' cannot support this plan",
                ));
            }
        }
        for slot in &self.row_slots {
            let (act_rows, analyze_info, memory_info, disk_info) =
                get_runtime_info_str(sc, slot.plan_id, runtime_stats_coll);
            let row = &mut self.rows[slot.row];
            row[slot.act_rows_col] = act_rows;
            row[slot.act_rows_col + 3] = analyze_info;
            row[slot.act_rows_col + 5] = memory_info;
            row[slot.act_rows_col + 6] = disk_info;
        }
        if let Some(mut encodes) = self.json.take() {
            // glue: fills the runtime fields of each JSON node
            fn fill(
                node: &mut ExplainInfoForEncode,
                sc: &StatementContext,
                coll: Option<&Arc<RuntimeStatsColl>>,
            ) {
                if let Some(plan_id) = node.runtime_plan_id {
                    (
                        node.act_rows,
                        node.execute_info,
                        node.memory_info,
                        node.disk_info,
                    ) = get_runtime_info_str(sc, plan_id, coll);
                }
                for sub in &mut node.sub_operators {
                    fill(sub, sc, coll);
                }
            }
            for node in encodes.iter_mut().flatten() {
                fill(node, sc, runtime_stats_coll);
            }
            let str_s = json_to_string(encodes.as_deref())?;
            self.rows.push(vec![str_s]);
        }
        Ok(self.rows)
    }
}

/// The boundary stub of the memory debug mode of `EXPLAIN ANALYZE`
/// (`tidb_memory_debug_mode_min_heap_inuse` and `tidb_memory_debug_mode_alarm_ratio` set).
// glue: stub of Explain.RenderResult's memory debug mode total, blocked-by:X (Go's runtime.GC() and runtime/pprof heap profiling have no Rust counterpart)
pub fn memory_debug_mode_blocked() -> Error {
    blocked(
        "X",
        "EXPLAIN ANALYZE in the memory debug mode (tidb_memory_debug_mode_min_heap_inuse and tidb_memory_debug_mode_alarm_ratio): Go's heap statistics and GC",
    )
}

/// The runtime columns of the plan `plan_id`: `actRows`, `execution info`, `memory`, `disk`.
/// Go passes the plan context and the plan, of which it reads only the statement context and
/// the plan id.
// go: getRuntimeInfoStr L1 [M-CTX]
pub fn get_runtime_info_str(
    sc: &StatementContext,
    plan_id: i64,
    runtime_stats_coll: Option<&Arc<RuntimeStatsColl>>,
) -> (String, String, String, String) {
    let runtime_stats_coll = match runtime_stats_coll {
        Some(coll) => coll,
        None => match &sc.runtime_stats_coll {
            Some(coll) => coll,
            None => return Default::default(),
        },
    };
    let (root_stats, cop_stats, mem_tracker, disk_tracker) =
        get_runtime_info(sc, plan_id, Some(runtime_stats_coll));
    let mut act_rows = "0".to_owned();
    let mut analyze_info = String::new();
    let mut memory_info = "N/A".to_owned();
    let mut disk_info = "N/A".to_owned();
    if let Some(root_stats) = root_stats {
        act_rows = root_stats.get_act_rows().to_string();
        analyze_info = root_stats.string();
    }
    if let Some(cop_stats) = cop_stats {
        let mut cop_stats = cop_stats.lock().unwrap_or_else(|e| e.into_inner());
        if !analyze_info.is_empty() {
            analyze_info.push_str(", ");
        }
        analyze_info.push_str(&cop_stats.string());
        act_rows = cop_stats.get_act_rows().to_string();
    }
    if let Some(mem_tracker) = mem_tracker {
        memory_info = mem_tracker.format_bytes(mem_tracker.max_consumed());
    } else if let Some(max) = closed_tracker_max(sc.mem_tracker.as_ref(), plan_id) {
        memory_info = tidb_memory::tracker::format_bytes(max);
    }
    if let Some(disk_tracker) = disk_tracker {
        disk_info = disk_tracker.format_bytes(disk_tracker.max_consumed());
    } else if let Some(max) = closed_tracker_max(sc.disk_tracker.as_ref(), plan_id) {
        disk_info = tidb_memory::tracker::format_bytes(max);
    }
    (act_rows, analyze_info, memory_info, disk_info)
}

/// The max consumed bytes of the tracker labelled `plan_id` that its executor zeroed and
/// detached from the statement tracker `stmt` at `Close`, where Go leaves it attached and
/// `getRuntimeInfo` finds it (A1; spec D12.12 §9.2).
// glue: getRuntimeInfoStr's memory / disk for a tracker detached at Close (A1)
fn closed_tracker_max(stmt: Option<&Arc<Tracker>>, plan_id: i64) -> Option<i64> {
    stmt?.closed_child_max_consumed(plan_id as isize)
}

/// The runtime stats of the plan `plan_id` (Go: the root stats, the cop stats, and the
/// memory and disk trackers labelled with the plan id). Go's statement trackers are never
/// nil; a missing one here finds no tracker.
// go: getRuntimeInfo L1 [M-CTX]
#[allow(clippy::type_complexity)]
pub fn get_runtime_info(
    sc: &StatementContext,
    plan_id: i64,
    runtime_stats_coll: Option<&Arc<RuntimeStatsColl>>,
) -> (
    Option<Arc<RootRuntimeStats>>,
    Option<Arc<std::sync::Mutex<CopRuntimeStats>>>,
    Option<Arc<Tracker>>,
    Option<Arc<Tracker>>,
) {
    let runtime_stats_coll = runtime_stats_coll.or(sc.runtime_stats_coll.as_ref());
    let explain_id = plan_id;
    let mut root_stats = None;
    let mut cop_stats = None;
    // There maybe some mock information for cop task to let runtimeStatsColl.Exists(p.ExplainID()) is true.
    // So check copTaskExecDetail first and print the real cop task information if it's not empty.
    if let Some(coll) = runtime_stats_coll
        && coll.exists_root_stats(explain_id)
    {
        root_stats = Some(coll.get_root_stats(explain_id));
    }
    if let Some(coll) = runtime_stats_coll
        && coll.exists_cop_stats(explain_id)
    {
        cop_stats = coll.get_cop_stats(explain_id);
    }
    let mem_tracker = sc
        .mem_tracker
        .as_ref()
        .and_then(|t| t.search_tracker_without_lock(explain_id as isize));
    let disk_tracker = sc
        .disk_tracker
        .as_ref()
        .and_then(|t| t.search_tracker_without_lock(explain_id as isize));
    (root_stats, cop_stats, mem_tracker, disk_tracker)
}

/// The plan writes of building the executor of `p` and its children, on a private copy of
/// Replaces the children of each tail node (matched by plan ID) inside `plan` with its
/// corresponding `PhysicalShuffleReceiverStub`, without mutating shared `Arc` plan nodes (`N13`).
// glue: Go's `v.Tails[j].SetChildren(stub)` on a private copy of `head` (N13)
pub fn replace_shuffle_tails_with_stubs(
    plan: &mut PhysicalPlanRef,
    tail_to_stub: &HashMap<i32, PhysicalPlanRef>,
) {
    if plan.kind() == PhysicalKind::ShuffleReceiverStub {
        return;
    }
    if let Some(stub) = tail_to_stub.get(&plan.id()) {
        crate::physicalop::make_mut_plan(plan).set_children(vec![Arc::clone(stub)]);
        return;
    }
    crate::physicalop::map_children(plan, |mut child| {
        replace_shuffle_tails_with_stubs(&mut child, tail_to_stub);
        child
    });
}

/// Applies the plan writes of `executorBuilder.build` (partition pruning for point gets, and
/// `PhysicalShuffleReceiverStub` insertion under `PhysicalShuffle` tails) to a private copy of
/// the nodes that change (see [`Explain::apply_target_build_writes`]).
// glue: the plan writes of executorBuilder.build in executorBuilder.buildExplain (N1 §3.4)
fn apply_build_writes(
    p: &mut PhysicalPlanRef,
    ctx: &PlanCtx<'_>,
    shuffle_stubs: &HashMap<i32, Vec<PhysicalPlanRef>>,
) -> Result<(), Error> {
    if p.kind() == PhysicalKind::ShuffleReceiverStub {
        return Ok(());
    }
    if let Some(sh) = p.as_any().downcast_ref::<PhysicalShuffle>() {
        // Match Go `buildShuffle` order:
        // 1. Recurse into `data_sources` first (nested shuffles / point gets).
        let mut data_sources: Vec<PhysicalPlanRef> =
            sh.data_sources.iter().map(Arc::clone).collect();
        for ds in &mut data_sources {
            apply_build_writes(ds, ctx, shuffle_stubs)?;
        }
        // 2. Reuse pre-allocated stubs from `build_shuffle` (EXPLAIN ANALYZE, preserving stub IDs
        //    for RuntimeStatsColl) or allocate fresh ones (plain EXPLAIN, matching Go's ID order).
        let stubs: Vec<PhysicalPlanRef> = if let Some(existing) = shuffle_stubs.get(&sh.id()) {
            existing
                .iter()
                .zip(data_sources.iter())
                .map(|(stub_ref, ds)| {
                    let mut stub = stub_ref
                        .as_any()
                        .downcast_ref::<PhysicalShuffleReceiverStub>()
                        .expect("shuffle_stubs entries are PhysicalShuffleReceiverStub")
                        .clone();
                    stub.receiver = None;
                    stub.data_source = Some(Arc::clone(ds));
                    Arc::new(stub) as PhysicalPlanRef
                })
                .collect()
        } else {
            data_sources
                .iter()
                .map(|ds| {
                    let mut stub = PhysicalShuffleReceiverStub {
                        data_source: Some(Arc::clone(ds)),
                        ..PhysicalShuffleReceiverStub::default()
                    }
                    .init(
                        ctx,
                        ds.stats_info().map(Arc::clone),
                        ds.query_block_offset(),
                        Vec::new(),
                    );
                    stub.set_schema(ds.schema().clone());
                    Arc::new(stub) as PhysicalPlanRef
                })
                .collect()
        };
        let mut tail_to_stub: HashMap<i32, PhysicalPlanRef> =
            HashMap::with_capacity(sh.tails.len());
        for (tail, stub) in sh.tails.iter().zip(stubs.iter()) {
            tail_to_stub.insert(tail.id(), Arc::clone(stub));
        }
        let mut head = Arc::clone(&sh.children()[0]);
        replace_shuffle_tails_with_stubs(&mut head, &tail_to_stub);
        // 3. Apply build writes to `head` (stops at ShuffleReceiverStub, so `data_sources` are
        //    not visited twice).
        apply_build_writes(&mut head, ctx, shuffle_stubs)?;

        let sh_mut = crate::physicalop::make_mut_plan(p)
            .as_any_mut()
            .downcast_mut::<PhysicalShuffle>()
            .expect("a copy of a physical shuffle");
        sh_mut.data_sources = data_sources;
        sh_mut.set_children(vec![head]);
        return Ok(());
    }
    let mut err = None;
    crate::physicalop::map_children(p, |mut child| {
        if err.is_none()
            && let Err(e) = apply_build_writes(&mut child, ctx, shuffle_stubs)
        {
            err = Some(e);
        }
        child
    });
    if let Some(e) = err {
        return Err(e);
    }
    if let Some(pg) = p.as_any().downcast_ref::<PointGetPlan>() {
        // buildPointGet: `v.PrunePartitions(b.sctx)`. Always write `partition_idx` back
        // (including `Some(-1)` when `is_dual == true` -> `partition:dual` in EXPLAIN).
        if pg.tbl_info.get_partition_info().is_some() {
            let mut copy = pg.clone();
            let _is_dual = copy.prune_partitions(ctx, None)?;
            *crate::physicalop::make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<PointGetPlan>()
                .expect("a copy of a point get") = copy;
        }
    } else if let Some(bpg) = p.as_any().downcast_ref::<BatchPointGetPlan>() {
        // buildBatchPointGet: `plan.PrunePartitionsAndValues(b.sctx)`. Always write pruned
        // `partition_idxs`, `index_values`, and (when `!is_table_dual`) de-duplicated handles
        // back so EXPLAIN renders `partition:dual` or `partition:p0,p1` matching Go.
        let (values, is_table_dual) = bpg.prune_partitions_and_values(ctx, None)?;
        crate::physicalop::make_mut_plan(p)
            .as_any_mut()
            .downcast_mut::<BatchPointGetPlan>()
            .expect("a copy of a batch point get")
            .set_pruned_values(values, is_table_dual);
    }
    Ok(())
}

/// Explain represents an explain plan.
#[derive(Clone, Default)]
pub struct Explain {
    /// Embedded base plan: `tp == ""` and `id == 0` (matching Go, where `Explain` does not call
    /// `NewBasePlan`, so `FlatPhysicalPlan.flattenSingle` skips it).
    pub base: BasePhysicalPlan,
    pub schema: Schema,
    pub output_names: NameSlice,

    pub target_plan: Option<PhysicalPlanRef>,
    /// Set when Go's `TargetPlan` is an `Execute` plan, whose inner plan is `target_plan`
    /// (`Execute` is not a [`PhysicalPlan`] here): `EXPLAIN FOR CONNECTION` after a text
    /// `EXECUTE`. The value is the parameter list of the session that ran it.
    pub execute_params: Option<SharedPlanCacheParams>,
    pub format: String,
    pub analyze: bool,
    pub runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,

    /// Optional pre-rendered rows (`None` before rendering, matching Go `Rows == nil`).
    pub rows: Option<Vec<Vec<String>>>,
    /// Pre-captured rows for `EXPLAIN FOR CONNECTION`.
    pub explain_rows: Vec<Vec<String>>,
    /// Original SQL table optimizer hints extracted from the explained statement
    /// (Go `hint.ExtractTableHintsFromStmtNode(e.ExecStmt, nil)` in `Explain.RenderResult`).
    pub exec_stmt_hints: Vec<tidb_parser::ast::TableOptimizerHint>,
}

impl PhysicalPlan for Explain {
    crate::physical_plan_boilerplate!(Explain);

    // glue: baseSchemaProducer.Schema
    fn schema(&self) -> &Schema {
        &self.schema
    }

    // glue: baseSchemaProducer.SetSchema
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }

    // glue: baseSchemaProducer.OutputNames
    fn output_names(&self) -> NameSlice {
        self.output_names.clone()
    }

    // glue: baseSchemaProducer.SetOutputNames
    fn set_output_names(&mut self, names: NameSlice) {
        self.output_names = names;
    }

    // glue: BasePhysicalPlan.Clone
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        Ok(Arc::new(self.clone()))
    }
}

/// The plan cache parameters of a session (`SessionVars.PlanCacheParams`), shared.
pub type SharedPlanCacheParams =
    Arc<parking_lot::Mutex<tidb_sessionctx::variable::plan_cache_params::PlanCacheParamList>>;

/// What the process info keeps of the `Execute` plan of a text `EXECUTE`. Go keeps the plan
/// itself, whose parameters are read through the context of the session that ran it
/// (`p.SCtx()`), also when another session renders the plan.
// glue: Go's `*Execute` as `ProcessInfo.Plan` (plans do not hold their session here)
pub struct ProcessExecute {
    pub plan: Option<PhysicalPlanRef>,
    pub params: SharedPlanCacheParams,
}

/// [`get_explain_rows_for_plan`] of an `Execute` plan.
// glue: the Execute case of GetExplainRowsForPlan (Execute is not a PhysicalPlan here)
pub fn get_explain_rows_for_execute(
    ctx: &PlanCtx<'_>,
    execute: &ProcessExecute,
) -> Vec<Vec<String>> {
    let explain = Explain {
        target_plan: execute.plan.clone(),
        execute_params: Some(Arc::clone(&execute.params)),
        format: ExplainFormatROW.to_owned(),
        ..Default::default()
    };
    explain.render_result(ctx).unwrap_or_default()
}

/// GetExplainRowsForPlan gets explain rows for plan.
// go: GetExplainRowsForPlan L1 [M-CTX]
pub fn get_explain_rows_for_plan(
    ctx: &PlanCtx<'_>,
    plan: Option<PhysicalPlanRef>,
) -> Vec<Vec<String>> {
    let explain = Explain {
        target_plan: plan,
        format: ExplainFormatROW.to_owned(),
        analyze: false,
        ..Default::default()
    };
    explain.render_result(ctx).unwrap_or_default()
}

/// Whether [`get_explain_rows_for_plan`] gives at least one row, known without rendering when the
/// root operator has an explain ID (an uninitialized operator is skipped, `flattenSingle`).
// glue: not a Go port (rs-native-opt: explain rows of the process info are rendered on demand)
pub fn root_has_explain_row(plan: &PhysicalPlanRef) -> bool {
    !(plan.tp().is_empty() && plan.id() == 0)
}

/// Computes the cost of `plan` as rendering its explain rows does. Plans remember their cost, so
/// rows that are rendered later, by another session, must not be the first to compute it.
// glue: not a Go port (rs-native-opt: explain rows of the process info are rendered on demand)
pub fn init_plan_cost_for_explain(ctx: &PlanCtx<'_>, plan: &PhysicalPlanRef) {
    let p = plan.as_ref();
    if !is_physical_plan(p) {
        return;
    }
    let opt = new_default_plan_cost_option();
    // Rendering ignores the errors too (getOperatorInfo).
    if ctx.vars.cost_model_version == MODEL_VER2 {
        let _ = p.get_plan_cost_ver2(ctx, RootTaskType, &opt);
    } else {
        let _ = get_plan_cost(ctx, p, RootTaskType, &opt);
    }
}

impl Explain {
    /// prepareSchema prepares explain's result schema.
    // go: Explain.prepareSchema L1
    pub fn prepare_schema(&mut self) -> Result<(), Error> {
        let mut format = self.format.to_lowercase();
        if format == ExplainFormatTraditional {
            format = ExplainFormatROW.to_owned();
            self.format = ExplainFormatROW.to_owned();
        }
        let has_runtime = self.analyze || self.runtime_stats_coll.is_some();
        let field_names: &[&str] = match format.as_str() {
            f if (f == ExplainFormatROW
                || f == ExplainFormatBrief
                || f == ExplainFormatPlanCache)
                && !has_runtime =>
            {
                &["id", "estRows", "task", "access object", "operator info"]
            }
            ExplainFormatVerbose => {
                if has_runtime {
                    &[
                        "id",
                        "estRows",
                        "estCost",
                        "actRows",
                        "task",
                        "access object",
                        "execution info",
                        "operator info",
                        "memory",
                        "disk",
                    ]
                } else {
                    &[
                        "id",
                        "estRows",
                        "estCost",
                        "task",
                        "access object",
                        "operator info",
                    ]
                }
            }
            ExplainFormatTrueCardCost => &[
                "id",
                "estRows",
                "estCost",
                "costFormula",
                "actRows",
                "task",
                "access object",
                "execution info",
                "operator info",
                "memory",
                "disk",
            ],
            ExplainFormatCostTrace => {
                if has_runtime {
                    &[
                        "id",
                        "estRows",
                        "estCost",
                        "costFormula",
                        "actRows",
                        "task",
                        "access object",
                        "execution info",
                        "operator info",
                        "memory",
                        "disk",
                    ]
                } else {
                    &[
                        "id",
                        "estRows",
                        "estCost",
                        "costFormula",
                        "task",
                        "access object",
                        "operator info",
                    ]
                }
            }
            f if (f == ExplainFormatROW
                || f == ExplainFormatBrief
                || f == ExplainFormatPlanCache)
                && has_runtime =>
            {
                &[
                    "id",
                    "estRows",
                    "actRows",
                    "task",
                    "access object",
                    "execution info",
                    "operator info",
                    "memory",
                    "disk",
                ]
            }
            ExplainFormatDOT => &["dot contents"],
            ExplainFormatHint => &["hint"],
            ExplainFormatBinary => &["binary plan"],
            ExplainFormatTiDBJSON => &["TiDB_JSON"],
            _ => {
                return Err(errors::errorf(
                    "explain format '%s' is not supported now",
                    &[Arg::go_string(self.format.as_bytes().to_vec())],
                ));
            }
        };

        let mut cols = Vec::with_capacity(field_names.len());
        let mut names = Vec::with_capacity(field_names.len());
        for &field_name in field_names {
            let (col, name) = crate::core::planbuilder::build_column_with_name(
                "",
                field_name,
                TypeString,
                MaxBlobWidth,
            );
            cols.push(col);
            names.push(name);
        }
        self.set_schema(new_schema(cols));
        self.output_names = names.into();
        Ok(())
    }

    /// Go's `executorBuilder.buildExplain` builds the executor of the target plan even when
    /// it does not run it ("to get partition pruning"), and building writes into the plan
    /// that `RenderResult` then shows: a point get writes `PartitionIdx` (`PrunePartitions`,
    /// written by `buildPointGet`) and a batch point get writes `PartitionIdxs`, filtered
    /// `IndexValues`, and de-duplicated `Handles` (`PrunePartitionsAndValues`, written by
    /// `buildBatchPointGet`). The target plan may be shared (the instance plan cache, N1
    /// §3.4), so this writes a private copy of the nodes that change (copy-on-write), which
    /// the EXPLAIN executor renders. A building error is the EXPLAIN's error, as Go's
    /// `b.err`. Children are visited before their parent, as Go's builders build the child
    /// executor first.
    // glue: the plan writes of executorBuilder.build(v.TargetPlan) in executorBuilder.buildExplain (N1 §3.4: a private copy is written)
    pub fn apply_target_build_writes(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.apply_target_build_writes_with_shuffle_stubs(ctx, &HashMap::new())
    }

    /// Like [`Explain::apply_target_build_writes`], reusing `PhysicalShuffleReceiverStub`s
    /// allocated during `executorBuilder.buildShuffle` (for `EXPLAIN ANALYZE` so stub plan IDs
    /// match the `RuntimeStatsColl` entries recorded by `ShuffleReceiverExec`).
    // glue: the plan writes of executorBuilder.build(v.TargetPlan) preserving buildShuffle stub IDs (N1 §3.4)
    pub fn apply_target_build_writes_with_shuffle_stubs(
        &mut self,
        ctx: &PlanCtx<'_>,
        shuffle_stubs: &HashMap<i32, Vec<PhysicalPlanRef>>,
    ) -> Result<(), Error> {
        let Some(target_plan) = &mut self.target_plan else {
            return Ok(());
        };
        apply_build_writes(target_plan, ctx, shuffle_stubs)
    }

    /// RenderResult renders the explain result as specified format, filling the runtime
    /// columns (`EXPLAIN ANALYZE`, or a given runtime stats collection) from the statement
    /// context of `ctx` at once.
    ///
    /// Takes `&self` and returns the rendered rows rather than mutating `self.rows`, keeping
    /// shared plans immutable (N13 / CLAUDE.md rule 9).
    // glue: Explain.RenderResult in one step (render_result_deferred, then ExplainRendered::finish)
    pub fn render_result(&self, ctx: &PlanCtx<'_>) -> Result<Vec<Vec<String>>, Error> {
        let sc = ctx.vars.stmt_ctx_arc();
        self.render_result_deferred(ctx)?
            .finish(&sc, self.runtime_stats_coll.as_ref())
    }

    /// GetExplainAnalyzeRowsForPlan get explain rows for plan.
    // go: GetExplainAnalyzeRowsForPlan L1 [M-CTX]
    pub fn get_explain_analyze_rows_for_plan(&mut self, ctx: &PlanCtx<'_>) -> Vec<Vec<String>> {
        if self.prepare_schema().is_err() {
            return Vec::new();
        }
        self.render_result(ctx).unwrap_or_default()
    }

    /// RenderResult renders the explain result as specified format.
    ///
    /// The runtime columns and `FORMAT='true_card_cost'` post-execution cost calibration are not
    /// read here: Go renders after the target plan ran, but the executor does not hold the session
    /// (N2) that the static columns need, so the executor builder renders the static columns
    /// before the plan runs and the EXPLAIN executor fills the runtime ones and recalculates
    /// `true_card_cost` afterwards ([`ExplainRendered::finish`], spec D12.12 §4.1 "渲染时机").
    // go: Explain.RenderResult L2 (runtime columns and true_card_cost cost calibration are filled later by ExplainRendered::finish; memory debug mode and binary format are boundary stubs)
    pub fn render_result_deferred(&self, ctx: &PlanCtx<'_>) -> Result<ExplainRendered, Error> {
        let mut out = ExplainRendered::default();
        let Some(target_plan) = &self.target_plan else {
            return Ok(out);
        };

        let render_target_owned: PhysicalPlanRef;
        let render_target: &PhysicalPlanRef = if self.analyze
            && self.format == ExplainFormatTrueCardCost
        {
            // true_card_cost mode is used to calibrate the cost model (common_plans.go:931-969).
            // Cost model v1 (`tidb_cost_model_version=1`) is exception EXC.B; surface its
            // boundary error before the executor opens.
            if is_physical_plan(target_plan.as_ref()) && ctx.vars.cost_model_version != MODEL_VER2 {
                get_plan_cost(
                    ctx,
                    target_plan.as_ref(),
                    RootTaskType,
                    &new_default_plan_cost_option(),
                )?;
            }
            render_target_owned = deep_clone_unsealed(target_plan);
            out.true_card_cost = Some(TrueCardCostDeferred {
                target_plan: Arc::clone(&render_target_owned),
                vars_fields: Box::new(ctx.vars.fields.clone()),
                mem_tracker_bytes_limit: ctx.vars.state.mem_tracker_bytes_limit,
                global_vars_accessor: ctx.vars.global_vars_accessor.clone(),
                expr_ctx: Arc::clone(&ctx.expr_ctx),
                cost_slots: Vec::new(),
            });
            &render_target_owned
        } else {
            target_plan
        };

        let memory_debug_mode = self.analyze
            && ctx.vars.memory_debug_mode_min_heap_in_use != 0
            && ctx.vars.memory_debug_mode_alarm_ratio > 0;
        out.rows = self.rows.clone().unwrap_or_default();
        match self.format.to_lowercase().as_str() {
            ExplainFormatROW
            | ExplainFormatBrief
            | ExplainFormatVerbose
            | ExplainFormatTrueCardCost
            | ExplainFormatCostTrace
            | ExplainFormatPlanCache => {
                if self.rows.is_none() || self.analyze {
                    if let Some(flat) = self.flatten_target(ctx, render_target, true) {
                        self.explain_flat_plan_in_row_format(ctx, &flat, &mut out)?;
                    }
                    if memory_debug_mode {
                        return Err(memory_debug_mode_blocked());
                    }
                }
            }
            ExplainFormatDOT => {
                if self.execute_params.is_none() && is_physical_plan(target_plan.as_ref()) {
                    self.prepare_dot_info(ctx, target_plan.as_ref(), &mut out.rows);
                }
            }
            ExplainFormatHint => {
                let mut hints = match self.flatten_target(ctx, target_plan, false) {
                    Some(flat) => {
                        crate::core::hint_utils::gen_hints_from_flat_plan(ctx.vars, &flat)
                    }
                    None => Vec::new(),
                };
                hints.extend(self.exec_stmt_hints.iter().cloned());
                out.rows
                    .push(vec![crate::hint::restore_optimizer_hints(&hints)]);
            }
            // binaryDataFromFlatPlan: no binary plan for an Execute plan.
            ExplainFormatBinary if self.execute_params.is_some() => {
                out.rows.push(vec![String::new()]);
            }
            ExplainFormatBinary => {
                return Err(blocked(
                    "D10.9",
                    "EXPLAIN FORMAT='binary' (the EXPLAIN rendering of the binary plan; for EXPLAIN ANALYZE its runtime info is read after the target plan ran)",
                ));
            }
            ExplainFormatTiDBJSON => {
                let encodes = match self.flatten_target(ctx, target_plan, true) {
                    Some(flat) => self.explain_flat_plan_in_json_format(ctx, &flat)?,
                    None => None,
                };
                if memory_debug_mode && encodes.as_ref().is_some_and(|e| !e.is_empty()) {
                    return Err(memory_debug_mode_blocked());
                }
                // JSONToString runs once the runtime fields are filled (finish).
                out.json = Some(encodes);
            }
            _ => {
                return Err(errors::errorf(
                    "explain format '%s' is not supported now",
                    &[Arg::go_string(self.format.as_bytes().to_vec())],
                ));
            }
        }
        Ok(out)
    }

    /// `FlattenPhysicalPlan(e.TargetPlan, buildSideFirst)`.
    // glue: selects the Execute form of FlattenPhysicalPlan (Execute is not a PhysicalPlan here)
    fn flatten_target(
        &self,
        ctx: &PlanCtx<'_>,
        target: &PhysicalPlanRef,
        build_side_first: bool,
    ) -> Option<FlatPhysicalPlan> {
        use crate::core::flat_plan::{flatten_execute_plan, flatten_physical_plan_with_vars};
        if self.execute_params.is_some() {
            return Some(flatten_execute_plan(Some(target), build_side_first));
        }
        flatten_physical_plan_with_vars(Some(target), build_side_first, Some(ctx.vars))
    }

    // go: Explain.explainFlatPlanInRowFormat L1 [M-CTX]
    fn explain_flat_plan_in_row_format(
        &self,
        ctx: &PlanCtx<'_>,
        flat: &FlatPhysicalPlan,
        rows: &mut ExplainRendered,
    ) -> Result<(), Error> {
        if flat.main.0.is_empty() || flat.in_explain {
            return Ok(());
        }
        for flat_op in &flat.main.0 {
            self.explain_flat_op_in_row_format(ctx, flat_op, rows)?;
        }
        for cte in &flat.ctes {
            for flat_op in &cte.0 {
                self.explain_flat_op_in_row_format(ctx, flat_op, rows)?;
            }
        }
        for sub_q in &flat.scalar_sub_queries {
            for flat_op in &sub_q.0 {
                self.explain_flat_op_in_row_format(ctx, flat_op, rows)?;
            }
        }
        Ok(())
    }

    // go: Explain.explainFlatPlanInJSONFormat L1 [M-CTX]
    fn explain_flat_plan_in_json_format(
        &self,
        ctx: &PlanCtx<'_>,
        flat: &FlatPhysicalPlan,
    ) -> Result<Option<Vec<ExplainInfoForEncode>>, Error> {
        if flat.main.0.is_empty() || flat.in_explain {
            return Ok(None);
        }
        let mut encodes = Vec::new();
        // flat.Main[0] must be the root node of tree
        if let Some(root) =
            self.explain_op_recursively_in_json_format(ctx, &flat.main.0[0], &flat.main)?
        {
            encodes.push(root);
        }
        for cte in &flat.ctes {
            if let Some(node) = self.explain_op_recursively_in_json_format(ctx, &cte.0[0], cte)? {
                encodes.push(node);
            }
        }
        for sub_q in &flat.scalar_sub_queries {
            if let Some(node) =
                self.explain_op_recursively_in_json_format(ctx, &sub_q.0[0], sub_q)?
            {
                encodes.push(node);
            }
        }
        Ok(Some(encodes))
    }

    // go: Explain.explainOpRecursivelyInJSONFormat L1 [M-CTX]
    fn explain_op_recursively_in_json_format(
        &self,
        ctx: &PlanCtx<'_>,
        flat_op: &FlatOperator,
        flats: &FlatPlanTree,
    ) -> Result<Option<ExplainInfoForEncode>, Error> {
        let task_tp = if flat_op.is_root {
            "root".to_owned()
        } else {
            format!("{}[{}]", flat_op.req_type.name(), flat_op.store_type.name())
        };
        let explain_id = format!(
            "{}{}",
            flat_op.origin.explain_id(Some(ctx.vars.stmt_ctx())),
            flat_op.label.as_str()
        );
        let text_tree_explain_id = pretty_identifier(
            &explain_id,
            &flat_op.text_tree_indent,
            flat_op.is_last_child,
        );

        let Some(mut cur) = self.prepare_operator_info_for_json_format(
            ctx,
            flat_op.origin.as_ref(),
            &task_tp,
            &text_tree_explain_id,
            &explain_id,
        )?
        else {
            return Ok(None);
        };

        for &idx in &flat_op.children_idx {
            if let Some(sub) =
                self.explain_op_recursively_in_json_format(ctx, &flats.0[idx], flats)?
            {
                cur.sub_operators.push(sub);
            }
        }
        Ok(Some(cur))
    }

    // go: Explain.explainFlatOpInRowFormat L1 [M-CTX]
    fn explain_flat_op_in_row_format(
        &self,
        ctx: &PlanCtx<'_>,
        flat_op: &FlatOperator,
        rows: &mut ExplainRendered,
    ) -> Result<(), Error> {
        let task_tp = if flat_op.is_root {
            "root".to_owned()
        } else {
            format!("{}[{}]", flat_op.req_type.name(), flat_op.store_type.name())
        };
        let explain_id = format!(
            "{}{}",
            flat_op.origin.explain_id(Some(ctx.vars.stmt_ctx())),
            flat_op.label.as_str()
        );
        let text_tree_explain_id = pretty_identifier(
            &explain_id,
            &flat_op.text_tree_indent,
            flat_op.is_last_child,
        );
        self.prepare_operator_info(ctx, &flat_op.origin, &task_tp, &text_tree_explain_id, rows)
    }

    /// prepareOperatorInfo generates the following information for every plan:
    /// operator id, estimated rows, task type, access object and other operator info.
    // go: Explain.prepareOperatorInfo L2 (the runtime columns of getRuntimeInfoStr are left empty and filled by ExplainRendered::finish)
    fn prepare_operator_info(
        &self,
        ctx: &PlanCtx<'_>,
        p: &PhysicalPlanRef,
        task_type: &str,
        id: &str,
        out: &mut ExplainRendered,
    ) -> Result<(), Error> {
        if p.explain_id(Some(ctx.vars.stmt_ctx())) == "_0" {
            return Ok(());
        }

        let (est_rows, est_cost, cost_formula, access_object, operator_info) =
            self.get_operator_info(ctx, p.as_ref(), id)?;

        // The format as the non-ANALYZE path has compared it (lower case).
        let fmt = self.format.to_lowercase();
        let mut row;
        if self.analyze || self.runtime_stats_coll.is_some() {
            row = vec![id.to_owned(), est_rows];
            if fmt == ExplainFormatVerbose
                || fmt == ExplainFormatTrueCardCost
                || fmt == ExplainFormatCostTrace
            {
                row.push(est_cost);
            }
            if fmt == ExplainFormatTrueCardCost || fmt == ExplainFormatCostTrace {
                row.push(cost_formula);
            }
            if let Some(tcc) = &mut out.true_card_cost
                && self.explain_rows.is_empty()
                && is_physical_plan(p.as_ref())
            {
                tcc.cost_slots.push((out.rows.len(), Arc::clone(p)));
            }
            // actRows, analyzeInfo, memoryInfo, diskInfo := getRuntimeInfoStr(...): filled
            // once the target plan ran.
            out.row_slots.push(RuntimeRowSlot {
                row: out.rows.len(),
                plan_id: p.id() as i64,
                act_rows_col: row.len(),
            });
            row.extend([
                String::new(),
                task_type.to_owned(),
                access_object,
                String::new(),
                operator_info,
                String::new(),
                String::new(),
            ]);
        } else {
            row = vec![id.to_owned(), est_rows];
            if fmt == ExplainFormatVerbose
                || fmt == ExplainFormatTrueCardCost
                || fmt == ExplainFormatCostTrace
            {
                row.push(est_cost);
            }
            if fmt == ExplainFormatCostTrace {
                row.push(cost_formula);
            }
            row.push(task_type.to_owned());
            row.push(access_object);
            row.push(operator_info);
        }
        out.rows.push(row);
        Ok(())
    }

    // go: Explain.prepareOperatorInfoForJSONFormat L2 (the runtime fields of getRuntimeInfoStr are filled by ExplainRendered::finish)
    fn prepare_operator_info_for_json_format(
        &self,
        ctx: &PlanCtx<'_>,
        p: &dyn PhysicalPlan,
        task_type: &str,
        id: &str,
        explain_id: &str,
    ) -> Result<Option<ExplainInfoForEncode>, Error> {
        if p.explain_id(Some(ctx.vars.stmt_ctx())) == "_0" {
            return Ok(None);
        }

        let (est_rows, _, _, access_object, operator_info) = self.get_operator_info(ctx, p, id)?;
        let mut json_row = ExplainInfoForEncode {
            id: explain_id.to_owned(),
            est_rows,
            task_type: task_type.to_owned(),
            access_object,
            operator_info,
            ..Default::default()
        };

        if self.analyze || self.runtime_stats_coll.is_some() {
            // jsonRow.ActRows, jsonRow.ExecuteInfo, jsonRow.MemoryInfo, jsonRow.DiskInfo =
            // getRuntimeInfoStr(...): filled once the target plan ran.
            json_row.runtime_plan_id = Some(p.id() as i64);
        }
        Ok(Some(json_row))
    }

    // go: Explain.getOperatorInfo L1 [M-CTX]
    fn get_operator_info(
        &self,
        ctx: &PlanCtx<'_>,
        p: &dyn PhysicalPlan,
        id: &str,
    ) -> Result<(String, String, String, String, String), Error> {
        // For `explain for connection` statement, `e.ExplainRows` will be set.
        for row in &self.explain_rows {
            if row.len() < 5 {
                panic!("should never happen");
            }
            if row[0] == id {
                return Ok((
                    row[1].clone(),
                    "N/A".to_owned(),
                    "N/A".to_owned(),
                    row[3].clone(),
                    row[4].clone(),
                ));
            }
        }

        let is_physical_plan = is_physical_plan(p);
        let mut est_rows = "N/A".to_owned();
        let mut est_cost = "N/A".to_owned();
        let mut cost_formula = "N/A".to_owned();
        if is_physical_plan {
            est_rows = format_float(p.get_est_row_count_for_display(), b'f', 2, 64);
            let opt = new_default_plan_cost_option();
            if ctx.vars.cost_model_version == MODEL_VER2 {
                let cost_ver2 = p
                    .get_plan_cost_ver2(ctx, RootTaskType, &opt)
                    .unwrap_or_default();
                est_cost = format_float(cost_ver2.get_cost(), b'f', 2, 64);
                if let Some(trace) = cost_ver2.get_trace() {
                    cost_formula = trace.get_formula().to_owned();
                }
            } else {
                let plan_cost = get_plan_cost(ctx, p, RootTaskType, &opt).unwrap_or(0.0);
                est_cost = format_float(plan_cost, b'f', 2, 64);
            }
        } else if let Some(si) = p.stats_info() {
            est_rows = format_float(si.row_count, b'f', 2, 64);
        }

        // `p.(dataAccesser)`, then `p.(partitionAccesser)`: Go asserts the interfaces on the
        // concrete type. The kind tag names the type a plan of that kind has; a node of another
        // type (a test double reporting a reader kind) implements neither, so it takes Go's
        // default arm (`ExplainInfo`, no access object) instead of failing the downcast.
        let data_accesser: Option<(String, String)> = match p.kind() {
            PhysicalKind::PointGet => p.as_any().downcast_ref::<PointGetPlan>().map(|pg| {
                (
                    pg.access_object().to_string(),
                    pg.operator_info(false, &ctx.vars.enable_redact_log),
                )
            }),
            PhysicalKind::BatchPointGet => {
                p.as_any().downcast_ref::<BatchPointGetPlan>().map(|bpg| {
                    (
                        bpg.access_object().to_string(),
                        bpg.operator_info(false, &ctx.vars.enable_redact_log),
                    )
                })
            }
            PhysicalKind::TableScan => p.as_any().downcast_ref::<PhysicalTableScan>().map(|ts| {
                (
                    ts.access_object().to_string(),
                    table_scan_operator_info(ts, ctx, false),
                )
            }),
            PhysicalKind::IndexScan => p.as_any().downcast_ref::<PhysicalIndexScan>().map(|is| {
                (
                    is.access_object().to_string(),
                    index_scan_operator_info(is, ctx, false),
                )
            }),
            PhysicalKind::MemTable => p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalMemTable>()
                .map(|mt| {
                    (
                        mt.access_object().to_string(),
                        crate::core::explain::mem_table_operator_info(mt, false),
                    )
                }),
            PhysicalKind::CTE => p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalCTE>()
                .map(|cte| (cte.access_object().to_string(), cte.operator_info(false))),
            _ => None,
        };
        let (access_object, operator_info) = match data_accesser {
            Some(info) => info,
            None => {
                let any = p.as_any();
                let access_object = match p.kind() {
                    PhysicalKind::TableReader => any
                        .downcast_ref::<PhysicalTableReader>()
                        .map(|tr| tr.access_object(ctx))
                        .transpose()?
                        .map(|ao| ao.to_string()),
                    PhysicalKind::IndexReader => any
                        .downcast_ref::<PhysicalIndexReader>()
                        .map(|ir| ir.access_object(ctx))
                        .transpose()?
                        .map(|ao| ao.to_string()),
                    PhysicalKind::IndexLookUpReader => any
                        .downcast_ref::<PhysicalIndexLookUpReader>()
                        .map(|ilu| ilu.access_object(ctx))
                        .transpose()?
                        .map(|ao| ao.to_string()),
                    PhysicalKind::IndexMergeReader => any
                        .downcast_ref::<PhysicalIndexMergeReader>()
                        .map(|im| im.access_object(ctx))
                        .transpose()?
                        .map(|ao| ao.to_string()),
                    _ => None,
                };
                (access_object.unwrap_or_default(), p.explain_info(ctx))
            }
        };
        Ok((
            est_rows,
            est_cost,
            cost_formula,
            access_object,
            operator_info,
        ))
    }

    // go: Explain.prepareDotInfo L1 [M-CTX]
    fn prepare_dot_info(
        &self,
        ctx: &PlanCtx<'_>,
        p: &dyn PhysicalPlan,
        rows: &mut Vec<Vec<String>>,
    ) {
        let sc = Some(ctx.vars.stmt_ctx());
        let mut buffer = String::new();
        buffer.push_str(&format!("\ndigraph {} {{\n", p.explain_id(sc)));
        self.prepare_task_dot(ctx, p, "root", &mut buffer);
        buffer.push_str("}\n");
        rows.push(vec![buffer]);
    }

    // go: Explain.prepareTaskDot L1 [M-CTX]
    fn prepare_task_dot(
        &self,
        ctx: &PlanCtx<'_>,
        p: &dyn PhysicalPlan,
        task_tp: &str,
        buffer: &mut String,
    ) {
        let sc = Some(ctx.vars.stmt_ctx());
        buffer.push_str(&format!("subgraph cluster{}{{\n", p.id()));
        buffer.push_str("node [style=filled, color=lightgrey]\n");
        buffer.push_str("color=black\n");
        buffer.push_str(&format!("label = \"{task_tp}\"\n"));

        if p.children().is_empty() {
            if task_tp == "cop" {
                buffer.push_str(&format!("\"{}\"\n}}\n", p.explain_id(sc)));
                return;
            }
            buffer.push_str(&format!("\"{}\"\n", p.explain_id(sc)));
        }

        let mut cop_tasks: Vec<&dyn PhysicalPlan> = Vec::new();
        let mut pipelines: Vec<String> = Vec::new();

        let mut plan_queue: VecDeque<&dyn PhysicalPlan> = VecDeque::new();
        plan_queue.push_back(p);
        while let Some(cur_plan) = plan_queue.pop_front() {
            match cur_plan.kind() {
                PhysicalKind::TableReader => {
                    if let Some(cop_plan) = cur_plan.as_any().downcast_ref::<PhysicalTableReader>()
                        && let Some(tp) = &cop_plan.table_plan
                    {
                        pipelines.push(format!(
                            "\"{}\" -> \"{}\"\n",
                            cop_plan.explain_id(sc),
                            tp.explain_id(sc)
                        ));
                        cop_tasks.push(tp.as_ref());
                    }
                }
                PhysicalKind::IndexReader => {
                    if let Some(cop_plan) = cur_plan.as_any().downcast_ref::<PhysicalIndexReader>()
                        && let Some(ip) = &cop_plan.index_plan
                    {
                        pipelines.push(format!(
                            "\"{}\" -> \"{}\"\n",
                            cop_plan.explain_id(sc),
                            ip.explain_id(sc)
                        ));
                        cop_tasks.push(ip.as_ref());
                    }
                }
                PhysicalKind::IndexLookUpReader => {
                    if let Some(cop_plan) = cur_plan
                        .as_any()
                        .downcast_ref::<PhysicalIndexLookUpReader>()
                    {
                        if let Some(tp) = &cop_plan.table_plan {
                            pipelines.push(format!(
                                "\"{}\" -> \"{}\"\n",
                                cop_plan.explain_id(sc),
                                tp.explain_id(sc)
                            ));
                            cop_tasks.push(tp.as_ref());
                        }
                        if let Some(ip) = &cop_plan.index_plan {
                            pipelines.push(format!(
                                "\"{}\" -> \"{}\"\n",
                                cop_plan.explain_id(sc),
                                ip.explain_id(sc)
                            ));
                            cop_tasks.push(ip.as_ref());
                        }
                    }
                }
                PhysicalKind::IndexMergeReader => {
                    if let Some(cop_plan) =
                        cur_plan.as_any().downcast_ref::<PhysicalIndexMergeReader>()
                    {
                        for partial in &cop_plan.partial_plans {
                            pipelines.push(format!(
                                "\"{}\" -> \"{}\"\n",
                                cop_plan.explain_id(sc),
                                partial.explain_id(sc)
                            ));
                            cop_tasks.push(partial.as_ref());
                        }
                        if let Some(tp) = &cop_plan.table_plan {
                            pipelines.push(format!(
                                "\"{}\" -> \"{}\"\n",
                                cop_plan.explain_id(sc),
                                tp.explain_id(sc)
                            ));
                            cop_tasks.push(tp.as_ref());
                        }
                    }
                }
                _ => {}
            }
            for child in cur_plan.children() {
                buffer.push_str(&format!(
                    "\"{}\" -> \"{}\"\n",
                    cur_plan.explain_id(sc),
                    child.explain_id(sc)
                ));
                plan_queue.push_back(child.as_ref());
            }
        }
        buffer.push_str("}\n");

        for cop in cop_tasks {
            self.prepare_task_dot(ctx, cop, "cop", buffer);
        }

        for line in pipelines {
            buffer.push_str(&line);
        }
    }
}

/// BinaryPlanStrFromFlatPlan generates the compressed and encoded binary plan from a FlatPhysicalPlan.
///
/// An error is a boundary stub of a branch Go takes and tidb-rs cannot follow yet (the
/// cost model v1, the partitions a partitioned table reader accesses); Go's own errors are
/// handled as Go handles them (a failed `Marshal` gives "").
// go: BinaryPlanStrFromFlatPlan L1 [M-CTX]
pub fn binary_plan_str_from_flat_plan(
    explain_ctx: &PlanCtx<'_>,
    flat: Option<&FlatPhysicalPlan>,
) -> Result<String, Error> {
    let Some(binary) = binary_data_from_flat_plan(explain_ctx, flat)? else {
        return Ok(String::new());
    };
    let proto = match marshal_explain_data(&binary) {
        Ok(proto) => proto,
        Err(_) => return Ok(String::new()),
    };
    Ok(compress(&proto))
}

/// `binaryDataFromFlatPlan`; `None` is Go's nil. Go dereferences `flat` first: a nil flat
/// plan panics (the caller of the statements summary recovered the same panic in
/// `GetEncodedPlan` before).
// go: binaryDataFromFlatPlan L1 [M-CTX]
fn binary_data_from_flat_plan(
    explain_ctx: &PlanCtx<'_>,
    flat: Option<&FlatPhysicalPlan>,
) -> Result<Option<tipb::ExplainData>, Error> {
    let flat = flat.expect("runtime error: invalid memory address or nil pointer dereference");
    if flat.main.0.is_empty() {
        return Ok(None);
    }
    // Please see comments in EncodeFlatPlan() for this case.
    // We keep consistency with EncodeFlatPlan() here.
    if flat.in_execute {
        return Ok(None);
    }
    let mut res = tipb::ExplainData::default();
    let sc = explain_ctx.vars.stmt_ctx();
    for op in &flat.main.0 {
        // We assume that runtime stats are available to this plan tree if any operator in the "Main" has runtime stats.
        let (root_stats, cop_stats, _, _) = get_runtime_info(sc, i64::from(op.origin.id()), None);
        if root_stats.is_some() || cop_stats.is_some() {
            res.set_with_runtime_stats(true);
            break;
        }
    }
    res.set_main(binary_op_tree_from_flat_ops(explain_ctx, &flat.main.0)?);
    for explained_cte in &flat.ctes {
        res.mut_ctes()
            .push(binary_op_tree_from_flat_ops(explain_ctx, &explained_cte.0)?);
    }
    Ok(Some(res))
}

/// `binaryOpTreeFromFlatOps`. Go fills a slice of operators and links each to its children
/// by pointer; here the operators are filled in the same order, then each child (whose index
/// is larger than its parent's) is moved into its parent, from the last operator up.
// go: binaryOpTreeFromFlatOps L2 (children are moved into their parents instead of pointed to)
fn binary_op_tree_from_flat_ops(
    explain_ctx: &PlanCtx<'_>,
    ops: &[FlatOperator],
) -> Result<tipb::ExplainOperator, Error> {
    let mut s: Vec<Option<tipb::ExplainOperator>> = Vec::with_capacity(ops.len());
    for op in ops {
        let mut out = tipb::ExplainOperator::default();
        binary_op_from_flat_op(explain_ctx, op, &mut out)?;
        s.push(Some(out));
    }
    for i in (0..ops.len()).rev() {
        for &idx in &ops[i].children_idx {
            let child = s[idx].take().expect("an operator has one parent");
            s[i].as_mut()
                .expect("a parent comes before its children")
                .mut_children()
                .push(child);
        }
    }
    Ok(s[0].take().expect("the root operator"))
}

// go: binaryOpFromFlatOp L1 [M-CTX]
fn binary_op_from_flat_op(
    explain_ctx: &PlanCtx<'_>,
    fop: &FlatOperator,
    out: &mut tipb::ExplainOperator,
) -> Result<(), Error> {
    let sc = explain_ctx.vars.stmt_ctx();
    out.set_name(fop.origin.explain_id(Some(sc)));
    match fop.label {
        OperatorLabel::BuildSide => out.set_labels(vec![tipb::OperatorLabel::BuildSide]),
        OperatorLabel::ProbeSide => out.set_labels(vec![tipb::OperatorLabel::ProbeSide]),
        OperatorLabel::SeedPart => out.set_labels(vec![tipb::OperatorLabel::SeedPart]),
        OperatorLabel::RecursivePart => {
            out.set_labels(vec![tipb::OperatorLabel::RecursivePart]);
        }
        OperatorLabel::Empty => {}
    }
    match fop.store_type {
        kv::TiDB => out.set_store_type(tipb::StoreType::Tidb),
        kv::TiKV => out.set_store_type(tipb::StoreType::Tikv),
        kv::TiFlash => out.set_store_type(tipb::StoreType::Tiflash),
        _ => {}
    }
    if fop.is_root {
        out.set_task_type(tipb::TaskType::Root);
    } else {
        match fop.req_type {
            Cop => out.set_task_type(tipb::TaskType::Cop),
            BatchCop => out.set_task_type(tipb::TaskType::BatchCop),
            MPP => out.set_task_type(tipb::TaskType::Mpp),
            _ => {}
        }
    }

    let p = fop.origin.as_ref();
    if fop.is_physical_plan {
        // Go ignores the error of getPlanCost and keeps the cost returned with it, the zero
        // cost of every GetPlanCostVer2 that fails; a boundary stub of a branch Go takes (the
        // cost model v1) is returned instead.
        let cost = match get_plan_cost_impl(
            explain_ctx,
            p,
            RootTaskType,
            &new_default_plan_cost_option(),
        ) {
            Ok(cost) => cost,
            Err(e) if blocked_by(&e).is_some() => return Err(e),
            Err(_) => 0.0,
        };
        out.set_cost(cost);
        out.set_est_rows(p.get_est_row_count_for_display());
    } else if let Some(stats_info) = p.stats_info() {
        out.set_est_rows(stats_info.row_count);
    }

    // Runtime info
    let plan_id = i64::from(p.id());
    let (root_stats, cop_stats, mem_tracker, disk_tracker) = get_runtime_info(sc, plan_id, None);
    if let Some(root_stats) = root_stats {
        root_stats.merge_stats(|basic, groups| {
            if let Some(basic) = basic {
                out.set_root_basic_exec_info(BasicRuntimeStats::string_of(Some(basic)));
            }
            for group in groups {
                let str_ = group.string();
                if !str_.is_empty() {
                    out.mut_root_group_exec_info().push(str_);
                }
            }
        });
        out.set_act_rows(root_stats.get_act_rows() as u64);
    }
    if let Some(cop_stats) = cop_stats {
        let mut cop_stats = cop_stats.lock().unwrap_or_else(|e| e.into_inner());
        out.set_cop_exec_info(cop_stats.string());
        out.set_act_rows(cop_stats.get_act_rows() as u64);
    }
    // A tracker its executor detached at Close is still found, as in getRuntimeInfoStr.
    if let Some(mem_tracker) = mem_tracker {
        out.set_memory_bytes(mem_tracker.max_consumed());
    } else if let Some(max) = closed_tracker_max(sc.mem_tracker.as_ref(), plan_id) {
        out.set_memory_bytes(max);
    } else {
        out.set_memory_bytes(-1);
    }
    if let Some(disk_tracker) = disk_tracker {
        out.set_disk_bytes(disk_tracker.max_consumed());
    } else if let Some(max) = closed_tracker_max(sc.disk_tracker.as_ref(), plan_id) {
        out.set_disk_bytes(max);
    } else {
        out.set_disk_bytes(-1);
    }

    // Operator info and access object: dataAccesser (OperatorInfo(false), AccessObject) and
    // partitionAccesser (ExplainInfo, accessObject); the other operators' ExplainInfo. Go
    // asserts the interfaces on the concrete type (`fop.Origin.(dataAccesser)`, the type switch
    // on `fop.Origin`). The kind tag names the type a plan of that kind has; a node of another
    // type (a test double reporting a reader kind) implements neither, so it takes Go's
    // default arm instead of failing the downcast.
    let any = p.as_any();
    let data_accesser: Option<(String, Box<dyn AccessObject>)> = match p.kind() {
        PhysicalKind::PointGet => any.downcast_ref::<PointGetPlan>().map(|pg| {
            (
                pg.operator_info(false, &explain_ctx.vars.enable_redact_log),
                pg.access_object(),
            )
        }),
        PhysicalKind::BatchPointGet => any.downcast_ref::<BatchPointGetPlan>().map(|bpg| {
            (
                bpg.operator_info(false, &explain_ctx.vars.enable_redact_log),
                bpg.access_object(),
            )
        }),
        PhysicalKind::TableScan => any.downcast_ref::<PhysicalTableScan>().map(|ts| {
            (
                table_scan_operator_info(ts, explain_ctx, false),
                ts.access_object(),
            )
        }),
        PhysicalKind::IndexScan => any.downcast_ref::<PhysicalIndexScan>().map(|is| {
            (
                index_scan_operator_info(is, explain_ctx, false),
                is.access_object(),
            )
        }),
        PhysicalKind::MemTable => any
            .downcast_ref::<crate::core::physical_plans::PhysicalMemTable>()
            .map(|mt| {
                (
                    crate::core::explain::mem_table_operator_info(mt, false),
                    mt.access_object(),
                )
            }),
        PhysicalKind::CTE => any
            .downcast_ref::<crate::core::physical_plans::PhysicalCTE>()
            .map(|cte| (cte.operator_info(false), cte.access_object())),
        _ => None,
    };
    let access_object: Option<Box<dyn AccessObject>> = match data_accesser {
        Some((operator_info, ao)) => {
            out.set_operator_info(operator_info);
            Some(ao)
        }
        None => {
            out.set_operator_info(p.explain_info(explain_ctx));
            match p.kind() {
                PhysicalKind::TableReader => any
                    .downcast_ref::<PhysicalTableReader>()
                    .map(|tr| tr.access_object(explain_ctx))
                    .transpose()?,
                PhysicalKind::IndexReader => any
                    .downcast_ref::<PhysicalIndexReader>()
                    .map(|ir| ir.access_object(explain_ctx))
                    .transpose()?,
                PhysicalKind::IndexLookUpReader => any
                    .downcast_ref::<PhysicalIndexLookUpReader>()
                    .map(|ilu| ilu.access_object(explain_ctx))
                    .transpose()?,
                PhysicalKind::IndexMergeReader => any
                    .downcast_ref::<PhysicalIndexMergeReader>()
                    .map(|im| im.access_object(explain_ctx))
                    .transpose()?,
                _ => None,
            }
        }
    };
    if let Some(ao) = access_object {
        ao.set_into_pb(Some(out));
    }
    Ok(())
}

/// IsPointGetWithPKOrUniqueKeyByAutoCommit returns true when meets following conditions:
///  1. ctx is auto commit tagged
///  2. session is not InTxn
///  3. plan is point get by pk, or point get by unique index (no double read)
///
/// Keeps the `Result` return type for callers until all plan-level boundaries are retired.
// go: IsPointGetWithPKOrUniqueKeyByAutoCommit L1
pub fn is_point_get_with_pk_or_unique_key_by_auto_commit(
    vars: &SessionVars,
    mut p: &dyn PhysicalPlan,
) -> Result<bool, Error> {
    if !is_auto_commit_txn(vars) {
        return Ok(false);
    }

    // check plan
    if p.kind() == PhysicalKind::Projection
        && let Some(proj) = p.as_any().downcast_ref::<PhysicalProjection>()
    {
        p = proj.children()[0].as_ref();
    }

    match p.kind() {
        PhysicalKind::IndexReader => {
            let Some(v) = p.as_any().downcast_ref::<PhysicalIndexReader>() else {
                return Ok(false);
            };
            let index_scan = v.index_plans[0]
                .as_any()
                .downcast_ref::<PhysicalIndexScan>()
                .expect("interface conversion: base.PhysicalPlan is not *core.PhysicalIndexScan");
            Ok(index_scan.is_point_get_by_unique_key(&vars.stmt_ctx().type_ctx()))
        }
        PhysicalKind::TableReader => {
            let Some(v) = p.as_any().downcast_ref::<PhysicalTableReader>() else {
                return Ok(false);
            };
            let Some(table_scan) = v.table_plans[0]
                .as_any()
                .downcast_ref::<PhysicalTableScan>()
            else {
                return Ok(false);
            };
            let is_point_range = table_scan.ranges.len() == 1
                && table_scan.ranges[0].is_point_non_nullable(&vars.stmt_ctx().type_ctx());
            if !is_point_range {
                return Ok(false);
            }
            let mut pk_length = 1usize;
            if table_scan.table.is_common_handle {
                let pk_idx = find_primary_index(&table_scan.table)
                    .expect("runtime error: invalid memory address or nil pointer dereference");
                pk_length = pk_idx.columns.as_deref().map_or(0, <[_]>::len);
            }
            Ok(table_scan.ranges[0].low_val.len() == pk_length)
        }
        PhysicalKind::PointGet => {
            let Some(v) = p.as_any().downcast_ref::<PointGetPlan>() else {
                return Ok(false);
            };
            // If the PointGetPlan needs to read data using unique index (double read), we
            // can't use max uint64, because using math.MaxUint64 can't guarantee repeatable-read
            // and the data and index would be inconsistent!
            // If the PointGetPlan needs to read data from Cache Table, we can't use max uint64,
            // because math.MaxUint64 always make cacheData invalid.
            let no_second_read = v
                .index_info
                .as_ref()
                .is_none_or(|i| i.primary && v.tbl_info.is_common_handle);
            if !no_second_read {
                return Ok(false);
            }
            if v.tbl_info.table_cache_status_type != TableCacheStatusDisable {
                return Ok(false);
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// IsAutoCommitTxn checks if session is in autocommit mode and not InTxn
/// used for fast plan like point get
// go: IsAutoCommitTxn L1
pub fn is_auto_commit_txn(vars: &SessionVars) -> bool {
    vars.is_autocommit() && !vars.in_txn()
}

#[cfg(test)]
mod runtime_info_tests {
    use std::sync::Arc;

    use tidb_base::kv::TiKV;
    use tidb_execdetails::clientgo::TimeDetail;
    use tidb_execdetails::execdetails::{RURuntimeStats, RuntimeStatsColl};
    use tidb_memory::tracker::new_tracker;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tipb::ExecutorExecutionSummary;

    use super::get_runtime_info_str;

    fn summary(rows: u64) -> ExecutorExecutionSummary {
        let mut s = ExecutorExecutionSummary::default();
        s.set_time_processed_ns(2_000_000);
        s.set_num_produced_rows(rows);
        s.set_num_iterations(3);
        s
    }

    /// Go `getRuntimeInfoStr`: no collection at all; no stats of the plan; root stats only;
    /// cop stats only; both (the cop rows win); and the memory / disk trackers labelled with
    /// the plan id (found or `N/A`).
    #[test]
    fn runtime_info_str_of_each_combination() {
        let mut sc = new_stmt_ctx();
        // No collection: all empty (Go returns the zero values).
        assert_eq!(
            get_runtime_info_str(&sc, 1, None),
            (String::new(), String::new(), String::new(), String::new())
        );

        let coll = RuntimeStatsColl::new(None);
        sc.runtime_stats_coll = Some(Arc::clone(&coll));
        let na = |s: &str| {
            (
                s.to_owned(),
                String::new(),
                "N/A".to_owned(),
                "N/A".to_owned(),
            )
        };
        // No stats of the plan.
        assert_eq!(get_runtime_info_str(&sc, 1, None), na("0"));

        // Root stats only.
        coll.get_basic_runtime_stats(2).record(1_500_000, 5);
        coll.register_stats(
            2,
            Box::new(RURuntimeStats {
                ru_details: Some(Default::default()),
            }),
        );
        assert_eq!(
            get_runtime_info_str(&sc, 2, None),
            (
                "5".to_owned(),
                "time:1.5ms, loops:1, RU:0.00".to_owned(),
                "N/A".to_owned(),
                "N/A".to_owned()
            )
        );

        // Cop stats only.
        coll.record_one_cop_task(3, TiKV, &summary(7));
        let cop_str = coll.get_cop_stats(3).unwrap().lock().unwrap().string();
        assert_eq!(
            get_runtime_info_str(&sc, 3, None),
            (
                "7".to_owned(),
                cop_str.clone(),
                "N/A".to_owned(),
                "N/A".to_owned()
            )
        );
        assert!(
            cop_str.starts_with("tikv_task:{time:2ms, loops:3}"),
            "{cop_str}"
        );

        // Both: ", " joins them and the cop rows are actRows.
        coll.get_basic_runtime_stats(3).record(1_000, 1);
        coll.record_cop_stats(3, TiKV, None, TimeDetail::default(), None);
        let cop_str = coll.get_cop_stats(3).unwrap().lock().unwrap().string();
        let (act_rows, info, _, _) = get_runtime_info_str(&sc, 3, None);
        assert_eq!(act_rows, "7");
        assert_eq!(info, format!("time:1µs, loops:1, {cop_str}"));

        // An explicit collection (Go's e.RuntimeStatsColl) wins over the statement's.
        let other = RuntimeStatsColl::new(None);
        assert_eq!(get_runtime_info_str(&sc, 2, Some(&other)), na("0"));

        // Trackers labelled with the plan id.
        let mem = new_tracker(-1, -1);
        let disk = new_tracker(-1, -1);
        let child = new_tracker(2, -1);
        child.attach_to(&mem).unwrap();
        child.consume(2048).unwrap();
        let disk_child = new_tracker(2, -1);
        disk_child.attach_to(&disk).unwrap();
        sc.mem_tracker = Some(mem);
        sc.disk_tracker = Some(disk);
        let (_, _, memory, disk) = get_runtime_info_str(&sc, 2, None);
        assert_eq!((memory.as_str(), disk.as_str()), ("2 KB", "0 Bytes"));
        let (_, _, memory, disk) = get_runtime_info_str(&sc, 3, None);
        assert_eq!((memory.as_str(), disk.as_str()), ("N/A", "N/A"));
    }

    /// The memory / disk of a tracker its executor detached at `Close` (spec D12.12 §9.2 item
    /// 11): the first closed one with the plan id; a live tracker with the plan id comes first,
    /// as Go's `SearchTrackerWithoutLock` reads the statement tracker's children.
    #[test]
    fn runtime_info_str_of_trackers_detached_at_close() {
        use tidb_memory::tracker::{LabelForSQLText, Tracker};

        let mut sc = new_stmt_ctx();
        sc.runtime_stats_coll = Some(RuntimeStatsColl::new(None));
        let mem = new_tracker(LabelForSQLText, -1);
        let disk = new_tracker(LabelForSQLText, -1);
        sc.mem_tracker = Some(Arc::clone(&mem));
        sc.disk_tracker = Some(Arc::clone(&disk));
        let close = |parent: &Arc<Tracker>, label: isize, bytes: i64| {
            let t = new_tracker(label, -1);
            t.attach_to(parent).unwrap();
            t.consume(bytes).unwrap();
            Tracker::zero_and_detach_keeping_max(&t).unwrap();
        };
        close(&mem, 4, 2048);
        close(&mem, 4, 4096);
        close(&disk, 4, 0);
        let (_, _, memory, disk_info) = get_runtime_info_str(&sc, 4, None);
        assert_eq!((memory.as_str(), disk_info.as_str()), ("2 KB", "0 Bytes"));
        // A live tracker with the label is found before the closed record.
        let live = new_tracker(4, -1);
        live.attach_to(&mem).unwrap();
        live.consume(100).unwrap();
        let (_, _, memory, _) = get_runtime_info_str(&sc, 4, None);
        assert_eq!(memory, "100 Bytes");
        // Another plan id: nothing.
        let (_, _, memory, disk_info) = get_runtime_info_str(&sc, 5, None);
        assert_eq!((memory.as_str(), disk_info.as_str()), ("N/A", "N/A"));
    }

    #[test]
    fn cost_ver2_factors_tolist_matches_go_order() {
        let factors = super::defaultVer2Factors.tolist();
        let names: Vec<&str> = factors.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "tidb_temp_table_factor",
                "tikv_scan_factor",
                "tikv_desc_scan_factor",
                "tiflash_scan_factor",
                "tidb_cpu_factor",
                "tikv_cpu_factor",
                "tiflash_cpu_factor",
                "tidb_kv_net_factor",
                "tidb_flash_net_factor",
                "tiflash_mpp_net_factor",
                "tidb_mem_factor",
                "tikv_mem_factor",
                "tiflash_mem_factor",
                "tidb_disk_factor",
                "tidb_request_factor",
            ]
        );
    }

    #[test]
    fn marshal_float_map_matches_go_json() {
        use std::collections::BTreeMap;

        let empty: BTreeMap<&str, f64> = BTreeMap::new();
        assert_eq!(super::marshal_float_map(&empty).unwrap(), "{}");

        let mut m: BTreeMap<&str, f64> = BTreeMap::new();
        m.insert("tikv_scan_factor", 100.0);
        m.insert("tidb_kv_net_factor", 0.0);
        m.insert("tidb_cpu_factor", 49.9);
        assert_eq!(
            super::marshal_float_map(&m).unwrap(),
            r#"{"tidb_cpu_factor":49.9,"tidb_kv_net_factor":0,"tikv_scan_factor":100}"#
        );

        let mut bad = BTreeMap::new();
        bad.insert("x", f64::NAN);
        assert_eq!(
            super::marshal_float_map(&bad).unwrap_err(),
            "json: unsupported value: NaN"
        );
        bad.insert("x", f64::INFINITY);
        assert_eq!(
            super::marshal_float_map(&bad).unwrap_err(),
            "json: unsupported value: +Inf"
        );
        bad.insert("x", f64::NEG_INFINITY);
        assert_eq!(
            super::marshal_float_map(&bad).unwrap_err(),
            "json: unsupported value: -Inf"
        );
    }

    struct DummyGlobalAcc;
    impl tidb_sessionctx::variable::session::GlobalVarAccessor for DummyGlobalAcc {
        fn get_global_sys_var(&self, _name: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _name: &str,
            _val: &str,
            _is_init: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _name: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _name: &str,
            _val: &str,
            _comment: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }

    #[test]
    fn true_card_cost_recalculates_without_mutating_sealed_plan_and_emits_warnings() {
        use tidb_expression::{Column, new_schema};
        use tidb_model::{ColumnInfo, TableInfo};
        use tidb_parser::model::CIStr;
        use tidb_sessionctx::exprstatic::new_expr_context;
        use tidb_sessionctx::variable::session::SessionVars;
        use tidb_statistics::HistColl;
        use tidb_types::field_type::new_field_type;

        use crate::PhysicalPlanRef;
        use crate::base::PhysicalPlan;
        use crate::core::common_plans::{Explain, ExplainFormatTrueCardCost};
        use crate::core::physical_plans::{PhysicalTableReader, PhysicalTableScan};
        use crate::core::plan_cache_heap_size::seal_plan;
        use crate::core::plan_cost_ver2::get_plan_cost;
        use crate::planctx::PlanCtx;
        use crate::property::{RootTaskType, StatsInfo};
        use crate::util::optimizetrace::new_default_plan_cost_option;

        let mut vars = SessionVars::new(Box::new(DummyGlobalAcc));
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));

        let col = Arc::new(Column {
            id: 1,
            unique_id: 1,
            ret_type: Arc::new(new_field_type(tidb_base::mysql::TypeLonglong)),
            ..Default::default()
        });
        let schema = new_schema(vec![Arc::clone(&col)]);
        let col_info = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            field_type: new_field_type(tidb_base::mysql::TypeLonglong),
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 10,
            name: CIStr::new("t"),
            columns: Some(vec![Arc::clone(&col_info)]),
            ..Default::default()
        });
        let stats = Arc::new(StatsInfo {
            row_count: 10_000.0,
            hist_coll: Some(Arc::new(HistColl::default())),
            ..Default::default()
        });
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: vec![col_info].into(),
            tbl_cols: vec![col].into(),
            db_name: CIStr::new("test"),
            store_type: TiKV,
            tbl_col_hists: Some(Arc::new(HistColl::default())),
            ..Default::default()
        }
        .init(&ctx, 0);
        ts.set_schema(schema.clone());
        ts.set_stats(Some(Arc::clone(&stats)));
        let ts_id = ts.id();
        let ts_ref: PhysicalPlanRef = Arc::new(ts);

        let mut tr = PhysicalTableReader {
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![Arc::clone(&ts_ref)],
            store_type: TiKV,
            ..Default::default()
        }
        .init(&ctx, 0);
        tr.set_schema(schema);
        tr.set_stats(Some(stats));
        let tr_id = tr.id();
        let tr_ref: PhysicalPlanRef = Arc::new(tr);

        // Compute pre-execution (estimated) cost and seal the plan tree (simulating plan cache).
        let est_cost_before = get_plan_cost(
            &ctx,
            tr_ref.as_ref(),
            RootTaskType,
            &new_default_plan_cost_option(),
        )
        .unwrap();
        let ts_cost_before = get_plan_cost(
            &ctx,
            ts_ref.as_ref(),
            RootTaskType,
            &new_default_plan_cost_option(),
        )
        .unwrap();
        seal_plan(tr_ref.as_ref());

        let mut explain = Explain {
            target_plan: Some(Arc::clone(&tr_ref)),
            format: ExplainFormatTrueCardCost.to_owned(),
            analyze: true,
            ..Default::default()
        };
        explain.prepare_schema().unwrap();
        let deferred = explain.render_result_deferred(&ctx).unwrap();

        // Populate post-execution runtime stats with actual rows = 7 (vs estRows = 10000).
        let coll = RuntimeStatsColl::new(None);
        coll.get_basic_runtime_stats(i64::from(tr_id))
            .record(1000, 7);
        coll.get_basic_runtime_stats(i64::from(ts_id))
            .record(500, 7);
        let mut sc = new_stmt_ctx();
        sc.runtime_stats_coll = Some(coll);
        let sc = Arc::new(sc);

        let rows = deferred.finish(&sc, None).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].len(), 11);
        assert_eq!(rows[0][4], "7", "root actRows");
        assert_eq!(rows[1][4], "7", "scan actRows");

        let recalc_root_cost: f64 = rows[0][2].parse().unwrap();
        assert!(
            recalc_root_cost < est_cost_before / 100.0,
            "true_card_cost ({recalc_root_cost}) must reflect 7 actual rows, not 10000 estimated ({est_cost_before})"
        );
        assert!(
            rows[0][3].contains("7"),
            "root costFormula should reference true cardinality 7: {}",
            rows[0][3]
        );
        assert!(
            rows[1][3].contains("scan(7*"),
            "scan costFormula should reference true cardinality 7: {}",
            rows[1][3]
        );

        // Original sealed plan's memos must NOT have been mutated (CLAUDE.md rule 9).
        assert_eq!(
            tr_ref.base_physical().cost.lock().plan_cost_ver2.get_cost(),
            est_cost_before
        );
        assert_eq!(
            ts_ref.base_physical().cost.lock().plan_cost_ver2.get_cost(),
            ts_cost_before
        );

        // Verify the 3 calibration warnings on sc.
        let warns: Vec<String> = sc
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        assert_eq!(warns.len(), 3, "expected 3 calibration warnings: {warns:?}");
        assert!(warns[0].starts_with("cost formula: "), "{:?}", warns[0]);
        assert!(warns[1].starts_with("factor costs: {"), "{:?}", warns[1]);
        assert!(warns[2].starts_with("factor weights: {"), "{:?}", warns[2]);
        assert!(warns[1].contains("\"tikv_scan_factor\":"), "{:?}", warns[1]);
        assert!(warns[2].contains("\"tikv_scan_factor\":"), "{:?}", warns[2]);
    }

    #[test]
    fn true_card_cost_non_physical_plan_and_cost_model_v1() {
        use tidb_base::blocked::blocked_by;
        use tidb_sessionctx::exprstatic::new_expr_context;
        use tidb_sessionctx::variable::session::SessionVars;

        use crate::core::common_plans::{Explain, ExplainFormatTrueCardCost};
        use crate::core::physical_plans::PhysicalTableScan;
        use crate::planctx::PlanCtx;

        // 1. Non-physical plan (Explain wrapping Explain) appends Go's warning.
        let mut vars = SessionVars::new(Box::new(DummyGlobalAcc));
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));
        let explain = Explain {
            target_plan: Some(Arc::new(Explain::default())),
            format: ExplainFormatTrueCardCost.to_owned(),
            analyze: true,
            ..Default::default()
        };
        let sc = Arc::new(new_stmt_ctx());
        let deferred = explain.render_result_deferred(&ctx).unwrap();
        let _rows = deferred.finish(&sc, None).unwrap();
        let warns: Vec<String> = sc
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        assert_eq!(
            warns,
            vec!["'explain format=true_card_cost' cannot support this plan"]
        );

        // 2. Cost model v1 returns EXC.B boundary error at deferred render (build time).
        let mut vars = SessionVars::new(Box::new(DummyGlobalAcc));
        vars.cost_model_version = 1;
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));
        let explain = Explain {
            target_plan: Some(Arc::new(PhysicalTableScan::default())),
            format: ExplainFormatTrueCardCost.to_owned(),
            analyze: true,
            ..Default::default()
        };
        let err = explain.render_result_deferred(&ctx).unwrap_err();
        assert_eq!(blocked_by(&err), Some("EXC.B"), "{err}");
    }
}
