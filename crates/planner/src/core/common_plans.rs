//! go-file: pkg/planner/core/common_plans.go
//!
//! Common non-relational plans (`Simple`, `Execute`, `Explain`) and the point-get autocommit
//! helpers of `pkg/planner/core/common_plans.go` (block D10.1).

#![allow(non_upper_case_globals)]

use std::collections::VecDeque;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::json::append_string_opts;
use tidb_base::gostd::strconv::format_float;
use tidb_base::mysql::{MaxBlobWidth, TypeBlob, TypeString, TypeVarchar, UnsignedFlag};
use tidb_base::texttree::pretty_identifier;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::{Column, Schema, new_schema};
use tidb_infoschema::metadef::InformationSchemaName;
use tidb_infoschema::tables::find_primary_index;
use tidb_model::TableCacheStatusDisable;
use tidb_parser::ast::{self, BeginStmt, CommitStmt, KillStmt, RollbackStmt, SetSessionStatesStmt};
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::datum::Datum;
use tidb_types::etc::FieldType;
use tidb_types::explain_format::{
    ExplainFormatBinary, ExplainFormatBrief, ExplainFormatCostTrace, ExplainFormatDOT,
    ExplainFormatHint, ExplainFormatPlanCache, ExplainFormatROW, ExplainFormatTiDBJSON,
    ExplainFormatTraditional, ExplainFormatTrueCardCost, ExplainFormatVerbose,
};
use tidb_types::field_name::{FieldName, NameSlice};
use tidb_types::field_type::default_charset_for_type;

use crate::PhysicalPlanRef;
use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::explain::{index_scan_operator_info, table_scan_operator_info};
use crate::core::flat_plan::{FlatOperator, FlatPhysicalPlan, FlatPlanTree, flatten_physical_plan};
use crate::core::physical_plans::{
    PhysicalIndexLookUpReader, PhysicalIndexReader, PhysicalIndexScan, PhysicalProjection,
    PhysicalTableReader, PhysicalTableScan,
};
use crate::core::plan_cache_utils::PlanCacheStmtRef;
use crate::core::plan_cost_ver2::get_plan_cost;
use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use crate::core::resolve::ContextRef;
use crate::physicalop::{BasePhysicalPlan, new_base_physical_plan};
use crate::planctx::PlanCtx;
use crate::property::RootTaskType;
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

/// Statements handled directly by `SimpleExec`.
#[derive(Clone, Debug)]
pub enum SimpleStmt {
    Kill(SimpleKillStmt),
    SetSessionStates(String),
    Begin(SimpleBeginStmt),
    Commit(SimpleCommitStmt),
    Rollback(SimpleRollbackStmt),
}

/// `plannercore.Simple`: non-relational utility statement plan (`KILL`, `SET SESSION_STATES`,
/// `BEGIN`, `COMMIT`, `ROLLBACK`, etc.).
// go: plannercore.Simple L2 (covers KILL, SET SESSION_STATES, BEGIN, COMMIT, ROLLBACK; USE/SET/ACL remain on their paths)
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

impl Simple {
    /// Constructs a [`Simple`] plan from an already-lowered [`SimpleStmt`].
    // glue: constructor of plannercore.Simple
    pub fn from_stmt(
        ctx: &PlanCtx<'_>,
        stmt: SimpleStmt,
        stale_txn_start_ts: u64,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Simple {
            base: new_base_physical_plan(ctx, "Simple", 0),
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
    pub fn from_kill(ctx: &PlanCtx<'_>, raw: &KillStmt) -> Simple {
        let (expr_func_name, expr_invalid) = match &raw.expr {
            None => (None, false),
            Some(ast::Expr::FuncCall(fc)) => (Some(fc.fn_name.l()), false),
            Some(_) => (None, true),
        };
        Self::from_stmt(
            ctx,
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
        ctx: &PlanCtx<'_>,
        raw: &BeginStmt,
        stale_txn_start_ts: u64,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Self::from_stmt(
            ctx,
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
    pub fn from_commit(
        ctx: &PlanCtx<'_>,
        raw: &CommitStmt,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Self::from_stmt(
            ctx,
            SimpleStmt::Commit(SimpleCommitStmt {
                completion_type: raw.completion_type,
            }),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::RollbackStmt`.
    // glue: constructor of plannercore.Simple for RollbackStmt
    pub fn from_rollback(
        ctx: &PlanCtx<'_>,
        raw: &RollbackStmt,
        resolve_ctx: Option<ContextRef>,
    ) -> Simple {
        Self::from_stmt(
            ctx,
            SimpleStmt::Rollback(SimpleRollbackStmt {
                completion_type: raw.completion_type,
                savepoint_name: raw.savepoint_name.clone(),
            }),
            0,
            resolve_ctx,
        )
    }

    /// Constructs a [`Simple`] plan from an `ast::SetSessionStatesStmt`.
    // glue: Go PlanBuilder.buildSimple / Simple constructor for SET SESSION_STATES
    pub fn from_set_session_states(ctx: &PlanCtx<'_>, raw: &SetSessionStatesStmt) -> Simple {
        Simple {
            base: new_base_physical_plan(ctx, "Simple", 0),
            schema: new_schema(Vec::new()),
            output_names: NameSlice::new(),
            stmt: SimpleStmt::SetSessionStates(raw.session_states.clone()),
            stale_txn_start_ts: 0,
            is_from_remote: false,
            is_refreshed: false,
            resolve_ctx: None,
        }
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
}

/// Execute represents prepare plan.
///
/// - `Params`: Go's `[]expression.Expression` of the arguments; the new stack's arguments are
///   the binary protocol's constants (the text protocol's `USING @var` needs the expression
///   rewriter, D09.2), so their values are kept, as `SetParameterValuesIntoSCtx` reads them.
/// - `Stmt` (Go: the prepared statement's AST, `PrepStmt.PreparedAst.Stmt`) is reached
///   through `prep_stmt`: the AST is owned by the `PlanCacheStmt`.
/// - `baseSchemaProducer`: only the output names are kept (the schema comes with the
///   physical plan, `plan`).
pub struct Execute {
    pub name: String,
    pub params: Vec<Datum>,
    pub prep_stmt: PlanCacheStmtRef,
    pub plan: Option<PhysicalPlanRef>,
    pub output_names: NameSlice,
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

/// The plan writes of building the executor of `p` and its children, on a private copy of
/// the nodes that change (see [`Explain::apply_target_build_writes`]).
// glue: the plan writes of executorBuilder.build in executorBuilder.buildExplain (N1 §3.4)
fn apply_build_writes(
    p: &mut PhysicalPlanRef,
    sc: &tidb_sessionctx::stmtctx::StatementContext,
    sql_mode: tidb_base::mysql::SQLMode,
    connection_id: u64,
) -> Result<(), Error> {
    let mut err = None;
    crate::physicalop::map_children(p, |mut child| {
        if err.is_none()
            && let Err(e) = apply_build_writes(&mut child, sc, sql_mode, connection_id)
        {
            err = Some(e);
        }
        child
    });
    if let Some(e) = err {
        return Err(e);
    }
    if let Some(bpg) = p.as_any().downcast_ref::<BatchPointGetPlan>() {
        // buildBatchPointGet: `plan.PrunePartitionsAndValues(b.sctx)`. The handles are written
        // only when the plan does not turn into a table dual (they are written last). Go does
        // write part of the plan before it returns a table dual: it resets `PartitionIdxs`
        // and drops rows with NULL from `IndexValues`. Neither is visible in EXPLAIN on this
        // path (no partition pruning yet, and a table dual prints no handles or values), so
        // the guard skipping every write for a table dual is equivalent; revisit it when
        // partition pruning lands.
        let (values, is_table_dual) =
            bpg.prune_partitions_and_values(sc, sql_mode, connection_id)?;
        if !is_table_dual {
            crate::physicalop::make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<BatchPointGetPlan>()
                .expect("a copy of a batch point get")
                .set_pruned_values(values);
        }
    }
    Ok(())
}

/// Helper matching Go `buildColumnWithName` (`pkg/planner/core/planbuilder.go:3603`) for EXPLAIN
/// schema columns.
// glue: helper matching buildColumnWithName for Explain.prepareSchema
fn build_explain_column_with_name(
    table_name: &str,
    name: &str,
    tp: u8,
    size: isize,
) -> (Arc<Column>, Arc<FieldName>) {
    let (mut cs, mut cl) = default_charset_for_type(tp);
    let mut flag = UnsignedFlag;
    if tp == TypeVarchar || tp == TypeBlob {
        cs = "utf8mb4";
        cl = "utf8mb4_bin";
        flag = 0;
    }
    let mut field_type = FieldType::default();
    field_type.set_type(tp);
    field_type.set_charset(cs);
    field_type.set_collate(cl);
    field_type.set_flen(size);
    field_type.set_flag(flag);
    let col = Arc::new(Column {
        ret_type: Arc::new(field_type),
        ..Default::default()
    });
    let field_name = Arc::new(FieldName {
        db_name: InformationSchemaName.clone(),
        tbl_name: CIStr::new(table_name),
        col_name: CIStr::new(name),
        ..Default::default()
    });
    (col, field_name)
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
    pub format: String,
    pub analyze: bool,
    pub runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,

    /// Optional pre-rendered rows (`None` before rendering, matching Go `Rows == nil`).
    pub rows: Option<Vec<Vec<String>>>,
    /// Pre-captured rows for `EXPLAIN FOR CONNECTION`.
    pub explain_rows: Vec<Vec<String>>,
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
            let (col, name) =
                build_explain_column_with_name("", field_name, TypeString, MaxBlobWidth);
            cols.push(col);
            names.push(name);
        }
        self.set_schema(new_schema(cols));
        self.output_names = names;
        Ok(())
    }

    /// Go's `executorBuilder.buildExplain` builds the executor of the target plan even when
    /// it does not run it ("to get partition pruning"), and building writes into the plan
    /// that `RenderResult` then shows: a batch point get keeps only its de-duplicated handles
    /// and the index values that match a row (`PrunePartitionsAndValues`, written by
    /// `buildBatchPointGet`). The target plan may be shared (the instance plan cache, N1
    /// §3.4), so this writes a private copy of the nodes that change (copy-on-write), which
    /// the EXPLAIN executor renders. A building error is the EXPLAIN's error, as Go's
    /// `b.err`. Children are visited before their parent, as Go's builders build the child
    /// executor first.
    ///
    /// Only the batch point get's writes are made: the other plan writes of Go's builders
    /// are not ported yet (the point get's `PrunePartitions`, issue #809).
    // glue: the plan writes of executorBuilder.build(v.TargetPlan) in executorBuilder.buildExplain (N1 §3.4: a private copy is written)
    pub fn apply_target_build_writes(
        &mut self,
        sc: &tidb_sessionctx::stmtctx::StatementContext,
        sql_mode: tidb_base::mysql::SQLMode,
        connection_id: u64,
    ) -> Result<(), Error> {
        let Some(target_plan) = &mut self.target_plan else {
            return Ok(());
        };
        apply_build_writes(target_plan, sc, sql_mode, connection_id)
    }

    /// RenderResult renders the explain result as specified format.
    ///
    /// Takes `&self` and returns the rendered rows rather than mutating `self.rows`, keeping
    /// shared plans immutable (N13 / CLAUDE.md rule 9).
    // go: Explain.RenderResult L2 (returns rows without mutating shared Explain plan; EXPLAIN ANALYZE / hint / binary formats are boundary stubs)
    pub fn render_result(&self, ctx: &PlanCtx<'_>) -> Result<Vec<Vec<String>>, Error> {
        if self.analyze {
            return Err(blocked("D12.12", "EXPLAIN ANALYZE"));
        }
        let Some(target_plan) = &self.target_plan else {
            return Ok(Vec::new());
        };
        let mut rows = self.rows.clone().unwrap_or_default();
        match self.format.to_lowercase().as_str() {
            ExplainFormatROW
            | ExplainFormatBrief
            | ExplainFormatVerbose
            | ExplainFormatTrueCardCost
            | ExplainFormatCostTrace
            | ExplainFormatPlanCache => {
                if (self.rows.is_none() || self.analyze)
                    && let Some(flat) = flatten_physical_plan(Some(target_plan), true)
                {
                    self.explain_flat_plan_in_row_format(ctx, &flat, &mut rows)?;
                }
            }
            ExplainFormatDOT => {
                self.prepare_dot_info(ctx, target_plan.as_ref(), &mut rows);
            }
            ExplainFormatHint => {
                return Err(blocked(
                    "D13.3",
                    "EXPLAIN FORMAT='hint' (GenHintsFromFlatPlan)",
                ));
            }
            ExplainFormatBinary => {
                return Err(blocked(
                    "D10.9",
                    "EXPLAIN FORMAT='binary' (BinaryPlanStrFromFlatPlan)",
                ));
            }
            ExplainFormatTiDBJSON => {
                let encodes = match flatten_physical_plan(Some(target_plan), true) {
                    Some(flat) => self.explain_flat_plan_in_json_format(ctx, &flat)?,
                    None => None,
                };
                let str_s = json_to_string(encodes.as_deref())?;
                rows.push(vec![str_s]);
            }
            _ => {
                return Err(errors::errorf(
                    "explain format '%s' is not supported now",
                    &[Arg::go_string(self.format.as_bytes().to_vec())],
                ));
            }
        }
        Ok(rows)
    }

    // go: Explain.explainFlatPlanInRowFormat L1 [M-CTX]
    fn explain_flat_plan_in_row_format(
        &self,
        ctx: &PlanCtx<'_>,
        flat: &FlatPhysicalPlan,
        rows: &mut Vec<Vec<String>>,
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
        rows: &mut Vec<Vec<String>>,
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
        self.prepare_operator_info(
            ctx,
            flat_op.origin.as_ref(),
            &task_tp,
            &text_tree_explain_id,
            rows,
        )
    }

    /// prepareOperatorInfo generates the following information for every plan:
    /// operator id, estimated rows, task type, access object and other operator info.
    // go: Explain.prepareOperatorInfo L2 (non-ANALYZE only; EXPLAIN ANALYZE runtime stats come with D12.12)
    fn prepare_operator_info(
        &self,
        ctx: &PlanCtx<'_>,
        p: &dyn PhysicalPlan,
        task_type: &str,
        id: &str,
        rows: &mut Vec<Vec<String>>,
    ) -> Result<(), Error> {
        if p.explain_id(Some(ctx.vars.stmt_ctx())) == "_0" {
            return Ok(());
        }

        let (est_rows, est_cost, cost_formula, access_object, operator_info) =
            self.get_operator_info(ctx, p, id)?;

        if self.analyze || self.runtime_stats_coll.is_some() {
            return Err(blocked("D12.12", "EXPLAIN ANALYZE runtime stats"));
        }

        let mut row = vec![id.to_owned(), est_rows];
        let fmt = self.format.to_lowercase();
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
        rows.push(row);
        Ok(())
    }

    // go: Explain.prepareOperatorInfoForJSONFormat L2 (non-ANALYZE only; EXPLAIN ANALYZE runtime stats come with D12.12)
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
        if self.analyze || self.runtime_stats_coll.is_some() {
            return Err(blocked("D12.12", "EXPLAIN ANALYZE runtime stats"));
        }
        Ok(Some(ExplainInfoForEncode {
            id: explain_id.to_owned(),
            est_rows,
            task_type: task_type.to_owned(),
            access_object,
            operator_info,
            ..Default::default()
        }))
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

        let is_physical_plan = !matches!(p.kind(), PhysicalKind::Explain | PhysicalKind::Simple);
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

        let (access_object, operator_info) = match p.kind() {
            // dataAccesser implementations
            PhysicalKind::PointGet => {
                let pg = p
                    .as_any()
                    .downcast_ref::<PointGetPlan>()
                    .expect("PhysicalKind::PointGet must be PointGetPlan");
                (
                    pg.access_object().to_string(),
                    pg.operator_info(false, &ctx.vars.enable_redact_log),
                )
            }
            PhysicalKind::BatchPointGet => {
                let bpg = p
                    .as_any()
                    .downcast_ref::<BatchPointGetPlan>()
                    .expect("PhysicalKind::BatchPointGet must be BatchPointGetPlan");
                (bpg.access_object().to_string(), bpg.operator_info(false))
            }
            PhysicalKind::TableScan => {
                let ts = p
                    .as_any()
                    .downcast_ref::<PhysicalTableScan>()
                    .expect("PhysicalKind::TableScan must be PhysicalTableScan");
                (
                    ts.access_object().to_string(),
                    table_scan_operator_info(ts, ctx, false),
                )
            }
            PhysicalKind::IndexScan => {
                let is = p
                    .as_any()
                    .downcast_ref::<PhysicalIndexScan>()
                    .expect("PhysicalKind::IndexScan must be PhysicalIndexScan");
                (
                    is.access_object().to_string(),
                    index_scan_operator_info(is, ctx, false),
                )
            }
            PhysicalKind::MemTable => {
                let mt = p
                    .as_any()
                    .downcast_ref::<crate::core::physical_plans::PhysicalMemTable>()
                    .expect("PhysicalKind::MemTable must be PhysicalMemTable");
                (
                    mt.access_object().to_string(),
                    crate::core::explain::mem_table_operator_info(mt, false),
                )
            }
            // partitionAccesser implementations
            PhysicalKind::TableReader => {
                let tr = p
                    .as_any()
                    .downcast_ref::<PhysicalTableReader>()
                    .expect("PhysicalKind::TableReader must be PhysicalTableReader");
                (tr.access_object(ctx)?.to_string(), tr.explain_info(ctx))
            }
            PhysicalKind::IndexReader => {
                let ir = p
                    .as_any()
                    .downcast_ref::<PhysicalIndexReader>()
                    .expect("PhysicalKind::IndexReader must be PhysicalIndexReader");
                (ir.access_object(ctx)?.to_string(), ir.explain_info(ctx))
            }
            PhysicalKind::IndexLookUpReader => {
                let ilu = p
                    .as_any()
                    .downcast_ref::<PhysicalIndexLookUpReader>()
                    .expect("PhysicalKind::IndexLookUpReader must be PhysicalIndexLookUpReader");
                (ilu.access_object(ctx)?.to_string(), ilu.explain_info(ctx))
            }
            _ => (String::new(), p.explain_info(ctx)),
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

    // go: Explain.prepareTaskDot L2 (IndexMergeReader is outside VS1+VS2)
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
