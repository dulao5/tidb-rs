//! Plan-aware shadow read comparison, `rulings.toml` / `T1` alignment, bounded mismatch ring
//! buffer, JSONL writer, and Prometheus metrics (`specs/tiproxy-shadow-reads/brief.md`
//! §3.3.3 & §3.3.4).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use regex::Regex;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use tidb_base::{errno, mysql};
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_model::{StatePublic, TableInfo};
use tidb_parser::ast;
use tidb_planner::base::{PhysicalKind, PhysicalPlan};
use tidb_planner::core::common_plans::Explain;
use tidb_planner::core::physical_plans::{
    NominalSort, PhysicalHashAgg, PhysicalIndexLookUpReader, PhysicalIndexMergeReader,
    PhysicalIndexReader, PhysicalIndexScan, PhysicalProjection, PhysicalSelection, PhysicalSort,
    PhysicalStreamAgg, PhysicalTableReader, PhysicalTableScan, PhysicalTopN,
};
use tidb_session::ExternalReadClassification;
use tidb_sessiontxn::sctx::ExternalReadTs;
use time::OffsetDateTime;

use crate::shadow::{
    SHADOW_PROTO_MODE_BINARY, SHADOW_RESULT_KIND_ERR, SHADOW_RESULT_KIND_OK,
    SHADOW_RESULT_KIND_RESULT_SET, ShadowCompareHandler, ShadowExecInput, ShadowExecOutcome,
    SortKeyItem, WireDigest, ast_stmt_any_expr, is_shadow_unsupported_error,
};

/// Embedded repository divergence ledger (`docs/testing/rulings.toml`).
const BUILT_IN_RULINGS_TOML: &str = include_str!("../../../docs/testing/rulings.toml");

/// Embedded prototype-not-supported regex list (`tools/ab/prototype-not-supported.txt`, tolerance `T1`).
const BUILT_IN_T1_PATTERNS: &str = include_str!("../../../tools/ab/prototype-not-supported.txt");

/// Default bounded capacity for [`ShadowMismatchBuffer`].
pub const DEFAULT_SHADOW_MISMATCH_BUFFER_SIZE: usize = 1000;

/// Default maximum records returned by `GET /shadow/mismatches` when `?limit=` is omitted.
pub const DEFAULT_SHADOW_MISMATCH_QUERY_LIMIT: usize = 100;

/// Default per-file byte threshold for rotating `--shadow-mismatch-log` (64 MiB).
pub const DEFAULT_SHADOW_MISMATCH_LOG_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Default maximum rotated backup files retained alongside `--shadow-mismatch-log` (`.1`..`.4`).
pub const DEFAULT_SHADOW_MISMATCH_LOG_MAX_BACKUPS: usize = 4;

/// Ordering requirement inferred from an immutable [`PhysicalPlan`] tree (`brief.md` §3.3.3 #4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanOrderMode {
    /// Exact row order is guaranteed (point get, table dual, scalar agg, `Simple`/`Explain`,
    /// or `ORDER BY` covering a primary / non-null unique key).
    StrictOrdered,
    /// Top-level `ORDER BY` without `LIMIT` whose sort keys do not cover a unique key.
    /// Multiset must match, and all streamed rows must obey local `ORDER BY` monotonicity
    /// (`mismatch_order` on violation, `tie_or_order_diff` when monotonic with differing ties).
    TiedOrderBy,
    /// Unordered result set (multiset + row count comparison).
    Unordered,
}

/// Static analysis of a query's immutable [`PhysicalPlan`] and SQL AST for shadow classification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanAnalysis {
    pub order_mode: PlanOrderMode,
    pub has_nondeterministic_func: bool,
    pub has_nondeterministic_limit: bool,
    pub explain_brief: String,
}

/// Returns `true` if `name_lower` (ASCII lowercase) is a non-deterministic or session-context
/// scalar function per `brief.md` §3.3.3 #3 and `docs/testing/result-comparison.md` §5.
// glue: non-deterministic function classifier for shadow comparison
pub fn is_nondeterministic_func_name(name_lower: &str, arg_count: usize) -> bool {
    match name_lower {
        "now"
        | "current_timestamp"
        | "localtime"
        | "localtimestamp"
        | "utc_timestamp"
        | "utc_date"
        | "utc_time"
        | "curdate"
        | "current_date"
        | "curtime"
        | "current_time"
        | "sysdate"
        | "rand"
        | "uuid"
        | "uuid_short"
        | "uuid_v7"
        | "random_bytes"
        | "sleep"
        | "connection_id"
        | "user"
        | "current_user"
        | "session_user"
        | "system_user"
        | "version"
        | "tidb_version"
        | "benchmark"
        | "last_insert_id"
        | "found_rows"
        | "row_count"
        | "current_role"
        | "current_resource_group"
        | "is_free_lock"
        | "is_used_lock" => true,
        // `UNIX_TIMESTAMP()` with 0 arguments reads the current wall clock; with 1 argument it
        // deterministically converts its input timestamp.
        "unix_timestamp" => arg_count == 0,
        _ => false,
    }
}

// glue: checks whether a planner ExprRef tree contains any non-deterministic scalar function
fn planner_expr_has_nondeterministic_func(expr: &ExprRef) -> bool {
    match expr.as_ref() {
        Expr::ScalarFunction(sf) => {
            if is_nondeterministic_func_name(sf.func_name.l.as_str(), sf.get_args().len()) {
                return true;
            }
            sf.get_args()
                .iter()
                .any(planner_expr_has_nondeterministic_func)
        }
        Expr::Column(_)
        | Expr::CorrelatedColumn(_)
        | Expr::Constant(_)
        | Expr::ScalarSubQuery(_) => false,
    }
}

// glue: checks whether any expression inside a PhysicalPlan tree invokes a non-deterministic func
fn physical_plan_has_nondeterministic_func(plan: &dyn PhysicalPlan) -> bool {
    let here = match plan.kind() {
        PhysicalKind::Projection => plan
            .as_any()
            .downcast_ref::<PhysicalProjection>()
            .is_some_and(|p| p.exprs.iter().any(planner_expr_has_nondeterministic_func)),
        PhysicalKind::Selection => plan
            .as_any()
            .downcast_ref::<PhysicalSelection>()
            .is_some_and(|s| {
                s.conditions
                    .iter()
                    .any(planner_expr_has_nondeterministic_func)
            }),
        PhysicalKind::Sort => plan
            .as_any()
            .downcast_ref::<PhysicalSort>()
            .is_some_and(|s| {
                s.by_items
                    .iter()
                    .any(|it| planner_expr_has_nondeterministic_func(&it.expr))
            }),
        PhysicalKind::NominalSort => plan
            .as_any()
            .downcast_ref::<NominalSort>()
            .is_some_and(|s| {
                s.by_items
                    .iter()
                    .any(|it| planner_expr_has_nondeterministic_func(&it.expr))
            }),
        PhysicalKind::TopN => plan
            .as_any()
            .downcast_ref::<PhysicalTopN>()
            .is_some_and(|t| {
                t.by_items
                    .iter()
                    .any(|it| planner_expr_has_nondeterministic_func(&it.expr))
            }),
        PhysicalKind::HashAgg => plan
            .as_any()
            .downcast_ref::<PhysicalHashAgg>()
            .is_some_and(|a| {
                a.base_agg
                    .group_by_items
                    .iter()
                    .any(planner_expr_has_nondeterministic_func)
                    || a.base_agg
                        .agg_funcs
                        .iter()
                        .any(|af| af.args.iter().any(planner_expr_has_nondeterministic_func))
            }),
        PhysicalKind::StreamAgg => plan
            .as_any()
            .downcast_ref::<PhysicalStreamAgg>()
            .is_some_and(|a| {
                a.base_agg
                    .group_by_items
                    .iter()
                    .any(planner_expr_has_nondeterministic_func)
                    || a.base_agg
                        .agg_funcs
                        .iter()
                        .any(|af| af.args.iter().any(planner_expr_has_nondeterministic_func))
            }),
        PhysicalKind::Explain => plan
            .as_any()
            .downcast_ref::<Explain>()
            .and_then(|e| e.target_plan.as_deref())
            .is_some_and(physical_plan_has_nondeterministic_func),
        _ => false,
    };
    here || plan
        .children()
        .iter()
        .any(|c| physical_plan_has_nondeterministic_func(c.as_dyn()))
}

// glue: checks raw SQL AST for non-deterministic functions (catches constant-folded NOW()/VERSION())
fn raw_sql_has_nondeterministic_func(raw_sql: &str) -> bool {
    if raw_sql.is_empty() {
        return false;
    }
    let Ok(parsed) =
        tidb_parser::Parser::new().parse(raw_sql, &tidb_parser::ParseOptions::default())
    else {
        return false;
    };
    parsed.stmts.iter().any(|stmt| {
        ast_stmt_any_expr(stmt, &mut |expr| match expr {
            ast::Expr::FuncCall(f) => {
                is_nondeterministic_func_name(f.fn_name.l().as_str(), f.args.len())
            }
            _ => false,
        })
    })
}

// glue: derives non-null unique key column `unique_id` sets directly from `TableInfo` + `Schema`
// (covers real compiled plans where `BuildKeySolver` did not run because `FlagBuildKeyInfo` was unset)
fn table_unique_keys_in_schema(table: &TableInfo, schema: &Schema) -> Vec<HashSet<i64>> {
    let mut keys = Vec::new();
    let col_id_to_uid: HashMap<i64, i64> = schema
        .columns
        .iter()
        .filter(|c| c.id != 0)
        .map(|c| (c.id, c.unique_id))
        .collect();
    if col_id_to_uid.is_empty() {
        return keys;
    }

    let table_cols = table.columns.as_deref().unwrap_or(&[]);
    if table.pk_is_handle {
        for ci in table_cols {
            if (ci.field_type.get_flag() & mysql::PriKeyFlag) != 0
                && let Some(&uid) = col_id_to_uid.get(&ci.id)
            {
                let mut set = HashSet::with_capacity(1);
                set.insert(uid);
                keys.push(set);
            }
        }
    }

    for idx in table.indices.as_deref().unwrap_or(&[]) {
        if idx.state != StatePublic || (!idx.primary && !idx.unique) {
            continue;
        }
        let idx_cols = idx.columns.as_deref().unwrap_or(&[]);
        if idx_cols.is_empty() {
            continue;
        }
        let mut set = HashSet::with_capacity(idx_cols.len());
        let mut all_valid = true;
        for ic in idx_cols {
            if ic.length != -1 {
                all_valid = false;
                break;
            }
            let Some(ci) = usize::try_from(ic.offset)
                .ok()
                .and_then(|o| table_cols.get(o))
            else {
                all_valid = false;
                break;
            };
            if !idx.primary && (ci.field_type.get_flag() & mysql::NotNullFlag) == 0 {
                all_valid = false;
                break;
            }
            let Some(&uid) = col_id_to_uid.get(&ci.id) else {
                all_valid = false;
                break;
            };
            set.insert(uid);
        }
        if all_valid && !set.is_empty() {
            keys.push(set);
        }
    }
    keys
}

// glue: checks whether an `IndexInfo` is a primary key or non-prefix NOT NULL unique index
fn index_is_strictly_unique(table: &TableInfo, idx: &tidb_model::IndexInfo) -> bool {
    if idx.primary {
        return true;
    }
    if !idx.unique {
        return false;
    }
    let idx_cols = idx.columns.as_deref().unwrap_or(&[]);
    if idx_cols.is_empty() {
        return false;
    }
    let table_cols = table.columns.as_deref().unwrap_or(&[]);
    idx_cols.iter().all(|ic| {
        ic.length == -1
            && usize::try_from(ic.offset)
                .ok()
                .and_then(|o| table_cols.get(o))
                .is_some_and(|ci| (ci.field_type.get_flag() & mysql::NotNullFlag) != 0)
    })
}

// glue: checks whether top-level SQL `ORDER BY` column names cover a non-null unique key of `table`
// (handles TiKV secondary index scans satisfying `ORDER BY k, pk_id` via appended handle).
// Assumption: only called when a keep-order `IndexScan` is the top-level leaf reader (no derived
// table or alias-shadowing expression projection between the scan and the ORDER BY).
fn sql_order_by_covers_table_unique_key(raw_sql: &str, table: &TableInfo) -> bool {
    if raw_sql.is_empty() {
        return false;
    }
    let Ok(parsed) =
        tidb_parser::Parser::new().parse(raw_sql, &tidb_parser::ParseOptions::default())
    else {
        return false;
    };
    let Some(stmt) = parsed.stmts.first() else {
        return false;
    };
    let order_by = match stmt {
        ast::Stmt::Select(sel) => sel.order_by.as_deref(),
        ast::Stmt::SetOpr(opr) => opr.order_by.as_deref(),
        _ => None,
    };
    let Some(order_by) = order_by else {
        return false;
    };
    let order_col_names: HashSet<String> = order_by
        .items
        .iter()
        .filter_map(|it| match &it.expr {
            ast::Expr::Column(c) => Some(c.name.l()),
            _ => None,
        })
        .collect();
    if order_col_names.is_empty() {
        return false;
    }

    let table_cols = table.columns.as_deref().unwrap_or(&[]);
    if table.pk_is_handle
        && table_cols.iter().any(|ci| {
            (ci.field_type.get_flag() & mysql::PriKeyFlag) != 0
                && order_col_names.contains(ci.name.l.as_str())
        })
    {
        return true;
    }
    for idx in table.indices.as_deref().unwrap_or(&[]) {
        if idx.state != StatePublic || !index_is_strictly_unique(table, idx) {
            continue;
        }
        let idx_cols = idx.columns.as_deref().unwrap_or(&[]);
        if !idx_cols.is_empty()
            && idx_cols.iter().all(|ic| {
                usize::try_from(ic.offset)
                    .ok()
                    .and_then(|o| table_cols.get(o))
                    .is_some_and(|ci| order_col_names.contains(ci.name.l.as_str()))
            })
        {
            return true;
        }
    }
    false
}

// glue: collects all known non-null unique key `unique_id` sets for `plan` (Schema::keys + TableInfo)
fn collect_plan_unique_keys(plan: &dyn PhysicalPlan) -> Vec<HashSet<i64>> {
    let mut keys: Vec<HashSet<i64>> = plan
        .schema()
        .keys
        .iter()
        .filter(|k| !k.is_empty())
        .map(|k| k.iter().map(|c| c.unique_id).collect())
        .collect();

    match plan.kind() {
        PhysicalKind::TableReader => {
            if let Some(tr) = plan.as_any().downcast_ref::<PhysicalTableReader>()
                && let Some(ts) = tr
                    .table_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
            {
                keys.extend(table_unique_keys_in_schema(&ts.table, plan.schema()));
            }
        }
        PhysicalKind::IndexReader => {
            if let Some(ir) = plan.as_any().downcast_ref::<PhysicalIndexReader>()
                && let Some(is) = ir
                    .index_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            {
                keys.extend(table_unique_keys_in_schema(&is.table, plan.schema()));
            }
        }
        PhysicalKind::IndexLookUpReader => {
            if let Some(il) = plan.as_any().downcast_ref::<PhysicalIndexLookUpReader>() {
                if let Some(ts) = il
                    .table_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
                {
                    keys.extend(table_unique_keys_in_schema(&ts.table, plan.schema()));
                } else if let Some(is) = il
                    .index_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
                {
                    keys.extend(table_unique_keys_in_schema(&is.table, plan.schema()));
                }
            }
        }
        PhysicalKind::IndexMergeReader => {
            if let Some(im) = plan.as_any().downcast_ref::<PhysicalIndexMergeReader>()
                && let Some(ts) = im
                    .table_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
            {
                keys.extend(table_unique_keys_in_schema(&ts.table, plan.schema()));
            }
        }
        PhysicalKind::TableScan => {
            if let Some(ts) = plan.as_any().downcast_ref::<PhysicalTableScan>() {
                keys.extend(table_unique_keys_in_schema(&ts.table, plan.schema()));
            }
        }
        PhysicalKind::IndexScan => {
            if let Some(is) = plan.as_any().downcast_ref::<PhysicalIndexScan>() {
                keys.extend(table_unique_keys_in_schema(&is.table, plan.schema()));
            }
        }
        PhysicalKind::Selection
        | PhysicalKind::Sort
        | PhysicalKind::NominalSort
        | PhysicalKind::TopN
        | PhysicalKind::Limit => {
            if let Some(child) = plan.children().first() {
                keys.extend(collect_plan_unique_keys(child.as_dyn()));
            }
        }
        PhysicalKind::Projection => {
            if let Some(proj) = plan.as_any().downcast_ref::<PhysicalProjection>()
                && let Some(child) = plan.children().first()
            {
                let out_cols = &plan.schema().columns;
                for ck in collect_plan_unique_keys(child.as_dyn()) {
                    let mut mapped = HashSet::with_capacity(ck.len());
                    let mut all_present = true;
                    for uid in ck {
                        if let Some(pos) = proj.exprs.iter().position(
                            |e| matches!(e.as_ref(), Expr::Column(c) if c.unique_id == uid),
                        ) {
                            let out_uid = out_cols.get(pos).map_or(uid, |oc| oc.unique_id);
                            mapped.insert(out_uid);
                        } else {
                            all_present = false;
                            break;
                        }
                    }
                    if all_present && !mapped.is_empty() {
                        keys.push(mapped);
                    }
                }
            }
        }
        PhysicalKind::HashAgg => {
            if let Some(agg) = plan.as_any().downcast_ref::<PhysicalHashAgg>()
                && !agg.base_agg.group_by_items.is_empty()
                && agg
                    .base_agg
                    .group_by_items
                    .iter()
                    .all(|e| matches!(e.as_ref(), Expr::Column(_)))
            {
                let set: HashSet<i64> = agg
                    .base_agg
                    .group_by_items
                    .iter()
                    .filter_map(|e| match e.as_ref() {
                        Expr::Column(c) => Some(c.unique_id),
                        _ => None,
                    })
                    .collect();
                if !set.is_empty() {
                    keys.push(set);
                }
            }
        }
        PhysicalKind::StreamAgg => {
            if let Some(agg) = plan.as_any().downcast_ref::<PhysicalStreamAgg>()
                && !agg.base_agg.group_by_items.is_empty()
                && agg
                    .base_agg
                    .group_by_items
                    .iter()
                    .all(|e| matches!(e.as_ref(), Expr::Column(_)))
            {
                let set: HashSet<i64> = agg
                    .base_agg
                    .group_by_items
                    .iter()
                    .filter_map(|e| match e.as_ref() {
                        Expr::Column(c) => Some(c.unique_id),
                        _ => None,
                    })
                    .collect();
                if !set.is_empty() {
                    keys.push(set);
                }
            }
        }
        _ => {}
    }

    keys
}

// glue: checks whether `by_items` cover at least one non-null unique key (`Schema::keys` or `TableInfo`)
fn by_items_cover_unique_key(
    by_items: &[tidb_planner::util::ByItems],
    plan: &dyn PhysicalPlan,
) -> bool {
    let sort_col_ids: HashSet<i64> = by_items
        .iter()
        .filter_map(|it| match it.expr.as_ref() {
            Expr::Column(c) => Some(c.unique_id),
            _ => None,
        })
        .collect();
    if sort_col_ids.is_empty() {
        return false;
    }

    collect_plan_unique_keys(plan)
        .into_iter()
        .any(|key| !key.is_empty() && key.iter().all(|uid| sort_col_ids.contains(uid)))
}

// glue: classifies ordering guaranteed by a keep-order TiKV scan/reader operator
fn index_scan_order_mode(is: &PhysicalIndexScan, raw_sql: &str) -> PlanOrderMode {
    if !is.keep_order {
        return PlanOrderMode::Unordered;
    }
    if index_is_strictly_unique(&is.table, &is.index)
        || sql_order_by_covers_table_unique_key(raw_sql, &is.table)
    {
        PlanOrderMode::StrictOrdered
    } else {
        PlanOrderMode::TiedOrderBy
    }
}

// glue: determines the ordering mode produced by a TableReader/IndexReader/IndexLookUpReader
fn reader_order_mode(plan: &dyn PhysicalPlan, raw_sql: &str) -> PlanOrderMode {
    match plan.kind() {
        PhysicalKind::TableReader => {
            if let Some(tr) = plan.as_any().downcast_ref::<PhysicalTableReader>()
                && let Some(ts) = tr
                    .table_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
                && ts.keep_order
            {
                // TiKV table scan order is by handle (PK / `_tidb_rowid`), which is strictly unique.
                return PlanOrderMode::StrictOrdered;
            }
            PlanOrderMode::Unordered
        }
        PhysicalKind::IndexReader => {
            if let Some(ir) = plan.as_any().downcast_ref::<PhysicalIndexReader>()
                && let Some(is) = ir
                    .index_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            {
                return index_scan_order_mode(is, raw_sql);
            }
            PlanOrderMode::Unordered
        }
        PhysicalKind::IndexLookUpReader => {
            if let Some(il) = plan.as_any().downcast_ref::<PhysicalIndexLookUpReader>()
                && let Some(is) = il
                    .index_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
                && (il.keep_order || is.keep_order)
            {
                if index_is_strictly_unique(&is.table, &is.index)
                    || sql_order_by_covers_table_unique_key(raw_sql, &is.table)
                {
                    return PlanOrderMode::StrictOrdered;
                }
                return PlanOrderMode::TiedOrderBy;
            }
            PlanOrderMode::Unordered
        }
        PhysicalKind::IndexMergeReader => {
            if let Some(im) = plan.as_any().downcast_ref::<PhysicalIndexMergeReader>()
                && im.keep_order
                && !im.by_items.is_empty()
            {
                let ts_unique = im
                    .table_plans
                    .first()
                    .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
                    .is_some_and(|ts| sql_order_by_covers_table_unique_key(raw_sql, &ts.table));
                if by_items_cover_unique_key(&im.by_items, plan) || ts_unique {
                    return PlanOrderMode::StrictOrdered;
                }
                return PlanOrderMode::TiedOrderBy;
            }
            PlanOrderMode::Unordered
        }
        PhysicalKind::TableScan => {
            if plan
                .as_any()
                .downcast_ref::<PhysicalTableScan>()
                .is_some_and(|ts| ts.keep_order)
            {
                PlanOrderMode::StrictOrdered
            } else {
                PlanOrderMode::Unordered
            }
        }
        PhysicalKind::IndexScan => plan
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .map_or(PlanOrderMode::Unordered, |is| {
                index_scan_order_mode(is, raw_sql)
            }),
        _ => PlanOrderMode::Unordered,
    }
}

// glue: checks whether `plan` produces at most 1 row or deterministically ordered rows
fn child_is_strictly_ordered(plan: &dyn PhysicalPlan, raw_sql: &str) -> bool {
    match plan.kind() {
        PhysicalKind::PointGet
        | PhysicalKind::TableDual
        | PhysicalKind::Simple
        | PhysicalKind::ShowNextRowID => true,
        PhysicalKind::HashAgg => plan
            .as_any()
            .downcast_ref::<PhysicalHashAgg>()
            .is_some_and(|a| a.base_agg.group_by_items.is_empty()),
        PhysicalKind::StreamAgg => plan
            .as_any()
            .downcast_ref::<PhysicalStreamAgg>()
            .is_some_and(|a| a.base_agg.group_by_items.is_empty()),
        PhysicalKind::Sort => plan
            .as_any()
            .downcast_ref::<PhysicalSort>()
            .is_some_and(|s| by_items_cover_unique_key(&s.by_items, plan)),
        PhysicalKind::NominalSort => plan
            .as_any()
            .downcast_ref::<NominalSort>()
            .is_some_and(|s| by_items_cover_unique_key(&s.by_items, plan)),
        PhysicalKind::TopN => plan
            .as_any()
            .downcast_ref::<PhysicalTopN>()
            .is_some_and(|t| by_items_cover_unique_key(&t.by_items, plan)),
        PhysicalKind::TableReader
        | PhysicalKind::IndexReader
        | PhysicalKind::IndexLookUpReader
        | PhysicalKind::IndexMergeReader
        | PhysicalKind::TableScan
        | PhysicalKind::IndexScan => {
            reader_order_mode(plan, raw_sql) == PlanOrderMode::StrictOrdered
        }
        PhysicalKind::Projection | PhysicalKind::Selection => plan
            .children()
            .first()
            .is_some_and(|c| child_is_strictly_ordered(c.as_dyn(), raw_sql)),
        _ => false,
    }
}

// glue: checks whether pushed-down coprocessor plans contain an unordered Limit or non-unique TopN
fn pushed_plans_have_nondeterministic_limit(
    reader: &dyn PhysicalPlan,
    pushed: &[tidb_planner::PhysicalPlanRef],
    raw_sql: &str,
) -> bool {
    let reader_strict = reader_order_mode(reader, raw_sql) == PlanOrderMode::StrictOrdered;
    pushed.iter().any(|p| match p.kind() {
        PhysicalKind::Limit => !reader_strict,
        PhysicalKind::TopN => !p
            .as_any()
            .downcast_ref::<PhysicalTopN>()
            .is_some_and(|t| by_items_cover_unique_key(&t.by_items, reader)),
        _ => false,
    })
}

// glue: detects any Limit or TopN without a unique-key-covering sort or strict keep-order reader
fn plan_has_nondeterministic_limit(plan: &dyn PhysicalPlan, raw_sql: &str) -> bool {
    let here = match plan.kind() {
        PhysicalKind::Limit => !plan
            .children()
            .first()
            .is_some_and(|c| child_is_strictly_ordered(c.as_dyn(), raw_sql)),
        PhysicalKind::TopN => !plan
            .as_any()
            .downcast_ref::<PhysicalTopN>()
            .is_some_and(|t| by_items_cover_unique_key(&t.by_items, plan)),
        PhysicalKind::TableReader => plan
            .as_any()
            .downcast_ref::<PhysicalTableReader>()
            .is_some_and(|tr| {
                pushed_plans_have_nondeterministic_limit(plan, &tr.table_plans, raw_sql)
            }),
        PhysicalKind::IndexReader => plan
            .as_any()
            .downcast_ref::<PhysicalIndexReader>()
            .is_some_and(|ir| {
                pushed_plans_have_nondeterministic_limit(plan, &ir.index_plans, raw_sql)
            }),
        PhysicalKind::IndexLookUpReader => plan
            .as_any()
            .downcast_ref::<PhysicalIndexLookUpReader>()
            .is_some_and(|il| {
                let reader_strict =
                    reader_order_mode(plan, raw_sql) == PlanOrderMode::StrictOrdered;
                (il.pushed_limit.is_some() && !reader_strict)
                    || pushed_plans_have_nondeterministic_limit(plan, &il.index_plans, raw_sql)
                    || pushed_plans_have_nondeterministic_limit(plan, &il.table_plans, raw_sql)
            }),
        PhysicalKind::IndexMergeReader => plan
            .as_any()
            .downcast_ref::<PhysicalIndexMergeReader>()
            .is_some_and(|im| {
                let reader_strict =
                    reader_order_mode(plan, raw_sql) == PlanOrderMode::StrictOrdered;
                (im.pushed_limit.is_some() && !reader_strict)
                    || pushed_plans_have_nondeterministic_limit(plan, &im.table_plans, raw_sql)
                    || im
                        .partial_plans_flat
                        .iter()
                        .any(|pp| pushed_plans_have_nondeterministic_limit(plan, pp, raw_sql))
            }),
        _ => false,
    };
    here || plan
        .children()
        .iter()
        .any(|c| plan_has_nondeterministic_limit(c.as_dyn(), raw_sql))
}

// glue: formats a compact human-readable operator summary (bounded depth)
pub fn format_explain_brief(plan: &dyn PhysicalPlan) -> String {
    fn visit(plan: &dyn PhysicalPlan, depth: usize, out: &mut String) {
        if depth > 8 {
            out.push_str("...");
            return;
        }
        let label = match plan.kind() {
            PhysicalKind::PointGet => "PointGet",
            PhysicalKind::BatchPointGet => "BatchPointGet",
            PhysicalKind::TableReader => "TableReader",
            PhysicalKind::TableScan => "TableScan",
            PhysicalKind::IndexReader => "IndexReader",
            PhysicalKind::IndexLookUpReader => "IndexLookUpReader",
            PhysicalKind::IndexMergeReader => "IndexMergeReader",
            PhysicalKind::IndexScan => "IndexScan",
            PhysicalKind::LocalIndexLookUp => "LocalIndexLookUp",
            PhysicalKind::Selection => "Selection",
            PhysicalKind::Projection => "Projection",
            PhysicalKind::Limit => "Limit",
            PhysicalKind::Sort => "Sort",
            PhysicalKind::TopN => "TopN",
            PhysicalKind::TableDual => "TableDual",
            PhysicalKind::NominalSort => "NominalSort",
            PhysicalKind::HashAgg => "HashAgg",
            PhysicalKind::StreamAgg => "StreamAgg",
            PhysicalKind::Simple => "Simple",
            PhysicalKind::ShowNextRowID => "ShowNextRowID",
            PhysicalKind::Explain => "Explain",
            _ => "PhysicalOp",
        };
        out.push_str(label);
        let children = plan.children();
        if children.len() == 1 {
            out.push_str(" -> ");
            visit(children[0].as_dyn(), depth + 1, out);
        } else if children.len() > 1 {
            out.push('(');
            for (i, c) in children.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                visit(c.as_dyn(), depth + 1, out);
            }
            out.push(')');
        }
    }
    let mut out = String::new();
    visit(plan, 0, &mut out);
    out
}

/// Analyzes an immutable [`PhysicalPlan`] (plus raw SQL text for constant-folded scalar functions)
/// into ordering mode, non-determinism flags, and a concise operator tree summary (`brief.md` §3.3.3).
// glue: immutable PhysicalPlan shadow-comparison analyzer
pub fn analyze_physical_plan(plan: &dyn PhysicalPlan, raw_sql: &str) -> PlanAnalysis {
    fn unwrap_order_preserving(mut p: &dyn PhysicalPlan) -> &dyn PhysicalPlan {
        while matches!(p.kind(), PhysicalKind::Projection | PhysicalKind::Selection) {
            if let Some(c) = p.children().first() {
                p = c.as_dyn();
            } else {
                break;
            }
        }
        p
    }

    let effective_top = unwrap_order_preserving(plan);
    let order_mode = match effective_top.kind() {
        PhysicalKind::Simple
        | PhysicalKind::ShowNextRowID
        | PhysicalKind::Explain
        | PhysicalKind::PointGet
        | PhysicalKind::TableDual => PlanOrderMode::StrictOrdered,
        PhysicalKind::HashAgg => {
            if effective_top
                .as_any()
                .downcast_ref::<PhysicalHashAgg>()
                .is_some_and(|a| a.base_agg.group_by_items.is_empty())
            {
                PlanOrderMode::StrictOrdered
            } else {
                PlanOrderMode::Unordered
            }
        }
        PhysicalKind::StreamAgg => {
            if effective_top
                .as_any()
                .downcast_ref::<PhysicalStreamAgg>()
                .is_some_and(|a| a.base_agg.group_by_items.is_empty())
            {
                PlanOrderMode::StrictOrdered
            } else {
                PlanOrderMode::Unordered
            }
        }
        PhysicalKind::Sort => {
            if effective_top
                .as_any()
                .downcast_ref::<PhysicalSort>()
                .is_some_and(|s| by_items_cover_unique_key(&s.by_items, effective_top))
            {
                PlanOrderMode::StrictOrdered
            } else {
                PlanOrderMode::TiedOrderBy
            }
        }
        PhysicalKind::NominalSort => {
            if effective_top
                .as_any()
                .downcast_ref::<NominalSort>()
                .is_some_and(|s| by_items_cover_unique_key(&s.by_items, effective_top))
            {
                PlanOrderMode::StrictOrdered
            } else {
                PlanOrderMode::TiedOrderBy
            }
        }
        PhysicalKind::TopN => {
            if effective_top
                .as_any()
                .downcast_ref::<PhysicalTopN>()
                .is_some_and(|t| by_items_cover_unique_key(&t.by_items, effective_top))
            {
                PlanOrderMode::StrictOrdered
            } else {
                // Non-unique TopN still enforces ORDER BY on its returned rows: when the returned
                // multiset matches Go's (`same_unordered`), `RowOrderMonitor` verifies monotonicity
                // (`mismatch_order` on violation, never `match`), while disjoint rows with equal
                // row count still classify as `nondeterministic_limit`.
                PlanOrderMode::TiedOrderBy
            }
        }
        PhysicalKind::Limit => {
            if let Some(child) = effective_top.children().first() {
                if child_is_strictly_ordered(child.as_dyn(), raw_sql) {
                    PlanOrderMode::StrictOrdered
                } else {
                    match analyze_physical_plan(child.as_dyn(), raw_sql).order_mode {
                        PlanOrderMode::StrictOrdered => PlanOrderMode::StrictOrdered,
                        PlanOrderMode::TiedOrderBy => PlanOrderMode::TiedOrderBy,
                        PlanOrderMode::Unordered => PlanOrderMode::Unordered,
                    }
                }
            } else {
                PlanOrderMode::Unordered
            }
        }
        PhysicalKind::TableReader
        | PhysicalKind::IndexReader
        | PhysicalKind::IndexLookUpReader
        | PhysicalKind::IndexMergeReader
        | PhysicalKind::TableScan
        | PhysicalKind::IndexScan => reader_order_mode(effective_top, raw_sql),
        _ => PlanOrderMode::Unordered,
    };

    let has_nondeterministic_func =
        physical_plan_has_nondeterministic_func(plan) || raw_sql_has_nondeterministic_func(raw_sql);
    let has_nondeterministic_limit = plan_has_nondeterministic_limit(plan, raw_sql);
    let explain_brief = format_explain_brief(plan);

    PlanAnalysis {
        order_mode,
        has_nondeterministic_func,
        has_nondeterministic_limit,
        explain_brief,
    }
}

// glue: maps a slice of scan sort columns to output Chunk column indices (longest present prefix)
fn map_scan_cols_to_output(
    scan_cols: &[Arc<Column>],
    out_cols: &[Arc<Column>],
    desc: bool,
) -> Option<Vec<SortKeyItem>> {
    let mut keys = Vec::new();
    for sc in scan_cols {
        let Some(out_idx) = out_cols
            .iter()
            .position(|oc| oc.unique_id == sc.unique_id || (sc.id != 0 && oc.id == sc.id))
        else {
            break;
        };
        let out_col = Column {
            index: out_idx as isize,
            ..(*out_cols[out_idx]).clone()
        };
        keys.push(SortKeyItem {
            expr: Arc::new(Expr::Column(out_col)),
            desc,
        });
    }
    if keys.is_empty() { None } else { Some(keys) }
}

// glue: extracts PK/handle sort key(s) for a keep-order PhysicalTableReader
fn extract_table_reader_sort_keys(
    tr: &PhysicalTableReader,
    out_cols: &[Arc<Column>],
) -> Option<Vec<SortKeyItem>> {
    let ts = tr
        .table_plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())?;
    if !ts.keep_order {
        return None;
    }
    let table_cols = ts.table.columns.as_deref().unwrap_or(&[]);
    let mut pk_col_ids: Vec<i64> = Vec::new();
    if ts.table.pk_is_handle {
        for ci in table_cols {
            if (ci.field_type.get_flag() & mysql::PriKeyFlag) != 0 {
                pk_col_ids.push(ci.id);
                break;
            }
        }
    } else if let Some(pk_idx) = ts
        .table
        .indices
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|idx| idx.primary && idx.state == StatePublic)
    {
        for ic in pk_idx.columns.as_deref().unwrap_or(&[]) {
            if let Some(ci) = usize::try_from(ic.offset)
                .ok()
                .and_then(|o| table_cols.get(o))
            {
                pk_col_ids.push(ci.id);
            }
        }
    }
    let mut keys = Vec::new();
    for cid in pk_col_ids {
        let Some(out_idx) = out_cols.iter().position(|oc| oc.id == cid) else {
            break;
        };
        let out_col = Column {
            index: out_idx as isize,
            ..(*out_cols[out_idx]).clone()
        };
        keys.push(SortKeyItem {
            expr: Arc::new(Expr::Column(out_col)),
            desc: ts.desc,
        });
    }
    if keys.is_empty() { None } else { Some(keys) }
}

/// Extracts streaming output-row [`SortKeyItem`] expressions from `plan` when the top-level plan
/// is ordered by `Sort` / `NominalSort` or a `keep_order` `TableReader` / `IndexReader` /
/// `IndexLookUpReader` (including `Projection` / `Selection` / `Limit` wrappers whose output
/// retains the sort key prefix) so [`crate::shadow::RowOrderMonitor`] can verify O(1) adjacent-row
/// monotonicity across all streamed rows (`brief.md` §3.3.2 & §3.3.3 #4).
// glue: extracts output-row SortKeyItems for DigestPacketSink streaming ORDER BY monotonicity
pub fn extract_streaming_sort_keys(plan: &dyn PhysicalPlan) -> Option<Vec<SortKeyItem>> {
    match plan.kind() {
        PhysicalKind::Sort => {
            let sort = plan.as_any().downcast_ref::<PhysicalSort>()?;
            if sort.by_items.is_empty() {
                return None;
            }
            Some(
                sort.by_items
                    .iter()
                    .map(|it| SortKeyItem {
                        expr: Arc::clone(&it.expr),
                        desc: it.desc,
                    })
                    .collect(),
            )
        }
        PhysicalKind::NominalSort => {
            let sort = plan.as_any().downcast_ref::<NominalSort>()?;
            if sort.by_items.is_empty() {
                return None;
            }
            Some(
                sort.by_items
                    .iter()
                    .map(|it| SortKeyItem {
                        expr: Arc::clone(&it.expr),
                        desc: it.desc,
                    })
                    .collect(),
            )
        }
        PhysicalKind::TopN => {
            let topn = plan.as_any().downcast_ref::<PhysicalTopN>()?;
            if topn.by_items.is_empty() {
                return None;
            }
            Some(
                topn.by_items
                    .iter()
                    .map(|it| SortKeyItem {
                        expr: Arc::clone(&it.expr),
                        desc: it.desc,
                    })
                    .collect(),
            )
        }
        PhysicalKind::TableReader => {
            let tr = plan.as_any().downcast_ref::<PhysicalTableReader>()?;
            extract_table_reader_sort_keys(tr, &plan.schema().columns)
        }
        PhysicalKind::IndexReader => {
            let ir = plan.as_any().downcast_ref::<PhysicalIndexReader>()?;
            let is = ir
                .index_plans
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())?;
            if !is.keep_order || is.idx_cols.is_empty() {
                return None;
            }
            map_scan_cols_to_output(&is.idx_cols, &plan.schema().columns, is.desc)
        }
        PhysicalKind::IndexLookUpReader => {
            let il = plan.as_any().downcast_ref::<PhysicalIndexLookUpReader>()?;
            let is = il
                .index_plans
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())?;
            if !(il.keep_order || is.keep_order) || is.idx_cols.is_empty() {
                return None;
            }
            map_scan_cols_to_output(&is.idx_cols, &plan.schema().columns, is.desc)
        }
        PhysicalKind::IndexMergeReader => {
            let im = plan.as_any().downcast_ref::<PhysicalIndexMergeReader>()?;
            if !im.keep_order || im.by_items.is_empty() {
                return None;
            }
            Some(
                im.by_items
                    .iter()
                    .map(|it| SortKeyItem {
                        expr: Arc::clone(&it.expr),
                        desc: it.desc,
                    })
                    .collect(),
            )
        }
        PhysicalKind::Selection | PhysicalKind::Limit => {
            let child = plan.children().first()?;
            extract_streaming_sort_keys(child.as_dyn())
        }
        PhysicalKind::Projection => {
            let proj = plan.as_any().downcast_ref::<PhysicalProjection>()?;
            let child = plan.children().first()?;
            let child_keys = extract_streaming_sort_keys(child.as_dyn())?;
            let mut keys = Vec::with_capacity(child_keys.len());
            for item in &child_keys {
                // Every sort key must remain projected in the output; if any trailing key is
                // projected away (e.g. `SELECT k1, val FROM t ORDER BY k1, k2`), return `None`
                // so `TiedOrderBy` fails strictly to `mismatch_order` rather than checking only
                // a prefix (`result-comparison.md` §2.1 & §2.3).
                let Expr::Column(sort_col) = item.expr.as_ref() else {
                    return None;
                };
                let out_idx = proj.exprs.iter().position(|e| {
                    matches!(
                        e.as_ref(),
                        Expr::Column(c)
                            if (sort_col.unique_id != 0 && c.unique_id == sort_col.unique_id)
                                || c.index == sort_col.index
                    )
                })?;
                let out_col = Column {
                    index: out_idx as isize,
                    ..sort_col.clone()
                };
                keys.push(SortKeyItem {
                    expr: Arc::new(Expr::Column(out_col)),
                    desc: item.desc,
                });
            }
            if keys.is_empty() { None } else { Some(keys) }
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Divergence ledger (`docs/testing/rulings.toml`) and `T1` (`prototype-not-supported.txt`)
// ---------------------------------------------------------------------------

struct ApprovedRuling {
    id: String,
    plane: String,
    stmt: Option<Regex>,
    detail: Option<Regex>,
}

/// Matcher covering approved entries from `docs/testing/rulings.toml`, tolerance `T1`
/// (`tools/ab/prototype-not-supported.txt`), and provisional `N11 D11` (`tidb_rc_read_check_ts`).
pub struct ShadowRulingsMatcher {
    rulings: Vec<ApprovedRuling>,
    approved_ids: HashSet<String>,
    t1_patterns: Vec<Regex>,
}

impl ShadowRulingsMatcher {
    /// Returns the shared process-wide matcher built from the embedded repository ledger and `T1`.
    // glue: global built-in rulings + T1 matcher
    pub fn built_in() -> &'static Self {
        static BUILT_IN: LazyLock<ShadowRulingsMatcher> = LazyLock::new(|| {
            ShadowRulingsMatcher::from_sources(BUILT_IN_RULINGS_TOML, BUILT_IN_T1_PATTERNS)
        });
        &BUILT_IN
    }

    /// Parses rulings TOML subset and `T1` pattern lines into a matcher.
    // glue: rulings + T1 parser
    pub fn from_sources(rulings_toml: &str, t1_src: &str) -> Self {
        let mut rulings = Vec::new();
        let mut approved_ids = HashSet::new();
        for table in parse_rulings_tables(rulings_toml) {
            let get = |k: &str| table.get(k).map(String::as_str);
            let Some(id) = get("id") else { continue };
            let Some(approver) = get("approver") else {
                continue;
            };
            if approver == "pending-owner" {
                continue;
            }
            approved_ids.insert(id.to_owned());
            let Some(plane) = get("plane") else { continue };
            let layer = get("layer").unwrap_or("none");
            if layer == "none" {
                continue;
            }
            // Guard `layer == "integrationtest"` entries that rely on `unit` scoping without a
            // `detail` regex so they never over-match arbitrary production SQL.
            if layer == "integrationtest" && get("unit").is_some() && get("detail").is_none() {
                continue;
            }
            let stmt = get("stmt").and_then(|p| Regex::new(p).ok());
            let detail = get("detail").and_then(|p| Regex::new(p).ok());
            rulings.push(ApprovedRuling {
                id: id.to_owned(),
                plane: plane.to_owned(),
                stmt,
                detail,
            });
        }

        let mut t1_patterns = Vec::new();
        for line in t1_src.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Ok(re) = Regex::new(&format!("^(?:{trimmed})$")) {
                t1_patterns.push(re);
            }
        }

        Self {
            rulings,
            approved_ids,
            t1_patterns,
        }
    }

    /// Returns the approved ruling ID (e.g. `"R44"`, `"R29"`, `"R37"`, `"R19"`, `"R20"`) if
    /// `(plane, raw_sql, err_code, detail)` is covered by an approved entry in
    /// `docs/testing/rulings.toml`.
    // glue: approved divergence ruling matcher
    pub fn match_ruling(
        &self,
        plane: &str,
        raw_sql: &str,
        err_code: Option<u16>,
        detail: &str,
    ) -> Option<&str> {
        let trimmed_sql = raw_sql.trim();
        let is_err_plane = matches!(plane, "error" | "b_error");

        // Approved `layer = "none"` / wire-level rulings from `docs/testing/rulings.toml` whose
        // match criteria depend on error codes/messages rather than `tools/ab` diff text:
        // - `R44`: `tidb_replica_read = 'learner'` -> 1235 (`brief.md` §3.3.3 #1 & §4.4 #5).
        if is_err_plane
            && self.approved_ids.contains("R44")
            && err_code == Some(errno::ErrNotSupportedYet)
            && detail.contains("tidb_replica_read")
            && detail.contains("learner")
        {
            return Some("R44");
        }
        // - `R29` (covering `R29`–`R32`/`R36`): stricter `SELECT`/column privilege checks when
        //   Go succeeded and tidb-rs rejected with `1142` (`ErrTableaccessDenied`) or `1143`
        //   (`ErrColumnaccessDenied`), cited in `brief.md` §3.3.3 #1.
        if plane == "b_error"
            && self.approved_ids.contains("R29")
            && matches!(
                err_code,
                Some(errno::ErrTableaccessDenied | errno::ErrColumnaccessDenied)
            )
        {
            return Some("R29");
        }
        // - `R37`: signed `BIGINT` `0 - (-9223372036854775808)` overflow (`1690`).
        if plane == "b_error"
            && self.approved_ids.contains("R37")
            && err_code == Some(errno::ErrDataOutOfRange)
            && detail.contains("BIGINT value is out of range")
            && detail.contains("-9223372036854775808")
        {
            return Some("R37");
        }

        for r in &self.rulings {
            let plane_ok = if r.plane == "explain" {
                matches!(plane, "rows" | "order" | "columns" | "metadata")
                    && is_explain_sql(trimmed_sql)
            } else if plane == "b_error" {
                matches!(r.plane.as_str(), "error" | "b_error")
            } else {
                r.plane == plane
            };
            if !plane_ok {
                continue;
            }
            if let Some(re) = &r.stmt
                && !re.is_match(trimmed_sql)
            {
                continue;
            }
            if let Some(re) = &r.detail
                && !re.is_match(detail)
            {
                continue;
            }
            return Some(&r.id);
        }
        None
    }

    /// Returns `true` if `err_msg` (for a `1235` `ErrNotSupportedYet` error) matches tolerance
    /// `T1` (`tools/ab/prototype-not-supported.txt`) or provisional `N11 D11`
    /// (`tidb_rc_read_check_ts`).
    // glue: T1 and N11 D11 1235 unsupported error matcher
    pub fn is_t1_or_provisional_unsupported(&self, err_code: u16, err_msg: &str) -> bool {
        if err_code != errno::ErrNotSupportedYet {
            return false;
        }
        if err_msg.contains("tidb_rc_read_check_ts") {
            return true;
        }
        if let Some(inner) = extract_not_supported_inner(err_msg)
            && self.t1_patterns.iter().any(|re| re.is_match(inner))
        {
            return true;
        }
        false
    }
}

fn is_explain_sql(sql: &str) -> bool {
    let head = sql
        .trim_start_matches(|c: char| c.is_whitespace() || c == '(')
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    matches!(head.as_str(), "EXPLAIN" | "DESC" | "DESCRIBE")
}

fn extract_not_supported_inner(msg: &str) -> Option<&str> {
    let marker = "This version of TiDB doesn't yet support '";
    let start = msg.find(marker)? + marker.len();
    let rest = &msg[start..];
    let end = rest.rfind('\'')?;
    Some(&rest[..end])
}

// glue: minimal TOML subset parser for `[[ruling]]` blocks in `docs/testing/rulings.toml`
fn parse_rulings_tables(src: &str) -> Vec<BTreeMap<String, String>> {
    let mut tables = Vec::new();
    let mut current: Option<BTreeMap<String, String>> = None;
    for raw_line in src.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line == "[[ruling]]" {
            if let Some(prev) = current.take() {
                tables.push(prev);
            }
            current = Some(BTreeMap::new());
            continue;
        }
        if line.starts_with('[') {
            if let Some(prev) = current.take() {
                tables.push(prev);
            }
            continue;
        }
        let Some(map) = current.as_mut() else {
            continue;
        };
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();
        let parsed = if let Some(inner) = val.strip_prefix('\'').and_then(|s| s.strip_suffix('\''))
        {
            inner.to_owned()
        } else if let Some(inner) = val.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            unescape_toml_basic_string(inner)
        } else {
            val.to_owned()
        };
        map.insert(key.to_owned(), parsed);
    }
    if let Some(prev) = current.take() {
        tables.push(prev);
    }
    tables
}

fn unescape_toml_basic_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Diagnostic records, bounded ring buffer, and JSONL writer (`brief.md` §3.3.4)
// ---------------------------------------------------------------------------

/// JSON-serializable summary of a [`WireDigest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WireDigestSummary {
    pub proto_mode: &'static str,
    pub result_kind: u8,
    pub col_digest: String,
    pub ordered_digest: String,
    pub unordered_digest: String,
    pub row_count: u64,
    pub affected_rows: u64,
    pub warning_count: u16,
    pub err_code: u16,
    pub sql_state: String,
    pub err_msg_digest: String,
}

impl From<&WireDigest> for WireDigestSummary {
    fn from(d: &WireDigest) -> Self {
        Self {
            proto_mode: if d.proto_mode == SHADOW_PROTO_MODE_BINARY {
                "binary"
            } else {
                "text"
            },
            result_kind: d.result_kind,
            col_digest: hex_encode(&d.col_digest),
            ordered_digest: hex_encode(&d.ordered_digest),
            unordered_digest: hex_encode(&d.unordered_digest),
            row_count: d.row_count,
            affected_rows: d.affected_rows,
            warning_count: d.warning_count,
            err_code: d.err_code,
            sql_state: String::from_utf8_lossy(&d.sql_state).into_owned(),
            err_msg_digest: hex_encode(&d.err_msg_digest),
        }
    }
}

/// Unified diagnostic record emitted for shadow read comparisons (`brief.md` §3.3.4 #1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ShadowCompareRecord {
    pub timestamp: String,
    pub conn_id: u64,
    pub sql_digest: String,
    pub normalized_sql: String,
    pub raw_sql_redacted: String,
    pub param_types: Vec<u8>,
    pub bound_params_redacted: Vec<String>,
    pub read_ts: u64,
    pub ts_source: &'static str,
    pub ts_pinned: bool,
    pub proto_mode: &'static str,
    pub verdict: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ruling_id: Option<String>,
    pub expected_digest: WireDigestSummary,
    pub actual_digest: WireDigestSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rs_explain_brief: Option<String>,
    pub rs_sample_rows: Vec<String>,
    pub sample_truncated: bool,
    pub duration_us: u64,
}

/// Bounded in-memory ring buffer backing `GET /shadow/mismatches` (`brief.md` §3.3.4 #2).
pub struct ShadowMismatchBuffer {
    capacity: usize,
    entries: Mutex<VecDeque<ShadowCompareRecord>>,
}

impl ShadowMismatchBuffer {
    /// Creates a new ring buffer holding at most `capacity` records (`0` disables buffering).
    // glue: bounded shadow mismatch ring buffer constructor
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::new(VecDeque::with_capacity(capacity.min(1024))),
        }
    }

    /// Configured maximum record capacity.
    // glue: ring buffer capacity accessor
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Appends `record`, evicting the oldest entry if the buffer is full.
    // glue: ring buffer push with FIFO eviction
    pub fn push(&self, record: ShadowCompareRecord) {
        if self.capacity == 0 {
            return;
        }
        let mut guard = self.entries.lock();
        if guard.len() >= self.capacity {
            guard.pop_front();
        }
        guard.push_back(record);
    }

    /// Returns up to `limit` most recent records (ordered oldest-to-newest within the returned slice).
    // glue: ring buffer bounded snapshot for GET /shadow/mismatches
    pub fn snapshot(&self, limit: usize) -> Vec<ShadowCompareRecord> {
        if self.capacity == 0 || limit == 0 {
            return Vec::new();
        }
        let guard = self.entries.lock();
        let take = limit.min(guard.len());
        let start = guard.len() - take;
        guard.iter().skip(start).cloned().collect()
    }

    /// Current number of buffered records.
    // glue: ring buffer length accessor
    pub fn len(&self) -> usize {
        self.entries.lock().len()
    }

    /// Returns `true` when no records are buffered.
    // glue: ring buffer emptiness accessor
    pub fn is_empty(&self) -> bool {
        self.entries.lock().is_empty()
    }
}

struct JsonlWriterState {
    writer: BufWriter<File>,
    current_bytes: u64,
}

/// Bounded rotating JSONL file writer for `--shadow-mismatch-log=<path>` (`brief.md` §3.3.4 #2).
///
/// Rotates `path` -> `path.1` -> ... -> `path.<max_backups>` whenever appending the next record
/// would exceed `max_bytes`, keeping total on-disk usage bounded on long-running shadow nodes.
pub struct ShadowMismatchJsonlWriter {
    path: PathBuf,
    max_bytes: u64,
    max_backups: usize,
    state: Mutex<JsonlWriterState>,
}

impl ShadowMismatchJsonlWriter {
    /// Opens or creates `path` in append mode using default rotation limits (64 MiB, 4 backups).
    // glue: JSONL shadow mismatch log file opener (default rotation limits)
    pub fn open(path: PathBuf) -> Result<Self, std::io::Error> {
        Self::open_with_rotation(
            path,
            DEFAULT_SHADOW_MISMATCH_LOG_MAX_BYTES,
            DEFAULT_SHADOW_MISMATCH_LOG_MAX_BACKUPS,
        )
    }

    /// Opens or creates `path` in append mode with explicit `(max_bytes, max_backups)` rotation.
    // glue: JSONL shadow mismatch log file opener with rotation parameters
    pub fn open_with_rotation(
        path: PathBuf,
        max_bytes: u64,
        max_backups: usize,
    ) -> Result<Self, std::io::Error> {
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let current_bytes = file.metadata().map_or(0, |m| m.len());
        Ok(Self {
            path,
            max_bytes,
            max_backups,
            state: Mutex::new(JsonlWriterState {
                writer: BufWriter::new(file),
                current_bytes,
            }),
        })
    }

    fn backup_path(base: &Path, idx: usize) -> PathBuf {
        let mut os = base.as_os_str().to_os_string();
        os.push(format!(".{idx}"));
        PathBuf::from(os)
    }

    fn rotate_locked(&self, state: &mut JsonlWriterState) -> Result<(), std::io::Error> {
        state.writer.flush()?;
        if self.max_backups > 0 {
            let oldest = Self::backup_path(&self.path, self.max_backups);
            if oldest.exists() {
                let _ = std::fs::remove_file(&oldest);
            }
            for i in (1..self.max_backups).rev() {
                let src = Self::backup_path(&self.path, i);
                let dst = Self::backup_path(&self.path, i + 1);
                if src.exists() {
                    std::fs::rename(&src, &dst)?;
                }
            }
            if self.path.exists() {
                std::fs::rename(&self.path, Self::backup_path(&self.path, 1))?;
            }
            let fresh = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&self.path)?;
            state.writer = BufWriter::new(fresh);
        } else {
            let fresh = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&self.path)?;
            state.writer = BufWriter::new(fresh);
        }
        state.current_bytes = 0;
        Ok(())
    }

    /// Serializes `record` as one JSON line, rotating first if it would exceed `max_bytes`, and
    /// flushes it to disk.
    // glue: JSONL shadow mismatch record writer with bounded rotation
    pub fn write_record(&self, record: &ShadowCompareRecord) {
        let Ok(line) = serde_json::to_string(record) else {
            return;
        };
        let write_len = (line.len() + 1) as u64;
        let mut state = self.state.lock();
        if self.max_bytes > 0
            && state.current_bytes > 0
            && state.current_bytes.saturating_add(write_len) > self.max_bytes
            && let Err(err) = self.rotate_locked(&mut state)
        {
            let path_str = self.path.display().to_string();
            let err_str = err.to_string();
            tidb_base::log_warn!(
                "failed to rotate shadow mismatch JSONL log",
                "path" => path_str.as_str(),
                "error" => err_str.as_str(),
            );
        }
        if let Err(err) = writeln!(state.writer, "{line}").and_then(|()| state.writer.flush()) {
            let path_str = self.path.display().to_string();
            let err_str = err.to_string();
            tidb_base::log_warn!(
                "failed to write shadow mismatch JSONL record",
                "path" => path_str.as_str(),
                "error" => err_str.as_str(),
            );
        } else {
            state.current_bytes = state.current_bytes.saturating_add(write_len);
        }
    }
}

/// Configuration for [`PlanAwareShadowComparator`].
pub struct ShadowComparatorConfig {
    pub mismatch_buffer: Option<Arc<ShadowMismatchBuffer>>,
    pub mismatch_log_path: Option<PathBuf>,
    /// Maximum byte size of `--shadow-mismatch-log` before rotating (default: 64 MiB; 0 = unlimited).
    pub mismatch_log_max_bytes: u64,
    /// Maximum rotated backup files kept alongside `--shadow-mismatch-log` (default: 4).
    pub mismatch_log_max_backups: usize,
    /// Optional per-mille sampling rate (`0..=1000`) for recording `match` / `match_unpinned`
    /// outcomes into the JSONL log (default: `0` — metrics-only for matches, per `brief.md` §3.3.4).
    pub match_sample_permille: u16,
    /// Optional custom rulings/T1 matcher (defaults to [`ShadowRulingsMatcher::built_in`]).
    pub rulings: Option<Arc<ShadowRulingsMatcher>>,
}

impl Default for ShadowComparatorConfig {
    fn default() -> Self {
        Self {
            mismatch_buffer: Some(Arc::new(ShadowMismatchBuffer::new(
                DEFAULT_SHADOW_MISMATCH_BUFFER_SIZE,
            ))),
            mismatch_log_path: None,
            mismatch_log_max_bytes: DEFAULT_SHADOW_MISMATCH_LOG_MAX_BYTES,
            mismatch_log_max_backups: DEFAULT_SHADOW_MISMATCH_LOG_MAX_BACKUPS,
            match_sample_permille: 0,
            rulings: None,
        }
    }
}

/// Production [`ShadowCompareHandler`] implementing the full `brief.md` §3.3.3 plan-aware
/// decision tree and §3.3.4 diagnostics (Prometheus metrics, bounded ring buffer, and JSONL log).
pub struct PlanAwareShadowComparator {
    mismatch_buffer: Option<Arc<ShadowMismatchBuffer>>,
    jsonl_writer: Option<ShadowMismatchJsonlWriter>,
    match_sample_permille: u16,
    match_sample_seq: AtomicU64,
    rulings: Option<Arc<ShadowRulingsMatcher>>,
}

impl PlanAwareShadowComparator {
    /// Builds a new comparator, opening `--shadow-mismatch-log` if configured.
    // glue: plan-aware shadow comparator constructor
    pub fn new(cfg: ShadowComparatorConfig) -> Result<Self, std::io::Error> {
        let jsonl_writer = match cfg.mismatch_log_path {
            Some(path) => Some(ShadowMismatchJsonlWriter::open_with_rotation(
                path,
                cfg.mismatch_log_max_bytes,
                cfg.mismatch_log_max_backups,
            )?),
            None => None,
        };
        Ok(Self {
            mismatch_buffer: cfg.mismatch_buffer,
            jsonl_writer,
            match_sample_permille: cfg.match_sample_permille.min(1000),
            match_sample_seq: AtomicU64::new(0),
            rulings: cfg.rulings,
        })
    }

    /// Returns the backing [`ShadowMismatchBuffer`], if configured.
    // glue: shadow mismatch buffer accessor
    pub fn mismatch_buffer(&self) -> Option<&Arc<ShadowMismatchBuffer>> {
        self.mismatch_buffer.as_ref()
    }

    fn matcher(&self) -> &ShadowRulingsMatcher {
        match self.rulings.as_deref() {
            Some(m) => m,
            None => ShadowRulingsMatcher::built_in(),
        }
    }

    /// Evaluates `input` through the plan-aware §3.3.3 decision tree, returning the verdict,
    /// optional `blocked_by` tag, optional `ruling_id`, and optional brief plan string.
    // glue: plan-aware shadow comparison decision tree (brief.md §3.3.3)
    pub fn classify(&self, input: &ShadowExecInput) -> ShadowClassification {
        let matcher = self.matcher();
        let plan_analysis = input
            .physical_plan
            .as_deref()
            .map(|p| analyze_physical_plan(p, &input.raw_sql));
        let explain_brief = plan_analysis.as_ref().map(|a| a.explain_brief.clone());

        let expected = &input.header.expected;
        let actual = &input.actual;

        // 0) Exact error parity (`both_error`) takes precedence over external read-TS skip reasons
        //    (e.g. a genuinely nonexistent table/column returning identical 1146/1054 on both Go
        //    and tidb-rs must not be hidden as `skipped_schema_lag`).
        if actual.result_kind == SHADOW_RESULT_KIND_ERR
            && expected.result_kind == SHADOW_RESULT_KIND_ERR
            && actual.err_code == expected.err_code
            && actual.sql_state == expected.sql_state
            && actual.err_msg_digest == expected.err_msg_digest
        {
            return ShadowClassification::simple("both_error", explain_brief);
        }

        // 1) External TS preconditions (zero-TS KV plan divergence, GC, schema drift/lag).
        if let Some(report) = input.external_report {
            match report.classification {
                ExternalReadClassification::MismatchPlanKvUnderZeroTs => {
                    return ShadowClassification::simple(
                        "mismatch_plan_kv_under_zero_ts",
                        explain_brief,
                    );
                }
                ExternalReadClassification::SkippedGc { .. } => {
                    return ShadowClassification::simple("skipped_gc", explain_brief);
                }
                ExternalReadClassification::SkippedSchemaDrift { .. } => {
                    return ShadowClassification::simple("skipped_schema_drift", explain_brief);
                }
                ExternalReadClassification::SkippedSchemaLag { .. } => {
                    return ShadowClassification::simple("skipped_schema_lag", explain_brief);
                }
                ExternalReadClassification::Normal => {}
            }
        }
        if actual.result_kind == SHADOW_RESULT_KIND_ERR && actual.err_code == errno::ErrGCTooEarly {
            return ShadowClassification::simple("skipped_gc", explain_brief);
        }

        let deterministic_ts = input.header.external_read_ts != ExternalReadTs::UnpinnedFresh;

        let err_msg_str = input
            .actual_err_msg
            .as_deref()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .or_else(|| {
                input
                    .actual_err
                    .as_ref()
                    .map(|e| String::from_utf8_lossy(&e.get_msg()).into_owned())
            })
            .unwrap_or_default();
        let blocked_tag = input
            .actual_err
            .as_ref()
            .and_then(|e| tidb_base::blocked::blocked_by(e).map(str::to_owned));
        let is_shadow_unsup = input
            .actual_err
            .as_ref()
            .is_some_and(is_shadow_unsupported_error);
        let is_t1_or_d11 = matcher.is_t1_or_provisional_unsupported(actual.err_code, &err_msg_str);
        let is_unsupported_1235 = actual.err_code == errno::ErrNotSupportedYet
            && (blocked_tag.is_some() || is_shadow_unsup || is_t1_or_d11);

        // 2) Error comparison, rulings (`R44`, etc.), and `1235` (`blocked-by:`, `T1`, `N11 D11`).
        if actual.result_kind == SHADOW_RESULT_KIND_ERR {
            if expected.result_kind == SHADOW_RESULT_KIND_ERR {
                if actual.err_code == expected.err_code
                    && actual.sql_state == expected.sql_state
                    && actual.err_msg_digest == expected.err_msg_digest
                {
                    return ShadowClassification::simple("both_error", explain_brief);
                }
                if let Some(rid) = matcher.match_ruling(
                    "error",
                    &input.raw_sql,
                    Some(actual.err_code),
                    &err_msg_str,
                ) {
                    return ShadowClassification::ruled(rid, explain_brief);
                }
                if expected.err_code == errno::ErrNotSupportedYet && is_unsupported_1235 {
                    return ShadowClassification::unsupported(
                        unsupported_label(blocked_tag, is_shadow_unsup, &err_msg_str),
                        explain_brief,
                    );
                }
                if actual.err_code == expected.err_code && actual.sql_state == expected.sql_state {
                    return ShadowClassification::simple("mismatch_err_msg", explain_brief);
                }
                return ShadowClassification::simple("mismatch_err", explain_brief);
            }
            // Go succeeded while tidb-rs returned ERR.
            // Check approved rulings (`b_error` / `error`, e.g. `R44`, `R29`, `R37`) BEFORE `T1`.
            if let Some(rid) = matcher.match_ruling(
                "b_error",
                &input.raw_sql,
                Some(actual.err_code),
                &err_msg_str,
            ) {
                return ShadowClassification::ruled(rid, explain_brief);
            }
            if is_unsupported_1235 {
                return ShadowClassification::unsupported(
                    unsupported_label(blocked_tag, is_shadow_unsup, &err_msg_str),
                    explain_brief,
                );
            }
            return ShadowClassification::simple("mismatch_err", explain_brief);
        }

        // Fail closed if non-error execution bypassed ExternalReadConfig (never report false match).
        if input.external_report.is_none() {
            return ShadowClassification::unsupported(
                Some("no_external_report".to_owned()),
                explain_brief,
            );
        }

        if expected.result_kind == SHADOW_RESULT_KIND_ERR {
            if let Some(rid) = matcher.match_ruling("error", &input.raw_sql, None, "") {
                return ShadowClassification::ruled(rid, explain_brief);
            }
            return ShadowClassification::simple("mismatch_err", explain_brief);
        }

        // 3) Shape, columns, warnings (strictly enforced even for non-deterministic queries).
        if actual.result_kind != expected.result_kind {
            if let Some(rid) = matcher.match_ruling("shape", &input.raw_sql, None, "") {
                return ShadowClassification::ruled(rid, explain_brief);
            }
            return ShadowClassification::simple("mismatch_shape", explain_brief);
        }

        if actual.result_kind == SHADOW_RESULT_KIND_OK {
            if actual.warning_count != expected.warning_count {
                if let Some(rid) = matcher.match_ruling("warnings", &input.raw_sql, None, "") {
                    return ShadowClassification::ruled(rid, explain_brief);
                }
                return ShadowClassification::simple("mismatch_warnings", explain_brief);
            }
            if actual.affected_rows != expected.affected_rows {
                if let Some(rid) = matcher.match_ruling("affected_rows", &input.raw_sql, None, "") {
                    return ShadowClassification::ruled(rid, explain_brief);
                }
                return ShadowClassification::simple("mismatch_rows", explain_brief);
            }
            return ShadowClassification::simple(
                if deterministic_ts {
                    "match"
                } else {
                    "match_unpinned"
                },
                explain_brief,
            );
        }

        // ResultSet path: column definitions and warnings must ALWAYS match.
        debug_assert_eq!(actual.result_kind, SHADOW_RESULT_KIND_RESULT_SET);
        if actual.col_digest != expected.col_digest {
            if let Some(rid) = matcher
                .match_ruling("columns", &input.raw_sql, None, "")
                .or_else(|| matcher.match_ruling("metadata", &input.raw_sql, None, ""))
            {
                return ShadowClassification::ruled(rid, explain_brief);
            }
            return ShadowClassification::simple("mismatch_cols", explain_brief);
        }
        if actual.warning_count != expected.warning_count {
            if let Some(rid) = matcher.match_ruling("warnings", &input.raw_sql, None, "") {
                return ShadowClassification::ruled(rid, explain_brief);
            }
            return ShadowClassification::simple("mismatch_warnings", explain_brief);
        }

        // 4) Non-deterministic flags and ordered vs unordered comparison (§3.3.3 #3 & #4).
        let (order_mode, has_nd_func, has_nd_limit) = match plan_analysis.as_ref() {
            Some(a) => (
                a.order_mode,
                a.has_nondeterministic_func,
                a.has_nondeterministic_limit,
            ),
            None => (
                PlanOrderMode::Unordered,
                raw_sql_has_nondeterministic_func(&input.raw_sql),
                false,
            ),
        };

        let same_count = actual.row_count == expected.row_count;
        let same_ordered = same_count && actual.ordered_digest == expected.ordered_digest;
        let same_unordered = same_count && actual.unordered_digest == expected.unordered_digest;
        let match_label = if deterministic_ts {
            "match"
        } else {
            "match_unpinned"
        };
        let row_mismatch_label = if deterministic_ts {
            "mismatch_rows"
        } else {
            "mismatch_unpinned_maxts"
        };

        match order_mode {
            PlanOrderMode::StrictOrdered => {
                if same_ordered {
                    return ShadowClassification::simple(match_label, explain_brief);
                }
                if has_nd_func {
                    return ShadowClassification::simple("nondeterministic_func", explain_brief);
                }
                if has_nd_limit && same_count {
                    return ShadowClassification::simple("nondeterministic_limit", explain_brief);
                }
                if same_unordered {
                    if let Some(rid) = matcher.match_ruling("order", &input.raw_sql, None, "") {
                        return ShadowClassification::ruled(rid, explain_brief);
                    }
                    return ShadowClassification::simple("mismatch_order", explain_brief);
                }
                if let Some(rid) = matcher.match_ruling("rows", &input.raw_sql, None, "") {
                    return ShadowClassification::ruled(rid, explain_brief);
                }
                ShadowClassification::simple(row_mismatch_label, explain_brief)
            }
            PlanOrderMode::TiedOrderBy => {
                if same_ordered {
                    return ShadowClassification::simple(match_label, explain_brief);
                }
                if !same_unordered {
                    if has_nd_func {
                        return ShadowClassification::simple(
                            "nondeterministic_func",
                            explain_brief,
                        );
                    }
                    if has_nd_limit && same_count {
                        return ShadowClassification::simple(
                            "nondeterministic_limit",
                            explain_brief,
                        );
                    }
                    if let Some(rid) = matcher.match_ruling("rows", &input.raw_sql, None, "") {
                        return ShadowClassification::ruled(rid, explain_brief);
                    }
                    return ShadowClassification::simple(row_mismatch_label, explain_brief);
                }
                // Multiset and row count match, only order differs: require verified all-row
                // streaming ORDER BY monotonicity (`order_checked && !order_violated`) before
                // returning `tie_or_order_diff`. When keys were not verifiable (e.g., unprojected
                // `ORDER BY` key or eval failure) or monotonicity failed, fail strictly to
                // `mismatch_order` (`result-comparison.md` §2.1 & §2.3).
                if input.order_checked && !input.order_violated {
                    return ShadowClassification::simple("tie_or_order_diff", explain_brief);
                }
                if let Some(rid) = matcher.match_ruling("order", &input.raw_sql, None, "") {
                    return ShadowClassification::ruled(rid, explain_brief);
                }
                ShadowClassification::simple("mismatch_order", explain_brief)
            }
            PlanOrderMode::Unordered => {
                if same_unordered {
                    return ShadowClassification::simple(match_label, explain_brief);
                }
                if has_nd_func {
                    return ShadowClassification::simple("nondeterministic_func", explain_brief);
                }
                if has_nd_limit && same_count {
                    return ShadowClassification::simple("nondeterministic_limit", explain_brief);
                }
                if let Some(rid) = matcher.match_ruling("rows", &input.raw_sql, None, "") {
                    return ShadowClassification::ruled(rid, explain_brief);
                }
                ShadowClassification::simple(row_mismatch_label, explain_brief)
            }
        }
    }
}

/// Intermediate classification result returned by [`PlanAwareShadowComparator::classify`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowClassification {
    pub verdict: String,
    pub blocked_by: Option<String>,
    pub ruling_id: Option<String>,
    pub explain_brief: Option<String>,
}

impl ShadowClassification {
    fn simple(verdict: &str, explain_brief: Option<String>) -> Self {
        Self {
            verdict: verdict.to_owned(),
            blocked_by: None,
            ruling_id: None,
            explain_brief,
        }
    }

    fn unsupported(blocked_by: Option<String>, explain_brief: Option<String>) -> Self {
        Self {
            verdict: "unsupported".to_owned(),
            blocked_by,
            ruling_id: None,
            explain_brief,
        }
    }

    fn ruled(ruling_id: &str, explain_brief: Option<String>) -> Self {
        Self {
            verdict: format!("ruled:{ruling_id}"),
            blocked_by: None,
            ruling_id: Some(ruling_id.to_owned()),
            explain_brief,
        }
    }
}

fn unsupported_label(
    blocked_tag: Option<String>,
    is_shadow_unsup: bool,
    err_msg: &str,
) -> Option<String> {
    if blocked_tag.is_some() {
        return blocked_tag;
    }
    if err_msg.contains("tidb_rc_read_check_ts") {
        return Some("rc_read_check_ts".to_owned());
    }
    if is_shadow_unsup {
        return Some("shadow_gate".to_owned());
    }
    Some("prototype_not_supported".to_owned())
}

impl ShadowCompareHandler for PlanAwareShadowComparator {
    fn on_shadow_exec(&self, input: ShadowExecInput) -> ShadowExecOutcome {
        let cls = self.classify(&input);

        // 1) Prometheus metrics (`tidbrs_shadow_compare_total`, `tidbrs_shadow_unsupported_total`,
        //    `tidbrs_shadow_compare_duration_seconds`).
        tidb_metrics::shadow_compare(&cls.verdict, input.elapsed);
        if cls.verdict == "unsupported" {
            let block = cls.blocked_by.as_deref().unwrap_or("unknown");
            tidb_metrics::shadow_unsupported(block);
        }

        // 2) Record every non-match verdict to bounded ring buffer + optional JSONL file
        //    (`match`, `match_unpinned`, and `both_error` are matching outcomes; when
        //    `match_sample_permille > 0`, matching outcomes are sampled into the JSONL log only,
        //    never polluting the mismatch ring buffer).
        let is_match = matches!(
            cls.verdict.as_str(),
            "match" | "match_unpinned" | "both_error"
        );
        if !is_match && (self.mismatch_buffer.is_some() || self.jsonl_writer.is_some()) {
            let record = build_compare_record(&input, &cls);
            if let Some(writer) = &self.jsonl_writer {
                writer.write_record(&record);
            }
            if let Some(buf) = &self.mismatch_buffer {
                buf.push(record);
            }
        } else if is_match
            && self.match_sample_permille > 0
            && let Some(writer) = &self.jsonl_writer
        {
            let seq = self.match_sample_seq.fetch_add(1, Ordering::Relaxed);
            if (seq % 1000) < u64::from(self.match_sample_permille) {
                let record = build_compare_record(&input, &cls);
                writer.write_record(&record);
            }
        }

        ShadowExecOutcome {
            verdict_label: cls.verdict,
        }
    }
}

/// Builds a redacted [`ShadowCompareRecord`] from `input` and `cls`.
// glue: ShadowCompareRecord builder respecting @@tidb_redact_log
pub fn build_compare_record(
    input: &ShadowExecInput,
    cls: &ShadowClassification,
) -> ShadowCompareRecord {
    let dt = OffsetDateTime::now_utc();
    let timestamp = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
        dt.year(),
        u8::from(dt.month()),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        dt.microsecond(),
    );
    let normalized_sql = tidb_parser::normalize(&input.raw_sql, "ON");
    let sql_digest = hex_encode(&Sha256::digest(normalized_sql.as_bytes()));
    let mode_upper = input.redact_mode.to_ascii_uppercase();
    let redact_on = !mode_upper.is_empty() && mode_upper != "OFF";
    let raw_sql_redacted = if redact_on {
        tidb_parser::normalize(&input.raw_sql, &mode_upper)
    } else {
        input.raw_sql.clone()
    };
    let bound_params_redacted = match mode_upper.as_str() {
        "" | "OFF" => input.bound_params_redacted.clone(),
        "MARKER" => input
            .bound_params_redacted
            .iter()
            .map(|p| tidb_base::redact::string("MARKER", p))
            .collect(),
        _ => input
            .bound_params_redacted
            .iter()
            .map(|_| "?".to_owned())
            .collect(),
    };
    let rs_sample_rows = input
        .sample_rows
        .iter()
        .map(|row| format_sample_row(row, &mode_upper))
        .collect();
    let proto_mode = if input.actual.proto_mode == SHADOW_PROTO_MODE_BINARY {
        "binary"
    } else {
        "text"
    };

    ShadowCompareRecord {
        timestamp,
        conn_id: input.conn_id,
        sql_digest,
        normalized_sql,
        raw_sql_redacted,
        param_types: input.param_types.clone(),
        bound_params_redacted,
        read_ts: input.header.read_ts,
        ts_source: input.header.ts_source.as_str(),
        ts_pinned: input.header.external_read_ts != ExternalReadTs::UnpinnedFresh,
        proto_mode,
        verdict: cls.verdict.clone(),
        blocked_by: cls.blocked_by.clone(),
        ruling_id: cls.ruling_id.clone(),
        expected_digest: WireDigestSummary::from(&input.header.expected),
        actual_digest: WireDigestSummary::from(&input.actual),
        rs_explain_brief: cls.explain_brief.clone(),
        rs_sample_rows,
        sample_truncated: input.sample_truncated,
        duration_us: u64::try_from(input.elapsed.as_micros()).unwrap_or(u64::MAX),
    }
}

fn format_sample_row(row: &[u8], mode_upper: &str) -> String {
    let raw = match std::str::from_utf8(row) {
        Ok(s) if s.chars().all(|c| !c.is_control() || c == '\t') => s.to_owned(),
        _ => format!("0x{}", hex_encode(row)),
    };
    match mode_upper {
        "" | "OFF" => raw,
        "MARKER" => tidb_base::redact::string("MARKER", &raw),
        _ => format!("<redacted {} bytes>", row.len()),
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
