//! Plan-aware shadow read comparison, `rulings.toml` / `T1` alignment, bounded mismatch ring
//! buffer, JSONL writer, and Prometheus metrics (`specs/tiproxy-shadow-reads/brief.md`
//! §3.3.3 & §3.3.4).

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write as _};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use regex::Regex;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use tidb_base::errno;
use tidb_expression::{Column, Expr, ExprRef};
use tidb_parser::ast;
use tidb_planner::base::{PhysicalKind, PhysicalPlan};
use tidb_planner::core::common_plans::Explain;
use tidb_planner::core::physical_plans::{
    NominalSort, PhysicalHashAgg, PhysicalProjection, PhysicalSelection, PhysicalSort,
    PhysicalStreamAgg, PhysicalTopN,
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
        | "current_resource_group" => true,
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
        Expr::Column(_) | Expr::CorrelatedColumn(_) | Expr::Constant(_) => false,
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

// glue: checks whether `by_items` cover at least one non-null unique key (`Schema::keys`)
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

    let check_keys = |schema: &tidb_expression::Schema| -> bool {
        schema.keys.iter().any(|key| {
            !key.is_empty() && key.iter().all(|col| sort_col_ids.contains(&col.unique_id))
        })
    };

    if check_keys(plan.schema()) {
        return true;
    }
    plan.children()
        .first()
        .is_some_and(|c| check_keys(c.schema()))
}

// glue: checks whether `plan` produces at most 1 row or deterministically ordered rows
fn child_is_strictly_ordered(plan: &dyn PhysicalPlan) -> bool {
    match plan.kind() {
        PhysicalKind::PointGet | PhysicalKind::TableDual | PhysicalKind::Simple => true,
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
        PhysicalKind::Projection => plan
            .children()
            .first()
            .is_some_and(|c| child_is_strictly_ordered(c.as_dyn())),
        _ => false,
    }
}

// glue: detects any Limit or TopN without a unique-key-covering sort in the plan tree
fn plan_has_nondeterministic_limit(plan: &dyn PhysicalPlan) -> bool {
    let here = match plan.kind() {
        PhysicalKind::Limit => !plan
            .children()
            .first()
            .is_some_and(|c| child_is_strictly_ordered(c.as_dyn())),
        PhysicalKind::TopN => !plan
            .as_any()
            .downcast_ref::<PhysicalTopN>()
            .is_some_and(|t| by_items_cover_unique_key(&t.by_items, plan)),
        _ => false,
    };
    here || plan
        .children()
        .iter()
        .any(|c| plan_has_nondeterministic_limit(c.as_dyn()))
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
            PhysicalKind::TableReader => "TableReader",
            PhysicalKind::TableScan => "TableScan",
            PhysicalKind::IndexReader => "IndexReader",
            PhysicalKind::IndexLookUpReader => "IndexLookUpReader",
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
    fn unwrap_proj(p: &dyn PhysicalPlan) -> &dyn PhysicalPlan {
        if p.kind() == PhysicalKind::Projection
            && let Some(c) = p.children().first()
        {
            return c.as_dyn();
        }
        p
    }

    let effective_top = unwrap_proj(plan);
    let order_mode = match effective_top.kind() {
        PhysicalKind::Simple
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
                PlanOrderMode::Unordered
            }
        }
        PhysicalKind::Limit => {
            if child_is_strictly_ordered(effective_top) {
                PlanOrderMode::StrictOrdered
            } else {
                PlanOrderMode::Unordered
            }
        }
        _ => PlanOrderMode::Unordered,
    };

    let has_nondeterministic_func =
        physical_plan_has_nondeterministic_func(plan) || raw_sql_has_nondeterministic_func(raw_sql);
    let has_nondeterministic_limit = plan_has_nondeterministic_limit(plan);
    let explain_brief = format_explain_brief(plan);

    PlanAnalysis {
        order_mode,
        has_nondeterministic_func,
        has_nondeterministic_limit,
        explain_brief,
    }
}

/// Extracts streaming output-row [`SortKeyItem`] expressions from `plan` when the top-level plan
/// is a `Sort` / `NominalSort` (or a `Projection` directly wrapping one whose projected columns
/// retain every sort key) so [`crate::shadow::RowOrderMonitor`] can verify O(1) adjacent-row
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
        PhysicalKind::Projection => {
            let proj = plan.as_any().downcast_ref::<PhysicalProjection>()?;
            let child = plan.children().first()?;
            let by_items = match child.kind() {
                PhysicalKind::Sort => &child.as_any().downcast_ref::<PhysicalSort>()?.by_items,
                PhysicalKind::NominalSort => {
                    &child.as_any().downcast_ref::<NominalSort>()?.by_items
                }
                _ => return None,
            };
            if by_items.is_empty() {
                return None;
            }
            // Map each sort-key column unique_id to its output column index in `proj.exprs`.
            let mut keys = Vec::with_capacity(by_items.len());
            for item in by_items {
                let Expr::Column(sort_col) = item.expr.as_ref() else {
                    return None;
                };
                let out_idx = proj.exprs.iter().position(
                    |e| matches!(e.as_ref(), Expr::Column(c) if c.unique_id == sort_col.unique_id),
                )?;
                let out_col = Column {
                    index: out_idx as isize,
                    ..sort_col.clone()
                };
                keys.push(SortKeyItem {
                    expr: Arc::new(Expr::Column(out_col)),
                    desc: item.desc,
                });
            }
            Some(keys)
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
        for table in parse_rulings_tables(rulings_toml) {
            let get = |k: &str| table.get(k).map(String::as_str);
            let Some(id) = get("id") else { continue };
            let Some(approver) = get("approver") else {
                continue;
            };
            if approver == "pending-owner" {
                continue;
            }
            let Some(plane) = get("plane") else { continue };
            let layer = get("layer").unwrap_or("none");
            if layer == "none" {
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
            t1_patterns,
        }
    }

    /// Returns the approved ruling ID (e.g. `"R44"`) if `(plane, raw_sql, err_code, detail)` is
    /// covered by an approved entry in `docs/testing/rulings.toml`.
    // glue: approved divergence ruling matcher
    pub fn match_ruling(
        &self,
        plane: &str,
        raw_sql: &str,
        err_code: Option<u16>,
        detail: &str,
    ) -> Option<&str> {
        // Explicit check for `R44` (`tidb_replica_read = 'learner'` -> 1235), which has
        // `layer = "none"` in `docs/testing/rulings.toml` but is explicitly required by
        // `brief.md` §3.3.3 #1 and §4.4 #5.
        if plane == "error"
            && err_code == Some(errno::ErrNotSupportedYet)
            && detail.contains("tidb_replica_read")
            && detail.contains("learner")
        {
            return Some("R44");
        }

        let trimmed_sql = raw_sql.trim();
        for r in &self.rulings {
            let plane_ok = if r.plane == "explain" {
                matches!(plane, "rows" | "order" | "columns" | "metadata")
                    && is_explain_sql(trimmed_sql)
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

/// Append-only JSONL file writer for `--shadow-mismatch-log=<path>`.
pub struct ShadowMismatchJsonlWriter {
    path: PathBuf,
    writer: Mutex<BufWriter<File>>,
}

impl ShadowMismatchJsonlWriter {
    /// Opens or creates `path` in append mode for writing one JSON object per line.
    // glue: JSONL shadow mismatch log file opener
    pub fn open(path: PathBuf) -> Result<Self, std::io::Error> {
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            writer: Mutex::new(BufWriter::new(file)),
        })
    }

    /// Serializes `record` as one JSON line and flushes it to disk.
    // glue: JSONL shadow mismatch record writer
    pub fn write_record(&self, record: &ShadowCompareRecord) {
        let Ok(line) = serde_json::to_string(record) else {
            return;
        };
        let mut w = self.writer.lock();
        if let Err(err) = writeln!(w, "{line}").and_then(|()| w.flush()) {
            let path_str = self.path.display().to_string();
            let err_str = err.to_string();
            tidb_base::log_warn!(
                "failed to write shadow mismatch JSONL record",
                "path" => path_str.as_str(),
                "error" => err_str.as_str(),
            );
        }
    }
}

/// Configuration for [`PlanAwareShadowComparator`].
pub struct ShadowComparatorConfig {
    pub mismatch_buffer: Option<Arc<ShadowMismatchBuffer>>,
    pub mismatch_log_path: Option<PathBuf>,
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
            rulings: None,
        }
    }
}

/// Production [`ShadowCompareHandler`] implementing the full `brief.md` §3.3.3 plan-aware
/// decision tree and §3.3.4 diagnostics (Prometheus metrics, bounded ring buffer, and JSONL log).
pub struct PlanAwareShadowComparator {
    mismatch_buffer: Option<Arc<ShadowMismatchBuffer>>,
    jsonl_writer: Option<ShadowMismatchJsonlWriter>,
    rulings: Option<Arc<ShadowRulingsMatcher>>,
}

impl PlanAwareShadowComparator {
    /// Builds a new comparator, opening `--shadow-mismatch-log` if configured.
    // glue: plan-aware shadow comparator constructor
    pub fn new(cfg: ShadowComparatorConfig) -> Result<Self, std::io::Error> {
        let jsonl_writer = match cfg.mismatch_log_path {
            Some(path) => Some(ShadowMismatchJsonlWriter::open(path)?),
            None => None,
        };
        Ok(Self {
            mismatch_buffer: cfg.mismatch_buffer,
            jsonl_writer,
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
        if input.actual.result_kind == SHADOW_RESULT_KIND_ERR
            && input.actual.err_code == errno::ErrGCTooEarly
        {
            return ShadowClassification::simple("skipped_gc", explain_brief);
        }

        let expected = &input.header.expected;
        let actual = &input.actual;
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
            // Check approved rulings (e.g. `R44` `tidb_replica_read = 'learner'`) BEFORE `T1`.
            if let Some(rid) =
                matcher.match_ruling("error", &input.raw_sql, Some(actual.err_code), &err_msg_str)
            {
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
                // Multiset and row count match, only order differs: check all-row streaming
                // local ORDER BY monotonicity (`brief.md` §3.3.3 #4, Lydia `M2`).
                if input.order_violated {
                    if let Some(rid) = matcher.match_ruling("order", &input.raw_sql, None, "") {
                        return ShadowClassification::ruled(rid, explain_brief);
                    }
                    return ShadowClassification::simple("mismatch_order", explain_brief);
                }
                ShadowClassification::simple("tie_or_order_diff", explain_brief)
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
        //    (`match`, `match_unpinned`, and `both_error` are matching outcomes).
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
    let bound_params_redacted = if redact_on {
        input
            .bound_params_redacted
            .iter()
            .map(|_| "?".to_owned())
            .collect()
    } else {
        input.bound_params_redacted.clone()
    };
    let rs_sample_rows = input
        .sample_rows
        .iter()
        .map(|row| format_sample_row(row, redact_on))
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

fn format_sample_row(row: &[u8], redact: bool) -> String {
    if redact {
        return format!("<redacted {} bytes>", row.len());
    }
    match std::str::from_utf8(row) {
        Ok(s) if s.chars().all(|c| !c.is_control() || c == '\t') => s.to_owned(),
        _ => format!("0x{}", hex_encode(row)),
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
