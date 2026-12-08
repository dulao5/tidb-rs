//! go-file: pkg/util/hint/hint_query_block.go
//!
//! The query block handler (block D13.3): numbers the SELECT blocks of a statement (Go
//! writes `SelectStmt.QueryBlockOffset` in `Enter`) and resolves query block names.
//!
//! Mapping:
//! - The Rust AST has no `QueryBlockOffset` field: the handler keeps the offsets keyed by the
//!   address of each `SelectStmt` it visited ([`QBHintHandler::query_block_offset`]); a
//!   SELECT it never visited reads 0, Go's unset field (`BuildLogicalPlanForTest` never
//!   walks the handler). The handler is built per statement and dropped with it, so an
//!   address is not reused while it lives.
//! - Go mutates `node.TableHints = p.handleViewHints(...)` in `Enter`; since `accept` walks
//!   an immutable `&Stmt`, the handler records the filtered `left_hints` per `SelectStmt`
//!   address ([`QBHintHandler::select_left_hints`]) for `PlanBuilder::push_table_hints`.
//! - Go keeps the warning handler (the statement context) in the handler; here the methods
//!   that may warn take it as an argument (`M-CTX`), `None` being Go's nil handler.
//! - `ast.Node.Accept(handler)` is [`QBHintHandler::accept`] over the plan-cache AST walker
//!   (`Walker`, Go's `Accept` order).

use std::collections::{HashMap, HashSet};

use tidb_base::{Arg, Error, errors};
use tidb_parser::ast::{SelectStmt, Stmt, TableOptimizerHint};
use tidb_parser::model::CIStr;
use tidb_sessionctx::stmtctx::StatementContext;

use crate::core::expression_rewriter::node_addr;
use crate::core::plan_cacheable_checker::{CNode, Visit, Walker};
use crate::hint::hint::HintTable;
use crate::hint::hint_processor::{NodeType, restore_table_optimizer_hint};

/// The address of an `ast.TableOptimizerHint` in the statement's AST (Go's pointer identity).
// glue: Go *ast.TableOptimizerHint pointer identity for dedup in GetCurrentStmtHints
pub type HintAddr = usize;

const HINT_QB_NAME: &str = "qb_name";

/// hintWarnHandler is used to handle the warning when parsing hints.
pub trait HintWarnHandler {
    // glue: interface method of hintWarnHandler
    fn set_hint_warning(&self, warn: &str);
    // glue: interface method of hintWarnHandler
    fn set_hint_warning_from_error(&self, err: Error);
}

impl HintWarnHandler for StatementContext {
    // glue: StatementContext implements hintWarnHandler
    fn set_hint_warning(&self, warn: &str) {
        StatementContext::set_hint_warning(self, warn);
    }
    // glue: StatementContext implements hintWarnHandler
    fn set_hint_warning_from_error(&self, err: Error) {
        StatementContext::set_hint_warning_from_error(self, err);
    }
}

/// QBHintHandler is used to handle hints at different query blocks.
/// See the 2 examples below:
///
/// 1) `select /*+ use_index(@sel_2 t2, a) */ * from t1, (select a*2 as b from t2) tx where a>b`;
///
/// 2) `select /*+ use_index(@qb_xxx t2, a) */ * from t1, (select /*+ qb_name(qb_xxx) */ a*2 as b from t2) tx where a>b`;
///
/// In both cases, the `use_index` hint doesn't take effect directly, since a specific qb_name is specified, and this
/// QBHintHandler is used to handle this cases.
#[derive(Debug, Default)]
pub struct QBHintHandler {
    /// map[QBName]SelectOffset
    pub qb_name_to_sel_offset: Option<HashMap<String, isize>>,

    // Used for the view's hint
    /// map[QBName]HintedTable
    pub view_qb_name_to_table: Option<HashMap<String, Vec<HintTable>>>,
    /// map[QBName]Hints
    pub view_qb_name_to_hints: Option<HashMap<String, Vec<TableOptimizerHint>>>,

    select_stmt_offset: isize,

    /// `SelectStmt.QueryBlockOffset` of each visited SELECT, by node address (module doc).
    query_block_offsets: HashMap<usize, isize>,
    /// Filtered `SelectStmt.TableHints` left after `handleViewHints`, keyed by `SelectStmt`
    /// address (stores `(HintAddr, TableOptimizerHint)` to preserve Go pointer identity).
    select_left_hints: HashMap<usize, Vec<(HintAddr, TableOptimizerHint)>>,
    /// A boundary reached during [`QBHintHandler::accept`].
    walk_err: Option<Error>,
}

/// QBHintBuildState stores the per-build runtime state for a QBHintHandler.
/// The handler itself only keeps AST-derived metadata and can be shared safely.
#[derive(Debug, Default)]
pub struct QBHintBuildState {
    /// map[QueryBlockOffset]Hints (keeping original AST pointer address for Go `slices.Contains` parity)
    pub qb_offset_to_hints: Option<HashMap<isize, Vec<(HintAddr, TableOptimizerHint)>>>,
    /// map[QBName]Used
    pub view_qb_name_used: Option<HashSet<String>>,
}

/// NewQBHintHandler creates a QBHintHandler.
///
/// Go stores the warning handler; it is passed to the methods that warn (module doc).
// go: NewQBHintHandler L2 (the warning handler is an argument of the methods, M-CTX)
pub fn new_qb_hint_handler() -> QBHintHandler {
    QBHintHandler::default()
}

const DEFAULT_UPDATE_BLOCK_NAME: &str = "upd_1";
const DEFAULT_DELETE_BLOCK_NAME: &str = "del_1";
const DEFAULT_SELECT_BLOCK_PREFIX: &str = "sel_";

impl QBHintHandler {
    /// NewBuildState creates the per-build runtime state for the handler.
    // go: QBHintHandler.NewBuildState L1
    pub fn new_build_state(&self) -> QBHintBuildState {
        let mut state = QBHintBuildState::default();
        let Some(m) = &self.view_qb_name_to_table else {
            return state;
        };
        if m.is_empty() {
            return state;
        }
        state.view_qb_name_used = Some(HashSet::with_capacity(m.len()));
        state
    }

    /// MaxSelectStmtOffset returns the current stmt offset.
    // go: QBHintHandler.MaxSelectStmtOffset L1
    pub fn max_select_stmt_offset(&self) -> isize {
        self.select_stmt_offset
    }

    /// `node.Accept(handler)`: walks the statement in Go's `Accept` order, numbering the
    /// SELECT blocks. A node the Rust AST does not have stops the walk (`blocked-by:D02.2`:
    /// the offsets of the blocks after it would be unknown).
    // glue: ast.Node.Accept(QBHintHandler)
    pub fn accept(
        &mut self,
        node: &Stmt,
        warn_handler: Option<&dyn HintWarnHandler>,
    ) -> Result<(), Error> {
        let mut v = AcceptVisitor {
            h: self,
            warn_handler,
        };
        Walker(&mut v).stmt(node);
        match self.walk_err.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Go's `sel.QueryBlockOffset` (module doc): 0 for a SELECT the handler did not visit.
    // glue: SelectStmt.QueryBlockOffset (not in the Rust AST)
    pub fn query_block_offset(&self, sel: &SelectStmt) -> isize {
        self.query_block_offsets
            .get(&node_addr(sel))
            .copied()
            .unwrap_or(0)
    }

    /// Filtered `SelectStmt.TableHints` remaining after `handleViewHints` (module doc).
    // glue: Go Enter mutating node.TableHints = p.handleViewHints(...)
    pub fn select_left_hints(&self, sel: &SelectStmt) -> Option<&[(HintAddr, TableOptimizerHint)]> {
        self.select_left_hints
            .get(&node_addr(sel))
            .map(Vec::as_slice)
    }

    /// Enter implements Visitor interface.
    ///
    /// The Rust AST has no UPDATE / DELETE (their `checkQueryBlockHints(node.TableHints, 0)`)
    /// or CREATE BINDING statements (Go skips the children of EXPLAIN and CREATE BINDING).
    // go: QBHintHandler.Enter L2 (UPDATE / DELETE / CREATE BINDING are not in the Rust AST)
    fn enter(
        &mut self,
        n: CNode<'_>,
        warn_handler: Option<&dyn HintWarnHandler>,
    ) -> Result<bool, Error> {
        match n {
            CNode::Select(node) => {
                self.select_stmt_offset += 1;
                let offset = self.select_stmt_offset;
                let addr = node_addr(node);
                self.query_block_offsets.insert(addr, offset);
                // Handle the view hints and update the left hint.
                let left = self.handle_view_hints(&node.table_hints, offset, warn_handler);
                let left_refs: Vec<&TableOptimizerHint> = left.iter().map(|(_, h)| h).collect();
                self.check_query_block_hints(&left_refs, offset, warn_handler);
                self.select_left_hints.insert(addr, left);
            }
            CNode::Explain => return Ok(true),
            _ => {}
        }
        Ok(false)
    }

    /// Leave implements Visitor interface.
    // go: QBHintHandler.Leave L1
    fn leave(&self) -> bool {
        true
    }

    /// checkQueryBlockHints checks the validity of query blocks and records the map of query block name to select offset.
    // go: QBHintHandler.checkQueryBlockHints L1 [M-CTX]
    fn check_query_block_hints(
        &mut self,
        hints: &[&TableOptimizerHint],
        offset: isize,
        warn_handler: Option<&dyn HintWarnHandler>,
    ) {
        let mut qb_name = String::new();
        for hint in hints {
            if hint.hint_name.l != HINT_QB_NAME {
                continue;
            }
            if !qb_name.is_empty() {
                if let Some(wh) = warn_handler {
                    wh.set_hint_warning(&format!(
                        "There are more than two query names in same query block, using the first one {qb_name}"
                    ));
                }
            } else {
                qb_name = hint.qb_name.l.clone();
            }
        }
        if qb_name.is_empty() {
            return;
        }
        let m = self.qb_name_to_sel_offset.get_or_insert_with(HashMap::new);
        match m.entry(qb_name) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                if let Some(wh) = warn_handler {
                    let existing = entry.key();
                    wh.set_hint_warning(&format!(
                        "Duplicate query block name {existing}, only the first one is effective"
                    ));
                }
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(offset);
            }
        }
    }

    /// Returns Go's `leftHints` (paired with original AST pointer addresses for `GetCurrentStmtHints`).
    // go: QBHintHandler.handleViewHints L1 [M-CTX]
    fn handle_view_hints(
        &mut self,
        hints: &[TableOptimizerHint],
        offset: isize,
        warn_handler: Option<&dyn HintWarnHandler>,
    ) -> Vec<(HintAddr, TableOptimizerHint)> {
        if hints.is_empty() {
            return Vec::new();
        }

        let mut used_hints = vec![false; hints.len()];
        // handle the query block name hints for view
        for (i, hint) in hints.iter().enumerate() {
            if hint.hint_name.l != HINT_QB_NAME || hint.tables.is_empty() {
                continue;
            }
            used_hints[i] = true;
            let map = self.view_qb_name_to_table.get_or_insert_with(HashMap::new);
            let qb_name = &hint.qb_name.l;
            if qb_name.is_empty() {
                continue;
            }
            if map.contains_key(qb_name) {
                if let Some(wh) = warn_handler {
                    wh.set_hint_warning(&format!(
                        "Duplicate query block name {qb_name} for view's query block hint, only the first one is effective"
                    ));
                }
            } else {
                let mut tables = hint.tables.clone();
                if offset != 1 && tables[0].qb_name.l.is_empty() {
                    // If there are some qb_name hints for view are not defined in the first query block,
                    // we should add the query block number where it is located to the first table in the view's qb_name hint table list.
                    tables[0].qb_name =
                        CIStr::new(&format!("{DEFAULT_SELECT_BLOCK_PREFIX}{offset}"));
                }
                map.insert(qb_name.clone(), tables);
            }
        }

        // handle the view hints
        for (i, hint) in hints.iter().enumerate() {
            if used_hints[i] || hint.hint_name.l == HINT_QB_NAME {
                continue;
            }

            let mut ok = false;
            let mut qb_name = hint.qb_name.l.as_str();
            if !qb_name.is_empty() {
                ok = self
                    .view_qb_name_to_table
                    .as_ref()
                    .is_some_and(|m| m.contains_key(qb_name));
            } else if !hint.tables.is_empty() {
                // Only support to define the tables belong to the same query block in one view hint
                qb_name = hint.tables[0].qb_name.l.as_str();
                ok = self
                    .view_qb_name_to_table
                    .as_ref()
                    .is_some_and(|m| m.contains_key(qb_name));
                if ok {
                    for table in &hint.tables {
                        if table.qb_name.l != qb_name {
                            ok = false;
                            break;
                        }
                    }
                    if !ok {
                        if let Some(wh) = warn_handler {
                            wh.set_hint_warning(
                                "Only one query block name is allowed in a view hint, otherwise the hint will be invalid",
                            );
                        }
                        used_hints[i] = true;
                    }
                }
            }

            if ok {
                used_hints[i] = true;
                self.view_qb_name_to_hints
                    .get_or_insert_with(HashMap::new)
                    .entry(qb_name.to_owned())
                    .or_default()
                    .push(hint.clone());
            }
        }

        let mut left_hints = Vec::new();
        for (i, hint) in hints.iter().enumerate() {
            if !used_hints[i] {
                left_hints.push((hint as *const TableOptimizerHint as usize, hint.clone()));
            }
        }
        left_hints
    }

    /// HandleUnusedViewHints handle the unused view hints.
    // go: QBHintHandler.HandleUnusedViewHints L1 [M-CTX]
    pub fn handle_unused_view_hints(
        &self,
        state: Option<&QBHintBuildState>,
        warn_handler: Option<&dyn HintWarnHandler>,
        mut warn: Vec<String>,
    ) -> Vec<String> {
        let Some(state) = state else {
            return warn;
        };

        warn.clear();
        if let Some(m) = &self.view_qb_name_to_table {
            for qb_name in m.keys() {
                let ok = state
                    .view_qb_name_used
                    .as_ref()
                    .is_some_and(|u| u.contains(qb_name));
                if !ok && warn_handler.is_some() {
                    warn.push(format!(
                        "The qb_name hint {qb_name} is unused, please check whether the table list in the qb_name hint {qb_name} is correct"
                    ));
                }
            }
        }
        warn
    }

    /// getBlockName finds the offset of query block name. It uses 0 as offset for top level update or delete,
    /// -1 for invalid block name.
    // go: QBHintHandler.getBlockOffset L1
    fn get_block_offset(&self, block_name: &CIStr) -> isize {
        if let Some(m) = &self.qb_name_to_sel_offset
            && let Some(level) = m.get(&block_name.l)
        {
            return *level;
        }
        // Handle the default query block name.
        if block_name.l == DEFAULT_UPDATE_BLOCK_NAME || block_name.l == DEFAULT_DELETE_BLOCK_NAME {
            return 0;
        }
        if let Some(suffix) = block_name.l.strip_prefix(DEFAULT_SELECT_BLOCK_PREFIX) {
            let (level, err) = tidb_base::gostd::strconv::parse_int(suffix.as_bytes(), "ParseInt");
            if err.is_err() || level > self.select_stmt_offset as i64 {
                return -1;
            }
            return level as isize;
        }
        -1
    }

    /// SetWarns set the warning from a list of strings.
    // go: QBHintHandler.SetWarns L1 [M-CTX]
    pub fn set_warns(&self, warn_handler: Option<&dyn HintWarnHandler>, warns: &[String]) {
        let Some(warn_handler) = warn_handler else {
            return;
        };
        for one in warns {
            warn_handler.set_hint_warning(one);
        }
    }

    /// GetHintOffset gets the offset of stmt that the hints take effects.
    // go: QBHintHandler.GetHintOffset L1
    pub fn get_hint_offset(&self, qb_name: &CIStr, current_offset: isize) -> isize {
        if !qb_name.l.is_empty() {
            return self.get_block_offset(qb_name);
        }
        current_offset
    }

    /// Called by `GetCurrentStmtHints` and `ParseHintsSet` for each parsed hint.
    // go: QBHintHandler.checkTableQBName L1
    pub(crate) fn check_table_qb_name(&self, tables: &[HintTable]) -> bool {
        for table in tables {
            if !table.qb_name.l.is_empty() && self.get_block_offset(&table.qb_name) < 0 {
                return false;
            }
        }
        true
    }

    /// isHint4View checks whether the hint targets a view query block.
    // go: QBHintHandler.isHint4View L1
    pub fn is_hint4_view(&self, hint: &TableOptimizerHint) -> bool {
        if !hint.qb_name.l.is_empty() {
            return self
                .view_qb_name_to_table
                .as_ref()
                .is_some_and(|m| m.contains_key(&hint.qb_name.l));
        }
        let mut all_view_hints = true;
        for table in &hint.tables {
            let qb_name = &table.qb_name.l;
            let ok = self
                .view_qb_name_to_table
                .as_ref()
                .is_some_and(|m| m.contains_key(qb_name));
            if !ok {
                all_view_hints = false;
                break;
            }
        }
        all_view_hints
    }

    /// GetCurrentStmtHints extracts all hints that take effects at current stmt.
    // go: QBHintHandler.GetCurrentStmtHints L1 [M-CTX]
    pub fn get_current_stmt_hints(
        &self,
        hints: &[(HintAddr, TableOptimizerHint)],
        current_offset: isize,
        state: Option<&mut QBHintBuildState>,
        warn_handler: Option<&dyn HintWarnHandler>,
    ) -> Vec<TableOptimizerHint> {
        let mut local = QBHintBuildState::default();
        let state = state.unwrap_or(&mut local);
        let m = state.qb_offset_to_hints.get_or_insert_with(HashMap::new);
        for (addr, hint) in hints {
            if hint.hint_name.l == HINT_QB_NAME {
                continue;
            }
            let offset = self.get_hint_offset(&hint.qb_name, current_offset);
            if offset < 0 || !self.check_table_qb_name(&hint.tables) {
                if let Some(wh) = warn_handler {
                    let hint_str = restore_table_optimizer_hint(hint);
                    wh.set_hint_warning(&format!(
                        "Hint {hint_str} is ignored due to unknown query block name"
                    ));
                }
                continue;
            }
            let entry = m.entry(offset).or_default();
            if !entry.iter().any(|(a, _)| *a == *addr) {
                entry.push((*addr, hint.clone()));
            }
        }
        m.get(&current_offset)
            .map(|v| v.iter().map(|(_, h)| h.clone()).collect())
            .unwrap_or_default()
    }

    /// MarkViewQBNameUsed records that the named view qb hint was used in the current build.
    // go: QBHintHandler.MarkViewQBNameUsed L1
    pub fn mark_view_qb_name_used(&self, qb_name: &str, state: Option<&mut QBHintBuildState>) {
        let Some(state) = state else {
            return;
        };
        let Some(used) = &mut state.view_qb_name_used else {
            return;
        };
        used.insert(qb_name.to_owned());
    }
}

/// The handler with the warning handler of one walk (`Visit` has no extra arguments).
// glue: ast.Visitor (QBHintHandler.Enter / Leave)
struct AcceptVisitor<'h, 'w> {
    h: &'h mut QBHintHandler,
    warn_handler: Option<&'w dyn HintWarnHandler>,
}

impl Visit for AcceptVisitor<'_, '_> {
    // glue: ast.Visitor
    fn enter(&mut self, n: CNode<'_>) -> bool {
        match self.h.enter(n, self.warn_handler) {
            Ok(skip) => skip,
            Err(e) => {
                self.fail(e);
                true
            }
        }
    }
    // glue: ast.Visitor
    fn leave(&mut self, _: CNode<'_>) -> bool {
        self.h.walk_err.is_none() && self.h.leave()
    }
    // glue: ast.Visitor
    fn fail(&mut self, e: Error) {
        if self.h.walk_err.is_none() {
            self.h.walk_err = Some(e);
        }
    }
}

/// GenerateQBName builds QBName from offset.
// go: GenerateQBName L1
pub fn generate_qb_name(node_type: NodeType, qb_offset: isize) -> Result<CIStr, Error> {
    if qb_offset == 0 {
        if node_type == NodeType::TypeDelete {
            return Ok(CIStr::new(DEFAULT_DELETE_BLOCK_NAME));
        }
        if node_type == NodeType::TypeUpdate {
            return Ok(CIStr::new(DEFAULT_UPDATE_BLOCK_NAME));
        }
        return Err(errors::errorf(
            "Unexpected NodeType %d when block offset is 0",
            &[Arg::Int(node_type as i64, "hint.NodeType")],
        ));
    }
    Ok(CIStr::new(&format!(
        "{DEFAULT_SELECT_BLOCK_PREFIX}{qb_offset}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_parser::ast::{Expr, ResultSetNode, SetOprNode};
    use tidb_parser::{ParseOptions, parse};

    fn stmt(sql: &str) -> Stmt {
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap()
    }

    #[test]
    fn select_blocks_are_numbered_in_walk_order() {
        // Go: the outer SELECT is 1, then the derived table in FROM, then the subquery in
        // WHERE (SelectStmt.Accept visits Fields, From, Where, ...).
        let s = stmt("select a from (select b from t2) x where a > (select max(c) from t3)");
        let mut h = new_qb_hint_handler();
        h.accept(&s, None).unwrap();
        assert_eq!(h.max_select_stmt_offset(), 3);
        let Stmt::Select(outer) = &s else { panic!() };
        assert_eq!(h.query_block_offset(outer), 1);
        let from = outer.from.as_ref().unwrap();
        let derived = match from.table_refs.left.as_ref() {
            Some(ResultSetNode::TableSource(ts)) => match &ts.source {
                ResultSetNode::Select(s) => s,
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        };
        assert_eq!(h.query_block_offset(derived), 2);
        let Some(Expr::Binary(b)) = &outer.where_ else {
            panic!()
        };
        let Expr::Subquery(sq) = &b.r else { panic!() };
        let ResultSetNode::Select(sub) = &sq.query else {
            panic!()
        };
        assert_eq!(h.query_block_offset(sub), 3);
        // A SELECT the handler never visited reads Go's unset field.
        let other = stmt("select 1");
        let Stmt::Select(o) = &other else { panic!() };
        assert_eq!(h.query_block_offset(o), 0);
    }

    #[test]
    fn set_operation_blocks_are_numbered_left_to_right() {
        let s = stmt("select a from t union all select b from t2 union select c from t3");
        let mut h = new_qb_hint_handler();
        h.accept(&s, None).unwrap();
        assert_eq!(h.max_select_stmt_offset(), 3);
        let Stmt::SetOpr(so) = &s else { panic!() };
        let offs: Vec<isize> = so
            .select_list
            .selects
            .iter()
            .map(|n| match n {
                SetOprNode::Select(s) => h.query_block_offset(s),
                _ => -1,
            })
            .collect();
        assert_eq!(offs, vec![1, 2, 3]);
    }

    #[test]
    fn qb_name_and_cross_block_hints_route_like_go() {
        let s = stmt(
            "select /*+ use_index(@qb_inner t2, idx_a) hash_agg() */ * from t1, (select /*+ qb_name(qb_inner) */ a from t2) tx",
        );
        let mut h = new_qb_hint_handler();
        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        h.accept(&s, Some(&sc)).unwrap();
        assert_eq!(h.get_hint_offset(&CIStr::new("qb_inner"), 1), 2);
        let Stmt::Select(outer) = &s else { panic!() };
        let mut st = h.new_build_state();
        let outer_left = h.select_left_hints(outer).unwrap();
        let cur1 = h.get_current_stmt_hints(outer_left, 1, Some(&mut st), Some(&sc));
        assert_eq!(cur1.len(), 1);
        assert_eq!(cur1[0].hint_name.l, "hash_agg");
        let cur2 = h.get_current_stmt_hints(&[], 2, Some(&mut st), Some(&sc));
        assert_eq!(cur2.len(), 1);
        assert_eq!(cur2[0].hint_name.l, "use_index");
        assert!(sc.get_warnings().is_empty());

        // Unknown QB name warns and is ignored.
        let s_bad = stmt("select /*+ use_index(@no_such_qb t1, idx_a) */ * from t1");
        let mut h2 = new_qb_hint_handler();
        let sc2 = tidb_sessionctx::stmtctx::new_stmt_ctx();
        h2.accept(&s_bad, Some(&sc2)).unwrap();
        let Stmt::Select(sel_bad) = &s_bad else {
            panic!()
        };
        let cur =
            h2.get_current_stmt_hints(h2.select_left_hints(sel_bad).unwrap(), 1, None, Some(&sc2));
        assert!(cur.is_empty());
        assert_eq!(sc2.get_warnings().len(), 1);
        assert!(
            sc2.get_warnings()[0]
                .err
                .to_string()
                .contains("unknown query block name")
        );
    }

    #[test]
    fn block_names_resolve_like_go() {
        let mut h = new_qb_hint_handler();
        h.accept(&stmt("select a from (select b from t2) x"), None)
            .unwrap();
        assert_eq!(h.get_hint_offset(&CIStr::new(""), 7), 7);
        assert_eq!(h.get_hint_offset(&CIStr::new("sel_2"), 1), 2);
        assert_eq!(h.get_hint_offset(&CIStr::new("SEL_3"), 1), -1);
        assert_eq!(h.get_hint_offset(&CIStr::new("sel_x"), 1), -1);
        assert_eq!(h.get_hint_offset(&CIStr::new("upd_1"), 1), 0);
        assert_eq!(h.get_hint_offset(&CIStr::new("del_1"), 1), 0);
        assert_eq!(h.get_hint_offset(&CIStr::new("qb"), 1), -1);
        h.qb_name_to_sel_offset = Some(HashMap::from([("qb".to_owned(), 2)]));
        assert_eq!(h.get_hint_offset(&CIStr::new("qb"), 1), 2);
        let tables = [HintTable {
            qb_name: CIStr::new("sel_9"),
            ..Default::default()
        }];
        assert!(!h.check_table_qb_name(&tables));
        assert!(h.check_table_qb_name(&[HintTable::default()]));
    }

    #[test]
    fn unused_view_hints_and_build_state() {
        let mut h = new_qb_hint_handler();
        assert_eq!(
            h.handle_unused_view_hints(None, None, vec!["x".into()]),
            vec!["x".to_owned()]
        );
        h.view_qb_name_to_table = Some(HashMap::from([("v".to_owned(), vec![])]));
        let mut st = h.new_build_state();
        assert!(st.view_qb_name_used.is_some());
        let warn = h.handle_unused_view_hints(
            Some(&st),
            Some(&tidb_sessionctx::stmtctx::new_stmt_ctx()),
            vec![],
        );
        assert_eq!(warn.len(), 1);
        h.mark_view_qb_name_used("v", Some(&mut st));
        let warn = h.handle_unused_view_hints(
            Some(&st),
            Some(&tidb_sessionctx::stmtctx::new_stmt_ctx()),
            vec![],
        );
        assert!(warn.is_empty());
        // No warning handler: no warning (Go checks p.warnHandler != nil).
        let st = h.new_build_state();
        assert!(
            h.handle_unused_view_hints(Some(&st), None, vec![])
                .is_empty()
        );
    }
}
