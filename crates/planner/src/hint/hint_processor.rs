//! go-file: pkg/util/hint/hint_processor.go
//!
//! Hint extraction, restoration, collection, binding, and `ParseHintsSet` (blocks D13.2 & D13.3).

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::errno as errcode;
use tidb_base::terror::ClassParser;
use tidb_base::{Error, errors};
use tidb_parser::ast::{
    self, Expr, IndexHint, Join, OrderByClause, ResultSetNode, SelectStmt, SetOprNode,
    SetOprSelectList, SetOprStmt, Stmt, TableName, TableOptimizerHint, WindowSpec, WithClause,
};
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};

use crate::hint::hint::is_stmt_hint;
use crate::hint::hint_query_block::{generate_qb_name, new_qb_hint_handler};

const HINT_QB_NAME: &str = "qb_name";

/// HintsSet contains all hints of a query.
#[derive(Clone, Debug, Default)]
pub struct HintsSet {
    /// Slice offset is the traversal order of `SelectStmt` in the AST.
    table_hints: Vec<Vec<TableOptimizerHint>>,
    /// Slice offset is the traversal order of `TableName` in the AST (inside a query block).
    index_hints: Vec<Vec<IndexHint>>,
}

impl HintsSet {
    /// GetStmtHints gets all statement-level hints.
    // go: HintsSet.GetStmtHints L1
    pub fn get_stmt_hints(&self) -> Vec<TableOptimizerHint> {
        let mut result = Vec::new();
        if let Some(first) = self.table_hints.first() {
            result.extend(first.iter().cloned());
        }
        for t_hints in self.table_hints.iter().skip(1) {
            for h in t_hints {
                if is_stmt_hint(h) {
                    result.push(h.clone());
                }
            }
        }
        result
    }

    /// ContainTableHint checks whether the table hint set contains a hint.
    // go: HintsSet.ContainTableHint L1
    pub fn contain_table_hint(&self, hint: &str) -> bool {
        // Match Go `tableHint.HintName.String() == hint` (original case `.o`).
        for table_hints_for_block in &self.table_hints {
            for table_hint in table_hints_for_block {
                if table_hint.hint_name.o == hint {
                    return true;
                }
            }
        }
        false
    }

    /// Restore returns the string format of HintsSet.
    // go: HintsSet.Restore L1
    pub fn restore(&self) -> Result<String, Error> {
        let mut hints_str = Vec::with_capacity(self.table_hints.len() + self.index_hints.len());
        for tbl_hints in &self.table_hints {
            for tbl_hint in tbl_hints {
                hints_str.push(restore_table_optimizer_hint(tbl_hint));
            }
        }
        for idx_hints in &self.index_hints {
            for idx_hint in idx_hints {
                hints_str.push(restore_index_hint(idx_hint)?);
            }
        }
        Ok(hints_str.join(", "))
    }
}

/// setTableHints4StmtNode sets table hints for a SELECT statement.
// go: setTableHints4StmtNode L2 (UPDATE / DELETE are not in the Rust AST)
fn set_table_hints4_select(sel: &mut SelectStmt, hints: Vec<TableOptimizerHint>) {
    sel.table_hints = hints;
    // Clear select_stmt_opts.table_hints too so synthetic ASTs or fallback readers never
    // retain stale inline hints after BindHint overwrites the statement's hints.
    sel.select_stmt_opts.table_hints.clear();
}

/// NodeType represents the statement kind used by hint generation and query block naming.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum NodeType {
    /// TypeUpdate for Update.
    TypeUpdate = 0,
    /// TypeDelete for DELETE.
    TypeDelete = 1,
    /// TypeSelect for SELECT.
    TypeSelect = 2,
    /// TypeInvalid for unexpected statements.
    TypeInvalid = 3,
}

/// nodeType4Stmt returns the NodeType for a statement. The type is used for SQL bind.
// go: nodeType4Stmt L2 (INSERT / UPDATE / DELETE are not in the Rust AST)
pub fn node_type4_stmt(node: &Stmt) -> NodeType {
    match node {
        Stmt::Select(_) => NodeType::TypeSelect,
        _ => NodeType::TypeInvalid,
    }
}

/// ExtractTableHintsFromStmtNode extracts table hints from this node.
///
/// The Rust AST has SELECT and set operations of the statements Go handles here; UPDATE,
/// DELETE and INSERT are not in it (D02.2), and the warning handler is only used by the
/// INSERT arm (`checkInsertStmtHintDuplicated`), so it is not a parameter. A set operation
/// whose operand is a nested list (`SetOprSelectList`) contributes nothing, as in Go (the
/// list is not a `SelectStmt`).
// go: ExtractTableHintsFromStmtNode L2 (UPDATE / DELETE / INSERT are not in the Rust AST)
pub fn extract_table_hints_from_stmt_node(node: &Stmt) -> Vec<&TableOptimizerHint> {
    match node {
        Stmt::Select(x) => x.table_hints.iter().collect(),
        Stmt::SetOpr(x) => {
            let mut result = Vec::new();
            for s in &x.select_list.selects {
                if let SetOprNode::Select(sel) = s {
                    result.extend(sel.table_hints.iter());
                }
            }
            result
        }
        _ => Vec::new(),
    }
}

/// The codes of the parser's error values `extractHintWarns` compares with
/// (`pkg/parser/yy_parser.go` / `lexer.go` variables, `terror.ClassParser.NewStd(code)`).
/// The Rust parser does not define them (D02.1) and the error registry of the parser class
/// does not hold these codes, so `Equal` is evaluated on the error's identity, as pingcap
/// errors' `Equal` does for normalized errors: the RFC code `parser:<code>`.
// glue: the parser's error variables (D02.1)
const PARSER_HINT_ERROR_CODES: [u16; 7] = [
    errcode::ErrParse,
    errcode::ErrWarnOptimizerHintUnsupportedHint,
    errcode::ErrWarnOptimizerHintInvalidToken,
    errcode::ErrWarnMemoryQuotaOverflow,
    errcode::ErrWarnOptimizerHintParseError,
    errcode::ErrWarnOptimizerHintInvalidInteger,
    errcode::ErrWarnOptimizerHintWrongPos,
];

/// `parser.ErrXxx.Equal(w)` for one of [`PARSER_HINT_ERROR_CODES`].
// glue: pingcap errors Error.Equal of a normalized error (ids compared)
fn is_parser_hint_error(w: &Error) -> bool {
    let w = errors::cause(w);
    w.is_normalized()
        && PARSER_HINT_ERROR_CODES
            .iter()
            .any(|c| w.id() == format!("{}:{c}", ClassParser.string()))
}

// go: extractHintWarns L1
pub fn extract_hint_warns(warns: &[Error]) -> Vec<Error> {
    for w in warns {
        if is_parser_hint_error(w) {
            // Just one warning is enough, however we use a slice here to stop golint complaining
            // "error should be the last type when returning multiple items" for `ParseHintsSet`.
            return vec![w.clone()];
        }
    }
    Vec::new()
}

/// RestoreOptimizerHints restores these hints.
// go: RestoreOptimizerHints L1
pub fn restore_optimizer_hints(hints: &[TableOptimizerHint]) -> String {
    let mut hints_str = Vec::with_capacity(hints.len());
    let mut hints_map = HashSet::with_capacity(hints.len());
    for hint in hints {
        let hint_str = restore_table_optimizer_hint(hint);
        if hints_map.contains(&hint_str) {
            continue;
        }
        hints_map.insert(hint_str.clone());
        hints_str.push(hint_str);
    }
    hints_str.join(", ")
}

/// RestoreTableOptimizerHint returns string format of TableOptimizerHint.
// go: RestoreTableOptimizerHint L1
pub fn restore_table_optimizer_hint(hint: &TableOptimizerHint) -> String {
    let mut sb = String::new();
    hint.restore(&mut sb);
    sb.to_lowercase()
}

/// RestoreIndexHint returns string format of IndexHint.
// go: RestoreIndexHint L1
pub fn restore_index_hint(hint: &IndexHint) -> Result<String, Error> {
    let mut sb = String::new();
    hint.restore(&mut sb).map_err(errors::new)?;
    Ok(sb.to_lowercase())
}

// ---------------------------------------------------------------- CollectHint / BindHint

/// Shared AST enter/leave state for Go's `hintProcessor` (`pkg/util/hint/hint_processor.go:214-262`).
struct HintProcessor<'a> {
    collect_hs: Option<&'a mut HintsSet>,
    bind_hs: Option<&'a HintsSet>,
    table_counter: usize,
    index_counter: usize,
    block_counter: usize,
}

enum HintVisitNode<'a> {
    SelectRef(&'a SelectStmt),
    SelectMut(&'a mut SelectStmt),
    TableNameRef(&'a TableName),
    TableNameMut(&'a mut TableName),
}

impl<'a> HintProcessor<'a> {
    fn new_collector(hs: &'a mut HintsSet) -> Self {
        Self {
            collect_hs: Some(hs),
            bind_hs: None,
            table_counter: 0,
            index_counter: 0,
            block_counter: 0,
        }
    }

    fn new_binder(hs: &'a HintsSet) -> Self {
        Self {
            collect_hs: None,
            bind_hs: Some(hs),
            table_counter: 0,
            index_counter: 0,
            block_counter: 0,
        }
    }

    /// `hintProcessor.Enter` (`pkg/util/hint/hint_processor.go:223-254`).
    // go: hintProcessor.Enter L2 (Rust uses typed visitor hooks instead of ast.Node; UPDATE/DELETE not in Rust AST)
    fn enter(&mut self, node: HintVisitNode<'_>) {
        match node {
            HintVisitNode::SelectRef(sel) => {
                if let Some(hs) = self.collect_hs.as_deref_mut() {
                    let mut hints: Vec<TableOptimizerHint> = sel
                        .table_hints
                        .iter()
                        .chain(sel.select_stmt_opts.table_hints.iter())
                        .cloned()
                        .collect();
                    if sel.table_hints.is_empty() && sel.select_stmt_opts.table_hints.is_empty() {
                        hints = Vec::new();
                    }
                    hs.table_hints.push(hints);
                }
                self.block_counter += 1;
            }
            HintVisitNode::SelectMut(sel) => {
                if let Some(hs) = self.bind_hs {
                    let hints = hs
                        .table_hints
                        .get(self.table_counter)
                        .cloned()
                        .unwrap_or_default();
                    set_table_hints4_select(sel, hints);
                    self.table_counter += 1;
                }
                self.block_counter += 1;
            }
            HintVisitNode::TableNameRef(t) => {
                if self.block_counter > 0
                    && let Some(hs) = self.collect_hs.as_deref_mut()
                {
                    hs.index_hints.push(t.index_hints.clone());
                }
            }
            HintVisitNode::TableNameMut(t) => {
                if self.block_counter > 0
                    && let Some(hs) = self.bind_hs
                {
                    t.index_hints = hs
                        .index_hints
                        .get(self.index_counter)
                        .cloned()
                        .unwrap_or_default();
                    self.index_counter += 1;
                }
            }
        }
    }

    /// `hintProcessor.Leave` (`pkg/util/hint/hint_processor.go:256-262`).
    // go: hintProcessor.Leave L2 (Rust uses typed visitor hooks instead of ast.Node; UPDATE/DELETE not in Rust AST)
    fn leave_select(&mut self) {
        self.block_counter -= 1;
    }
}

/// CollectHint collects hints for a statement in Go `ast.Node.Accept` traversal order.
// go: CollectHint L1
pub fn collect_hint(in_stmt: &Stmt) -> HintsSet {
    let mut hs = HintsSet {
        table_hints: Vec::with_capacity(4),
        index_hints: Vec::with_capacity(4),
    };
    struct Collector<'a> {
        hp: HintProcessor<'a>,
    }
    impl Collector<'_> {
        fn stmt(&mut self, s: &Stmt) {
            match s {
                Stmt::Select(sel) => self.select(sel),
                Stmt::SetOpr(so) => self.set_opr(so),
                Stmt::Explain(ex) => self.stmt(&ex.stmt),
                Stmt::Trace(tr) => self.stmt(&tr.stmt),
                Stmt::Execute(exec) => {
                    for v in &exec.using_vars {
                        self.expr(v);
                    }
                }
                _ => {}
            }
        }
        fn with(&mut self, w: &WithClause) {
            for cte in &w.ctes {
                self.expr(&cte.query);
            }
        }
        fn by_items(&mut self, items: &[ast::ByItem]) {
            for item in items {
                self.expr(&item.expr);
            }
        }
        fn order_by(&mut self, o: &OrderByClause) {
            self.by_items(&o.items);
        }
        fn limit(&mut self, l: &ast::Limit) {
            self.expr(&l.count);
            if let Some(o) = &l.offset {
                self.expr(o);
            }
        }
        fn window_spec(&mut self, s: &WindowSpec) {
            if let Some(p) = &s.partition_by {
                self.by_items(&p.items);
            }
            if let Some(o) = &s.order_by {
                self.order_by(o);
            }
            if let Some(f) = &s.frame {
                if let Some(e) = &f.extent.start.expr {
                    self.expr(e);
                }
                if let Some(e) = &f.extent.end.expr {
                    self.expr(e);
                }
            }
        }
        fn select(&mut self, sel: &SelectStmt) {
            self.hp.enter(HintVisitNode::SelectRef(sel));

            if let Some(w) = &sel.with {
                self.with(w);
            }
            for f in &sel.fields.fields {
                if let Some(e) = &f.expr {
                    self.expr(e);
                }
            }
            if let Some(from) = &sel.from {
                self.join(&from.table_refs);
            }
            if let Some(e) = &sel.where_ {
                self.expr(e);
            }
            if let Some(g) = &sel.group_by {
                self.by_items(&g.items);
            }
            if let Some(h) = &sel.having {
                self.expr(&h.expr);
            }
            for list in &sel.lists {
                for v in &list.values {
                    self.expr(v);
                }
            }
            for spec in &sel.window_specs {
                self.window_spec(spec);
            }
            if let Some(o) = &sel.order_by {
                self.order_by(o);
            }
            if let Some(l) = &sel.limit {
                self.limit(l);
            }
            if let Some(lock) = &sel.lock_info {
                for t in &lock.tables {
                    self.table_name(t);
                }
            }

            self.hp.leave_select();
        }
        fn set_opr(&mut self, so: &SetOprStmt) {
            if let Some(w) = &so.with {
                self.with(w);
            }
            self.set_opr_list(&so.select_list);
            if let Some(o) = &so.order_by {
                self.order_by(o);
            }
            if let Some(l) = &so.limit {
                self.limit(l);
            }
        }
        fn set_opr_list(&mut self, list: &SetOprSelectList) {
            if let Some(w) = &list.with {
                self.with(w);
            }
            for s in &list.selects {
                match s {
                    SetOprNode::Select(sel) => self.select(sel),
                    SetOprNode::List(sub) => self.set_opr_list(sub),
                    SetOprNode::Unported(_) => {}
                }
            }
            if let Some(o) = &list.order_by {
                self.order_by(o);
            }
            if let Some(l) = &list.limit {
                self.limit(l);
            }
        }
        fn result_set(&mut self, n: &ResultSetNode) {
            match n {
                ResultSetNode::TableName(t) => self.table_name(t),
                ResultSetNode::TableSource(ts) => self.result_set(&ts.source),
                ResultSetNode::Join(j) => self.join(j),
                ResultSetNode::Select(s) => self.select(s),
                ResultSetNode::SetOpr(s) => self.set_opr(s),
                ResultSetNode::Unported(_) => {}
            }
        }
        fn join(&mut self, j: &Join) {
            if let Some(l) = &j.left {
                self.result_set(l);
            }
            if let Some(r) = &j.right {
                self.result_set(r);
            }
            if let Some(on) = &j.on {
                self.expr(&on.expr);
            }
        }
        fn table_name(&mut self, t: &TableName) {
            self.hp.enter(HintVisitNode::TableNameRef(t));
            if let Some(as_of) = &t.as_of {
                self.expr(&as_of.ts_expr);
            }
        }
        fn expr(&mut self, e: &Expr) {
            match e {
                Expr::FuncCall(f) => {
                    for a in &f.args {
                        self.expr(a);
                    }
                }
                Expr::FuncCast(c) => self.expr(&c.expr),
                Expr::Variable(v) => {
                    if let Some(x) = &v.value {
                        self.expr(x);
                    }
                }
                Expr::Subquery(s) => self.result_set(&s.query),
                Expr::Exists(x) => self.expr(&x.sel),
                Expr::Binary(b) => {
                    self.expr(&b.l);
                    self.expr(&b.r);
                }
                Expr::Unary(u) => self.expr(&u.v),
                Expr::Paren(p) => self.expr(p),
                Expr::IsNull(x) => self.expr(&x.expr),
                Expr::IsTruth(x) => self.expr(&x.expr),
                Expr::Between(x) => {
                    self.expr(&x.expr);
                    self.expr(&x.left);
                    self.expr(&x.right);
                }
                Expr::CompareSubquery(x) => {
                    self.expr(&x.l);
                    self.expr(&x.r);
                }
                Expr::PatternIn(x) => {
                    self.expr(&x.expr);
                    for v in &x.list {
                        self.expr(v);
                    }
                    if let Some(s) = &x.sel {
                        self.expr(s);
                    }
                }
                Expr::Row(r) => {
                    for v in &r.values {
                        self.expr(v);
                    }
                }
                Expr::Aggregate(a) => {
                    for v in &a.args {
                        self.expr(v);
                    }
                    if let Some(o) = &a.order {
                        self.order_by(o);
                    }
                }
                Expr::Case(c) => {
                    if let Some(v) = &c.value {
                        self.expr(v);
                    }
                    for wc in &c.when_clauses {
                        self.expr(&wc.expr);
                        self.expr(&wc.result);
                    }
                    if let Some(v) = &c.else_clause {
                        self.expr(v);
                    }
                }
                Expr::PatternLike(x) => {
                    self.expr(&x.expr);
                    self.expr(&x.pattern);
                }
                Expr::PatternRegexp(x) => {
                    self.expr(&x.expr);
                    self.expr(&x.pattern);
                }
                Expr::SetCollation(x) => self.expr(&x.expr),
                Expr::Window(x) => {
                    for a in &x.args {
                        self.expr(a);
                    }
                    self.window_spec(&x.spec);
                }
                Expr::MatchAgainst(x) => self.expr(&x.against),
                Expr::TableName(t) => self.table_name(t),
                Expr::Column(_)
                | Expr::Values(_)
                | Expr::Default(_)
                | Expr::Unported(_)
                | Expr::ParamMarker(_)
                | Expr::Value(_)
                | Expr::TimeUnit(_)
                | Expr::GetFormatSelector(_)
                | Expr::TrimDirection(_)
                | Expr::Position(_) => {}
            }
        }
    }

    let mut collector = Collector {
        hp: HintProcessor::new_collector(&mut hs),
    };
    collector.stmt(in_stmt);
    hs
}

/// BindHint overwrites `stmt`'s optimizer hints and table index hints in place according to
/// `hints_set` in Go `ast.Node.Accept` traversal order.
// go: BindHint L1
pub fn bind_hint(stmt: &mut Stmt, hints_set: &HintsSet) {
    struct Binder<'a> {
        hp: HintProcessor<'a>,
    }
    impl Binder<'_> {
        fn stmt(&mut self, s: &mut Stmt) {
            match s {
                Stmt::Select(sel) => self.select(sel),
                Stmt::SetOpr(so) => self.set_opr(so),
                Stmt::Explain(ex) => self.stmt(&mut ex.stmt),
                Stmt::Trace(tr) => self.stmt(&mut tr.stmt),
                Stmt::Execute(exec) => {
                    for v in &mut exec.using_vars {
                        self.expr(v);
                    }
                }
                _ => {}
            }
        }
        fn with(&mut self, w: &mut Arc<WithClause>) {
            if let Some(w_mut) = Arc::get_mut(w) {
                for cte in &mut w_mut.ctes {
                    self.expr(&mut cte.query);
                }
            }
        }
        fn by_items(&mut self, items: &mut [ast::ByItem]) {
            for item in items {
                self.expr(&mut item.expr);
            }
        }
        fn order_by(&mut self, o: &mut OrderByClause) {
            self.by_items(&mut o.items);
        }
        fn limit(&mut self, l: &mut ast::Limit) {
            self.expr(&mut l.count);
            if let Some(o) = &mut l.offset {
                self.expr(o);
            }
        }
        fn window_spec(&mut self, s: &mut WindowSpec) {
            if let Some(p) = &mut s.partition_by {
                self.by_items(&mut p.items);
            }
            if let Some(o) = &mut s.order_by {
                self.order_by(o);
            }
            if let Some(f) = &mut s.frame {
                if let Some(e) = &mut f.extent.start.expr {
                    self.expr(e);
                }
                if let Some(e) = &mut f.extent.end.expr {
                    self.expr(e);
                }
            }
        }
        fn select(&mut self, sel: &mut SelectStmt) {
            self.hp.enter(HintVisitNode::SelectMut(sel));

            if let Some(w) = &mut sel.with {
                self.with(w);
            }
            for f in &mut sel.fields.fields {
                if let Some(e) = &mut f.expr {
                    self.expr(e);
                }
            }
            if let Some(from) = &mut sel.from {
                self.join(&mut from.table_refs);
            }
            if let Some(e) = &mut sel.where_ {
                self.expr(e);
            }
            if let Some(g) = &mut sel.group_by {
                self.by_items(&mut g.items);
            }
            if let Some(h) = &mut sel.having {
                self.expr(&mut h.expr);
            }
            for list in &mut sel.lists {
                for v in &mut list.values {
                    self.expr(v);
                }
            }
            for spec in &mut sel.window_specs {
                self.window_spec(spec);
            }
            if let Some(o) = &mut sel.order_by {
                self.order_by(o);
            }
            if let Some(l) = &mut sel.limit {
                self.limit(l);
            }
            if let Some(lock) = &mut sel.lock_info {
                for t in &mut lock.tables {
                    self.table_name(t);
                }
            }

            self.hp.leave_select();
        }
        fn set_opr(&mut self, so: &mut SetOprStmt) {
            if let Some(w) = &mut so.with {
                self.with(w);
            }
            self.set_opr_list(&mut so.select_list);
            if let Some(o) = &mut so.order_by {
                self.order_by(o);
            }
            if let Some(l) = &mut so.limit {
                self.limit(l);
            }
        }
        fn set_opr_list(&mut self, list: &mut SetOprSelectList) {
            // `subselect_operand` shares `Arc<WithClause>` between `list.with` and its child
            // `SelectStmt.with` (mirroring Go's shared `*ast.WithClause`). Temporarily detach
            // duplicate handles so `Arc::get_mut` succeeds on every visit in Go's `Accept` order.
            fn detach_shared_with(
                nodes: &mut [SetOprNode],
                target: &Arc<WithClause>,
            ) -> Vec<Vec<usize>> {
                fn rec(
                    nodes: &mut [SetOprNode],
                    target: &Arc<WithClause>,
                    path: &mut Vec<usize>,
                    out: &mut Vec<Vec<usize>>,
                ) {
                    for (i, n) in nodes.iter_mut().enumerate() {
                        path.push(i);
                        match n {
                            SetOprNode::Select(sel) => {
                                if sel.with.as_ref().is_some_and(|sw| Arc::ptr_eq(sw, target)) {
                                    sel.with = None;
                                    out.push(path.clone());
                                }
                            }
                            SetOprNode::List(sub) => {
                                if sub.with.as_ref().is_some_and(|sw| Arc::ptr_eq(sw, target)) {
                                    sub.with = None;
                                    out.push(path.clone());
                                }
                                rec(&mut sub.selects, target, path, out);
                            }
                            SetOprNode::Unported(_) => {}
                        }
                        path.pop();
                    }
                }
                let mut out = Vec::new();
                rec(nodes, target, &mut Vec::new(), &mut out);
                out
            }
            fn reattach_shared_with(
                nodes: &mut [SetOprNode],
                paths: &[Vec<usize>],
                w: &Arc<WithClause>,
            ) {
                for path in paths {
                    let mut cur = &mut *nodes;
                    for (depth, &idx) in path.iter().enumerate() {
                        let is_last = depth + 1 == path.len();
                        match &mut cur[idx] {
                            SetOprNode::Select(sel) if is_last => {
                                sel.with = Some(Arc::clone(w));
                                break;
                            }
                            SetOprNode::List(sub) if is_last => {
                                sub.with = Some(Arc::clone(w));
                                break;
                            }
                            SetOprNode::List(sub) => {
                                cur = &mut sub.selects;
                            }
                            _ => break,
                        }
                    }
                }
            }
            fn get_with_at(nodes: &[SetOprNode], path: &[usize]) -> Option<Arc<WithClause>> {
                let mut cur = nodes;
                for (depth, &idx) in path.iter().enumerate() {
                    let is_last = depth + 1 == path.len();
                    match &cur[idx] {
                        SetOprNode::Select(sel) if is_last => {
                            return sel.with.as_ref().map(Arc::clone);
                        }
                        SetOprNode::List(sub) if is_last => {
                            return sub.with.as_ref().map(Arc::clone);
                        }
                        SetOprNode::List(sub) => cur = &sub.selects,
                        _ => return None,
                    }
                }
                None
            }

            if let Some(mut w) = list.with.take() {
                let shared_paths = detach_shared_with(&mut list.selects, &w);
                self.with(&mut w);
                reattach_shared_with(&mut list.selects, &shared_paths, &w);
                // If a child holds the same `Arc`, drop our local handle during child traversal
                // so the child sees `strong_count == 1` and mutates it in place, then re-clone.
                let restore_from = if let Some(first) = shared_paths.first() {
                    drop(w);
                    Ok(first.clone())
                } else {
                    Err(w)
                };
                for s in &mut list.selects {
                    match s {
                        SetOprNode::Select(sel) => self.select(sel),
                        SetOprNode::List(sub) => self.set_opr_list(sub),
                        SetOprNode::Unported(_) => {}
                    }
                }
                list.with = match restore_from {
                    Ok(first_path) => get_with_at(&list.selects, &first_path),
                    Err(w) => Some(w),
                };
            } else {
                for s in &mut list.selects {
                    match s {
                        SetOprNode::Select(sel) => self.select(sel),
                        SetOprNode::List(sub) => self.set_opr_list(sub),
                        SetOprNode::Unported(_) => {}
                    }
                }
            }
            if let Some(o) = &mut list.order_by {
                self.order_by(o);
            }
            if let Some(l) = &mut list.limit {
                self.limit(l);
            }
        }
        fn result_set(&mut self, n: &mut ResultSetNode) {
            match n {
                ResultSetNode::TableName(t) => self.table_name(t),
                ResultSetNode::TableSource(ts) => self.result_set(&mut ts.source),
                ResultSetNode::Join(j) => self.join(j),
                ResultSetNode::Select(s) => self.select(s),
                ResultSetNode::SetOpr(s) => self.set_opr(s),
                ResultSetNode::Unported(_) => {}
            }
        }
        fn join(&mut self, j: &mut Join) {
            if let Some(l) = &mut j.left {
                self.result_set(l);
            }
            if let Some(r) = &mut j.right {
                self.result_set(r);
            }
            if let Some(on) = &mut j.on {
                self.expr(&mut on.expr);
            }
        }
        fn table_name(&mut self, t: &mut TableName) {
            self.hp.enter(HintVisitNode::TableNameMut(t));
            if let Some(as_of) = &mut t.as_of {
                self.expr(&mut as_of.ts_expr);
            }
        }
        fn expr(&mut self, e: &mut Expr) {
            match e {
                Expr::FuncCall(f) => {
                    for a in &mut f.args {
                        self.expr(a);
                    }
                }
                Expr::FuncCast(c) => self.expr(&mut c.expr),
                Expr::Variable(v) => {
                    if let Some(x) = &mut v.value {
                        self.expr(x);
                    }
                }
                Expr::Subquery(s) => self.result_set(&mut s.query),
                Expr::Exists(x) => self.expr(&mut x.sel),
                Expr::Binary(b) => {
                    self.expr(&mut b.l);
                    self.expr(&mut b.r);
                }
                Expr::Unary(u) => self.expr(&mut u.v),
                Expr::Paren(p) => self.expr(p),
                Expr::IsNull(x) => self.expr(&mut x.expr),
                Expr::IsTruth(x) => self.expr(&mut x.expr),
                Expr::Between(x) => {
                    self.expr(&mut x.expr);
                    self.expr(&mut x.left);
                    self.expr(&mut x.right);
                }
                Expr::CompareSubquery(x) => {
                    self.expr(&mut x.l);
                    self.expr(&mut x.r);
                }
                Expr::PatternIn(x) => {
                    self.expr(&mut x.expr);
                    for v in &mut x.list {
                        self.expr(v);
                    }
                    if let Some(s) = &mut x.sel {
                        self.expr(s);
                    }
                }
                Expr::Row(r) => {
                    for v in &mut r.values {
                        self.expr(v);
                    }
                }
                Expr::Aggregate(a) => {
                    for v in &mut a.args {
                        self.expr(v);
                    }
                    if let Some(o) = &mut a.order {
                        self.order_by(o);
                    }
                }
                Expr::Case(c) => {
                    if let Some(v) = &mut c.value {
                        self.expr(v);
                    }
                    for wc in &mut c.when_clauses {
                        self.expr(&mut wc.expr);
                        self.expr(&mut wc.result);
                    }
                    if let Some(v) = &mut c.else_clause {
                        self.expr(v);
                    }
                }
                Expr::PatternLike(x) => {
                    self.expr(&mut x.expr);
                    self.expr(&mut x.pattern);
                }
                Expr::PatternRegexp(x) => {
                    self.expr(&mut x.expr);
                    self.expr(&mut x.pattern);
                }
                Expr::SetCollation(x) => self.expr(&mut x.expr),
                Expr::Window(x) => {
                    for a in &mut x.args {
                        self.expr(a);
                    }
                    self.window_spec(&mut x.spec);
                }
                Expr::MatchAgainst(x) => self.expr(&mut x.against),
                Expr::TableName(t) => self.table_name(t),
                Expr::Column(_)
                | Expr::Values(_)
                | Expr::Default(_)
                | Expr::Unported(_)
                | Expr::ParamMarker(_)
                | Expr::Value(_)
                | Expr::TimeUnit(_)
                | Expr::GetFormatSelector(_)
                | Expr::TrimDirection(_)
                | Expr::Position(_) => {}
            }
        }
    }

    let mut binder = Binder {
        hp: HintProcessor::new_binder(hints_set),
    };
    binder.stmt(stmt);
}

/// ParseHintsSet parses a SQL string, then collects and normalizes the HintsSet.
// go: ParseHintsSet L1
pub fn parse_hints_set(
    sql: &str,
    charset: &str,
    collation: &str,
    db: &str,
) -> Result<(HintsSet, Stmt, Vec<Error>), Error> {
    let opts = ParseOptions::default().with_charsets("utf8mb4", charset, collation);
    let parsed = parse(sql, &opts).map_err(|e| match e {
        tidb_parser::ParseError::Semantic(d) => d.class.synthesize(d.code, d.msg),
        other => ClassParser.synthesize(1064, other.to_string()),
    })?;
    if parsed.stmts.len() != 1 {
        return Err(errors::new(format!(
            "bind_sql must be a single statement: {sql}"
        )));
    }
    let stmt = parsed.stmts.into_iter().next().expect("checked len == 1");
    let warns: Vec<Error> = parsed
        .warnings
        .into_iter()
        .map(|w| w.class.synthesize(w.code, w.msg))
        .collect();

    let mut hs = collect_hint(&stmt);
    let mut processor = new_qb_hint_handler();
    processor.accept(&stmt, None)?;
    let top_node_type = node_type4_stmt(&stmt);

    for (i, tbl_hints) in hs.table_hints.iter_mut().enumerate() {
        let mut new_hints = Vec::with_capacity(tbl_hints.len());
        let mut cur_offset = (i + 1) as isize;
        if top_node_type == NodeType::TypeDelete || top_node_type == NodeType::TypeUpdate {
            cur_offset -= 1;
        }
        for mut tbl_hint in std::mem::take(tbl_hints) {
            if tbl_hint.hint_name.l == HINT_QB_NAME {
                if !tbl_hint.tables.is_empty() {
                    new_hints.push(tbl_hint);
                }
                continue;
            }
            if processor.is_hint4_view(&tbl_hint) {
                new_hints.push(tbl_hint);
                continue;
            }
            let offset = processor.get_hint_offset(&tbl_hint.qb_name, cur_offset);
            if offset < 0 || !processor.check_table_qb_name(&tbl_hint.tables) {
                let hint_str = restore_table_optimizer_hint(&tbl_hint);
                return Err(errors::new(format!(
                    "Unknown query block name in hint {hint_str}"
                )));
            }
            tbl_hint.qb_name = generate_qb_name(top_node_type, offset)?;
            for tbl in &mut tbl_hint.tables {
                if tbl.db_name.o.is_empty() {
                    tbl.db_name = CIStr::new(db);
                }
            }
            // Note: do NOT fill `db` into `HintData::Leading`. Go's `ast.FlattenLeadingList`
            // copies values (`append(result, *t)`), so Go's loop only mutates `tblHint.Tables`,
            // leaving `LeadingList` tables with empty DB (which matches any DB in join reorder).
            new_hints.push(tbl_hint);
        }
        *tbl_hints = new_hints;
    }

    Ok((hs, stmt, extract_hint_warns(&warns)))
}

/// Checks whether a binding created from statement summary history might be incomplete
/// (`pkg/util/hint/hint_processor.go:381-426`).
// go: CheckBindingFromHistoryComplete L1
pub fn check_binding_from_history_complete(stmt: &Stmt, hint_str: &str) -> (bool, &'static str) {
    if hint_str.contains("tiflash") {
        return (
            false,
            "auto-generated hint for queries accessing TiFlash might not be complete, the plan might change even after creating this binding",
        );
    }
    let mut checker = BindableChecker {
        complete: true,
        reason: "",
        tables: std::collections::HashSet::with_capacity(2),
    };
    checker.stmt(stmt);
    (checker.complete, checker.reason)
}

struct BindableChecker {
    complete: bool,
    reason: &'static str,
    tables: std::collections::HashSet<(String, String)>,
}

enum BindableVisitNode<'a> {
    Subquery,
    TableName(&'a TableName),
}

impl BindableChecker {
    /// `bindableChecker.Enter` (`pkg/util/hint/hint_processor.go:404-421`).
    // go: bindableChecker.Enter L1
    fn enter(&mut self, node: BindableVisitNode<'_>) -> bool {
        match node {
            BindableVisitNode::Subquery => {
                self.complete = false;
                self.reason = "auto-generated hint for queries with sub queries might not be complete, the plan might change even after creating this binding";
                true
            }
            BindableVisitNode::TableName(tn) => {
                if !self
                    .tables
                    .contains(&(tn.schema.o.clone(), tn.schema.l().to_owned()))
                {
                    self.tables
                        .insert((tn.name.o.clone(), tn.name.l().to_owned()));
                }
                if self.tables.len() >= 3 {
                    self.complete = false;
                    self.reason = "auto-generated hint for queries with more than 3 table join might not be complete, the plan might change even after creating this binding";
                    return true;
                }
                false
            }
        }
    }

    /// `bindableChecker.Leave` (`pkg/util/hint/hint_processor.go:424-426`).
    // go: bindableChecker.Leave L1
    fn leave(&self) -> bool {
        self.complete
    }

    fn stmt(&mut self, s: &Stmt) {
        if !self.leave() {
            return;
        }
        match s {
            Stmt::Select(sel) => self.select(sel),
            Stmt::SetOpr(so) => self.set_opr(so),
            Stmt::Explain(ex) => self.stmt(&ex.stmt),
            Stmt::Trace(tr) => self.stmt(&tr.stmt),
            _ => {}
        }
    }

    fn with(&mut self, w: &WithClause) {
        for cte in &w.ctes {
            self.expr(&cte.query);
            if !self.complete {
                return;
            }
        }
    }

    fn window_spec(&mut self, ws: &tidb_parser::ast::WindowSpec) {
        if let Some(pb) = &ws.partition_by {
            for item in &pb.items {
                self.expr(&item.expr);
            }
        }
        if let Some(ob) = &ws.order_by {
            for item in &ob.items {
                self.expr(&item.expr);
            }
        }
        if let Some(frame) = &ws.frame {
            if let Some(e) = &frame.extent.start.expr {
                self.expr(e);
            }
            if let Some(e) = &frame.extent.end.expr {
                self.expr(e);
            }
        }
    }

    fn select(&mut self, s: &SelectStmt) {
        if let Some(w) = &s.with {
            self.with(w);
        }
        for f in &s.fields.fields {
            if let Some(e) = &f.expr {
                self.expr(e);
            }
        }
        if let Some(from) = &s.from {
            self.join(&from.table_refs);
        }
        if let Some(w) = &s.where_ {
            self.expr(w);
        }
        if let Some(gb) = &s.group_by {
            for item in &gb.items {
                self.expr(&item.expr);
            }
        }
        if let Some(hv) = &s.having {
            self.expr(&hv.expr);
        }
        for ws in &s.window_specs {
            self.window_spec(ws);
        }
        if let Some(ob) = &s.order_by {
            for item in &ob.items {
                self.expr(&item.expr);
            }
        }
        if let Some(lim) = &s.limit {
            self.expr(&lim.count);
            if let Some(off) = &lim.offset {
                self.expr(off);
            }
        }
    }

    fn set_opr(&mut self, s: &SetOprStmt) {
        if let Some(w) = &s.with {
            self.with(w);
        }
        for node in &s.select_list.selects {
            self.set_opr_node(node);
        }
        if let Some(ob) = &s.order_by {
            for item in &ob.items {
                self.expr(&item.expr);
            }
        }
        if let Some(lim) = &s.limit {
            self.expr(&lim.count);
            if let Some(off) = &lim.offset {
                self.expr(off);
            }
        }
    }

    fn set_opr_node(&mut self, n: &SetOprNode) {
        if !self.complete {
            return;
        }
        match n {
            SetOprNode::Select(s) => self.select(s),
            SetOprNode::List(l) => {
                if let Some(w) = &l.with {
                    self.with(w);
                }
                for child in &l.selects {
                    self.set_opr_node(child);
                }
                if let Some(ob) = &l.order_by {
                    for item in &ob.items {
                        self.expr(&item.expr);
                    }
                }
                if let Some(lim) = &l.limit {
                    self.expr(&lim.count);
                    if let Some(off) = &lim.offset {
                        self.expr(off);
                    }
                }
            }
            SetOprNode::Unported(_) => {}
        }
    }

    fn join(&mut self, j: &Join) {
        if !self.complete {
            return;
        }
        if let Some(l) = &j.left {
            self.result_set(l);
        }
        if let Some(r) = &j.right {
            self.result_set(r);
        }
        if let Some(on) = &j.on {
            self.expr(&on.expr);
        }
    }

    fn result_set(&mut self, rs: &ResultSetNode) {
        if !self.complete {
            return;
        }
        match rs {
            ResultSetNode::TableName(tn) => {
                let _ = self.enter(BindableVisitNode::TableName(tn));
            }
            ResultSetNode::TableSource(ts) => self.result_set(&ts.source),
            ResultSetNode::Join(j) => self.join(j),
            ResultSetNode::Select(s) => self.select(s),
            ResultSetNode::SetOpr(s) => self.set_opr(s),
            ResultSetNode::Unported(_) => {}
        }
    }

    fn expr(&mut self, e: &Expr) {
        if !self.leave() {
            return;
        }
        match e {
            Expr::Subquery(_) | Expr::Exists(_) => {
                let _ = self.enter(BindableVisitNode::Subquery);
            }
            Expr::CompareSubquery(cs) => {
                self.expr(&cs.l);
                self.expr(&cs.r);
            }
            Expr::Binary(b) => {
                self.expr(&b.l);
                self.expr(&b.r);
            }
            Expr::Unary(u) => self.expr(&u.v),
            Expr::Paren(p) => self.expr(p),
            Expr::FuncCall(f) => {
                for a in &f.args {
                    self.expr(a);
                }
            }
            Expr::Aggregate(a) => {
                for arg in &a.args {
                    self.expr(arg);
                }
                if let Some(ob) = &a.order {
                    for item in &ob.items {
                        self.expr(&item.expr);
                    }
                }
            }
            Expr::Window(w) => {
                for arg in &w.args {
                    self.expr(arg);
                }
                self.window_spec(&w.spec);
            }
            Expr::Case(c) => {
                if let Some(v) = &c.value {
                    self.expr(v);
                }
                for w in &c.when_clauses {
                    self.expr(&w.expr);
                    self.expr(&w.result);
                }
                if let Some(el) = &c.else_clause {
                    self.expr(el);
                }
            }
            Expr::Between(b) => {
                self.expr(&b.expr);
                self.expr(&b.left);
                self.expr(&b.right);
            }
            Expr::PatternIn(p) => {
                self.expr(&p.expr);
                for item in &p.list {
                    self.expr(item);
                }
                if let Some(sel) = &p.sel {
                    self.expr(sel);
                }
            }
            Expr::PatternLike(p) => {
                self.expr(&p.expr);
                self.expr(&p.pattern);
            }
            Expr::PatternRegexp(p) => {
                self.expr(&p.expr);
                self.expr(&p.pattern);
            }
            Expr::IsNull(n) => self.expr(&n.expr),
            Expr::IsTruth(t) => self.expr(&t.expr),
            Expr::FuncCast(c) => self.expr(&c.expr),
            Expr::Row(r) => {
                for v in &r.values {
                    self.expr(v);
                }
            }
            Expr::SetCollation(sc) => self.expr(&sc.expr),
            Expr::Variable(v) => {
                if let Some(val) = &v.value {
                    self.expr(val);
                }
            }
            Expr::MatchAgainst(m) => self.expr(&m.against),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
    fn statements_without_hints_have_none() {
        for sql in [
            "select a from t",
            "select a from t union select b from t2",
            "begin",
        ] {
            assert!(
                extract_table_hints_from_stmt_node(&stmt(sql)).is_empty(),
                "{sql}"
            );
        }
    }

    #[test]
    fn hint_warns_keep_the_first_parser_hint_warning() {
        let parser_err = |code: u16| {
            errors::normalize(
                "w",
                [
                    errors::rfc_code_text(format!("parser:{code}")),
                    errors::mysql_error_code(code as _),
                ],
            )
        };
        let other = parser_err(errcode::ErrUnknown);
        let plain = Error::plain("parser:8064");
        let w = parser_err(errcode::ErrWarnOptimizerHintParseError);
        assert!(extract_hint_warns(&[other.clone(), plain]).is_empty());
        let got = extract_hint_warns(&[other, w.clone(), parser_err(errcode::ErrParse)]);
        assert_eq!(got.len(), 1);
        assert_eq!(
            got[0].code(),
            errcode::ErrWarnOptimizerHintParseError as isize
        );
    }

    #[test]
    fn collect_and_bind_hint_roundtrip_and_restore_origin() {
        let mut target = stmt(
            "select /*+ hash_join(t1, t2) */ * from t1 use index(idx_old) join t2 on t1.a = t2.a",
        );
        let origin = collect_hint(&target);
        assert_eq!(
            origin.restore().unwrap(),
            "hash_join(`t1`, `t2`), use index (`idx_old`)"
        );

        let (binding_hs, _, warns) = parse_hints_set(
            "select /*+ merge_join(t1, t2) set_var(div_precision_increment=8) */ * from t1 force index(idx_new) join t2 on t1.a = t2.a",
            "utf8mb4",
            "utf8mb4_bin",
            "test",
        )
        .unwrap();
        assert!(warns.is_empty());
        assert_eq!(
            binding_hs.restore().unwrap(),
            "merge_join(@`sel_1` `test`.`t1`, `test`.`t2`), set_var(div_precision_increment = '8'), force index (`idx_new`)"
        );
        assert_eq!(binding_hs.get_stmt_hints().len(), 2);
        assert!(!binding_hs.contain_table_hint(crate::hint::HintIgnorePlanCache));

        bind_hint(&mut target, &binding_hs);
        let bound = collect_hint(&target);
        assert_eq!(bound.restore().unwrap(), binding_hs.restore().unwrap());

        // Restoring origin_hints must put back the original inline optimizer and index hints.
        bind_hint(&mut target, &origin);
        let restored = collect_hint(&target);
        assert_eq!(restored.restore().unwrap(), origin.restore().unwrap());
    }

    #[test]
    fn parse_hints_set_normalizes_qb_names_leading_and_subqueries() {
        let (hs, _, warns) = parse_hints_set(
            "select /*+ qb_name(qb_outer) leading(t1, (t2, t3)) */ * from t1 join t2 on t1.a = t2.a join t3 on t2.b = t3.b where t1.a in (select /*+ qb_name(qb_sub) use_index(@qb_sub t4, idx_k) */ k from t4)",
            "utf8mb4",
            "utf8mb4_bin",
            "mydb",
        )
        .unwrap();
        assert!(warns.is_empty());
        // QB_NAME hints are stripped; subquery hints get normalized @sel_N + DB name, while
        // LEADING list keeps empty DB (matching Go's FlattenLeadingList value copy).
        let restored = hs.restore().unwrap();
        assert!(
            restored.contains("leading(@`sel_1` `t1`, (`t2`, `t3`))"),
            "unexpected restored hints: {restored}"
        );
        assert!(
            restored.contains("use_index(@`sel_2` `mydb`.`t4` `idx_k`)"),
            "unexpected restored hints: {restored}"
        );

        // Verify Go v8.5.8 ParseHintsSet restore parity for LEADING + schema-qualified USE_INDEX
        // under both a concrete DB (`test`) and universal wildcard (`*`).
        for db in ["test", "*"] {
            let (hs_lead, _, w_lead) = parse_hints_set(
                "select /*+ leading(t1, x) use_index(test2.t1, i1) */ * from t1, test2.t1 x",
                "utf8mb4",
                "utf8mb4_bin",
                db,
            )
            .unwrap();
            assert!(w_lead.is_empty());
            assert_eq!(
                hs_lead.restore().unwrap(),
                "leading(@`sel_1` `t1`, `x`), use_index(@`sel_1` `test2`.`t1` `i1`)"
            );
        }

        // Unknown QB name must error (Go ParseHintsSet error).
        let err = parse_hints_set(
            "select /*+ use_index(@no_such_qb t1, idx_a) */ * from t1",
            "utf8mb4",
            "utf8mb4_bin",
            "mydb",
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Unknown query block name"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn bind_hint_traverses_cte_union_and_explain() {
        // CTE + UNION + EXPLAIN traversal order must match between collect_hint and bind_hint.
        let mut target =
            stmt("explain with c as (select a from t1) select * from c union all select a from t2");
        let origin = collect_hint(&target);
        assert_eq!(origin.restore().unwrap(), "");

        let (hs, _, _) = parse_hints_set(
            "explain with c as (select /*+ use_index(t1, idx_a) */ a from t1) select * from c union all select /*+ use_index(t2, idx_b) */ a from t2",
            "utf8mb4",
            "utf8mb4_bin",
            "*",
        )
        .unwrap();
        bind_hint(&mut target, &hs);
        let after_bind = collect_hint(&target).restore().unwrap();
        assert!(
            after_bind.contains("use_index(@`sel_1` `*`.`t1` `idx_a`)")
                && after_bind.contains("use_index(@`sel_3` `*`.`t2` `idx_b`)"),
            "unexpected bound hints on CTE+UNION+EXPLAIN: {after_bind}"
        );

        bind_hint(&mut target, &origin);
        assert_eq!(collect_hint(&target).restore().unwrap(), "");
    }

    #[test]
    fn bind_hint_handles_shared_arc_with_clause_in_parenthesized_union_cte() {
        // 1. Left-hand parenthesized CTE in UNION:
        //    outer `select * from c` is `@sel_1`, CTE `select a from t1` is `@sel_2`,
        //    and right branch `select a from t2` is `@sel_3`.
        let mut target1 =
            stmt("(with c as (select a from t1) select * from c) union select a from t2");
        let origin1 = collect_hint(&target1);
        assert_eq!(origin1.restore().unwrap(), "");
        let (hs1, _, _) = parse_hints_set(
            "(with c as (select /*+ use_index(t1, idx_a) */ a from t1) select * from c) union select /*+ use_index(t2, idx_b) */ a from t2",
            "utf8mb4",
            "utf8mb4_bin",
            "test",
        )
        .unwrap();
        bind_hint(&mut target1, &hs1);
        let after1 = collect_hint(&target1).restore().unwrap();
        assert!(
            after1.contains("use_index(@`sel_2` `test`.`t1` `idx_a`)")
                && after1.contains("use_index(@`sel_3` `test`.`t2` `idx_b`)"),
            "unexpected bound hints: {after1}"
        );
        bind_hint(&mut target1, &origin1);
        assert_eq!(collect_hint(&target1).restore().unwrap(), "");

        // 2. Right-hand parenthesized CTE in UNION (`SetOprClauseList SetOpr SubSelect`):
        //    `subselect_operand` shares `Arc<WithClause>` (`strong_count == 2`) between
        //    `SetOprNode::List.with` and its child `SelectStmt.with`.
        let mut target2 = stmt(
            "select a from t2 union (with c as (select a from t1) select * from c) union select a from t3",
        );
        let origin2 = collect_hint(&target2);
        assert_eq!(origin2.restore().unwrap(), "");
        let (hs2, _, _) = parse_hints_set(
            "select /*+ use_index(t2, idx_b) */ a from t2 union (with c as (select /*+ use_index(t1, idx_a) */ a from t1) select * from c) union select /*+ use_index(t3, idx_c) */ a from t3",
            "utf8mb4",
            "utf8mb4_bin",
            "test",
        )
        .unwrap();
        bind_hint(&mut target2, &hs2);
        let after2 = collect_hint(&target2).restore().unwrap();
        assert!(
            after2.contains("`test`.`t2` `idx_b`")
                && after2.contains("`test`.`t1` `idx_a`")
                && after2.contains("`test`.`t3` `idx_c`"),
            "shared Arc<WithClause> must bind CTE hints without shifting trailing branches: {after2}"
        );
        bind_hint(&mut target2, &origin2);
        assert_eq!(collect_hint(&target2).restore().unwrap(), "");
    }

    #[test]
    fn contain_table_hint_detects_ignore_plan_cache() {
        let (hs, _, _) = parse_hints_set(
            "select /*+ ignore_plan_cache() */ * from t where a = 1",
            "utf8mb4",
            "utf8mb4_bin",
            "test",
        )
        .unwrap();
        assert!(hs.contain_table_hint(crate::hint::HintIgnorePlanCache));
        // Go compares `tableHint.HintName.String() == hint` (case-sensitive `.o`).
        let (hs_upper, _, _) = parse_hints_set(
            "select /*+ IGNORE_PLAN_CACHE() */ * from t where a = 1",
            "utf8mb4",
            "utf8mb4_bin",
            "test",
        )
        .unwrap();
        assert!(!hs_upper.contain_table_hint(crate::hint::HintIgnorePlanCache));
    }
}
