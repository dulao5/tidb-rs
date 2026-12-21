//! go-file: pkg/parser/ast/misc.go
//!
//! Optimizer hint AST types (`TableOptimizerHint`, `HintTable`, `LeadingList`,
//! `HintSetVar`, `HintTimeRange`), `flatten_leading_list`, and `Restore` formatting.

use std::fmt::Write as _;

use crate::actions_rt::{FromNode, Node};
use crate::model::CIStr;

/// `ast.TableOptimizerHint` (`pkg/parser/ast/misc.go:3865`).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TableOptimizerHint {
    /// Hint name (case-preserving original + lowercase).
    pub hint_name: CIStr,
    /// Hint payload, typed according to `hint_name`.
    pub hint_data: Option<HintData>,
    /// Default effective query block of this hint.
    pub qb_name: CIStr,
    /// Table arguments (for join/index/storage/qb_name/leading hints).
    pub tables: Vec<HintTable>,
    /// Index arguments (for index-level hints).
    pub indexes: Vec<CIStr>,
}

impl FromNode for TableOptimizerHint {
    fn from_node(_: Node) -> Self {
        TableOptimizerHint::default()
    }
}

/// Typed payload for [`TableOptimizerHint::hint_data`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HintData {
    /// `MAX_EXECUTION_TIME(n)` (`uint64`).
    MaxExecutionTime(u64),
    /// `MEMORY_QUOTA(n MB|GB)` (`int64`, bytes).
    MemoryQuota(i64),
    /// `NTH_PLAN(n)` (`int64`).
    NthPlan(i64),
    /// `QUERY_TYPE(OLAP|OLTP)` (`model.CIStr`).
    QueryType(CIStr),
    /// `READ_FROM_STORAGE(TIKV|TIFLASH[...])` (`model.CIStr`).
    ReadFromStorage(CIStr),
    /// `USE_TOJA(TRUE|FALSE)` / `USE_CASCADES(TRUE|FALSE)` (`bool`).
    Bool(bool),
    /// `RESOURCE_GROUP(name)` (`string`).
    ResourceGroup(String),
    /// `SET_VAR(var = val)` (`ast.HintSetVar`).
    SetVar(HintSetVar),
    /// `TIME_RANGE(from, to)` (`ast.HintTimeRange`).
    TimeRange(HintTimeRange),
    /// `LEADING(...)` nested table tree (`*ast.LeadingList`).
    Leading(LeadingList),
}

/// `ast.HintTimeRange`: payload of `TIME_RANGE` hint.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HintTimeRange {
    /// Start timestamp string.
    pub from: String,
    /// End timestamp string.
    pub to: String,
}

/// `ast.HintSetVar`: payload of `SET_VAR` hint.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HintSetVar {
    /// System variable name.
    pub var_name: String,
    /// Stringified value.
    pub value: String,
}

/// `ast.HintTable`: a table reference inside an optimizer hint.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HintTable {
    /// Optional schema/database name.
    pub db_name: CIStr,
    /// Table name or alias.
    pub table_name: CIStr,
    /// Optional `@qb_name` suffix on the table.
    pub qb_name: CIStr,
    /// Optional `PARTITION(p0, p1, ...)` list.
    pub partition_list: Vec<CIStr>,
}

/// `ast.LeadingList`: nested list of tables/sublists in a `LEADING(...)` hint.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LeadingList {
    /// Ordered elements: each is either a [`HintTable`] or a nested [`LeadingList`].
    pub items: Vec<LeadingItem>,
}

/// One item in [`LeadingList::items`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeadingItem {
    /// `*ast.HintTable`.
    Table(HintTable),
    /// `*ast.LeadingList`.
    List(LeadingList),
}

/// `FlattenLeadingList` collects all [`HintTable`] nodes from a possibly nested [`LeadingList`]
/// into a flat `Vec`, iteratively (safe for arbitrary nesting depth).
// go: FlattenLeadingList L1
pub fn flatten_leading_list(list: &LeadingList) -> Vec<HintTable> {
    let mut result = Vec::new();
    // Explicit stack of slice iterators to avoid call-stack overflow on deep LEADING trees.
    let mut stack: Vec<std::slice::Iter<'_, LeadingItem>> = vec![list.items.iter()];
    while let Some(top) = stack.last_mut() {
        match top.next() {
            Some(LeadingItem::Table(t)) => result.push(t.clone()),
            Some(LeadingItem::List(sub)) => stack.push(sub.items.iter()),
            None => {
                stack.pop();
            }
        }
    }
    result
}

#[derive(Clone, Copy)]
struct HintRestoreFmt {
    default_flags: bool,
    without_schema: bool,
    uppercase_keywords: bool,
}

impl HintRestoreFmt {
    fn write_name(self, out: &mut String, s: &str) {
        if self.default_flags {
            out.push('`');
            out.push_str(&s.replace('`', "``"));
            out.push('`');
        } else {
            out.push_str(s);
        }
    }

    fn write_string(self, out: &mut String, s: &str) {
        if self.default_flags {
            out.push('\'');
            out.push_str(&s.replace('\'', "''"));
            out.push('\'');
        } else {
            out.push_str(s);
        }
    }

    fn write_keyword(self, out: &mut String, s: &str) {
        if self.uppercase_keywords {
            out.push_str(&s.to_uppercase());
        } else {
            out.push_str(s);
        }
    }
}

impl HintTable {
    /// Restore `HintTable` with `DefaultRestoreFlags`, optionally suppressing schema name
    /// (`RestoreWithoutSchemaName`).
    // go: HintTable.Restore L1
    pub fn restore(&self, out: &mut String, without_schema: bool) {
        self.restore_fmt(
            out,
            HintRestoreFmt {
                default_flags: true,
                without_schema,
                uppercase_keywords: true,
            },
        );
    }

    fn restore_fmt(&self, out: &mut String, fmt: HintRestoreFmt) {
        if !fmt.without_schema && !self.db_name.l.is_empty() {
            fmt.write_name(out, &self.db_name.o);
            fmt.write_keyword(out, ".");
        }
        fmt.write_name(out, &self.table_name.o);
        if !self.qb_name.l.is_empty() {
            fmt.write_keyword(out, "@");
            fmt.write_name(out, &self.qb_name.o);
        }
        if !self.partition_list.is_empty() {
            fmt.write_keyword(out, " PARTITION");
            out.push('(');
            for (i, p) in self.partition_list.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                fmt.write_name(out, &p.o);
            }
            out.push(')');
        }
    }
}

impl LeadingList {
    /// Restore `LeadingList` with optional hint-level `qb_name`, iteratively so deeply nested
    /// lists never overflow the call stack.
    // go: LeadingList.RestoreWithQB L1
    pub fn restore_with_qb(
        &self,
        out: &mut String,
        qb_name: &CIStr,
        need_paren: bool,
        qb_on_table: bool,
        without_schema: bool,
    ) {
        self.restore_with_qb_fmt(
            out,
            qb_name,
            need_paren,
            qb_on_table,
            HintRestoreFmt {
                default_flags: true,
                without_schema,
                uppercase_keywords: true,
            },
        );
    }

    fn restore_with_qb_fmt(
        &self,
        out: &mut String,
        qb_name: &CIStr,
        need_paren: bool,
        qb_on_table: bool,
        fmt: HintRestoreFmt,
    ) {
        if self.items.is_empty() {
            return;
        }
        struct Frame<'a> {
            items: &'a [LeadingItem],
            idx: usize,
            need_paren: bool,
            current_qb: Option<&'a CIStr>,
        }
        let mut stack = vec![Frame {
            items: &self.items,
            idx: 0,
            need_paren,
            current_qb: if qb_name.l.is_empty() {
                None
            } else {
                Some(qb_name)
            },
        }];
        if need_paren {
            out.push('(');
        }
        while let Some(top) = stack.last_mut() {
            if top.idx >= top.items.len() {
                let close = top.need_paren;
                stack.pop();
                if close {
                    out.push(')');
                }
                continue;
            }
            let i = top.idx;
            top.idx += 1;
            if i > 0 {
                out.push_str(", ");
            }
            match &top.items[i] {
                LeadingItem::Table(t) => {
                    if i == 0
                        && !qb_on_table
                        && let Some(qb) = top.current_qb.take()
                    {
                        fmt.write_keyword(out, "@");
                        fmt.write_name(out, &qb.o);
                        out.push(' ');
                        t.restore_fmt(out, fmt);
                    } else {
                        t.restore_fmt(out, fmt);
                    }
                }
                LeadingItem::List(sub) => {
                    let sub_qb = top.current_qb.take();
                    if !sub.items.is_empty() {
                        out.push('(');
                        stack.push(Frame {
                            items: &sub.items,
                            idx: 0,
                            need_paren: true,
                            current_qb: sub_qb,
                        });
                    }
                }
            }
        }
    }
}

impl TableOptimizerHint {
    /// Restore `TableOptimizerHint` with `DefaultRestoreFlags`.
    pub fn restore(&self, out: &mut String) {
        self.restore_with_flags(out, false);
    }

    /// Restore `TableOptimizerHint` with `RestoreFlags(0)` (Go `format.NewRestoreCtx(0, &sb)`),
    /// used by `ParsePlanHints` when reporting inapplicable table-requiring hints with empty tables.
    pub fn restore_zero_flags(&self, out: &mut String) {
        self.restore_fmt(
            out,
            HintRestoreFmt {
                default_flags: false,
                without_schema: false,
                uppercase_keywords: false,
            },
        );
    }

    /// Restore `TableOptimizerHint` with Go's non-prepared plan cache flags
    /// (`RestoreNameBackQuotes | RestoreStringSingleQuotes`, preserving original keyword case).
    // glue: TableOptimizerHint.Restore under RestoreForNonPrepPlanCache flags
    pub(crate) fn restore_for_non_prep(&self, out: &mut String) {
        self.restore_for_binding(out, false);
    }

    /// Restore `TableOptimizerHint` with Go's binding `defaultRestoreFlag`
    /// (`RestoreStringSingleQuotes | RestoreSpacesAroundBinaryOperation |
    /// RestoreStringWithoutCharset | RestoreNameBackQuotes`, preserving original keyword case
    /// and optionally setting `RestoreWithoutSchemaName`).
    // glue: TableOptimizerHint.Restore under util/parser defaultRestoreFlag
    pub(crate) fn restore_for_binding(&self, out: &mut String, without_schema: bool) {
        self.restore_fmt(
            out,
            HintRestoreFmt {
                default_flags: true,
                without_schema,
                uppercase_keywords: false,
            },
        );
    }

    /// Restore `TableOptimizerHint` with `DefaultRestoreFlags`, optionally with
    /// `RestoreWithoutSchemaName`.
    // go: TableOptimizerHint.Restore L1
    pub fn restore_with_flags(&self, out: &mut String, without_schema: bool) {
        self.restore_fmt(
            out,
            HintRestoreFmt {
                default_flags: true,
                without_schema,
                uppercase_keywords: true,
            },
        );
    }

    fn restore_fmt(&self, out: &mut String, fmt: HintRestoreFmt) {
        fmt.write_keyword(out, &self.hint_name.o);
        out.push('(');
        let name_l = self.hint_name.l.as_str();
        if name_l != "leading" && !self.qb_name.l.is_empty() {
            if name_l != "qb_name" {
                fmt.write_keyword(out, "@");
            }
            fmt.write_name(out, &self.qb_name.o);
        }
        if name_l == "qb_name" && self.tables.is_empty() {
            out.push(')');
            return;
        }
        // Hints without args except query block.
        if matches!(
            name_l,
            "mpp_1phase_agg"
                | "mpp_2phase_agg"
                | "hash_agg"
                | "stream_agg"
                | "agg_to_cop"
                | "read_consistent_replica"
                | "no_index_merge"
                | "ignore_plan_cache"
                | "limit_to_cop"
                | "straight_join"
                | "merge"
                | "no_decorrelate"
        ) {
            out.push(')');
            return;
        }
        if name_l != "leading" && !self.qb_name.l.is_empty() {
            out.push(' ');
        }
        // Hints with args except query block.
        match name_l {
            "max_execution_time" => {
                if let Some(HintData::MaxExecutionTime(v)) = &self.hint_data {
                    let _ = write!(out, "{v}");
                }
            }
            "resource_group" => {
                if let Some(HintData::ResourceGroup(s)) = &self.hint_data {
                    fmt.write_name(out, s);
                }
            }
            "nth_plan" => {
                if let Some(HintData::NthPlan(v)) = &self.hint_data {
                    let _ = write!(out, "{v}");
                }
            }
            "leading" => {
                if let Some(HintData::Leading(list)) = &self.hint_data {
                    let qb_on_table = self.tables.first().is_some_and(|t| !t.qb_name.l.is_empty());
                    list.restore_with_qb_fmt(out, &self.qb_name, false, qb_on_table, fmt);
                } else {
                    for (i, table) in self.tables.iter().enumerate() {
                        if i != 0 {
                            out.push_str(", ");
                        }
                        table.restore_fmt(out, fmt);
                    }
                }
            }
            "tidb_hj"
            | "tidb_smj"
            | "tidb_inlj"
            | "hash_join"
            | "hash_join_build"
            | "hash_join_probe"
            | "merge_join"
            | "inl_join"
            | "broadcast_join"
            | "shuffle_join"
            | "inl_hash_join"
            | "inl_merge_join"
            | "no_hash_join"
            | "no_merge_join"
            | "no_index_join"
            | "no_index_hash_join"
            | "no_index_merge_join" => {
                for (i, table) in self.tables.iter().enumerate() {
                    if i != 0 {
                        out.push_str(", ");
                    }
                    table.restore_fmt(out, fmt);
                }
            }
            "use_index"
            | "ignore_index"
            | "use_index_merge"
            | "force_index"
            | "order_index"
            | "no_order_index"
            | "index_lookup_pushdown"
            | "no_index_lookup_pushdown" => {
                if let Some(tbl) = self.tables.first() {
                    tbl.restore_fmt(out, fmt);
                }
                out.push(' ');
                for (i, index) in self.indexes.iter().enumerate() {
                    if i != 0 {
                        out.push_str(", ");
                    }
                    fmt.write_name(out, &index.o);
                }
            }
            "qb_name" => {
                if !self.tables.is_empty() {
                    out.push_str(", ");
                    for (i, table) in self.tables.iter().enumerate() {
                        if i != 0 {
                            out.push_str(". ");
                        }
                        table.restore_fmt(out, fmt);
                    }
                }
            }
            "use_toja" | "use_cascades" => {
                if let Some(HintData::Bool(b)) = &self.hint_data {
                    out.push_str(if *b { "TRUE" } else { "FALSE" });
                }
            }
            "query_type" => {
                if let Some(HintData::QueryType(qt)) = &self.hint_data {
                    fmt.write_keyword(out, &qt.o);
                }
            }
            "memory_quota" => {
                if let Some(HintData::MemoryQuota(v)) = &self.hint_data {
                    let _ = write!(out, "{} MB", v / 1024 / 1024);
                }
            }
            "read_from_storage" => {
                if let Some(HintData::ReadFromStorage(st)) = &self.hint_data {
                    fmt.write_keyword(out, &st.o);
                }
                for (i, table) in self.tables.iter().enumerate() {
                    if i == 0 {
                        out.push('[');
                    }
                    table.restore_fmt(out, fmt);
                    if i == self.tables.len() - 1 {
                        out.push(']');
                    } else {
                        out.push_str(", ");
                    }
                }
            }
            "time_range" => {
                if let Some(HintData::TimeRange(tr)) = &self.hint_data {
                    fmt.write_string(out, &tr.from);
                    out.push_str(", ");
                    fmt.write_string(out, &tr.to);
                }
            }
            "set_var" => {
                if let Some(HintData::SetVar(sv)) = &self.hint_data {
                    out.push_str(&sv.var_name);
                    out.push_str(" = ");
                    fmt.write_string(out, &sv.value);
                }
            }
            _ => {}
        }
        out.push(')');
    }
}
