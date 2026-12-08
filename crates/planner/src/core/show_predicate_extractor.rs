//! go-file: pkg/planner/core/show_predicate_extractor.go
//!
//! Derived-predicate extractor for `SHOW ... LIKE <literal>` and `DESCRIBE <tbl> <col>`
//! (`D10.11` / `specs/D12.12-show/spec.md` §1.3).

use tidb_base::gostd;
use tidb_base::mysql::UTF8MB4DefaultCollation;
use tidb_parser::ast::{self, ShowStmt, ShowStmtType};
use tidb_types::collate::{WildcardPattern, collation_name2_id, get_collator_by_id};
use tidb_types::stringutil::{compile_pattern, is_exact_match};

const FIELD_KEY: &str = "field";
const TABLE_KEY: &str = "table";
const DATABASE_KEY: &str = "database";
const COLLATION_KEY: &str = "collation";
const DATABASE_NAME_KEY: &str = "db_name";

#[derive(Clone, Debug, PartialEq, Eq)]
enum ShowPatternInput {
    Value(Vec<u8>),
    Column,
    Other,
}

/// ShowBaseExtractor is the definition of base extractor for derived predicates.
#[derive(Clone, Debug)]
pub struct ShowBaseExtractor {
    tp: ShowStmtType,
    pattern_input: Option<ShowPatternInput>,
    column_name_l: Option<String>,
    field: String,
    field_pattern: String,
}

/// Creates a [`ShowBaseExtractor`] for `show_statement`.
// go: newShowBaseExtractor L1
pub fn new_show_base_extractor(show_statement: &ShowStmt) -> ShowBaseExtractor {
    let pattern_input = show_statement.pattern.as_ref().map(|pat| match pat {
        ast::Expr::Value(v) => {
            ShowPatternInput::Value(v.datum.as_str_bytes().unwrap_or(&[]).to_vec())
        }
        ast::Expr::Column(_) => ShowPatternInput::Column,
        _ => ShowPatternInput::Other,
    });
    let column_name_l = show_statement.column.as_ref().map(|col| col.name.l());
    ShowBaseExtractor {
        tp: show_statement.tp,
        pattern_input,
        column_name_l,
        field: String::new(),
        field_pattern: String::new(),
    }
}

/// Lowercases raw bytes with Go's `strings.ToLower` rune semantics.
// glue: Go strings.ToLower on raw byte string
fn go_bytes_to_lower(bytes: &[u8]) -> String {
    gostd::runes(bytes).map(gostd::to_lower_rune).collect()
}

impl ShowBaseExtractor {
    /// Extract implements the ShowPredicateExtractor interface.
    // go: ShowBaseExtractor.Extract L1
    pub fn extract(&mut self) -> bool {
        if let Some(ref pattern) = self.pattern_input {
            match pattern {
                ShowPatternInput::Value(ptn) => {
                    // It is used in `SHOW XXXX in t LIKE `abc``.
                    let (pat_value, pat_types) = compile_pattern(ptn, b'\\');
                    if is_exact_match(&pat_types) {
                        self.field = pat_value.into_iter().map(gostd::to_lower_rune).collect();
                        return true;
                    }
                    self.field_pattern = go_bytes_to_lower(ptn);
                    return true;
                }
                ShowPatternInput::Column => {
                    // It is used in `SHOW COLUMNS FROM t LIKE abc`.
                    // MySQL do not support this syntax and return the error.
                    return false;
                }
                ShowPatternInput::Other => {}
            }
        } else if let Some(ref col_l) = self.column_name_l
            && !col_l.is_empty()
        {
            // it is used in `DESCRIBE t COLUMN`.
            self.field = col_l.clone();
            return true;
        }
        false
    }

    /// ExplainInfo implements the base.ShowPredicateExtractor interface.
    // go: ShowBaseExtractor.ExplainInfo L1
    pub fn explain_info(&self) -> String {
        let key = match self.tp {
            ShowStmtType::Variables | ShowStmtType::Columns => FIELD_KEY,
            ShowStmtType::Tables | ShowStmtType::TableStatus => TABLE_KEY,
            ShowStmtType::Databases => DATABASE_KEY,
            ShowStmtType::Collation => COLLATION_KEY,
            ShowStmtType::StatsHealthy => DATABASE_NAME_KEY,
            _ => "",
        };

        let mut r = String::new();
        if !self.field.is_empty() {
            r.push_str(&format!("{key}:[{}], ", self.field));
        }
        if !self.field_pattern.is_empty() {
            r.push_str(&format!("{key}_pattern:[{}], ", self.field_pattern));
        }

        // remove the last ", " in the message info
        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
    }

    /// Field will return the variable `field` in ShowBaseExtractor
    // go: ShowBaseExtractor.Field L1
    pub fn field(&self) -> &str {
        &self.field
    }

    /// FieldPatternLike will return compiled collate.WildcardPattern
    // go: ShowBaseExtractor.FieldPatternLike L1
    pub fn field_pattern_like(&self) -> Option<Box<dyn WildcardPattern>> {
        if self.field_pattern.is_empty() {
            return None;
        }
        let mut pat =
            get_collator_by_id(collation_name2_id(UTF8MB4DefaultCollation) as isize).pattern();
        pat.compile(self.field_pattern.as_bytes(), b'\\');
        Some(pat)
    }
}
