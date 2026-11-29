//! TiDB SQL parser, mechanically ported from TiDB's `pkg/parser/parser.y`.
//!
//! ```
//! use tidb_parser::{ParseOptions, parse};
//!
//! let out = parse("SELECT a FROM t WHERE b > 1; SELECT 2", &ParseOptions::default()).unwrap();
//! assert_eq!(out.stmts.len(), 2);
//! ```
//!
//! Architecture (see `README.md` for details and porting status):
//!
//! * `grammar/tidb_typed.y` is generated from TiDB's `parser.y` by `tools/parser-port`; every
//!   production has a typed Rust action. Queries, expressions and the session statements
//!   (transactions, USE, SET, SHOW) are hand-ported so far; other productions build placeholder
//!   nodes (`Node`), so their AST is not usable yet.
//! * `build.rs` computes the LR(1) automaton with cfgrammar/lrtable at build time and emits
//!   comb-packed tables plus one reducer function per production.
//! * At runtime a hand-written lexer feeds a small table-driven LR driver; no parser generator
//!   runtime is linked.
//!
//! The AST (`ast`) mirrors the Go `ast` package names and is not stable yet.
#![warn(missing_docs)]
#![forbid(unsafe_code)]
// N13 rule 5 (M-SHARE): a clone of an `Arc` is written `Arc::clone(&x)`, so a bare `.clone()`
// is always a value clone (Go `Clone`).
#![warn(clippy::clone_on_ref_ptr)]

mod actions_rt;
#[allow(missing_docs)]
pub mod ast;
/// Faithful ports of `pkg/parser/ast` pieces used by meta/model (block D02.3).
pub mod ast_ddl;
// ast/misc.go (RedactURL).
pub mod ast_misc;
/// `pkg/parser/auth`: user and role identities (block D02.3).
pub mod auth;
#[allow(missing_docs)]
mod charset;
/// `pkg/parser/duration`: TTL job interval durations (block D02.3).
pub mod duration;
/// `pkg/parser/model`: `CIStr` and the schema enums (block D02.3).
pub mod model;
/// `pkg/parser/types`: `FieldType` and `EvalType` (block D02.3).
pub mod types;
#[rustfmt::skip]
mod charset_gen;
mod ctx;
mod digester;
mod driver;
/// Port of `pkg/parser/charset/charset.go` and the GBK encoder (Go identifiers, M-GONAME).
#[allow(missing_docs)]
pub mod gocharset;
/// Stub types for Go AST types the grammar references but which are not ported yet.
#[allow(missing_docs)]
#[rustfmt::skip]
pub mod gen_types;
// `ALIASES` (misc.go `aliases`) is generated but not needed by the lexer yet.
#[allow(dead_code)]
#[rustfmt::skip]
mod keywords_gen;
mod lexer;
mod restore;
mod span;

/// Generated value enum, reducers and production metadata (`build/codegen.rs`).
// The action code is machine-generated from grammar/tidb_typed.y (hand-ported actions are
// verbatim Go translations), so style lints are not meaningful here.
#[allow(
    clippy::all,
    unused_parens,
    unused_braces,
    non_camel_case_types,
    missing_docs,
    rust_2018_idioms
)]
mod actions {
    include!(concat!(env!("OUT_DIR"), "/actions.rs"));
}
mod token_map {
    include!(concat!(env!("OUT_DIR"), "/token_map.rs"));
}

use std::{cell::RefCell, fmt, sync::OnceLock};

pub use actions_rt::Node;

/// Normalize a SQL statement for redacted logging (`OFF` returns verbatim, `ON` replaces literals
/// with `?`, `MARKER` wraps literals in `‹...›`), matching Go `parser.Normalize(sql, redact)`.
pub fn normalize(sql: &str, redact: &str) -> String {
    static TOKENS: OnceLock<TokenTable> = OnceLock::new();
    let tt = TOKENS.get_or_init(TokenTable::new);
    digester::normalize(sql, redact, tt)
}

/// Statistics of the generated LR tables (states, table sizes, reducer count; informational).
pub const TABLE_STATS: &str = token_map::BUILD_REPORT;
pub use ctx::Diagnostic;
pub use restore::restore_window_spec_raw;
pub use span::Span;
pub use tidb_base::mysql::SQLMode;

use ast::Stmt;
use lexer::{Lexer, TokenTable};

/// Parser settings (Go `Parser.SetSQLMode` and `EnableWindowFunc`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOptions {
    /// Treat window function names (`ROW_NUMBER`, `RANK`, ...) as keywords. TiDB's
    /// `parser.New()` enables this; default `true`.
    pub window_functions: bool,
    /// MySQL/TiDB `sql_mode` flags controlling lexer and parser syntax rules (Go
    /// `Parser.SetSQLMode`). Default `SQLMode(0)`.
    pub sql_mode: SQLMode,
}

impl Default for ParseOptions {
    fn default() -> Self {
        ParseOptions {
            window_functions: true,
            sql_mode: SQLMode(0),
        }
    }
}

/// Result of a successful [`parse`].
#[derive(Debug)]
pub struct ParseOutput {
    /// The statements, in source order (empty statements between `;` are skipped).
    pub stmts: Vec<Stmt>,
    /// Exact byte span of each statement in the input SQL (`stmt_spans.len() == stmts.len()`).
    pub stmt_spans: Vec<Span>,
    /// Warnings reported by semantic actions (goyacc `AppendWarn`).
    pub warnings: Vec<Diagnostic>,
    /// How many parameter markers (`?`) the parser built, over all the statements. Go's
    /// parser does not count them; PREPARE (one statement) checks that its walk of the AST
    /// reached as many (#356).
    pub param_markers: usize,
}

impl ParseOutput {
    /// Returns the source SQL slice for statement `idx` (matching Go `stmt.Text()`).
    // glue: per-statement SQL slice accessor from driver stmt_spans
    pub fn stmt_text<'a>(&self, sql: &'a str, idx: usize) -> &'a str {
        match self.stmt_spans.get(idx) {
            Some(span) => sql.get(span.start()..span.end()).unwrap_or(sql),
            None => sql,
        }
    }
}

// The AST can be kept in a session across statements (prepared statements, VS1 plan §4.4):
// N2 requires `Session: Send`, and a plan cache shared between sessions needs `Sync`.
// The shared `WithClause` is therefore an `Arc`, not an `Rc` (VS1-04).
const _: () = {
    // glue: compile-time check
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Stmt>();
    send_sync::<ParseOutput>();
};

/// Why the input was rejected. Positions are byte offsets into the SQL text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The lexer could not tokenize the input (unterminated string/comment, stray byte, ...).
    Lex {
        /// Byte offset of the error.
        pos: usize,
        /// Description.
        msg: String,
    },
    /// No grammar action for a token.
    Syntax {
        /// Byte offset of the offending token (`sql.len()` at end of input).
        pos: usize,
        /// Text of the offending token (empty at end of input).
        near: String,
    },
    /// The grammar accepted the input but a semantic action rejected it (goyacc
    /// `AppendError`, e.g. `SELECT ALL DISTINCT`). Only the first error is reported.
    Semantic(Diagnostic),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Lex { pos, msg } => write!(f, "lexer error at byte {pos}: {msg}"),
            ParseError::Syntax { pos, near } if near.is_empty() => {
                write!(f, "syntax error at byte {pos}: unexpected end of input")
            }
            ParseError::Syntax { pos, near } => {
                write!(f, "syntax error at byte {pos} near \"{near}\"")
            }
            ParseError::Semantic(d) => write!(f, "{} (at byte {})", d.msg, d.pos),
        }
    }
}

impl std::error::Error for ParseError {}

fn token_table() -> &'static TokenTable {
    static TT: OnceLock<TokenTable> = OnceLock::new();
    TT.get_or_init(TokenTable::new)
}

/// A parser instance that reuses its stacks across calls. [`parse`] uses a thread-local one;
/// use this type directly to control allocation reuse explicitly.
#[derive(Default)]
pub struct Parser {
    driver: driver::Driver,
}

impl Parser {
    /// Create a parser with empty stacks.
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse `sql` (one or more `;`-separated statements). See [`parse`].
    pub fn parse(&mut self, sql: &str, opts: &ParseOptions) -> Result<ParseOutput, ParseError> {
        let tt = token_table();
        let toks = Lexer::new(tt, sql, opts.window_functions, opts.sql_mode)
            .tokenize()
            .map_err(|e| ParseError::Lex {
                pos: e.pos,
                msg: e.msg,
            })?;
        let mut ctx = ctx::Ctx::new();
        ctx.window_funcs = opts.window_functions;
        ctx.sql_mode = opts.sql_mode;
        match self.driver.parse(sql, &toks, &ctx) {
            driver::Outcome::Ok { stmts, stmt_spans } => {
                // goyacc: any AppendError fails the whole parse, even without `return 1`.
                if let Some(e) = ctx.errors.borrow_mut().drain(..).next() {
                    return Err(ParseError::Semantic(e));
                }
                debug_assert_eq!(stmts.len(), stmt_spans.len());
                Ok(ParseOutput {
                    stmts,
                    stmt_spans,
                    warnings: ctx.warnings.take(),
                    param_markers: ctx.param_markers.get(),
                })
            }
            driver::Outcome::Aborted => {
                let e = ctx.errors.borrow_mut().drain(..).next();
                Err(ParseError::Semantic(
                    e.expect("aborting action records an error"),
                ))
            }
            driver::Outcome::Syntax { tok_index } => Err(match toks.get(tok_index) {
                Some(t) => ParseError::Syntax {
                    pos: t.start,
                    near: sql[t.start..t.end].to_string(),
                },
                None => ParseError::Syntax {
                    pos: sql.len(),
                    near: String::new(),
                },
            }),
        }
    }
}

/// Parse `sql`, which may hold several `;`-separated statements, into statements and
/// warnings.
///
/// Errors are reported like TiDB's `Parser.Parse`: lexer errors, the first syntax error
/// (no recovery), or the first error appended by a semantic action.
pub fn parse(sql: &str, opts: &ParseOptions) -> Result<ParseOutput, ParseError> {
    thread_local! {
        static PARSER: RefCell<Parser> = RefCell::new(Parser::new());
    }
    PARSER.with(|p| match p.try_borrow_mut() {
        Ok(mut p) => p.parse(sql, opts),
        // Re-entrant call (cannot happen from actions today): use a fresh parser.
        Err(_) => Parser::new().parse(sql, opts),
    })
}

/// Formats a [`ParseError`] into `(mysql_error_code, message)` matching Go TiDB's
/// `pkg/parser/lexer.go` `Scanner.Errorf` (1-based line, 1-based column within the current
/// line, and 2048-byte `near` truncation with `(total length N)` suffix).
// go-part: pkg/parser/lexer.go Scanner.Errorf L1
pub fn format_parse_error_parts(sql: &str, err: &ParseError) -> (u16, String) {
    const MAX_NEAR_BYTES: usize = 2048;
    match err {
        ParseError::Syntax { pos, .. } | ParseError::Lex { pos, .. } => {
            let safe_pos = (*pos).min(sql.len());
            let prefix = &sql[..safe_pos];
            let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
            let line_start = prefix.rfind('\n').map_or(0, |idx| idx + 1);
            let col = safe_pos - line_start + 1;
            let rest = sql.get(safe_pos..).unwrap_or("");
            let (near, len_str) = if rest.len() > MAX_NEAR_BYTES {
                let mut end = MAX_NEAR_BYTES;
                while end > 0 && !rest.is_char_boundary(end) {
                    end -= 1;
                }
                (&rest[..end], format!("(total length {})", rest.len()))
            } else {
                (rest, String::new())
            };
            let msg = format!(
                "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line {line} column {col} near \"{near}\" {len_str}"
            );
            (tidb_base::errno::ErrParse, msg)
        }
        ParseError::Semantic(d) if d.code != 0 => (d.code, d.msg.clone()),
        ParseError::Semantic(d) => (tidb_base::errno::ErrParse, d.msg.clone()),
    }
}

/// Formats a [`ParseError`] into a normalized `ClassParser` [`tidb_base::Error`].
// glue: shared ParseError -> tidb_base::Error converter for tidb-server and poc-session
pub fn format_parse_error(sql: &str, err: &ParseError) -> tidb_base::Error {
    let (code, msg) = format_parse_error_parts(sql, err);
    tidb_base::terror::ClassParser.synthesize(code, msg)
}

#[cfg(test)]
mod format_and_span_tests {
    use super::*;

    #[test]
    fn format_parse_error_uses_within_line_column_and_2048_byte_truncation() {
        // Multi-line SQL: error on line 3, column 3 (`FROM`).
        let sql = "SELECT\n  1,\n  FROM t";
        let err = parse(sql, &ParseOptions::default()).unwrap_err();
        let (code, msg) = format_parse_error_parts(sql, &err);
        assert_eq!(code, tidb_base::errno::ErrParse);
        assert_eq!(
            msg,
            "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 3 column 3 near \"FROM t\" "
        );

        // SQL with > 2048 bytes after the syntax error: truncated at 2048 with `(total length N)`.
        let tail = format!("FROM {}", "a".repeat(2100));
        let long_sql = format!("SELECT\n  {tail}");
        let long_err = parse(&long_sql, &ParseOptions::default()).unwrap_err();
        let (code, long_msg) = format_parse_error_parts(&long_sql, &long_err);
        assert_eq!(code, tidb_base::errno::ErrParse);
        let expected_near = &tail[..2048];
        let expected = format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 2 column 3 near \"{expected_near}\" (total length {})",
            tail.len()
        );
        assert_eq!(long_msg, expected);
    }

    #[test]
    fn multi_statement_parse_records_exact_per_statement_spans() {
        let sql = "SELECT 1; ; SELECT 'a;b'; SET @@sql_mode = ''";
        let out = parse(sql, &ParseOptions::default()).unwrap();
        assert_eq!(out.stmts.len(), 3);
        assert_eq!(out.stmt_spans.len(), 3);
        assert_eq!(out.stmt_text(sql, 0), "SELECT 1");
        assert_eq!(out.stmt_text(sql, 1), "SELECT 'a;b'");
        assert_eq!(out.stmt_text(sql, 2), "SET @@sql_mode = ''");
    }
}
