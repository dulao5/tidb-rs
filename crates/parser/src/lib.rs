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
// D02.1 structural `// go-exception:` ledger for Go visitor/marker/flag/deep-equal methods.
mod ast_go_exceptions;
// ast/misc.go (RedactURL).
pub mod ast_misc;
/// `pkg/parser/auth`: user and role identities (block D02.3).
pub mod auth;
mod bind_norm;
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
mod hint_ast;
mod hint_parser;
/// Stub types for Go AST types the grammar references but which are not ported yet.
#[allow(missing_docs)]
#[rustfmt::skip]
pub mod gen_types;
// `ALIASES` (misc.go `aliases`) is generated but not needed by the lexer yet.
#[allow(dead_code)]
#[rustfmt::skip]
mod keywords_gen;
pub use keywords_gen::KEYWORDS_INFO;
mod lexer;
#[allow(missing_docs)]
mod restore;
mod span;
mod tidb_feature;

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
    normalize_bytes(sql.as_bytes(), redact)
}

/// Normalize raw SQL bytes for redacted logging (matching Go `parser.Normalize(sql, redact)`
/// on arbitrary non-UTF-8 wire bytes).
pub fn normalize_bytes(sql: &[u8], redact: &str) -> String {
    digester::normalize_bytes(sql, redact, token_table())
}

/// The redaction mode for writing the text of a statement that failed or was refused to the log:
/// `ON` for a statement that can carry a credential (a password, or the keys in a storage URL),
/// otherwise `redact`.
///
/// Go hides credentials through `SecureText`, but logs the received text of a failed statement
/// (ruling R119). The statement may not parse, so this looks at its words, not at its AST.
// glue: credentials in the logs of failed statements (Go: none)
pub fn failed_stmt_redact_mode<'a>(sql: &[u8], redact: &'a str) -> &'a str {
    const ON: &str = "ON";
    if redact == ON
        || !normalize_bytes(sql, ON)
            .split(';')
            .any(may_carry_credential)
    {
        return redact;
    }
    ON
}

/// `normalized` is one statement in the form of `normalize_bytes(.., "ON")`: words separated by
/// spaces, without comments, literals replaced.
// glue: part of failed_stmt_redact_mode
fn may_carry_credential(normalized: &str) -> bool {
    let words: Vec<String> = normalized
        .split_whitespace()
        .map(|w| w.trim_matches('`').to_ascii_lowercase())
        .skip_while(|w| {
            matches!(
                w.as_str(),
                "explain" | "desc" | "describe" | "trace" | "analyze"
            )
        })
        .collect();
    let has = |word: &str| words.iter().any(|w| w == word);
    match words.first().map(String::as_str) {
        Some("create" | "alter") => has("user") || has("identified"),
        Some("grant") => has("identified"),
        Some("set") => words.iter().any(|w| {
            w.contains("password")
                || w.contains("_pwd")
                || w.contains(ast::TIDB_CLOUD_STORAGE_URI)
                || w.contains("_api_key")
        }),
        // The literal of PREPARE is a statement; the others name a storage URL.
        Some("prepare" | "change" | "import" | "load" | "backup" | "restore") => true,
        Some(_) => has("outfile") || has("backup") || has("restore"),
        None => false,
    }
}

/// Normalize a SQL statement for redacted logging while keeping optimizer hints (`/*+ ... */`,
/// `FORCE/USE/IGNORE INDEX(...)`, `STRAIGHT_JOIN`), matching Go `parser.NormalizeKeepHint(sql)`.
pub fn normalize_keep_hint(sql: &str) -> String {
    normalize_keep_hint_bytes(sql.as_bytes())
}

/// Normalize raw SQL bytes while keeping optimizer hints, matching Go
/// `parser.NormalizeKeepHint(sql)` on arbitrary non-UTF-8 wire bytes.
pub fn normalize_keep_hint_bytes(sql: &[u8]) -> String {
    digester::normalize_keep_hint_bytes(sql, token_table())
}

/// Normalize a SQL statement with SQL-binding rules (`IN (?)` -> `IN (...)`,
/// `IN (ROW(...))` -> `IN (...)`), matching Go `parser.NormalizeForBinding(sql, keepHint)`.
pub fn normalize_for_binding(sql: &str, keep_hint: bool) -> String {
    digester::normalize_for_binding_bytes(sql.as_bytes(), keep_hint, token_table())
}

pub use bind_norm::{
    collect_table_names, collect_table_names_checked, normalize_stmt_for_binding,
    stmt_has_param_marker, strip_hints_in_stmt,
};
pub use digester::{
    Digest, digest_hash, digest_hash_bytes, digest_normalized, new_digest, normalize_digest,
    normalize_digest_for_binding,
};

/// Normalize a MySQL/TiDB charset name for parser encoding lookup: ASCII-lowercases and maps
/// `"utf8mb3"` to `"utf8"` (matching Go `pkg/parser/yy_parser.go` / `charset.FindEncoding`).
pub fn normalize_charset_name(cs: &str) -> &'static str {
    if cs.is_empty() {
        return "";
    }
    if cs.eq_ignore_ascii_case("utf8mb4") {
        gocharset::CharsetUTF8MB4
    } else if cs.eq_ignore_ascii_case("utf8") || cs.eq_ignore_ascii_case("utf8mb3") {
        gocharset::CharsetUTF8
    } else if cs.eq_ignore_ascii_case("gbk") {
        gocharset::CharsetGBK
    } else if cs.eq_ignore_ascii_case("latin1") {
        gocharset::CharsetLatin1
    } else if cs.eq_ignore_ascii_case("binary") {
        gocharset::CharsetBin
    } else if cs.eq_ignore_ascii_case("ascii") {
        gocharset::CharsetASCII
    } else {
        ""
    }
}

/// Normalize a MySQL/TiDB collation name to its canonical `&'static str` (case-insensitive and
/// mapping `utf8mb3_*` to `utf8_*`). Returns `""` when `name` is empty or unknown.
pub fn normalize_collation_name(name: &str) -> &'static str {
    if name.is_empty() {
        return "";
    }
    charset::get_collation_by_name(name).unwrap_or("")
}

/// Resolve a session charset name to the parser [`gocharset::encoding::Encoding`] (handling
/// case-insensitivity and `"utf8mb3"` → `"utf8"`; empty/unknown falls back to `Encoding::Bin`,
/// matching Go `charset.FindEncoding`).
pub fn resolve_parse_encoding(cs: &str) -> gocharset::encoding::Encoding {
    gocharset::encoding::find_encoding(normalize_charset_name(cs))
}

/// Convert arbitrary bytes to valid UTF-8 by replacing **each** invalid or truncated UTF-8 byte
/// with one `U+FFFD` (`\xef\xbf\xbd`), matching Go's `unicode/utf8.DecodeRuneInString`,
/// `strings.ToLower`, and `encoding/json` behavior.
///
/// Unlike Rust's [`String::from_utf8_lossy`], which coalesces a maximal ill-formed subpart such
/// as `\xe9\x80` into a single `U+FFFD`, Go advances 1 byte on every invalid or truncated
/// sequence (`\xe9\x80` → two `U+FFFD`s).
// go-part: unicode/utf8 DecodeRuneInString L1 (per-byte U+FFFD replacement)
pub fn go_utf8_replace_per_byte(bytes: &[u8]) -> String {
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.to_owned();
    }
    let mut out = String::with_capacity(bytes.len() + 8);
    let mut i = 0usize;
    while i < bytes.len() {
        match std::str::from_utf8(&bytes[i..]) {
            Ok(valid) => {
                out.push_str(valid);
                break;
            }
            Err(e) => {
                let valid_len = e.valid_up_to();
                if valid_len > 0 {
                    // Safe: `from_utf8` verified `bytes[i..i + valid_len]` is valid UTF-8.
                    out.push_str(
                        std::str::from_utf8(&bytes[i..i + valid_len])
                            .expect("valid_up_to guarantees valid utf-8"),
                    );
                }
                out.push('\u{FFFD}');
                i += valid_len + 1;
            }
        }
    }
    out
}

/// Statistics of the generated LR tables (states, table sizes, reducer count; informational).
pub const TABLE_STATS: &str = token_map::BUILD_REPORT;
pub use ctx::{Diagnostic, ScanPos};
pub use hint_parser::{Pos, parse_hint};
pub use restore::{restore_for_non_prep_plan_cache, restore_window_spec_raw};
pub use span::Span;
pub use tidb_base::mysql::SQLMode;

use ast::Stmt;
use lexer::{Lexer, TokenTable};

/// Parser settings (Go `Parser.SetSQLMode`, `EnableWindowFunc`, and `GetParseParams`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOptions {
    /// Treat window function names (`ROW_NUMBER`, `RANK`, ...) as keywords. TiDB's
    /// `parser.New()` enables this; default `true`.
    pub window_functions: bool,
    /// MySQL/TiDB `sql_mode` flags controlling lexer and parser syntax rules (Go
    /// `Parser.SetSQLMode`). Default `SQLMode(0)`.
    pub sql_mode: SQLMode,
    /// `@@character_set_client` (Go `parser.CharsetClient`). Default `"utf8mb4"`.
    pub charset_client: &'static str,
    /// `@@character_set_connection` (Go `parser.CharsetConnection`). Default `"utf8mb4"`.
    pub charset_connection: &'static str,
    /// `@@collation_connection` (Go `parser.CollationConnection`). Default `"utf8mb4_bin"`.
    pub collation_connection: &'static str,
}

impl Default for ParseOptions {
    fn default() -> Self {
        ParseOptions {
            window_functions: true,
            sql_mode: SQLMode(0),
            charset_client: gocharset::CharsetUTF8MB4,
            charset_connection: gocharset::CharsetUTF8MB4,
            collation_connection: gocharset::CollationUTF8MB4,
        }
    }
}

impl ParseOptions {
    /// Populate `(charset_client, charset_connection, collation_connection)` from session
    /// variable strings, normalizing case and `utf8mb3` aliases and falling back empty values
    /// to Go `yy_parser.go:457-487` / `charset.FindEncoding` defaults (`"binary"` for empty
    /// client, `"utf8mb4"` for empty connection, `"utf8mb4_bin"` for empty collation).
    pub fn with_charsets(mut self, client: &str, connection: &str, collation: &str) -> Self {
        self.charset_client = if client.is_empty() {
            gocharset::CharsetBin
        } else {
            let norm = normalize_charset_name(client);
            if norm.is_empty() {
                gocharset::CharsetBin
            } else {
                norm
            }
        };
        self.charset_connection = if connection.is_empty() {
            gocharset::CharsetUTF8MB4
        } else {
            let norm = normalize_charset_name(connection);
            if norm.is_empty() {
                gocharset::CharsetUTF8MB4
            } else {
                norm
            }
        };
        self.collation_connection = if collation.is_empty() {
            gocharset::CollationUTF8MB4
        } else {
            let norm = normalize_collation_name(collation);
            if norm.is_empty() {
                gocharset::CollationUTF8MB4
            } else {
                norm
            }
        };
        self
    }

    /// Return the canonicalized `(charset_client, charset_connection, collation_connection)`
    /// triple matching Go `yy_parser.go:457-487` (ASCII-lowercased, `utf8mb3*` → `utf8*`,
    /// empty `charset_connection` → `"utf8mb4"`, empty `collation_connection` → `"utf8mb4_bin"`).
    ///
    /// Note: Go's low-level parser API preserves non-canonical names verbatim, whereas canonicalizing
    /// here intentionally prevents duplicate `PlanCacheKey`s; server sysvars are already canonical.
    pub fn canonical_charsets(&self) -> (&'static str, &'static str, &'static str) {
        let client = if self.charset_client.is_empty() {
            gocharset::CharsetBin
        } else {
            let norm = normalize_charset_name(self.charset_client);
            if norm.is_empty() {
                self.charset_client
            } else {
                norm
            }
        };
        let conn = if self.charset_connection.is_empty() {
            gocharset::CharsetUTF8MB4
        } else {
            let norm = normalize_charset_name(self.charset_connection);
            if norm.is_empty() {
                self.charset_connection
            } else {
                norm
            }
        };
        let coll = if self.collation_connection.is_empty() {
            gocharset::CollationUTF8MB4
        } else {
            let norm = normalize_collation_name(self.collation_connection);
            if norm.is_empty() {
                self.collation_connection
            } else {
                norm
            }
        };
        (client, conn, coll)
    }
}

/// Result of a successful [`parse`] or [`parse_bytes`].
#[derive(Debug)]
pub struct ParseOutput {
    /// The statements, in source order (empty statements between `;` are skipped).
    pub stmts: Vec<Stmt>,
    /// Exact byte span of each statement in the input SQL (`stmt_spans.len() == stmts.len()`).
    pub stmt_spans: Vec<Span>,
    /// Warnings reported by lexing (`convert2_connection` / `convert2_system`) and semantic
    /// actions (goyacc `AppendWarn`).
    pub warnings: Vec<Diagnostic>,
    /// How many parameter markers (`?`) the parser built, over all the statements. Go's
    /// parser does not count them; PREPARE (one statement) checks that its walk of the AST
    /// reached as many (#356).
    pub param_markers: usize,
}

impl ParseOutput {
    /// Returns the source SQL slice for statement `idx` (matching Go `stmt.Text()` for UTF-8).
    // glue: per-statement SQL slice accessor from driver stmt_spans
    pub fn stmt_text<'a>(&self, sql: &'a str, idx: usize) -> &'a str {
        match self.stmt_spans.get(idx) {
            Some(span) => sql.get(span.start()..span.end()).unwrap_or(sql),
            None => sql,
        }
    }

    /// Returns the raw source SQL byte slice for statement `idx` (matching Go
    /// `stmt.OriginalText()`).
    // glue: per-statement raw SQL byte slice accessor from driver stmt_spans
    pub fn stmt_raw_bytes<'a>(&self, sql: &'a [u8], idx: usize) -> &'a [u8] {
        match self.stmt_spans.get(idx) {
            Some(span) => sql.get(span.start()..span.end()).unwrap_or(sql),
            None => sql,
        }
    }

    /// Returns the UTF-8 decoded statement text for statement `idx` using `client_charset`
    /// (`OpDecodeReplace`), matching Go `stmt.Text()` (`pkg/parser/ast/base.go:52-65`).
    /// For `latin1`/`binary` statements containing non-UTF-8 bytes, maps invalid bytes per-byte
    /// to `U+FFFD` for safe UTF-8 logging/ProcessInfo display.
    // go-part: pkg/parser/ast/base.go node.Text L1
    pub fn stmt_text_decoded(&self, sql: &[u8], client_charset: &str, idx: usize) -> String {
        let raw = self.stmt_raw_bytes(sql, idx);
        let enc = resolve_parse_encoding(client_charset);
        let (decoded, _) = enc.transform(raw, gocharset::encoding::OpDecodeReplace);
        match std::str::from_utf8(&decoded) {
            Ok(s) => s.to_owned(),
            Err(_) => go_utf8_replace_per_byte(&decoded),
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
        /// Start byte offset of the failing token (Go `lastScanOffset`, for `near "..."`).
        start: usize,
        /// End byte offset where lexing stopped (Go `r.pos()`, for `line`/`column`).
        pos: usize,
        /// Description.
        msg: String,
        /// True for unterminated `/* ...` block comments, which Go formats as
        /// `near '<up to 80 bytes>' at line <line>` via `mysql.ErrParse`.
        is_unterminated_comment: bool,
    },
    /// No grammar action for a token.
    Syntax {
        /// Byte offset of the offending token (`sql.len()` at end of input).
        pos: usize,
        /// UTF-8 display text of the offending token (empty at end of input).
        near: String,
        /// Exact raw bytes of the offending token (empty at end of input).
        near_bytes: Vec<u8>,
    },
    /// The grammar accepted the input but a semantic action rejected it (goyacc
    /// `AppendError`, e.g. `SELECT ALL DISTINCT`) or a strict-mode `1300` token was reached.
    /// Only the first error is reported.
    Semantic(Diagnostic),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Lex { pos, msg, .. } => write!(f, "lexer error at byte {pos}: {msg}"),
            ParseError::Syntax { pos, near, .. } if near.is_empty() => {
                write!(f, "syntax error at byte {pos}: unexpected end of input")
            }
            ParseError::Syntax { pos, near, .. } => {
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

/// A parser instance that reuses its stacks across calls. [`parse`] and [`parse_bytes`] use a
/// thread-local one; use this type directly to control allocation reuse explicitly.
#[derive(Default)]
pub struct Parser {
    driver: driver::Driver,
}

impl Parser {
    /// Create a parser with empty stacks.
    // go: pkg/parser/yy_parser.go New L2 (allocates reusable LR driver stacks)
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse `sql` (one or more `;`-separated statements). See [`parse`].
    // go: pkg/parser/yy_parser.go Parser.Parse L2 (delegates to parse_bytes with ParseOptions)
    pub fn parse(&mut self, sql: &str, opts: &ParseOptions) -> Result<ParseOutput, ParseError> {
        self.parse_bytes(sql.as_bytes(), opts)
    }

    /// Parse raw SQL bytes `sql` (one or more `;`-separated statements) using `opts` including
    /// `(charset_client, charset_connection, collation_connection)`.
    ///
    /// On any parse error (`Lex`, `Syntax`, or `Semantic` including strict-mode `1300`), all
    /// lexer warnings are discarded (matching Go `pkg/session/session.go:1583-1607`).
    // go: pkg/parser/yy_parser.go Parser.ParseSQL L2 (parses raw SQL bytes with ParseOptions)
    pub fn parse_bytes(
        &mut self,
        sql: &[u8],
        opts: &ParseOptions,
    ) -> Result<ParseOutput, ParseError> {
        let tt = token_table();
        let stream = Lexer::new_bytes(tt, sql, opts).tokenize();
        let mut ctx = ctx::Ctx::new();
        ctx.window_funcs = opts.window_functions;
        ctx.sql_mode = opts.sql_mode;
        // Align with Go `yy_parser.go:457-487`: empty `CharsetConnection("")` sets `ctx.charset`
        // to `"utf8mb4"`, empty `CollationConnection("")` sets `ctx.collation` to `"utf8mb4_bin"`,
        // and non-empty names are canonicalized (case-folded, `utf8mb3*` → `utf8*`).
        let (_, conn_cs, conn_coll) = opts.canonical_charsets();
        ctx.charset = conn_cs;
        ctx.collation = conn_coll;
        let client_enc = resolve_parse_encoding(opts.charset_client);
        match self
            .driver
            .parse_bytes(sql, &stream.toks, &stream.arena, client_enc, &ctx)
        {
            driver::Outcome::Ok { stmts, stmt_spans } => {
                // goyacc: any AppendError fails the whole parse, even without `return 1`.
                // Parse errors discard all lexer and semantic warnings.
                if let Some(e) = ctx.errors.borrow_mut().drain(..).next() {
                    return Err(ParseError::Semantic(e));
                }
                debug_assert_eq!(stmts.len(), stmt_spans.len());
                let mut warnings = stream.warnings;
                warnings.extend(
                    ctx.warnings
                        .take()
                        .into_iter()
                        .map(|d| errorf_warning_text(sql, d)),
                );
                warnings.sort_by_key(|d| d.pos);
                Ok(ParseOutput {
                    stmts,
                    stmt_spans,
                    warnings,
                    param_markers: ctx.param_markers.get(),
                })
            }
            driver::Outcome::Aborted => {
                let e = ctx.errors.borrow_mut().drain(..).next();
                Err(ParseError::Semantic(
                    e.expect("aborting action records an error"),
                ))
            }
            driver::Outcome::Syntax { tok_index } => {
                if let Some(e) = ctx.errors.borrow_mut().drain(..).next() {
                    return Err(ParseError::Semantic(e));
                }
                Err(match stream.toks.get(tok_index) {
                    Some(t) => {
                        match stream.arena.get(t.val_idx) {
                            Some(lexer::TokenValue::InvalidError(diag)) => {
                                return Err(ParseError::Semantic(diag.clone()));
                            }
                            Some(lexer::TokenValue::LexError(le)) => {
                                return Err(ParseError::Lex {
                                    start: le.start,
                                    pos: le.pos,
                                    msg: le.msg.clone(),
                                    is_unterminated_comment: le.is_unterminated_comment,
                                });
                            }
                            _ => {}
                        }
                        let raw = &sql[t.start..t.end];
                        ParseError::Syntax {
                            pos: t.start,
                            near: go_utf8_replace_per_byte(raw),
                            near_bytes: raw.to_vec(),
                        }
                    }
                    None => ParseError::Syntax {
                        pos: sql.len(),
                        near: String::new(),
                        near_bytes: Vec::new(),
                    },
                })
            }
        }
    }
}

/// Parse `sql`, which may hold several `;`-separated statements, into statements and
/// warnings.
///
/// Errors are reported like TiDB's `Parser.Parse`: lexer errors, the first syntax error
/// (no recovery), or the first error appended by a semantic action.
pub fn parse(sql: &str, opts: &ParseOptions) -> Result<ParseOutput, ParseError> {
    parse_bytes(sql.as_bytes(), opts)
}

/// Parse raw SQL bytes `sql`, which may hold several `;`-separated statements, into statements
/// and warnings using per-token `character_set_client` conversion.
pub fn parse_bytes(sql: &[u8], opts: &ParseOptions) -> Result<ParseOutput, ParseError> {
    thread_local! {
        static PARSER: RefCell<Parser> = RefCell::new(Parser::new());
    }
    PARSER.with(|p| match p.try_borrow_mut() {
        Ok(mut p) => p.parse_bytes(sql, opts),
        // Re-entrant call (cannot happen from actions today): use a fresh parser.
        Err(_) => Parser::new().parse_bytes(sql, opts),
    })
}

/// Formats a [`ParseError`] over raw SQL bytes into `(mysql_error_code, message_bytes)` matching
/// Go TiDB's `pkg/parser/lexer.go` `Scanner.Errorf` and `reader.inc()` (`lexer.go:1103-1110`):
/// - `line` and `col` are computed from the reader's current offset (end of the offending token,
///   or `sql.len()` at EOF), counting bytes with `line = 1, col = 0` initially and `'\n'`
///   advancing `line += 1; col = 0` before `col += 1`.
/// - `near` starts at `lastScanOffset` (token start), preserves arbitrary raw wire bytes (no
///   UTF-8 replacement), and truncates at 2048 raw bytes with `(total length N)`.
// go-part: pkg/parser/lexer.go Scanner.Errorf L1
pub fn format_parse_error_parts_bytes(sql: &[u8], err: &ParseError) -> (u16, Vec<u8>) {
    const MAX_COMMENT_NEAR_BYTES: usize = 80;
    if let ParseError::Lex {
        start,
        pos,
        is_unterminated_comment: true,
        ..
    } = err
    {
        let col_pos = (*pos).min(sql.len());
        let mut line = 1usize;
        for &b in &sql[..col_pos] {
            if b == b'\n' {
                line += 1;
            }
        }
        let rest = sql.get((*start).min(sql.len())..).unwrap_or(&[]);
        let near = &rest[..rest.len().min(MAX_COMMENT_NEAR_BYTES)];
        let prefix = b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '";
        let suffix = format!("' at line {line}");
        let mut msg = Vec::with_capacity(prefix.len() + near.len() + suffix.len());
        msg.extend_from_slice(prefix);
        msg.extend_from_slice(near);
        msg.extend_from_slice(suffix.as_bytes());
        return (tidb_base::errno::ErrParse, msg);
    }
    let (near_pos, col_pos) = match err {
        ParseError::Syntax {
            pos,
            near,
            near_bytes,
        } => {
            let tok_len = if !near_bytes.is_empty() {
                near_bytes.len()
            } else {
                near.len()
            };
            (
                (*pos).min(sql.len()),
                pos.saturating_add(tok_len).min(sql.len()),
            )
        }
        ParseError::Lex { start, pos, .. } => ((*start).min(sql.len()), (*pos).min(sql.len())),
        ParseError::Semantic(d) if d.code != 0 => return (d.code, d.msg.as_bytes().to_vec()),
        ParseError::Semantic(Diagnostic {
            scan: Some(scan), ..
        }) => (
            scan.last_scan_offset.min(sql.len()),
            scan.offset.min(sql.len()),
        ),
        ParseError::Semantic(d) => return (tidb_base::errno::ErrParse, d.msg.as_bytes().to_vec()),
    };
    // The `fmt.Sprintf(format, a...)` text of a grammar action's `yylex.Errorf`.
    let errorf_msg = match err {
        ParseError::Semantic(d) => d.msg.as_str(),
        _ => "",
    };

    let prefix: &[u8] = b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use ";
    let mut msg = prefix.to_vec();
    msg.extend_from_slice(&scanner_errorf_bytes(sql, near_pos, col_pos, errorf_msg));
    (tidb_base::errno::ErrParse, msg)
}

/// The text of Go's `Scanner.Errorf` (`pkg/parser/lexer.go:131-141`) over raw SQL bytes:
/// `line L column C near "<from near_pos, at most 2048 bytes>"<msg> <(total length N)>`, with
/// `line` and `col` counted up to `col_pos` as `reader.inc()` (`lexer.go:1103-1110`) does.
// go: pkg/parser/lexer.go Scanner.Errorf L2 (formats raw SQL bytes with Go 2048-byte truncation and near/line/col)
fn scanner_errorf_bytes(sql: &[u8], near_pos: usize, col_pos: usize, msg: &str) -> Vec<u8> {
    const MAX_NEAR_BYTES: usize = 2048;
    // Exact port of Go `reader.inc()` (`pkg/parser/lexer.go:1103-1110`).
    let mut line = 1usize;
    let mut col = 0usize;
    for &b in &sql[..col_pos] {
        if b == b'\n' {
            line += 1;
            col = 0;
        }
        col += 1;
    }

    let rest = sql.get(near_pos..).unwrap_or(&[]);
    let (near, len_str) = if rest.len() > MAX_NEAR_BYTES {
        (
            &rest[..MAX_NEAR_BYTES],
            format!("(total length {})", rest.len()),
        )
    } else {
        (rest, String::new())
    };
    let head = format!("line {line} column {col} near \"");
    let mut text = Vec::with_capacity(head.len() + near.len() + msg.len() + 2 + len_str.len());
    text.extend_from_slice(head.as_bytes());
    text.extend_from_slice(near);
    text.push(b'"');
    text.extend_from_slice(msg.as_bytes());
    text.push(b' ');
    text.extend_from_slice(len_str.as_bytes());
    text
}

/// A warning that a grammar action made with `yylex.Errorf` and `lastErrorAsWarn` is the
/// `Scanner.Errorf` error itself in Go (a plain error, which `util.SyntaxWarn` later wraps as
/// `ErrParse`), so its text is the whole `Errorf` message, position included. The action only
/// recorded the scanner position ([`Diagnostic::scan`]); the text is built here, where the SQL
/// is at hand.
///
/// Go's `near` text is the raw SQL bytes (`s.r.s[s.lastScanOffset:]`), which are not UTF-8
/// under a client charset such as gbk, so the exact text goes in [`Diagnostic::raw_msg`];
/// `msg` holds it with invalid UTF-8 replaced, for callers that want a `String`.
// glue: completes the Scanner.Errorf text of a warning when Parser.ParseSQL collects warnings
fn errorf_warning_text(sql: &[u8], mut d: Diagnostic) -> Diagnostic {
    if let Some(scan) = d.scan.take() {
        let text = scanner_errorf_bytes(
            sql,
            scan.last_scan_offset.min(sql.len()),
            scan.offset.min(sql.len()),
            &d.msg,
        );
        d.msg = String::from_utf8_lossy(&text).into_owned();
        d.raw_msg = Some(text);
    }
    d
}

/// Formats a [`ParseError`] into `(mysql_error_code, message)` for UTF-8 `&str` callers.
// go-part: pkg/parser/lexer.go Scanner.Errorf L1
pub fn format_parse_error_parts(sql: &str, err: &ParseError) -> (u16, String) {
    const MAX_NEAR_BYTES: usize = 2048;
    const MAX_COMMENT_NEAR_BYTES: usize = 80;
    if let ParseError::Lex {
        start,
        pos,
        is_unterminated_comment: true,
        ..
    } = err
    {
        let col_pos = (*pos).min(sql.len());
        let mut line = 1usize;
        for &b in &sql.as_bytes()[..col_pos] {
            if b == b'\n' {
                line += 1;
            }
        }
        let rest = sql.get((*start).min(sql.len())..).unwrap_or("");
        let mut end = rest.len().min(MAX_COMMENT_NEAR_BYTES);
        while end > 0 && !rest.is_char_boundary(end) {
            end -= 1;
        }
        let near = &rest[..end];
        let msg = format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '{near}' at line {line}"
        );
        return (tidb_base::errno::ErrParse, msg);
    }
    let (near_pos, col_pos) = match err {
        ParseError::Syntax {
            pos,
            near,
            near_bytes,
        } => {
            let tok_len = if !near_bytes.is_empty() {
                near_bytes.len()
            } else {
                near.len()
            };
            (
                (*pos).min(sql.len()),
                pos.saturating_add(tok_len).min(sql.len()),
            )
        }
        ParseError::Lex { start, pos, .. } => ((*start).min(sql.len()), (*pos).min(sql.len())),
        ParseError::Semantic(d) if d.code != 0 => return (d.code, d.msg.clone()),
        ParseError::Semantic(Diagnostic {
            scan: Some(scan), ..
        }) => (
            scan.last_scan_offset.min(sql.len()),
            scan.offset.min(sql.len()),
        ),
        ParseError::Semantic(d) => return (tidb_base::errno::ErrParse, d.msg.clone()),
    };
    // The `fmt.Sprintf(format, a...)` text of a grammar action's `yylex.Errorf`.
    let errorf_msg = match err {
        ParseError::Semantic(d) => d.msg.as_str(),
        _ => "",
    };

    // Exact port of Go `reader.inc()` (`pkg/parser/lexer.go:1103-1110`).
    let mut line = 1usize;
    let mut col = 0usize;
    for &b in &sql.as_bytes()[..col_pos] {
        if b == b'\n' {
            line += 1;
            col = 0;
        }
        col += 1;
    }

    let rest = sql.get(near_pos..).unwrap_or("");
    let (near, len_str) = if rest.len() > MAX_NEAR_BYTES {
        // Deliberate Rust UTF-8 safety: back off to a char boundary (Go slices raw bytes).
        let mut end = MAX_NEAR_BYTES;
        while end > 0 && !rest.is_char_boundary(end) {
            end -= 1;
        }
        (&rest[..end], format!("(total length {})", rest.len()))
    } else {
        (rest, String::new())
    };
    let msg = format!(
        "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line {line} column {col} near \"{near}\"{errorf_msg} {len_str}"
    );
    (tidb_base::errno::ErrParse, msg)
}

/// The `terror` class of the error a [`ParseError`] is: the class of a coded diagnostic (see
/// [`Diagnostic::class`]), otherwise `ClassParser` (`ErrParse`, `ErrSyntax`).
// glue: the terror class of the error Go's parser returns
pub fn parse_error_class(err: &ParseError) -> tidb_base::terror::ErrClass {
    match err {
        ParseError::Semantic(d) if d.code != 0 => d.class,
        _ => tidb_base::terror::ClassParser,
    }
}

/// Formats a [`ParseError`] into a normalized [`tidb_base::Error`] of its class
/// ([`parse_error_class`]).
// glue: shared ParseError -> tidb_base::Error converter for tidb-server
pub fn format_parse_error(sql: &str, err: &ParseError) -> tidb_base::Error {
    let (code, msg) = format_parse_error_parts(sql, err);
    parse_error_class(err).synthesize(code, msg)
}

/// Formats a [`ParseError`] over raw SQL bytes into a normalized [`tidb_base::Error`] of its
/// class ([`parse_error_class`]), preserving arbitrary non-UTF-8 `near` bytes (matching Go
/// `SQLError`).
// glue: shared raw-bytes ParseError -> tidb_base::Error converter for tidb-server and tidb-executor
pub fn format_parse_error_bytes(sql: &[u8], err: &ParseError) -> tidb_base::Error {
    let (code, msg) = format_parse_error_parts_bytes(sql, err);
    parse_error_class(err).synthesize(code, msg)
}

#[cfg(test)]
mod format_and_span_tests {
    use super::*;

    #[test]
    fn format_parse_error_matches_go_v858_line_column_and_truncation() {
        // Vectors verified directly against Go TiDB v8.5.8 `pkg/parser.New().Parse`.
        let cases = [
            ("SELECT\n  1,\n  FROM t", "line 3 column 7 near \"FROM t\" "),
            ("SELECT 1 FROM", "line 1 column 13 near \"\" "),
            ("select * frm t", "line 1 column 12 near \"frm t\" "),
            ("SELECT 1; SELEC 2", "line 1 column 15 near \"SELEC 2\" "),
            ("select 'é' é é", "line 1 column 17 near \"é\" "),
            ("SELECT 1\nFROM\n", "line 3 column 1 near \"\" "),
            // TiDB v8.5.8 tests/integrationtest statements, checked against a live Go TiDB
            // v8.5.8: the column is the reader offset after the offending token (`r.p.Col`),
            // not its start.
            (
                "select count(c,d) from t",
                "line 1 column 15 near \",d) from t\" ",
            ),
            ("SELECT CURRENT_TIME(-1)", "line 1 column 21 near \"-1)\" "),
            (
                "SELECT CURRENT_TIMESTAMP(-1)",
                "line 1 column 26 near \"-1)\" ",
            ),
            ("SELECT CURTIME(-1)", "line 1 column 16 near \"-1)\" "),
            ("SELECT LOCALTIME(-1)", "line 1 column 18 near \"-1)\" "),
            (
                "SELECT LOCALTIMESTAMP(-1)",
                "line 1 column 23 near \"-1)\" ",
            ),
            ("SELECT SYSDATE(-1)", "line 1 column 16 near \"-1)\" "),
            ("SELECT UTC_TIME(-1)", "line 1 column 17 near \"-1)\" "),
            ("SELECT UTC_TIMESTAMP(-1)", "line 1 column 22 near \"-1)\" "),
            (
                "select * from select_limit limit 18446744073709551616 offset 3",
                "line 1 column 53 near \"18446744073709551616 offset 3\" ",
            ),
            ("describe t 'I%'", "line 1 column 15 near \"'I%'\" "),
            ("describe t I%", "line 1 column 13 near \"%\" "),
            // Tokens the lexer fuses (`Scanner.Lex`, pkg/parser/lexer.go): `near` starts at the
            // last fused word, where Go moves `lastScanOffset`.
            ("select 1 as of", "line 1 column 14 near \"of\" "),
            (
                "select * from t optionally enclosed by",
                "line 1 column 38 near \"by\" ",
            ),
            (
                "select 1 to timestamp '2020-01-01'",
                "line 1 column 21 near \"timestamp '2020-01-01'\" ",
            ),
        ];
        for (sql, expected_tail) in cases {
            let err = parse(sql, &ParseOptions::default()).unwrap_err();
            let (code, msg) = format_parse_error_parts(sql, &err);
            assert_eq!(code, tidb_base::errno::ErrParse, "sql={sql:?}");
            assert_eq!(
                msg,
                format!(
                    "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use {expected_tail}"
                ),
                "sql={sql:?}"
            );
        }

        // SQL with > 2048 bytes after the syntax error: truncated at 2048 with `(total length N)`.
        let tail = format!("FROM {}", "a".repeat(2100));
        let long_sql = format!("SELECT\n  {tail}");
        let long_err = parse(&long_sql, &ParseOptions::default()).unwrap_err();
        let (code, long_msg) = format_parse_error_parts(&long_sql, &long_err);
        assert_eq!(code, tidb_base::errno::ErrParse);
        let expected_near = &tail[..2048];
        let expected = format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 2 column 7 near \"{expected_near}\" (total length {})",
            tail.len()
        );
        assert_eq!(long_msg, expected);
    }

    #[test]
    fn format_errorf_action_error_matches_go_v858() {
        // A grammar action's `yylex.Errorf(...)` carries the scanner position when the action
        // ran: the lookahead token after the rule (`near ""` at the end of input), then the
        // action's text. Whole messages checked against a live Go TiDB v8.5.8.
        let prefix = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use";
        let range = "is out of range [–9223372036854775808,9223372036854775807]";
        let cases = [
            (
                "SELECT CAST(1 AS VECTOR<DOUBLE>)",
                "line 1 column 32 near \")\"Only VECTOR is supported for now ".to_string(),
            ),
            (
                "SELECT CAST(1 AS VECTOR<DOUBLE>(3))",
                "line 1 column 35 near \")\"Only VECTOR is supported for now ".to_string(),
            ),
            (
                "SELECT CAST(1 AS\n VECTOR<DOUBLE>\n  )",
                "line 3 column 4 near \")\"Only VECTOR is supported for now ".to_string(),
            ),
            // The VECTOR action does not `return 1`: the later syntax error is not reported.
            (
                "SELECT CAST(1 AS VECTOR<DOUBLE>) FROM",
                "line 1 column 32 near \") FROM\"Only VECTOR is supported for now ".to_string(),
            ),
            (
                "SHOW IMPORT JOB 9223372036854775808",
                format!("line 1 column 35 near \"\"9223372036854775808 {range} "),
            ),
            // `%d` of the number: no leading zeros.
            (
                "SHOW IMPORT JOB 009223372036854775808",
                format!("line 1 column 37 near \"\"9223372036854775808 {range} "),
            ),
            (
                "SHOW DISTRIBUTION JOB 18446744073709551615 x",
                format!("line 1 column 44 near \"x\"18446744073709551615 {range} "),
            ),
            // Int64Num inside a statement whose action is not ported yet.
            (
                "ADMIN SHOW DDL JOBS 9223372036854775808",
                format!("line 1 column 39 near \"\"9223372036854775808 {range} "),
            ),
            (
                "SELECT SETVAL(s, -9223372036854775809)",
                "line 1 column 38 near \")\"the Signed Value should be at the range of [-9223372036854775808, 9223372036854775807]. ".to_string(),
            ),
        ];
        for (sql, tail) in cases {
            let err = parse(sql, &ParseOptions::default()).unwrap_err();
            let want = format!("{prefix} {tail}");
            assert_eq!(
                format_parse_error_parts(sql, &err),
                (tidb_base::errno::ErrParse, want.clone()),
                "sql={sql:?}"
            );
            assert_eq!(
                format_parse_error_parts_bytes(sql.as_bytes(), &err),
                (tidb_base::errno::ErrParse, want.into_bytes()),
                "sql={sql:?}"
            );
        }

        // More than 2048 bytes after the lookahead: `near` is cut, `(total length N)` follows
        // the action's text.
        let rest = format!(") FROM {}", "a".repeat(2100));
        let sql = format!("SELECT CAST(1 AS VECTOR<DOUBLE>{rest}");
        let err = parse(&sql, &ParseOptions::default()).unwrap_err();
        let want = format!(
            "{prefix} line 1 column 32 near \"{}\"Only VECTOR is supported for now (total length {})",
            &rest[..2048],
            rest.len()
        );
        assert_eq!(
            format_parse_error_parts(&sql, &err),
            (tidb_base::errno::ErrParse, want)
        );
    }

    #[test]
    fn multi_statement_parse_matches_go_stmt_text() {
        // All vectors verified directly against Go TiDB v8.5.8 `stmt.Text()` (`lexer.go:115-127`).
        let cases: &[(&str, &[&str])] = &[
            ("select 1;", &["select 1;"]),
            ("select 1", &["select 1"]),
            (
                "SELECT 1;  ; \n SELECT 'a;b' ;SET @@sql_mode = '' ;  ",
                &[
                    "SELECT 1;",
                    "  ; \n SELECT 'a;b' ;",
                    "SET @@sql_mode = '' ;",
                ],
            ),
            ("\nSELECT 1;\nSELECT 2\n", &["SELECT 1;", "SELECT 2"]),
            ("SELECT 1\n\n", &["SELECT 1\n"]),
            (
                "SELECT 1 -- hi\n; SELECT 2",
                &["SELECT 1 -- hi\n;", " SELECT 2"],
            ),
            (" ; ; SELECT 1; ", &[" ; ; SELECT 1;"]),
            ("SELECT 1; SELECT 2; ", &["SELECT 1;", " SELECT 2;"]),
        ];
        for &(sql, expected) in cases {
            let out = parse(sql, &ParseOptions::default()).unwrap();
            assert_eq!(out.stmts.len(), expected.len(), "sql={sql:?}");
            assert_eq!(out.stmt_spans.len(), expected.len(), "sql={sql:?}");
            let actual: Vec<&str> = (0..out.stmts.len())
                .map(|idx| out.stmt_text(sql, idx))
                .collect();
            assert_eq!(actual, expected, "sql={sql:?}");
        }
    }
}
