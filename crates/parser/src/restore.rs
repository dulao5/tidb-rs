//! go-file: pkg/parser/ast/ddl.go
//! go-file: pkg/parser/ast/dml.go
//! go-file: pkg/parser/ast/expressions.go
//! go-file: pkg/parser/ast/functions.go
//! go-file: pkg/parser/ast/misc.go
//! go-file: pkg/parser/format/format.go
//! go-file: pkg/parser/opcode/opcode.go
//! go-file: pkg/types/parser_driver/value_expr.go
//! Restore: port of the Go `Restore(ctx *format.RestoreCtx)` methods for the ported AST subset,
//! with `format.DefaultRestoreFlags` (single-quoted strings, upper-case keywords, back-quoted
//! names). Used to verify the hand-ported actions against the `Restore()` texts expected by
//! parser_test.go. A node built by a still-unported action makes restore fail with `Err`.

// Pre-marker clean-room SQL restorer, typed `Op` enum, and AST literal/param nodes (`D02.2`
// closed with 0 stubs): only functions with a direct 1:1 correspondence carry `// go:`; the
// remaining helpers of `format/format.go`, `opcode/opcode.go`, and
// `parser_driver/value_expr.go` are superseded by the typed Rust AST and `restore.rs`.
// go-exception: D02.2-cleanroom IndentFormatter (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom indentFormatter.format (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom indentFormatter.Format (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom FlatFormatter (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom flatFormatter.Format (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.has (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasWithoutTableNameFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasStringSingleQuotesFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasStringDoubleQuotesFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasStringEscapeBackslashFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasKeyWordUppercaseFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasKeyWordLowercaseFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasNameUppercaseFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasNameLowercaseFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasNameDoubleQuotesFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasNameBackQuotesFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasSpacesAroundBinaryOperationFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasRestoreBracketAroundBinaryOperation (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasStringWithoutDefaultCharset (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasStringWithoutCharset (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasTiDBSpecialCommentFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasSkipPlacementRuleForRestoreFlag (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasRestoreWithTTLEnableOff (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreFlags.HasRestoreForNonPrepPlanCache (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom NewRestoreCtx (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreCtx.WriteWithSpecialComments (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreCtx.WritePlain (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom RestoreCtx.WritePlainf (clean-room Rust SQL restorer in restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Op.String (clean-room typed Op enum in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Op.Format (clean-room typed Op enum in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Op.IsKeyword (clean-room typed Op enum in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Op.Restore (clean-room typed Op enum in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom init (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.SetValue (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.Restore (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.GetDatumString (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.Format (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom WrapInSingleQuotes (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom UnwrapFromSingleQuotes (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom newValueExpr (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.SetProjectionOffset (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.GetProjectionOffset (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ValueExpr.Accept (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ParamMarkerExpr.Restore (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom newParamMarkerExpr (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ParamMarkerExpr.Format (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom ParamMarkerExpr.Accept (clean-room typed AST literal/param nodes in ast.rs + restore.rs, D02.2 closed with 0 stubs)
use std::cell::RefCell;

use crate::ast::*;

pub type R = Result<(), String>;

/// Scoped restore options used by [`Stmt::restore_with_default_db`] and
/// [`Stmt::restore_without_db`], mirroring Go's `util/parser.RestoreWithDefaultDB` /
/// `RestoreWithoutDB` (`defaultRestoreFlag`: `RestoreStringSingleQuotes |
/// RestoreSpacesAroundBinaryOperation | RestoreStringWithoutCharset | RestoreNameBackQuotes`,
/// plus `DefaultDB` / `RestoreWithoutSchemaName` and CTE name scoping).
struct BindRestoreState {
    default_db: String,
    without_schema_name: bool,
    cte_names: Vec<String>,
}

thread_local! {
    static BIND_RESTORE: RefCell<Option<BindRestoreState>> = const { RefCell::new(None) };
}

struct BindRestoreGuard(Option<BindRestoreState>);

impl BindRestoreGuard {
    // glue: thread-local DefaultDB / RestoreWithoutSchemaName of a binding restore (Go carries them in the RestoreCtx)
    fn enter(default_db: &str, without_schema_name: bool) -> Self {
        let prev = BIND_RESTORE.with(|cell| {
            cell.borrow_mut().replace(BindRestoreState {
                default_db: default_db.to_owned(),
                without_schema_name,
                cte_names: Vec::new(),
            })
        });
        Self(prev)
    }
}

impl Drop for BindRestoreGuard {
    // glue: drop guard restoring the previous binding-restore state
    fn drop(&mut self) {
        let prev = self.0.take();
        BIND_RESTORE.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

struct CteScopeGuard(Option<usize>);

impl CteScopeGuard {
    // go: pkg/parser/format/format.go CTERestorer.RestoreCTEFunc L2 (scope guard instead of the returned closure; CTE names are tracked only during a binding restore)
    fn save() -> Self {
        let len = BIND_RESTORE.with(|cell| cell.borrow().as_ref().map(|s| s.cte_names.len()));
        Self(len)
    }
}

impl Drop for CteScopeGuard {
    // go-part: pkg/parser/format/format.go CTERestorer.RestoreCTEFunc
    fn drop(&mut self) {
        if let Some(len) = self.0 {
            BIND_RESTORE.with(|cell| {
                if let Some(s) = cell.borrow_mut().as_mut() {
                    s.cte_names.truncate(len);
                }
            });
        }
    }
}

// glue: whether a binding restore (RestoreWithDefaultDB / RestoreWithoutDB) is active; stands for its flag bits
fn in_binding_restore_mode() -> bool {
    BIND_RESTORE.with(|cell| cell.borrow().is_some())
}

// go: pkg/parser/format/format.go RestoreFlags.HasWithoutSchemaNameFlag L2 (reads the thread-local binding state, not a flags word)
fn binding_without_schema_name() -> bool {
    BIND_RESTORE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|s| s.without_schema_name)
    })
}

// go: pkg/parser/format/format.go CTERestorer.IsCTETableName L2 (CTE names are tracked only during a binding restore)
fn binding_is_cte_name(lower_name: &str) -> bool {
    BIND_RESTORE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|s| s.cte_names.iter().any(|c| c == lower_name))
    })
}

// go: pkg/parser/format/format.go CTERestorer.RecordCTEName L2 (CTE names are tracked only during a binding restore)
fn binding_push_cte_name(lower_name: String) {
    BIND_RESTORE.with(|cell| {
        if let Some(s) = cell.borrow_mut().as_mut() {
            s.cte_names.push(lower_name);
        }
    });
}

// go-part: TableName.restoreName
fn binding_default_db_for_table(lower_table_name: &str) -> Option<String> {
    BIND_RESTORE.with(|cell| {
        let borrow = cell.borrow();
        let s = borrow.as_ref()?;
        if s.default_db.is_empty() || s.cte_names.iter().any(|c| c == lower_table_name) {
            return None;
        }
        Some(s.default_db.clone())
    })
}

/// `ctx.WriteName`.
// go-dup: second translation of RestoreCtx.WriteName (the canonical go: is in crates/parser/src/auth.rs); to dedupe
// go: pkg/parser/format/format.go RestoreCtx.WriteName L2 (DefaultRestoreFlags only)
fn name(out: &mut String, s: &str) {
    out.push('`');
    out.push_str(&s.replace('`', "``"));
    out.push('`');
}

/// `ctx.WriteName` with either `DefaultRestoreFlags` (`raw = false`) or `flags = 0` (`raw = true`).
// glue: WriteName under DefaultRestoreFlags or flags 0
fn name_ctx(out: &mut String, s: &str, raw: bool) {
    if raw {
        out.push_str(s);
    } else {
        name(out, s);
    }
}

/// `ctx.WriteString` (single quotes, no backslash escaping).
// go-dup: second translation of RestoreCtx.WriteString (the canonical go: is in crates/parser/src/types/field_type.rs); to dedupe
// go: pkg/parser/format/format.go RestoreCtx.WriteString L2 (DefaultRestoreFlags only)
fn string(out: &mut String, s: &str) {
    out.push('\'');
    out.push_str(&s.replace('\'', "''"));
    out.push('\'');
}

/// `ctx.WriteString` of a Go `string` held as raw bytes. The restore text is a Rust `String`, so
/// bytes that are not UTF-8 return `Err` (Go writes them as they are).
// glue: WriteString of raw bytes into the String restore text
fn string_bytes(out: &mut String, b: &[u8]) -> R {
    let s = std::str::from_utf8(b).map_err(|_| "restore of a non-UTF-8 string value".to_owned())?;
    string(out, s);
    Ok(())
}

/// `ctx.WriteString` with either `DefaultRestoreFlags` (`raw = false`) or `flags = 0` (`raw = true`).
// glue: WriteString under DefaultRestoreFlags or flags 0
fn string_ctx(out: &mut String, s: &str, raw: bool) {
    if raw {
        out.push_str(s);
    } else {
        string(out, s);
    }
}

/// `ctx.WriteKeyWord`.
// go-dup: second translation of RestoreCtx.WriteKeyWord (the canonical go: is in crates/parser/src/types/field_type.rs); to dedupe
// go: pkg/parser/format/format.go RestoreCtx.WriteKeyWord L2 (DefaultRestoreFlags upper-cases; util/parser defaultRestoreFlag preserves original case)
fn keyword(out: &mut String, s: &str) {
    if in_binding_restore_mode() {
        out.push_str(s);
    } else {
        out.push_str(&s.to_uppercase());
    }
}

/// `ctx.WriteKeyWord` with either `DefaultRestoreFlags` (`raw = false`) or `flags = 0` (`raw = true`).
// glue: WriteKeyWord under DefaultRestoreFlags or flags 0
fn keyword_ctx(out: &mut String, s: &str, raw: bool) {
    if raw {
        out.push_str(s);
    } else {
        keyword(out, s);
    }
}

// glue: separator-joined restore of an expression list (Go loops at each caller)
fn list(out: &mut String, items: &[Expr], sep: &str) -> R {
    list_ctx(out, items, sep, false)
}

// glue: separator-joined restore of an expression list (Go loops at each caller)
fn list_ctx(out: &mut String, items: &[Expr], sep: &str, raw: bool) -> R {
    for (i, e) in items.iter().enumerate() {
        if i != 0 {
            out.push_str(sep);
        }
        e.restore_ctx(out, raw)?;
    }
    Ok(())
}

// go-dup: second translation of strconv.FormatFloat (the canonical go: is in crates/base/src/gostd/strconv.rs); to dedupe
// go-std: strconv.FormatFloat L2 ('e' format, precision -1, 64-bit only)
fn go_float_e(f: f64) -> String {
    // strconv.FormatFloat(f, 'e', -1, 64): shortest repr, exponent with sign and >= 2 digits
    let s = format!("{f:e}");
    let (m, e) = s.split_once('e').unwrap();
    let (sign, digits) = if let Some(d) = e.strip_prefix('-') {
        ('-', d)
    } else {
        ('+', e)
    };
    format!("{m}e{sign}{digits:0>2}")
}

impl ValueExpr {
    /// test_driver `ValueExpr.Restore`; `without_charset` = `RestoreStringWithoutCharset`.
    // glue: ValueExpr restore entry point under DefaultRestoreFlags
    pub fn restore_with(&self, out: &mut String, without_charset: bool) -> R {
        self.restore_with_ctx(out, without_charset, false)
    }

    /// `ValueExpr.Restore` with `DefaultRestoreFlags` (`raw = false`) or `flags = 0` (`raw = true`).
    // go: pkg/parser/test_driver/test_driver.go ValueExpr.Restore L2 (flags as two bools; under flags 0 strings escape backslashes as parser_driver does)
    fn restore_with_ctx(&self, out: &mut String, without_charset: bool, raw: bool) -> R {
        match &self.datum {
            Datum::Null => out.push_str("NULL"),
            Datum::Bool(b) => out.push_str(if *b { "TRUE" } else { "FALSE" }),
            Datum::Int(i) => out.push_str(&i.to_string()),
            Datum::Uint(u) => out.push_str(&u.to_string()),
            Datum::Float(f) => out.push_str(&go_float_e(*f)),
            Datum::Decimal(d) => out.push_str(d),
            Datum::Str(s) => {
                if !self.charset.is_empty() && !without_charset {
                    out.push('_');
                    keyword_ctx(out, self.charset, raw);
                }
                if raw {
                    // Go ValueExpr.Restore (pkg/types/parser_driver/value_expr.go:113) escapes
                    // backslashes before calling ctx.WriteString; under flags=0 WriteString adds
                    // no quotes and no further escaping.
                    string_ctx(out, &s.replace('\\', "\\\\"), true);
                } else {
                    string(out, s);
                }
            }
            Datum::RawBytes(b) => {
                if !self.charset.is_empty() && !without_charset {
                    out.push('_');
                    keyword_ctx(out, self.charset, raw);
                    out.push(' ');
                }
                out.push_str("x'");
                for byte in b {
                    out.push_str(&format!("{byte:02x}"));
                }
                out.push('\'');
            }
            Datum::Hex(b) | Datum::Bit(b) => {
                if !self.charset.is_empty()
                    && self.charset != crate::charset::DEFAULT_CHARSET
                    && !without_charset
                    && self.charset != crate::charset::CHARSET_BIN
                {
                    out.push('_');
                    keyword(out, self.charset);
                    out.push(' ');
                }
                if matches!(self.datum, Datum::Hex(_)) {
                    // HexLiteral carries UnsignedFlag: x'%x'
                    out.push_str("x'");
                    for byte in b {
                        out.push_str(&format!("{byte:02x}"));
                    }
                    out.push('\'');
                } else {
                    // BinaryLiteral.ToBitLiteralString(true)
                    if b.is_empty() {
                        out.push_str("b''");
                    } else {
                        let bits: String = b.iter().map(|x| format!("{x:08b}")).collect();
                        let t = bits.trim_start_matches('0');
                        out.push_str("b'");
                        out.push_str(if t.is_empty() { "0" } else { t });
                        out.push('\'');
                    }
                }
            }
        }
        Ok(())
    }
}

impl TimeUnitType {
    /// `TimeUnitType.String()`.
    // go: TimeUnitType.String L1
    pub fn as_str(self) -> &'static str {
        use TimeUnitType::*;
        match self {
            Microsecond => "MICROSECOND",
            Second => "SECOND",
            Minute => "MINUTE",
            Hour => "HOUR",
            Day => "DAY",
            Week => "WEEK",
            Month => "MONTH",
            Quarter => "QUARTER",
            Year => "YEAR",
            SecondMicrosecond => "SECOND_MICROSECOND",
            MinuteMicrosecond => "MINUTE_MICROSECOND",
            MinuteSecond => "MINUTE_SECOND",
            HourMicrosecond => "HOUR_MICROSECOND",
            HourSecond => "HOUR_SECOND",
            HourMinute => "HOUR_MINUTE",
            DayMicrosecond => "DAY_MICROSECOND",
            DaySecond => "DAY_SECOND",
            DayMinute => "DAY_MINUTE",
            DayHour => "DAY_HOUR",
            YearMonth => "YEAR_MONTH",
            Invalid => "",
        }
    }
}

impl GetFormatSelectorType {
    /// `GetFormatSelectorType.String()`.
    // go: GetFormatSelectorType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            GetFormatSelectorType::Date => "DATE",
            GetFormatSelectorType::Time => "TIME",
            GetFormatSelectorType::Datetime => "DATETIME",
        }
    }
}

impl TrimDirectionType {
    /// `TrimDirectionType.String()`.
    // go: TrimDirectionType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            TrimDirectionType::Both | TrimDirectionType::BothDefault => "BOTH",
            TrimDirectionType::Leading => "LEADING",
            TrimDirectionType::Trailing => "TRAILING",
        }
    }
}

impl FieldType {
    /// `FieldType.RestoreAsCastType`.
    // glue: RestoreAsCastType entry point under DefaultRestoreFlags
    pub fn restore_as_cast_type(&self, out: &mut String, explicit_charset: bool) -> R {
        self.restore_as_cast_type_ctx(out, explicit_charset, false)
    }

    // go-dup: second translation of FieldType.RestoreAsCastType (the canonical go: is in crates/parser/src/types/field_type.rs); to dedupe; this copy serves the ast FieldType stand-in
    // go: pkg/parser/types/field_type.go FieldType.RestoreAsCastType L2 (ast FieldType stand-in; unported field types return Err)
    fn restore_as_cast_type_ctx(&self, out: &mut String, explicit_charset: bool, raw: bool) -> R {
        use crate::charset::{CHARSET_BIN, COLLATION_BIN, DEFAULT_CHARSET};
        use mysql_type::*;
        if let Some(kind) = self.unported {
            return Err(format!("unported field type {kind}"));
        }
        match self.tp {
            VAR_STRING | STRING => {
                let mut skip_write_binary = false;
                if self.charset == CHARSET_BIN && self.collate == COLLATION_BIN {
                    out.push_str("BINARY");
                    skip_write_binary = true;
                } else {
                    out.push_str("CHAR");
                }
                if self.flen != UNSPECIFIED_LENGTH {
                    out.push_str(&format!("({})", self.flen));
                }
                if explicit_charset {
                    if !skip_write_binary && self.flag & mysql_flag::BINARY != 0 {
                        out.push_str(" BINARY");
                    }
                    if self.charset != CHARSET_BIN && self.charset != DEFAULT_CHARSET {
                        out.push_str(" CHARSET ");
                        keyword_ctx(out, &self.charset, raw);
                    }
                }
            }
            DATE => out.push_str("DATE"),
            DATETIME => {
                out.push_str("DATETIME");
                if self.decimal > 0 {
                    out.push_str(&format!("({})", self.decimal));
                }
            }
            NEW_DECIMAL => {
                out.push_str("DECIMAL");
                if self.flen > 0 && self.decimal > 0 {
                    out.push_str(&format!("({}, {})", self.flen, self.decimal));
                } else if self.flen > 0 {
                    out.push_str(&format!("({})", self.flen));
                }
            }
            DURATION => {
                out.push_str("TIME");
                if self.decimal > 0 {
                    out.push_str(&format!("({})", self.decimal));
                }
            }
            LONGLONG => out.push_str(if self.flag & mysql_flag::UNSIGNED != 0 {
                "UNSIGNED"
            } else {
                "SIGNED"
            }),
            JSON => out.push_str("JSON"),
            DOUBLE => out.push_str("DOUBLE"),
            FLOAT => out.push_str("FLOAT"),
            YEAR => out.push_str("YEAR"),
            TIDB_VECTOR_FLOAT32 => out.push_str("VECTOR"),
            _ => {}
        }
        if self.array {
            out.push_str(" ARRAY");
        }
        Ok(())
    }
}

impl Expr {
    // glue: Expr restore entry point under DefaultRestoreFlags
    pub fn restore(&self, out: &mut String) -> R {
        self.restore_ctx(out, false)
    }

    /// Restore with Go's `format.NewRestoreCtx(0, ...)` (flags = 0: unquoted identifiers
    /// preserving original case, unquoted strings, keywords verbatim).
    // glue: Expr restore entry point under flags 0
    pub fn restore_raw(&self, out: &mut String) -> R {
        self.restore_ctx(out, true)
    }

    // go: BinaryOperationExpr.Restore L2 (inlined into the Expr dispatch; RestoreBracketAroundBinaryOperation not supported)
    // go: restoreBinaryOpWithSpacesAround L2 (inlined into the Expr dispatch)
    // go: UnaryOperationExpr.Restore L2 (inlined into the Expr dispatch)
    // go: FuncCastExpr.Restore L2 (inlined into the Expr dispatch)
    // go: WindowFuncExpr.Restore L2 (inlined into the Expr dispatch)
    // go: ParenthesesExpr.Restore L2 (inlined into the Expr dispatch)
    // go: PatternInExpr.Restore L2 (inlined into the Expr dispatch)
    // go: PatternLikeOrIlikeExpr.Restore L2 (inlined into the Expr dispatch)
    // go: PatternRegexpExpr.Restore L2 (inlined into the Expr dispatch)
    // go: BetweenExpr.Restore L2 (inlined into the Expr dispatch)
    // go: IsNullExpr.Restore L2 (inlined into the Expr dispatch)
    // go: IsTruthExpr.Restore L2 (inlined into the Expr dispatch)
    // go: CaseExpr.Restore L2 (inlined into the Expr dispatch; WhenClause inlined)
    // go: WhenClause.Restore L2 (inlined into CaseExpr)
    // go: SubqueryExpr.Restore L2 (inlined into the Expr dispatch; the subquery always uses DefaultRestoreFlags)
    // go: ExistsSubqueryExpr.Restore L2 (inlined into the Expr dispatch)
    // go: CompareSubqueryExpr.Restore L2 (inlined into the Expr dispatch)
    // go: RowExpr.Restore L2 (inlined into the Expr dispatch)
    // go: SetCollationExpr.Restore L2 (inlined into the Expr dispatch)
    // go: DefaultExpr.Restore L2 (inlined into the Expr dispatch)
    // go: ValuesExpr.Restore L2 (inlined into the Expr dispatch)
    // go: MatchAgainst.Restore L2 (inlined into the Expr dispatch)
    // go: TableNameExpr.Restore L2 (inlined into the Expr dispatch)
    // go: TimeUnitExpr.Restore L2 (inlined into the Expr dispatch)
    // go: GetFormatSelectorExpr.Restore L2 (inlined into the Expr dispatch)
    // go: TrimDirectionExpr.Restore L2 (inlined into the Expr dispatch)
    // go: PositionExpr.Restore L2 (inlined into the Expr dispatch)
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        match self {
            Expr::Column(c) => c.restore_ctx(out, raw),
            Expr::Value(v) => v.restore_with_ctx(out, in_binding_restore_mode(), raw),
            Expr::ParamMarker(_) => {
                out.push('?');
                Ok(())
            }
            Expr::Binary(b) => {
                b.l.restore_ctx(out, raw)?;
                let (lit, kw) = b.op.literal();
                let space = kw || in_binding_restore_mode();
                if space {
                    out.push(' ');
                }
                out.push_str(lit);
                if space {
                    out.push(' ');
                }
                b.r.restore_ctx(out, raw)
            }
            Expr::Unary(u) => {
                if u.op == Op::Not {
                    keyword_ctx(out, "not ", raw);
                } else {
                    out.push_str(u.op.literal().0);
                }
                u.v.restore_ctx(out, raw)
            }
            Expr::FuncCall(f) => f.restore_ctx(out, raw),
            Expr::FuncCast(c) => {
                match c.function_type {
                    CastFunctionType::Cast => {
                        out.push_str("CAST(");
                        c.expr.restore_ctx(out, raw)?;
                        out.push_str(" AS ");
                        c.tp.restore_as_cast_type_ctx(out, c.explicit_char_set, raw)?;
                        out.push(')');
                    }
                    CastFunctionType::Convert => {
                        out.push_str("CONVERT(");
                        c.expr.restore_ctx(out, raw)?;
                        out.push_str(", ");
                        c.tp.restore_as_cast_type_ctx(out, c.explicit_char_set, raw)?;
                        out.push(')');
                    }
                    CastFunctionType::BinaryOperator => {
                        out.push_str("BINARY ");
                        c.expr.restore_ctx(out, raw)?;
                    }
                }
                Ok(())
            }
            Expr::Aggregate(a) => a.restore_ctx(out, raw),
            Expr::Window(w) => {
                keyword_ctx(out, &w.name, raw);
                out.push('(');
                for (i, a) in w.args.iter().enumerate() {
                    if i != 0 {
                        out.push_str(", ");
                    } else if w.distinct {
                        out.push_str("DISTINCT ");
                    }
                    a.restore_ctx(out, raw)?;
                }
                out.push(')');
                if w.from_last {
                    out.push_str(" FROM LAST");
                }
                if w.ignore_null {
                    out.push_str(" IGNORE NULLS");
                }
                out.push_str(" OVER ");
                w.spec.restore_ctx(out, raw)
            }
            Expr::Paren(e) => {
                out.push('(');
                e.restore_ctx(out, raw)?;
                out.push(')');
                Ok(())
            }
            Expr::PatternIn(p) => {
                p.expr.restore_ctx(out, raw)?;
                out.push_str(if p.not { " NOT IN " } else { " IN " });
                if let Some(sel) = &p.sel {
                    return sel.restore_ctx(out, raw);
                }
                out.push('(');
                list_ctx(out, &p.list, ",", raw)?;
                out.push(')');
                Ok(())
            }
            Expr::PatternLike(p) => {
                p.expr.restore_ctx(out, raw)?;
                out.push_str(match (p.is_like, p.not) {
                    (true, false) => " LIKE ",
                    (true, true) => " NOT LIKE ",
                    (false, false) => " ILIKE ",
                    (false, true) => " NOT ILIKE ",
                });
                p.pattern.restore_ctx(out, raw)?;
                // Go: `escape := string(n.Escape); if escape != "\\" { ... }` -- a byte
                // converted as a rune, so the byte 0 is written too.
                if p.escape != b'\\' {
                    out.push_str(" ESCAPE ");
                    string_ctx(out, &char::from(p.escape).to_string(), raw);
                }
                Ok(())
            }
            Expr::PatternRegexp(p) => {
                p.expr.restore_ctx(out, raw)?;
                out.push_str(if p.not { " NOT REGEXP " } else { " REGEXP " });
                p.pattern.restore_ctx(out, raw)
            }
            Expr::Between(b) => {
                b.expr.restore_ctx(out, raw)?;
                out.push_str(if b.not { " NOT BETWEEN " } else { " BETWEEN " });
                b.left.restore_ctx(out, raw)?;
                out.push_str(" AND ");
                b.right.restore_ctx(out, raw)
            }
            Expr::IsNull(n) => {
                n.expr.restore_ctx(out, raw)?;
                out.push_str(if n.not { " IS NOT NULL" } else { " IS NULL" });
                Ok(())
            }
            Expr::IsTruth(t) => {
                t.expr.restore_ctx(out, raw)?;
                out.push_str(if t.not { " IS NOT" } else { " IS" });
                out.push_str(if t.true_ > 0 { " TRUE" } else { " FALSE" });
                Ok(())
            }
            Expr::Case(c) => {
                out.push_str("CASE");
                if let Some(v) = &c.value {
                    out.push(' ');
                    v.restore_ctx(out, raw)?;
                }
                for w in &c.when_clauses {
                    out.push_str(" WHEN ");
                    w.expr.restore_ctx(out, raw)?;
                    out.push_str(" THEN ");
                    w.result.restore_ctx(out, raw)?;
                }
                if let Some(e) = &c.else_clause {
                    out.push_str(" ELSE ");
                    e.restore_ctx(out, raw)?;
                }
                out.push_str(" END");
                Ok(())
            }
            Expr::Subquery(s) => {
                out.push('(');
                // Note: subqueries use default restore even in raw mode (affects compareItems only).
                s.query.restore(out)?;
                out.push(')');
                Ok(())
            }
            Expr::Exists(e) => {
                out.push_str(if e.not { "NOT EXISTS " } else { "EXISTS " });
                e.sel.restore_ctx(out, raw)
            }
            Expr::CompareSubquery(c) => {
                c.l.restore_ctx(out, raw)?;
                let (lit, kw) = c.op.literal();
                if kw {
                    out.push(' ');
                }
                out.push_str(lit);
                if kw {
                    out.push(' ');
                }
                out.push_str(if c.all { "ALL " } else { "ANY " });
                c.r.restore_ctx(out, raw)
            }
            Expr::Variable(v) => v.restore_ctx(out, raw),
            Expr::Row(r) => {
                out.push_str("ROW(");
                list_ctx(out, &r.values, ",", raw)?;
                out.push(')');
                Ok(())
            }
            Expr::SetCollation(s) => {
                s.expr.restore_ctx(out, raw)?;
                out.push_str(" COLLATE ");
                out.push_str(&s.collate);
                Ok(())
            }
            Expr::Default(d) => {
                out.push_str("DEFAULT");
                if let Some(n) = &d.name {
                    out.push('(');
                    n.restore_ctx(out, raw)?;
                    out.push(')');
                }
                Ok(())
            }
            Expr::Values(c) => {
                out.push_str("VALUES(");
                c.restore_ctx(out, raw)?;
                out.push(')');
                Ok(())
            }
            Expr::MatchAgainst(m) => {
                use fulltext_modifier::*;
                out.push_str("MATCH (");
                for (i, c) in m.column_names.iter().enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    c.restore_ctx(out, raw)?;
                }
                out.push_str(") AGAINST (");
                m.against.restore_ctx(out, raw)?;
                if is_boolean_mode(m.modifier) {
                    out.push_str(" IN BOOLEAN MODE");
                    if with_query_expansion(m.modifier) {
                        return Err("BOOLEAN MODE doesn't support QUERY EXPANSION".into());
                    }
                } else if with_query_expansion(m.modifier) {
                    out.push_str(" WITH QUERY EXPANSION");
                }
                out.push(')');
                Ok(())
            }
            Expr::TableName(t) => t.restore(out),
            Expr::TimeUnit(u) => {
                out.push_str(u.as_str());
                Ok(())
            }
            Expr::GetFormatSelector(s) => {
                out.push_str(s.as_str());
                Ok(())
            }
            Expr::TrimDirection(d) => {
                out.push_str(d.as_str());
                Ok(())
            }
            Expr::Position(n) => {
                out.push_str(&n.n.to_string());
                Ok(())
            }
            Expr::Unported(n) => Err(format!("unported expr {}", n.kind)),
        }
    }
}

impl FuncCallExpr {
    // go: FuncCallExpr.Restore L2 (customRestore inlined; a missing argument returns Err where Go panics)
    // go: FuncCallExpr.customRestore L2 (inlined at the top of FuncCallExpr.Restore)
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        let l = self.fn_name.l();
        // customRestore
        let special = match l.as_str() {
            DATE_LITERAL => Some("DATE "),
            TIME_LITERAL => Some("TIME "),
            TIMESTAMP_LITERAL => Some("TIMESTAMP "),
            _ => None,
        };
        if let Some(lit) = special {
            out.push_str(lit);
            return self
                .args
                .first()
                .ok_or("literal without argument")?
                .restore_ctx(out, raw);
        }
        if l == JSON_MEMBER_OF {
            if self.args.len() != 2 {
                return Err(
                    "Incorrect parameter count in the call to native function 'json_memberof'"
                        .into(),
                );
            }
            self.args[0].restore_ctx(out, raw)?;
            out.push_str(" MEMBER OF (");
            self.args[1].restore_ctx(out, raw)?;
            out.push(')');
            return Ok(());
        }

        if !self.schema.o.is_empty() {
            name_ctx(out, &self.schema.o, raw);
            out.push('.');
        }
        if self.tp == FuncCallExprType::Generic {
            name_ctx(out, &self.fn_name.o, raw);
        } else {
            keyword_ctx(out, &self.fn_name.o, raw);
        }
        out.push('(');
        let arg = |i: usize| {
            self.args
                .get(i)
                .ok_or_else(|| format!("{l}: missing argument {i}"))
        };
        match l.as_str() {
            "convert" => {
                arg(0)?.restore_ctx(out, raw)?;
                out.push_str(" USING ");
                arg(1)?.restore_ctx(out, raw)?;
            }
            crate::ast::funcs::AddDate
            | crate::ast::funcs::SubDate
            | crate::ast::funcs::DateAdd
            | crate::ast::funcs::DateSub => {
                arg(0)?.restore_ctx(out, raw)?;
                out.push_str(", INTERVAL ");
                arg(1)?.restore_ctx(out, raw)?;
                out.push(' ');
                arg(2)?.restore_ctx(out, raw)?;
            }
            "extract" => {
                arg(0)?.restore_ctx(out, raw)?;
                out.push_str(" FROM ");
                arg(1)?.restore_ctx(out, raw)?;
            }
            "position" => {
                arg(0)?.restore_ctx(out, raw)?;
                out.push_str(" IN ");
                arg(1)?.restore_ctx(out, raw)?;
            }
            "trim" => {
                let n = self.args.len();
                if n == 3 {
                    arg(2)?.restore_ctx(out, raw)?;
                    out.push(' ');
                }
                if n >= 2 {
                    let is_nil_value =
                        matches!(&self.args[1], Expr::Value(v) if v.datum == Datum::Null);
                    if !is_nil_value {
                        self.args[1].restore_ctx(out, raw)?;
                        out.push(' ');
                    }
                    out.push_str("FROM ");
                }
                if (1..=3).contains(&n) {
                    arg(0)?.restore_ctx(out, raw)?;
                }
            }
            WEIGHT_STRING => {
                arg(0)?.restore_ctx(out, raw)?;
                if self.args.len() == 3 {
                    out.push_str(" AS ");
                    match &self.args[1] {
                        Expr::Value(v) => match &v.datum {
                            Datum::Str(s) => keyword_ctx(out, s, raw),
                            Datum::RawBytes(b) => {
                                keyword_ctx(out, &crate::go_utf8_replace_per_byte(b), raw)
                            }
                            _ => return Err("weight_string: non-string type".into()),
                        },
                        _ => return Err("weight_string: non-value type".into()),
                    }
                    out.push('(');
                    self.args[2].restore_ctx(out, raw)?;
                    out.push(')');
                }
            }
            _ => list_ctx(out, &self.args, ", ", raw)?,
        }
        out.push(')');
        Ok(())
    }
}

impl AggregateFuncExpr {
    // go: AggregateFuncExpr.Restore L2 (the GROUP_CONCAT separator value is written without its charset introducer)
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        keyword_ctx(out, &self.f, raw);
        out.push('(');
        if self.distinct {
            out.push_str("DISTINCT ");
        }
        if self.f.eq_ignore_ascii_case(AGG_FUNC_GROUP_CONCAT) {
            let (sep, args) = self
                .args
                .split_last()
                .ok_or("group_concat without separator")?;
            list_ctx(out, args, ", ", raw)?;
            if let Some(o) = &self.order {
                out.push(' ');
                o.restore_ctx(out, raw)?;
            }
            out.push_str(" SEPARATOR ");
            // The separator is restored with RestoreStringWithoutCharset.
            match sep {
                Expr::Value(v) => v.restore_with_ctx(out, true, raw)?,
                other => other.restore_ctx(out, raw)?,
            }
        } else {
            list_ctx(out, &self.args, ", ", raw)?;
        }
        out.push(')');
        Ok(())
    }
}

impl ColumnName {
    // glue: ColumnName restore entry point under DefaultRestoreFlags
    pub fn restore(&self, out: &mut String) -> R {
        self.restore_ctx(out, false)
    }

    // go: ColumnNameExpr.Restore L2 (inlined: Expr::Column calls ColumnName directly)
    // go: ColumnName.Restore L2 (CTE names are tracked only during a binding restore; HasWithoutTableNameFlag, set only by DDL restores, is not ported)
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        if !self.schema.o.is_empty()
            && !binding_without_schema_name()
            && !binding_is_cte_name(&self.table.l())
        {
            name_ctx(out, &self.schema.o, raw);
            out.push('.');
        }
        if !self.table.o.is_empty() {
            name_ctx(out, &self.table.o, raw);
            out.push('.');
        }
        name_ctx(out, &self.name.o, raw);
        Ok(())
    }
}

impl Stmt {
    /// `util/parser.RestoreWithDefaultDB`: restores this statement with `default_db`
    /// qualifying unqualified non-CTE table names, without string charset prefixes, with
    /// spaces around binary operators, and skipping unported optimizer hints (which
    /// `NormalizeDigestForBinding` strips).
    // go: pkg/util/parser/ast.go RestoreWithDefaultDB L2 (no SimpleCases shortcut, which only applies to INSERT; returns the restore error instead of logging it and returning "")
    pub fn restore_with_default_db(&self, default_db: &str) -> Result<String, String> {
        let _guard = BindRestoreGuard::enter(default_db, false);
        let mut out = String::new();
        self.restore(&mut out)?;
        Ok(out)
    }

    /// `util/parser.RestoreWithoutDB`: restores this statement without schema names on
    /// table/column references, without string charset prefixes, with spaces around binary
    /// operators, and skipping unported optimizer hints.
    // go: pkg/util/parser/ast.go RestoreWithoutDB L2 (returns the restore error instead of logging it and returning "")
    pub fn restore_without_db(&self) -> Result<String, String> {
        let _guard = BindRestoreGuard::enter("", true);
        let mut out = String::new();
        self.restore(&mut out)?;
        Ok(out)
    }

    // go: CommitStmt.Restore L2 (inlined into the statement dispatch)
    // go: RollbackStmt.Restore L2 (inlined into the statement dispatch)
    // go: UseStmt.Restore L2 (inlined into the statement dispatch)
    pub fn restore(&self, out: &mut String) -> R {
        match self {
            Stmt::Select(s) => s.restore(out),
            Stmt::SetOpr(s) => s.restore(out),
            Stmt::Begin(b) => b.restore(out),
            Stmt::Commit(c) => {
                out.push_str("COMMIT");
                c.completion_type.restore(out);
                Ok(())
            }
            Stmt::Rollback(r) => {
                out.push_str("ROLLBACK");
                if !r.savepoint_name.is_empty() {
                    out.push_str(" TO ");
                    out.push_str(&r.savepoint_name);
                }
                r.completion_type.restore(out);
                Ok(())
            }
            Stmt::Use(u) => {
                out.push_str("USE ");
                name(out, &u.db_name);
                Ok(())
            }
            Stmt::Set(s) => s.restore(out),
            Stmt::SetSessionStates(s) => s.restore(out),
            Stmt::SetResourceGroup(s) => s.restore(out),
            Stmt::DropQueryWatch(s) => s.restore(out),
            Stmt::SetRole(s) => s.restore(out),
            Stmt::Show(s) => s.restore(out),
            Stmt::Prepare(p) => p.restore(out),
            Stmt::Execute(e) => e.restore(out),
            Stmt::Deallocate(d) => d.restore(out),
            Stmt::Kill(k) => k.restore(out),
            Stmt::Explain(e) => e.restore(out),
            Stmt::ExplainFor(e) => e.restore(out),
            Stmt::Do(d) => d.restore(out),
            Stmt::CreateIndex(c) => c.restore(out),
            Stmt::DropIndex(d) => d.restore(out),
            Stmt::Admin(a) => a.restore(out),
            Stmt::CreateBinding(c) => c.restore(out),
            Stmt::DropBinding(d) => d.restore(out),
            Stmt::SetBinding(s) => s.restore(out),
            Stmt::Trace(t) => t.restore(out),
            Stmt::Unported(n) => Err(format!("unported stmt {}", n.kind)),
        }
    }
}

impl ShowSlow {
    // go: ShowSlow.Restore L1
    fn restore(&self, out: &mut String) -> R {
        match self.tp {
            ShowSlowType::ShowSlowRecent => out.push_str("RECENT "),
            ShowSlowType::ShowSlowTop => {
                out.push_str("TOP ");
                match self.kind {
                    ShowSlowKind::ShowSlowKindDefault => {}
                    ShowSlowKind::ShowSlowKindInternal => out.push_str("INTERNAL "),
                    ShowSlowKind::ShowSlowKindAll => out.push_str("ALL "),
                }
            }
        }
        use std::fmt::Write as _;
        let _ = write!(out, "{}", self.count);
        Ok(())
    }
}

impl AdminStmt {
    // go: AdminStmt.Restore L2 (read-only ADMIN SHOW variants)
    fn restore(&self, out: &mut String) -> R {
        out.push_str("ADMIN ");
        match self.tp {
            AdminStmtType::AdminShowDDL => out.push_str("SHOW DDL"),
            AdminStmtType::AdminShowDDLJobs => {
                out.push_str("SHOW DDL JOBS");
                if self.job_number != 0 {
                    use std::fmt::Write as _;
                    let _ = write!(out, " {}", self.job_number);
                }
                if let Some(w) = &self.where_ {
                    out.push_str(" WHERE ");
                    w.restore(out)?;
                }
            }
            AdminStmtType::AdminShowDDLJobQueries => {
                out.push_str("SHOW DDL JOB QUERIES ");
                for (i, id) in self.job_ids.iter().enumerate() {
                    if i != 0 {
                        out.push_str(", ");
                    }
                    use std::fmt::Write as _;
                    let _ = write!(out, "{id}");
                }
            }
            AdminStmtType::AdminShowDDLJobQueriesWithRange => {
                use std::fmt::Write as _;
                let _ = write!(
                    out,
                    "SHOW DDL JOB QUERIES LIMIT {}, {}",
                    self.limit_simple.offset, self.limit_simple.count
                );
            }
            AdminStmtType::AdminShowSlow => {
                out.push_str("SHOW SLOW ");
                if let Some(ss) = &self.show_slow {
                    ss.restore(out)?;
                }
            }
            AdminStmtType::AdminShowBDRRole => out.push_str("SHOW BDR ROLE"),
            AdminStmtType::AdminFlushBindings => out.push_str("FLUSH BINDINGS"),
            AdminStmtType::AdminCaptureBindings => out.push_str("CAPTURE BINDINGS"),
            AdminStmtType::AdminEvolveBindings => out.push_str("EVOLVE BINDINGS"),
            AdminStmtType::AdminReloadBindings => out.push_str("RELOAD BINDINGS"),
            AdminStmtType::AdminReloadExprPushdownBlacklist => {
                out.push_str("RELOAD EXPR_PUSHDOWN_BLACKLIST")
            }
            AdminStmtType::AdminReloadOptRuleBlacklist => out.push_str("RELOAD OPT_RULE_BLACKLIST"),
        }
        Ok(())
    }
}

impl StringOrUserVar {
    // go: pkg/parser/ast/misc.go StringOrUserVar.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if !self.string_lit.is_empty() {
            string(out, &self.string_lit);
        }
        if let Some(uv) = &self.user_var {
            uv.restore_ctx(out, false)?;
        }
        Ok(())
    }
}

impl CreateBindingStmt {
    // go: pkg/parser/ast/misc.go CreateBindingStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("CREATE ");
        if self.global_scope {
            out.push_str("GLOBAL ");
        } else {
            out.push_str("SESSION ");
        }
        if let Some(origin) = self.effective_origin() {
            out.push_str("BINDING FOR ");
            origin.restore(out)?;
            out.push_str(" USING ");
            if let Some(hinted) = &self.hinted_node {
                hinted.restore(out)?;
            }
        } else {
            out.push_str("BINDING FROM HISTORY USING PLAN DIGEST ");
            for (i, v) in self.plan_digests.iter().enumerate() {
                if i != 0 {
                    out.push_str(", ");
                }
                v.restore(out)?;
            }
        }
        Ok(())
    }
}

impl DropBindingStmt {
    // go: pkg/parser/ast/misc.go DropBindingStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("DROP ");
        if self.global_scope {
            out.push_str("GLOBAL ");
        } else {
            out.push_str("SESSION ");
        }
        out.push_str("BINDING FOR ");
        if let Some(origin) = &self.origin_node {
            origin.restore(out)?;
            if let Some(hinted) = &self.hinted_node {
                out.push_str(" USING ");
                hinted.restore(out)?;
            }
        } else {
            out.push_str("SQL DIGEST ");
            for (i, v) in self.sql_digests.iter().enumerate() {
                if i != 0 {
                    out.push_str(", ");
                }
                v.restore(out)?;
            }
        }
        Ok(())
    }
}

impl SetBindingStmt {
    // go: pkg/parser/ast/misc.go SetBindingStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("SET BINDING ");
        match self.binding_status_type {
            BindingStatusType::Enabled => out.push_str("ENABLED "),
            BindingStatusType::Disabled => out.push_str("DISABLED "),
        }
        out.push_str("FOR ");
        if let Some(origin) = &self.origin_node {
            origin.restore(out)?;
            if let Some(hinted) = &self.hinted_node {
                out.push_str(" USING ");
                hinted.restore(out)?;
            }
        } else {
            out.push_str("SQL DIGEST ");
            string(out, &self.sql_digest);
        }
        Ok(())
    }
}

impl ExplainStmt {
    // go: ExplainStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if let Stmt::Show(show_stmt) = &self.stmt {
            out.push_str("DESC ");
            if let Some(table) = &show_stmt.table {
                table.restore(out)?;
            }
            if let Some(col) = &show_stmt.column {
                out.push(' ');
                col.restore(out)?;
            }
            return Ok(());
        }
        out.push_str("EXPLAIN ");
        if self.analyze {
            out.push_str("ANALYZE ");
        }
        if !self.analyze || self.format.to_lowercase() != "row" {
            out.push_str("FORMAT = ");
            string(out, &self.format);
            out.push(' ');
        }
        self.stmt.restore(out)
    }
}

impl ExplainForStmt {
    // go: ExplainForStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("EXPLAIN FORMAT = ");
        string(out, &self.format);
        out.push_str(" FOR CONNECTION ");
        out.push_str(&self.connection_id.to_string());
        Ok(())
    }
}

impl DoStmt {
    // go: DoStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("DO ");
        for (i, expr) in self.exprs.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            expr.restore(out)?;
        }
        Ok(())
    }
}

impl TraceStmt {
    // go: TraceStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("TRACE ");
        if self.trace_plan {
            out.push_str("PLAN ");
            if !self.trace_plan_target.is_empty() {
                out.push_str("TARGET = ");
                string(out, &self.trace_plan_target);
                out.push(' ');
            }
        } else if self.format != "row" {
            out.push_str("FORMAT = ");
            string(out, &self.format);
            out.push(' ');
        }
        self.stmt.restore(out)
    }
}

impl KillStmt {
    // go: KillStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("KILL");
        if self.tidb_extension {
            out.push_str(" TIDB");
        }
        if self.query {
            out.push_str(" QUERY");
        }
        if let Some(expr) = &self.expr {
            out.push(' ');
            expr.restore(out)?;
        } else {
            use std::fmt::Write;
            let _ = write!(out, " {}", self.connection_id);
        }
        Ok(())
    }
}

impl SetSessionStatesStmt {
    // go: SetSessionStatesStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("SET SESSION_STATES ");
        string(out, &self.session_states);
        Ok(())
    }
}

impl SetResourceGroupStmt {
    // go: SetResourceGroupStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("SET RESOURCE GROUP ");
        name(out, &self.name.o);
        Ok(())
    }
}

impl SetStmt {
    // go: pkg/parser/ast/misc.go SetStmt.Restore L1
    pub fn restore(&self, out: &mut String) -> R {
        out.push_str("SET ");
        for (i, v) in self.variables.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            v.restore(out)?;
        }
        Ok(())
    }

    /// `ast.SetStmt.SecureText` (`pkg/parser/ast/misc.go:1142-1147`): restores the `SET`
    /// statement with sensitive values (e.g. `tidb_cloud_storage_uri`) redacted via
    /// [`crate::ast_misc::redact_url`].
    // go: pkg/parser/ast/misc.go SetStmt.SecureText L1
    pub fn secure_text(&self) -> String {
        let mut out = String::new();
        let _ = self.restore(&mut out);
        out
    }
}

impl DropQueryWatchStmt {
    // go: pkg/parser/ast/misc.go DropQueryWatchStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        use std::fmt::Write;
        let _ = write!(out, "QUERY WATCH REMOVE {}", self.int_value);
        Ok(())
    }
}

impl SetRoleStmt {
    // go: SetRoleStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("SET ROLE");
        match self.set_role_opt {
            SetRoleStmtType::Default => out.push_str(" DEFAULT"),
            SetRoleStmtType::None => out.push_str(" NONE"),
            SetRoleStmtType::All => out.push_str(" ALL"),
            SetRoleStmtType::AllExcept => out.push_str(" ALL EXCEPT"),
            SetRoleStmtType::Regular => {}
        }
        for (i, role) in self.role_list.iter().enumerate() {
            out.push(' ');
            role.restore(out);
            if i + 1 != self.role_list.len() {
                out.push(',');
            }
        }
        Ok(())
    }
}

impl IndexPartSpecification {
    // go: IndexPartSpecification.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if let Some(expr) = &self.expr {
            out.push('(');
            expr.restore(out)?;
            out.push(')');
            if self.desc {
                out.push_str(" DESC");
            }
            return Ok(());
        }
        if let Some(col) = &self.column {
            col.restore(out)?;
        }
        if self.length > 0 {
            use std::fmt::Write;
            let _ = write!(out, "({})", self.length);
        }
        if self.desc {
            out.push_str(" DESC");
        }
        Ok(())
    }
}

impl IndexOption {
    // go: IndexOption.IsEmpty L1
    fn is_empty(&self) -> bool {
        self.primary_key_tp == PrimaryKeyTypeDefault
            && self.key_block_size == 0
            && self.tp == IndexTypeInvalid
            && self.parser_name.o.is_empty()
            && self.comment.is_empty()
            && !self.global
            && self.visibility == IndexVisibility::Default
            && self.condition.is_none()
    }

    // go: IndexOption.Restore L1
    fn restore(&self, out: &mut String) -> R {
        use std::fmt::Write;
        let mut has_prev = false;
        if self.primary_key_tp != PrimaryKeyTypeDefault {
            out.push_str(self.primary_key_tp.to_string());
            has_prev = true;
        }
        if self.key_block_size > 0 {
            if has_prev {
                out.push(' ');
            }
            let _ = write!(out, "KEY_BLOCK_SIZE={}", self.key_block_size);
            has_prev = true;
        }
        if self.tp != IndexTypeInvalid {
            if has_prev {
                out.push(' ');
            }
            let _ = write!(out, "USING {}", self.tp.to_string());
            has_prev = true;
        }
        if !self.parser_name.o.is_empty() {
            if has_prev {
                out.push(' ');
            }
            out.push_str("WITH PARSER ");
            name(out, &self.parser_name.o);
            has_prev = true;
        }
        if !self.comment.is_empty() {
            if has_prev {
                out.push(' ');
            }
            out.push_str("COMMENT ");
            string(out, &self.comment);
            has_prev = true;
        }
        if self.visibility != IndexVisibility::Default {
            if has_prev {
                out.push(' ');
            }
            out.push_str(match self.visibility {
                IndexVisibility::Visible => "VISIBLE",
                IndexVisibility::Invisible => "INVISIBLE",
                IndexVisibility::Default => "",
            });
            has_prev = true;
        }
        if self.global {
            if has_prev {
                out.push(' ');
            }
            out.push_str("GLOBAL");
            has_prev = true;
        }
        if let Some(cond) = &self.condition {
            if has_prev {
                out.push(' ');
            }
            out.push_str("WHERE ");
            cond.restore(out)?;
        }
        Ok(())
    }
}

impl CreateIndexStmt {
    // go: CreateIndexStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("CREATE ");
        match self.key_type {
            IndexKeyType::Unique => out.push_str("UNIQUE "),
            IndexKeyType::Spatial => out.push_str("SPATIAL "),
            IndexKeyType::FullText => out.push_str("FULLTEXT "),
            IndexKeyType::Vector => out.push_str("VECTOR "),
            IndexKeyType::None => {}
        }
        out.push_str("INDEX ");
        if self.if_not_exists {
            out.push_str("IF NOT EXISTS ");
        }
        name(out, &self.index_name);
        out.push_str(" ON ");
        self.table.restore(out)?;
        out.push_str(" (");
        for (i, part) in self.index_part_specifications.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            part.restore(out)?;
        }
        out.push(')');
        if let Some(opt) = &self.index_option
            && !opt.is_empty()
        {
            out.push(' ');
            opt.restore(out)?;
        }
        if let Some(lock_alg) = &self.lock_alg {
            out.push(' ');
            lock_alg.restore(out);
        }
        Ok(())
    }
}

impl DropIndexStmt {
    // go: DropIndexStmt.Restore L2 (IF EXISTS is written plainly: the TiDB special comment applies only under RestoreTiDBSpecialComment, which this restore does not take)
    fn restore(&self, out: &mut String) -> R {
        out.push_str("DROP INDEX ");
        if self.if_exists {
            out.push_str("IF EXISTS ");
        }
        name(out, &self.index_name);
        out.push_str(" ON ");
        self.table.restore(out)?;
        if let Some(lock_alg) = &self.lock_alg {
            out.push(' ');
            lock_alg.restore(out);
        }
        Ok(())
    }
}

impl IndexLockAndAlgorithm {
    // go: IndexLockAndAlgorithm.Restore L1
    fn restore(&self, out: &mut String) {
        let mut has_prev_option = false;
        if self.algorithm_tp != AlgorithmType::Default {
            out.push_str("ALGORITHM");
            out.push_str(" = ");
            keyword(out, self.algorithm_tp.as_str());
            has_prev_option = true;
        }

        if self.lock_tp != LockType::Default {
            if has_prev_option {
                out.push(' ');
            }
            out.push_str("LOCK");
            out.push_str(" = ");
            keyword(out, self.lock_tp.as_str());
        }
    }
}

impl LockType {
    /// `LockType.String()`. Go's zero value (`""`) has no Rust value.
    // go: LockType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            LockType::None => "NONE",
            LockType::Default => "DEFAULT",
            LockType::Shared => "SHARED",
            LockType::Exclusive => "EXCLUSIVE",
        }
    }
}

impl AlgorithmType {
    /// `AlgorithmType.String()`. Go's `default` branch (an out-of-range value) has no Rust
    /// value.
    // go: AlgorithmType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            AlgorithmType::Default => "DEFAULT",
            AlgorithmType::Copy => "COPY",
            AlgorithmType::Inplace => "INPLACE",
            AlgorithmType::Instant => "INSTANT",
        }
    }
}

impl VariableExpr {
    // go: VariableExpr.Restore L1
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        if self.is_system {
            out.push_str("@@");
            if self.explicit_scope {
                out.push_str(if self.is_global { "GLOBAL" } else { "SESSION" });
                out.push('.');
            }
        } else {
            out.push('@');
        }
        name_ctx(out, &self.name, raw);
        if let Some(val) = &self.value {
            out.push_str(":=");
            val.restore_ctx(out, raw)?;
        }
        Ok(())
    }
}

impl PrepareStmt {
    // go: PrepareStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("PREPARE ");
        name(out, &self.name);
        out.push_str(" FROM ");
        if !self.sql_text.is_empty() {
            string(out, &self.sql_text);
            return Ok(());
        }
        if let Some(sql_var) = &self.sql_var {
            sql_var
                .restore_ctx(out, false)
                .map_err(|e| format!("An error occurred while restore PrepareStmt.SQLVar: {e}"))?;
            return Ok(());
        }
        Err("An error occurred while restore PrepareStmt".to_owned())
    }
}

impl DeallocateStmt {
    // go: DeallocateStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("DEALLOCATE PREPARE ");
        name(out, &self.name);
        Ok(())
    }
}

impl ExecuteStmt {
    // go: ExecuteStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("EXECUTE ");
        name(out, &self.name);
        if !self.using_vars.is_empty() {
            out.push_str(" USING ");
            for (i, val) in self.using_vars.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                val.restore(out).map_err(|e| {
                    format!("An error occurred while restore ExecuteStmt.UsingVars index {i}: {e}")
                })?;
            }
        }
        Ok(())
    }
}

impl BeginStmt {
    // go: BeginStmt.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if self.mode.is_empty() {
            if self.read_only {
                out.push_str("START TRANSACTION READ ONLY");
                if let Some(a) = &self.as_of {
                    out.push(' ');
                    return a.restore(out);
                }
            } else if self.causal_consistency_only {
                out.push_str("START TRANSACTION WITH CAUSAL CONSISTENCY ONLY");
            } else {
                out.push_str("START TRANSACTION");
            }
        } else {
            out.push_str("BEGIN ");
            keyword(out, self.mode);
        }
        Ok(())
    }
}

impl CompletionType {
    // go: CompletionType.Restore L1
    fn restore(self, out: &mut String) {
        match self {
            CompletionType::Default => {}
            CompletionType::Chain => out.push_str(" AND CHAIN"),
            CompletionType::Release => out.push_str(" RELEASE"),
        }
    }
}

impl AsOfClause {
    // go: AsOfClause.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("AS OF TIMESTAMP ");
        self.ts_expr.restore(out)
    }
}

/// `embeddingAPIKeySysVars`: values restored as `'******'`.
const EMBEDDING_API_KEY_SYS_VARS: &[&str] = &[
    "tidb_exp_embed_jina_ai_api_key",
    "tidb_exp_embed_openai_api_key",
    "tidb_exp_embed_cohere_api_key",
    "tidb_exp_embed_huggingface_api_key",
    "tidb_exp_embed_nvidia_nim_api_key",
    "tidb_exp_embed_gemini_api_key",
];

impl VariableAssignment {
    // go: VariableAssignment.Restore L2 (masks embedding API key variables, which v8.5.8 does not; redacts TiDBCloudStorageURI in every letter case, R118; a TiDBCloudStorageURI value that is not a ValueExpr, or whose bytes are not UTF-8, returns Err where Go panics or writes the bytes)
    fn restore(&self, out: &mut String) -> R {
        if let Some(kind) = self.unported {
            return Err(format!("unported variable assignment {kind}"));
        }
        if self.is_system {
            out.push_str("@@");
            out.push_str(if self.is_global { "GLOBAL" } else { "SESSION" });
            out.push('.');
        } else if self.name != SET_NAMES && self.name != SET_CHARSET {
            out.push('@');
        }
        if self.name == SET_NAMES {
            out.push_str("NAMES ");
        } else if self.name == SET_CHARSET {
            out.push_str("CHARSET ");
        } else {
            name(out, &self.name);
            out.push('=');
        }
        let lower = self.name.to_lowercase();
        if self.is_system && EMBEDDING_API_KEY_SYS_VARS.contains(&lower.as_str()) {
            string(out, "******");
        } else if self.name.eq_ignore_ascii_case(TIDB_CLOUD_STORAGE_URI) {
            // Variable names are case-insensitive. Go compares the name as written, so another
            // spelling shows the credentials (ruling R118).
            // need to redact the url for safety when `show processlist;`
            let value = match &self.value {
                Expr::Value(v) => value_expr_get_string(v)?,
                // A ParamMarkerExpr is a ValueExpr whose datum the parser leaves null.
                Expr::ParamMarker(_) => String::new(),
                // Go: n.Value.(ValueExpr) panics.
                _ => return Err("the value of tidb_cloud_storage_uri is not a ValueExpr".into()),
            };
            out.push_str(&crate::ast_misc::redact_url(&value));
        } else {
            self.value.restore(out)?;
        }
        if let Some(ev) = &self.extend_value {
            out.push_str(" COLLATE ");
            ev.restore_with(out, false)?;
        }
        Ok(())
    }
}

/// `ValueExpr.GetString()` (the test driver's `Datum.GetString`, `string(d.b)`): the bytes of a
/// string, hex or bit literal; the other kinds keep no bytes and give `""`. The restore text is
/// a Rust `String`, so bytes that are not UTF-8 return `Err`.
// glue: Datum.GetString over the parser's literal Datum (the canonical Datum.GetString is in crates/types/src/datum.rs)
fn value_expr_get_string(v: &ValueExpr) -> Result<String, String> {
    match &v.datum {
        Datum::Str(s) => Ok(s.clone()),
        Datum::RawBytes(b) | Datum::Hex(b) | Datum::Bit(b) => String::from_utf8(b.clone())
            .map_err(|_| "restore of a non-UTF-8 string value".to_owned()),
        Datum::Null
        | Datum::Bool(_)
        | Datum::Int(_)
        | Datum::Uint(_)
        | Datum::Float(_)
        | Datum::Decimal(_) => Ok(String::new()),
    }
}

impl ShowStmt {
    // go: ShowStmt.Restore L2 (unported SHOW kinds return Err)
    fn restore(&self, out: &mut String) -> R {
        use ShowStmtType as T;
        if let Some(kind) = self.unported {
            return Err(format!("unported show {kind}"));
        }
        let table = |out: &mut String| -> R {
            self.table
                .as_ref()
                .ok_or("SHOW without table")?
                .restore(out)
        };
        let db_name_opt = |out: &mut String| {
            if !self.db_name.is_empty() {
                out.push_str(" IN ");
                name(out, &self.db_name);
            }
        };
        let like_or_where = |out: &mut String| -> R {
            if let Some(p) = &self.pattern {
                out.push_str(" LIKE ");
                p.restore(out)
            } else if let Some(w) = &self.where_ {
                out.push_str(" WHERE ");
                w.restore(out)
            } else {
                Ok(())
            }
        };
        let full = |out: &mut String| {
            if self.full {
                out.push_str("FULL ");
            }
        };
        let global_scope = |out: &mut String| {
            out.push_str(if self.global_scope {
                "GLOBAL "
            } else {
                "SESSION "
            });
        };
        out.push_str("SHOW ");
        match self.tp {
            T::BinlogStatus => out.push_str("BINARY LOG STATUS"),
            T::CreateTable => {
                out.push_str("CREATE TABLE ");
                table(out)?;
            }
            T::CreateProcedure => {
                out.push_str("CREATE PROCEDURE ");
                self.procedure
                    .as_ref()
                    .ok_or("SHOW without procedure")?
                    .restore(out)?;
            }
            T::CreateView => {
                out.push_str("CREATE VIEW ");
                table(out)?;
            }
            T::CreateDatabase => {
                out.push_str("CREATE DATABASE ");
                if self.if_not_exists {
                    out.push_str("IF NOT EXISTS ");
                }
                name(out, &self.db_name);
            }
            T::CreateSequence => {
                out.push_str("CREATE SEQUENCE ");
                table(out)?;
            }
            T::CreatePlacementPolicy => {
                out.push_str("CREATE PLACEMENT POLICY ");
                name(out, &self.db_name);
            }
            T::CreateResourceGroup => {
                out.push_str("CREATE RESOURCE GROUP ");
                name(out, &self.resource_group_name);
            }
            T::CreateUser => {
                out.push_str("CREATE USER ");
                self.user
                    .as_ref()
                    .ok_or("SHOW CREATE USER without user")?
                    .restore(out);
            }
            T::Grants => {
                out.push_str("GRANTS");
                if let Some(u) = &self.user {
                    out.push_str(" FOR ");
                    u.restore(out);
                }
                if !self.roles.is_empty() {
                    out.push_str(" USING ");
                    for (i, r) in self.roles.iter().enumerate() {
                        r.restore(out);
                        if i + 1 != self.roles.len() {
                            out.push_str(", ");
                        }
                    }
                }
            }
            T::MasterStatus => out.push_str("MASTER STATUS"),
            T::ProcessList => {
                full(out);
                out.push_str("PROCESSLIST");
            }
            T::StatsExtended
            | T::StatsMeta
            | T::StatsLocked
            | T::StatsHistograms
            | T::StatsTopN
            | T::StatsBuckets
            | T::StatsHealthy
            | T::HistogramsInFlight
            | T::ColumnStatsUsage => {
                out.push_str(match self.tp {
                    T::StatsExtended => "STATS_EXTENDED",
                    T::StatsMeta => "STATS_META",
                    T::StatsLocked => "STATS_LOCKED",
                    T::StatsHistograms => "STATS_HISTOGRAMS",
                    T::StatsTopN => "STATS_TOPN",
                    T::StatsBuckets => "STATS_BUCKETS",
                    T::StatsHealthy => "STATS_HEALTHY",
                    T::HistogramsInFlight => "HISTOGRAMS_IN_FLIGHT",
                    _ => "COLUMN_STATS_USAGE",
                });
                like_or_where(out)?;
            }
            T::Profiles => out.push_str("PROFILES"),
            T::Profile => {
                out.push_str("PROFILE");
                for (i, &tp) in self.show_profile_types.iter().enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    out.push(' ');
                    match tp {
                        PROFILE_TYPE_CPU => out.push_str("CPU"),
                        PROFILE_TYPE_MEMORY => out.push_str("MEMORY"),
                        PROFILE_TYPE_BLOCK_IO => out.push_str("BLOCK IO"),
                        PROFILE_TYPE_CONTEXT_SWITCH => out.push_str("CONTEXT SWITCHES"),
                        PROFILE_TYPE_IPC => out.push_str("IPC"),
                        PROFILE_TYPE_PAGE_FAULTS => out.push_str("PAGE FAULTS"),
                        PROFILE_TYPE_SOURCE => out.push_str("SOURCE"),
                        PROFILE_TYPE_SWAPS => out.push_str("SWAPS"),
                        PROFILE_TYPE_ALL => out.push_str("ALL"),
                        _ => {}
                    }
                }
                if let Some(arg) = self.show_profile_args {
                    out.push_str(" FOR QUERY ");
                    out.push_str(&arg.to_string());
                }
                if let Some(l) = &self.show_profile_limit {
                    out.push(' ');
                    l.restore(out)?;
                }
            }
            T::Privileges => out.push_str("PRIVILEGES"),
            T::Builtins => out.push_str("BUILTINS"),
            T::ImportJobs => {
                if let Some(id) = self.import_job_id {
                    out.push_str("IMPORT JOB ");
                    out.push_str(&id.to_string());
                } else {
                    out.push_str("IMPORT JOBS");
                    like_or_where(out)?;
                }
            }
            T::DistributionJobs => {
                if let Some(id) = self.distribution_job_id {
                    out.push_str("DISTRIBUTION JOB ");
                    out.push_str(&id.to_string());
                } else {
                    out.push_str("DISTRIBUTION JOBS");
                    like_or_where(out)?;
                }
            }
            // ShowTargetFilterable
            _ => {
                match self.tp {
                    T::Engines => out.push_str("ENGINES"),
                    T::Config => out.push_str("CONFIG"),
                    T::Databases => out.push_str("DATABASES"),
                    T::Charset => out.push_str("CHARSET"),
                    T::Tables => {
                        full(out);
                        out.push_str("TABLES");
                        db_name_opt(out);
                    }
                    T::OpenTables => {
                        out.push_str("OPEN TABLES");
                        db_name_opt(out);
                    }
                    T::TableStatus => {
                        out.push_str("TABLE STATUS");
                        db_name_opt(out);
                    }
                    T::Index => {
                        out.push_str("INDEX IN ");
                        table(out)?;
                    }
                    T::Columns => {
                        if self.extended {
                            out.push_str("EXTENDED ");
                        }
                        full(out);
                        out.push_str("COLUMNS");
                        if let Some(t) = &self.table {
                            out.push_str(" IN ");
                            t.restore(out)?;
                        }
                        db_name_opt(out);
                    }
                    T::Warnings => out.push_str("WARNINGS"),
                    T::Errors => out.push_str("ERRORS"),
                    T::Variables => {
                        global_scope(out);
                        out.push_str("VARIABLES");
                    }
                    T::Status => {
                        global_scope(out);
                        out.push_str("STATUS");
                    }
                    T::Collation => out.push_str("COLLATION"),
                    T::Triggers => {
                        out.push_str("TRIGGERS");
                        db_name_opt(out);
                    }
                    T::ProcedureStatus => out.push_str("PROCEDURE STATUS"),
                    T::FunctionStatus => out.push_str("FUNCTION STATUS"),
                    T::Events => {
                        out.push_str("EVENTS");
                        db_name_opt(out);
                    }
                    T::Plugins => out.push_str("PLUGINS"),
                    T::Bindings => {
                        global_scope(out);
                        out.push_str("BINDINGS");
                    }
                    T::BindingCacheStatus => out.push_str("BINDING_CACHE STATUS"),
                    T::AnalyzeStatus => out.push_str("ANALYZE STATUS"),
                    T::Distributions => {
                        out.push_str("TABLE ");
                        table(out)?;
                        out.push_str(" DISTRIBUTIONS");
                        return like_or_where(out);
                    }
                    T::Regions => {
                        out.push_str("TABLE ");
                        table(out)?;
                        if !self.index_name.o.is_empty() {
                            out.push_str(" INDEX ");
                            name(out, &self.index_name.o);
                        }
                        out.push_str(" REGIONS");
                        return like_or_where(out);
                    }
                    T::TableNextRowId => {
                        out.push_str("TABLE ");
                        table(out)?;
                        out.push_str(" NEXT_ROW_ID");
                        return Ok(());
                    }
                    T::Backups => out.push_str("BACKUPS"),
                    T::Restores => out.push_str("RESTORES"),
                    T::Placement => out.push_str("PLACEMENT"),
                    T::PlacementForDatabase => {
                        out.push_str("PLACEMENT FOR DATABASE ");
                        name(out, &self.db_name);
                        return Ok(());
                    }
                    T::PlacementForTable => {
                        out.push_str("PLACEMENT FOR TABLE ");
                        table(out)?;
                        return Ok(());
                    }
                    T::PlacementForPartition => {
                        out.push_str("PLACEMENT FOR TABLE ");
                        table(out)?;
                        out.push_str(" PARTITION ");
                        name(out, &self.partition.o);
                        return Ok(());
                    }
                    T::PlacementLabels => out.push_str("PLACEMENT LABELS"),
                    T::Affinity => out.push_str("AFFINITY"),
                    T::DistributionJobs => {
                        if let Some(id) = self.distribution_job_id {
                            out.push_str("DISTRIBUTION JOB ");
                            out.push_str(&id.to_string());
                            return Ok(());
                        }
                        out.push_str("DISTRIBUTION JOBS");
                    }
                    T::SessionStates => out.push_str("SESSION_STATES"),
                    T::ReplicaStatus => out.push_str("REPLICA STATUS"),
                    _ => return Err("Unknown ShowStmt type".into()),
                }
                like_or_where(out)?;
            }
        }
        Ok(())
    }
}

impl SelectStmt {
    // go: SelectStmt.Restore L2 (split into restore_body, restore_select_core and SelectLockInfo::restore; one CTE scope guard)
    pub fn restore(&self, out: &mut String) -> R {
        let _cte_scope = CteScopeGuard::save();
        if self.with_before_braces {
            self.with
                .as_ref()
                .ok_or("WithBeforeBraces without With")?
                .restore(out)?;
        }
        if self.is_in_braces {
            out.push('(');
        }
        if !self.with_before_braces
            && let Some(w) = &self.with
        {
            w.restore(out)?;
        }
        self.restore_body(out)?;
        if self.is_in_braces {
            out.push(')');
        }
        Ok(())
    }

    // go-part: SelectStmt.Restore
    // go: SelectStmtKind.String L2 (inlined per statement kind)
    fn restore_body(&self, out: &mut String) -> R {
        match self.kind {
            SelectStmtKind::Select => self.restore_select_core(out)?,
            SelectStmtKind::Table => {
                out.push_str("TABLE ");
                self.from
                    .as_ref()
                    .ok_or("TABLE without table")?
                    .table_refs
                    .restore(out)?;
            }
            SelectStmtKind::Values => {
                out.push_str("VALUES ");
                for (i, row) in self.lists.iter().enumerate() {
                    if i != 0 {
                        out.push_str(", ");
                    }
                    out.push_str("ROW(");
                    list(out, &row.values, ",")?;
                    out.push(')');
                }
            }
        }
        if let Some(ob) = &self.order_by {
            out.push(' ');
            ob.restore(out)?;
        }
        if let Some(l) = &self.limit {
            out.push(' ');
            l.restore(out)?;
        }
        if let Some(l) = &self.lock_info {
            l.restore(out)?;
        }
        if let Some(into) = &self.select_into_opt {
            out.push(' ');
            into.restore(out)?;
        }
        Ok(())
    }

    /// The `SelectStmtKindSelect` branch of `SelectStmt.Restore`.
    // go-part: SelectStmt.Restore
    // go: TableRefsClause.Restore L2 (inlined into the SELECT branch)
    // go: GroupByClause.Restore L2 (inlined into the SELECT branch)
    // go: HavingClause.Restore L2 (inlined into the SELECT branch)
    fn restore_select_core(&self, out: &mut String) -> R {
        out.push_str("SELECT ");
        let o = &self.select_stmt_opts;
        match o.priority {
            1 => out.push_str("LOW_PRIORITY "),
            2 => out.push_str("HIGH_PRIORITY "),
            3 => out.push_str("DELAYED "),
            _ => {}
        }
        if o.sql_small_result {
            out.push_str("SQL_SMALL_RESULT ");
        }
        if o.sql_big_result {
            out.push_str("SQL_BIG_RESULT ");
        }
        if o.sql_buffer_result {
            out.push_str("SQL_BUFFER_RESULT ");
        }
        if !o.sql_cache {
            out.push_str("SQL_NO_CACHE ");
        }
        if o.calc_found_rows {
            out.push_str("SQL_CALC_FOUND_ROWS ");
        }
        let hints = if !self.table_hints.is_empty() {
            &self.table_hints
        } else {
            &o.table_hints
        };
        if !hints.is_empty() {
            out.push_str("/*+ ");
            let binding_mode = in_binding_restore_mode();
            let without_schema = binding_without_schema_name();
            for (i, h) in hints.iter().enumerate() {
                if i != 0 {
                    out.push(' ');
                }
                if binding_mode {
                    h.restore_for_binding(out, without_schema);
                } else {
                    h.restore(out);
                }
            }
            out.push_str("*/ ");
        }
        if self.distinct {
            out.push_str("DISTINCT ");
        } else if o.explicit_all {
            out.push_str("ALL ");
        }
        if o.straight_join {
            out.push_str("STRAIGHT_JOIN ");
        }
        for (i, f) in self.fields.fields.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            f.restore(out)?;
        }
        if let Some(from) = &self.from {
            out.push_str(" FROM ");
            from.table_refs.restore(out)?;
        }
        if self.from.is_none() && self.where_.is_some() {
            out.push_str(" FROM DUAL");
        }
        if let Some(w) = &self.where_ {
            out.push_str(" WHERE ");
            w.restore(out)?;
        }
        if let Some(g) = &self.group_by {
            out.push_str(" GROUP BY ");
            for (i, it) in g.items.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                it.restore(out)?;
            }
            if g.rollup {
                out.push_str(" WITH ROLLUP");
            }
        }
        if let Some(h) = &self.having {
            out.push_str(" HAVING ");
            h.expr.restore(out)?;
        }
        if !self.window_specs.is_empty() {
            out.push_str(" WINDOW ");
            for (i, w) in self.window_specs.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                w.restore(out)?;
            }
        }
        Ok(())
    }
}

impl Limit {
    // go: Limit.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("LIMIT ");
        if let Some(off) = &self.offset {
            off.restore(out)?;
            out.push(',');
        }
        self.count.restore(out)
    }
}

impl SetOprType {
    /// `SetOprType.String()`.
    // go: pkg/parser/ast/dml.go SetOprType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            SetOprType::Union => "UNION",
            SetOprType::UnionAll => "UNION ALL",
            SetOprType::Except => "EXCEPT",
            SetOprType::ExceptAll => "EXCEPT ALL",
            SetOprType::Intersect => "INTERSECT",
            SetOprType::IntersectAll => "INTERSECT ALL",
        }
    }
}

/// `ctx.WriteKeyWord(" " + AfterSetOperator.String() + " ")` (Go would panic on a nil operator).
// go-part: SetOprSelectList.Restore
fn set_operator(out: &mut String, op: Option<SetOprType>) -> R {
    let op = op.ok_or("set operation operand without operator")?;
    out.push(' ');
    out.push_str(op.as_str());
    out.push(' ');
    Ok(())
}

impl SetOprSelectList {
    // go: SetOprSelectList.Restore L2 (no CTE scope guard around its WITH clause; unported operands return Err)
    fn restore(&self, out: &mut String) -> R {
        if let Some(w) = &self.with {
            w.restore(out)?;
        }
        for (i, node) in self.selects.iter().enumerate() {
            match node {
                SetOprNode::Select(s) => {
                    if i != 0 {
                        set_operator(out, s.after_set_operator)?;
                    }
                    s.restore(out)?;
                }
                SetOprNode::List(l) => {
                    if i != 0 {
                        set_operator(out, l.after_set_operator)?;
                    }
                    out.push('(');
                    l.restore(out)?;
                    out.push(')');
                }
                SetOprNode::Unported(n) => return Err(format!("unported set operand {}", n.kind)),
            }
        }
        if let Some(o) = &self.order_by {
            out.push(' ');
            o.restore(out)?;
        }
        if let Some(l) = &self.limit {
            out.push(' ');
            l.restore(out)?;
        }
        Ok(())
    }
}

impl SetOprStmt {
    // go: SetOprStmt.Restore L1
    pub fn restore(&self, out: &mut String) -> R {
        let _cte_scope = CteScopeGuard::save();
        if let Some(w) = &self.with {
            w.restore(out)?;
        }
        if self.is_in_braces {
            out.push('(');
        }
        self.select_list.restore(out)?;
        if let Some(o) = &self.order_by {
            out.push(' ');
            o.restore(out)?;
        }
        if let Some(l) = &self.limit {
            out.push(' ');
            l.restore(out)?;
        }
        if self.is_in_braces {
            out.push(')');
        }
        Ok(())
    }
}

impl WithClause {
    /// Restores this `WITH` clause under `RestoreWithDefaultDB` semantics (used by `D13.2` S6
    /// `GenerateBindingSQL` to locate the end of a CTE prefix before injecting `/*+ planHint*/`).
    // glue: WithClause.Restore with DefaultDB for GenerateBindingSQL
    pub fn restore_with_default_db(&self, default_db: &str) -> Result<String, String> {
        let _guard = BindRestoreGuard::enter(default_db, false);
        let mut out = String::new();
        self.restore(&mut out)?;
        Ok(out)
    }

    // go: WithClause.Restore L2 (a WITH clause built by an unported action returns Err)
    // go: CommonTableExpression.Restore L2 (inlined into WithClause.Restore; unported WITH clauses return Err)
    fn restore(&self, out: &mut String) -> R {
        if let Some(kind) = self.unported {
            return Err(format!("unported with clause {kind}"));
        }
        out.push_str("WITH ");
        if self.is_recursive {
            out.push_str("RECURSIVE ");
        }
        for (i, cte) in self.ctes.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            name(out, &cte.name.o);
            if !cte.col_name_list.is_empty() {
                out.push_str(" (");
                for (j, c) in cte.col_name_list.iter().enumerate() {
                    if j != 0 {
                        out.push_str(", ");
                    }
                    name(out, &c.o);
                }
                out.push(')');
            }
            out.push_str(" AS ");
            if self.is_recursive {
                binding_push_cte_name(cte.name.l());
            }
            cte.query.restore(out)?;
            if !self.is_recursive {
                binding_push_cte_name(cte.name.l());
            }
        }
        out.push(' ');
        Ok(())
    }
}

/// Restore a decomposed `WindowSpec` (name, only_alias, ref, partition_by, order_by, frame)
/// using Go's `format.NewRestoreCtx(0, ...)` (flags = 0).
// glue: flags-0 restore of a WindowSpec passed as its fields
pub fn restore_window_spec_raw(
    spec_name: &str,
    only_alias: bool,
    ref_name: &str,
    partition_by: Option<&PartitionByClause>,
    order_by: Option<&OrderByClause>,
    frame: Option<&FrameClause>,
    out: &mut String,
) -> R {
    restore_window_spec_parts(
        spec_name,
        only_alias,
        ref_name,
        partition_by,
        order_by,
        frame,
        out,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
// go: WindowSpec.Restore L2 (the spec's fields are arguments so a decomposed spec can be restored; PartitionByClause and FrameClause inlined)
// go: PartitionByClause.Restore L2 (inlined into WindowSpec.Restore)
// go: FrameClause.Restore L2 (inlined into WindowSpec.Restore)
fn restore_window_spec_parts(
    spec_name: &str,
    only_alias: bool,
    ref_name: &str,
    partition_by: Option<&PartitionByClause>,
    order_by: Option<&OrderByClause>,
    frame: Option<&FrameClause>,
    out: &mut String,
    raw: bool,
) -> R {
    if !spec_name.is_empty() {
        name_ctx(out, spec_name, raw);
        if only_alias {
            return Ok(());
        }
        out.push_str(" AS ");
    }
    out.push('(');
    let mut sep = "";
    if !ref_name.is_empty() {
        name_ctx(out, ref_name, raw);
        sep = " ";
    }
    if let Some(pb) = partition_by {
        out.push_str(sep);
        out.push_str("PARTITION BY ");
        for (i, it) in pb.items.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            it.restore_ctx(out, raw)?;
        }
        sep = " ";
    }
    if let Some(ob) = order_by {
        out.push_str(sep);
        ob.restore_ctx(out, raw)?;
        sep = " ";
    }
    if let Some(f) = frame {
        out.push_str(sep);
        match f.tp {
            FrameType::Rows => out.push_str("ROWS"),
            FrameType::Ranges => out.push_str("RANGE"),
            FrameType::Groups => return Err("Unsupported window function frame type".into()),
        }
        out.push_str(" BETWEEN ");
        f.extent.start.restore_ctx(out, raw)?;
        out.push_str(" AND ");
        f.extent.end.restore_ctx(out, raw)?;
    }
    out.push(')');
    Ok(())
}

impl WindowSpec {
    // glue: WindowSpec restore entry point under DefaultRestoreFlags
    fn restore(&self, out: &mut String) -> R {
        self.restore_ctx(out, false)
    }

    /// Restore with Go's `format.NewRestoreCtx(0, ...)` (flags = 0).
    // glue: WindowSpec restore entry point under flags 0
    pub fn restore_raw(&self, out: &mut String) -> R {
        self.restore_ctx(out, true)
    }

    // go-part: WindowSpec.Restore
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        if let Some(kind) = self.unported {
            return Err(format!("unported window spec {kind}"));
        }
        restore_window_spec_parts(
            &self.name.o,
            self.only_alias,
            &self.ref_.o,
            self.partition_by.as_deref(),
            self.order_by.as_deref(),
            self.frame.as_deref(),
            out,
            raw,
        )
    }
}

impl FrameBound {
    // go: FrameBound.Restore L1
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        if self.unbounded {
            out.push_str("UNBOUNDED");
        }
        match self.tp {
            BoundType::CurrentRow => out.push_str("CURRENT ROW"),
            BoundType::Preceding | BoundType::Following => {
                if self.unit != TimeUnitType::Invalid {
                    out.push_str("INTERVAL ");
                }
                if let Some(e) = &self.expr {
                    e.restore_ctx(out, raw)?;
                }
                if self.unit != TimeUnitType::Invalid {
                    out.push(' ');
                    out.push_str(self.unit.as_str());
                }
                out.push_str(if self.tp == BoundType::Preceding {
                    " PRECEDING"
                } else {
                    " FOLLOWING"
                });
            }
        }
        Ok(())
    }
}

impl OrderByClause {
    // glue: OrderByClause restore entry point under DefaultRestoreFlags
    fn restore(&self, out: &mut String) -> R {
        self.restore_ctx(out, false)
    }

    // go: OrderByClause.Restore L1
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        out.push_str("ORDER BY ");
        for (i, it) in self.items.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            it.restore_ctx(out, raw)?;
        }
        Ok(())
    }
}

impl SelectField {
    // go: SelectField.Restore L1
    // go: WildCardField.Restore L2 (inlined into SelectField.Restore)
    fn restore(&self, out: &mut String) -> R {
        if let Some(w) = &self.wild_card {
            if !w.schema.o.is_empty() {
                name(out, &w.schema.o);
                out.push('.');
            }
            if !w.table.o.is_empty() {
                name(out, &w.table.o);
                out.push('.');
            }
            out.push('*');
        }
        if let Some(e) = &self.expr {
            e.restore(out)?;
        }
        if !self.as_name.o.is_empty() {
            out.push_str(" AS ");
            name(out, &self.as_name.o);
        }
        Ok(())
    }
}

impl ByItem {
    // glue: ByItem restore entry point under DefaultRestoreFlags
    fn restore(&self, out: &mut String) -> R {
        self.restore_ctx(out, false)
    }

    // go: ByItem.Restore L1
    fn restore_ctx(&self, out: &mut String, raw: bool) -> R {
        self.expr.restore_ctx(out, raw)?;
        if self.desc {
            out.push_str(" DESC");
        }
        Ok(())
    }
}

impl ResultSetNode {
    // glue: dispatch over the ast.ResultSetNode Restore implementations
    fn restore(&self, out: &mut String) -> R {
        match self {
            ResultSetNode::TableName(t) => t.restore(out),
            ResultSetNode::TableSource(t) => t.restore(out),
            ResultSetNode::Join(j) => j.restore(out),
            ResultSetNode::Select(s) => s.restore(out),
            ResultSetNode::SetOpr(s) => s.restore(out),
            ResultSetNode::Unported(n) => Err(format!("unported resultset {}", n.kind)),
        }
    }
}

impl TableSource {
    // go: TableSource.Restore L2 (one arm per source kind; the TableName branch is TableName::restore_with_alias; the derived-table arm writes LATERAL and the column alias list)
    fn restore(&self, out: &mut String) -> R {
        // Validate AST invariants before emitting any SQL.
        let derived_table = matches!(
            self.source,
            ResultSetNode::Select(_) | ResultSetNode::SetOpr(_)
        );
        if self.lateral && !derived_table {
            return Err("LATERAL cannot be applied to a table name, only to derived tables".into());
        }
        if !self.column_names.is_empty() && !derived_table {
            return Err("column alias list cannot be applied to a table name".into());
        }
        if !self.column_names.is_empty() && self.as_name.o.is_empty() {
            return Err("column list provided without alias for derived table".into());
        }
        // Output LATERAL keyword if this is a LATERAL derived table
        if self.lateral {
            out.push_str("LATERAL ");
        }
        match &self.source {
            ResultSetNode::TableName(tn) => tn.restore_with_alias(out, &self.as_name),
            ResultSetNode::TableSource(_) => Err("nested table source".into()),
            ResultSetNode::Join(j) => {
                j.restore(out)?;
                if !self.as_name.o.is_empty() {
                    out.push_str(" AS ");
                    name(out, &self.as_name.o);
                }
                Ok(())
            }
            ResultSetNode::Select(_) | ResultSetNode::SetOpr(_) => {
                out.push('(');
                self.source.restore(out)?;
                out.push(')');
                if !self.as_name.o.is_empty() {
                    out.push_str(" AS ");
                    name(out, &self.as_name.o);
                    if !self.column_names.is_empty() {
                        out.push('(');
                        for (i, col) in self.column_names.iter().enumerate() {
                            if i > 0 {
                                out.push_str(", ");
                            }
                            name(out, &col.o);
                        }
                        out.push(')');
                    }
                }
                Ok(())
            }
            ResultSetNode::Unported(_) => self.source.restore(out),
        }
    }
}

impl TableName {
    // go: TableName.restoreName L2 (no IsAlias check; DefaultDB and CTE names come from the binding restore state)
    fn restore_name(&self, out: &mut String) {
        if !binding_without_schema_name() {
            if !self.schema.o.is_empty() {
                name(out, &self.schema.o);
                out.push('.');
            } else if let Some(db) = binding_default_db_for_table(&self.name.l()) {
                name(out, &db);
                out.push('.');
            }
        }
        name(out, &self.name.o);
    }

    // go: TableName.restorePartitions L1
    fn restore_partitions(&self, out: &mut String) {
        if !self.partition_names.is_empty() {
            out.push_str(" PARTITION(");
            for (i, p) in self.partition_names.iter().enumerate() {
                if i != 0 {
                    out.push_str(", ");
                }
                name(out, &p.o);
            }
            out.push(')');
        }
    }

    // go: TableName.restoreIndexHints L1
    fn restore_index_hints(&self, out: &mut String) -> R {
        for h in &self.index_hints {
            out.push(' ');
            h.restore(out)?;
        }
        Ok(())
    }

    /// `TableName.Restore`.
    // go: TableName.Restore L1
    pub fn restore(&self, out: &mut String) -> R {
        self.restore_name(out);
        self.restore_partitions(out);
        self.restore_index_hints(out)?;
        if let Some(a) = &self.as_of {
            out.push(' ');
            a.restore(out)?;
        }
        if let Some(ts) = &self.table_sample {
            out.push(' ');
            ts.restore(out)?;
        }
        Ok(())
    }

    /// The `*TableName` branch of `TableSource.Restore`.
    // go-part: TableSource.Restore
    pub fn restore_with_alias(&self, out: &mut String, as_name: &CIStr) -> R {
        self.restore_name(out);
        self.restore_partitions(out);
        if !as_name.o.is_empty() {
            out.push_str(" AS ");
            name(out, &as_name.o);
        }
        if let Some(a) = &self.as_of {
            out.push(' ');
            a.restore(out)?;
        }
        self.restore_index_hints(out)?;
        if let Some(ts) = &self.table_sample {
            out.push(' ');
            ts.restore(out)?;
        }
        Ok(())
    }
}

impl TableSample {
    // go: TableSample.Restore L1
    fn restore(&self, out: &mut String) -> R {
        out.push_str("TABLESAMPLE ");
        match self.sample_method {
            SampleMethodType::Bernoulli => out.push_str("BERNOULLI "),
            SampleMethodType::System => out.push_str("SYSTEM "),
            SampleMethodType::TiDBRegion => out.push_str("REGION "),
            SampleMethodType::None => {}
        }
        out.push('(');
        if let Some(e) = &self.expr {
            e.restore(out)?;
        }
        match self.sample_clause_unit {
            SampleClauseUnitType::Default => {}
            SampleClauseUnitType::Percent => out.push_str(" PERCENT"),
            SampleClauseUnitType::Row => out.push_str(" ROWS"),
        }
        out.push(')');
        if let Some(seed) = &self.repeatable_seed {
            out.push_str(" REPEATABLE");
            out.push('(');
            seed.restore(out)?;
            out.push(')');
        }
        Ok(())
    }
}

impl IndexHint {
    /// Restores an `IndexHint` using `DefaultRestoreFlags` (Go `IndexHint.Restore`).
    // go: IndexHint.Restore L2 (an index hint built by an unported action returns Err)
    pub fn restore(&self, out: &mut String) -> R {
        if let Some(kind) = self.unported {
            return Err(format!("unported index hint {kind}"));
        }
        out.push_str(match self.hint_type {
            IndexHintType::Use => "USE INDEX",
            IndexHintType::Ignore => "IGNORE INDEX",
            IndexHintType::Force => "FORCE INDEX",
            IndexHintType::OrderIndex => "ORDER INDEX",
            IndexHintType::NoOrderIndex => "NO ORDER INDEX",
        });
        out.push_str(match self.hint_scope {
            IndexHintScope::ForScan => "",
            IndexHintScope::ForJoin => " FOR JOIN",
            IndexHintScope::ForOrderBy => " FOR ORDER BY",
            IndexHintScope::ForGroupBy => " FOR GROUP BY",
        });
        out.push_str(" (");
        for (i, n) in self.index_names.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            name(out, &n.o);
        }
        out.push(')');
        Ok(())
    }
}

impl SelectLockInfo {
    /// The `LockInfo` part of `SelectStmt.Restore` (leading space included).
    // go-part: SelectStmt.Restore
    // go: restoreTables L2 (a closure inside the LockInfo restore)
    fn restore(&self, out: &mut String) -> R {
        use SelectLockType as L;
        if let Some(kind) = self.unported {
            return Err(format!("unported lock {kind}"));
        }
        out.push(' ');
        let of_tables = |out: &mut String| -> R {
            if !self.tables.is_empty() {
                out.push_str(" OF ");
                for (i, t) in self.tables.iter().enumerate() {
                    if i != 0 {
                        out.push_str(", ");
                    }
                    t.restore(out)?;
                }
            }
            Ok(())
        };
        match self.lock_type {
            L::None => {}
            L::ForUpdateNoWait | L::ForShareNoWait => {
                keyword(
                    out,
                    if self.lock_type == L::ForUpdateNoWait {
                        "for update"
                    } else {
                        "for share"
                    },
                );
                of_tables(out)?;
                keyword(out, " nowait");
            }
            L::ForUpdateWaitN => {
                keyword(out, "for update");
                of_tables(out)?;
                keyword(out, " wait");
                out.push_str(&format!(" {}", self.wait_sec));
            }
            L::ForUpdateSkipLocked | L::ForShareSkipLocked => {
                keyword(
                    out,
                    if self.lock_type == L::ForUpdateSkipLocked {
                        "for update"
                    } else {
                        "for share"
                    },
                );
                of_tables(out)?;
                keyword(out, " skip locked");
            }
            // Go: the `default` branch.
            L::ForUpdate | L::ForShare => {
                keyword(out, self.lock_type.as_str());
                of_tables(out)?;
            }
        }
        Ok(())
    }
}

impl SelectLockType {
    /// `SelectLockType.String()`. Go's fallback for an out-of-range value has no Rust value.
    // go: SelectLockType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            SelectLockType::None => "none",
            SelectLockType::ForUpdate => "for update",
            SelectLockType::ForShare => "for share",
            SelectLockType::ForUpdateNoWait => "for update nowait",
            SelectLockType::ForUpdateWaitN => "for update wait",
            SelectLockType::ForShareNoWait => "for share nowait",
            SelectLockType::ForUpdateSkipLocked => "for update skip locked",
            SelectLockType::ForShareSkipLocked => "for share skip locked",
        }
    }
}

impl FieldsClause {
    // go: FieldsClause.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if self.terminated.is_none()
            && self.enclosed.is_none()
            && self.escaped.is_none()
            && self.defined_null_by.is_none()
        {
            return Ok(());
        }

        out.push_str(" FIELDS");
        if let Some(terminated) = &self.terminated {
            out.push_str(" TERMINATED BY ");
            string_bytes(out, terminated)?;
        }
        if let Some(enclosed) = &self.enclosed {
            if self.opt_enclosed {
                out.push_str(" OPTIONALLY");
            }
            out.push_str(" ENCLOSED BY ");
            string_bytes(out, enclosed)?;
        }
        if let Some(escaped) = &self.escaped {
            out.push_str(" ESCAPED BY ");
            string_bytes(out, escaped)?;
        }
        if let Some(defined_null_by) = &self.defined_null_by {
            out.push_str(" DEFINED NULL BY ");
            string_bytes(out, defined_null_by)?;
            if self.null_value_opt_enclosed {
                out.push_str(" OPTIONALLY ENCLOSED");
            }
        }
        Ok(())
    }
}

impl LinesClause {
    // go: LinesClause.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if self.starting.is_none() && self.terminated.is_none() {
            return Ok(());
        }
        out.push_str(" LINES");
        if let Some(starting) = &self.starting {
            out.push_str(" STARTING BY ");
            string_bytes(out, starting)?;
        }
        if let Some(terminated) = &self.terminated {
            out.push_str(" TERMINATED BY ");
            string_bytes(out, terminated)?;
        }
        Ok(())
    }
}

impl SelectIntoOption {
    // go: SelectIntoOption.Restore L1
    fn restore(&self, out: &mut String) -> R {
        if self.tp != SelectIntoType::Outfile {
            // only support SELECT/TABLE/VALUES ... INTO OUTFILE statement now
            return Err("Unsupported SelectionInto type".into());
        }

        out.push_str("INTO OUTFILE ");
        string(out, &self.file_name);
        if let Some(fields_info) = &self.fields_info {
            fields_info.restore(out)?;
        }
        if let Some(lines_info) = &self.lines_info {
            lines_info.restore(out)?;
        }
        Ok(())
    }
}

impl Join {
    // go: Join.Restore L1
    // go: OnCondition.Restore L2 (inlined into Join.Restore)
    fn restore(&self, out: &mut String) -> R {
        let left = self.left.as_ref().ok_or("join without left")?;
        let left_is_join = matches!(left, ResultSetNode::Join(_));
        let mut use_comma_join = false;
        if let ResultSetNode::Join(lj) = left
            && lj.right.is_none()
            && let Some(ResultSetNode::TableSource(ts)) = &lj.left
            && matches!(
                ts.source,
                ResultSetNode::Select(_) | ResultSetNode::SetOpr(_)
            )
        {
            use_comma_join = true;
        }
        if left_is_join && !use_comma_join {
            out.push('(');
        }
        left.restore(out)?;
        if left_is_join && !use_comma_join {
            out.push(')');
        }
        let Some(right) = &self.right else {
            return Ok(());
        };
        if self.natural_join {
            out.push_str(" NATURAL");
        }
        match self.tp {
            JoinType::LeftJoin => out.push_str(" LEFT"),
            JoinType::RightJoin => out.push_str(" RIGHT"),
            JoinType::CrossJoin => {}
        }
        if self.straight_join {
            out.push_str(" STRAIGHT_JOIN ");
        } else if use_comma_join {
            out.push_str(", ");
        } else {
            out.push_str(" JOIN ");
        }
        let right_is_join = matches!(right, ResultSetNode::Join(_));
        if right_is_join {
            out.push('(');
        }
        right.restore(out)?;
        if right_is_join {
            out.push(')');
        }
        if let Some(on) = &self.on {
            out.push_str(" ON ");
            on.expr.restore(out)?;
        }
        if !self.using.is_empty() {
            out.push_str(" USING (");
            for (i, c) in self.using.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                c.restore(out)?;
            }
            out.push(')');
        }
        Ok(())
    }
}

/// Single-pass read-only parameterization and SQL restore for the non-prepared plan cache
/// (`specs/D13.1-plancache/non-prepared-spec.md` §2.3.1), combining Go's `paramReplacer`
/// (`pkg/planner/core/plan_cache_param.go:57-83`) and `Restore` under
/// `RestoreForNonPrepPlanCache | RestoreStringWithoutCharset | RestoreStringSingleQuotes | RestoreNameBackQuotes`
/// (`plan_cache_param.go:44`).
///
/// - Preserves verbatim `SelectField.text` byte slices from `raw_sql` (aligned with Go
///   `dml.go:1355`), preserving raw non-UTF-8 (`latin1` / `gbk`) bytes cleanly.
/// - Qualifies unqualified `TableName` with `default_db` when non-empty (Go's `Preprocess`
///   mutates `TableName.Schema` in place; Rust's `Preprocessor` is read-only).
/// - Skips parameterizing `SelectField`, `GroupByClause`, `OrderByClause`, `Limit`, and the
///   2nd+ arguments of `date_format` / `str_to_date` / `time_format` / `from_unixtime`.
/// - Preserves original case of function/hint names (`RestoreKeyWordUppercase` is NOT set).
// go: pkg/planner/core/plan_cache_param.go paramReplacer.Enter L2 (single-pass read-only restore over &Stmt; paramReplacer.Leave/Reset and paramRestorer/RestoreASTWithParams are unnecessary without in-place AST mutation)
pub fn restore_for_non_prep_plan_cache<'a>(
    stmt: &'a Stmt,
    raw_sql: &[u8],
    default_db: &str,
) -> Result<(Vec<u8>, Vec<&'a ValueExpr>), String> {
    let mut r = NonPrepRestorer {
        raw_sql,
        default_db,
        out: Vec::with_capacity(raw_sql.len().max(64)),
        params: Vec::with_capacity(4),
    };
    match stmt {
        Stmt::Select(sel) => r.restore_select(sel)?,
        _ => return Err("non-prepared plan cache restore only supports SELECT".into()),
    }
    Ok((r.out, r.params))
}

struct NonPrepRestorer<'a, 'b> {
    raw_sql: &'b [u8],
    default_db: &'b str,
    out: Vec<u8>,
    params: Vec<&'a ValueExpr>,
}

impl<'a> NonPrepRestorer<'a, '_> {
    fn push_str(&mut self, s: &str) {
        self.out.extend_from_slice(s.as_bytes());
    }

    fn push_byte(&mut self, b: u8) {
        self.out.push(b);
    }

    fn push_name(&mut self, s: &str) {
        self.out.push(b'`');
        for ch in s.as_bytes() {
            if *ch == b'`' {
                self.out.extend_from_slice(b"``");
            } else {
                self.out.push(*ch);
            }
        }
        self.out.push(b'`');
    }

    /// Single-quoted string literal for `PatternLike` `ESCAPE` (matches Go `expressions.go:931`:
    /// `ctx.WriteString` doubles `'` only, no backslash doubling).
    fn push_string_no_backslash_escape(&mut self, s: &str) {
        self.out.push(b'\'');
        for &ch in s.as_bytes() {
            if ch == b'\'' {
                self.out.extend_from_slice(b"''");
            } else {
                self.out.push(ch);
            }
        }
        self.out.push(b'\'');
    }

    /// Single-quoted value string literal (`Datum::Str` / `Datum::RawBytes`), matching Go
    /// `pkg/types/parser_driver/value_expr.go:112-113` (`strings.ReplaceAll(s, "\\", "\\\\")`
    /// followed by `ctx.WriteString`, which doubles `'`).
    fn push_value_bytes(&mut self, bytes: &[u8]) {
        self.out.push(b'\'');
        for &ch in bytes {
            match ch {
                b'\\' => self.out.extend_from_slice(b"\\\\"),
                b'\'' => self.out.extend_from_slice(b"''"),
                _ => self.out.push(ch),
            }
        }
        self.out.push(b'\'');
    }

    fn restore_select(&mut self, sel: &'a SelectStmt) -> R {
        if sel.kind != SelectStmtKind::Select {
            return Err("non-prepared plan cache restore requires SelectStmtKind::Select".into());
        }
        if sel.with.is_some() {
            return Err("WITH clause is not supported in non-prepared plan cache restore".into());
        }
        if !sel.window_specs.is_empty() {
            return Err("WINDOW clause is not supported in non-prepared plan cache restore".into());
        }
        if sel.is_in_braces {
            self.push_byte(b'(');
        }
        self.push_str("SELECT ");
        let o = &sel.select_stmt_opts;
        match o.priority {
            1 => self.push_str("LOW_PRIORITY "),
            2 => self.push_str("HIGH_PRIORITY "),
            3 => self.push_str("DELAYED "),
            _ => {}
        }
        if o.sql_small_result {
            self.push_str("SQL_SMALL_RESULT ");
        }
        if o.sql_big_result {
            self.push_str("SQL_BIG_RESULT ");
        }
        if o.sql_buffer_result {
            self.push_str("SQL_BUFFER_RESULT ");
        }
        if !o.sql_cache {
            self.push_str("SQL_NO_CACHE ");
        }
        if o.calc_found_rows {
            self.push_str("SQL_CALC_FOUND_ROWS ");
        }
        let hints = if !sel.table_hints.is_empty() {
            &sel.table_hints
        } else {
            &o.table_hints
        };
        if !hints.is_empty() {
            self.push_str("/*+ ");
            let mut hbuf = String::new();
            for (i, h) in hints.iter().enumerate() {
                if i != 0 {
                    hbuf.push(' ');
                }
                h.restore_for_non_prep(&mut hbuf);
            }
            self.push_str(&hbuf);
            self.push_str("*/ ");
        }
        if sel.distinct {
            self.push_str("DISTINCT ");
        } else if o.explicit_all {
            self.push_str("ALL ");
        }
        if o.straight_join {
            self.push_str("STRAIGHT_JOIN ");
        }
        for (i, f) in sel.fields.fields.iter().enumerate() {
            if i != 0 {
                self.push_byte(b',');
            }
            if let Some(span) = f.text
                && span.start() < span.end()
                && span.end() <= self.raw_sql.len()
            {
                self.out
                    .extend_from_slice(&self.raw_sql[span.start()..span.end()]);
            } else {
                self.restore_select_field(f)?;
            }
        }
        if let Some(from) = &sel.from {
            self.push_str(" FROM ");
            self.restore_join(&from.table_refs)?;
        }
        if sel.from.is_none() && sel.where_.is_some() {
            self.push_str(" FROM DUAL");
        }
        if let Some(w) = &sel.where_ {
            self.push_str(" WHERE ");
            self.restore_expr(w, true)?;
        }
        if let Some(g) = &sel.group_by {
            self.push_str(" GROUP BY ");
            for (i, it) in g.items.iter().enumerate() {
                if i != 0 {
                    self.push_byte(b',');
                }
                self.restore_by_item(it)?;
            }
            if g.rollup {
                self.push_str(" WITH ROLLUP");
            }
        }
        if let Some(h) = &sel.having {
            self.push_str(" HAVING ");
            self.restore_expr(&h.expr, true)?;
        }
        if let Some(ob) = &sel.order_by {
            self.push_str(" ORDER BY ");
            for (i, it) in ob.items.iter().enumerate() {
                if i != 0 {
                    self.push_byte(b',');
                }
                self.restore_by_item(it)?;
            }
        }
        if let Some(l) = &sel.limit {
            self.push_str(" LIMIT ");
            if let Some(off) = &l.offset {
                self.restore_expr(off, false)?;
                self.push_byte(b',');
            }
            self.restore_expr(&l.count, false)?;
        }
        if let Some(l) = &sel.lock_info {
            self.restore_lock_info(l)?;
        }
        if sel.select_into_opt.is_some() {
            // The non-prepared cacheable checker rejects SELECT ... INTO before this restore
            // (pkg/planner/core/plan_cacheable_checker.go:314).
            return Err(
                "SELECT ... INTO is not supported in non-prepared plan cache restore".into(),
            );
        }
        if sel.is_in_braces {
            self.push_byte(b')');
        }
        Ok(())
    }

    fn restore_select_field(&mut self, f: &'a SelectField) -> R {
        if let Some(w) = &f.wild_card {
            if !w.schema.o.is_empty() {
                self.push_name(&w.schema.o);
                self.push_byte(b'.');
            }
            if !w.table.o.is_empty() {
                self.push_name(&w.table.o);
                self.push_byte(b'.');
            }
            self.push_byte(b'*');
        }
        if let Some(e) = &f.expr {
            self.restore_expr(e, false)?;
        }
        if !f.as_name.o.is_empty() {
            self.push_str(" AS ");
            self.push_name(&f.as_name.o);
        }
        Ok(())
    }

    fn restore_by_item(&mut self, it: &'a ByItem) -> R {
        self.restore_expr(&it.expr, false)?;
        if it.desc {
            self.push_str(" DESC");
        }
        Ok(())
    }

    fn restore_result_set(&mut self, rs: &'a ResultSetNode) -> R {
        match rs {
            ResultSetNode::TableName(t) => self.restore_table_name(t, None),
            ResultSetNode::TableSource(ts) => {
                if ts.lateral {
                    return Err(
                        "LATERAL is not supported in non-prepared plan cache restore".into(),
                    );
                }
                match &ts.source {
                    ResultSetNode::TableName(tn) => {
                        self.restore_table_name(tn, Some(&ts.as_name))
                    }
                    ResultSetNode::Join(j) => {
                        self.restore_join(j)?;
                        if !ts.as_name.o.is_empty() {
                            self.push_str(" AS ");
                            self.push_name(&ts.as_name.o);
                        }
                        Ok(())
                    }
                    _ => Err("subquery/derived table is not supported in non-prepared plan cache restore".into()),
                }
            }
            ResultSetNode::Join(j) => self.restore_join(j),
            _ => Err("unsupported result set in non-prepared plan cache restore".into()),
        }
    }

    fn restore_join(&mut self, j: &'a Join) -> R {
        let left = j.left.as_ref().ok_or("join without left")?;
        let left_is_join = matches!(left, ResultSetNode::Join(_));
        if left_is_join {
            self.push_byte(b'(');
        }
        self.restore_result_set(left)?;
        if left_is_join {
            self.push_byte(b')');
        }
        let Some(right) = &j.right else {
            return Ok(());
        };
        if j.natural_join {
            self.push_str(" NATURAL");
        }
        match j.tp {
            JoinType::LeftJoin => self.push_str(" LEFT"),
            JoinType::RightJoin => self.push_str(" RIGHT"),
            JoinType::CrossJoin => {}
        }
        if j.straight_join {
            self.push_str(" STRAIGHT_JOIN ");
        } else {
            self.push_str(" JOIN ");
        }
        let right_is_join = matches!(right, ResultSetNode::Join(_));
        if right_is_join {
            self.push_byte(b'(');
        }
        self.restore_result_set(right)?;
        if right_is_join {
            self.push_byte(b')');
        }
        if let Some(on) = &j.on {
            self.push_str(" ON ");
            self.restore_expr(&on.expr, true)?;
        }
        if !j.using.is_empty() {
            self.push_str(" USING (");
            for (i, c) in j.using.iter().enumerate() {
                if i != 0 {
                    self.push_byte(b',');
                }
                self.restore_column_name(c);
            }
            self.push_byte(b')');
        }
        Ok(())
    }

    fn restore_table_name(&mut self, tn: &'a TableName, as_name: Option<&CIStr>) -> R {
        if !tn.schema.o.is_empty() {
            self.push_name(&tn.schema.o);
            self.push_byte(b'.');
        } else if !self.default_db.is_empty() {
            let db = self.default_db;
            self.push_name(db);
            self.push_byte(b'.');
        }
        self.push_name(&tn.name.o);
        if !tn.partition_names.is_empty() {
            self.push_str(" PARTITION(");
            for (i, p) in tn.partition_names.iter().enumerate() {
                if i != 0 {
                    self.push_str(", ");
                }
                self.push_name(&p.o);
            }
            self.push_byte(b')');
        }
        if let Some(alias) = as_name
            && !alias.o.is_empty()
        {
            self.push_str(" AS ");
            self.push_name(&alias.o);
        }
        if tn.as_of.is_some() {
            return Err("AS OF is not supported in non-prepared plan cache restore".into());
        }
        if !tn.index_hints.is_empty() {
            let mut hbuf = String::new();
            for h in &tn.index_hints {
                hbuf.push(' ');
                h.restore(&mut hbuf)?;
            }
            self.push_str(&hbuf);
        }
        if tn.table_sample.is_some() {
            return Err("TABLESAMPLE is not supported in non-prepared plan cache restore".into());
        }
        Ok(())
    }

    fn restore_lock_info(&mut self, l: &'a SelectLockInfo) -> R {
        use SelectLockType as L;
        if let Some(kind) = l.unported {
            return Err(format!("unported lock {kind}"));
        }
        self.push_byte(b' ');
        let restore_of_tables = |this: &mut Self| -> R {
            if !l.tables.is_empty() {
                this.push_str(" OF ");
                for (i, t) in l.tables.iter().enumerate() {
                    if i != 0 {
                        this.push_str(", ");
                    }
                    this.restore_table_name(t, None)?;
                }
            }
            Ok(())
        };
        match l.lock_type {
            L::None => {}
            L::ForUpdateNoWait | L::ForShareNoWait => {
                self.push_str(if l.lock_type == L::ForUpdateNoWait {
                    "for update"
                } else {
                    "for share"
                });
                restore_of_tables(self)?;
                self.push_str(" nowait");
            }
            L::ForUpdateWaitN => {
                self.push_str("for update");
                restore_of_tables(self)?;
                self.push_str(&format!(" wait {}", l.wait_sec));
            }
            L::ForUpdateSkipLocked | L::ForShareSkipLocked => {
                self.push_str(if l.lock_type == L::ForUpdateSkipLocked {
                    "for update"
                } else {
                    "for share"
                });
                restore_of_tables(self)?;
                self.push_str(" skip locked");
            }
            // Go: the `default` branch, `ctx.WriteKeyWord(n.LockInfo.LockType.String())`.
            L::ForUpdate | L::ForShare => {
                self.push_str(l.lock_type.as_str());
                restore_of_tables(self)?;
            }
        }
        Ok(())
    }

    fn restore_column_name(&mut self, c: &ColumnName) {
        if !c.schema.o.is_empty() {
            self.push_name(&c.schema.o);
            self.push_byte(b'.');
        }
        if !c.table.o.is_empty() {
            self.push_name(&c.table.o);
            self.push_byte(b'.');
        }
        self.push_name(&c.name.o);
    }

    fn restore_value_unparam(&mut self, v: &ValueExpr) -> R {
        // RestoreStringWithoutCharset | RestoreStringSingleQuotes | RestoreNameBackQuotes
        // (no RestoreKeyWordUppercase).
        match &v.datum {
            Datum::Null => self.push_str("NULL"),
            Datum::Bool(b) => self.push_str(if *b { "TRUE" } else { "FALSE" }),
            Datum::Int(i) => self.push_str(&i.to_string()),
            Datum::Uint(u) => self.push_str(&u.to_string()),
            Datum::Float(f) => self.push_str(&go_float_e(*f)),
            Datum::Decimal(d) => self.push_str(d),
            Datum::Str(s) => self.push_value_bytes(s.as_bytes()),
            Datum::RawBytes(b) => self.push_value_bytes(b),
            Datum::Hex(b) => {
                self.push_str("x'");
                for byte in b {
                    self.push_str(&format!("{byte:02x}"));
                }
                self.push_byte(b'\'');
            }
            Datum::Bit(b) => {
                if b.is_empty() {
                    self.push_str("b''");
                } else {
                    let bits: String = b.iter().map(|x| format!("{x:08b}")).collect();
                    let t = bits.trim_start_matches('0');
                    self.push_str("b'");
                    self.push_str(if t.is_empty() { "0" } else { t });
                    self.push_byte(b'\'');
                }
            }
        }
        Ok(())
    }

    fn restore_expr_list(&mut self, items: &'a [Expr], sep: &str, param: bool) -> R {
        for (i, e) in items.iter().enumerate() {
            if i != 0 {
                self.push_str(sep);
            }
            self.restore_expr(e, param)?;
        }
        Ok(())
    }

    fn restore_expr(&mut self, e: &'a Expr, param: bool) -> R {
        match e {
            Expr::Column(c) => {
                self.restore_column_name(c);
                Ok(())
            }
            Expr::Value(v) => {
                if param {
                    self.push_byte(b'?');
                    self.params.push(v);
                    Ok(())
                } else {
                    self.restore_value_unparam(v)
                }
            }
            Expr::ParamMarker(_) => {
                self.push_byte(b'?');
                Ok(())
            }
            Expr::Binary(b) => {
                self.restore_expr(&b.l, param)?;
                let (lit, kw) = b.op.literal();
                if kw {
                    self.push_byte(b' ');
                }
                self.push_str(lit);
                if kw {
                    self.push_byte(b' ');
                }
                self.restore_expr(&b.r, param)
            }
            Expr::Unary(u) => {
                // Go `UnaryOperationExpr.Restore` writes `Op::Not` via `WriteKeyWord("not ")`
                // (lowercase without `RestoreKeyWordUppercase`).
                if u.op == Op::Not {
                    self.push_str("not ");
                } else {
                    self.push_str(u.op.literal().0);
                }
                self.restore_expr(&u.v, param)
            }
            Expr::FuncCall(f) => self.restore_func_call(f, param),
            Expr::Aggregate(a) => {
                self.push_str(&a.f);
                self.push_byte(b'(');
                if a.distinct {
                    self.push_str("DISTINCT ");
                }
                if a.f.eq_ignore_ascii_case(AGG_FUNC_GROUP_CONCAT) {
                    let (sep, args) = a
                        .args
                        .split_last()
                        .ok_or("group_concat without separator")?;
                    self.restore_expr_list(args, ", ", param)?;
                    if let Some(o) = &a.order {
                        self.push_str(" ORDER BY ");
                        for (i, it) in o.items.iter().enumerate() {
                            if i != 0 {
                                self.push_byte(b',');
                            }
                            self.restore_by_item(it)?;
                        }
                    }
                    self.push_str(" SEPARATOR ");
                    self.restore_expr(sep, param)?;
                } else {
                    self.restore_expr_list(&a.args, ", ", param)?;
                }
                self.push_byte(b')');
                Ok(())
            }
            Expr::Paren(inner) => {
                self.push_byte(b'(');
                self.restore_expr(inner, param)?;
                self.push_byte(b')');
                Ok(())
            }
            Expr::PatternIn(p) => {
                self.restore_expr(&p.expr, param)?;
                self.push_str(if p.not { " NOT IN " } else { " IN " });
                if p.sel.is_some() {
                    return Err(
                        "IN subquery is not supported in non-prepared plan cache restore".into(),
                    );
                }
                self.push_byte(b'(');
                self.restore_expr_list(&p.list, ",", param)?;
                self.push_byte(b')');
                Ok(())
            }
            Expr::Between(b) => {
                self.restore_expr(&b.expr, param)?;
                self.push_str(if b.not { " NOT BETWEEN " } else { " BETWEEN " });
                self.restore_expr(&b.left, param)?;
                self.push_str(" AND ");
                self.restore_expr(&b.right, param)
            }
            Expr::Row(r) => {
                self.push_str("ROW(");
                self.restore_expr_list(&r.values, ",", param)?;
                self.push_byte(b')');
                Ok(())
            }
            Expr::PatternLike(p) => {
                self.restore_expr(&p.expr, param)?;
                self.push_str(match (p.is_like, p.not) {
                    (true, false) => " LIKE ",
                    (true, true) => " NOT LIKE ",
                    (false, false) => " ILIKE ",
                    (false, true) => " NOT ILIKE ",
                });
                self.restore_expr(&p.pattern, param)?;
                if p.escape != b'\\' {
                    self.push_str(" ESCAPE ");
                    self.push_string_no_backslash_escape(&char::from(p.escape).to_string());
                }
                Ok(())
            }
            Expr::PatternRegexp(p) => {
                self.restore_expr(&p.expr, param)?;
                self.push_str(if p.not { " NOT REGEXP " } else { " REGEXP " });
                self.restore_expr(&p.pattern, param)
            }
            Expr::IsNull(n) => {
                self.restore_expr(&n.expr, param)?;
                self.push_str(if n.not { " IS NOT NULL" } else { " IS NULL" });
                Ok(())
            }
            Expr::IsTruth(t) => {
                self.restore_expr(&t.expr, param)?;
                self.push_str(if t.not { " IS NOT" } else { " IS" });
                self.push_str(if t.true_ > 0 { " TRUE" } else { " FALSE" });
                Ok(())
            }
            Expr::TimeUnit(u) => {
                self.push_str(u.as_str());
                Ok(())
            }
            Expr::GetFormatSelector(s) => {
                self.push_str(s.as_str());
                Ok(())
            }
            Expr::TrimDirection(d) => {
                self.push_str(d.as_str());
                Ok(())
            }
            Expr::Position(n) => {
                self.push_str(&n.n.to_string());
                Ok(())
            }
            Expr::TableName(t) => self.restore_table_name(t, None),
            other => {
                // Fallback for expressions only reachable inside unparameterized subtrees
                // (e.g. SelectField fallback when raw_sql is empty).
                if !param {
                    let mut buf = String::new();
                    other.restore(&mut buf)?;
                    self.push_str(&buf);
                    Ok(())
                } else {
                    Err("unsupported expression in non-prepared plan cache restore".into())
                }
            }
        }
    }

    fn restore_func_call(&mut self, f: &'a FuncCallExpr, param: bool) -> R {
        let l = f.fn_name.l();
        let special = match l.as_str() {
            DATE_LITERAL => Some("DATE "),
            TIME_LITERAL => Some("TIME "),
            TIMESTAMP_LITERAL => Some("TIMESTAMP "),
            _ => None,
        };
        if let Some(lit) = special {
            self.push_str(lit);
            let first = f.args.first().ok_or("literal without argument")?;
            return self.restore_expr(first, param);
        }
        if l == JSON_MEMBER_OF {
            if f.args.len() != 2 {
                return Err(
                    "Incorrect parameter count in the call to native function 'json_memberof'"
                        .into(),
                );
            }
            self.restore_expr(&f.args[0], param)?;
            self.push_str(" MEMBER OF (");
            self.restore_expr(&f.args[1], param)?;
            self.push_byte(b')');
            return Ok(());
        }
        if !f.schema.o.is_empty() {
            self.push_name(&f.schema.o);
            self.push_byte(b'.');
        }
        // Under RestoreForNonPrepPlanCache (no RestoreKeyWordUppercase), Go WriteKeyWord
        // preserves the original case of FnName.O (e.g., `date_format`).
        if f.tp == FuncCallExprType::Generic {
            self.push_name(&f.fn_name.o);
        } else {
            self.push_str(&f.fn_name.o);
        }
        self.push_byte(b'(');
        let arg = |i: usize| -> Result<&'a Expr, String> {
            f.args
                .get(i)
                .ok_or_else(|| format!("{l}: missing argument {i}"))
        };
        match l.as_str() {
            // Go plan_cache_param.go:66-71: skip parameterizing the 2nd+ format arguments.
            crate::ast::funcs::DateFormat
            | crate::ast::funcs::StrToDate
            | crate::ast::funcs::TimeFormat
            | crate::ast::funcs::FromUnixTime => {
                for (i, a) in f.args.iter().enumerate() {
                    if i != 0 {
                        self.push_str(", ");
                    }
                    self.restore_expr(a, param && i == 0)?;
                }
            }
            "convert" => {
                self.restore_expr(arg(0)?, param)?;
                self.push_str(" USING ");
                self.restore_expr(arg(1)?, param)?;
            }
            crate::ast::funcs::AddDate
            | crate::ast::funcs::SubDate
            | crate::ast::funcs::DateAdd
            | crate::ast::funcs::DateSub => {
                self.restore_expr(arg(0)?, param)?;
                self.push_str(", INTERVAL ");
                self.restore_expr(arg(1)?, param)?;
                self.push_byte(b' ');
                self.restore_expr(arg(2)?, param)?;
            }
            "extract" => {
                self.restore_expr(arg(0)?, param)?;
                self.push_str(" FROM ");
                self.restore_expr(arg(1)?, param)?;
            }
            "position" => {
                self.restore_expr(arg(0)?, param)?;
                self.push_str(" IN ");
                self.restore_expr(arg(1)?, param)?;
            }
            "trim" => {
                let n = f.args.len();
                if n == 3 {
                    self.restore_expr(arg(2)?, param)?;
                    self.push_byte(b' ');
                }
                if n >= 2 {
                    let is_nil_value =
                        matches!(&f.args[1], Expr::Value(v) if v.datum == Datum::Null);
                    if !is_nil_value {
                        self.restore_expr(&f.args[1], param)?;
                        self.push_byte(b' ');
                    }
                    self.push_str("FROM ");
                }
                if (1..=3).contains(&n) {
                    self.restore_expr(arg(0)?, param)?;
                }
            }
            WEIGHT_STRING => {
                self.restore_expr(arg(0)?, param)?;
                if f.args.len() == 3 {
                    self.push_str(" AS ");
                    match &f.args[1] {
                        Expr::Value(v) => match &v.datum {
                            Datum::Str(s) => self.push_str(s),
                            Datum::RawBytes(b) => {
                                self.push_str(&crate::go_utf8_replace_per_byte(b))
                            }
                            _ => return Err("weight_string: non-string type".into()),
                        },
                        _ => return Err("weight_string: non-value type".into()),
                    }
                    self.push_byte(b'(');
                    self.restore_expr(&f.args[2], param)?;
                    self.push_byte(b')');
                }
            }
            _ => self.restore_expr_list(&f.args, ", ", param)?,
        }
        self.push_byte(b')');
        Ok(())
    }
}

#[cfg(test)]
mod raw_restore_tests {
    use crate::{ParseOptions, ast, parse, restore_window_spec_raw};

    #[test]
    fn restore_window_spec_raw_matches_go_flags_zero() {
        let sql = "SELECT SUM(a) OVER (PARTITION BY t.AbC, 'x\\'y', 'a\\\\b' ORDER BY b DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let ast::Stmt::Select(sel) = stmt else {
            panic!("expected SELECT");
        };
        let Some(ast::Expr::Window(wf)) = &sel.fields.fields[0].expr else {
            panic!("expected WindowFuncExpr");
        };
        let mut raw = String::new();
        restore_window_spec_raw(
            &wf.spec.name.o,
            wf.spec.only_alias,
            &wf.spec.ref_.o,
            wf.spec.partition_by.as_deref(),
            wf.spec.order_by.as_deref(),
            wf.spec.frame.as_deref(),
            &mut raw,
        )
        .unwrap();
        assert_eq!(
            raw,
            "(PARTITION BY t.AbC, _utf8mb4x'y, _utf8mb4a\\\\b ORDER BY b DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
        );
    }

    #[test]
    fn parse_and_restore_set_session_states_matches_go() {
        let sql = r#"SET SESSION_STATES '{"current-db":"sbtest","found-rows":3}'"#;
        let out = parse(sql, &ParseOptions::default()).unwrap();
        assert_eq!(out.stmts.len(), 1);
        match &out.stmts[0] {
            ast::Stmt::SetSessionStates(s) => {
                assert_eq!(
                    s.session_states,
                    r#"{"current-db":"sbtest","found-rows":3}"#
                );
            }
            other => panic!("expected SetSessionStates, got {other:?}"),
        }
        let mut restored = String::new();
        out.stmts[0].restore(&mut restored).unwrap();
        assert_eq!(restored, sql);

        // Escaped quotes inside JSON payload (default backslash-escape mode).
        let escaped = r#"SET SESSION_STATES '{"current-db":"a\'b"}'"#;
        let out_esc = parse(escaped, &ParseOptions::default()).unwrap();
        let ast::Stmt::SetSessionStates(s_esc) = &out_esc.stmts[0] else {
            panic!("expected SetSessionStates");
        };
        assert_eq!(s_esc.session_states, r#"{"current-db":"a'b"}"#);

        // Invalid forms matching Go pkg/parser/parser_test.go:1211-1213.
        for bad in [
            "SET SESSION_STATES",
            "SET SESSION_STATES 1",
            "SET SESSION_STATES now()",
        ] {
            assert!(
                parse(bad, &ParseOptions::default()).is_err(),
                "expected parse error for `{bad}`"
            );
        }
    }

    #[test]
    fn parse_and_restore_set_role_matches_go() {
        let cases = [
            (
                "SET ROLE DEFAULT",
                ast::SetRoleStmtType::Default,
                vec![],
                "SET ROLE DEFAULT",
            ),
            (
                "SET ROLE NONE",
                ast::SetRoleStmtType::None,
                vec![],
                "SET ROLE NONE",
            ),
            (
                "SET ROLE ALL",
                ast::SetRoleStmtType::All,
                vec![],
                "SET ROLE ALL",
            ),
            (
                "SET ROLE ALL EXCEPT r1, 'r2'@'LocalHost'",
                ast::SetRoleStmtType::AllExcept,
                vec![
                    crate::auth::RoleIdentity {
                        username: "r1".to_owned(),
                        hostname: "%".to_owned(),
                    },
                    crate::auth::RoleIdentity {
                        username: "r2".to_owned(),
                        hostname: "localhost".to_owned(),
                    },
                ],
                "SET ROLE ALL EXCEPT `r1`@`%`, `r2`@`localhost`",
            ),
            (
                "SET ROLE r1, `r2`@'127.0.0.1'",
                ast::SetRoleStmtType::Regular,
                vec![
                    crate::auth::RoleIdentity {
                        username: "r1".to_owned(),
                        hostname: "%".to_owned(),
                    },
                    crate::auth::RoleIdentity {
                        username: "r2".to_owned(),
                        hostname: "127.0.0.1".to_owned(),
                    },
                ],
                "SET ROLE `r1`@`%`, `r2`@`127.0.0.1`",
            ),
        ];
        for (sql, want_opt, want_roles, want_restore) in cases {
            let out = parse(sql, &ParseOptions::default()).unwrap();
            assert_eq!(out.stmts.len(), 1);
            let ast::Stmt::SetRole(s) = &out.stmts[0] else {
                panic!("expected Stmt::SetRole for `{sql}`, got {:?}", out.stmts[0]);
            };
            assert_eq!(s.set_role_opt, want_opt, "sql={sql}");
            assert_eq!(s.role_list, want_roles, "sql={sql}");
            let mut restored = String::new();
            out.stmts[0].restore(&mut restored).unwrap();
            assert_eq!(restored, want_restore, "sql={sql}");
            assert_eq!(ast::get_stmt_label(&out.stmts[0]), Some("other"));
        }
        // `SET DEFAULT ROLE` stays Unported (write-path ACL DDL).
        let out = parse("SET DEFAULT ROLE ALL TO u1", &ParseOptions::default()).unwrap();
        assert!(matches!(out.stmts[0], ast::Stmt::Unported(_)));
    }

    #[test]
    fn parse_and_restore_admin_reload_bindings_matches_go() {
        let out = parse("ADMIN RELOAD BINDINGS", &ParseOptions::default()).unwrap();
        assert_eq!(out.stmts.len(), 1);
        match &out.stmts[0] {
            ast::Stmt::Admin(a) => assert_eq!(a.tp, ast::AdminStmtType::AdminReloadBindings),
            other => panic!("expected Admin(AdminReloadBindings), got {other:?}"),
        }
        let mut restored = String::new();
        out.stmts[0].restore(&mut restored).unwrap();
        assert_eq!(restored, "ADMIN RELOAD BINDINGS");
    }

    #[test]
    fn parse_and_restore_show_grants_and_create_user_matches_go() {
        let cases = [
            ("SHOW GRANTS", "SHOW GRANTS"),
            ("show grants for 'u1'@'%'", "SHOW GRANTS FOR `u1`@`%`"),
            (
                "SHOW GRANTS FOR u1@'LOCALHOST'",
                "SHOW GRANTS FOR `u1`@`localhost`",
            ),
            ("SHOW GRANTS FOR u1", "SHOW GRANTS FOR `u1`@`%`"),
            (
                "SHOW GRANTS FOR CURRENT_USER",
                "SHOW GRANTS FOR CURRENT_USER",
            ),
            (
                "SHOW GRANTS FOR CURRENT_USER()",
                "SHOW GRANTS FOR CURRENT_USER",
            ),
            (
                "SHOW GRANTS FOR 'u1'@'%' USING 'r1'@'%', r2, 'r3'@LOCALHOST",
                "SHOW GRANTS FOR `u1`@`%` USING `r1`@`%`, `r2`@`%`, `r3`@`localhost`",
            ),
            (
                "SHOW GRANTS FOR 'aa@bb' USING 'r`1'@'%'",
                "SHOW GRANTS FOR `aa@bb`@`%` USING `r``1`@`%`",
            ),
            (
                "SHOW CREATE USER 'u1'@'LOCALHOST'",
                "SHOW CREATE USER `u1`@`localhost`",
            ),
            (
                "SHOW CREATE USER CURRENT_USER()",
                "SHOW CREATE USER CURRENT_USER",
            ),
        ];
        for (sql, expected) in cases {
            let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| {
                panic!("failed to parse `{sql}`: {e}");
            });
            assert_eq!(out.stmts.len(), 1);
            let ast::Stmt::Show(s) = &out.stmts[0] else {
                panic!("expected ShowStmt for `{sql}`");
            };
            assert!(s.unported.is_none(), "unexpected unported on `{sql}`");
            let mut restored = String::new();
            out.stmts[0].restore(&mut restored).unwrap();
            assert_eq!(restored, expected, "restore mismatch for `{sql}`");
        }
    }

    #[test]
    fn parse_and_restore_prepare_execute_deallocate_matches_go() {
        let cases = [
            (
                "PREPARE s1 FROM 'SELECT ? + ?'",
                "PREPARE `s1` FROM 'SELECT ? + ?'",
                "Prepare",
            ),
            (
                "PREPARE `MyStmt` FROM 'SELECT ''a'''",
                "PREPARE `MyStmt` FROM 'SELECT ''a'''",
                "Prepare",
            ),
            (
                "PREPARE s2 FROM @sql_var",
                "PREPARE `s2` FROM @`sql_var`",
                "Prepare",
            ),
            ("EXECUTE s1", "EXECUTE `s1`", "Execute"),
            (
                "EXECUTE s1 USING @a, @b",
                "EXECUTE `s1` USING @`a`,@`b`",
                "Execute",
            ),
            (
                "DEALLOCATE PREPARE s1",
                "DEALLOCATE PREPARE `s1`",
                "Deallocate",
            ),
            ("DROP PREPARE s1", "DEALLOCATE PREPARE `s1`", "Deallocate"),
        ];
        for (sql, want_restored, want_label) in cases {
            let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(out.stmts.len(), 1, "{sql}");
            assert_eq!(
                ast::get_stmt_label(&out.stmts[0]),
                Some(want_label),
                "{sql}"
            );
            let mut restored = String::new();
            out.stmts[0].restore(&mut restored).unwrap();
            assert_eq!(restored, want_restored, "{sql}");
        }

        // Empty SQLText with no SQLVar matches Go `PrepareStmt.Restore` error.
        let out_empty = parse("PREPARE s_empty FROM ''", &ParseOptions::default()).unwrap();
        let mut restored = String::new();
        let err = out_empty.stmts[0].restore(&mut restored).unwrap_err();
        assert_eq!(err, "An error occurred while restore PrepareStmt");
    }

    #[test]
    fn trace_stmt_parse_restore_and_label() {
        let cases = [
            ("TRACE SELECT 1", "TRACE SELECT 1"),
            ("TRACE FORMAT = 'row' SELECT 1", "TRACE SELECT 1"),
            (
                "TRACE FORMAT = 'json' SELECT 1",
                "TRACE FORMAT = 'json' SELECT 1",
            ),
            (
                "TRACE FORMAT = 'log' SELECT 1",
                "TRACE FORMAT = 'log' SELECT 1",
            ),
            ("TRACE PLAN SELECT 1", "TRACE PLAN SELECT 1"),
            (
                "TRACE PLAN TARGET = 'estimation' SELECT 1",
                "TRACE PLAN TARGET = 'estimation' SELECT 1",
            ),
            (
                "TRACE PLAN TARGET = 'debug' SELECT 1",
                "TRACE PLAN TARGET = 'debug' SELECT 1",
            ),
            ("TRACE PLAN (SELECT 1)", "TRACE PLAN (SELECT 1)"),
            ("TRACE PLAN SET @a = 1", "TRACE PLAN SET @`a`=1"),
        ];
        for (sql, want_restored) in cases {
            let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(out.stmts.len(), 1, "{sql}");
            assert!(
                matches!(out.stmts[0], ast::Stmt::Trace(_)),
                "expected Stmt::Trace for {sql}, got {:?}",
                out.stmts[0]
            );
            assert_eq!(ast::get_stmt_label(&out.stmts[0]), Some("Trace"), "{sql}");
            let mut restored = String::new();
            out.stmts[0].restore(&mut restored).unwrap();
            assert_eq!(restored, want_restored, "{sql}");
        }
    }

    #[test]
    fn restore_for_non_prep_plan_cache_cases() {
        use crate::{parse_bytes, restore_for_non_prep_plan_cache};

        let cases: &[(&str, &str, &str, usize)] = &[
            (
                "select * from t where a<10",
                "",
                "SELECT * FROM `t` WHERE `a`<?",
                1,
            ),
            (
                "select * from t where a<10",
                "db1",
                "SELECT * FROM `db1`.`t` WHERE `a`<?",
                1,
            ),
            (
                "select * from other.t where a<10",
                "db1",
                "SELECT * FROM `other`.`t` WHERE `a`<?",
                1,
            ),
            (
                "select a + 'a b c'+\"x\" as 'xxx' from t",
                "",
                "SELECT a + 'a b c'+\"x\" as 'xxx' FROM `t`",
                0,
            ),
            (
                "select * from t where a < date_format('2020-02-02', '%Y-%m-%d')",
                "",
                "SELECT * FROM `t` WHERE `a`<date_format(?, '%Y-%m-%d')",
                1,
            ),
            (
                "select * from t where a < str_to_date('2020-02-02', '%Y-%m-%d') and b < time_format('12:00:00', '%H:%i') and c < from_unixtime(12345, '%Y')",
                "",
                "SELECT * FROM `t` WHERE `a`<str_to_date(?, '%Y-%m-%d') AND `b`<time_format(?, '%H:%i') AND `c`<from_unixtime(?, '%Y')",
                3,
            ),
            (
                "select * from t1 inner join t2 on t1.a = t2.a and t1.b > 5 where t2.c = 'hi'",
                "db1",
                "SELECT * FROM `db1`.`t1` JOIN `db1`.`t2` ON `t1`.`a`=`t2`.`a` AND `t1`.`b`>? WHERE `t2`.`c`=?",
                2,
            ),
            (
                "select * from `txu#p#p1` limit 10, 20",
                "",
                "SELECT * FROM `txu#p#p1` LIMIT 10,20",
                0,
            ),
            (
                "select /*+ set_var(max_execution_time=2000) resource_group(rg1) */ * from t where a = 1 for update",
                "db1",
                "SELECT /*+ set_var(max_execution_time = '2000') resource_group(`rg1`)*/ * FROM `db1`.`t` WHERE `a`=? for update",
                1,
            ),
            (
                "select * from t where a = 1 for update of t nowait",
                "test",
                "SELECT * FROM `test`.`t` WHERE `a`=? for update OF `test`.`t` nowait",
                1,
            ),
            (
                "select * from t where a = 1 for share skip locked",
                "test",
                "SELECT * FROM `test`.`t` WHERE `a`=? for share skip locked",
                1,
            ),
            (
                "select * from t where a = 1 for update wait 5",
                "test",
                "SELECT * FROM `test`.`t` WHERE `a`=? for update wait 5",
                1,
            ),
            (
                "select * from t where a = 1 lock in share mode",
                "test",
                "SELECT * FROM `test`.`t` WHERE `a`=? for share",
                1,
            ),
            (
                "select * from t where not a = 1",
                "test",
                "SELECT * FROM `test`.`t` WHERE not `a`=?",
                1,
            ),
            (
                "select distinct t1.a from t1 left join t2 using (id) where t1.b between 1 and 5 and t2.c in ('x', 'y') group by t1.a having count(*) > 2 order by t1.a desc limit 5, 10",
                "test",
                "SELECT DISTINCT t1.a FROM `test`.`t1` LEFT JOIN `test`.`t2` USING (`id`) WHERE `t1`.`b` BETWEEN ? AND ? AND `t2`.`c` IN (?,?) GROUP BY `t1`.`a` HAVING count(?)>? ORDER BY `t1`.`a` DESC LIMIT 5,10",
                6,
            ),
            (
                "select * from t1 partition(p0, p1) use index (idx_a) straight_join t2 on t1.id = t2.id where (t1.a, t1.b) = (1, 2)",
                "test",
                "SELECT * FROM `test`.`t1` PARTITION(`p0`, `p1`) USE INDEX (`idx_a`) STRAIGHT_JOIN `test`.`t2` ON `t1`.`id`=`t2`.`id` WHERE ROW(`t1`.`a`,`t1`.`b`)=ROW(?,?)",
                2,
            ),
            (
                "select group_concat(a order by b desc separator 'x''y') from t where c = 1 group by k",
                "test",
                "SELECT group_concat(a order by b desc separator 'x''y') FROM `test`.`t` WHERE `c`=? GROUP BY `k`",
                1,
            ),
            (
                "select * from t where a = 1 having group_concat(b order by c desc separator 'x''y') = 'z'",
                "test",
                "SELECT * FROM `test`.`t` WHERE `a`=? HAVING group_concat(`b` ORDER BY `c` DESC SEPARATOR ?)=?",
                3,
            ),
        ];
        for &(sql, default_db, want_sql, want_params) in cases {
            let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let (param_sql, params) =
                restore_for_non_prep_plan_cache(&out.stmts[0], sql.as_bytes(), default_db)
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(String::from_utf8(param_sql).unwrap(), want_sql, "{sql}");
            assert_eq!(params.len(), want_params, "{sql}");
        }

        // Non-UTF-8 raw bytes in SelectField.text are preserved byte-for-byte.
        let raw_latin1 = b"select 'a\xe9b' from t where id = 7";
        let opts = ParseOptions::default().with_charsets("latin1", "latin1", "latin1_bin");
        let parsed = parse_bytes(raw_latin1, &opts).unwrap();
        let (param_sql, params) =
            restore_for_non_prep_plan_cache(&parsed.stmts[0], raw_latin1, "db1").unwrap();
        assert_eq!(param_sql, b"SELECT 'a\xe9b' FROM `db1`.`t` WHERE `id`=?");
        assert_eq!(params.len(), 1);

        // Unparameterized string literals (e.g., date_format 2nd arg) escape backslashes and
        // single quotes like Go value_expr.go:112-113, and preserve non-UTF-8 Datum::RawBytes as
        // single-quoted strings rather than x'...' binary literals.
        let bs_sql = r#"select * from t where a = date_format(dt, 'foo\\bar''baz\\')"#;
        let parsed_bs = parse(bs_sql, &ParseOptions::default()).unwrap();
        let (param_bs, params_bs) =
            restore_for_non_prep_plan_cache(&parsed_bs.stmts[0], bs_sql.as_bytes(), "").unwrap();
        assert_eq!(
            String::from_utf8(param_bs.clone()).unwrap(),
            r#"SELECT * FROM `t` WHERE `a`=date_format(`dt`, 'foo\\bar''baz\\')"#
        );
        assert_eq!(params_bs.len(), 0);
        assert!(parse_bytes(&param_bs, &ParseOptions::default()).is_ok());

        let raw_fmt = b"select * from t where a = date_format('2020-02-02', '%Y\xe9%m')";
        let parsed_fmt = parse_bytes(raw_fmt, &opts).unwrap();
        let (param_fmt, params_fmt) =
            restore_for_non_prep_plan_cache(&parsed_fmt.stmts[0], raw_fmt, "db1").unwrap();
        assert_eq!(
            param_fmt,
            b"SELECT * FROM `db1`.`t` WHERE `a`=date_format(?, '%Y\xe9%m')"
        );
        assert_eq!(params_fmt.len(), 1);
        assert!(parse_bytes(&param_fmt, &opts).is_ok());
    }

    #[test]
    fn parse_and_restore_set_resource_group_matches_go() {
        let out = parse("SET RESOURCE GROUP Rg1", &ParseOptions::default()).unwrap();
        assert_eq!(out.stmts.len(), 1);
        match &out.stmts[0] {
            ast::Stmt::SetResourceGroup(s) => {
                assert_eq!(s.name.o, "Rg1");
                assert_eq!(s.name.l(), "rg1");
            }
            other => panic!("expected SetResourceGroup, got {other:?}"),
        }
        let mut restored = String::new();
        out.stmts[0].restore(&mut restored).unwrap();
        assert_eq!(restored, "SET RESOURCE GROUP `Rg1`");

        let out_def = parse("SET RESOURCE GROUP default", &ParseOptions::default()).unwrap();
        match &out_def.stmts[0] {
            ast::Stmt::SetResourceGroup(s) => {
                assert_eq!(s.name.l(), "default");
            }
            other => panic!("expected SetResourceGroup, got {other:?}"),
        }
        let mut restored_def = String::new();
        out_def.stmts[0].restore(&mut restored_def).unwrap();
        assert_eq!(restored_def, "SET RESOURCE GROUP `default`");
    }

    #[test]
    fn parse_and_restore_do_and_explain_for_matches_go() {
        // DO statement
        let out = parse("DO 1, @a := 2, COUNT(1)", &ParseOptions::default()).unwrap();
        assert_eq!(out.stmts.len(), 1);
        match &out.stmts[0] {
            ast::Stmt::Do(d) => assert_eq!(d.exprs.len(), 3),
            other => panic!("expected Do, got {other:?}"),
        }
        let mut restored = String::new();
        out.stmts[0].restore(&mut restored).unwrap();
        assert_eq!(restored, "DO 1, @`a`:=2, COUNT(1)");

        // EXPLAIN FOR CONNECTION (default row format)
        let out = parse("EXPLAIN FOR CONNECTION 42", &ParseOptions::default()).unwrap();
        match &out.stmts[0] {
            ast::Stmt::ExplainFor(e) => {
                assert_eq!(e.format, "row");
                assert_eq!(e.connection_id, 42);
            }
            other => panic!("expected ExplainFor, got {other:?}"),
        }
        let mut restored = String::new();
        out.stmts[0].restore(&mut restored).unwrap();
        assert_eq!(restored, "EXPLAIN FORMAT = 'row' FOR CONNECTION 42");

        // EXPLAIN FORMAT = 'verbose' FOR CONNECTION 7
        let out = parse(
            "DESCRIBE FORMAT = 'verbose' FOR CONNECTION 7",
            &ParseOptions::default(),
        )
        .unwrap();
        match &out.stmts[0] {
            ast::Stmt::ExplainFor(e) => {
                assert_eq!(e.format, "verbose");
                assert_eq!(e.connection_id, 7);
            }
            other => panic!("expected ExplainFor, got {other:?}"),
        }
        let mut restored = String::new();
        out.stmts[0].restore(&mut restored).unwrap();
        assert_eq!(restored, "EXPLAIN FORMAT = 'verbose' FOR CONNECTION 7");

        // DESC FORMAT = brief FOR CONNECTION 99
        let out = parse(
            "DESC FORMAT = brief FOR CONNECTION 99",
            &ParseOptions::default(),
        )
        .unwrap();
        match &out.stmts[0] {
            ast::Stmt::ExplainFor(e) => {
                assert_eq!(e.format, "brief");
                assert_eq!(e.connection_id, 99);
            }
            other => panic!("expected ExplainFor, got {other:?}"),
        }

        // u64::MAX parses cleanly; u64::MAX + 1 is a syntax error (lexed as decLit, not NUM).
        let out_max = parse(
            "EXPLAIN FOR CONNECTION 18446744073709551615",
            &ParseOptions::default(),
        )
        .unwrap();
        match &out_max.stmts[0] {
            ast::Stmt::ExplainFor(e) => assert_eq!(e.connection_id, u64::MAX),
            other => panic!("expected ExplainFor, got {other:?}"),
        }
        assert!(
            parse(
                "EXPLAIN FOR CONNECTION 18446744073709551616",
                &ParseOptions::default(),
            )
            .is_err()
        );
    }

    #[test]
    fn d021_set_secure_text_and_match_against_restore() {
        // 1. SetStmt.SecureText redacts tidb_cloud_storage_uri secrets while preserving non-secret vars.
        let out = parse(
            "SET GLOBAL tidb_cloud_storage_uri = 's3://bucket/path?access-key=AKIA&secret-access-key=SECRET&region=us-east-1'",
            &ParseOptions::default(),
        )
        .unwrap();
        let ast::Stmt::Set(set_stmt) = &out.stmts[0] else {
            panic!("expected set");
        };
        let sec = set_stmt.secure_text();
        assert!(
            sec.contains("s3://bucket/path?") && sec.contains("region=us-east-1"),
            "unexpected secure_text: {sec}"
        );
        assert!(
            !sec.contains("AKIA") && !sec.contains("SECRET"),
            "secrets leaked in secure_text: {sec}"
        );

        let out_plain = parse(
            "SET @x = 42, @@SESSION.sql_mode = ''",
            &ParseOptions::default(),
        )
        .unwrap();
        let ast::Stmt::Set(set_plain) = &out_plain.stmts[0] else {
            panic!("expected set");
        };
        assert_eq!(
            set_plain.secure_text(),
            "SET @`x`=42, @@SESSION.`sql_mode`=_UTF8MB4''"
        );

        // 2. Every spelling of the name is redacted, for system and user variables (R118).
        for name in [
            "tidb_cloud_storage_uri",
            "TIDB_CLOUD_STORAGE_URI",
            "TiDB_Cloud_Storage_URI",
        ] {
            for prefix in [
                "",
                "GLOBAL ",
                "SESSION ",
                "LOCAL ",
                "@@",
                "@@GLOBAL.",
                "@@SESSION.",
                "@@LOCAL.",
                "@",
                "NAMES utf8mb4, ",
                "@x = 1, ",
            ] {
                for value in [
                    "'s3://b/p?access-key=AKIA&secret-access-key=SECRET'",
                    // Not a literal: the text ends after the `=`.
                    "concat('s3://b/p?access-key=AKIA', '&secret-access-key=SECRET')",
                ] {
                    let sql = format!("SET {prefix}{name} = {value}");
                    let out = parse(&sql, &ParseOptions::default()).unwrap();
                    let ast::Stmt::Set(set_stmt) = &out.stmts[0] else {
                        panic!("expected set");
                    };
                    let sec = set_stmt.secure_text();
                    assert!(
                        !sec.contains("AKIA") && !sec.contains("SECRET"),
                        "secrets leaked for {sql}: {sec}"
                    );
                    assert_eq!(
                        sec.contains("s3://b/p?access-key=xxxxxx&secret-access-key=xxxxxx"),
                        value.starts_with('\''),
                        "{sql}: {sec}"
                    );
                }
            }
        }

        // 3. DropQueryWatchStmt.Restore round-trip.
        let out_qw = parse("QUERY WATCH REMOVE 42", &ParseOptions::default()).unwrap();
        let mut got_qw = String::new();
        out_qw.stmts[0].restore(&mut got_qw).unwrap();
        assert_eq!(got_qw, "QUERY WATCH REMOVE 42");

        // 4. MatchAgainst Restore with fulltext_modifier helpers.
        for (sql, expected) in [
            (
                "SELECT MATCH(a, b) AGAINST('foo' IN BOOLEAN MODE) FROM t",
                "SELECT MATCH (`a`,`b`) AGAINST (_UTF8MB4'foo' IN BOOLEAN MODE) FROM `t`",
            ),
            (
                "SELECT MATCH(a) AGAINST('bar' WITH QUERY EXPANSION) FROM t",
                "SELECT MATCH (`a`) AGAINST (_UTF8MB4'bar' WITH QUERY EXPANSION) FROM `t`",
            ),
            (
                "SELECT MATCH(a) AGAINST('baz' IN NATURAL LANGUAGE MODE) FROM t",
                "SELECT MATCH (`a`) AGAINST (_UTF8MB4'baz') FROM `t`",
            ),
        ] {
            let out = parse(sql, &ParseOptions::default()).unwrap();
            let mut got = String::new();
            out.stmts[0].restore(&mut got).unwrap();
            assert_eq!(got, expected, "sql={sql}");
            let reparsed = parse(&got, &ParseOptions::default()).unwrap();
            let mut got2 = String::new();
            reparsed.stmts[0].restore(&mut got2).unwrap();
            assert_eq!(got2, expected);
        }
    }

    #[test]
    fn show_profile_parse_and_restore_matches_go() {
        for (sql, expected) in [
            ("SHOW PROFILE", "SHOW PROFILE"),
            ("SHOW PROFILE FOR QUERY 1", "SHOW PROFILE FOR QUERY 1"),
            (
                "SHOW PROFILE CPU FOR QUERY 2",
                "SHOW PROFILE CPU FOR QUERY 2",
            ),
            (
                "SHOW PROFILE CPU FOR QUERY 2 LIMIT 1,1",
                "SHOW PROFILE CPU FOR QUERY 2 LIMIT 1,1",
            ),
            (
                "SHOW PROFILE CPU, MEMORY, BLOCK IO, CONTEXT SWITCHES, PAGE FAULTS, IPC, SWAPS, SOURCE FOR QUERY 1 limit 100",
                "SHOW PROFILE CPU, MEMORY, BLOCK IO, CONTEXT SWITCHES, PAGE FAULTS, IPC, SWAPS, SOURCE FOR QUERY 1 LIMIT 100",
            ),
            ("SHOW PROFILE ALL", "SHOW PROFILE ALL"),
            (
                "SHOW PROFILE MEMORY LIMIT 5 OFFSET 2",
                "SHOW PROFILE MEMORY LIMIT 2,5",
            ),
        ] {
            let out = parse(sql, &ParseOptions::default()).unwrap();
            assert_eq!(out.stmts.len(), 1, "sql={sql}");
            assert_eq!(
                ast::get_stmt_label(&out.stmts[0]),
                Some("Show"),
                "sql={sql}"
            );
            assert!(
                matches!(
                    &out.stmts[0],
                    ast::Stmt::Show(s) if s.tp == ast::ShowStmtType::Profile && s.unported.is_none()
                ),
                "expected typed ShowStmtType::Profile for {sql}, got {:?}",
                out.stmts[0]
            );
            let mut got = String::new();
            out.stmts[0].restore(&mut got).unwrap();
            assert_eq!(got, expected, "sql={sql}");

            let reparsed = parse(&got, &ParseOptions::default()).unwrap();
            let mut got2 = String::new();
            reparsed.stmts[0].restore(&mut got2).unwrap();
            assert_eq!(got2, expected, "round-trip sql={sql}");
        }

        // Verify AST fields on a full SHOW PROFILE query.
        let out = parse(
            "SHOW PROFILE CPU, BLOCK IO, ALL FOR QUERY 42 LIMIT 3, 7",
            &ParseOptions::default(),
        )
        .unwrap();
        let ast::Stmt::Show(s) = &out.stmts[0] else {
            panic!("expected ShowStmt");
        };
        assert_eq!(
            s.show_profile_types,
            vec![
                ast::PROFILE_TYPE_CPU,
                ast::PROFILE_TYPE_BLOCK_IO,
                ast::PROFILE_TYPE_ALL,
            ]
        );
        assert_eq!(s.show_profile_args, Some(42));
        assert!(s.show_profile_limit.is_some());
    }
}
