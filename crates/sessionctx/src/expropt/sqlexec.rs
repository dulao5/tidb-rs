//! go-file: pkg/expression/expropt/sqlexec.go
//!
//! Mapping: Go's function type `SQLExecutorPropProvider` is a struct holding the closure.
//! `SQLExecutor.ExecRestrictedSQL` returns `[]chunk.Row` and `[]*resolve.ResultField`; the
//! restricted SQL executor (`util/sqlexec`, D00.3) and `resolve.ResultField` (P3) are not ported,
//! so the interface has no methods yet (its one method comes with the executor).

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::contextutil::SQLWarn;
use tidb_types::datum::Datum;

use super::optional::{RequireOptionalEvalProps, get_prop_provider};
use crate::exprctx::{
    EvalContext, OptPropSQLExecutor, OptionalEvalPropDesc, OptionalEvalPropKeySet,
    OptionalEvalPropProvider,
};

/// Options for [`SQLExecutor::exec_restricted_sql_async`], mirroring Go `sqlexec.ExecOption`
/// (`pkg/util/sqlexec/restricted_sql_executor.go`).
// glue: options for internal-session restricted SQL execution (D12.15 P0)
#[derive(Clone, Debug, Default)]
pub struct RestrictedSqlOptions {
    /// Internal request source label (`kv.InternalTxnOthers`, `kv.InternalTxnMeta`, etc.).
    pub internal_request_source: Option<&'static str>,
    /// Suppresses copying internal session warnings back to the caller's `StatementContext`
    /// (`sqlexec.ExecOptionIgnoreWarning`).
    pub ignore_warning: bool,
    /// Optional per-statement `InspectionTableCache` to install on the internal session
    /// (Go `SessionVars.InspectionTableCache` during `INSPECTION_RESULT`).
    pub inspection_table_cache: Option<crate::variable::session::InspectionTableCache>,
}

/// Typed parameter value for [`SQLExecutor::exec_restricted_sql_async`] /
/// [`format_restricted_sql`], mirroring Go `sqlescape.EscapeSQL` (`%?` / `%n` / `%%`).
// glue: typed SQL parameter enum for safe restricted SQL escaping (D12.15)
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RestrictedSqlArg<'a> {
    Null,
    Int(i64),
    Uint(u64),
    Float(f64),
    Bool(bool),
    Str(&'a str),
    /// Binary byte slice formatted as `CAST(X'<HEX>' AS BINARY)` so arbitrary non-UTF-8 bytes
    /// are represented losslessly inside a Rust `String` while preserving binary-string semantics
    /// in every SQL context (including numeric contexts: `CAST(X'31' AS BINARY) + 0 = 1`, matching
    /// Go `_binary'1'`, unlike bare `X'31' + 0 = 49`). Use [`Self::Null`] for SQL `NULL` (Go's
    /// `[]byte(nil)` formats as `NULL`, whereas `Bytes(&[])` formats as `CAST(X'' AS BINARY)`).
    Bytes(&'a [u8]),
    StrSlice(&'a [String]),
}

// glue: backslash-escapes UTF-8 strings for Go sqlescape.EscapeSQL parity (D12.15)
fn escape_str_backslash(out: &mut String, s: &str) {
    for ch in s.chars() {
        match ch {
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x1a' => out.push_str("\\Z"),
            '\'' => out.push_str("\\'"),
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            _ => out.push(ch),
        }
    }
}

/// Formats `template` with `args` using Go `sqlescape.EscapeSQL` specifiers:
/// - `%?`: formats a typed literal (`Null`, integers, Go `%g` floats, bools, escaped single-quoted
///   strings, `CAST(X'<HEX>' AS BINARY)` binary-string literals lossless for arbitrary non-UTF-8
///   byte slices across both string and numeric contexts, or comma-separated escaped single-quoted
///   string lists);
/// - `%n`: formats a backtick-quoted SQL identifier (doubling embedded `` ` ``; requires `Str`);
/// - `%%`: emits a literal `%`.
///
/// Missing arguments return an error matching Go; extra unused trailing arguments also return an
/// error (intentionally stricter than Go `sqlescape.EscapeSQL`, which silently ignores unused
/// arguments) to catch mismatched placeholders at the API boundary.
// glue: Go sqlescape.EscapeSQL equivalent enforced at SQLExecutor API boundary (D12.15)
pub fn format_restricted_sql(
    template: &str,
    args: &[RestrictedSqlArg<'_>],
) -> Result<String, Error> {
    let bytes = template.as_bytes();
    let mut out = String::with_capacity(template.len());
    let mut i = 0;
    let mut arg_pos = 0;
    while i < bytes.len() {
        let Some(rel) = bytes[i..].iter().position(|&b| b == b'%') else {
            out.push_str(&template[i..]);
            break;
        };
        out.push_str(&template[i..i + rel]);
        i += rel;
        let next = bytes.get(i + 1).copied().unwrap_or(0);
        match next {
            b'n' => {
                let Some(arg) = args.get(arg_pos) else {
                    return Err(Error::plain(format!(
                        "missing arguments, need {}-th arg, but only got {} args",
                        arg_pos + 1,
                        args.len()
                    )));
                };
                arg_pos += 1;
                let RestrictedSqlArg::Str(ident) = arg else {
                    return Err(Error::plain(format!(
                        "expect a string identifier, got {arg:?}"
                    )));
                };
                out.push('`');
                for ch in ident.chars() {
                    if ch == '`' {
                        out.push_str("``");
                    } else {
                        out.push(ch);
                    }
                }
                out.push('`');
                i += 2;
            }
            b'?' => {
                let Some(arg) = args.get(arg_pos) else {
                    return Err(Error::plain(format!(
                        "missing arguments, need {}-th arg, but only got {} args",
                        arg_pos + 1,
                        args.len()
                    )));
                };
                arg_pos += 1;
                match arg {
                    RestrictedSqlArg::Null => out.push_str("NULL"),
                    RestrictedSqlArg::Int(v) => out.push_str(&v.to_string()),
                    RestrictedSqlArg::Uint(v) => out.push_str(&v.to_string()),
                    RestrictedSqlArg::Float(v) => {
                        out.push_str(&tidb_base::gostd::strconv::format_float(*v, b'g', -1, 64));
                    }
                    RestrictedSqlArg::Bool(v) => out.push(if *v { '1' } else { '0' }),
                    RestrictedSqlArg::Str(s) => {
                        out.push('\'');
                        escape_str_backslash(&mut out, s);
                        out.push('\'');
                    }
                    RestrictedSqlArg::Bytes(b) => {
                        const HEX: &[u8; 16] = b"0123456789ABCDEF";
                        out.push_str("CAST(X'");
                        for &byte in *b {
                            out.push(HEX[(byte >> 4) as usize] as char);
                            out.push(HEX[(byte & 0x0f) as usize] as char);
                        }
                        out.push_str("' AS BINARY)");
                    }
                    RestrictedSqlArg::StrSlice(items) => {
                        for (idx, item) in items.iter().enumerate() {
                            if idx > 0 {
                                out.push(',');
                            }
                            out.push('\'');
                            escape_str_backslash(&mut out, item);
                            out.push('\'');
                        }
                    }
                }
                i += 2;
            }
            b'%' => {
                out.push('%');
                i += 2;
            }
            _ => {
                out.push('%');
                i += 1;
            }
        }
    }
    if arg_pos != args.len() {
        return Err(Error::plain(format!(
            "too many arguments: used {arg_pos}, got {}",
            args.len()
        )));
    }
    Ok(out)
}

/// Result rows, column names, and warnings returned by [`SQLExecutor::exec_restricted_sql_async`].
// glue: result DTO for internal-session restricted SQL execution (D12.15 P0)
#[derive(Clone, Debug, Default)]
pub struct RestrictedSqlResult {
    /// Output column names (original casing from `ResultField`).
    pub columns: Vec<String>,
    /// Materialized rows as [`Datum`] values.
    pub rows: Vec<Vec<Datum>>,
    /// Warnings generated on the internal session's `StatementContext` (empty when
    /// `ignore_warning` is set).
    pub warnings: Vec<SQLWarn>,
}

/// SQLExecutor is the interface for SQL executing in expression and internal restricted SQL.
/// We do not expose the full `sqlexec.SQLExecutor` to limit callers to specified methods only.
// glue: stand-in: D00.3, expropt.SQLExecutor (converged async restricted SQL bridge, D12.15 P0)
pub trait SQLExecutor: Send + Sync {
    /// Restricted SQL execution bridge for `SQLDigestTextRetriever` (returns string rows until
    /// `util/sqlexec` ports full `([]chunk.Row, []*resolve.ResultField)` in D00.3).
    // glue: stand-in method for SQLExecutor.ExecRestrictedSQL
    fn exec_restricted_sql(&self, _sql: &str, _args: &[String]) -> Result<Vec<Vec<String>>, Error> {
        Err(Error::plain("ExecRestrictedSQL not implemented"))
    }

    /// Formats `sql` with `args` via [`format_restricted_sql`] (`%?` / `%n` / `%%`) and executes
    /// it asynchronously on an isolated internal session (`User == nil`, internal default
    /// `time_zone`/`sql_mode`/`StatementContext`, `in_restricted_sql = true`, matching
    /// Go `pkg/session/session.go:1880-1943` `getInternalSession`).
    // glue: async restricted SQL bridge converged on expropt::SQLExecutor (D12.15 P0)
    fn exec_restricted_sql_async<'a>(
        &'a self,
        _sql: &'a str,
        _args: &'a [RestrictedSqlArg<'a>],
        _opts: RestrictedSqlOptions,
    ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
        Box::pin(async { Err(Error::plain("ExecRestrictedSQL not implemented")) })
    }
}

/// A shared `expropt.SQLExecutor` interface value.
pub type SQLExecutorRef = Arc<dyn SQLExecutor>;

/// SQLExecutorPropProvider provides the SQLExecutor
#[derive(Clone)]
pub struct SQLExecutorPropProvider(
    pub Arc<dyn Fn() -> Result<SQLExecutorRef, Error> + Send + Sync>,
);

impl OptionalEvalPropProvider for SQLExecutorPropProvider {
    /// Desc returns the description for the property key.
    // go: SQLExecutorPropProvider.Desc L1
    fn desc(&self) -> &'static OptionalEvalPropDesc {
        OptPropSQLExecutor.desc()
    }

    // glue: Go type assertion on an interface value
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// SQLExecutorPropReader is used by expression to get sql executor
#[derive(Clone, Copy, Debug, Default)]
pub struct SQLExecutorPropReader;

impl RequireOptionalEvalProps for SQLExecutorPropReader {
    /// RequiredOptionalEvalProps implements the RequireOptionalEvalProps interface.
    // go: SQLExecutorPropReader.RequiredOptionalEvalProps L1
    fn required_optional_eval_props(&self) -> OptionalEvalPropKeySet {
        OptPropSQLExecutor.as_prop_key_set()
    }
}

impl SQLExecutorPropReader {
    /// GetSQLExecutor returns a SQLExecutor.
    // go: SQLExecutorPropReader.GetSQLExecutor L1
    pub fn get_sql_executor(&self, ctx: &dyn EvalContext) -> Result<SQLExecutorRef, Error> {
        let p = get_prop_provider::<SQLExecutorPropProvider>(ctx, OptPropSQLExecutor)?;
        (p.0)()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_restricted_sql_escapes_specifiers_and_validates_args() {
        let list = vec!["x".to_owned(), "y'\"\\z".to_owned()];
        let sql = format_restricted_sql(
            "SELECT %n FROM %n WHERE a = %? AND b IN (%?) AND c = %? AND d = %? AND e = %? AND f = %? AND g LIKE '100%%'",
            &[
                RestrictedSqlArg::Str("col`1"),
                RestrictedSqlArg::Str("t``2"),
                RestrictedSqlArg::Str("a'b\"c\\d\ne\rf\0g\x1ah"),
                RestrictedSqlArg::StrSlice(&list),
                RestrictedSqlArg::Int(-42),
                RestrictedSqlArg::Uint(99),
                RestrictedSqlArg::Bool(true),
                RestrictedSqlArg::Null,
            ],
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT `col``1` FROM `t````2` WHERE a = 'a\\'b\\\"c\\\\d\\ne\\rf\\0g\\Zh' AND b IN ('x','y\\'\\\"\\\\z') AND c = -42 AND d = 99 AND e = 1 AND f = NULL AND g LIKE '100%'"
        );

        let bin = format_restricted_sql(
            "SELECT %?, %?, %?, %?",
            &[
                RestrictedSqlArg::Bytes(&[0x00, 0x80, 0xff, b'\'']),
                RestrictedSqlArg::Bytes(&[]),
                RestrictedSqlArg::Float(1e-5),
                RestrictedSqlArg::Float(1e20),
            ],
        )
        .unwrap();
        assert_eq!(
            bin,
            "SELECT CAST(X'0080FF27' AS BINARY), CAST(X'' AS BINARY), 1e-05, 1e+20"
        );

        assert!(format_restricted_sql("SELECT %?", &[]).is_err());
        assert!(format_restricted_sql("SELECT %n", &[RestrictedSqlArg::Int(1)]).is_err());
        assert!(format_restricted_sql("SELECT 1", &[RestrictedSqlArg::Int(1)]).is_err());
    }
}
