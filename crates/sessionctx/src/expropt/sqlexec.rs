//! go-file: pkg/expression/expropt/sqlexec.go
//!
//! Mapping: Go's function type `SQLExecutorPropProvider` is a struct holding the closure.
//! `SQLExecutor.ExecRestrictedSQL` returns `[]chunk.Row` and `[]*resolve.ResultField`; the
//! restricted SQL executor (`util/sqlexec`, D00.3) and `resolve.ResultField` (P3) are not ported,
//! so the interface has no methods yet (its one method comes with the executor).

use std::any::Any;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnAppender, WarnHandler, ignore_warn_appender};
use tidb_base::gostd::time::{Location, Time};
use tidb_base::mysql::SQLMode;
use tidb_memory::tracker::Tracker;
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::Datum;

use super::optional::{RequireOptionalEvalProps, get_prop_provider};
use crate::errctx;
use crate::exprctx::{
    EvalContext, EvalContextRef, OptPropSQLExecutor, OptionalEvalPropDesc, OptionalEvalPropKey,
    OptionalEvalPropKeySet, OptionalEvalPropProvider, OptionalEvalPropProviderRef, ParamValues,
};
use crate::variable::uservars::UserVarsReaderRef;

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

/// Internal sentinel marker returned by [`PrefetchedOnlySqlExecutor`] ONLY during
/// [`SqlDigestPrefetchMode::CompileFold`] when constant folding encounters an uncached SQL
/// digest (`#1526`). Never returned during runtime execution.
const SQL_DIGESTS_NEED_FETCH_MARKER: &str = "__tidb_rs_sql_digests_need_fetch__";

/// Constructs the compile-time constant-folding miss sentinel (`#1526`).
// glue: compile-time constant-folding prefetch sentinel for TIDB_DECODE_SQL_DIGESTS (#1526)
pub fn err_sql_digests_need_fetch() -> Error {
    Error::plain(SQL_DIGESTS_NEED_FETCH_MARKER)
}

/// Reports whether `err` is the compile-time `TIDB_DECODE_SQL_DIGESTS` prefetch sentinel (`#1526`).
// glue: compile-time constant-folding prefetch sentinel check (#1526)
pub fn is_sql_digests_need_fetch(err: &Error) -> bool {
    err.error() == SQL_DIGESTS_NEED_FETCH_MARKER.as_bytes()
}

/// Execution mode governing how [`PrefetchedSqlDigests`] responds to synchronous expression
/// evaluation (`#1526`).
// glue: state machine for non-blocking TIDB_DECODE_SQL_DIGESTS prefetch (#1526)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SqlDigestPrefetchMode {
    /// Default runtime mode when an operator did not run async prefetch (e.g., Agg/Sort/Join/Window
    /// in PR-1): `get_sql_executor` returns `blocked("D00.3", ...)` instead of silently returning
    /// empty results.
    #[default]
    Unarmed,
    /// Active ONLY while `Compiler::compile` runs constant folding: uncached digests are recorded
    /// into `pending` and return [`err_sql_digests_need_fetch`] so `Session` asynchronously fetches
    /// them and retries compilation once.
    CompileFold,
    /// Active ONLY inside `ProjectionExec` / `SelectionExec` / `SetExecutor` after async prefetch
    /// completes: serves cached digests (missing entries return empty -> JSON `null`), or surfaces
    /// any prefetch error (`context deadline exceeded` / internal SQL error).
    Armed,
}

#[derive(Default)]
struct PrefetchedSqlDigestsInner {
    mode: SqlDigestPrefetchMode,
    /// Maps digest -> `Some(digest_text)` when found or `None` when confirmed absent.
    resolved: HashMap<String, Option<String>>,
    /// True once a full-snapshot prefetch (`statements_summary*` + `cluster_statements_summary*`)
    /// has succeeded for the current statement.
    full_snapshot_loaded: bool,
    /// Constant-folding cache misses recorded during `CompileFold` (specific digests).
    pending: BTreeSet<String>,
    /// True if `CompileFold` encountered a constant array larger than `fetch_all_limit` (512).
    pending_full_snapshot: bool,
    /// Non-KILL error from the most recent async prefetch (timeout or internal SQL error).
    last_error: Option<Error>,
    /// True when compile-time prefetch recorded a timeout error that execution must surface once
    /// without re-running the timed-out internal query.
    preserve_compile_error: bool,
    /// Statement memory tracker for accounting cached digest strings.
    mem_tracker: Option<Arc<Tracker>>,
    /// Heap bytes currently charged to `mem_tracker`.
    accounted_bytes: i64,
}

/// Per-entry overhead estimate (HashMap bucket + String headers + Option discriminant).
const DIGEST_CACHE_ENTRY_OVERHEAD: usize = 64;

fn entry_mem_bytes(key: &str, val: Option<&str>) -> i64 {
    (key.len() + val.map_or(0, str::len) + DIGEST_CACHE_ENTRY_OVERHEAD) as i64
}

/// Statement-scoped cache bridging asynchronous `exec_restricted_sql_async` prefetch and
/// synchronous `TIDB_DECODE_SQL_DIGESTS` expression evaluation (`#1526`).
// glue: non-blocking statement-scoped SQL digest cache for TIDB_DECODE_SQL_DIGESTS (#1526)
#[derive(Default)]
pub struct PrefetchedSqlDigests {
    inner: RwLock<PrefetchedSqlDigestsInner>,
}

/// RAII guard restoring [`PrefetchedSqlDigests`]'s previous [`SqlDigestPrefetchMode`] on drop.
// glue: RAII mode guard for PrefetchedSqlDigests (#1526)
pub struct SqlDigestModeGuard {
    cache: Arc<PrefetchedSqlDigests>,
    prev: SqlDigestPrefetchMode,
}

impl Drop for SqlDigestModeGuard {
    fn drop(&mut self) {
        self.cache.set_mode(self.prev);
    }
}

impl Drop for PrefetchedSqlDigests {
    fn drop(&mut self) {
        let mut inner = self.inner.write();
        if let Some(tracker) = &inner.mem_tracker
            && inner.accounted_bytes > 0
        {
            let _ = tracker.consume(-inner.accounted_bytes);
            inner.accounted_bytes = 0;
        }
    }
}

impl PrefetchedSqlDigests {
    /// Creates an empty unarmed digest cache.
    // glue: constructor for PrefetchedSqlDigests (#1526)
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches (or swaps) the statement memory tracker, transferring any currently accounted bytes.
    // glue: statement memory tracker attachment for PrefetchedSqlDigests (#1526)
    pub fn set_mem_tracker(&self, tracker: Option<Arc<Tracker>>) {
        let mut inner = self.inner.write();
        let same = match (&inner.mem_tracker, &tracker) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if same {
            return;
        }
        let bytes = inner.accounted_bytes;
        if let Some(old) = &inner.mem_tracker
            && bytes > 0
        {
            let _ = old.consume(-bytes);
        }
        inner.mem_tracker = tracker;
        if let Some(new_t) = &inner.mem_tracker
            && bytes > 0
        {
            let _ = new_t.consume(bytes);
        }
    }

    /// Returns the current [`SqlDigestPrefetchMode`].
    // glue: mode getter for PrefetchedSqlDigests (#1526)
    pub fn mode(&self) -> SqlDigestPrefetchMode {
        self.inner.read().mode
    }

    /// Sets the mode and returns the previous mode.
    // glue: mode setter for PrefetchedSqlDigests (#1526)
    pub fn set_mode(&self, mode: SqlDigestPrefetchMode) -> SqlDigestPrefetchMode {
        let mut inner = self.inner.write();
        std::mem::replace(&mut inner.mode, mode)
    }

    /// Enters `mode` and returns an RAII guard that restores the previous mode on drop.
    // glue: RAII mode transition for PrefetchedSqlDigests (#1526)
    pub fn enter_mode(self: &Arc<Self>, mode: SqlDigestPrefetchMode) -> SqlDigestModeGuard {
        let prev = self.set_mode(mode);
        SqlDigestModeGuard {
            cache: Arc::clone(self),
            prev,
        }
    }

    /// Clears all cached digests, pending requests, and errors, releasing accounted memory.
    // glue: statement reset helper for PrefetchedSqlDigests (#1526)
    pub fn clear(&self) {
        let mut inner = self.inner.write();
        if let Some(tracker) = &inner.mem_tracker
            && inner.accounted_bytes > 0
        {
            let _ = tracker.consume(-inner.accounted_bytes);
        }
        inner.accounted_bytes = 0;
        inner.mode = SqlDigestPrefetchMode::Unarmed;
        inner.resolved.clear();
        inner.full_snapshot_loaded = false;
        inner.pending.clear();
        inner.pending_full_snapshot = false;
        inner.last_error = None;
        inner.preserve_compile_error = false;
    }

    /// Clears `last_error` before a new chunk prefetch while preserving resolved entries.
    // glue: per-chunk error reset for PrefetchedSqlDigests (#1526)
    pub fn clear_error(&self) {
        let mut inner = self.inner.write();
        inner.last_error = None;
        inner.preserve_compile_error = false;
    }

    /// Reports whether `last_error` is a deadline timeout (`context deadline exceeded`).
    // glue: compile-time timeout check for PrefetchedSqlDigests (#1526)
    pub fn has_timeout_error(&self) -> bool {
        self.inner
            .read()
            .last_error
            .as_ref()
            .is_some_and(|e| e.error() == b"context deadline exceeded")
    }

    /// Marks the currently recorded compile-time error to be preserved for the immediately
    /// following execution phase without re-running the timed-out query.
    // glue: preserve compile-time timeout error across handoff to executor (#1526)
    pub fn mark_preserve_compile_error(&self) {
        self.inner.write().preserve_compile_error = true;
    }

    /// Consumes the `preserve_compile_error` flag (returning `true` once if execution should
    /// immediately surface the compile-time timeout error without re-fetching).
    // glue: consume compile-time timeout error preservation flag (#1526)
    pub fn take_preserve_compile_error(&self) -> bool {
        std::mem::take(&mut self.inner.write().preserve_compile_error)
    }

    /// Reports whether a full-snapshot prefetch has already completed for this statement.
    // glue: full-snapshot check for PrefetchedSqlDigests (#1526)
    pub fn is_full_snapshot_loaded(&self) -> bool {
        self.inner.read().full_snapshot_loaded
    }

    /// Reports whether `digest` is already resolved (either found, confirmed absent, or covered
    /// by a completed full snapshot).
    // glue: cache-hit check for PrefetchedSqlDigests (#1526)
    pub fn is_resolved(&self, digest: &str) -> bool {
        let inner = self.inner.read();
        inner.full_snapshot_loaded || inner.resolved.contains_key(digest)
    }

    /// Drains compile-time pending misses: `(missing_digests, need_full_snapshot)`.
    // glue: compile-time pending drain for Session compile retry (#1526)
    pub fn take_pending(&self) -> (Vec<String>, bool) {
        let mut inner = self.inner.write();
        let full = std::mem::take(&mut inner.pending_full_snapshot);
        let digests = std::mem::take(&mut inner.pending).into_iter().collect();
        (digests, full)
    }

    /// Records the results of a targeted async prefetch, charging net heap bytes to `mem_tracker`.
    // glue: targeted prefetch result recorder with memory accounting (#1526)
    pub fn record_results(
        &self,
        requested: &[String],
        found: HashMap<String, String>,
    ) -> Result<(), Error> {
        let mut inner = self.inner.write();
        let mut delta: i64 = 0;
        for (k, v) in found {
            let add_bytes = entry_mem_bytes(&k, Some(&v));
            let old_bytes = inner
                .resolved
                .get(&k)
                .map_or(0, |old| entry_mem_bytes(&k, old.as_deref()));
            delta += add_bytes - old_bytes;
            inner.resolved.insert(k, Some(v));
        }
        if !inner.full_snapshot_loaded {
            for d in requested {
                if !inner.resolved.contains_key(d) {
                    delta += entry_mem_bytes(d, None);
                    inner.resolved.insert(d.clone(), None);
                }
            }
        }
        if delta != 0 {
            if let Some(tracker) = &inner.mem_tracker {
                tracker.consume(delta)?;
            }
            inner.accounted_bytes = (inner.accounted_bytes + delta).max(0);
        }
        inner.last_error = None;
        Ok(())
    }

    /// Records the results of a full-snapshot async prefetch, charging net heap bytes to `mem_tracker`.
    // glue: full-snapshot prefetch result recorder with memory accounting (#1526)
    pub fn record_full_snapshot(&self, found: HashMap<String, String>) -> Result<(), Error> {
        let mut inner = self.inner.write();
        let mut delta: i64 = 0;
        for (k, v) in found {
            let add_bytes = entry_mem_bytes(&k, Some(&v));
            let old_bytes = inner
                .resolved
                .get(&k)
                .map_or(0, |old| entry_mem_bytes(&k, old.as_deref()));
            delta += add_bytes - old_bytes;
            inner.resolved.insert(k, Some(v));
        }
        if delta != 0 {
            if let Some(tracker) = &inner.mem_tracker {
                tracker.consume(delta)?;
            }
            inner.accounted_bytes = (inner.accounted_bytes + delta).max(0);
        }
        inner.full_snapshot_loaded = true;
        inner.last_error = None;
        Ok(())
    }

    /// Records a non-KILL prefetch error (timeout or internal SQL error) to be surfaced by
    /// `tidb_decode_sql_digests_eval` with Go's exact error/warning semantics.
    // glue: prefetch error recorder for PrefetchedSqlDigests (#1526)
    pub fn record_error(&self, err: Error) {
        self.inner.write().last_error = Some(err);
    }

    /// Pure synchronous in-memory lookup backing [`PrefetchedOnlySqlExecutor`].
    /// Never performs I/O and never blocks on any async task.
    // glue: synchronous cache-only lookup for TIDB_DECODE_SQL_DIGESTS (#1526)
    pub fn lookup_sync(&self, args: &[String]) -> Result<Vec<Vec<String>>, Error> {
        // Fast path under read lock.
        {
            let inner = self.inner.read();
            if let Some(err) = &inner.last_error {
                return Err(err.clone());
            }
            match inner.mode {
                SqlDigestPrefetchMode::CompileFold => {
                    if !inner.full_snapshot_loaded {
                        if args.is_empty() || args.iter().any(|d| !inner.resolved.contains_key(d)) {
                            // Fall through to write lock to record pending misses.
                        } else {
                            return Ok(collect_cached_rows(&inner.resolved, args));
                        }
                    } else {
                        return Ok(collect_cached_rows(&inner.resolved, args));
                    }
                }
                SqlDigestPrefetchMode::Armed => {
                    return Ok(collect_cached_rows(&inner.resolved, args));
                }
                SqlDigestPrefetchMode::Unarmed => {
                    return Err(Error::plain("PrefetchedSqlDigests accessed while unarmed"));
                }
            }
        }

        // Write path: CompileFold cache miss only.
        let mut inner = self.inner.write();
        if let Some(err) = &inner.last_error {
            return Err(err.clone());
        }
        if inner.mode == SqlDigestPrefetchMode::CompileFold && !inner.full_snapshot_loaded {
            if args.is_empty() {
                inner.pending_full_snapshot = true;
                return Err(err_sql_digests_need_fetch());
            }
            let mut missed = false;
            for d in args {
                if !inner.resolved.contains_key(d) {
                    inner.pending.insert(d.clone());
                    missed = true;
                }
            }
            if missed {
                return Err(err_sql_digests_need_fetch());
            }
        }
        Ok(collect_cached_rows(&inner.resolved, args))
    }
}

fn collect_cached_rows(
    resolved: &HashMap<String, Option<String>>,
    args: &[String],
) -> Vec<Vec<String>> {
    if args.is_empty() {
        let mut rows = Vec::new();
        for (k, v) in resolved {
            if let Some(text) = v {
                rows.push(vec![k.clone(), text.clone()]);
            }
        }
        return rows;
    }
    let mut rows = Vec::with_capacity(args.len());
    for d in args {
        if let Some(Some(text)) = resolved.get(d) {
            rows.push(vec![d.clone(), text.clone()]);
        }
    }
    rows
}

/// Pure synchronous [`SQLExecutor`] backed exclusively by [`PrefetchedSqlDigests`].
/// Never blocks a Tokio worker thread or performs I/O (`#1526`).
// glue: synchronous in-memory SQLExecutor over PrefetchedSqlDigests (#1526)
pub struct PrefetchedOnlySqlExecutor(pub Arc<PrefetchedSqlDigests>);

impl SQLExecutor for PrefetchedOnlySqlExecutor {
    fn exec_restricted_sql(&self, _sql: &str, args: &[String]) -> Result<Vec<Vec<String>>, Error> {
        self.0.lookup_sync(args)
    }
}

/// Wrapper around an [`EvalContextRef`] that discards all warnings and notes emitted through
/// `WarnAppender`, `TypeContext`, or `errctx::Context` while pre-evaluating pure `arg0`
/// expressions for `TIDB_DECODE_SQL_DIGESTS` prefetch (`#1526`).
// glue: silent-warning EvalContext wrapper for side-effect-free arg0 prefetch (#1526)
pub struct SilentWarnEvalContext {
    inner: EvalContextRef,
    type_ctx: TypeContext,
    err_ctx: errctx::Context,
}

impl SilentWarnEvalContext {
    /// Creates a silent-warning wrapper over `inner`.
    // glue: constructor for SilentWarnEvalContext (#1526)
    pub fn new(inner: EvalContextRef) -> Self {
        let tc = inner.type_ctx();
        let type_ctx =
            tidb_types::context::new_context(tc.flags(), tc.location(), ignore_warn_appender());
        let ec = inner.err_ctx();
        let err_ctx = errctx::new_context_with_levels(ec.level_map(), ignore_warn_appender());
        Self {
            inner,
            type_ctx,
            err_ctx,
        }
    }
}

impl WarnAppender for SilentWarnEvalContext {
    fn append_warning(&self, _err: Error) {}
    fn append_note(&self, _msg: Error) {}
}

impl WarnHandler for SilentWarnEvalContext {
    fn warning_count(&self) -> i64 {
        0
    }
    fn truncate_warnings(&self, _start: i64) -> Vec<SQLWarn> {
        Vec::new()
    }
    fn copy_warnings(&self, dst: Vec<SQLWarn>) -> Vec<SQLWarn> {
        dst
    }
}

impl ParamValues for SilentWarnEvalContext {
    fn get_param_value(&self, idx: i64) -> Result<Datum, Error> {
        self.inner.get_param_value(idx)
    }
}

impl EvalContext for SilentWarnEvalContext {
    fn ctx_id(&self) -> u64 {
        self.inner.ctx_id()
    }
    fn sql_mode(&self) -> SQLMode {
        self.inner.sql_mode()
    }
    fn type_ctx(&self) -> TypeContext {
        self.type_ctx.clone()
    }
    fn type_ctx_ref(&self) -> std::borrow::Cow<'_, TypeContext> {
        std::borrow::Cow::Borrowed(&self.type_ctx)
    }
    fn err_ctx(&self) -> errctx::Context {
        self.err_ctx.clone()
    }
    fn location(&self) -> Arc<Location> {
        self.inner.location()
    }
    fn current_db(&self) -> String {
        self.inner.current_db()
    }
    fn current_time(&self) -> Result<Time, Error> {
        self.inner.current_time()
    }
    fn get_max_allowed_packet(&self) -> u64 {
        self.inner.get_max_allowed_packet()
    }
    fn get_tidb_redact_log(&self) -> String {
        self.inner.get_tidb_redact_log()
    }
    fn get_default_week_format_mode(&self) -> String {
        self.inner.get_default_week_format_mode()
    }
    fn get_div_precision_increment(&self) -> i64 {
        self.inner.get_div_precision_increment()
    }
    fn get_user_vars_reader(&self) -> UserVarsReaderRef {
        self.inner.get_user_vars_reader()
    }
    fn get_optional_prop_set(&self) -> OptionalEvalPropKeySet {
        self.inner.get_optional_prop_set()
    }
    fn get_optional_prop_provider(
        &self,
        key: OptionalEvalPropKey,
    ) -> Option<OptionalEvalPropProviderRef> {
        self.inner.get_optional_prop_provider(key)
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
