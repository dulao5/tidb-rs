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
    BuildContext, EvalContext, EvalContextRef, ExprContext, ExprContextRef, MysqlRngRef,
    OptPropSQLExecutor, OptionalEvalPropDesc, OptionalEvalPropKey, OptionalEvalPropKeySet,
    OptionalEvalPropProvider, OptionalEvalPropProviderRef, ParamValues,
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

    /// Optional `O(|digests|)` synchronous digest-resolution fast path for in-memory prefetched
    /// caches (`#1526`). Returns `Some(res)` when handled directly without materializing the full
    /// `statements_summary` table per row, or `None` to fall back to [`Self::exec_restricted_sql`].
    // glue: O(|row_digests|) prefetched fast path for SQLDigestTextRetriever (#1526)
    fn resolve_prefetched_digests(
        &self,
        _digests: &mut HashMap<String, String>,
        _fetch_all_limit: usize,
        _include_global: bool,
    ) -> Option<Result<(), Error>> {
        None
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

#[derive(Default)]
struct PrefetchedSqlDigestsInner {
    /// True ONLY on the base session compile-time cache (`new_compile_only`): outside
    /// `compile_fold`, synchronous lookups fail loudly instead of silently returning empty results
    /// (`#1526` PR-2). Per-operator caches created via `PrefetchedSqlDigests::new()` set this to
    /// `false` and serve only their own [`ArmedSqlDigestEvalContext`].
    require_compile_fold: bool,
    /// True ONLY while `Compiler::compile` runs constant folding (single-threaded, before any
    /// executor exists). Never used for executor arming — each arming operator wraps its own
    /// [`ArmedSqlDigestEvalContext`] around a private [`PrefetchedSqlDigests`] instance.
    compile_fold: bool,
    /// True once local `statements_summary[_history]` has been fetched into this cache.
    local_loaded: bool,
    /// Unfiltered rows of `information_schema.statements_summary` (Go `UNION` branch 1).
    local_summary: HashMap<String, String>,
    /// Precomputed keys in `local_summary` whose `digest_text` is empty (e.g. the evicted `""`
    /// row), computed once at `record_snapshot` so per-row checks never scan `local_summary`.
    local_empty_summary_keys: Vec<String>,
    /// Rows of `information_schema.statements_summary_history` (Go `UNION` branch 2).
    local_history: HashMap<String, String>,
    /// True once `cluster_statements_summary[_history]` has been fetched into this cache.
    cluster_loaded: bool,
    /// Unfiltered rows of `information_schema.cluster_statements_summary` (Go `UNION` branch 1).
    cluster_summary: HashMap<String, String>,
    /// Rows of `information_schema.cluster_statements_summary_history` (Go `UNION` branch 2).
    cluster_history: HashMap<String, String>,
    /// Per-call deduplicated digest sets recorded during `compile_fold` misses.
    pending_rows: Vec<BTreeSet<String>>,
    /// True if `compile_fold` encountered an array larger than `fetch_all_limit` (512).
    pending_full_snapshot: bool,
    /// Error from the async prefetch (timeout or internal SQL error).
    last_error: Option<Error>,
    /// True when compile-time prefetch recorded a timeout error that execution must surface once
    /// without re-running the timed-out internal query.
    preserve_compile_error: bool,
    /// Statement memory tracker for accounting cached digest strings.
    mem_tracker: Option<Arc<Tracker>>,
    /// Heap bytes currently charged to `mem_tracker`.
    accounted_bytes: i64,
}

/// Per-entry overhead estimate (HashMap bucket + String headers).
const DIGEST_CACHE_ENTRY_OVERHEAD: usize = 64;

fn map_mem_bytes(m: &HashMap<String, String>) -> i64 {
    m.iter()
        .map(|(k, v)| (k.len() + v.len() + DIGEST_CACHE_ENTRY_OVERHEAD) as i64)
        .sum()
}

fn total_cache_bytes(inner: &PrefetchedSqlDigestsInner) -> i64 {
    map_mem_bytes(&inner.local_summary)
        + map_mem_bytes(&inner.local_history)
        + map_mem_bytes(&inner.cluster_summary)
        + map_mem_bytes(&inner.cluster_history)
}

/// Per-operator (or compile-time) cache bridging asynchronous `exec_restricted_sql_async` prefetch
/// and synchronous `TIDB_DECODE_SQL_DIGESTS` expression evaluation (`#1526`).
///
/// Separate `summary` (unfiltered `UNION` branch 1) and `history` (filtered `UNION` branch 2) maps
/// let `SQLDigestTextRetriever::retrieve_local` / `retrieve_global` observe Go v8.5.8's exact
/// per-row `len(queryResult) == len(SQLDigestsMap)` result (`#1630`).
// glue: non-blocking per-operator SQL digest cache for TIDB_DECODE_SQL_DIGESTS (#1526)
#[derive(Default)]
pub struct PrefetchedSqlDigests {
    inner: RwLock<PrefetchedSqlDigestsInner>,
}

/// RAII guard restoring `compile_fold = false` on drop after `Compiler::compile` finishes.
// glue: RAII compile-fold guard for PrefetchedSqlDigests (#1526)
pub struct SqlDigestCompileFoldGuard {
    cache: Arc<PrefetchedSqlDigests>,
    prev: bool,
}

impl Drop for SqlDigestCompileFoldGuard {
    fn drop(&mut self) {
        self.cache.inner.write().compile_fold = self.prev;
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
    /// Creates an empty per-operator digest cache.
    // glue: constructor for PrefetchedSqlDigests (#1526)
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a compile-time-only digest cache for the base `SessionEvalContext`: lookups outside
    /// `enter_compile_fold` fail loudly (`TIDB_DECODE_SQL_DIGESTS evaluated without async prefetch`)
    /// so any operator that forgets to wrap its own [`ArmedSqlDigestEvalContext`] fails explicitly
    /// instead of silently returning empty results (`#1526` PR-2).
    // glue: compile-only base session cache constructor for PrefetchedSqlDigests (#1526)
    pub fn new_compile_only() -> Self {
        Self {
            inner: RwLock::new(PrefetchedSqlDigestsInner {
                require_compile_fold: true,
                ..PrefetchedSqlDigestsInner::default()
            }),
        }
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

    /// Reports whether compile-time constant folding is currently active on this cache.
    // glue: compile-fold predicate for base SessionEvalContext sql_executor_prop (#1526)
    pub fn is_compile_fold_active(&self) -> bool {
        self.inner.read().compile_fold
    }

    /// Activates compile-time constant folding until the returned guard is dropped.
    // glue: RAII compile-fold transition for Session::compile_stmt (#1526)
    pub fn enter_compile_fold(self: &Arc<Self>) -> SqlDigestCompileFoldGuard {
        let mut inner = self.inner.write();
        let prev = std::mem::replace(&mut inner.compile_fold, true);
        SqlDigestCompileFoldGuard {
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
        inner.compile_fold = false;
        inner.local_loaded = false;
        inner.local_summary.clear();
        inner.local_empty_summary_keys.clear();
        inner.local_history.clear();
        inner.cluster_loaded = false;
        inner.cluster_summary.clear();
        inner.cluster_history.clear();
        inner.pending_rows.clear();
        inner.pending_full_snapshot = false;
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

    /// Marks the currently recorded compile-time error to be handed off once to the first
    /// executing operator without re-running the timed-out query.
    // glue: preserve compile-time timeout error across handoff to executor (#1526)
    pub fn mark_preserve_compile_error(&self) {
        self.inner.write().preserve_compile_error = true;
    }

    /// Atomically takes a preserved compile-time timeout error, if any, without mutating any
    /// executor's own cache.
    // glue: consume compile-time timeout error handoff (#1526)
    pub fn take_preserved_compile_error(&self) -> Option<Error> {
        let mut inner = self.inner.write();
        if std::mem::take(&mut inner.preserve_compile_error) {
            inner.last_error.clone()
        } else {
            None
        }
    }

    /// Drains compile-time pending misses: `(per_call_digest_sets, need_full_snapshot)`.
    // glue: compile-time pending drain for Session compile retry (#1526)
    pub fn take_pending(&self) -> (Vec<BTreeSet<String>>, bool) {
        let mut inner = self.inner.write();
        let full = std::mem::take(&mut inner.pending_full_snapshot);
        let rows = std::mem::take(&mut inner.pending_rows);
        (rows, full)
    }

    /// Stores the fetched local (and optional cluster) `summary` + `history` tables into this
    /// cache, accounting net heap bytes to `mem_tracker`.
    // glue: Go-exact summary/history snapshot recorder with memory accounting (#1526)
    pub fn record_snapshot(
        &self,
        local_summary: HashMap<String, String>,
        local_history: HashMap<String, String>,
        cluster: Option<(HashMap<String, String>, HashMap<String, String>)>,
    ) -> Result<(), Error> {
        let mut inner = self.inner.write();
        let old_bytes = inner.accounted_bytes;
        inner.local_empty_summary_keys = local_summary
            .iter()
            .filter(|(_, v)| v.is_empty())
            .map(|(k, _)| k.clone())
            .collect();
        inner.local_summary = local_summary;
        inner.local_history = local_history;
        inner.local_loaded = true;
        if let Some((cs, ch)) = cluster {
            inner.cluster_summary = cs;
            inner.cluster_history = ch;
            inner.cluster_loaded = true;
        } else {
            inner.cluster_summary.clear();
            inner.cluster_history.clear();
            inner.cluster_loaded = false;
        }
        let new_bytes = total_cache_bytes(&inner);
        let delta = new_bytes - old_bytes;
        if delta != 0 {
            if let Some(tracker) = &inner.mem_tracker {
                tracker.consume(delta)?;
            }
            inner.accounted_bytes = new_bytes;
        }
        inner.last_error = None;
        Ok(())
    }

    /// Records a prefetch error (timeout or internal SQL error) to be surfaced by
    /// `tidb_decode_sql_digests_eval` with Go's exact error/warning semantics.
    // glue: prefetch error recorder for PrefetchedSqlDigests (#1526)
    pub fn record_error(&self, err: Error) {
        self.inner.write().last_error = Some(err);
    }

    /// Resolves `digests` in-place in `O(|digests|)` time without materializing or copying
    /// `local_summary` / `cluster_summary` per row, matching Go v8.5.8 `RetrieveLocal` +
    /// `RetrieveGlobal` (`pkg/expression/util.go:1856-1929`, `#1526`, `#1630`).
    ///
    /// - When `digests.len() <= fetch_all_limit` and `local_summary.len() + history_only ==
    ///   digests.len()`, emulates Go's `r.SQLDigestsMap = queryResult` replacement by removing
    ///   absent input digests so `RetrieveGlobal` does not backfill them from cluster tables.
    /// - During `compile_fold`, records cache misses into `pending_rows` / `pending_full_snapshot`
    ///   and returns [`err_sql_digests_need_fetch`].
    // glue: O(|row_digests|) Go-exact synchronous digest resolver for TIDB_DECODE_SQL_DIGESTS (#1526)
    pub fn resolve_digests_sync(
        &self,
        digests: &mut HashMap<String, String>,
        fetch_all_limit: usize,
        include_global: bool,
    ) -> Result<(), Error> {
        {
            let inner = self.inner.read();
            if inner.require_compile_fold && !inner.compile_fold {
                return Err(Error::plain(
                    "TIDB_DECODE_SQL_DIGESTS evaluated without async prefetch",
                ));
            }
            if let Some(err) = &inner.last_error {
                return Err(err.clone());
            }
            if digests.is_empty() {
                return Ok(());
            }
            if inner.compile_fold && !inner.local_loaded {
                // Fall through to write lock to record compile-time pending miss.
            } else {
                let m = digests.len();
                let over_limit = m > fetch_all_limit;
                let equal_len_replace = !over_limit && {
                    let history_only = digests
                        .keys()
                        .filter(|d| {
                            !inner.local_summary.contains_key(d.as_str())
                                && inner.local_history.contains_key(d.as_str())
                        })
                        .count();
                    inner.local_summary.len() + history_only == m
                };

                // In compile_fold, if a second constant call needs cluster fallback that was not
                // fetched yet, request a compile retry rather than serving an unloaded cluster map.
                let need_cluster_compile_retry = include_global
                    && inner.compile_fold
                    && !inner.cluster_loaded
                    && if equal_len_replace {
                        inner.local_empty_summary_keys.iter().any(|k| {
                            !(digests.contains_key(k.as_str())
                                && inner
                                    .local_history
                                    .get(k.as_str())
                                    .is_some_and(|v| !v.is_empty()))
                        }) || digests.keys().any(|d| {
                            !inner.local_summary.contains_key(d.as_str())
                                && inner
                                    .local_history
                                    .get(d.as_str())
                                    .is_some_and(String::is_empty)
                        })
                    } else {
                        digests.keys().any(|d| {
                            lookup_split_value(&inner.local_summary, &inner.local_history, d)
                                .is_none_or(str::is_empty)
                        })
                    };

                if !need_cluster_compile_retry {
                    if equal_len_replace {
                        // Go `util.go:1873-1876`: `r.SQLDigestsMap = queryResult` drops input
                        // digests absent from local `summary ∪ (history ∩ args)`.
                        digests.retain(|d, _| {
                            inner.local_summary.contains_key(d.as_str())
                                || inner.local_history.contains_key(d.as_str())
                        });
                        for (d, val) in digests.iter_mut() {
                            if let Some(lv) =
                                lookup_split_value(&inner.local_summary, &inner.local_history, d)
                                && !lv.is_empty()
                            {
                                *val = lv.to_owned();
                                continue;
                            }
                            if include_global
                                && let Some(cv) = lookup_split_value(
                                    &inner.cluster_summary,
                                    &inner.cluster_history,
                                    d,
                                )
                                && !cv.is_empty()
                            {
                                *val = cv.to_owned();
                            }
                        }
                    } else {
                        for (d, val) in digests.iter_mut() {
                            if !val.is_empty() {
                                continue;
                            }
                            if let Some(lv) =
                                lookup_split_value(&inner.local_summary, &inner.local_history, d)
                                && !lv.is_empty()
                            {
                                *val = lv.to_owned();
                                continue;
                            }
                            if include_global
                                && let Some(cv) = lookup_split_value(
                                    &inner.cluster_summary,
                                    &inner.cluster_history,
                                    d,
                                )
                                && !cv.is_empty()
                            {
                                *val = cv.to_owned();
                            }
                        }
                    }
                    return Ok(());
                }
            }
        }

        // Write path: compile_fold cache miss only.
        let mut inner = self.inner.write();
        if inner.require_compile_fold && !inner.compile_fold {
            return Err(Error::plain(
                "TIDB_DECODE_SQL_DIGESTS evaluated without async prefetch",
            ));
        }
        if let Some(err) = &inner.last_error {
            return Err(err.clone());
        }
        if inner.compile_fold {
            if digests.len() > fetch_all_limit {
                inner.pending_full_snapshot = true;
            } else {
                inner.pending_rows.push(digests.keys().cloned().collect());
            }
            return Err(err_sql_digests_need_fetch());
        }
        Ok(())
    }

    /// Pure synchronous in-memory lookup backing [`PrefetchedOnlySqlExecutor`].
    /// Never performs I/O and never blocks on any async task.
    ///
    /// Returns the union of ALL rows from branch 1 (`summary`, unfiltered) and matching rows from
    /// branch 2 (`history`, filtered by `args` unless `args.is_empty()`), matching Go
    /// `SQLDigestTextRetriever.runFetchDigestQuery` (`pkg/expression/util.go:1819-1839`).
    // glue: synchronous cache-only lookup for TIDB_DECODE_SQL_DIGESTS (#1526)
    pub fn lookup_sync(&self, sql: &str, args: &[String]) -> Result<Vec<Vec<String>>, Error> {
        let query_global = sql.contains("cluster_statements_summary");
        // Fast path under read lock.
        {
            let inner = self.inner.read();
            if inner.require_compile_fold && !inner.compile_fold {
                return Err(Error::plain(
                    "TIDB_DECODE_SQL_DIGESTS evaluated without async prefetch",
                ));
            }
            if let Some(err) = &inner.last_error {
                return Err(err.clone());
            }
            if inner.compile_fold {
                let loaded = if query_global {
                    inner.cluster_loaded
                } else {
                    inner.local_loaded
                };
                if !loaded {
                    // Fall through to write lock to record compile-time pending miss.
                } else if query_global {
                    return Ok(collect_union_rows(
                        &inner.cluster_summary,
                        &inner.cluster_history,
                        args,
                    ));
                } else {
                    return Ok(collect_union_rows(
                        &inner.local_summary,
                        &inner.local_history,
                        args,
                    ));
                }
            } else if query_global {
                return Ok(collect_union_rows(
                    &inner.cluster_summary,
                    &inner.cluster_history,
                    args,
                ));
            } else {
                return Ok(collect_union_rows(
                    &inner.local_summary,
                    &inner.local_history,
                    args,
                ));
            }
        }

        // Write path: compile_fold cache miss only.
        let mut inner = self.inner.write();
        if inner.require_compile_fold && !inner.compile_fold {
            return Err(Error::plain(
                "TIDB_DECODE_SQL_DIGESTS evaluated without async prefetch",
            ));
        }
        if let Some(err) = &inner.last_error {
            return Err(err.clone());
        }
        if inner.compile_fold {
            if args.is_empty() {
                inner.pending_full_snapshot = true;
            } else {
                inner.pending_rows.push(args.iter().cloned().collect());
            }
            return Err(err_sql_digests_need_fetch());
        }
        if query_global {
            Ok(collect_union_rows(
                &inner.cluster_summary,
                &inner.cluster_history,
                args,
            ))
        } else {
            Ok(collect_union_rows(
                &inner.local_summary,
                &inner.local_history,
                args,
            ))
        }
    }
}

fn lookup_split_value<'a>(
    summary: &'a HashMap<String, String>,
    history: &'a HashMap<String, String>,
    digest: &str,
) -> Option<&'a str> {
    let s = summary.get(digest).map(String::as_str);
    let h = history.get(digest).map(String::as_str);
    match (s, h) {
        (Some(sv), Some(hv)) => Some(if !sv.is_empty() { sv } else { hv }),
        (Some(sv), None) => Some(sv),
        (None, Some(hv)) => Some(hv),
        (None, None) => None,
    }
}

/// Emulates Go `runFetchDigestQuery`: all rows from `summary` (unfiltered branch 1) unioned with
/// `history` rows matching `args` (or all of `history` when `args` is empty).
fn collect_union_rows(
    summary: &HashMap<String, String>,
    history: &HashMap<String, String>,
    args: &[String],
) -> Vec<Vec<String>> {
    let mut merged: HashMap<&str, &str> = HashMap::with_capacity(summary.len() + args.len());
    for (k, v) in summary {
        merged.insert(k.as_str(), v.as_str());
    }
    if args.is_empty() {
        for (k, v) in history {
            merged
                .entry(k.as_str())
                .and_modify(|existing| {
                    if existing.is_empty() && !v.is_empty() {
                        *existing = v.as_str();
                    }
                })
                .or_insert(v.as_str());
        }
    } else {
        for d in args {
            if let Some(v) = history.get(d) {
                merged
                    .entry(d.as_str())
                    .and_modify(|existing| {
                        if existing.is_empty() && !v.is_empty() {
                            *existing = v.as_str();
                        }
                    })
                    .or_insert(v.as_str());
            }
        }
    }
    merged
        .into_iter()
        .map(|(k, v)| vec![k.to_owned(), v.to_owned()])
        .collect()
}

/// Pure synchronous [`SQLExecutor`] backed exclusively by [`PrefetchedSqlDigests`].
/// Never blocks a Tokio worker thread or performs I/O (`#1526`).
// glue: synchronous in-memory SQLExecutor over PrefetchedSqlDigests (#1526)
pub struct PrefetchedOnlySqlExecutor(pub Arc<PrefetchedSqlDigests>);

impl SQLExecutor for PrefetchedOnlySqlExecutor {
    fn exec_restricted_sql(&self, sql: &str, args: &[String]) -> Result<Vec<Vec<String>>, Error> {
        self.0.lookup_sync(sql, args)
    }

    fn resolve_prefetched_digests(
        &self,
        digests: &mut HashMap<String, String>,
        fetch_all_limit: usize,
        include_global: bool,
    ) -> Option<Result<(), Error>> {
        Some(
            self.0
                .resolve_digests_sync(digests, fetch_all_limit, include_global),
        )
    }
}

/// Per-operator [`EvalContext`] wrapper that overrides ONLY `OptPropSQLExecutor` with a
/// [`PrefetchedOnlySqlExecutor`] backed by this operator's own [`PrefetchedSqlDigests`] cache
/// (`#1526`).
///
/// Because the base `SessionEvalContext` is never mutated, concurrent operators (e.g. parallel
/// `UnionExec` branches or a sibling `HashJoin`) cannot race on arming state or overwrite each
/// other's prefetch errors.
// glue: per-operator EvalContext wrapper arming OptPropSQLExecutor without shared state (#1526)
pub struct ArmedSqlDigestEvalContext {
    inner: EvalContextRef,
    provider: OptionalEvalPropProviderRef,
}

impl ArmedSqlDigestEvalContext {
    /// Wraps `inner`, binding `OptPropSQLExecutor` strictly to `cache`.
    // glue: constructor for ArmedSqlDigestEvalContext (#1526)
    pub fn new(inner: EvalContextRef, cache: Arc<PrefetchedSqlDigests>) -> Self {
        let provider: OptionalEvalPropProviderRef =
            Arc::new(SQLExecutorPropProvider(Arc::new(move || {
                Ok(Arc::new(PrefetchedOnlySqlExecutor(Arc::clone(&cache))) as SQLExecutorRef)
            })));
        Self { inner, provider }
    }
}

impl WarnAppender for ArmedSqlDigestEvalContext {
    fn append_warning(&self, err: Error) {
        self.inner.append_warning(err);
    }
    fn append_note(&self, msg: Error) {
        self.inner.append_note(msg);
    }
}

impl WarnHandler for ArmedSqlDigestEvalContext {
    fn warning_count(&self) -> i64 {
        self.inner.warning_count()
    }
    fn truncate_warnings(&self, start: i64) -> Vec<SQLWarn> {
        self.inner.truncate_warnings(start)
    }
    fn copy_warnings(&self, dst: Vec<SQLWarn>) -> Vec<SQLWarn> {
        self.inner.copy_warnings(dst)
    }
}

impl ParamValues for ArmedSqlDigestEvalContext {
    fn get_param_value(&self, idx: i64) -> Result<Datum, Error> {
        self.inner.get_param_value(idx)
    }
}

impl EvalContext for ArmedSqlDigestEvalContext {
    fn ctx_id(&self) -> u64 {
        self.inner.ctx_id()
    }
    fn sql_mode(&self) -> SQLMode {
        self.inner.sql_mode()
    }
    fn type_ctx(&self) -> TypeContext {
        self.inner.type_ctx()
    }
    fn type_ctx_ref(&self) -> std::borrow::Cow<'_, TypeContext> {
        self.inner.type_ctx_ref()
    }
    fn err_ctx(&self) -> errctx::Context {
        self.inner.err_ctx()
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
        self.inner.get_optional_prop_set().add(OptPropSQLExecutor)
    }
    fn get_optional_prop_provider(
        &self,
        key: OptionalEvalPropKey,
    ) -> Option<OptionalEvalPropProviderRef> {
        if key == OptPropSQLExecutor {
            return Some(Arc::clone(&self.provider));
        }
        self.inner.get_optional_prop_provider(key)
    }
}

/// Per-operator [`ExprContext`] wrapper whose [`BuildContext::get_eval_ctx`] returns an
/// [`ArmedSqlDigestEvalContext`] bound strictly to that operator's private [`PrefetchedSqlDigests`]
/// cache (`#1526` PR-2). Used by builders that take `ExprContextRef` (`AggBuildEnv`, `SortExec`,
/// `WindowExec`, `UnionScanExec`).
// glue: per-operator ExprContext wrapper returning ArmedSqlDigestEvalContext (#1526)
pub struct ArmedSqlDigestExprContext {
    inner: ExprContextRef,
    armed_eval_ctx: EvalContextRef,
}

impl ArmedSqlDigestExprContext {
    /// Wraps `inner` so `get_eval_ctx()` yields an [`ArmedSqlDigestEvalContext`] backed by `cache`.
    // glue: constructor for ArmedSqlDigestExprContext (#1526)
    pub fn new(inner: ExprContextRef, cache: Arc<PrefetchedSqlDigests>) -> Self {
        let armed_eval_ctx: EvalContextRef =
            Arc::new(ArmedSqlDigestEvalContext::new(inner.get_eval_ctx(), cache));
        Self {
            inner,
            armed_eval_ctx,
        }
    }
}

impl BuildContext for ArmedSqlDigestExprContext {
    fn get_eval_ctx(&self) -> EvalContextRef {
        Arc::clone(&self.armed_eval_ctx)
    }
    fn get_charset_info(&self) -> (String, String) {
        self.inner.get_charset_info()
    }
    fn get_default_collation_for_utf8mb4(&self) -> String {
        self.inner.get_default_collation_for_utf8mb4()
    }
    fn get_block_encryption_mode(&self) -> String {
        self.inner.get_block_encryption_mode()
    }
    fn get_sysdate_is_now(&self) -> bool {
        self.inner.get_sysdate_is_now()
    }
    fn get_noop_funcs_mode(&self) -> i64 {
        self.inner.get_noop_funcs_mode()
    }
    fn rng(&self) -> MysqlRngRef {
        self.inner.rng()
    }
    fn is_use_cache(&self) -> bool {
        self.inner.is_use_cache()
    }
    fn set_skip_plan_cache(&self, reason: &str) {
        self.inner.set_skip_plan_cache(reason);
    }
    fn alloc_plan_column_id(&self) -> i64 {
        self.inner.alloc_plan_column_id()
    }
    fn is_in_null_reject_check(&self) -> bool {
        self.inner.is_in_null_reject_check()
    }
    fn is_constant_propagate_check(&self) -> bool {
        self.inner.is_constant_propagate_check()
    }
    fn connection_id(&self) -> u64 {
        self.inner.connection_id()
    }
    fn is_readonly_user_var(&self, name: &str) -> bool {
        self.inner.is_readonly_user_var(name)
    }
}

impl ExprContext for ArmedSqlDigestExprContext {
    fn get_windowing_use_high_precision(&self) -> bool {
        self.inner.get_windowing_use_high_precision()
    }
    fn get_group_concat_max_len(&self) -> u64 {
        self.inner.get_group_concat_max_len()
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
