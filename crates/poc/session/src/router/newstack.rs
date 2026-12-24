//! The real [`NewStack`]: a `tidb_session::Session` and the glue between its results and the
//! MySQL protocol responses of the PoC's connection loop.
//!
//! The session runs `ExecuteStmt` (VS1-14 part 1), whose planner is still a boundary stub,
//! so every statement falls back (or, in `strict` mode, reports 1235). Prepared statements
//! go through the session's `PrepareStmt` and the prepare executor (prepared-statement
//! planning, VS1-15), which pass the metadata lock of their tables (registered while
//! `PREPARE` runs, per Go, #252) and stop at the plan builder (D09.1, VS1-21).
//! The session's InfoSchema is the ported domain's (D06.5 part 1), which the PoC domain's
//! sync loop reloads at the PoC's own reload timestamps (VS1 plan §4.1).
//!
//! A statement that ran is answered here, never handed back to the router as `Blocked`
//! (VS1 plan §4.3): its rows are encoded by the port of Go's result writing (`tidb-server`,
//! D03.1 part 1: `writeResultSet` / `writeChunks`, `DumpTextRow` / `DumpBinaryRow`, column
//! definitions) into packets the PoC's connection sends as they are; the parameters of
//! `COM_STMT_EXECUTE` are decoded by Go's `parseBinaryParams` and `ExecBinaryParam`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_domain::{MinStartTsTracker, StartTsGuard};
use tidb_mysql_protocol::{
    ColumnDef, ColumnType, EncodedResultSet, OkInfo, Param, PreparedInfo, RawParams, Response,
};
use tidb_parser::ast;
use tidb_server::column::{Info, ResultEncoder, convert_column_info};
use tidb_server::conn::{ResultPackets, init_input_encoder_for_session, write_result_set_buffered};
use tidb_server::driver::QueryStmt;
use tidb_server::driver_tidb::TiDBContext;
use tidb_server::resultset::ResultSet;
use tidb_session::exec_result::ExecStmtResult;
use tidb_session::{Dialect, Session};
use tidb_sessionctx::variable::error::ErrUnknownSystemVar;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::variable::ScopeGlobal;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_systable::sysvar_cache::SysVarCache;

use super::{BoxFut, NewPrepared, NewStack};

/// The global values of system variables for the new session (Go's `GlobalVarAccessor`,
/// which the session itself implements over the domain's sysvar cache): the loader's
/// [`SysVarCache`] of `mysql.global_variables` (`poc_domain::sysvar_loader`, D06.5 spec §8),
/// so that the new session sees the `SET GLOBAL`s made on Go TiDB. With `--new-stack=off`
/// the prototype's plan-cache decision reads it too; until the cache is first built it
/// reads [`ClusterGlobals::compiled_defaults`] (a cache built from an empty table: every
/// variable has its default; D13.1 spec known difference 13).
pub struct ClusterGlobals {
    cache: Arc<SysVarCache>,
    tidb_table: Option<Arc<RwLock<HashMap<String, String>>>>,
    domain: Option<Arc<tidb_domain::Domain>>,
    /// The session the type validation of a global value runs on (Go validates on the
    /// calling session, which the accessor cannot reach from inside it; made at the first
    /// read, D06.5 spec §8.2).
    scratch: Mutex<Option<Box<SessionVars>>>,
}

impl ClusterGlobals {
    /// The accessor over `cache` (shared by every session of the process).
    pub fn new(cache: Arc<SysVarCache>) -> ClusterGlobals {
        ClusterGlobals {
            cache,
            tidb_table: None,
            domain: None,
            scratch: Mutex::new(None),
        }
    }

    /// Attach a shared `mysql.tidb` table snapshot (`tidb_gc_*`).
    pub fn with_tidb_table(mut self, tidb_table: Arc<RwLock<HashMap<String, String>>>) -> Self {
        self.tidb_table = Some(tidb_table);
        self
    }

    /// Attach an optional shared `mysql.tidb` table snapshot (`tidb_gc_*`).
    pub(crate) fn with_tidb_table_opt(
        mut self,
        tidb_table: Option<Arc<RwLock<HashMap<String, String>>>>,
    ) -> Self {
        self.tidb_table = tidb_table;
        self
    }

    /// Attach an optional ported [`tidb_domain::Domain`] so `get_tidb_table_value` delegates
    /// through `Domain::get_tidb_table_value`.
    pub(crate) fn with_domain_opt(mut self, domain: Option<Arc<tidb_domain::Domain>>) -> Self {
        self.domain = domain;
        self
    }

    /// The accessor over a cache built from an empty `mysql.global_variables`: every variable
    /// has its compiled default (the off-mode plan-cache decision before the cache is first built,
    /// and the unit tests).
    pub fn compiled_defaults() -> ClusterGlobals {
        ClusterGlobals::new(compiled_defaults_cache())
    }

    /// The error of a read while the cache was never built (the loader has not read
    /// `mysql.global_variables` yet): the session that gets it stays on the PoC.
    fn not_loaded() -> Error {
        tidb_base::errors::new(
            "the global variables of the cluster are not loaded yet (mysql.global_variables)",
        )
    }
}

/// The process's cache built from an empty table (built once; no SetGlobal hook runs).
pub(crate) fn compiled_defaults_cache() -> Arc<SysVarCache> {
    static CACHE: std::sync::LazyLock<Arc<SysVarCache>> = std::sync::LazyLock::new(|| {
        let cache = SysVarCache::new();
        cache
            .rebuild(None, &mut || Ok(std::collections::HashMap::new()))
            .expect("a rebuild from an empty table does not fail");
        Arc::new(cache)
    });
    Arc::clone(&CACHE)
}

impl GlobalVarAccessor for ClusterGlobals {
    /// GetGlobalSysVar implements GlobalVarAccessor.GetGlobalSysVar interface.
    ///
    /// Go's `GetGlobalVar` rebuilds a cache that was never built and, when that fails or
    /// the variable has no entry, reads the table row (`getTableValue`), falling back to the
    /// default. Here the new session cannot block on TiKV: a cache that was never built is
    /// an error (the router keeps the session on the PoC), and a variable without an entry
    /// (a variable without global scope; a built cache has every global one) has its
    /// default, as Go's table read finds no row for it (D06.5 spec §8.2).
    // go: pkg/session/session.go session.GetGlobalSysVar L2 (no bootstrap branch; no rebuild or table read from a session, see the doc comment)
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        // log-skip: session.GetGlobalSysVar:1297 bootstrap/upgrade Initing branch does not apply to new session
        let Some(sv) = tidb_sessionctx::variable::get_sys_var(name) else {
            // It might be a recently unregistered sysvar. We should return unknown
            // since GetSysVar is the canonical version, but we can update the cache
            // so the next request doesn't attempt to load this.
            tidb_base::log_info!("sysvar does not exist. sysvar cache may be stale", "name" => name);
            return Err(ErrUnknownSystemVar.gen_with_stack_by_args(vec![name.to_owned().into()]));
        };
        // `domain.sys_var_cache()` swaps atomic `Arc`s on rebuild, while `SysVarCache` protects
        // its internal global/session `Arc` maps under its own `RwLock`; falling back to the
        // domain's latest cache when this session-captured cache still `needs_rebuild()` is
        // race-free and picks up the cluster rebuild without blocking on KV I/O.
        let sys_var = match &self.domain {
            Some(domain)
                if Arc::ptr_eq(&domain.sys_var_cache(), &self.cache)
                    || self.cache.needs_rebuild() =>
            {
                if domain.sys_var_cache().needs_rebuild() {
                    return Err(ClusterGlobals::not_loaded());
                }
                match domain.get_global_var(name) {
                    Ok(v) => v,
                    Err(_) => {
                        // The sysvar exists, but there is no cache entry yet.
                        tidb_base::log_info!("sysvar not in cache yet. sysvar cache may be stale", "name" => name);
                        return Ok(sv.value.clone());
                    }
                }
            }
            _ => {
                if self.cache.needs_rebuild() {
                    return Err(ClusterGlobals::not_loaded());
                }
                match self.cache.global_var(name) {
                    Ok(v) => v,
                    Err(_) => {
                        // The sysvar exists, but there is no cache entry yet.
                        tidb_base::log_info!("sysvar not in cache yet. sysvar cache may be stale", "name" => name);
                        return Ok(sv.value.clone());
                    }
                }
            }
        };
        // It might have been written from an earlier TiDB version, so we should do type
        // validation. If validation fails, we should return the default value.
        let mut scratch = self.scratch.lock();
        let vars = scratch.get_or_insert_with(|| {
            Box::new(SessionVars::new(Box::new(
                ClusterGlobals::new(Arc::clone(&self.cache))
                    .with_tidb_table_opt(self.tidb_table.clone())
                    .with_domain_opt(self.domain.clone()),
            )))
        });
        let (sys_var, err) = sv.validate_from_type(vars, &sys_var, ScopeGlobal);
        if err.is_err() {
            return Ok(sv.value.clone());
        }
        Ok(sys_var)
    }
    // glue: stand-in (the read-only node never writes global variables)
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Err(blocked("X", "SET GLOBAL in the new session"))
    }
    // glue: delegates through Domain::get_tidb_table_value when attached, else reads synced mysql.tidb snapshot
    fn get_tidb_table_value(&self, name: &str) -> Result<String, Error> {
        if let Some(domain) = &self.domain {
            return domain.get_tidb_table_value(name);
        }
        if let Some(table) = &self.tidb_table
            && let Some(val) = table.read().get(name).cloned()
        {
            return Ok(val);
        }
        Err(tidb_base::errors::new("empty result"))
    }
    // glue: stand-in (the read-only node never writes mysql.tidb)
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Err(blocked("X", "mysql.tidb in the new session"))
    }
    // glue: Domain.GetSessionCache through the accessor (after the loader's rebuild; a cache never built is an error, D06.5 spec §8.2)
    fn session_cache(&self) -> Option<Result<HashMap<String, String>, Error>> {
        // Same invariant as `get_global_sys_var`: `SysVarCache` protects its internal `Arc` maps
        // under its own `RwLock`, allowing lock-safe delegation when `self.cache` still `needs_rebuild()`.
        if let Some(domain) = &self.domain
            && (Arc::ptr_eq(&domain.sys_var_cache(), &self.cache) || self.cache.needs_rebuild())
        {
            return Some(
                domain
                    .get_session_cache()
                    .map_err(|_| ClusterGlobals::not_loaded()),
            );
        }
        if self.cache.needs_rebuild() {
            return Some(Err(ClusterGlobals::not_loaded()));
        }
        Some(Ok(self.cache.session_cache()))
    }
    // glue: SysVarSync::rebuild skips SetGlobal hooks (#539), so ScopeGlobal reads come from SysVarCache
    fn uses_cached_globals(&self) -> bool {
        true
    }
}

struct TrackedOracle<O = tidb_session::glue::StoreOracle> {
    inner: O,
    tracker: Arc<Mutex<Option<Arc<MinStartTsTracker>>>>,
    guards: Arc<Mutex<Vec<(u64, StartTsGuard)>>>,
    guards_dirty: Arc<std::sync::atomic::AtomicBool>,
}

impl<O: Oracle> TrackedOracle<O> {
    fn track_ts_future(&self, fut: TsFuture) -> TsFuture {
        let tracker = Arc::clone(&self.tracker);
        let guards = Arc::clone(&self.guards);
        let guards_dirty = Arc::clone(&self.guards_dirty);
        Box::pin(async move {
            let ts = fut.await?;
            let maybe_tracker = tracker.lock().clone();
            if let Some(t) = maybe_tracker
                && let Some(guard) = t.register(ts)
            {
                guards.lock().push((ts, guard));
                guards_dirty.store(true, Ordering::Release);
            }
            Ok(ts)
        })
    }
}

impl<O: Oracle> Oracle for TrackedOracle<O> {
    fn get_timestamp_async(&self, txn_scope: &str) -> TsFuture {
        self.track_ts_future(self.inner.get_timestamp_async(txn_scope))
    }

    fn get_timestamp_async_with_ctx(&self, ctx: &tidb_kv::Context, txn_scope: &str) -> TsFuture {
        self.track_ts_future(self.inner.get_timestamp_async_with_ctx(ctx, txn_scope))
    }

    fn get_low_resolution_timestamp_async(&self, txn_scope: &str) -> TsFuture {
        self.inner.get_low_resolution_timestamp_async(txn_scope)
    }

    fn set_low_resolution_timestamp_update_interval(
        &self,
        interval: std::time::Duration,
    ) -> Result<(), Error> {
        self.inner
            .set_low_resolution_timestamp_update_interval(interval)
    }

    fn validate_read_ts<'a>(
        &'a self,
        ctx: &'a tidb_kv::Context,
        read_ts: u64,
        is_stale_read: bool,
        txn_scope: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, ()> {
        self.inner
            .validate_read_ts(ctx, read_ts, is_stale_read, txn_scope)
    }

    // The stale read ts of `AS OF` expressions (`GetStaleTimestamp`): without this forward
    // the trait's default error makes `NOW()` in an `AS OF` fall back to the local clock.
    fn get_stale_timestamp(&self, txn_scope: &str, prev_second: u64) -> Result<u64, Error> {
        self.inner.get_stale_timestamp(txn_scope, prev_second)
    }
}

/// Prunes transient statement-level `StartTsGuard`s while retaining at most one guard for an
/// active transaction's `start_ts` (`keep_ts != 0`). When `keep_ts == 0` (no active transaction),
/// all guards are dropped immediately.
pub(crate) fn prune_ts_guards(guards: &Mutex<Vec<(u64, StartTsGuard)>>, keep_ts: u64) {
    let mut list = guards.lock();
    if keep_ts == 0 {
        list.clear();
        return;
    }
    let mut kept = false;
    list.retain(|(ts, _)| {
        if *ts == keep_ts && !kept {
            kept = true;
            true
        } else {
            false
        }
    });
}

pub struct ClearGuards {
    guards: Arc<Mutex<Vec<(u64, StartTsGuard)>>>,
    retained_txn_ts: Arc<AtomicU64>,
    guards_dirty: Arc<std::sync::atomic::AtomicBool>,
}

impl ClearGuards {
    pub(crate) fn new(
        guards: Arc<Mutex<Vec<(u64, StartTsGuard)>>>,
        retained_txn_ts: Arc<AtomicU64>,
        guards_dirty: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            guards,
            retained_txn_ts,
            guards_dirty,
        }
    }
}

impl Drop for ClearGuards {
    fn drop(&mut self) {
        if !self.guards_dirty.swap(false, Ordering::AcqRel) {
            return;
        }
        let keep = self.retained_txn_ts.load(Ordering::Acquire);
        prune_ts_guards(&self.guards, keep);
    }
}

/// The ported stack of one connection, owning a single [`TiDBContext`] (and therefore a single
/// `tidb_session::Session`) shared by both the VS1 router and [`crate::server_driver::PocSessionCtx`].
pub struct NewSession {
    ctx: TiDBContext,
    /// The ported domain the InfoSchema comes from (`None` without schema sync).
    domain: Option<Arc<tidb_domain::Domain>>,
    /// Go's `clientConn.rsEncoder`: the result encoder of the last result set (`None`
    /// before the first), which `writePrepare` also dumps column definitions with.
    rs_encoder: Option<ResultEncoder>,
    /// The loader's sysvar cache the session's global variables come from.
    globals: Arc<SysVarCache>,
    /// Tracker for active statement and transaction `start_ts` values reported to `/tidb/server/minstartts`.
    ts_tracker: Arc<Mutex<Option<Arc<MinStartTsTracker>>>>,
    /// Guards registered during the active statement and/or open transaction.
    ts_guards: Arc<Mutex<Vec<(u64, StartTsGuard)>>>,
    /// Active transaction `start_ts` whose `StartTsGuard` must persist across statements until
    /// `COMMIT`/`ROLLBACK`/disconnect (`0` when not in a transaction).
    retained_txn_ts: Arc<AtomicU64>,
    /// Fast-path flag: set whenever a new `StartTsGuard` is pushed or `retained_txn_ts` changes,
    /// avoiding `ts_guards.lock()` on read statements that reuse an existing explicit-txn `start_ts`.
    ts_guards_dirty: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for NewSession {
    fn drop(&mut self) {
        self.retained_txn_ts.store(0, Ordering::Release);
        self.ts_guards.lock().clear();
    }
}

impl NewSession {
    /// Attaches (or clears) the shared [`MinStartTsTracker`] for autocommit reads on this session.
    pub fn set_min_start_ts_tracker(&mut self, tracker: Option<Arc<MinStartTsTracker>>) {
        *self.ts_tracker.lock() = tracker;
    }

    /// A new session in the MySQL dialect (the only protocol and front end, ADR 0010), over
    /// the ported store driver when given (without one, the session's store is the
    /// stand-in whose every read is a boundary of the store driver). Its executors start
    /// their tasks on `pool`, the ExecPool the connection runs on (N3; without one, on the
    /// current tokio runtime, uninstrumented). Its global variables come from `globals`,
    /// the loader's sysvar cache ([`ClusterGlobals`]).
    pub fn new(
        domain: Option<Arc<tidb_domain::Domain>>,
        store: Option<Arc<tidb_store::driver::TikvStore>>,
        pool: Option<tidb_runtime::pool::ExecPool>,
        globals: Arc<SysVarCache>,
    ) -> NewSession {
        Self::with_globals(domain, store, pool, globals, None)
    }

    /// Construct a [`NewSession`] backed by `globals` and an optional `mysql.tidb` table snapshot.
    pub fn with_globals(
        domain: Option<Arc<tidb_domain::Domain>>,
        store: Option<Arc<tidb_store::driver::TikvStore>>,
        pool: Option<tidb_runtime::pool::ExecPool>,
        globals: Arc<SysVarCache>,
        tidb_table: Option<Arc<RwLock<HashMap<String, String>>>>,
    ) -> NewSession {
        tidb_planner::register_expression_hooks();
        if let Some(d) = &domain {
            // `Domain::init` (domain sync engine) and `SysVarSync` (poc sync engine) already
            // initialize `EnableMDL` from cluster meta/global vars during startup bootstrap.
            // Go's `init` of planner/core (`domain.NewInstancePlanCache`) and the domain's
            // `InitInstancePlanCache` at start; both idempotent, so done with each session.
            tidb_planner::core::plan_cache_instance::register_instance_plan_cache_factory();
            d.init_instance_plan_cache();
        }
        let accessor = Box::new(
            ClusterGlobals::new(Arc::clone(&globals))
                .with_tidb_table_opt(tidb_table)
                .with_domain_opt(domain.clone()),
        );
        let ts_tracker = Arc::new(Mutex::new(None));
        let ts_guards = Arc::new(Mutex::new(Vec::new()));
        let retained_txn_ts = Arc::new(AtomicU64::new(0));
        let ts_guards_dirty = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut session = match store {
            Some(store) => {
                let oracle = Arc::new(TrackedOracle {
                    inner: tidb_session::glue::StoreOracle(store.get_oracle()),
                    tracker: Arc::clone(&ts_tracker),
                    guards: Arc::clone(&ts_guards),
                    guards_dirty: Arc::clone(&ts_guards_dirty),
                });
                Session::with_store(Dialect::MySQL, accessor, store, oracle)
            }
            #[cfg(test)]
            None => new_test_session(accessor),
            #[cfg(not(test))]
            None => unreachable!("NewSession requires a TikvStore driver (D07.1)"),
        };
        session.set_domain(domain.clone());
        session.set_instance_plan_cache(domain.as_ref().and_then(|d| d.get_instance_plan_cache()));
        session.set_exec_pool(pool);
        NewSession {
            ctx: TiDBContext::from_session(session),
            domain,
            rs_encoder: None,
            globals,
            ts_tracker,
            ts_guards,
            retained_txn_ts,
            ts_guards_dirty,
        }
    }

    /// Borrows the single [`TiDBContext`] owned by this session.
    pub fn tidb_ctx(&self) -> &TiDBContext {
        &self.ctx
    }

    /// Mutably borrows the single [`TiDBContext`] owned by this session.
    pub fn tidb_ctx_mut(&mut self) -> &mut TiDBContext {
        &mut self.ctx
    }

    /// Synchronizes `retained_txn_ts` with the session's active transaction and prunes any
    /// transient per-statement `StartTsGuard`s. Also ensures an active stale transaction (which
    /// activates via `ConstantFuture` without calling `TrackedOracle`) registers a `StartTsGuard`
    /// in `ts_tracker` so `/tidb/server/minstartts/<id>` protects its `start_ts` until exit.
    fn sync_retained_txn_ts(&self) {
        let vars = self.ctx.session().vars();
        let keep = if vars.in_txn() {
            vars.state.txn_ctx.start_ts
        } else {
            0
        };
        if keep != 0 {
            let mut list = self.ts_guards.lock();
            if !list.iter().any(|(ts, _)| *ts == keep)
                && let Some(tracker) = self.ts_tracker.lock().clone()
                && let Some(guard) = tracker.register(keep)
            {
                list.push((keep, guard));
                self.ts_guards_dirty.store(true, Ordering::Release);
            }
        }
        let prev = self.retained_txn_ts.swap(keep, Ordering::AcqRel);
        let dirty = self.ts_guards_dirty.swap(false, Ordering::AcqRel);
        if prev != keep || dirty {
            prune_ts_guards(&self.ts_guards, keep);
        }
    }

    /// Test-only [`NewSession`] wired to a minimal in-memory empty store whose DAG coprocessor
    /// client returns zero rows and whose oracle allocates monotonically increasing TSOs
    /// tracked by [`MinStartTsTracker`], so router tests can run table-backed `COM_QUERY`,
    /// explicit/autocommit=0 transactions, RR vs RC TSOs, and `COM_STMT_PREPARE`/`EXECUTE`
    /// end-to-end.
    #[cfg(test)]
    pub(crate) fn new_with_empty_store(globals: Arc<SysVarCache>) -> NewSession {
        let accessor = Box::new(ClusterGlobals::new(Arc::clone(&globals)));
        let ts_tracker = Arc::new(Mutex::new(None));
        let ts_guards = Arc::new(Mutex::new(Vec::new()));
        let retained_txn_ts = Arc::new(AtomicU64::new(0));
        let ts_guards_dirty = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let session = new_empty_wired_test_session(
            accessor,
            Arc::clone(&ts_tracker),
            Arc::clone(&ts_guards),
            Arc::clone(&ts_guards_dirty),
        );
        NewSession {
            ctx: TiDBContext::from_session(session),
            domain: None,
            rs_encoder: None,
            globals,
            ts_tracker,
            ts_guards,
            retained_txn_ts,
            ts_guards_dirty,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_domain_for_test(&mut self, domain: Arc<tidb_domain::Domain>) {
        self.ctx.session_mut().set_domain(Some(Arc::clone(&domain)));
        self.domain = Some(domain);
    }
}

#[cfg(test)]
pub(crate) fn new_test_session(accessor: Box<dyn GlobalVarAccessor>) -> Session {
    // The server registers `GetExternalTimestamp` at startup (the domain, or `main` without
    // one); tests stand in PD's answer when no external timestamp was set.
    if tidb_sessionctx::variable::hook_state::GetExternalTimestamp
        .read()
        .is_none()
    {
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() =
            Some(std::sync::Arc::new(|| Ok(0)));
    }
    struct TestClient;
    impl tidb_kv::kv::Client for TestClient {
        fn send(
            &self,
            _: &tidb_kv::Context,
            _: &tidb_kv::kv::Request,
            _: Option<tidb_kv::kv::OptionValue>,
            _: &tidb_kv::kv::ClientSendOption,
        ) -> Box<dyn tidb_kv::kv::Response> {
            struct ErrResp;
            impl tidb_kv::kv::Response for ErrResp {
                fn next<'a>(
                    &'a mut self,
                    _: &'a tidb_kv::Context,
                ) -> tidb_kv::kv::KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>>
                {
                    Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
                }
                fn close(&mut self) -> Result<(), Error> {
                    Ok(())
                }
            }
            Box::new(ErrResp)
        }
        fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
            false
        }
    }
    struct TestSnapshot;
    impl tidb_kv::kv::Getter for TestSnapshot {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a tidb_kv::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
    }
    impl tidb_kv::kv::Retriever for TestSnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
    }
    impl tidb_kv::kv::BatchGetter for TestSnapshot {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
    }
    impl tidb_kv::kv::Snapshot for TestSnapshot {
        fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
    }
    struct TestStore;
    impl Oracle for TestStore {
        fn get_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
    }
    impl tidb_kv::kv::Storage for TestStore {
        fn begin<'a>(
            &'a self,
            _: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            Arc::new(TestSnapshot)
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            Arc::new(TestClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "test-store".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            Box::pin(async { Err(tidb_base::errors::new("unwired test store")) })
        }
        fn name(&self) -> String {
            "test-store".to_owned()
        }
        fn describe(&self) -> String {
            "in-memory mock store for unit tests".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }
    let store = Arc::new(TestStore);
    let mut s = Session::with_store(
        Dialect::MySQL,
        accessor,
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        store,
    );
    s.set_store_wired_for_test(false);
    s
}

#[cfg(test)]
fn new_empty_wired_test_session(
    accessor: Box<dyn GlobalVarAccessor>,
    ts_tracker: Arc<Mutex<Option<Arc<MinStartTsTracker>>>>,
    ts_guards: Arc<Mutex<Vec<(u64, StartTsGuard)>>>,
    ts_guards_dirty: Arc<std::sync::atomic::AtomicBool>,
) -> Session {
    struct EmptyClient;
    impl tidb_kv::kv::Client for EmptyClient {
        fn send(
            &self,
            _: &tidb_kv::Context,
            _: &tidb_kv::kv::Request,
            _: Option<tidb_kv::kv::OptionValue>,
            _: &tidb_kv::kv::ClientSendOption,
        ) -> Box<dyn tidb_kv::kv::Response> {
            struct EmptyResp;
            impl tidb_kv::kv::Response for EmptyResp {
                fn next<'a>(
                    &'a mut self,
                    _: &'a tidb_kv::Context,
                ) -> tidb_kv::kv::KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>>
                {
                    Box::pin(async { Ok(None) })
                }
                fn close(&mut self) -> Result<(), Error> {
                    Ok(())
                }
            }
            Box::new(EmptyResp)
        }
        fn is_request_type_supported(&self, req_type: i64, _sub_type: i64) -> bool {
            req_type == tidb_kv::kv::ReqTypeDAG
        }
    }
    struct EmptySnapshot;
    impl tidb_kv::kv::Getter for EmptySnapshot {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a tidb_kv::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }
    impl tidb_kv::kv::Retriever for EmptySnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("empty test snapshot iter")) })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("empty test snapshot iter_reverse")) })
        }
    }
    impl tidb_kv::kv::BatchGetter for EmptySnapshot {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Ok(HashMap::new()) })
        }
    }
    impl tidb_kv::kv::Snapshot for EmptySnapshot {
        fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
    }
    struct EmptyTxn {
        start_ts: u64,
        pessimistic: bool,
    }
    impl tidb_kv::kv::Getter for EmptyTxn {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a tidb_kv::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }
    impl tidb_kv::kv::Retriever for EmptyTxn {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("empty test txn iter")) })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("empty test txn iter_reverse")) })
        }
    }
    impl tidb_kv::kv::BatchGetter for EmptyTxn {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Ok(HashMap::new()) })
        }
    }
    impl tidb_kv::kv::Transaction for EmptyTxn {
        fn size(&self) -> isize {
            0
        }
        fn len(&self) -> isize {
            0
        }
        fn commit<'a>(&'a mut self, _: &'a tidb_kv::Context) -> tidb_kv::kv::KvFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }
        fn rollback(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn string(&self) -> String {
            "empty-txn".to_owned()
        }
        fn set_option(&mut self, opt: isize, val: tidb_kv::kv::OptionValue) {
            if opt == tidb_kv::option::Pessimistic
                && let Some(&p) = val.downcast_ref::<bool>()
            {
                self.pessimistic = p;
            }
        }
        fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
            None
        }
        fn is_read_only(&self) -> bool {
            true
        }
        fn start_ts(&self) -> u64 {
            self.start_ts
        }
        fn valid(&self) -> bool {
            true
        }
        fn get_snapshot(&self) -> Arc<dyn tidb_kv::kv::Snapshot> {
            Arc::new(EmptySnapshot)
        }
        fn is_pessimistic(&self) -> bool {
            self.pessimistic
        }
    }
    struct EmptyStore {
        next_ts: AtomicU64,
    }
    impl EmptyStore {
        fn alloc_ts(&self) -> u64 {
            self.next_ts.fetch_add(10, Ordering::SeqCst)
        }
    }
    impl Oracle for EmptyStore {
        fn get_timestamp_async(&self, _: &str) -> TsFuture {
            let ts = self.alloc_ts();
            Box::pin(async move { Ok(ts) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
            let ts = self.alloc_ts();
            Box::pin(async move { Ok(ts) })
        }
    }
    impl tidb_kv::kv::Storage for EmptyStore {
        fn begin<'a>(
            &'a self,
            opts: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            let start_ts = opts
                .iter()
                .find_map(|o| match o {
                    tidb_kv::kv::TxnOption::StartTS(ts) => Some(*ts),
                    _ => None,
                })
                .unwrap_or_else(|| self.alloc_ts());
            Box::pin(async move {
                Ok(Box::new(EmptyTxn {
                    start_ts,
                    pessimistic: false,
                }) as Box<dyn tidb_kv::kv::Transaction>)
            })
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            Arc::new(EmptySnapshot)
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            Arc::new(EmptyClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "empty-test-store".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            let ts = self.alloc_ts();
            Box::pin(async move { Ok(tidb_kv::version::new_version(ts)) })
        }
        fn name(&self) -> String {
            "empty-test-store".to_owned()
        }
        fn describe(&self) -> String {
            "in-memory empty store for router unit tests".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }
    struct ArcOracle(Arc<EmptyStore>);
    impl Oracle for ArcOracle {
        fn get_timestamp_async(&self, scope: &str) -> TsFuture {
            self.0.get_timestamp_async(scope)
        }
        fn get_low_resolution_timestamp_async(&self, scope: &str) -> TsFuture {
            self.0.get_low_resolution_timestamp_async(scope)
        }
    }
    let store = Arc::new(EmptyStore {
        next_ts: AtomicU64::new(100),
    });
    let oracle = Arc::new(TrackedOracle {
        inner: ArcOracle(Arc::clone(&store)),
        tracker: ts_tracker,
        guards: ts_guards,
        guards_dirty: ts_guards_dirty,
    });
    let mut s = Session::with_store(
        Dialect::MySQL,
        accessor,
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        oracle,
    );
    s.set_store_wired_for_test(true);
    s
}

#[cfg(test)]
impl Default for NewSession {
    fn default() -> Self {
        NewSession::new(None, None, None, compiled_defaults_cache())
    }
}

impl NewStack for NewSession {
    fn session(&self) -> &Session {
        self.ctx.session()
    }

    fn session_mut(&mut self) -> &mut Session {
        self.ctx.session_mut()
    }

    fn tidb_ctx(&self) -> Option<&TiDBContext> {
        Some(&self.ctx)
    }

    fn tidb_ctx_mut(&mut self) -> Option<&mut TiDBContext> {
        Some(&mut self.ctx)
    }

    fn info_schema_version(&self) -> Option<i64> {
        self.domain.as_ref()?;
        Some(
            self.ctx
                .session()
                .sctx()
                .get_domain_info_schema()
                .schema_meta_version(),
        )
    }

    fn globals_ready(&self) -> bool {
        !self.globals.needs_rebuild()
    }

    fn refresh_info_schema(&mut self) {
        if let Some(is) = self.domain.as_ref().and_then(|d| d.info_schema_uncounted()) {
            self.ctx.session_mut().set_domain_info_schema(is);
        }
    }

    fn clear_guards(&self) -> Option<ClearGuards> {
        Some(ClearGuards::new(
            Arc::clone(&self.ts_guards),
            Arc::clone(&self.retained_txn_ts),
            Arc::clone(&self.ts_guards_dirty),
        ))
    }

    fn sync_ts_guards(&self) {
        self.sync_retained_txn_ts();
    }

    fn can_prepare(&self) -> bool {
        self.ctx
            .session()
            .sctx()
            .get_domain_info_schema()
            .schema_meta_version()
            > 0
    }

    fn execute_streaming<'a>(
        &'a mut self,
        stmt: QueryStmt,
    ) -> BoxFut<'a, Result<Option<ResultSet>, Error>> {
        Box::pin(async move { self.ctx.execute_stmt(stmt).await })
    }

    fn execute_streaming_with_source<'a>(
        &'a mut self,
        stmt: QueryStmt,
        source_sql: &'a str,
    ) -> BoxFut<'a, Result<Option<ResultSet>, Error>> {
        Box::pin(async move { self.ctx.execute_stmt_with_source(stmt, source_sql).await })
    }

    fn execute_streaming_with_source_bytes<'a>(
        &'a mut self,
        stmt: QueryStmt,
        source_bytes: &'a [u8],
    ) -> BoxFut<'a, Result<Option<ResultSet>, Error>> {
        Box::pin(async move {
            self.ctx
                .execute_stmt_with_source_bytes(stmt, source_bytes)
                .await
        })
    }

    fn execute<'a>(
        &'a mut self,
        stmt: ast::Stmt,
        sql: &'a str,
    ) -> BoxFut<'a, Result<Response, Error>> {
        Box::pin(async move {
            let _clear = ClearGuards::new(
                Arc::clone(&self.ts_guards),
                Arc::clone(&self.retained_txn_ts),
                Arc::clone(&self.ts_guards_dirty),
            );
            let res = async {
                let rs = match self.ctx.session_mut().execute_stmt(stmt, sql).await {
                    Ok(rs) => rs,
                    Err(err) => {
                        if tidb_base::blocked::blocked_by(&err).is_none() {
                            self.ctx
                                .session()
                                .vars()
                                .stmt_ctx()
                                .append_error(err.clone());
                        }
                        return Err(err);
                    }
                };
                self.write_result(rs, false).await
            }
            .await;
            self.sync_retained_txn_ts();
            res
        })
    }

    fn prepare<'a>(&'a mut self, sql: &'a str) -> BoxFut<'a, Result<NewPrepared, Error>> {
        self.prepare_bytes(sql.as_bytes())
    }

    fn prepare_bytes<'a>(&'a mut self, sql: &'a [u8]) -> BoxFut<'a, Result<NewPrepared, Error>> {
        Box::pin(async move {
            let _clear = ClearGuards::new(
                Arc::clone(&self.ts_guards),
                Arc::clone(&self.retained_txn_ts),
                Arc::clone(&self.ts_guards_dirty),
            );
            // Go `TiDBContext.Prepare`: the statement, then its columns (ConvertColumnInfo).
            let res = async {
                let info = self.ctx.session_mut().prepare_stmt_bytes(sql).await?;
                let columns: Vec<Info> = info.fields.iter().map(convert_column_info).collect();
                // Go `writePrepare`: the definitions are dumped with the connection's current
                // result encoder (the default one before the first result set).
                let mut column_packets = Vec::with_capacity(columns.len());
                for c in &columns {
                    let mut b = Vec::new();
                    c.dump(&mut b, self.rs_encoder.as_mut());
                    column_packets.push(b);
                }
                Ok(NewPrepared {
                    stmt_id: info.stmt_id,
                    info: PreparedInfo {
                        param_count: u16::try_from(info.param_count).unwrap_or(u16::MAX),
                        columns: columns.iter().cloned().map(column_def).collect(),
                        column_packets,
                    },
                    column_infos: columns,
                })
            }
            .await;
            self.sync_retained_txn_ts();
            res
        })
    }

    fn execute_prepared<'a>(
        &'a mut self,
        stmt_id: u32,
        params: &'a [Param],
        raw: &'a RawParams,
    ) -> BoxFut<'a, Result<Response, Error>> {
        Box::pin(async move {
            let _clear = ClearGuards::new(
                Arc::clone(&self.ts_guards),
                Arc::clone(&self.retained_txn_ts),
                Arc::clone(&self.ts_guards_dirty),
            );
            // Go `executePreparedStmtAndWriteResult`: parseBinaryParams with the statement's
            // long data and parameter types, then Session::execute_stmt evaluates ExecBinaryParam
            // AFTER `reset_context_of_stmt` so current statement `TypeContext` & warnings apply.
            let res = async {
                let n = params.len();
                let mut binary_params = vec![tidb_expression::param::BinaryParam::default(); n];
                if n > 0 {
                    let enc = init_input_encoder_for_session(self.ctx.session_mut());
                    let mut bound = raw.bound.clone();
                    bound.resize(n, None);
                    tidb_server::params::parse_binary_params(
                        &mut binary_params,
                        &bound,
                        &raw.null_bitmap,
                        &raw.param_types,
                        &raw.param_values,
                        Some(&enc),
                    )?;
                }
                let rs = match self
                    .ctx
                    .session_mut()
                    .execute_prepared_stmt_binary(stmt_id, binary_params)
                    .await
                {
                    Ok(rs) => rs,
                    Err(err) => {
                        if tidb_base::blocked::blocked_by(&err).is_none() {
                            self.ctx
                                .session()
                                .vars()
                                .stmt_ctx()
                                .append_error(err.clone());
                        }
                        return Err(err);
                    }
                };
                self.write_result(rs, true).await
            }
            .await;
            self.sync_retained_txn_ts();
            res
        })
    }

    fn execute_prepared_streaming<'a>(
        &'a mut self,
        stmt_id: u32,
        args: Vec<tidb_expression::param::BinaryParam>,
    ) -> BoxFut<'a, Result<Option<ResultSet>, Error>> {
        Box::pin(async move {
            let rs = match self
                .ctx
                .session_mut()
                .execute_prepared_stmt_binary(stmt_id, args)
                .await
            {
                Ok(rs) => rs,
                Err(err) => {
                    if tidb_base::blocked::blocked_by(&err).is_none() {
                        self.ctx
                            .session()
                            .vars()
                            .stmt_ctx()
                            .append_error(err.clone());
                    }
                    return Err(err);
                }
            };
            let Some(rs) = rs else {
                return Ok(None);
            };
            Ok(Some(ResultSet::new(rs)))
        })
    }

    fn close(&mut self, stmt_id: u32) {
        let se = self.ctx.session_mut();
        if se.vars().in_txn() || se.vars().state.txn_ctx.could_retry {
            let _ = se.drop_prepared_stmt(stmt_id);
        } else {
            if se.vars().enable_prepared_plan_cache
                && let Some(ptr) = se.vars().state.prepared_stmts.get(&stmt_id).cloned()
                && let Ok(plan_cache_stmt) = ptr
                    .downcast::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
                && let Ok((cache_key, ..)) =
                    tidb_planner::core::plan_cache_utils::session_plan_cache_key(
                        &plan_cache_stmt.lock(),
                    )
                && !se.vars().ignore_prepared_cache_close_stmt
                && let Some(cache) = se.get_session_plan_cache()
            {
                cache.delete(&cache_key);
            }
            se.vars_mut().remove_prepared_stmt(stmt_id);
        }
    }
}

impl NewSession {
    /// Go `handleQuery` / `executePreparedStmtAndWriteResult` after the statement ran: no
    /// result set is an OK packet (`writeOK`), a result set is written with
    /// `writeResultSet` and closed (`defer rs.Close()`: its error is only logged).
    // glue: the response of D03.1's handleStmt (the connection writes the packets)
    async fn write_result(
        &mut self,
        rs: Option<ExecStmtResult>,
        binary: bool,
    ) -> Result<Response, Error> {
        let Some(rs) = rs else {
            let sc = self.ctx.session().vars().stmt_ctx();
            return Ok(Response::Ok(OkInfo {
                affected_rows: sc.affected_rows(),
                last_insert_id: sc.last_insert_id(),
                warnings: sc.warning_count(),
                info: String::new(),
            }));
        };
        let mut trs = ResultSet::new(rs);
        let mut out = ResultPackets::default();
        let r = write_result_set_buffered(
            self.ctx.session_mut(),
            &mut trs,
            binary,
            &mut self.rs_encoder,
            &mut out,
        )
        .await;
        if let Err(e) = trs.close(self.ctx.session_mut()).await {
            tidb_base::log_warn!("close result set", "error" => &e);
        }
        r?;
        Ok(Response::Encoded(EncodedResultSet {
            columns: out.infos.into_iter().map(column_def).collect(),
            column_packets: out.columns,
            rows: out.rows,
            warnings: self.ctx.session().vars().stmt_ctx().warning_count(),
        }))
    }
}

/// The PoC's description of a column definition the new stack sent, for the router's
/// metadata checks (VS1 plan §4.7: a fallback must send the definitions of the PREPARE).
// glue: column.Info → the PoC protocol's ColumnDef
fn column_def(c: Info) -> ColumnDef {
    ColumnDef {
        schema: c.schema,
        table: c.table,
        org_table: c.org_table,
        name: c.name,
        org_name: c.org_name,
        charset: c.charset,
        column_length: c.column_length,
        column_type: ColumnType::from_u8(c.tp).unwrap_or(ColumnType::LongBlob),
        flags: c.flag,
        decimals: c.decimal,
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;

    struct FixedOracle(u64);

    impl Oracle for FixedOracle {
        fn get_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            let ts = self.0;
            Box::pin(async move { Ok(ts) })
        }

        fn get_low_resolution_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            let ts = self.0;
            Box::pin(async move { Ok(ts) })
        }

        fn get_stale_timestamp(&self, _txn_scope: &str, prev_second: u64) -> Result<u64, Error> {
            Ok(self.0 - ((prev_second * 1000) << 18))
        }
    }

    /// The session's oracle forwards `GetStaleTimestamp` (the stale TSO of `AS OF`
    /// expressions) to the store's oracle instead of the trait's default error, which made
    /// `NOW()` in an `AS OF` silently use the local clock.
    #[test]
    fn tracked_oracle_forwards_the_stale_timestamp() {
        let ts = 1_700_000_000_000_u64 << 18;
        let oracle = TrackedOracle {
            inner: FixedOracle(ts),
            tracker: Arc::new(Mutex::new(None)),
            guards: Arc::new(Mutex::new(Vec::new())),
            guards_dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        assert_eq!(oracle.get_stale_timestamp("global", 0).unwrap(), ts);
        assert_eq!(
            oracle.get_stale_timestamp("global", 5).unwrap(),
            ts - (5000 << 18)
        );
    }

    #[test]
    fn clear_guards_prunes_only_when_dirty() {
        let tracker = MinStartTsTracker::new();
        let guards = Arc::new(Mutex::new(Vec::new()));
        let retained = Arc::new(AtomicU64::new(0));
        let dirty = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let oracle = |ts: u64| TrackedOracle {
            inner: FixedOracle(ts),
            tracker: Arc::new(Mutex::new(Some(Arc::clone(&tracker)))),
            guards: Arc::clone(&guards),
            guards_dirty: Arc::clone(&dirty),
        };
        let clear = || {
            ClearGuards::new(
                Arc::clone(&guards),
                Arc::clone(&retained),
                Arc::clone(&dirty),
            )
        };
        let listed = || guards.lock().iter().map(|(t, _)| *t).collect::<Vec<_>>();
        let txn_ts = (1_700_000_000_000_u64 << 18) + 1;
        let stale_ts = txn_ts + (1 << 18);
        let late_ts = txn_ts + (2 << 18);

        // An explicit transaction registers its start_ts and retains it.
        retained.store(txn_ts, Ordering::Release);
        {
            let _clear = clear();
            block_on(oracle(txn_ts).get_timestamp_async("global")).unwrap();
        }
        assert_eq!(listed(), vec![txn_ts]);
        assert!(!dirty.load(Ordering::Acquire));

        // Not dirty and `keep` unchanged: the fast path must not prune. A guard slipped in
        // without marking the flag stays, which is how this test observes "no prune".
        guards
            .lock()
            .push((stale_ts, tracker.register(stale_ts).unwrap()));
        drop(clear());
        assert_eq!(listed(), vec![txn_ts, stale_ts]);

        // A late push through the oracle marks the flag, so the drop prunes back to the
        // retained transaction guard. Dropping `store(true)` in TrackedOracle fails here.
        {
            let _clear = clear();
            block_on(oracle(late_ts).get_timestamp_async("global")).unwrap();
            assert!(dirty.load(Ordering::Acquire));
            assert_eq!(listed(), vec![txn_ts, stale_ts, late_ts]);
        }
        assert_eq!(listed(), vec![txn_ts]);
        assert!(!dirty.load(Ordering::Acquire));
        assert_eq!(tracker.active_count(), 1);
    }

    #[test]
    fn tracked_oracle_registers_real_tso_until_clear_and_skips_max_ts() {
        let tracker = MinStartTsTracker::new();
        let guards = Arc::new(Mutex::new(Vec::new()));
        let retained = Arc::new(AtomicU64::new(0));
        let dirty = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tso = (1_700_000_000_000_u64 << 18) + 1;
        let oracle = TrackedOracle {
            inner: FixedOracle(tso),
            tracker: Arc::new(Mutex::new(Some(Arc::clone(&tracker)))),
            guards: Arc::clone(&guards),
            guards_dirty: Arc::clone(&dirty),
        };
        {
            let _clear = ClearGuards::new(
                Arc::clone(&guards),
                Arc::clone(&retained),
                Arc::clone(&dirty),
            );
            let got = block_on(oracle.get_timestamp_async("global")).unwrap();
            assert_eq!(got, tso);
            assert_eq!(tracker.active_count(), 1);
            assert_eq!(tracker.compute(tso + (1000 << 18), 86_400), tso);
        }
        assert_eq!(tracker.active_count(), 0);

        // When retained_txn_ts matches the active transaction start_ts, ClearGuards keeps it.
        retained.store(tso, Ordering::Release);
        {
            let _clear = ClearGuards::new(
                Arc::clone(&guards),
                Arc::clone(&retained),
                Arc::clone(&dirty),
            );
            assert_eq!(block_on(oracle.get_timestamp_async("global")).unwrap(), tso);
            assert_eq!(tracker.active_count(), 1);
        }
        assert_eq!(tracker.active_count(), 1);
        retained.store(0, Ordering::Release);
        prune_ts_guards(&guards, 0);
        assert_eq!(tracker.active_count(), 0);

        let max_oracle = TrackedOracle {
            inner: FixedOracle(u64::MAX),
            tracker: Arc::new(Mutex::new(Some(Arc::clone(&tracker)))),
            guards: Arc::clone(&guards),
            guards_dirty: Arc::clone(&dirty),
        };
        {
            let _clear = ClearGuards::new(
                Arc::clone(&guards),
                Arc::clone(&retained),
                Arc::clone(&dirty),
            );
            assert_eq!(
                block_on(max_oracle.get_timestamp_async("global")).unwrap(),
                u64::MAX
            );
            assert_eq!(tracker.active_count(), 0);
        }
    }
}
