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
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_domain::MinStartTsTracker;
use tidb_mysql_protocol::{
    ColumnDef, ColumnType, EncodedResultSet, OkInfo, Param, PreparedInfo, RawParams, Response,
};
use tidb_parser::ast;
use tidb_server::column::{Info, ResultEncoder, convert_column_info};
use tidb_server::conn::{ResultPackets, init_input_encoder_for_session, write_result_set_buffered};
use tidb_server::driver::QueryStmt;
use tidb_server::driver_tidb::TiDBContext;
use tidb_server::resultset::ResultSet;
pub use tidb_session::cluster_globals::{ClusterGlobals, compiled_defaults_cache};
use tidb_session::exec_result::ExecStmtResult;
pub use tidb_session::start_ts_guards::ClearGuards;
use tidb_session::start_ts_guards::{StartTsGuards, TrackedOracle};
use tidb_session::{Dialect, Session};
#[cfg(test)]
use tidb_sessionctx::variable::session::GlobalVarAccessor;
#[cfg(test)]
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_systable::sysvar_cache::SysVarCache;

use super::{BoxFut, NewPrepared, NewStack};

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
    /// The start timestamps the connection's reads are using.
    start_ts: StartTsGuards,
}

impl Drop for NewSession {
    fn drop(&mut self) {
        self.start_ts.clear();
    }
}

impl NewSession {
    /// Attaches the shared [`MinStartTsTracker`] for autocommit reads on this session.
    pub fn set_min_start_ts_tracker(&mut self, tracker: Option<Arc<MinStartTsTracker>>) {
        if let Some(tracker) = tracker {
            self.start_ts.set_tracker(tracker);
        }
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
        let start_ts = StartTsGuards::default();
        let mut session = match store {
            Some(store) => {
                let oracle = Arc::new(TrackedOracle::new(
                    Arc::new(tidb_session::glue::StoreOracle(store.get_oracle())),
                    start_ts.clone(),
                ));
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
            start_ts,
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

    /// Test-only [`NewSession`] wired to a minimal in-memory empty store whose DAG coprocessor
    /// client returns zero rows and whose oracle allocates monotonically increasing TSOs
    /// tracked by [`MinStartTsTracker`], so router tests can run table-backed `COM_QUERY`,
    /// explicit/autocommit=0 transactions, RR vs RC TSOs, and `COM_STMT_PREPARE`/`EXECUTE`
    /// end-to-end.
    #[cfg(test)]
    pub(crate) fn new_with_empty_store(globals: Arc<SysVarCache>) -> NewSession {
        let accessor = Box::new(ClusterGlobals::new(Arc::clone(&globals)));
        let start_ts = StartTsGuards::default();
        let session = new_empty_wired_test_session(accessor, start_ts.clone());
        NewSession {
            ctx: TiDBContext::from_session(session),
            domain: None,
            rs_encoder: None,
            globals,
            start_ts,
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
    start_ts: StartTsGuards,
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
    let oracle = Arc::new(TrackedOracle::new(
        Arc::new(ArcOracle(Arc::clone(&store))),
        start_ts.clone(),
    ));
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
        if let Some(domain) = &self.domain {
            self.ctx.session_mut().refresh_domain_info_schema(domain);
        }
    }

    fn clear_guards(&self) -> Option<ClearGuards> {
        Some(self.start_ts.clear_on_drop())
    }

    fn sync_ts_guards(&self) {
        self.start_ts.sync(self.ctx.session().vars());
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
            let _clear = self.start_ts.clear_on_drop();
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
            self.start_ts.sync(self.ctx.session().vars());
            res
        })
    }

    fn prepare<'a>(&'a mut self, sql: &'a str) -> BoxFut<'a, Result<NewPrepared, Error>> {
        self.prepare_bytes(sql.as_bytes())
    }

    fn prepare_bytes<'a>(&'a mut self, sql: &'a [u8]) -> BoxFut<'a, Result<NewPrepared, Error>> {
        Box::pin(async move {
            let _clear = self.start_ts.clear_on_drop();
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
            self.start_ts.sync(self.ctx.session().vars());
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
            let _clear = self.start_ts.clear_on_drop();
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
            self.start_ts.sync(self.ctx.session().vars());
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
