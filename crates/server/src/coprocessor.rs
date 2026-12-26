//! go-file: pkg/server/rpc_server.go
//!
//! Server-side `tikvpb.Tikv/Coprocessor` RPC handler (`D03.2` / `D12.13` `CSD8c`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §5.2).
//!
//! Creates a lightweight read-only [`tidb_session::Session`] per incoming `kv.TiDB` coprocessor
//! request with the live `InfoSchemaV2`, `PrivilegeManager`, `SessionManager`, `MemTracker`, and
//! `GetInstanceAddr` context, and executes the DAG via
//! [`tidb_executor::coprocessor::CoprocessorDAGHandler`].

use std::sync::Arc;
use std::time::Duration;

use tidb_base::Error;
use tidb_base::config::Config;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::builder::new_builder;
use tidb_infoschema::infoschema_v2::new_data;
use tidb_kv::kv::{Oracle, Storage};
use tidb_memory::tracker::LabelForSQLText;
use tidb_privilege::{Handle as PrivilegeHandle, PrivilegeManagerRef, UserPrivileges};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tikv_client::proto::coprocessor as coppb;

/// Callback returning the current resident `InfoSchemaV2` for a coprocessor request.
pub type InfoSchemaProvider = Arc<dyn Fn() -> Arc<InfoSchemaV2> + Send + Sync>;
/// Callback creating a fresh per-request `PrivilegeManagerRef` (mutated when binding `dagReq.User`).
pub type PrivilegeProvider = Arc<dyn Fn() -> Option<PrivilegeManagerRef> + Send + Sync>;
/// Callback creating a [`GlobalVarAccessor`] for the temporary coprocessor session.
pub type GlobalVarsProvider = Arc<dyn Fn() -> Box<dyn GlobalVarAccessor> + Send + Sync>;

/// Builds a fallback [`InfoSchemaV2`] containing all built-in virtual `INFORMATION_SCHEMA` tables
/// (used when `--schema-sync=false` has no `Domain`).
// glue: fallback virtual-table InfoSchemaV2 constructor for CoprocessorServer
pub async fn build_virtual_info_schema() -> Arc<InfoSchemaV2> {
    let mut builder = new_builder(None, None, new_data());
    let _ = builder
        .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
        .await;
    Arc::new(builder.build(u64::MAX).await)
}

/// Wraps a live [`PrivilegeHandle`] into a [`PrivilegeProvider`] that creates a fresh
/// [`UserPrivileges`] per coprocessor request (matching Go `rpc_server.go:230`).
// glue: per-request UserPrivileges factory for CoprocessorServer
pub fn privilege_provider_from_handle(handle: Arc<PrivilegeHandle>) -> PrivilegeProvider {
    Arc::new(move || {
        let mut up = UserPrivileges::new("", "", Arc::clone(&handle));
        up.is_metric_table = Some(Arc::new(|t: &str| {
            tidb_infoschema::metrics_schema::is_metric_table(&t.to_ascii_lowercase())
        }));
        Some(Arc::new(up) as PrivilegeManagerRef)
    })
}

/// Formats `host` and `port` using `tidb_infoschema::cluster::join_host_port`.
// glue: re-export helper for status-port fallback instance_addr
pub fn format_instance_addr(host: &str, port: u16) -> String {
    tidb_infoschema::cluster::join_host_port(host, u64::from(port))
}

/// Status-port gRPC transport limits derived from `config.status.grpc_*` (`pkg/server/rpc_server.go:58-72`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcServerConfig {
    /// Server-side HTTP/2 keepalive ping interval (`status.grpc-keepalive-time`, seconds).
    pub keepalive_time: Duration,
    /// Server-side HTTP/2 keepalive ping timeout (`status.grpc-keepalive-timeout`, seconds).
    pub keepalive_timeout: Duration,
    /// Minimum client ping interval enforced by Go (`keepalive.EnforcementPolicy{MinTime: 5s}`).
    pub keepalive_min_time: Duration,
    /// Maximum concurrent HTTP/2 streams (`status.grpc-concurrent-streams`).
    pub max_concurrent_streams: u32,
    /// Initial HTTP/2 stream flow-control window size (`status.grpc-initial-window-size`).
    pub initial_window_size: u32,
    /// Maximum outbound gRPC message size (`status.grpc-max-send-msg-size`).
    pub max_send_msg_size: usize,
    /// Log file path passed to `DiagnosticsServer` (`log.file.filename`).
    pub log_file: String,
}

impl RpcServerConfig {
    /// Extracts status-port gRPC limits from `cfg` matching `NewRPCServer` (`pkg/server/rpc_server.go:58-72`).
    // glue: map Config::status grpc_* fields to RpcServerConfig
    pub fn from_config(cfg: &Config) -> Self {
        Self {
            keepalive_time: Duration::from_secs(cfg.status.grpc_keep_alive_time as u64),
            keepalive_timeout: Duration::from_secs(cfg.status.grpc_keep_alive_timeout as u64),
            keepalive_min_time: Duration::from_secs(5),
            max_concurrent_streams: u32::try_from(cfg.status.grpc_concurrent_streams)
                .unwrap_or(u32::MAX),
            initial_window_size: u32::try_from(cfg.status.grpc_initial_window_size.max(0))
                .unwrap_or(u32::MAX),
            max_send_msg_size: usize::try_from(cfg.status.grpc_max_send_msg_size.max(0))
                .unwrap_or(usize::MAX),
            log_file: cfg.log.file.file_log_config.filename.clone(),
        }
    }
}

/// Bundled status-port gRPC server descriptor created by [`new_rpc_server`] (`pkg/server/rpc_server.go:50-82`).
///
/// Mirrors Go's `NewRPCServer`, which configures the 5 `status.grpc_*` limits and registers
/// `diagnosticspb.Diagnostics`, `tikvpb.Tikv`, and `tipb.TopSQLPubSub` on the shared status-port
/// HTTP/2 listener (`crates/server-bin/src/status.rs` + `rpc.rs`).
pub struct RpcServer {
    pub config: RpcServerConfig,
    pub diagnostics: crate::diagnostics::DiagnosticsServer,
    pub coprocessor: Option<Arc<CoprocessorServer>>,
    pub session_mgr: Option<Arc<dyn SessionManager>>,
    pub registered_services: [&'static str; 3],
}

/// `NewRPCServer` (`pkg/server/rpc_server.go:50-82`): configures status-port gRPC limits and
/// registers the Diagnostics, TiKV Coprocessor, and TopSQL PubSub services.
// go: NewRPCServer L2 (builds RpcServerConfig from status.grpc_* and registers Diagnostics, Tikv, and TopSQLPubSub; HTTP/2 transport runs in tidb-server-bin)
pub fn new_rpc_server(
    cfg: &Config,
    coprocessor: Option<Arc<CoprocessorServer>>,
    session_mgr: Option<Arc<dyn SessionManager>>,
) -> RpcServer {
    let config = RpcServerConfig::from_config(cfg);
    let diagnostics = crate::diagnostics::DiagnosticsServer::new(config.log_file.clone());
    RpcServer {
        config,
        diagnostics,
        coprocessor,
        session_mgr,
        registered_services: [
            "diagnosticspb.Diagnostics",
            "tikvpb.Tikv",
            "tipb.TopSQLPubSub",
        ],
    }
}

/// Server-side `kv.TiDB` Coprocessor DAG RPC handler (`pkg/server/rpc_server.go:196-250`).
pub struct CoprocessorServer {
    info_schema_fn: InfoSchemaProvider,
    privilege_fn: PrivilegeProvider,
    global_vars_fn: GlobalVarsProvider,
    session_mgr: Option<Arc<dyn SessionManager>>,
    store: Arc<dyn Storage>,
    oracle: Arc<dyn Oracle>,
    instance_addr: Option<String>,
    stats_handle: Option<Arc<tidb_statistics::handle::Handle>>,
}

impl CoprocessorServer {
    /// Constructs a new [`CoprocessorServer`] backed by the server's live handles.
    // glue: constructor for rpcServer coprocessor handler
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        info_schema_fn: InfoSchemaProvider,
        privilege_fn: PrivilegeProvider,
        global_vars_fn: GlobalVarsProvider,
        session_mgr: Option<Arc<dyn SessionManager>>,
        store: Arc<dyn Storage>,
        oracle: Arc<dyn Oracle>,
        instance_addr: Option<String>,
    ) -> Self {
        Self {
            info_schema_fn,
            privilege_fn,
            global_vars_fn,
            session_mgr,
            store,
            oracle,
            instance_addr,
            stats_handle: None,
        }
    }

    /// Attaches the live [`tidb_statistics::handle::Handle`] used by status-port handlers
    /// (`/schema_storage*`, `/stats/dump/*`).
    // glue: optional stats handle builder for status-port handlers
    pub fn with_stats_handle(
        mut self,
        stats_handle: Option<Arc<tidb_statistics::handle::Handle>>,
    ) -> Self {
        self.stats_handle = stats_handle;
        self
    }

    /// Returns the underlying KV storage handle (`D03.2` status-port `TikvHandlerTool`).
    // glue: accessor for Server.NewTikvHandlerTool storage injection
    pub fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.store)
    }

    /// Returns the live `InfoSchemaProvider` (`D03.2` status-port `TikvHandlerTool`).
    // glue: accessor for Server.NewTikvHandlerTool schema injection
    pub fn info_schema_provider(&self) -> InfoSchemaProvider {
        Arc::clone(&self.info_schema_fn)
    }

    /// Returns the live `StatsHandle` if initialized.
    // glue: accessor for status-port handlers
    pub fn stats_handle(&self) -> Option<Arc<tidb_statistics::handle::Handle>> {
        self.stats_handle.clone()
    }
    /// `rpcServer.Coprocessor` (`pkg/server/rpc_server.go:75-97`).
    // go: rpcServer.Coprocessor L2 (unary kv.TiDB DAG dispatch without Go panic recovery)
    pub async fn coprocessor(&self, req: &coppb::Request, source_addr: &str) -> coppb::Response {
        self.handle_cop_request(req, source_addr).await
    }

    /// Raw-bytes entrypoint for the status-port gRPC adapter (`tidb-server-bin/src/rpc.rs`),
    /// returning `(select_response_bytes, other_error)`.
    // glue: prost-to-protobuf bridge for status-port rpc::serve
    pub async fn coprocessor_bytes(
        &self,
        tp: i64,
        data: Vec<u8>,
        source_addr: &str,
    ) -> (Vec<u8>, String) {
        let req = coppb::Request {
            tp,
            data,
            ..Default::default()
        };
        let resp = self.coprocessor(&req, source_addr).await;
        (resp.data, resp.other_error)
    }

    /// `rpcServer.handleCopRequest` (`pkg/server/rpc_server.go:196-217`).
    // go: rpcServer.handleCopRequest L2 (source_addr is recorded for diagnostics; SessionVars.SourceAddr is unused by read-only memtables)
    pub async fn handle_cop_request(
        &self,
        req: &coppb::Request,
        _source_addr: &str,
    ) -> coppb::Response {
        let mut se = match self.create_session() {
            Ok(se) => se,
            Err(err) => {
                return coppb::Response {
                    other_error: err.to_string(),
                    ..Default::default()
                };
            }
        };

        let resp = tidb_executor::coprocessor::new_coprocessor_dag_handler(se.core_mut())
            .handle_request(req)
            .await;

        if let Some(mt) = &se.vars().stmt_ctx().mem_tracker {
            let _ = mt.detach();
        }
        resp
    }

    /// `rpcServer.createSession` (`pkg/server/rpc_server.go:219-250`).
    // go: rpcServer.createSession L2 (read-only lightweight Session without extensions; attaches InfoSchemaV2, PrivilegeManager, SessionManager, and MemTracker)
    fn create_session(&self) -> Result<Session, Error> {
        let mut se = Session::with_store(
            Dialect::MySQL,
            (self.global_vars_fn)(),
            Arc::clone(&self.store),
            Arc::clone(&self.oracle),
        );
        let is = (self.info_schema_fn)();
        se.set_domain_info_schema(is);
        if let Some(pm) = (self.privilege_fn)() {
            se.set_privilege_manager(Some(pm));
        }
        se.set_session_manager(self.session_mgr.clone());
        se.set_instance_addr(self.instance_addr.clone());

        {
            let vars = se.vars_mut();
            // Match Go rpc_server.go:236-237: disable parallel hash agg inside cop DAGs.
            vars.set_hash_agg_partial_concurrency(1);
            vars.set_hash_agg_final_concurrency(1);
            vars.stmt_ctx_mut().init_mem_tracker(LabelForSQLText, -1);
            if let Some(mt) = vars.stmt_ctx().mem_tracker.as_ref().map(Arc::clone) {
                mt.attach_to(&vars.mem_root)?;
            }
        }
        Ok(se)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protobuf::Message as _;
    use tidb_base::mysql::{self, PrivilegeType};
    use tidb_chunk::codec::new_codec;
    use tidb_infoschema::autoid::InformationSchemaDBID;
    use tidb_kv::kv::{Client, KvFuture, ReqTypeDAG, Snapshot, Transaction, TsFuture, TxnOption};
    use tidb_kv::version::Version;
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_privilege::PrivilegeManager;
    use tidb_types::field_type::new_field_type;
    use tipb::{
        ColumnInfo as PbColInfo, DagRequest, EncodeType, ExecType, SelectResponse, TableScan,
    };

    struct DummyStore;
    struct DummySnapshot;

    impl tidb_kv::kv::Getter for DummySnapshot {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a tidb_kv::key::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
    }

    impl tidb_kv::kv::Retriever for DummySnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::key::Key,
            _: &'f tidb_kv::key::Key,
        ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::key::Key,
            _: &'f tidb_kv::key::Key,
        ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
    }

    impl tidb_kv::kv::BatchGetter for DummySnapshot {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::key::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> KvFuture<'a, std::collections::HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
    }

    impl Snapshot for DummySnapshot {
        fn set_option(&self, _: isize, _: Box<dyn std::any::Any + Send + Sync>) {}
    }

    impl Oracle for DummyStore {
        fn get_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            Box::pin(async { Ok(1) })
        }
        fn get_low_resolution_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            Box::pin(async { Ok(1) })
        }
    }

    struct DummyClient;
    impl Client for DummyClient {
        fn send(
            &self,
            _: &tidb_kv::Context,
            _: &tidb_kv::kv::Request,
            _: Option<tidb_kv::kv::OptionValue>,
            _: &tidb_kv::kv::ClientSendOption,
        ) -> Box<dyn tidb_kv::kv::Response> {
            unreachable!("dummy client send unused")
        }
        fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
            false
        }
    }

    impl Storage for DummyStore {
        fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(DummySnapshot)
        }
        fn get_client(&self) -> Arc<dyn Client> {
            Arc::new(DummyClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "dummy".to_owned()
        }
        fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(Version { ver: 1 }) })
        }
        fn name(&self) -> String {
            "dummy".to_owned()
        }
        fn describe(&self) -> String {
            "dummy".to_owned()
        }
        fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
            0
        }
    }

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    struct TestPrivMgr {
        allow_process: bool,
    }
    impl PrivilegeManager for TestPrivMgr {
        fn request_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _db: &str,
            _table: &str,
            _column: &str,
            priv_: PrivilegeType,
        ) -> bool {
            priv_ != mysql::ProcessPriv || self.allow_process
        }
        fn request_verification_with_user(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            _priv: PrivilegeType,
            _user: Option<&UserIdentity>,
        ) -> bool {
            self.allow_process
        }
        fn request_dynamic_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _priv_name: &str,
            _grantable: bool,
        ) -> bool {
            self.allow_process
        }
        fn request_dynamic_verification_with_user(
            &self,
            _priv_name: &str,
            _grantable: bool,
            _user: Option<&UserIdentity>,
        ) -> bool {
            self.allow_process
        }
        fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
            true
        }
        fn bind_coprocessor_user(
            &self,
            user: &str,
            host: &str,
        ) -> Option<(PrivilegeManagerRef, String, String, Vec<RoleIdentity>)> {
            let allow = user == "root";
            Some((
                Arc::new(TestPrivMgr {
                    allow_process: allow,
                }),
                user.to_owned(),
                host.to_owned(),
                Vec::new(),
            ))
        }
    }

    async fn build_test_is() -> Arc<InfoSchemaV2> {
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        Arc::new(builder.build(u64::MAX).await)
    }

    fn make_table_req(table_id: i64, col_ids: &[i64], user: &str) -> coppb::Request {
        let mut ts = TableScan::default();
        ts.set_table_id(table_id);
        let cols: Vec<PbColInfo> = col_ids
            .iter()
            .map(|&id| {
                let mut c = PbColInfo::default();
                c.set_column_id(id);
                c
            })
            .collect();
        ts.set_columns(cols.into());
        let mut e_scan = tipb::Executor::default();
        e_scan.set_tp(ExecType::TypeTableScan);
        e_scan.set_tbl_scan(ts);

        let mut dag = DagRequest::default();
        dag.set_executors(vec![e_scan].into());
        dag.set_output_offsets((0..col_ids.len() as u32).collect());
        dag.set_encode_type(EncodeType::TypeChunk);
        let mut u = tipb::UserIdentity::default();
        u.set_user_name(user.to_owned());
        u.set_user_host("127.0.0.1".to_owned());
        dag.set_user(u);

        coppb::Request {
            tp: ReqTypeDAG,
            data: dag.write_to_bytes().unwrap(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn csd8c_coprocessor_server_memory_usage_and_privilege_enforcement() {
        let is = build_test_is().await;
        let is_db = tidb_parser::model::CIStr::new("information_schema");
        let mem_tbl = is
            .table_by_name_resident(
                &is_db,
                &tidb_parser::model::CIStr::new("cluster_memory_usage"),
            )
            .unwrap()
            .unwrap();
        let mem_tid = mem_tbl.meta().id;
        let dl_tbl = is
            .table_by_name_resident(&is_db, &tidb_parser::model::CIStr::new("cluster_deadlocks"))
            .unwrap()
            .unwrap();
        let dl_tid = dl_tbl.meta().id;
        assert!(mem_tid > InformationSchemaDBID && dl_tid > InformationSchemaDBID);

        let srv = CoprocessorServer::new(
            Arc::new(move || Arc::clone(&is)),
            Arc::new(|| {
                Some(Arc::new(TestPrivMgr {
                    allow_process: true,
                }) as PrivilegeManagerRef)
            }),
            Arc::new(|| Box::new(DummyAcc)),
            None,
            Arc::new(DummyStore),
            Arc::new(DummyStore),
            Some("127.0.0.1:10081".to_owned()),
        );

        // 1. CLUSTER_MEMORY_USAGE returns 1 row with INSTANCE = "127.0.0.1:10081".
        let req = make_table_req(mem_tid, &[1, 2], "root");
        let resp = srv.coprocessor(&req, "127.0.0.1:4000").await;
        assert!(
            resp.other_error.is_empty(),
            "unexpected error: {}",
            resp.other_error
        );
        let sel: SelectResponse = protobuf::parse_from_bytes(&resp.data).unwrap();
        assert_eq!(sel.get_encode_type(), EncodeType::TypeChunk);
        assert_eq!(sel.get_chunks().len(), 1);
        let tps = vec![
            new_field_type(mysql::TypeVarchar),
            new_field_type(mysql::TypeLonglong),
        ];
        let (chk, rem) = new_codec(tps).decode(sel.get_chunks()[0].get_rows_data().to_vec().into());
        assert!(rem.is_empty());
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_string(0), b"127.0.0.1:10081");

        // 2. CLUSTER_DEADLOCKS enforces PROCESS privilege via dagReq.User binding.
        let req_denied = make_table_req(dl_tid, &[1, 2], "bob");
        let resp_denied = srv.coprocessor(&req_denied, "127.0.0.1:4000").await;
        assert!(
            resp_denied.other_error.contains("1227") && resp_denied.other_error.contains("PROCESS"),
            "expected 1227 PROCESS denied for bob, got: {}",
            resp_denied.other_error
        );

        let req_ok = make_table_req(dl_tid, &[1, 2], "root");
        let resp_ok = srv.coprocessor(&req_ok, "127.0.0.1:4000").await;
        assert!(
            resp_ok.other_error.is_empty(),
            "root should succeed on CLUSTER_DEADLOCKS, got: {}",
            resp_ok.other_error
        );
    }

    #[test]
    fn new_rpc_server_maps_status_grpc_config_and_registers_services() {
        let mut cfg = Config::default();
        cfg.status.grpc_keep_alive_time = 15;
        cfg.status.grpc_keep_alive_timeout = 4;
        cfg.status.grpc_concurrent_streams = 2048;
        cfg.status.grpc_initial_window_size = 4 * 1024 * 1024;
        cfg.status.grpc_max_send_msg_size = 64 * 1024 * 1024;
        cfg.log.file.file_log_config.filename = "/tmp/tidb-test.log".to_owned();

        let rpc = new_rpc_server(&cfg, None, None);
        assert_eq!(rpc.config.keepalive_time, Duration::from_secs(15));
        assert_eq!(rpc.config.keepalive_timeout, Duration::from_secs(4));
        assert_eq!(rpc.config.keepalive_min_time, Duration::from_secs(5));
        assert_eq!(rpc.config.max_concurrent_streams, 2048);
        assert_eq!(rpc.config.initial_window_size, 4 * 1024 * 1024);
        assert_eq!(rpc.config.max_send_msg_size, 64 * 1024 * 1024);
        assert_eq!(rpc.config.log_file, "/tmp/tidb-test.log");
        assert_eq!(
            rpc.registered_services,
            [
                "diagnosticspb.Diagnostics",
                "tikvpb.Tikv",
                "tipb.TopSQLPubSub",
            ]
        );
    }
}
