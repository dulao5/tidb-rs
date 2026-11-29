//! go-file: pkg/server/driver_tidb.go
//!
//! `TiDBDriver` and `TiDBContext` wiring `tidb-server` to layered `tidb_session::Session`.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};
use tidb_base::mysql::SQLMode;
use tidb_base::tls::TlsConnectionState;
use tidb_chunk::chunk::Chunk;
use tidb_kv::kv::Storage;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::ParseOptions;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_privilege::{Handle as PrivHandle, UserPrivileges};
use tidb_runtime::cancel::KillCancel;
use tidb_session::{Dialect, Session};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager, SessionMdlState};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::Oracle;
use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint};

use crate::column::Info;
use crate::driver::{self, IDriver, QueryCtx, QueryStmt};

/// Factory closure producing a per-session `GlobalVarAccessor`.
pub type GlobalVarsFactory = Arc<dyn Fn() -> Box<dyn GlobalVarAccessor> + Send + Sync>;

/// Callback invoked by an authorized `SHUTDOWN` / `COM_SHUTDOWN` statement (D03.1-D6(a)).
pub type ShutdownHook = Arc<dyn Fn() + Send + Sync>;

/// Callback invoked by an authorized `FLUSH PRIVILEGES` / `COM_REFRESH 0x01` to reload the
/// local read-only privilege snapshot.
pub type ReloadPrivilegesHook = Arc<dyn Fn() -> Result<(), Error> + Send + Sync>;

/// Layered driver opening `TiDBContext` instances over a `tidb_kv::kv::Storage`.
pub struct TiDBDriver {
    store: Arc<dyn Storage>,
    oracle: Arc<dyn Oracle>,
    global_vars: GlobalVarsFactory,
    priv_handle: Option<Arc<PrivHandle>>,
    info_schema: Option<tidb_sessiontxn::sctx::InfoSchemaRef>,
    shutdown_hook: Option<ShutdownHook>,
    reload_privileges_hook: Option<ReloadPrivilegesHook>,
}

impl TiDBDriver {
    /// Creates a new [`TiDBDriver`] over `store`, `oracle`, and a global-variable accessor factory.
    // go: NewTiDBDriver L1
    pub fn new(
        store: Arc<dyn Storage>,
        oracle: Arc<dyn Oracle>,
        global_vars: GlobalVarsFactory,
    ) -> Self {
        Self {
            store,
            oracle,
            global_vars,
            priv_handle: None,
            info_schema: None,
            shutdown_hook: None,
            reload_privileges_hook: None,
        }
    }

    /// Attaches a cluster privilege [`PrivHandle`] used for handshake authentication and
    /// per-session privilege checks.
    // glue: privilege handle builder
    pub fn with_privilege_handle(mut self, handle: Arc<PrivHandle>) -> Self {
        self.priv_handle = Some(handle);
        self
    }

    /// Attaches a domain `InfoSchemaV2` snapshot seeded onto opened sessions.
    // glue: domain infoschema builder for COM_FIELD_LIST / query execution
    pub fn with_info_schema(mut self, is: tidb_sessiontxn::sctx::InfoSchemaRef) -> Self {
        self.info_schema = Some(is);
        self
    }

    /// Attaches a local graceful-shutdown callback for authorized `SHUTDOWN` / `COM_SHUTDOWN`
    /// commands (D03.1-D6(a)).
    // glue: local shutdown callback builder
    pub fn with_shutdown_hook(mut self, hook: ShutdownHook) -> Self {
        self.shutdown_hook = Some(hook);
        self
    }

    /// Attaches a local read-only privilege reload callback for authorized `FLUSH PRIVILEGES` /
    /// `COM_REFRESH 0x01`.
    // glue: local privilege reload callback builder
    pub fn with_reload_privileges_hook(mut self, hook: ReloadPrivilegesHook) -> Self {
        self.reload_privileges_hook = Some(hook);
        self
    }
    /// Opens a new [`TiDBContext`] configured with connection ID, capability, collation, and TLS state.
    // go: TiDBDriver.OpenCtx L2 (session-state migration handler and extensions deferred; read-only node)
    pub fn open_tidb_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        _dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<TiDBContext, Error> {
        let accessor = (self.global_vars)();
        let mut se = Session::with_store(
            Dialect::MySQL,
            accessor,
            Arc::clone(&self.store),
            Arc::clone(&self.oracle),
        );
        if let Some(is) = self.info_schema.as_ref() {
            se.set_domain_info_schema(Arc::clone(is));
        }
        se.vars_mut().tls_connection_state = tls_state;
        se.set_collation(i32::from(collation))?;
        se.set_client_capability(capability);
        se.set_connection_id(conn_id);
        let mut ctx = TiDBContext::from_session(se);
        ctx.priv_handle = self.priv_handle.as_ref().map(Arc::clone);
        ctx.shutdown_hook = self.shutdown_hook.as_ref().map(Arc::clone);
        ctx.reload_privileges_hook = self.reload_privileges_hook.as_ref().map(Arc::clone);
        Ok(ctx)
    }
}

#[async_trait]
impl IDriver for TiDBDriver {
    // glue: IDriver trait bridge to TiDBDriver::open_tidb_ctx
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let tc = self.open_tidb_ctx(conn_id, capability, collation, dbname, tls_state)?;
        Ok(Box::new(tc))
    }
}

/// Layered query execution context wrapping a single `tidb_session::Session`.
pub struct TiDBContext {
    session: Session,
    priv_handle: Option<Arc<PrivHandle>>,
    shutdown_hook: Option<ShutdownHook>,
    reload_privileges_hook: Option<ReloadPrivilegesHook>,
}

impl TiDBContext {
    /// Wraps an already-constructed `tidb_session::Session` directly without creating a second one.
    // glue: allows poc-session::NewSession to own a single Session inside TiDBContext
    pub fn from_session(session: Session) -> Self {
        Self {
            session,
            priv_handle: None,
            shutdown_hook: None,
            reload_privileges_hook: None,
        }
    }

    /// Attaches a privilege handle for handshake authentication.
    // glue: privilege handle builder for TiDBContext
    pub fn with_privilege_handle(mut self, handle: Arc<PrivHandle>) -> Self {
        self.priv_handle = Some(handle);
        self
    }

    /// Borrows the underlying `tidb_session::Session`.
    // glue: session accessor
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// Mutably borrows the underlying `tidb_session::Session`.
    // glue: mutable session accessor
    pub fn session_mut(&mut self) -> &mut Session {
        &mut self.session
    }

    /// Consumes this context and returns the underlying `tidb_session::Session`.
    // glue: unwrap inner session
    pub fn into_session(self) -> Session {
        self.session
    }

    /// Returns the warnings accumulated on the current statement context.
    // go: TiDBContext.GetWarnings L1
    pub fn get_warnings(&self) -> Vec<SQLWarn> {
        self.session.vars().stmt_ctx().get_warnings()
    }

    /// Returns the number of warnings accumulated on the current statement context.
    // go: TiDBContext.WarningCount L1
    pub fn warning_count(&self) -> u16 {
        self.session.vars().stmt_ctx().warning_count()
    }

    /// Executes a parsed statement against the underlying `tidb_session::Session`.
    // go: TiDBContext.ExecuteStmt L2 (read-only node omits NonTransactionalDMLStmt and sandbox mode per D04.1 §6)
    pub async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        if let Some(res) = self.try_execute_server_admin_stmt(&stmt.node) {
            return match res {
                Ok(()) => Ok(None),
                Err(err) => {
                    self.session.vars().stmt_ctx().append_error(err.clone());
                    Err(err)
                }
            };
        }
        let rs = match self.session.execute_stmt(*stmt.node, &stmt.raw_sql).await {
            Ok(rs) => rs,
            Err(err) => {
                self.session.vars().stmt_ctx().append_error(err.clone());
                return Err(err);
            }
        };
        Ok(rs.map(crate::resultset::ResultSet::new))
    }

    // glue: D03.1-D6(a) local SHUTDOWN and COM_REFRESH 0x01 FLUSH PRIVILEGES handling
    fn try_execute_server_admin_stmt(
        &mut self,
        stmt: &tidb_parser::ast::Stmt,
    ) -> Option<Result<(), Error>> {
        let tidb_parser::ast::Stmt::Unported(node) = stmt else {
            return None;
        };
        if node.kind == "ShutdownStmt#0" {
            if let Some(pm) = self.session.privilege_manager()
                && !pm.request_verification(
                    &self.session.vars().active_roles,
                    "",
                    "",
                    "",
                    tidb_base::mysql::ShutdownPriv,
                )
            {
                return Some(Err(
                    tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                        .gen_with_stack_by_args(tidb_base::go_args!("SHUTDOWN")),
                ));
            }
            tidb_base::log_info!(
                "execute shutdown statement",
                "conn" => self.session.vars().connection_id,
            );
            if let Some(hook) = self.shutdown_hook.as_ref() {
                hook();
            }
            return Some(Ok(()));
        }
        if node.kind == "FlushStmt#0"
            && let Some(opt) = node
                .children
                .get(1)
                .and_then(|c| c.downcast_ref::<Box<tidb_parser::gen_types::FlushStmt>>())
            && opt.0.as_deref().map(|n| n.kind) == Some("FlushOption#0")
        {
            if let Some(pm) = self.session.privilege_manager()
                && !pm.request_verification(
                    &self.session.vars().active_roles,
                    "",
                    "",
                    "",
                    tidb_base::mysql::ReloadPriv,
                )
            {
                return Some(Err(
                    tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                        .gen_with_stack_by_args(tidb_base::go_args!("RELOAD")),
                ));
            }
            if let Some(hook) = self.reload_privileges_hook.as_ref() {
                return Some(hook());
            }
            return Some(Ok(()));
        }
        None
    }

    /// Closes the session and releases its resources.
    // go: TiDBContext.Close L2 (prepared statement table closes move here in Part 2d)
    pub fn close(&mut self) -> Result<(), Error> {
        self.session.close();
        Ok(())
    }

    /// Returns protocol column metadata (including default values) for `COM_FIELD_LIST`.
    // go: TiDBContext.FieldList L1
    pub async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
        let fields = self.session.field_list(table).await?;
        Ok(fields
            .iter()
            .map(crate::convert::convert_column_info)
            .collect())
    }

    /// Returns TopSQL statement statistics (`None` until TopSQL is ported).
    // go: TiDBContext.GetStmtStats L2 (TopSQL statement stats are not ported yet)
    pub fn get_stmt_stats(&self) -> Option<()> {
        None
    }
}

#[async_trait]
impl QueryCtx for TiDBContext {
    // glue: QueryCtx.status
    fn status(&self) -> u16 {
        self.session.vars().status()
    }

    // glue: QueryCtx.last_message
    fn last_message(&self) -> String {
        self.session.vars().stmt_ctx().get_message()
    }

    // glue: QueryCtx.affected_rows
    fn affected_rows(&self) -> u64 {
        self.session.vars().stmt_ctx().affected_rows()
    }

    // glue: QueryCtx.last_insert_id
    fn last_insert_id(&self) -> u64 {
        self.session.vars().stmt_ctx().last_insert_id()
    }

    // glue: QueryCtx.warnings
    fn warnings(&self) -> Vec<SQLWarn> {
        self.get_warnings()
    }

    // glue: QueryCtx.warning_count
    fn warning_count(&self) -> u16 {
        self.warning_count()
    }

    // glue: QueryCtx.max_allowed_packet
    fn max_allowed_packet(&self) -> u64 {
        self.session.vars().max_allowed_packet
    }

    // glue: QueryCtx.connection_id
    fn connection_id(&self) -> u64 {
        self.session.vars().connection_id
    }

    // glue: QueryCtx.session_alias
    fn session_alias(&self) -> String {
        self.session.vars().session_alias.clone()
    }

    // glue: QueryCtx.enable_redact_log
    fn enable_redact_log(&self) -> String {
        self.session.vars().enable_redact_log.clone()
    }

    // glue: QueryCtx.set_connection_status
    fn set_connection_status(&mut self, status: i32) {
        self.session.vars_mut().connection_status = status;
    }

    // glue: QueryCtx.add_in_packet_bytes
    fn add_in_packet_bytes(&self, bytes: u64) {
        self.session
            .vars()
            .in_packet_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    // glue: QueryCtx.add_out_packet_bytes
    fn add_out_packet_bytes(&self, bytes: u64) {
        self.session
            .vars()
            .out_packet_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    // glue: QueryCtx.get_character_set_results
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        self.session
            .vars_mut()
            .get_session_or_global_system_var("character_set_results")
    }

    // glue: QueryCtx.get_character_set_client
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        self.session
            .vars_mut()
            .get_session_or_global_system_var("character_set_client")
    }

    // glue: QueryCtx.get_global_system_var
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        self.session
            .vars()
            .global_vars_accessor
            .get_global_sys_var(name)
    }

    // glue: QueryCtx.match_identity
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        let Some(handle) = self.priv_handle.as_ref() else {
            return Ok((user.to_owned(), host.to_owned()));
        };
        let up = UserPrivileges::new("", "", Arc::clone(handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| tidb_base::errors::new("user not found"))
    }

    // glue: QueryCtx.auth_plugin_for_user
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let Some(handle) = self.priv_handle.as_ref() else {
            return Ok(tidb_base::mysql::AuthNativePassword.to_owned());
        };
        let up = UserPrivileges::new("", "", Arc::clone(handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }

    // glue: QueryCtx.auth
    fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let has_pwd = if auth_data.is_empty() { "NO" } else { "YES" };
        let Some(handle) = self.priv_handle.as_ref().map(Arc::clone) else {
            // Fail closed when no privilege handle is attached.
            return Err(
                tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    has_pwd
                )),
            );
        };

        let mut up = UserPrivileges::new("", "", Arc::clone(&handle));
        let Some((auth_user, auth_host)) = up.match_identity(&user.username, &user.hostname, true)
        else {
            return Err(
                tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    has_pwd
                )),
            );
        };

        let tls_state = self
            .session
            .vars()
            .tls_connection_state
            .as_ref()
            .map(Arc::clone);
        let info = up.connection_verification(
            user,
            &auth_user,
            &auth_host,
            auth_data,
            salt,
            tls_state.as_deref(),
            is_unix_socket,
            None,
        )?;
        up.auth_success(&auth_user, &auth_host);
        let default_roles = handle.get().get_default_roles(&auth_user, &auth_host);
        self.session.set_privilege_manager(Some(Arc::new(up)));
        let vars = self.session.vars_mut();
        vars.user = Some(UserIdentity {
            username: user.username.clone(),
            hostname: user.hostname.clone(),
            current_user: false,
            auth_username: auth_user,
            auth_hostname: auth_host,
            auth_plugin: user.auth_plugin.clone(),
        });
        vars.active_roles = default_roles;
        if tidb_sessionctx::variable::tidb_vars::EnableResourceControl
            .load(std::sync::atomic::Ordering::SeqCst)
            && !info.resource_group_name.is_empty()
        {
            vars.resource_group_name = info.resource_group_name;
        }
        Ok(())
    }

    // glue: QueryCtx.auth_without_verification
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        let Some(handle) = self.priv_handle.as_ref().map(Arc::clone) else {
            self.session.vars_mut().user = Some(user.clone());
            return true;
        };
        let mut up = UserPrivileges::new("", "", Arc::clone(&handle));
        let auth_user = if user.auth_username.is_empty() {
            user.username.as_str()
        } else {
            user.auth_username.as_str()
        };
        let auth_host = if user.auth_hostname.is_empty() {
            user.hostname.as_str()
        } else {
            user.auth_hostname.as_str()
        };
        if !up.get_auth_without_verification(auth_user, auth_host) {
            return false;
        }
        let default_roles = handle.get().get_default_roles(&up.user, &up.host);
        self.session.set_privilege_manager(Some(Arc::new(up)));
        let vars = self.session.vars_mut();
        vars.user = Some(user.clone());
        vars.active_roles = default_roles;
        true
    }

    // glue: QueryCtx.set_port
    fn set_port(&mut self, port: &str) {
        self.session.vars_mut().port = port.to_owned();
    }

    // glue: QueryCtx.set_compression_level
    fn set_compression_level(&mut self, level: i32) {
        self.session.vars_mut().compression_level = i64::from(level);
    }

    // glue: QueryCtx.set_compression_algorithm
    fn set_compression_algorithm(&mut self, alg: isize) {
        self.session.vars_mut().compression_algorithm = alg as i64;
    }

    // glue: QueryCtx.has_connection_admin_priv
    fn has_connection_admin_priv(&self) -> bool {
        let Some(pm) = self.session.privilege_manager() else {
            return false;
        };
        pm.request_dynamic_verification(
            &self.session.vars().active_roles,
            "CONNECTION_ADMIN",
            false,
        )
    }

    // glue: QueryCtx.set_client_capability
    fn set_client_capability(&mut self, capability: u32) {
        self.session.set_client_capability(capability);
    }

    // glue: QueryCtx.set_collation
    fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        self.session.set_collation(co_id)
    }

    // glue: QueryCtx.set_session_manager
    fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
        self.session.set_session_manager(sm);
    }

    // glue: QueryCtx.show_process
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.session.show_process()
    }

    // glue: QueryCtx.sql_killer
    fn sql_killer(&self) -> Arc<SqlKiller> {
        self.session.sql_killer()
    }

    // glue: QueryCtx.kill_cancel
    fn kill_cancel(&self) -> KillCancel {
        self.session.kill_cancel()
    }

    // glue: QueryCtx.process_info_slot
    fn process_info_slot(&self) -> Arc<ArcSwapOption<ProcessInfo>> {
        self.session.process_info_slot()
    }

    // glue: QueryCtx.on_stmt_error_for_next_action
    fn on_stmt_error_for_next_action(
        &mut self,
        point: StmtErrorHandlePoint,
        err: Error,
    ) -> (StmtErrorAction, Result<(), Error>) {
        self.session.on_stmt_error_for_next_action(point, err)
    }

    // glue: QueryCtx.set_retrying
    fn set_retrying(&mut self, retrying: bool) {
        self.session.vars_mut().state.retry_info.retrying = retrying;
    }

    // glue: QueryCtx.is_retrying
    fn is_retrying(&self) -> bool {
        self.session.vars().state.retry_info.retrying
    }

    // glue: QueryCtx.parse
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let vars = self.session.vars();
        let opts = ParseOptions {
            window_functions: vars.enable_window_function,
            sql_mode: SQLMode(vars.sql_mode),
        };
        let out =
            tidb_parser::parse(sql, &opts).map_err(|e| tidb_parser::format_parse_error(sql, &e))?;
        let warns = out
            .warnings
            .iter()
            .map(|d| SQLWarn {
                level: WarnLevelWarning.into(),
                err: if d.code != 0 {
                    tidb_base::terror::ClassParser.synthesize(d.code, d.msg.clone())
                } else {
                    tidb_base::errors::new(d.msg.clone())
                },
            })
            .collect();
        let spans = out.stmt_spans;
        let stmts = out
            .stmts
            .into_iter()
            .enumerate()
            .map(|(idx, node)| {
                let raw_sql = spans
                    .get(idx)
                    .and_then(|sp| sql.get(sp.start()..sp.end()))
                    .unwrap_or(sql)
                    .to_owned();
                QueryStmt {
                    node: Box::new(node),
                    raw_sql,
                }
            })
            .collect();
        Ok((stmts, warns))
    }

    // glue: QueryCtx.execute_stmt delegating to TiDBContext::execute_stmt
    async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        let rs = TiDBContext::execute_stmt(self, stmt).await?;
        Ok(rs.map(|r| Box::new(r) as Box<dyn driver::ResultSet>))
    }

    // glue: QueryCtx.close
    fn close(&mut self) -> Result<(), Error> {
        TiDBContext::close(self)
    }

    // glue: QueryCtx.user
    fn user(&self) -> Option<UserIdentity> {
        self.session.vars().user.clone()
    }

    // glue: QueryCtx.resource_group_name
    fn resource_group_name(&self) -> String {
        self.session.vars().resource_group_name.clone()
    }

    // glue: QueryCtx.client_capability
    fn client_capability(&self) -> u32 {
        self.session.vars().client_capability
    }

    // glue: QueryCtx.in_txn
    fn in_txn(&self) -> bool {
        self.session.vars().in_txn()
    }

    // glue: QueryCtx.idle_transaction_timeout
    fn idle_transaction_timeout(&self) -> i64 {
        self.session.vars().idle_transaction_timeout
    }

    // glue: QueryCtx.get_system_var
    fn get_system_var(&self, name: &str) -> (String, bool) {
        self.session.vars().get_system_var(name)
    }

    // glue: QueryCtx.multi_statement_mode
    fn multi_statement_mode(&self) -> i64 {
        self.session.vars().multi_statement_mode
    }

    // glue: QueryCtx.set_in_multi_stmts
    fn set_in_multi_stmts(&mut self, in_multi: bool) {
        self.session.vars_mut().in_multi_stmts = in_multi;
    }

    // glue: QueryCtx.append_warnings
    fn append_warnings(&mut self, warns: &[SQLWarn]) {
        self.session.vars().stmt_ctx().append_warnings(warns);
    }

    // glue: QueryCtx.detach_mem_disk_tracker
    fn detach_mem_disk_tracker(&self) {
        self.session.vars().stmt_ctx().detach_mem_disk_tracker();
    }

    // glue: QueryCtx.readable_txn_mode
    fn readable_txn_mode(&self) -> String {
        self.session.vars().get_readable_txn_mode()
    }

    // glue: QueryCtx.txn_timestamp
    fn txn_timestamp(&self) -> u64 {
        let txn_ctx = &self.session.vars().state.txn_ctx;
        if txn_ctx.start_ts != 0 {
            txn_ctx.start_ts
        } else {
            txn_ctx.stale_read_ts
        }
    }

    // glue: QueryCtx.stmt_type
    fn stmt_type(&self) -> String {
        self.session.vars().stmt_ctx().stmt_type.clone()
    }

    // glue: QueryCtx.stmt_resource_group_name
    fn stmt_resource_group_name(&self) -> String {
        let rg = self.session.vars().stmt_ctx().resource_group_name.clone();
        if rg.is_empty() {
            self.session.vars().resource_group_name.clone()
        } else {
            rg
        }
    }

    // glue: QueryCtx.exec_details_metrics
    fn exec_details_metrics(&self) -> (u64, Option<u64>) {
        let ed = self.session.vars().stmt_ctx().get_exec_details();
        let req_cnt = u64::try_from(ed.request_count).unwrap_or(0);
        let processed = ed
            .scan_detail
            .as_ref()
            .map(|sd| u64::try_from(sd.processed_keys).unwrap_or(0));
        (req_cnt, processed)
    }

    // glue: QueryCtx.db_names (Go session.GetDBNames)
    fn db_names(&self) -> Vec<String> {
        if !tidb_base::config::get_global_config()
            .status
            .record_db_label
        {
            return vec![String::new()];
        }
        let mut names = std::collections::BTreeSet::new();
        for t in &self.session.vars().stmt_ctx().tables {
            names.insert(t.db.clone());
        }
        if names.is_empty() {
            names.insert(self.session.vars().current_db.clone());
        }
        names.into_iter().collect()
    }

    // glue: QueryCtx.is_last_execute_ddl
    fn is_last_execute_ddl(&self) -> bool {
        let key = tidb_sessionctx::context::LastExecuteDDL.to_string();
        self.session.value(&key).is_some()
    }

    // glue: QueryCtx.set_command_value
    fn set_command_value(&mut self, cmd: u8) {
        self.session.set_command_value(cmd);
    }

    // glue: QueryCtx.set_process_info
    fn set_process_info(
        &mut self,
        sql: &str,
        t: std::time::SystemTime,
        command: u8,
        max_execution_time: u64,
    ) {
        self.session
            .set_process_info(sql, t, command, max_execution_time);
    }

    // glue: QueryCtx.reset_packet_bytes
    fn reset_packet_bytes(&self) {
        self.session
            .vars()
            .in_packet_bytes
            .store(0, Ordering::Relaxed);
        self.session
            .vars()
            .out_packet_bytes
            .store(0, Ordering::Relaxed);
    }

    // glue: QueryCtx.set_connection_info
    fn set_connection_info(
        &mut self,
        info: tidb_sessionctx::variable::session_methods::ConnectionInfo,
    ) {
        self.session.vars_mut().connection_info = Some(info);
    }

    // glue: QueryCtx.field_list
    async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
        TiDBContext::field_list(self, table).await
    }

    // glue: QueryCtx.as_tidb_session
    fn as_tidb_session(&self) -> Option<&Session> {
        Some(&self.session)
    }

    // glue: QueryCtx.as_tidb_session_mut
    fn as_tidb_session_mut(&mut self) -> Option<&mut Session> {
        Some(&mut self.session)
    }

    // glue: QueryCtx.live_mdl_slots
    fn live_mdl_slots(&self) -> Vec<Arc<parking_lot::Mutex<SessionMdlState>>> {
        vec![self.session.vars().live_mdl_slot()]
    }

    // glue: QueryCtx.as_any
    fn as_any(&self) -> &dyn Any {
        self
    }

    // glue: QueryCtx.as_any_mut
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[async_trait]
impl driver::ResultSet for crate::resultset::ResultSet {
    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::new_chunk
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        crate::resultset::ResultSet::new_chunk(self)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::next
    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::next(self, se, req).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::finish
    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::finish(self, se).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::close(self, se).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::is_closed
    fn is_closed(&self) -> bool {
        crate::resultset::ResultSet::is_closed(self)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::columns
    fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::columns(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::field_types
    fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::field_types(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::try_detach
    fn try_detach(&mut self, ctx: &dyn QueryCtx) -> Result<bool, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::try_detach(self, se)
    }
}
