//! go-file: pkg/server/driver_tidb.go
//!
//! `TiDBDriver` and `TiDBContext` wiring `tidb-server` to layered `tidb_session::Session`.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;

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
use tidb_privilege::{GLOBAL_JWKS, Handle as PrivHandle, JwksImpl, UserPrivileges};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::Oracle;

use crate::column::Info;
use crate::driver::{self, IDriver, QueryCtx, QueryStmt};

/// Factory closure producing a per-session `GlobalVarAccessor`.
pub type GlobalVarsFactory = Arc<dyn Fn() -> Box<dyn GlobalVarAccessor> + Send + Sync>;

/// Layered driver opening `TiDBContext` instances over a `tidb_kv::kv::Storage`.
pub struct TiDBDriver {
    store: Arc<dyn Storage>,
    oracle: Arc<dyn Oracle>,
    global_vars: GlobalVarsFactory,
    priv_handle: Option<Arc<PrivHandle>>,
    jwks: Option<Arc<JwksImpl>>,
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
            jwks: None,
        }
    }

    /// Attaches a cluster privilege [`PrivHandle`] used for handshake authentication and
    /// per-session privilege checks.
    // glue: privilege handle builder
    pub fn with_privilege_handle(mut self, handle: Arc<PrivHandle>) -> Self {
        self.priv_handle = Some(handle);
        self
    }

    /// Attaches a custom [`JwksImpl`] (defaults to [`GLOBAL_JWKS`] when unset; useful in tests).
    // glue: custom JWKS builder for tidb_auth_token tests
    pub fn with_jwks(mut self, jwks: Arc<JwksImpl>) -> Self {
        self.jwks = Some(jwks);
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
        se.vars_mut().tls_connection_state = tls_state;
        se.set_collation(i32::from(collation))?;
        se.set_client_capability(capability);
        se.set_connection_id(conn_id);
        let mut ctx = TiDBContext::from_session(se);
        ctx.priv_handle = self.priv_handle.as_ref().map(Arc::clone);
        ctx.jwks = self.jwks.as_ref().map(Arc::clone);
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
    jwks: Option<Arc<JwksImpl>>,
}

impl TiDBContext {
    /// Wraps an already-constructed `tidb_session::Session` directly without creating a second one.
    // glue: allows poc-session::NewSession to own a single Session inside TiDBContext
    pub fn from_session(session: Session) -> Self {
        Self {
            session,
            priv_handle: None,
            jwks: None,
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
        let rs = match self.session.execute_stmt(*stmt.node, &stmt.raw_sql).await {
            Ok(rs) => rs,
            Err(err) => {
                self.session.vars().stmt_ctx().append_error(err.clone());
                return Err(err);
            }
        };
        Ok(rs.map(crate::resultset::ResultSet::new))
    }

    /// Closes the session and releases its resources.
    // go: TiDBContext.Close L2 (prepared statement table closes move here in Part 2d)
    pub fn close(&mut self) -> Result<(), Error> {
        self.session.close();
        Ok(())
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
        let Some(handle) = self.priv_handle.as_ref().map(Arc::clone) else {
            let mut bound = user.clone();
            if bound.auth_username.is_empty() {
                bound.auth_username = bound.username.clone();
            }
            if bound.auth_hostname.is_empty() {
                bound.auth_hostname = bound.hostname.clone();
            }
            self.session.vars_mut().user = Some(bound);
            return Ok(());
        };

        let mut up = UserPrivileges::new("", "", Arc::clone(&handle));
        let Some((auth_user, auth_host)) = up.match_identity(&user.username, &user.hostname, true)
        else {
            let has_pwd = if auth_data.is_empty() { "NO" } else { "YES" };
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
        let jwks = self.jwks.as_deref().unwrap_or(&*GLOBAL_JWKS);
        let now = tidb_base::gostd::time::now();
        let info = up.connection_verification_with_jwks(
            user,
            &auth_user,
            &auth_host,
            auth_data,
            salt,
            tls_state.as_deref(),
            is_unix_socket,
            jwks,
            &now,
            std::time::SystemTime::now(),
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
        if !info.resource_group_name.is_empty() {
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

    // glue: QueryCtx.as_tidb_session
    fn as_tidb_session(&self) -> Option<&Session> {
        Some(&self.session)
    }

    // glue: QueryCtx.as_tidb_session_mut
    fn as_tidb_session_mut(&mut self) -> Option<&mut Session> {
        Some(&mut self.session)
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
