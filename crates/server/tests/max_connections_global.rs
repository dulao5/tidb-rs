//! Regression test for #890 / #1110: live `SET GLOBAL max_connections` updates in global
//! config must take effect over TCP even when the server starts with a non-zero
//! `[instance] max_connections` (e.g. `100`), matching Go TiDB `pkg/server/server.go:810-824`.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::config::{Config, get_global_config, store_global_config, update_global_config};
use tidb_base::contextutil::SQLWarn;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, errors, mysql};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::{get_sys_var, session::SessionVars};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

struct RestoreGlobalCfg(Config);
impl Drop for RestoreGlobalCfg {
    fn drop(&mut self) {
        store_global_config(Arc::new(self.0.clone()));
    }
}

async fn read_mysql_packet<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    r.read_exact(&mut hdr).await?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let seq = hdr[3];
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok((seq, payload))
}

async fn write_mysql_packet<W: AsyncWrite + Unpin>(
    w: &mut W,
    seq: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    w.write_all(&hdr).await?;
    w.write_all(payload).await?;
    w.flush().await
}

fn build_handshake_response(user: &str) -> Vec<u8> {
    let cap: u32 = mysql::ClientProtocol41
        | mysql::ClientLongPassword
        | mysql::ClientSecureConnection
        | mysql::ClientPluginAuth
        | mysql::ClientDeprecateEOF;
    let mut body = Vec::new();
    body.extend_from_slice(&cap.to_le_bytes());
    body.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
    body.push(mysql::DefaultCollationID as u8);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.push(0);
    body.extend_from_slice(mysql::AuthNativePassword.as_bytes());
    body.push(0);
    body
}

async fn perform_handshake(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let (seq, greeting) = read_mysql_packet(stream).await?;
    if greeting[0] == mysql::ErrHeader {
        return Ok(greeting);
    }
    assert_eq!(seq, 0);
    assert_eq!(greeting[0], 10);
    let resp = build_handshake_response("root");
    write_mysql_packet(stream, 1, &resp).await?;
    let (_seq, reply) = read_mysql_packet(stream).await?;
    Ok(reply)
}

fn err_code_from_packet(payload: &[u8]) -> u16 {
    assert_eq!(
        payload[0],
        mysql::ErrHeader,
        "expected ERR packet, got {payload:?}"
    );
    u16::from_le_bytes([payload[1], payload[2]])
}

struct WireDriver {
    priv_handle: Arc<PrivHandle>,
}

struct WireCtx {
    conn_id: u64,
    priv_handle: Arc<PrivHandle>,
    user: Option<UserIdentity>,
    killer: Arc<SqlKiller>,
    port: String,
}

#[async_trait]
impl IDriver for WireDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        _capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        Ok(Box::new(WireCtx {
            conn_id,
            priv_handle: Arc::clone(&self.priv_handle),
            user: None,
            killer: SqlKiller::new(),
            port: String::new(),
        }))
    }
}

#[async_trait]
impl QueryCtx for WireCtx {
    fn status(&self) -> u16 {
        mysql::ServerStatusAutocommit
    }
    fn last_message(&self) -> String {
        String::new()
    }
    fn affected_rows(&self) -> u64 {
        0
    }
    fn last_insert_id(&self) -> u64 {
        0
    }
    fn warnings(&self) -> Vec<SQLWarn> {
        Vec::new()
    }
    fn warning_count(&self) -> u16 {
        0
    }
    fn max_allowed_packet(&self) -> u64 {
        64 * 1024 * 1024
    }
    fn connection_id(&self) -> u64 {
        self.conn_id
    }
    fn session_alias(&self) -> String {
        String::new()
    }
    fn enable_redact_log(&self) -> String {
        "OFF".to_owned()
    }
    fn set_connection_status(&mut self, _status: i32) {}
    fn add_in_packet_bytes(&self, _bytes: u64) {}
    fn add_out_packet_bytes(&self, _bytes: u64) {}
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        match name {
            "default_authentication_plugin" => Ok(mysql::AuthNativePassword.to_owned()),
            _ => Ok(String::new()),
        }
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.priv_handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| errors::new("user not found"))
    }
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.priv_handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.priv_handle));
        let (auth_user, auth_host) = up
            .match_identity(&user.username, &user.hostname, true)
            .ok_or_else(|| errors::new("access denied"))?;
        up.connection_verification_async(
            user,
            &auth_user,
            &auth_host,
            auth_data,
            salt,
            None,
            is_unix_socket,
            None,
        )
        .await?;
        let mut bound = user.clone();
        bound.auth_username = auth_user;
        bound.auth_hostname = auth_host;
        self.user = Some(bound);
        Ok(())
    }
    fn set_port(&mut self, port: &str) {
        self.port = port.to_owned();
    }
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        true
    }
    fn set_client_capability(&mut self, _capability: u32) {}
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        Some(Arc::new(ProcessInfo {
            id: self.conn_id,
            user: "root".to_owned(),
            host: "127.0.0.1".to_owned(),
            port: self.port.clone(),
            ..Default::default()
        }))
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn parse(&mut self, _sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        Ok((Vec::new(), Vec::new()))
    }
    async fn execute_stmt(
        &mut self,
        _stmt: QueryStmt,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        Ok(None)
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[tokio::test]
async fn tcp_server_honors_set_global_max_connections_over_nonzero_startup_config() {
    let _restore = RestoreGlobalCfg((**get_global_config()).clone());

    // Start the server exactly like `crates/server-bin/src/main.rs:1241` with
    // `[instance] max_connections = 100` in global config.
    update_global_config(|c| {
        c.host = "127.0.0.1".to_owned();
        c.port = 0;
        c.instance.max_connections = 100;
    });
    let startup_cfg = (**get_global_config()).clone();

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "root", mysql::AllPrivMask));
    let driver = Arc::new(WireDriver {
        priv_handle: Arc::new(PrivHandle::new(mp)),
    });
    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_with_config_and_sysvar_ready(
        startup_cfg,
        driver,
        Arc::clone(&mgr),
        None,
        Arc::new(AtomicBool::new(true)),
    )
    .unwrap();
    srv.set_allow_ephemeral_port(true);
    let mut ready = srv.ready_receiver();
    let srv_run = Arc::clone(&srv);
    let handle = tokio::spawn(async move { srv_run.run().await });
    ready.wait_for(|&v| v).await.unwrap();
    let addr = srv.listen_addr().unwrap();

    // Execute `SET GLOBAL max_connections = 2` via the ported SetGlobal hook.
    struct NoopGlobalAccessor;
    impl tidb_sessionctx::variable::session::GlobalVarAccessor for NoopGlobalAccessor {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            Ok(get_sys_var(name).map_or_else(String::new, |sv| sv.value.clone()))
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Err(errors::new("empty"))
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }
    let mut vars = SessionVars::new(Box::new(NoopGlobalAccessor));
    let sv = get_sys_var("max_connections").unwrap();
    sv.set_global_from_hook(&mut vars, "2", false).unwrap();
    assert_eq!(sv.get_global_from_hook(&mut vars).unwrap(), "2");

    // Connections 1 and 2 succeed.
    let mut c1 = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        perform_handshake(&mut c1).await.unwrap()[0],
        mysql::OKHeader
    );
    let mut c2 = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        perform_handshake(&mut c2).await.unwrap()[0],
        mysql::OKHeader
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(srv.connection_count(), 2);

    // Connection 3 MUST be refused with 1040 Too many connections (fails on c6bbecc8!).
    let mut c3 = TcpStream::connect(addr).await.unwrap();
    let pkt3 = perform_handshake(&mut c3).await.unwrap();
    assert_eq!(
        err_code_from_packet(&pkt3),
        errno::ErrConCount,
        "3rd connection must fail with 1040 after SET GLOBAL max_connections = 2"
    );
    drop(c3);

    // `SET GLOBAL max_connections = 0` lifts the cap back to unlimited.
    sv.set_global_from_hook(&mut vars, "0", false).unwrap();
    let mut c3_after = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        perform_handshake(&mut c3_after).await.unwrap()[0],
        mysql::OKHeader,
        "3rd connection must succeed after SET GLOBAL max_connections = 0"
    );

    drop(c1);
    drop(c2);
    drop(c3_after);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
}
