//! `tidb_server_tokens` follows the statement-admission token: a `ClientConn::dispatch` task
//! aborted while holding (or waiting for) a token does not leak either the limiter slot or the
//! `tidb_server_tokens` gauge. Dedicated test binary because the Prometheus gauge is global.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::config::Config;
use tidb_base::contextutil::SQLWarn;
use tidb_base::{Error, errors, mysql};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::ClientConn;
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tokio::io::AsyncWriteExt;
use tokio::sync::Notify;

struct BlockingDriver {
    entered: Arc<Notify>,
}

struct BlockingCtx {
    conn_id: u64,
    killer: Arc<SqlKiller>,
    entered: Arc<Notify>,
}

#[async_trait]
impl IDriver for BlockingDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        _capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let killer = Arc::new(SqlKiller::default());
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        Ok(Box::new(BlockingCtx {
            conn_id,
            killer,
            entered: Arc::clone(&self.entered),
        }))
    }
}

#[async_trait]
impl QueryCtx for BlockingCtx {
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
    fn get_global_system_var(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        Ok((user.to_owned(), host.to_owned()))
    }
    fn auth_plugin_for_user(&self, _u: &str, _h: &str) -> Result<String, Error> {
        Ok(mysql::AuthNativePassword.to_owned())
    }
    fn auth(
        &mut self,
        _user: &UserIdentity,
        _auth_data: &[u8],
        _salt: &[u8],
        _is_unix_socket: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn set_port(&mut self, _port: &str) {}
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
        None
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let mut parsed =
            tidb_parser::parse(sql, &Default::default()).map_err(|e| errors::new(e.to_string()))?;
        let stmts = parsed
            .stmts
            .drain(..)
            .map(|node| QueryStmt {
                raw_sql: sql.to_owned(),
                node: Box::new(node),
            })
            .collect();
        Ok((stmts, Vec::new()))
    }
    async fn execute_stmt(
        &mut self,
        _stmt: QueryStmt,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        self.entered.notify_one();
        tokio::time::sleep(Duration::from_secs(3600)).await;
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
async fn aborted_command_releases_token_and_gauge() {
    let entered = Arc::new(Notify::new());
    let cfg = Config {
        token_limit: 1,
        ..Config::default()
    };
    let srv = Server::new_server(
        cfg,
        Arc::new(BlockingDriver {
            entered: Arc::clone(&entered),
        }),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    let base = tidb_metrics::tokens();

    // 1. A ClientConn::run task holding the single admission token inside dispatch is aborted
    //    mid-query: DispatchGuard::drop must release both the limiter slot and the gauge.
    let (server_io, mut client_io) = tokio::io::duplex(4096);
    let mut cc = ClientConn::with_server(1, Arc::clone(&srv), BufferedReadConn::new(server_io));
    cc.set_capability(mysql::ClientProtocol41);
    cc.set_ctx(Some(Box::new(BlockingCtx {
        conn_id: 1,
        killer: Arc::new(SqlKiller::default()),
        entered: Arc::clone(&entered),
    })));
    let h = tokio::spawn(async move {
        cc.run().await;
    });

    // Send COM_QUERY "SELECT 1" (payload len = 9, seq = 0).
    let payload = b"\x03SELECT 1";
    let hdr = [payload.len() as u8, 0, 0, 0];
    client_io.write_all(&hdr).await.unwrap();
    client_io.write_all(payload).await.unwrap();
    client_io.flush().await.unwrap();

    entered.notified().await;
    assert_eq!(tidb_metrics::tokens(), base + 1);

    // A second waiter trying to acquire the single token is blocked and then aborted.
    let srv_wait = Arc::clone(&srv);
    let waiter = tokio::spawn(async move {
        let _tok = srv_wait.get_token().await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !waiter.is_finished(),
        "second waiter must block on token_limit=1"
    );
    waiter.abort();
    let _ = waiter.await;
    assert_eq!(tidb_metrics::tokens(), base + 1);

    // Aborting the holder releases both the gauge and the limiter slot.
    h.abort();
    let _ = h.await;
    assert_eq!(tidb_metrics::tokens(), base);

    // 2. The single token is immediately acquirable and releasable again.
    let tok = tokio::time::timeout(Duration::from_secs(1), srv.get_token())
        .await
        .expect("token slot must be released after holder abort");
    assert_eq!(tidb_metrics::tokens(), base + 1);
    srv.release_token(tok);
    assert_eq!(tidb_metrics::tokens(), base);
}
