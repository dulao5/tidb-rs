//! Dedicated whole-line `MemorySink` log parity integration test binary for D03.1 Part 2f:
//! verifies `#473` listen logs (TCP `[addr=...]`, Unix `[socket=...]`, PROXY TCP `[host=...]`
//! and PROXY Unix `[socket=...]`), `ProxyProtocol networks parameter invalid`,
//! `too many connections`, `setting tidb-server to report unhealthy (shutting-down)`,
//! `start drain clients`, `all sessions quit in drain wait time`, and `kill all connections.`.

use std::any::Any;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::config::{Config, LogConfig};
use tidb_base::contextutil::SQLWarn;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, mysql};
use tidb_log::sink::{LogSink, MemorySink};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};

struct DummyDriver;
struct DummyCtx(Arc<SqlKiller>);

#[async_trait]
impl IDriver for DummyDriver {
    async fn open_ctx(
        &self,
        _conn_id: u64,
        _capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        Ok(Box::new(DummyCtx(SqlKiller::new())))
    }
}

#[async_trait]
impl QueryCtx for DummyCtx {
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
        1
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
    fn auth_plugin_for_user(&self, _auth_user: &str, _auth_host: &str) -> Result<String, Error> {
        Ok(mysql::AuthNativePassword.to_owned())
    }
    async fn auth(
        &mut self,
        _user: &UserIdentity,
        _auth_data: &[u8],
        _salt: &[u8],
        _is_unix_socket: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn auth_without_verification(&mut self, _user: &UserIdentity) -> bool {
        true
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
        Arc::clone(&self.0)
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

fn normalize_line(line: &str) -> String {
    assert!(
        !line.contains('\n') && !line.contains('\r'),
        "log line must be single-line: {line:?}"
    );
    let Some((level_part, rest)) = line.split_once("] [") else {
        return line.to_owned();
    };
    let Some((caller, tail)) = rest.split_once("] ") else {
        return line.to_owned();
    };
    let Some((file, line_no)) = caller.rsplit_once(':') else {
        return line.to_owned();
    };
    assert!(
        !line_no.is_empty() && line_no.bytes().all(|b| b.is_ascii_digit()),
        "expected numeric caller line in {line:?}"
    );
    format!("{level_part}] [{file}:<LINE>] {tail}")
}

fn unique_sock(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "tidb-rs-part2f-log-{tag}-{}-{n}.sock",
        std::process::id()
    ))
}

#[tokio::test]
async fn lifecycle_log_parity_whole_line() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(&cfg, "", Arc::clone(&sink) as Arc<dyn LogSink>, None)
        .expect("init global logger");

    // 1. TCP listen log + PROXY TCP listen log (#473, Go server.go:315, 350).
    let mut s_cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    s_cfg.proxy_protocol.networks = "*".to_owned();
    let srv = Server::new_server(
        s_cfg,
        Arc::new(DummyDriver),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    srv.set_allow_ephemeral_port(true);
    let _ = sink.take();
    srv.init_tidb_listener().unwrap();
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            "[INFO] [server.rs:<LINE>] [\"server is running MySQL protocol\"] [addr=127.0.0.1:0]",
            "[INFO] [server.rs:<LINE>] [\"server is running MySQL protocol (through PROXY protocol)\"] [host=127.0.0.1]",
        ]
    );

    // 2. Unix socket listen log + PROXY Unix listen log (#473, Go server.go:329, 353).
    let sock_path = unique_sock("unix-pp");
    let sock_str = sock_path.to_string_lossy().into_owned();
    let mut u_cfg = Config {
        host: String::new(),
        port: 0,
        socket: sock_str.clone(),
        ..Config::default()
    };
    u_cfg.proxy_protocol.networks = "*".to_owned();
    let usrv = Server::new_server(
        u_cfg,
        Arc::new(DummyDriver),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    let _ = sink.take();
    usrv.init_tidb_listener().unwrap();
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            format!(
                "[INFO] [server.rs:<LINE>] [\"server is running MySQL protocol\"] [socket={sock_str}]"
            ),
            format!(
                "[INFO] [server.rs:<LINE>] [\"server is running MySQL protocol (through PROXY protocol)\"] [socket={sock_str}]"
            ),
        ]
    );
    usrv.close_listener().await;
    let _ = std::fs::remove_file(&sock_path);

    // 3. Invalid ProxyProtocol networks log (Go server.go:345).
    let mut bad_cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    bad_cfg.proxy_protocol.networks = "bad-cidr".to_owned();
    let bad_srv = Server::new_server(
        bad_cfg,
        Arc::new(DummyDriver),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    bad_srv.set_allow_ephemeral_port(true);
    let _ = sink.take();
    assert!(bad_srv.init_tidb_listener().is_err());
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert!(
        lines.iter().any(|l| {
            l == "[ERROR] [server.rs:<LINE>] [\"ProxyProtocol networks parameter invalid\"]"
        }),
        "missing invalid ProxyProtocol log: {lines:?}"
    );

    // 4. Too many connections log (Go server.go:819).
    srv.set_max_connections(1);
    srv.set_extra_connection_count(1);
    let _ = sink.take();
    assert!(srv.check_connection_count().is_err());
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            "[ERROR] [server.rs:<LINE>] [\"too many connections\"] [\"max connections\"=1] [error=\"[server:1040]Too many connections\"]",
        ]
    );

    // 5. Graceful shutdown sequence logs (Go server.go:591, 1014, 1060, 990).
    let _ = sink.take();
    srv.close().await;
    srv.drain_clients(Duration::from_millis(200), Duration::from_millis(100))
        .await;
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            "[INFO] [server.rs:<LINE>] [\"setting tidb-server to report unhealthy (shutting-down)\"]",
            "[INFO] [server.rs:<LINE>] [\"start drain clients\"]",
            "[INFO] [server.rs:<LINE>] [\"all sessions quit in drain wait time\"]",
            "[INFO] [session_mgr.rs:<LINE>] [\"kill all connections.\"] [category=server]",
        ]
    );
}
