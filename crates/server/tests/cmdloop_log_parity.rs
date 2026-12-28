//! Dedicated whole-line `MemorySink` log parity integration test binary for D03.1 Part 2c:
//! - 9-field `"command dispatched failed"` (exact Go field names, order, values)
//! - `errStrForLog` (`1062` / `1064` / `1146` no-stack, `1064` redaction `ON`/`MARKER`/`OFF`,
//!   stack trace on other errors)
//! - `3572` `ErrLockAcquireFailAndNoWaitSet` (`DEBUG`, skips `"command dispatched failed"`)
//! - `ErrResultUndetermined` (`WARN` + `Disconnect::Undetermined`)
//! - `ErrCritical` (`FATAL` + `tidb_server_critical_error_total` + hook)
//! - `ClientConn::run` panic recovery (`ERROR "connection running loop panic"`, 5 fields, `1105`,
//!   `tidb_server_panic_total{type="session"}`)
//! - `wait_timeout` & killed-connection timeout INFO logs
//! - `stat.rs` / `writeStats` error logs (`Failed to get ServerInfo for uptime status`,
//!   `Failed to parse TLS certficates to get server status`)

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::config::LogConfig;
use tidb_base::contextutil::SQLWarn;
use tidb_base::errors::{RedactLogDisable, RedactLogEnable, RedactLogMarker};
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, go_args, mysql, terror};
use tidb_log::sink::{LogSink, MemorySink};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_runtime::cancel::ChildToken;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::{CONN_STATUS_WAIT_SHUTDOWN, ClientConn, err_str_for_log};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_server::tls::{ClientAuthMode, TlsServerConfig};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::statusvar::Statistics as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

async fn write_client_packet(stream: &mut tokio::io::DuplexStream, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    stream.write_all(&hdr).await.unwrap();
    stream.write_all(payload).await.unwrap();
    stream.flush().await.unwrap();
}

async fn read_server_packet(stream: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await.unwrap();
    }
    (hdr[3], body)
}

struct LogParityDriver;

#[async_trait]
impl IDriver for LogParityDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        _capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        Ok(Box::new(LogParityCtx::new(conn_id)))
    }
}

struct LogParityCtx {
    conn_id: u64,
    status: u16,
    alias: String,
    redact: String,
    txn_mode: String,
    txn_ts: u64,
    wait_timeout: String,
    killer: Arc<SqlKiller>,
}

impl LogParityCtx {
    fn new(conn_id: u64) -> Self {
        Self {
            conn_id,
            status: mysql::ServerStatusAutocommit,
            alias: String::new(),
            redact: RedactLogDisable.to_owned(),
            txn_mode: "PESSIMISTIC".to_owned(),
            txn_ts: 0,
            wait_timeout: "28800".to_owned(),
            killer: SqlKiller::new(),
        }
    }
}

#[async_trait]
impl QueryCtx for LogParityCtx {
    fn status(&self) -> u16 {
        self.status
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
        self.alias.clone()
    }
    fn enable_redact_log(&self) -> String {
        self.redact.clone()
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
    async fn auth(
        &mut self,
        _u: &UserIdentity,
        _a: &[u8],
        _s: &[u8],
        _ux: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn auth_without_verification(&mut self, _u: &UserIdentity) -> bool {
        true
    }
    fn set_port(&mut self, _p: &str) {}
    fn set_compression_level(&mut self, _l: i32) {}
    fn set_compression_algorithm(&mut self, _a: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        false
    }
    fn set_client_capability(&mut self, _cap: u32) {}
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
    fn get_system_var(&self, name: &str) -> (String, bool) {
        if name == "wait_timeout" {
            return (self.wait_timeout.clone(), true);
        }
        (String::new(), false)
    }
    fn readable_txn_mode(&self) -> String {
        self.txn_mode.clone()
    }
    fn txn_timestamp(&self) -> u64 {
        self.txn_ts
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        if sql.contains("BAD SYNTAX") {
            let err = terror::ClassParser
                .new_std(errno::ErrParse)
                .fast_gen_by_args(go_args![
                    "You have an error in your SQL syntax",
                    "near 'BAD SYNTAX'"
                ]);
            return Err(err);
        }
        let dummy = tidb_parser::parse("SELECT 1", &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap();
        Ok((
            vec![QueryStmt::from_utf8(Box::new(dummy), sql.to_owned())],
            Vec::new(),
        ))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let sql = stmt.raw_sql.as_str();
        if sql == "SET REDACT ON" {
            self.redact = RedactLogEnable.to_owned();
            return Ok(None);
        }
        if sql == "SET REDACT MARKER" {
            self.redact = RedactLogMarker.to_owned();
            return Ok(None);
        }
        if sql == "SET REDACT OFF" {
            self.redact = RedactLogDisable.to_owned();
            return Ok(None);
        }
        if sql == "SET ALIAS" {
            self.alias = "app_ro".to_owned();
            self.txn_ts = 445566;
            return Ok(None);
        }
        if sql == "ERR TABLE" {
            return Err(tidb_infoschema::error::ErrTableNotExists
                .gen_with_stack_by_args(go_args!["test", "no_such_table"]));
        }
        if sql == "ERR KEY EXISTS" {
            return Err(
                tidb_kv::error::ErrKeyExists.gen_with_stack_by_args(go_args!["1", "t.PRIMARY"])
            );
        }
        if sql.starts_with("CREATE USER") {
            return Err(tidb_infoschema::error::ErrTableNotExists
                .gen_with_stack_by_args(go_args!["test", "refused"]));
        }
        if sql == "ERR OVERFLOW" {
            return Err(terror::ClassTypes
                .new_std(errno::ErrDataOutOfRange)
                .gen_with_stack_by_args(go_args!["BIGINT", "(9223372036854775807 + 1)"]));
        }
        if sql == "ERR NOWAIT" {
            return Err(terror::ClassTiKV
                .new_std(errno::ErrLockAcquireFailAndNoWaitSet)
                .fast_gen_by_args(vec![]));
        }
        if sql == "ERR UNDETERMINED" {
            return Err(terror::ErrResultUndetermined.fast_gen_by_args(vec![]));
        }
        if sql == "ERR CRITICAL" {
            return Err(terror::ErrCritical.fast_gen_by_args(vec![]));
        }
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
async fn part2c_command_loop_and_err_str_for_log_whole_line_parity() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(&cfg, "", Arc::clone(&sink) as Arc<dyn LogSink>, None)
        .unwrap();

    // 1. Direct unit checks for `err_str_for_log`:
    let dup = tidb_kv::error::ErrKeyExists.gen_with_stack_by_args(go_args!["42", "PRIMARY"]);
    let dup_bytes = err_str_for_log(&dup, RedactLogDisable);
    assert_eq!(
        String::from_utf8_lossy(&dup_bytes),
        "[kv:1062]Duplicate entry '42' for key 'PRIMARY'"
    );
    assert!(!dup_bytes.contains(&b'\n'), "1062 must omit stack trace");

    let parse_err = terror::ClassParser
        .new_std(errno::ErrParse)
        .gen_with_stack_by_args(go_args!["syntax err", "near 'secret'"]);
    assert!(!err_str_for_log(&parse_err, RedactLogDisable).contains(&b'\n'));
    assert_eq!(
        String::from_utf8_lossy(&err_str_for_log(&parse_err, RedactLogEnable)),
        "fail to parse SQL, and must redact the whole error when enable log redaction"
    );
    assert_eq!(
        String::from_utf8_lossy(&err_str_for_log(&parse_err, RedactLogMarker)),
        "fail to parse SQL, and must redact the whole error when enable log redaction"
    );

    let no_tbl =
        tidb_infoschema::error::ErrTableNotExists.gen_with_stack_by_args(go_args!["db", "t"]);
    let no_tbl_bytes = err_str_for_log(&no_tbl, RedactLogDisable);
    assert_eq!(
        String::from_utf8_lossy(&no_tbl_bytes),
        "[schema:1146]Table 'db.t' doesn't exist"
    );
    assert!(!no_tbl_bytes.contains(&b'\n'), "1146 must omit stack trace");

    let overflow = terror::ClassTypes
        .new_std(errno::ErrDataOutOfRange)
        .gen_with_stack_by_args(go_args!["BIGINT", "x"]);
    let overflow_bytes = err_str_for_log(&overflow, RedactLogDisable);
    let overflow_str = String::from_utf8_lossy(&overflow_bytes);
    assert!(
        overflow_str.starts_with("[types:1690]BIGINT value is out of range in 'x'\n"),
        "non-exempt error must include full stack trace: {overflow_str:?}"
    );

    // 2. Live ClientConn::run tests verifying exact 9-field `"command dispatched failed"` lines.
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(Arc::new(LogParityDriver), mgr, None);
    let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
    let mut cc = ClientConn::with_server(
        7,
        Arc::clone(&server),
        BufferedReadConn::new_with_addr(server_io, "127.0.0.1:54321"),
    );
    cc.set_capability(mysql::ClientProtocol41);
    cc.set_user("root");
    cc.set_collation_id(mysql::DefaultCollationID as u8);
    cc.set_ctx(Some(Box::new(LogParityCtx::new(7))));

    let run_task = tokio::spawn(async move {
        cc.run().await;
    });

    // 2a. 1146 Table not exists -> exact 9-field whole-line match, no stack trace.
    let _ = sink.take();
    write_client_packet(&mut client_io, 0, b"\x03ERR TABLE").await;
    let (_, resp) = read_server_packet(&mut client_io).await;
    assert_eq!(resp[0], mysql::ErrHeader);
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            "[INFO] [conn.rs:<LINE>] [\"command dispatched failed\"] [conn=7] [session_alias=] \
             [connInfo=\"id:7, addr:127.0.0.1:54321 status:10, collation:utf8mb4_bin, user:root\"] \
             [command=Query] [status=\"inTxn:0, autocommit:1\"] [sql=\"ERR TABLE\"] \
             [txn_mode=PESSIMISTIC] [timestamp=0] \
             [err=\"[schema:1146]Table 'test.no_such_table' doesn't exist\"]"
        ]
    );

    // 2b. Set alias + timestamp + redact ON, then trigger 1064 parse error -> redacted err.
    write_client_packet(&mut client_io, 0, b"\x03SET ALIAS").await;
    let _ = read_server_packet(&mut client_io).await;
    write_client_packet(&mut client_io, 0, b"\x03SET REDACT ON").await;
    let _ = read_server_packet(&mut client_io).await;
    let _ = sink.take();

    write_client_packet(&mut client_io, 0, b"\x03SELECT 'pw' BAD SYNTAX").await;
    let (_, resp) = read_server_packet(&mut client_io).await;
    assert_eq!(resp[0], mysql::ErrHeader);
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            "[INFO] [conn.rs:<LINE>] [\"command dispatched failed\"] [conn=7] [session_alias=app_ro] \
             [connInfo=\"id:7, addr:127.0.0.1:54321 status:10, collation:utf8mb4_bin, user:root\"] \
             [command=Query] [status=\"inTxn:0, autocommit:1\"] [sql=\"select ? `bad` `syntax`\"] \
             [txn_mode=PESSIMISTIC] [timestamp=445566] \
             [err=\"fail to parse SQL, and must redact the whole error when enable log redaction\"]"
        ]
    );

    // 2b-marker. Redact MARKER wraps literals in single guillemets (`\u{2039}...\u{203a}`).
    write_client_packet(&mut client_io, 0, b"\x03SET REDACT MARKER").await;
    let _ = read_server_packet(&mut client_io).await;
    let _ = sink.take();
    write_client_packet(&mut client_io, 0, b"\x03SELECT 'pw' BAD SYNTAX").await;
    let (_, resp) = read_server_packet(&mut client_io).await;
    assert_eq!(resp[0], mysql::ErrHeader);
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            "[INFO] [conn.rs:<LINE>] [\"command dispatched failed\"] [conn=7] [session_alias=app_ro] \
             [connInfo=\"id:7, addr:127.0.0.1:54321 status:10, collation:utf8mb4_bin, user:root\"] \
             [command=Query] [status=\"inTxn:0, autocommit:1\"] [sql=\"select \u{2039}pw\u{203a} `bad` `syntax`\"] \
             [txn_mode=PESSIMISTIC] [timestamp=445566] \
             [err=\"fail to parse SQL, and must redact the whole error when enable log redaction\"]"
        ]
    );

    // 2b-credential. A statement that can carry a credential is logged as with redact ON, both
    // the statement and the syntax error that quotes it (ruling R119).
    for redact in ["OFF", "MARKER"] {
        let set = format!("\x03SET REDACT {redact}");
        write_client_packet(&mut client_io, 0, set.as_bytes()).await;
        let _ = read_server_packet(&mut client_io).await;
        for (stmt, sql, err) in [
            (
                "CREATE USER u IDENTIFIED BY 'pw'",
                "create user `u` identified by ?",
                "[schema:1146]Table 'test.refused' doesn't exist",
            ),
            (
                "CREATE USER u IDENTIFED BY 'pw' BAD SYNTAX",
                "create user `u` `identifed` by ? `bad` `syntax`",
                "fail to parse SQL, and must redact the whole error when enable log redaction",
            ),
        ] {
            let _ = sink.take();
            let packet = format!("\x03{stmt}");
            write_client_packet(&mut client_io, 0, packet.as_bytes()).await;
            let (_, resp) = read_server_packet(&mut client_io).await;
            assert_eq!(resp[0], mysql::ErrHeader);
            let lines: Vec<String> = String::from_utf8(sink.take())
                .unwrap()
                .lines()
                .map(normalize_line)
                .collect();
            assert_eq!(
                lines,
                vec![format!(
                    "[INFO] [conn.rs:<LINE>] [\"command dispatched failed\"] [conn=7] [session_alias=app_ro] \
                     [connInfo=\"id:7, addr:127.0.0.1:54321 status:10, collation:utf8mb4_bin, user:root\"] \
                     [command=Query] [status=\"inTxn:0, autocommit:1\"] [sql=\"{sql}\"] \
                     [txn_mode=PESSIMISTIC] [timestamp=445566] \
                     [err=\"{err}\"]"
                )],
                "{redact}"
            );
        }
    }

    // 2c. 1690 overflow -> includes escaped stack trace in [err="...\n..."], and multiline SQL
    //     folds newlines to single spaces.
    write_client_packet(&mut client_io, 0, b"\x03SET REDACT OFF").await;
    let _ = read_server_packet(&mut client_io).await;
    let _ = sink.take();
    write_client_packet(&mut client_io, 0, b"\x03SELECT\n  1,\n  BAD SYNTAX").await;
    let (_, resp) = read_server_packet(&mut client_io).await;
    assert_eq!(resp[0], mysql::ErrHeader);
    let ml_lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(ml_lines.len(), 1);
    assert!(
        ml_lines[0].contains("[sql=\"SELECT   1,   BAD SYNTAX\"]"),
        "expected multiline SQL folded to single spaces: {}",
        ml_lines[0]
    );
    write_client_packet(&mut client_io, 0, b"\x03ERR OVERFLOW").await;
    let (_, resp) = read_server_packet(&mut client_io).await;
    assert_eq!(resp[0], mysql::ErrHeader);
    let out = String::from_utf8(sink.take()).unwrap();
    let line = normalize_line(out.lines().next().unwrap());
    assert!(
        line.starts_with(
            "[INFO] [conn.rs:<LINE>] [\"command dispatched failed\"] [conn=7] [session_alias=app_ro] \
             [connInfo=\"id:7, addr:127.0.0.1:54321 status:10, collation:utf8mb4_bin, user:root\"] \
             [command=Query] [status=\"inTxn:0, autocommit:1\"] [sql=\"ERR OVERFLOW\"] \
             [txn_mode=PESSIMISTIC] [timestamp=445566] \
             [err=\"[types:1690]BIGINT value is out of range in '(9223372036854775807 + 1)'\\n"
        ),
        "unexpected overflow log line: {line}"
    );

    // 2d. 3572 FOR UPDATE NOWAIT -> DEBUG only, no `"command dispatched failed"`.
    let _ = sink.take();
    write_client_packet(&mut client_io, 0, b"\x03ERR NOWAIT").await;
    let (_, resp) = read_server_packet(&mut client_io).await;
    assert_eq!(resp[0], mysql::ErrHeader);
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(lines.len(), 1, "expected only DEBUG line: {lines:?}");
    assert!(
        lines[0].starts_with(
            "[DEBUG] [conn.rs:<LINE>] [\"Expected error for FOR UPDATE NOWAIT\"] [conn=7]"
        ),
        "got: {}",
        lines[0]
    );

    // 2e. ErrResultUndetermined -> WARN + disconnect undetermined + closes connection.
    let undet_before = tidb_metrics::disconnection_total(tidb_metrics::Disconnect::Undetermined);
    let _ = sink.take();
    write_client_packet(&mut client_io, 0, b"\x03ERR UNDETERMINED").await;
    run_task.await.unwrap();
    assert_eq!(
        tidb_metrics::disconnection_total(tidb_metrics::Disconnect::Undetermined),
        undet_before + 1
    );
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert!(
        lines.iter().any(|l| l.starts_with(
            "[WARN] [conn.rs:<LINE>] [\"result undetermined, close this connection\"] [conn=7]"
        )),
        "expected undetermined WARN log: {lines:?}"
    );

    // 3. ErrCritical -> FATAL + critical_error_total + hook.
    let crit_fired = Arc::new(AtomicBool::new(false));
    let crit_flag = Arc::clone(&crit_fired);
    server.set_critical_error_hook(Some(Arc::new(move || {
        crit_flag.store(true, Ordering::SeqCst);
    })));
    let crit_before = tidb_metrics::critical_error_total();
    let (s_io, mut c_io) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::with_server(8, Arc::clone(&server), BufferedReadConn::new(s_io));
    cc.set_capability(mysql::ClientProtocol41);
    cc.set_ctx(Some(Box::new(LogParityCtx::new(8))));
    let _ = sink.take();
    let t = tokio::spawn(async move { cc.run().await });
    write_client_packet(&mut c_io, 0, b"\x03ERR CRITICAL").await;
    t.await.unwrap();
    assert!(crit_fired.load(Ordering::SeqCst));
    assert_eq!(tidb_metrics::critical_error_total(), crit_before + 1);
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert!(
        lines.iter().any(|l| l.starts_with(
            "[FATAL] [conn.rs:<LINE>] [\"critical error, stop the server\"] [conn=8]"
        )),
        "expected FATAL log: {lines:?}"
    );

    // 4. Empty-payload COM_REFRESH panic recovery -> ERROR "connection running loop panic", 1105, panic metric.
    let panic_before = tidb_metrics::panic_total(tidb_metrics::PANIC_SESSION);
    let (s_io, mut c_io) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::with_server(9, Arc::clone(&server), BufferedReadConn::new(s_io));
    cc.set_capability(mysql::ClientProtocol41);
    cc.set_ctx(Some(Box::new(LogParityCtx::new(9))));
    let _ = sink.take();
    let t = tokio::spawn(async move { cc.run().await });
    write_client_packet(&mut c_io, 0, &[mysql::ComRefresh]).await;
    let (_, err_pkt) = read_server_packet(&mut c_io).await;
    assert_eq!(err_pkt[0], mysql::ErrHeader);
    let code = u16::from_le_bytes([err_pkt[1], err_pkt[2]]);
    assert_eq!(code, errno::ErrUnknown);
    t.await.unwrap();
    assert_eq!(
        tidb_metrics::panic_total(tidb_metrics::PANIC_SESSION),
        panic_before + 1
    );
    let out = String::from_utf8(sink.take()).unwrap();
    assert!(
        out.lines().map(normalize_line).any(|l| {
            l.starts_with(
                "[ERROR] [conn.rs:<LINE>] [\"connection running loop panic\"] [conn=9] \
                 [session_alias=] [lastSQL=Refresh] [err=",
            ) && l.contains("] [stack=")
        }),
        "expected 5-field panic log, got:\n{out}"
    );

    // 5. Timeout logs: normal wait_timeout vs killed connection (conn_shutdown).
    let (s_io, _c_io) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::with_server(10, Arc::clone(&server), BufferedReadConn::new(s_io));
    let mut ctx = LogParityCtx::new(10);
    ctx.wait_timeout = "1".to_owned();
    cc.set_ctx(Some(Box::new(ctx)));
    let _ = sink.take();
    cc.run().await;
    let out = String::from_utf8(sink.take()).unwrap();
    assert!(
        out.lines().map(normalize_line).any(|l| {
            l.starts_with(
                "[INFO] [conn.rs:<LINE>] [\"read packet timeout, close this connection\"] [conn=10] [idle=",
            ) && l.contains("] [waitTimeout=1] [error=")
        }),
        "expected wait_timeout INFO log, got:\n{out}"
    );

    let (s_io, _c_io) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::with_server(11, Arc::clone(&server), BufferedReadConn::new(s_io));
    cc.set_ctx(Some(Box::new(LogParityCtx::new(11))));
    let shutdown_tok = ChildToken::new();
    cc.set_conn_shutdown(Some(shutdown_tok.clone()));
    let _ = sink.take();
    let kill_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        shutdown_tok.cancel();
    });
    cc.run().await;
    kill_task.await.unwrap();
    let out = String::from_utf8(sink.take()).unwrap();
    assert!(
        out.lines().map(normalize_line).any(|l| {
            l == "[INFO] [conn.rs:<LINE>] [\"read packet timeout because of killed connection\"] [conn=11]"
        }),
        "expected killed-timeout INFO log, got:\n{out}"
    );
    let _ = CONN_STATUS_WAIT_SHUTDOWN;

    // 6. stat.rs error logs: invalid cert DER & missing ServerInfo.
    server.set_start_timestamp(-1);
    let dummy_provider = Arc::new(rustls::crypto::ring::default_provider());
    let cert_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let rc_cert = cert_params.self_signed(&kp).unwrap();
    let rustls_cfg = rustls::ServerConfig::builder_with_provider(dummy_provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![rc_cert.der().clone()],
            rustls::pki_types::PrivateKeyDer::Pkcs8(kp.serialize_der().into()),
        )
        .unwrap();
    server.update_tls_config(Some(Arc::new(TlsServerConfig {
        server_config: Arc::new(rustls_cfg),
        has_client_ca: false,
        client_auth_mode: ClientAuthMode::NoClientCert,
        certs_der: vec![b"not-valid-der".to_vec()],
    })));
    let _ = sink.take();
    let _ = server.stats(None).unwrap();
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert!(
        lines.iter().any(|l| l.starts_with(
            "[ERROR] [stat.rs:<LINE>] [\"Failed to parse TLS certficates to get server status\"] [error="
        )),
        "expected stat.rs cert error log: {lines:?}"
    );
    assert!(
        lines.iter().any(|l| l.starts_with(
            "[ERROR] [stat.rs:<LINE>] [\"Failed to get ServerInfo for uptime status\"] [error="
        )),
        "expected stat.rs uptime error log: {lines:?}"
    );
}
