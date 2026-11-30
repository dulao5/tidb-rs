//! Go `clientConn.Run`'s deferred recover: a panic while a command runs is written to the
//! client as an error, counted in `tidb_server_panic_total{type="session"}`, and the
//! connection is closed (its session goes with it, so no half-run state survives).
//!
//! The panic is a real one of the ported code that Go has too: a point get whose schema
//! has `_tidb_row_checksum` reading a row in the old (v1) format, where both dereference
//! the missing column info of the checksum column (Go: a nil pointer).

use std::any::Any;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use mysql_async::prelude::*;
use mysql_async::{Opts, OptsBuilder};
use tidb_base::config::Config;
use tidb_base::contextutil::SQLWarn;
use tidb_base::{Error, errors, mysql};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_server::column::Info;
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_types::field_type::new_field_type;

/// `SELECT _tidb_row_checksum FROM t WHERE id = 1` on a v1 row: decodeOldRowValToChunk.
fn read_v1_row_with_checksum_column() {
    use tidb_base::gostd::time::utc;
    use tidb_base::mysql::{PriKeyFlag, TypeLonglong, TypeString};
    use tidb_executor::builder::new_row_decoder;
    use tidb_executor::point_get::decode_row_val_to_chunk;
    use tidb_expression::Column;
    use tidb_expression::schema::new_schema;
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_model::{ColumnInfo, ExtraRowChecksumID, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::exprctx::ExprContextRef;
    use tidb_sessionctx::exprstatic as es;

    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.set_flag(PriKeyFlag);
    let tbl = Arc::new(TableInfo {
        id: 1,
        name: CIStr::new("t"),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        max_column_id: 1,
        ..Default::default()
    });
    let mut ft = new_field_type(TypeString);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_bin");
    let ft = Arc::new(ft);
    let schema = new_schema(vec![Arc::new(Column {
        ret_type: Arc::clone(&ft),
        id: ExtraRowChecksumID as i64,
        unique_id: ExtraRowChecksumID as i64,
        index: 0,
        ..Column::default()
    })]);
    let ev = es::new_eval_context(vec![]);
    let ctx: ExprContextRef = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let rd = new_row_decoder(&ctx, utc(), &schema, &tbl);
    let mut chk = new_chunk_with_capacity(&[ft], 1);
    // An old-format row without columns (Go EncodeOldRow of none: the nil flag).
    let v1_row = [0u8];
    let _ = decode_row_val_to_chunk(
        &*ctx,
        &utc(),
        &schema,
        &tbl,
        &Handle::Int(IntHandle(1)),
        &v1_row,
        &mut chk,
        &rd,
    );
}

struct SingleRowRs {
    cols: Vec<Info>,
    fts: Vec<FieldType>,
    vals: Vec<i64>,
    done: bool,
    closed: bool,
}

#[async_trait]
impl ResultSet for SingleRowRs {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let fts: Vec<Arc<FieldType>> = self.fts.iter().cloned().map(Arc::new).collect();
        Ok(new_chunk_with_capacity(&fts, 1))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        for (i, &v) in self.vals.iter().enumerate() {
            chk.append_int64(i, v);
        }
        Ok(())
    }

    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.cols)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.fts.clone())
    }
}

fn int_rs(pairs: &[(&str, i64)]) -> Box<dyn ResultSet> {
    let mut cols = Vec::with_capacity(pairs.len());
    let mut fts = Vec::with_capacity(pairs.len());
    let mut vals = Vec::with_capacity(pairs.len());
    for &(name, val) in pairs {
        let ft = new_field_type(mysql::TypeLonglong);
        cols.push(Info {
            name: name.to_owned(),
            tp: mysql::TypeLonglong,
            charset: 63,
            column_length: 20,
            ..Info::default()
        });
        fts.push(ft);
        vals.push(val);
    }
    Box::new(SingleRowRs {
        cols,
        fts,
        vals,
        done: false,
        closed: false,
    })
}

struct PanicTestDriver;

struct PanicTestCtx {
    conn_id: u64,
    cap: u32,
    user: Option<UserIdentity>,
    killer: Arc<SqlKiller>,
}

#[async_trait]
impl IDriver for PanicTestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let killer = Arc::new(SqlKiller::default());
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        Ok(Box::new(PanicTestCtx {
            conn_id,
            cap: capability,
            user: None,
            killer,
        }))
    }
}

#[async_trait]
impl QueryCtx for PanicTestCtx {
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
        Ok((user.to_owned(), host.to_owned()))
    }
    fn auth_plugin_for_user(&self, _u: &str, _h: &str) -> Result<String, Error> {
        Ok(mysql::AuthNativePassword.to_owned())
    }
    fn auth(
        &mut self,
        user: &UserIdentity,
        _auth_data: &[u8],
        _salt: &[u8],
        _is_unix_socket: bool,
    ) -> Result<(), Error> {
        self.user = Some(user.clone());
        Ok(())
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        true
    }
    fn set_client_capability(&mut self, capability: u32) {
        self.cap = capability;
    }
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
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn client_capability(&self) -> u32 {
        self.cap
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
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let sql = stmt.raw_sql.trim();
        if sql.contains("_tidb_row_checksum") {
            read_v1_row_with_checksum_column();
        }
        if sql.eq_ignore_ascii_case("SELECT @@max_allowed_packet,@@wait_timeout") {
            return Ok(Some(int_rs(&[
                ("@@max_allowed_packet", 64 << 20),
                ("@@wait_timeout", 28800),
            ])));
        }
        if sql.eq_ignore_ascii_case("SELECT 1") {
            return Ok(Some(int_rs(&[("1", 1)])));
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

async fn start() -> (SocketAddr, Arc<Server>, tokio::task::JoinHandle<()>) {
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    let srv = Server::new_server(
        cfg,
        Arc::new(PanicTestDriver),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.init_tidb_listener().unwrap();
    let addr = srv.listen_addr().unwrap();
    let srv_run = Arc::clone(&srv);
    let task = tokio::spawn(async move {
        let _ = srv_run.run().await;
    });
    (addr, srv, task)
}

fn opts(addr: SocketAddr) -> Opts {
    OptsBuilder::default()
        .ip_or_hostname(addr.ip().to_string())
        .tcp_port(addr.port())
        .user(Some("root"))
        .prefer_socket(false)
        .into()
}

#[test]
fn v1_row_with_checksum_column_panics() {
    let r = std::panic::catch_unwind(read_v1_row_with_checksum_column);
    assert!(
        r.is_err(),
        "Go panics here (nil column info); so does the port"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn panic_is_an_error_and_closes_the_connection() {
    let (addr, srv, task) = start().await;
    let mut conn = mysql_async::Conn::new(opts(addr)).await.unwrap();
    conn.query_drop("SELECT 1").await.unwrap();
    let before = tidb_metrics::panic_total(tidb_metrics::PANIC_SESSION);
    let e = conn
        .query_drop("SELECT _tidb_row_checksum FROM t WHERE id = 1")
        .await
        .unwrap_err();
    match e {
        mysql_async::Error::Server(se) => {
            assert_eq!(se.code, 1105);
            assert!(
                se.message.contains("decodeOldRowValToChunk"),
                "{}",
                se.message
            );
        }
        e => panic!("want the server's error, got {e:?}"),
    }
    assert_eq!(
        tidb_metrics::panic_total(tidb_metrics::PANIC_SESSION),
        before + 1
    );
    // The connection was closed after the error.
    assert!(conn.query_drop("SELECT 1").await.is_err());
    // The server goes on: a new connection works.
    let mut conn = mysql_async::Conn::new(opts(addr)).await.unwrap();
    conn.query_drop("SELECT 1").await.unwrap();
    conn.disconnect().await.unwrap();

    srv.close().await;
    let _ = task.await;
}
