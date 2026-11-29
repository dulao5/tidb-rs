//! Part 2a bootstrap MySQL server loop for `--protocol-engine=server`.
//!
//! Wires `tidb-server`'s `BufferedReadConn`, `PacketIO`, `ClientConn`, `IDriver` (`PocDriver`),
//! `QueryCtx`, and streaming `ClientConn::write_result_set` into the live `tidb-server` binary.
//!
//! Note: The minimal MySQL v10 handshake packet / HandshakeResponse41 parser and command loop
//! below are Part 2a bootstrap scaffolding. They will be replaced by full Go-ported
//! `ClientConn::handshake()` in D03.1 Part 2b and `ClientConn::run()` / `dispatch()` in Part 2c.

use std::future::Future;
use std::sync::Arc;

use tidb_base::mysql;
use tidb_runtime::ExecPool;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::{
    CONN_STATUS_DISPATCHING, CONN_STATUS_READING, CONN_STATUS_SHUTDOWN, ClientConn,
};
use tidb_server::driver::IDriver;
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_sessionctx::session_mgr::SessionManager;
use tokio::net::TcpListener;

/// Capabilities advertised by the Part 2a bootstrap handshake.
const BOOTSTRAP_CAPABILITIES: u32 = mysql::ClientLongPassword
    | mysql::ClientFoundRows
    | mysql::ClientLongFlag
    | mysql::ClientConnectWithDB
    | mysql::ClientProtocol41
    | mysql::ClientTransactions
    | mysql::ClientSecureConnection
    | mysql::ClientMultiStatements
    | mysql::ClientMultiResults
    | mysql::ClientPluginAuth
    | mysql::ClientDeprecateEOF;

/// Accepts MySQL TCP connections and serves each using the ported `tidb-server` transport stack
/// (`BufferedReadConn` + `PacketIO` + `ClientConn` + `IDriver`) until `shutdown` resolves.
pub(crate) async fn serve<D, F>(
    listener: TcpListener,
    driver: D,
    session_mgr: Arc<ServerSessionManager>,
    server_version: String,
    pool: ExecPool,
    shutdown: F,
) -> std::io::Result<()>
where
    D: IDriver + 'static,
    F: Future<Output = ()>,
{
    let driver: Arc<dyn IDriver> = Arc::new(driver);
    let server_version = Arc::new(server_version);
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                session_mgr.kill_all_connections();
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let _ = stream.set_nodelay(true);
                let conn = BufferedReadConn::from_tcp(stream);
                let peer_host = peer.ip().to_string();
                let driver = Arc::clone(&driver);
                let session_mgr = Arc::clone(&session_mgr);
                let server_version = Arc::clone(&server_version);
                pool.spawn("mysql-conn", async move {
                    serve_conn_server_engine(conn, peer_host, driver, session_mgr, &server_version)
                        .await;
                });
            }
        }
    }
    Ok(())
}

/// Serves one MySQL client connection over [`BufferedReadConn`] using [`ClientConn`] and
/// [`IDriver`].
///
/// Bootstrap lifecycle (Part 2a; replaced by Part 2b `handshake()` and Part 2c `run()`):
/// 1. Send initial MySQL v10 handshake packet via `ClientConn::write_packet` + `flush`.
/// 2. Read HandshakeResponse41 via `ClientConn::read_packet`, open `QueryCtx` via
///    `IDriver::open_ctx`, attach it with `ClientConn::set_ctx`, and reply with `write_ok`.
/// 3. Dispatch `COM_QUIT`, `COM_PING`, and `COM_QUERY` (streaming via `write_result_set` /
///    `write_ok_with` / `write_error`), returning `ErrNotAllowedCommand` for other commands.
pub(crate) async fn serve_conn_server_engine(
    conn: Arc<BufferedReadConn>,
    peer_host: String,
    driver: Arc<dyn IDriver>,
    session_mgr: Arc<ServerSessionManager>,
    server_version: &str,
) {
    let conn_id = session_mgr.next_conn_id();
    let mut cc = ClientConn::new(conn_id);
    cc.set_peer_host(peer_host);
    cc.set_conn(conn);

    // 1. Send initial MySQL v10 handshake packet.
    let mut handshake = build_initial_handshake_packet(conn_id, server_version);
    if cc.write_packet(&mut handshake).await.is_err() || cc.flush(None).await.is_err() {
        session_mgr.release_conn_id(conn_id);
        return;
    }

    // 2. Read client HandshakeResponse41 packet.
    let resp = match cc.read_packet().await {
        Ok(data) => data,
        Err(_) => {
            session_mgr.release_conn_id(conn_id);
            return;
        }
    };
    let Some(parsed) = parse_handshake_response41(&resp) else {
        let err = tidb_base::errors::new("malformed handshake response");
        let _ = cc.write_error(&err, None).await;
        session_mgr.release_conn_id(conn_id);
        return;
    };

    let capability = parsed.capability & BOOTSTRAP_CAPABILITIES;
    let collation = if parsed.collation == 0 {
        mysql::DefaultCollationID as u8
    } else {
        parsed.collation
    };
    cc.set_capability(capability);
    cc.set_collation_id(collation);
    cc.set_user(&parsed.user);
    cc.set_dbname(&parsed.dbname);

    // Open QueryCtx via IDriver (PocDriver in production, TiDBDriver in unit tests).
    let mut ctx = match driver
        .open_ctx(conn_id, capability, collation, &parsed.dbname, None)
        .await
    {
        Ok(ctx) => ctx,
        Err(err) => {
            let _ = cc.write_error(&err, None).await;
            session_mgr.release_conn_id(conn_id);
            return;
        }
    };

    ctx.set_session_manager(Some(Arc::clone(&session_mgr) as Arc<dyn SessionManager>));
    let ctrl = ConnControl::from_killer(conn_id, ctx.sql_killer());
    session_mgr.register_conn(Arc::clone(&ctrl));
    cc.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
    cc.set_ctx(Some(ctx));

    if cc.write_ok(None).await.is_err() {
        cleanup_conn(&mut cc, &session_mgr, conn_id);
        return;
    }

    // 3. Part 2a bootstrap command loop (replaced by Part 2c ClientConn::run / dispatch).
    while !ctrl.is_wait_shutdown() {
        if let Some(pkt) = cc.pkt_mut() {
            pkt.set_sequence(0);
        }
        cc.set_status(CONN_STATUS_READING);
        let data = match cc.read_packet().await {
            Ok(data) => data,
            Err(_) => break,
        };
        cc.set_status(CONN_STATUS_DISPATCHING);
        if data.is_empty() {
            break;
        }

        let cmd = data[0];
        let payload = &data[1..];
        match cmd {
            mysql::ComQuit => break,
            mysql::ComPing => {
                if cc.write_ok(None).await.is_err() {
                    break;
                }
            }
            mysql::ComQuery => {
                let finish_cancel = ctrl.install_finish_cancel();
                cc.set_finish_cancel(Some(finish_cancel));
                cc.set_last_packet(data.clone());
                let sql = String::from_utf8_lossy(payload).into_owned();
                let write_ok = handle_query(&mut cc, &sql).await;
                cc.set_finish_cancel(None);
                ctrl.clear_finish_cancel();
                ctrl.killer.reset();
                if !write_ok {
                    break;
                }
            }
            _ => {
                let err = tidb_server::err::ErrNotAllowedCommand.clone();
                if cc.write_error(&err, None).await.is_err() {
                    break;
                }
            }
        }
    }

    cleanup_conn(&mut cc, &session_mgr, conn_id);
}

async fn handle_query(cc: &mut ClientConn, sql: &str) -> bool {
    let parsed = match cc.get_ctx_mut() {
        Some(ctx) => ctx.parse(sql),
        None => return false,
    };
    let (stmts, _warns) = match parsed {
        Ok(res) => res,
        Err(err) => return cc.write_error(&err, None).await.is_ok(),
    };
    if stmts.is_empty() {
        return cc.write_ok(None).await.is_ok();
    }
    let total = stmts.len();
    for (idx, stmt) in stmts.into_iter().enumerate() {
        let more = idx + 1 < total;
        let exec_res = match cc.get_ctx_mut() {
            Some(ctx) => ctx.execute_stmt(stmt).await,
            None => return false,
        };
        let mut status = cc.get_ctx().map_or(0, |c| c.status());
        if more {
            status |= mysql::ServerMoreResultsExists;
        }
        match exec_res {
            Ok(Some(mut rs)) => {
                let (_retryable, write_res) =
                    cc.write_result_set(&mut *rs, false, status, 0, None).await;
                if let Some(ctx) = cc.get_ctx_mut() {
                    let _ = rs.close(ctx).await;
                }
                if let Err(err) = write_res {
                    return cc.write_error(&err, None).await.is_ok();
                }
            }
            Ok(None) => {
                if cc
                    .write_ok_with(mysql::OKHeader, !more, status, None)
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            Err(err) => {
                return cc.write_error(&err, None).await.is_ok();
            }
        }
    }
    true
}

fn cleanup_conn(cc: &mut ClientConn, session_mgr: &ServerSessionManager, conn_id: u64) {
    cc.set_status(CONN_STATUS_SHUTDOWN);
    if let Some(ctx) = cc.get_ctx_mut() {
        let _ = ctx.close();
    }
    session_mgr.unregister_conn(conn_id);
}

fn build_initial_handshake_packet(conn_id: u64, server_version: &str) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 64 + server_version.len());
    data.extend_from_slice(&[0u8; 4]);
    // Protocol version 10.
    data.push(10);
    data.extend_from_slice(server_version.as_bytes());
    data.push(0);
    // Connection ID (lower 32 bits LE).
    data.extend_from_slice(&(conn_id as u32).to_le_bytes());
    // Auth plugin data part 1 (8 non-zero bytes) + filler.
    data.extend_from_slice(b"12345678");
    data.push(0);
    // Capability flags lower 2 bytes.
    data.extend_from_slice(&(BOOTSTRAP_CAPABILITIES as u16).to_le_bytes());
    // Character set (collation ID).
    data.push(mysql::DefaultCollationID as u8);
    // Status flags.
    data.extend_from_slice(&mysql::ServerStatusAutocommit.to_le_bytes());
    // Capability flags upper 2 bytes.
    data.extend_from_slice(&((BOOTSTRAP_CAPABILITIES >> 16) as u16).to_le_bytes());
    // Length of auth plugin data (21) + 10 reserved zero bytes.
    data.push(21);
    data.extend_from_slice(&[0u8; 10]);
    // Auth plugin data part 2 (12 bytes) + NUL terminator.
    data.extend_from_slice(b"123456789012");
    data.push(0);
    // Auth plugin name.
    data.extend_from_slice(mysql::AuthNativePassword.as_bytes());
    data.push(0);
    data
}

struct HandshakeResponse {
    capability: u32,
    collation: u8,
    user: String,
    dbname: String,
}

fn parse_handshake_response41(data: &[u8]) -> Option<HandshakeResponse> {
    if data.len() < 32 {
        return None;
    }
    let capability = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
    let collation = data[8];
    let mut pos = 32;
    let user_end = data[pos..].iter().position(|&b| b == 0)? + pos;
    let user = String::from_utf8_lossy(&data[pos..user_end]).into_owned();
    pos = user_end + 1;

    if capability & (mysql::ClientPluginAuthLenencClientData | mysql::ClientSecureConnection) > 0 {
        let auth_len = usize::from(*data.get(pos)?);
        pos = pos.checked_add(1 + auth_len)?;
    } else {
        let auth_end = data.get(pos..)?.iter().position(|&b| b == 0)? + pos;
        pos = auth_end + 1;
    }

    let dbname = if capability & mysql::ClientConnectWithDB > 0 && pos < data.len() {
        let end = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .map_or(data.len(), |i| pos + i);
        String::from_utf8_lossy(&data[pos..end]).into_owned()
    } else {
        String::new()
    };

    Some(HandshakeResponse {
        capability,
        collation,
        user,
        dbname,
    })
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use tidb_base::Error;
    use tidb_server::driver::QueryCtx;
    use tidb_server::driver_tidb::TiDBContext;
    use tidb_session::{Dialect, Session};
    use tidb_sessionctx::variable::session::GlobalVarAccessor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    struct DefaultGlobals;

    impl GlobalVarAccessor for DefaultGlobals {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            Ok(tidb_sessionctx::variable::get_sys_var(name)
                .map(|v| v.value.clone())
                .unwrap_or_default())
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

    struct StandaloneTiDBDriver;

    #[async_trait]
    impl IDriver for StandaloneTiDBDriver {
        async fn open_ctx(
            &self,
            conn_id: u64,
            capability: u32,
            collation: u8,
            _dbname: &str,
            tls_state: Option<()>,
        ) -> Result<Box<dyn QueryCtx>, Error> {
            let mut se = Session::new(Dialect::MySQL, Box::new(DefaultGlobals));
            se.vars_mut().tls_connection_state = tls_state;
            se.set_collation(i32::from(collation))?;
            se.set_client_capability(capability);
            se.set_connection_id(conn_id);
            Ok(Box::new(TiDBContext::from_session(se)))
        }
    }

    async fn read_pkt(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 4];
        stream.read_exact(&mut hdr).await.unwrap();
        let len =
            (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
        let mut body = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut body).await.unwrap();
        }
        (hdr[3], body)
    }

    async fn write_pkt(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
        let len = payload.len() as u32;
        let hdr = [
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
            seq,
        ];
        stream.write_all(&hdr).await.unwrap();
        stream.write_all(payload).await.unwrap();
    }

    #[tokio::test]
    async fn server_engine_end_to_end_handshake_ping_query_error_and_quit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let session_mgr = ServerSessionManager::new_standalone();
        let mgr_srv = Arc::clone(&session_mgr);

        let srv_task = tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            let conn = BufferedReadConn::from_tcp(stream);
            serve_conn_server_engine(
                conn,
                peer.ip().to_string(),
                Arc::new(StandaloneTiDBDriver),
                mgr_srv,
                "8.0.11-TiDB-v8.5.8",
            )
            .await;
        });

        let mut client = TcpStream::connect(addr).await.unwrap();

        // 1. Read MySQL v10 initial handshake.
        let (seq, hs) = read_pkt(&mut client).await;
        assert_eq!(seq, 0);
        assert_eq!(hs[0], 10);
        assert!(hs.windows(18).any(|w| w == b"8.0.11-TiDB-v8.5.8"));

        // 2. Send HandshakeResponse41.
        let cap =
            mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientDeprecateEOF;
        let mut hs_resp = Vec::new();
        hs_resp.extend_from_slice(&cap.to_le_bytes());
        hs_resp.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
        hs_resp.push(46); // utf8mb4_bin
        hs_resp.extend_from_slice(&[0u8; 23]);
        hs_resp.extend_from_slice(b"root\0");
        hs_resp.push(0); // empty auth response
        write_pkt(&mut client, 1, &hs_resp).await;

        let (seq, ok) = read_pkt(&mut client).await;
        assert_eq!(seq, 2);
        assert_eq!(ok[0], mysql::OKHeader);

        // 3. COM_PING -> OK.
        write_pkt(&mut client, 0, &[mysql::ComPing]).await;
        let (seq, ok) = read_pkt(&mut client).await;
        assert_eq!(seq, 1);
        assert_eq!(ok[0], mysql::OKHeader);

        // 4. COM_QUERY `SELECT 1 + 1` -> streaming result set (`2`).
        let mut q = vec![mysql::ComQuery];
        q.extend_from_slice(b"SELECT 1 + 1");
        write_pkt(&mut client, 0, &q).await;
        let (seq, col_cnt) = read_pkt(&mut client).await;
        assert_eq!((seq, col_cnt), (1, vec![1]));
        let (seq, _col_def) = read_pkt(&mut client).await;
        assert_eq!(seq, 2);
        let (seq, row) = read_pkt(&mut client).await;
        assert_eq!((seq, row), (3, vec![1, b'2']));
        let (seq, eof) = read_pkt(&mut client).await;
        assert_eq!(seq, 4);
        assert_eq!(eof[0], mysql::EOFHeader);

        // 5. Unsupported command -> ERR 1148 (ErrNotAllowedCommand).
        write_pkt(&mut client, 0, &[mysql::ComStatistics]).await;
        let (seq, err_pkt) = read_pkt(&mut client).await;
        assert_eq!(seq, 1);
        assert_eq!(err_pkt[0], mysql::ErrHeader);
        assert_eq!(
            u16::from_le_bytes([err_pkt[1], err_pkt[2]]),
            tidb_base::errno::ErrNotAllowedCommand
        );

        // 6. COM_QUIT -> server closes cleanly and unregisters connection.
        write_pkt(&mut client, 0, &[mysql::ComQuit]).await;
        srv_task.await.unwrap();
        assert_eq!(session_mgr.client_count(), 0);
    }
}
