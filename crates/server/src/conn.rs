//! go-file: pkg/server/conn.go
//!
//! MySQL client connection transport, packet/response helpers (`readPacket`, `writePacket`,
//! `flush`, `writeOK`, `writeOkWith`, `writeError`, `writeEOF`), streaming result-set writing
//! (`writeResultSet`, `writeChunks`, `writeColumnInfo`), connection status CAS, and SQL killer
//! liveness probes.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Instant;

use tidb_base::gofmt::Arg;
use tidb_base::{Error, errno, errors, mysql, terror};
use tidb_execdetails::execdetails::StmtExecDetails;
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_runtime::cancel::ChildToken;
use tidb_session::Session;

use crate::buffered_read_conn::BufferedReadConn;
use crate::column::{Info, ResultEncoder, dump_binary_row, dump_text_row};
use crate::driver::{self, QueryCtx};
use crate::dump;
use crate::packetio::PacketIO;
use crate::resultset::ResultSet as TiDBResultSet;
use crate::util::{InputDecoder, length_encoded_int_size};

/// Connection status: actively dispatching / executing a command.
pub const CONN_STATUS_DISPATCHING: i32 = 0;
/// Connection status: idle and waiting to read the next client packet.
pub const CONN_STATUS_READING: i32 = 1;
/// Connection status: closed by server (`variable.ConnStatusShutdown`).
pub const CONN_STATUS_SHUTDOWN: i32 = 2;
/// Connection status: notified by server (`KILL CONNECTION` / drain) to close.
pub const CONN_STATUS_WAIT_SHUTDOWN: i32 = 3;

/// RAII guard restoring `SqlKiller.in_write_result_set` and connection-alive probe on drop.
struct WriteResultGuard {
    killer: Arc<SqlKiller>,
    clear_alive: Option<Box<dyn FnOnce() + Send>>,
}

impl Drop for WriteResultGuard {
    // glue: restore in_write_result_set and clear alive probe on normal exit, cancel, or unwind
    fn drop(&mut self) {
        self.killer
            .in_write_result_set
            .store(false, Ordering::SeqCst);
        if let Some(clear) = self.clear_alive.take() {
            clear();
        }
    }
}

/// Internal classification distinguishing `rs.next()` errors (which preserve `first_next` and
/// do not log `"write query result panic"`) from post-fetch / write / `rs.finish()` errors.
enum WriteChunkErr {
    FromNext(Error),
    FromWrite(Error),
}

/// Represents a MySQL client connection and its protocol transport state.
pub struct ClientConn {
    pkt: Option<PacketIO>,
    buf_read_conn: Option<Arc<BufferedReadConn>>,
    capability: u32,
    connection_id: u64,
    user: String,
    dbname: String,
    last_packet: Vec<u8>,
    ctx: Option<Box<dyn QueryCtx>>,
    peer_host: String,
    status: AtomicI32,
    last_code: u16,
    collation: u8,
    last_active: Instant,
    auth_plugin: String,
    rs_encoder: Option<ResultEncoder>,
    input_decoder: Option<InputDecoder>,
    /// Per-statement cancellation token checked at packet boundaries during streaming writes.
    finish_cancel: Option<Arc<ChildToken>>,
    /// Per-connection shutdown token attached to `PacketIO` for `KILL CONNECTION`.
    conn_shutdown: Option<ChildToken>,
}

impl ClientConn {
    /// Creates a new [`ClientConn`] initialized with default collation, status, and auth plugin.
    // go: newClientConn L2 (Server handle and arena/chunk allocators wire in Parts 2b-2f)
    pub fn new(connection_id: u64) -> Self {
        Self {
            pkt: None,
            buf_read_conn: None,
            capability: 0,
            connection_id,
            user: String::new(),
            dbname: String::new(),
            last_packet: Vec::new(),
            ctx: None,
            peer_host: String::new(),
            status: AtomicI32::new(CONN_STATUS_DISPATCHING),
            last_code: 0,
            collation: mysql::DefaultCollationID as u8,
            last_active: Instant::now(),
            auth_plugin: mysql::AuthNativePassword.to_owned(),
            rs_encoder: None,
            input_decoder: None,
            finish_cancel: None,
            conn_shutdown: None,
        }
    }

    /// Returns a shared reference to the attached [`QueryCtx`].
    // go: clientConn.getCtx L1
    pub fn get_ctx(&self) -> Option<&dyn QueryCtx> {
        self.ctx.as_deref()
    }

    /// Returns a mutable reference to the attached [`QueryCtx`].
    // glue: mutable QueryCtx accessor
    pub fn get_ctx_mut(&mut self) -> Option<&mut (dyn QueryCtx + 'static)> {
        self.ctx.as_deref_mut()
    }

    /// Replaces the attached [`QueryCtx`].
    // go: clientConn.SetCtx L1
    pub fn set_ctx(&mut self, ctx: Option<Box<dyn QueryCtx>>) {
        self.ctx = ctx;
    }

    /// Formats connection summary matching Go `clientConn.String()`.
    // go: clientConn.String L1
    pub fn conn_string(&self) -> String {
        let collation_str = mysql::Collations
            .get(&u16::from(self.collation))
            .copied()
            .unwrap_or("");
        let remote_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr())
            .unwrap_or("");
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        format!(
            "id:{}, addr:{} status:{:b}, collation:{}, user:{}",
            self.connection_id, remote_addr, status, collation_str, self.user
        )
    }

    /// Sets the connection status atomically and mirrors it into `SessionVars.connection_status`.
    // go: clientConn.setStatus L1
    pub fn set_status(&mut self, status: i32) {
        self.status.store(status, Ordering::SeqCst);
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_connection_status(status);
        }
    }

    /// Loads the current connection status atomically.
    // go: clientConn.getStatus L1
    pub fn get_status(&self) -> i32 {
        self.status.load(Ordering::SeqCst)
    }

    /// Atomically compares and swaps the connection status.
    // go: clientConn.CompareAndSwapStatus L1
    pub fn compare_and_swap_status(&self, old_status: i32, new_status: i32) -> bool {
        self.status
            .compare_exchange(old_status, new_status, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Reads one MySQL packet after syncing `PacketIO::max_allowed_packet` from `SessionVars`
    /// (closes `#215`), and accounts incoming bytes on `SessionVars.in_packet_bytes`.
    // go: clientConn.readPacket L1
    pub async fn read_packet(&mut self) -> Result<Vec<u8>, Error> {
        let max_allowed = self.ctx.as_ref().map(|c| c.max_allowed_packet());
        let Some(pkt) = self.pkt.as_mut() else {
            return Err(errors::new("clientConn has no PacketIO"));
        };
        if let Some(limit) = max_allowed {
            pkt.set_max_allowed_packet(limit);
        }
        let data = pkt.read_packet().await?;
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.add_in_packet_bytes(data.len() as u64);
        }
        Ok(data)
    }

    /// Writes one MySQL packet (with 4 leading header bytes) and accounts outgoing bytes on
    /// `SessionVars.out_packet_bytes`.
    // go: clientConn.writePacket L1
    pub async fn write_packet(&mut self, data: &mut [u8]) -> Result<(), Error> {
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.add_out_packet_bytes(data.len() as u64);
        }
        let Some(pkt) = self.pkt.as_mut() else {
            return Ok(());
        };
        pkt.write_packet(data).await
    }

    /// Initializes `rs_encoder` from `@@character_set_results` (empty if reading fails).
    // go: clientConn.initResultEncoder L1
    pub fn init_result_encoder(&mut self) {
        let chs = match self.ctx.as_deref_mut() {
            Some(ctx) => match ctx.get_character_set_results() {
                Ok(chs) => chs,
                Err(err) => {
                    tidb_base::log_warn!(
                        "get character_set_results system variable failed",
                        "error" => &err,
                    );
                    String::new()
                }
            },
            None => String::new(),
        };
        self.rs_encoder = Some(ResultEncoder::new(&chs));
    }

    /// Initializes `input_decoder` from `@@character_set_client` (empty if reading fails).
    // go: clientConn.initInputEncoder L1
    pub fn init_input_encoder(&mut self) {
        let chs = match self.ctx.as_deref_mut() {
            Some(ctx) => match ctx.get_character_set_client() {
                Ok(chs) => chs,
                Err(err) => {
                    tidb_base::log_warn!(
                        "get character_set_client system variable failed",
                        "error" => &err,
                    );
                    String::new()
                }
            },
            None => String::new(),
        };
        self.input_decoder = Some(InputDecoder::new(&chs));
    }

    /// Flushes buffered outgoing packets, records `WriteSQLRespDuration`, and increments warning
    /// counters matching Go `clientConn.flush`.
    // go: clientConn.flush L1
    pub async fn flush(&mut self, stmt_detail: Option<&mut StmtExecDetails>) -> Result<(), Error> {
        let start_time = stmt_detail.as_ref().map(|_| Instant::now());
        let res = match self.pkt.as_mut() {
            Some(pkt) => pkt.flush().await,
            None => Ok(()),
        };
        if let (Some(detail), Some(start)) = (stmt_detail, start_time) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(start.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        if let Some(ctx) = self.ctx.as_ref()
            && ctx.warning_count() > 0
        {
            for warn in ctx.warnings() {
                let code = warn.err.code();
                if code > 0 && code <= u16::MAX as isize {
                    errno::increment_warning(code as u16, &self.user, &self.peer_host);
                }
            }
        }
        res
    }

    /// Writes a standard OK packet with current session status and flushes.
    // go: clientConn.writeOK L1
    pub async fn write_ok(
        &mut self,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        self.write_ok_with(mysql::OKHeader, true, status, stmt_detail)
            .await
    }

    /// Writes an OK (or EOF-as-OK when `ClientDeprecateEOF` is set) packet.
    // go: clientConn.writeOkWith L1
    pub async fn write_ok_with(
        &mut self,
        header: u8,
        flush: bool,
        status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let (msg, affected_rows, last_insert_id, warn_cnt) = match self.ctx.as_ref() {
            Some(ctx) => (
                ctx.last_message(),
                ctx.affected_rows(),
                ctx.last_insert_id(),
                ctx.warning_count(),
            ),
            None => (String::new(), 0, 0, 0),
        };

        let enclen = if !msg.is_empty() {
            length_encoded_int_size(msg.len() as u64) + msg.len()
        } else {
            0
        };

        let mut data = Vec::with_capacity(4 + 32 + enclen);
        data.extend_from_slice(&[0u8; 4]);
        data.push(header);
        dump::length_encoded_int(&mut data, affected_rows);
        dump::length_encoded_int(&mut data, last_insert_id);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, status);
            dump::uint16(&mut data, warn_cnt);
        }
        if enclen > 0 {
            // Although MySQL manual says the info message is string<EOF>,
            // it is actually string<lenenc>.
            dump::length_encoded_string(&mut data, msg.as_bytes());
        }

        self.write_packet(&mut data).await?;
        if flush {
            return self.flush(stmt_detail).await;
        }
        Ok(())
    }

    /// Writes a MySQL ERR packet, updates `last_code`, increments error statistics, and flushes.
    // go: clientConn.writeError L1
    pub async fn write_error(
        &mut self,
        e: &Error,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let m = if tidb_base::blocked::blocked_by(e).is_some() {
            mysql::new_errf(
                mysql::ErrNotSupportedYet,
                "%s",
                &[],
                vec![Arg::go_string(e.get_msg())],
            )
        } else if e.is_normalized() {
            terror::to_sql_error(e)
        } else {
            mysql::new_errf(
                mysql::ErrUnknown,
                "%s",
                &[],
                vec![Arg::go_string(e.error())],
            )
        };

        self.last_code = m.code;
        let code = m.code;
        let mut data = Vec::with_capacity(4 + 16 + m.message.len());
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::ErrHeader);
        data.push((m.code & 0xff) as u8);
        data.push((m.code >> 8) as u8);
        if self.capability & mysql::ClientProtocol41 > 0 {
            data.push(b'#');
            data.extend_from_slice(m.state.as_bytes());
        }
        data.extend_from_slice(&m.message);

        let write_res = self.write_packet(&mut data).await;
        let res = match write_res {
            Ok(()) => self.flush(stmt_detail).await,
            Err(err) => Err(err),
        };
        errno::increment_error(code, &self.user, &self.peer_host);
        res
    }

    /// Writes an EOF packet, or an OK-with-EOF-header packet when `ClientDeprecateEOF` is set.
    /// Does not flush the stream because more packets may follow.
    // go: clientConn.writeEOF L1
    pub async fn write_eof(
        &mut self,
        server_status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        if self.capability & mysql::ClientDeprecateEOF > 0 {
            return self
                .write_ok_with(mysql::EOFHeader, false, server_status, stmt_detail)
                .await;
        }

        let warn_cnt = self.ctx.as_ref().map_or(0, |c| c.warning_count());
        let mut data = Vec::with_capacity(4 + 9);
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::EOFHeader);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, warn_cnt);
            dump::uint16(&mut data, server_status);
        }
        self.write_packet(&mut data).await
    }

    /// Installs a synchronous connection-liveness probe on the session's `SqlKiller` and returns
    /// an idempotent cleanup closure that removes the probe only if it is still the active one.
    // go: clientConn.setSQLKillerConnectionAlive L1
    pub fn set_sql_killer_connection_alive(&self) -> Box<dyn FnOnce() + Send> {
        let Some(ctx) = self.ctx.as_ref() else {
            return Box::new(|| {});
        };
        let killer = ctx.sql_killer();
        let probe = match self.buf_read_conn.as_ref() {
            Some(conn) => Arc::new(conn.is_alive_probe()),
            None => Arc::new(Box::new(|| true) as tidb_memory::sqlkiller::AliveFn),
        };
        killer.is_connection_alive.store(Some(Arc::clone(&probe)));
        Box::new(move || {
            let current = killer.is_connection_alive.load();
            if let Some(cur) = current.as_ref()
                && Arc::ptr_eq(cur, &probe)
            {
                killer.is_connection_alive.store(None);
            }
        })
    }

    /// Returns whether the underlying connection is still alive (treating unknown `-1` as alive).
    // go: clientConn.isConnectionAlive L1
    pub fn is_connection_alive(&self) -> bool {
        if let Some(conn) = self.buf_read_conn.as_ref() {
            return conn.is_alive() != 0;
        }
        true
    }

    /// Streams a result set directly into `PacketIO`, returning `(retryable, Result<(), Error>)`.
    ///
    /// Wraps execution in [`tidb_base::panic_guard::catch_unwind_future`] matching Go's
    /// `defer recover()`: catches only the 4 runtime kill/OOM codes (`1317`/`3024`/`8175`/`8176`),
    /// logs Go's exact `ERROR "write query result panic"`, and rethrows all other panics.
    // go: clientConn.writeResultSet L2 (cursor branch lands in Part 2d; catches 4 runtime codes via catch_unwind_future and logs Go panic line)
    pub async fn write_result_set(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        _fetch_size: usize,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        if mysql::has_cursor_exists_flag(server_status) {
            return (
                false,
                Err(tidb_base::errors::new(
                    "cursor fetch is not enabled until D03.1 Part 2d",
                )),
            );
        }

        self.init_result_encoder();

        let _write_guard = self.ctx.as_ref().map(|ctx| {
            let killer = ctx.sql_killer();
            killer.in_write_result_set.store(true, Ordering::SeqCst);
            let clear_alive = self.set_sql_killer_connection_alive();
            WriteResultGuard {
                killer,
                clear_alive: Some(clear_alive),
            }
        });

        let fut_res = tidb_base::panic_guard::catch_unwind_future(async {
            let first_next = self
                .write_chunks_inner(rs, binary, server_status, stmt_detail.as_deref_mut())
                .await?;
            self.flush(stmt_detail)
                .await
                .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
            Ok::<bool, (bool, WriteChunkErr)>(first_next)
        })
        .await;

        let recovered_err: Option<(Error, Option<String>)> = match fut_res {
            Ok(Ok(first_next)) => {
                if let Some(enc) = self.rs_encoder.as_mut() {
                    enc.clean();
                }
                return (first_next, Ok(()));
            }
            Ok(Err((first_next, WriteChunkErr::FromNext(err)))) => {
                if let Some(enc) = self.rs_encoder.as_mut() {
                    enc.clean();
                }
                return (first_next, Err(err));
            }
            Ok(Err((_, WriteChunkErr::FromWrite(err)))) => {
                if tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(&err) {
                    Some((err, None))
                } else {
                    if let Some(enc) = self.rs_encoder.as_mut() {
                        enc.clean();
                    }
                    return (false, Err(err));
                }
            }
            Err((payload, bt)) => {
                if let Some(err) = payload.downcast_ref::<Error>()
                    && tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(err)
                {
                    Some((err.clone(), bt))
                } else {
                    if let Some(enc) = self.rs_encoder.as_mut() {
                        enc.clean();
                    }
                    drop(_write_guard);
                    std::panic::resume_unwind(payload);
                }
            }
        };

        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }
        let (err, bt) = recovered_err.expect("only runtime kill/oom errors reach panic log path");
        let (conn_id, session_alias, last_sql) = self.write_result_panic_log_fields();
        let stack = bt.unwrap_or_else(|| {
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
        });
        tidb_base::log_error!(
            "write query result panic",
            "conn" => conn_id,
            "session_alias" => session_alias.as_str(),
            "lastSQL" => last_sql.as_str(),
            "stack" => stack.as_str(),
            "recover" => &err,
        );
        (false, Err(err))
    }

    /// Writes the column-count packet followed by one column-definition packet per column.
    // go: clientConn.writeColumnInfo L1
    pub async fn write_column_info(&mut self, columns: &[Info]) -> Result<(), Error> {
        let mut data = Vec::with_capacity(1024);
        data.extend_from_slice(&[0u8; 4]);
        dump::length_encoded_int(&mut data, columns.len() as u64);
        self.write_packet(&mut data).await?;
        for col in columns {
            data.truncate(4);
            col.dump(&mut data, self.rs_encoder.as_mut());
            self.write_packet(&mut data).await?;
        }
        Ok(())
    }

    /// Streams chunks from `rs` into `PacketIO`, returning `(first_next, Result<(), Error>)`.
    // go: clientConn.writeChunks L2 (also checks packet-boundary kill/finish_cancel to avoid torn frames)
    pub async fn write_chunks(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        match self
            .write_chunks_inner(rs, binary, server_status, stmt_detail)
            .await
        {
            Ok(first_next) => (first_next, Ok(())),
            Err((first_next, WriteChunkErr::FromNext(err)))
            | Err((first_next, WriteChunkErr::FromWrite(err))) => (first_next, Err(err)),
        }
    }

    // glue: shared streaming body of write_result_set and write_chunks preserving FromNext vs FromWrite classification
    async fn write_chunks_inner(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<bool, (bool, WriteChunkErr)> {
        let mut data = Vec::with_capacity(1024);
        data.resize(4, 0);
        let mut req = rs
            .new_chunk()
            .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
        let mut got_column_info = false;
        let mut first_next = true;

        loop {
            self.check_kill_boundary(first_next)?;

            {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    return Err((
                        first_next,
                        WriteChunkErr::FromWrite(errors::new("clientConn has no QueryCtx")),
                    ));
                };
                rs.next(ctx, &mut req)
                    .await
                    .map_err(|e| (first_next, WriteChunkErr::FromNext(e)))?;
            }

            if !got_column_info {
                // We need to call Next before we get columns.
                // Otherwise, we will get incorrect columns info.
                let start = stmt_detail.as_ref().map(|_| Instant::now());
                let cols_owned: Vec<Info> = {
                    let Some(ctx) = self.ctx.as_deref() else {
                        return Err((
                            false,
                            WriteChunkErr::FromWrite(errors::new("clientConn has no QueryCtx")),
                        ));
                    };
                    rs.columns(ctx)
                        .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?
                        .to_vec()
                };
                self.write_column_info(&cols_owned)
                    .await
                    .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
                if self.capability & mysql::ClientDeprecateEOF == 0 {
                    // Metadata only needs EOF marker for old clients without ClientDeprecateEOF.
                    self.write_eof(server_status, stmt_detail.as_deref_mut())
                        .await
                        .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
                }
                if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
                    detail.write_sql_resp_duration = detail
                        .write_sql_resp_duration
                        .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
                }
                got_column_info = true;
            }

            let row_count = req.num_rows();
            if row_count == 0 {
                break;
            }
            first_next = false;

            let start = stmt_detail.as_ref().map(|_| Instant::now());
            for i in 0..row_count {
                // Check KILL QUERY / finish_cancel strictly between complete packet writes
                // so no MySQL frame is ever torn mid-packet.
                self.check_kill_boundary(false)?;

                data.truncate(4);
                {
                    let Some(ctx) = self.ctx.as_deref() else {
                        return Err((
                            false,
                            WriteChunkErr::FromWrite(errors::new("clientConn has no QueryCtx")),
                        ));
                    };
                    let columns = rs
                        .columns(ctx)
                        .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
                    let row = req.get_row(i);
                    let enc = self.rs_encoder.as_mut();
                    let dump_res = if binary {
                        dump_binary_row(&mut data, columns, &row, enc)
                    } else {
                        dump_text_row(&mut data, columns, &row, enc)
                    };
                    dump_res.map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
                }
                self.write_packet(&mut data)
                    .await
                    .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
            }
            if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
                detail.write_sql_resp_duration = detail
                    .write_sql_resp_duration
                    .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
            }
        }

        {
            let Some(ctx) = self.ctx.as_deref_mut() else {
                return Err((
                    false,
                    WriteChunkErr::FromWrite(errors::new("clientConn has no QueryCtx")),
                ));
            };
            rs.finish(ctx)
                .await
                .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
        }

        let start = stmt_detail.as_ref().map(|_| Instant::now());
        self.write_eof(server_status, stmt_detail.as_deref_mut())
            .await
            .map_err(|e| (false, WriteChunkErr::FromWrite(e)))?;
        if let (Some(detail), Some(s)) = (stmt_detail, start) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        Ok(false)
    }

    /// Binds (or replaces) the underlying [`BufferedReadConn`], creating `PacketIO` on first
    /// attach or preserving the packet sequence number when replacing it (e.g. TLS upgrade).
    // go: clientConn.setConn L1
    pub fn set_conn(&mut self, conn: Arc<BufferedReadConn>) {
        self.buf_read_conn = Some(Arc::clone(&conn));
        match self.pkt.as_mut() {
            None => {
                let mut pkt = PacketIO::new(conn);
                pkt.set_conn_shutdown(self.conn_shutdown.clone());
                self.pkt = Some(pkt);
            }
            Some(pkt) => {
                // Preserve current sequence number.
                pkt.set_buffered_read_conn(conn);
            }
        }
    }

    // glue: packet-boundary kill / finish_cancel check
    fn check_kill_boundary(&self, first_next: bool) -> Result<(), (bool, WriteChunkErr)> {
        if let Some(ctx) = self.ctx.as_ref() {
            let killer = ctx.sql_killer();
            if let Err(err) = killer.handle_signal() {
                return Err((first_next, WriteChunkErr::FromNext(err)));
            }
            if self
                .finish_cancel
                .as_ref()
                .is_some_and(|tok| tok.is_cancelled())
            {
                let err = SqlKiller::signal_to_error(QueryInterrupted, ctx.connection_id());
                return Err((first_next, WriteChunkErr::FromNext(err)));
            }
        } else if self
            .finish_cancel
            .as_ref()
            .is_some_and(|tok| tok.is_cancelled())
        {
            let err = SqlKiller::signal_to_error(QueryInterrupted, self.connection_id);
            return Err((first_next, WriteChunkErr::FromNext(err)));
        }
        Ok(())
    }

    // glue: gather conn_id, session_alias, and formatted lastSQL for writeResultSet panic log
    fn write_result_panic_log_fields(&self) -> (u64, String, String) {
        let conn_id = self
            .ctx
            .as_ref()
            .map_or(self.connection_id, |c| c.connection_id());
        let session_alias = self
            .ctx
            .as_ref()
            .map(|c| c.session_alias())
            .unwrap_or_default();
        let last_sql = if !self.last_packet.is_empty() {
            GetLastStmtInConn::new(self).format()
        } else if let Some(ctx) = self.ctx.as_ref() {
            let raw = ctx.original_sql();
            if raw.is_empty() {
                String::new()
            } else {
                let normalized = tidb_parser::normalize(&raw, &ctx.enable_redact_log());
                tidb_executor::adapter::format_sql(&normalized)
            }
        } else {
            String::new()
        };
        (conn_id, session_alias, last_sql)
    }

    /// Returns the connection ID.
    // glue: accessor
    pub fn connection_id(&self) -> u64 {
        self.connection_id
    }

    /// Returns the client capability bitmask.
    // glue: accessor
    pub fn capability(&self) -> u32 {
        self.capability
    }

    /// Sets the client capability bitmask.
    // glue: setter
    pub fn set_capability(&mut self, capability: u32) {
        self.capability = capability;
    }

    /// Sets the authenticated user name for metrics/logging.
    // glue: setter
    pub fn set_user(&mut self, user: impl Into<String>) {
        self.user = user.into();
    }

    /// Sets the peer host string for metrics/logging.
    // glue: setter
    pub fn set_peer_host(&mut self, host: impl Into<String>) {
        self.peer_host = host.into();
    }

    /// Sets the connection collation byte.
    // glue: setter
    pub fn set_collation_id(&mut self, collation: u8) {
        self.collation = collation;
    }

    /// Records the raw command packet currently being dispatched (for `GetLastStmtInConn`).
    // glue: setter
    pub fn set_last_packet(&mut self, packet: Vec<u8>) {
        self.last_packet = packet;
    }

    /// Returns the last MySQL error code written by `write_error`.
    // glue: accessor
    pub fn last_code(&self) -> u16 {
        self.last_code
    }

    /// Returns the default database name recorded for the connection.
    // glue: accessor
    pub fn dbname(&self) -> &str {
        &self.dbname
    }

    /// Sets the default database name recorded for the connection.
    // glue: setter
    pub fn set_dbname(&mut self, dbname: impl Into<String>) {
        self.dbname = dbname.into();
    }

    /// Returns the default authentication plugin name.
    // glue: accessor
    pub fn auth_plugin(&self) -> &str {
        &self.auth_plugin
    }

    /// Returns the timestamp when the connection was last active.
    // glue: accessor
    pub fn last_active(&self) -> Instant {
        self.last_active
    }

    /// Returns a mutable reference to `PacketIO`, if attached.
    // glue: PacketIO accessor
    pub fn pkt_mut(&mut self) -> Option<&mut PacketIO> {
        self.pkt.as_mut()
    }

    /// Returns a reference to `PacketIO`, if attached.
    // glue: PacketIO accessor
    pub fn pkt(&self) -> Option<&PacketIO> {
        self.pkt.as_ref()
    }

    /// Attaches a per-statement `finish_cancel` token checked at packet boundaries.
    // glue: binds ConnControl::finish_cancel
    pub fn set_finish_cancel(&mut self, token: Option<Arc<ChildToken>>) {
        self.finish_cancel = token;
    }

    /// Attaches a per-connection `conn_shutdown` token forwarded to `PacketIO`.
    // glue: binds ConnControl::conn_shutdown
    pub fn set_conn_shutdown(&mut self, token: Option<ChildToken>) {
        self.conn_shutdown = token.clone();
        if let Some(pkt) = self.pkt.as_mut() {
            pkt.set_conn_shutdown(token);
        }
    }

    /// Returns the current `InputDecoder`, if initialized.
    // glue: InputDecoder accessor
    pub fn input_decoder(&self) -> Option<&InputDecoder> {
        self.input_decoder.as_ref()
    }

    /// Returns a mutable reference to the current `ResultEncoder`, if initialized.
    // glue: ResultEncoder accessor
    pub fn rs_encoder_mut(&mut self) -> Option<&mut ResultEncoder> {
        self.rs_encoder.as_mut()
    }
}

impl fmt::Display for ClientConn {
    // glue: Display delegating to ClientConn::conn_string
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.conn_string())
    }
}

/// Formatter wrapper mirroring Go `getLastStmtInConn` for structured panic/error logs.
pub struct GetLastStmtInConn<'a> {
    cc: &'a ClientConn,
}

impl<'a> GetLastStmtInConn<'a> {
    /// Wraps a [`ClientConn`] for last-statement formatting.
    // glue: constructor
    pub fn new(cc: &'a ClientConn) -> Self {
        Self { cc }
    }

    /// Formats the connection's last command packet for redacted logging.
    // go: getLastStmtInConn.String L2 (preparedStmt2String expands in Part 2d with TiDBStatement)
    pub fn format(&self) -> String {
        if self.cc.last_packet.is_empty() {
            return String::new();
        }
        let cmd = self.cc.last_packet[0];
        let data = &self.cc.last_packet[1..];
        match cmd {
            mysql::ComInitDB => format!("Use {}", String::from_utf8_lossy(data)),
            mysql::ComFieldList => format!("ListFields {}", String::from_utf8_lossy(data)),
            mysql::ComQuery | mysql::ComStmtPrepare => {
                let raw = String::from_utf8_lossy(data);
                let redact = self
                    .cc
                    .ctx
                    .as_ref()
                    .map(|c| c.enable_redact_log())
                    .unwrap_or_default();
                let normalized = tidb_parser::normalize(&raw, &redact);
                tidb_executor::adapter::format_sql(&normalized)
            }
            mysql::ComStmtExecute | mysql::ComStmtFetch if data.len() >= 4 => {
                let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let cmd_str = mysql::Command2Str.get(&cmd).copied().unwrap_or("Stmt");
                format!("{cmd_str} {stmt_id}")
            }
            mysql::ComStmtClose | mysql::ComStmtReset if data.len() >= 4 => {
                let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let cmd_str = mysql::Command2Str.get(&cmd).copied().unwrap_or("");
                format!("{cmd_str} {stmt_id}")
            }
            _ => {
                if let Some(&cmd_str) = mysql::Command2Str.get(&cmd) {
                    cmd_str.to_owned()
                } else {
                    String::from_utf8_lossy(data).into_owned()
                }
            }
        }
    }
}

impl fmt::Display for GetLastStmtInConn<'_> {
    // glue: Display delegating to GetLastStmtInConn::format
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format())
    }
}

// ---------------------------------------------------------------------------
// Legacy PoC compatibility helpers (--protocol-engine=poc, retired in Part 2g)
// ---------------------------------------------------------------------------

/// The payloads of a result set's packets, in order: one per column definition, then one
/// per row. Retained as coexistence glue for `--protocol-engine=poc` until Part 2g retires
/// `tidb-mysql-protocol`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResultPackets {
    pub columns: Vec<Vec<u8>>,
    pub rows: Vec<Vec<u8>>,
    /// The column definitions as sent (for the router's metadata checks).
    pub infos: Vec<Info>,
}

/// Coexistence helper building an [`InputDecoder`] directly from a [`Session`] for
/// `--protocol-engine=poc` (`crates/poc/session/src/router/newstack.rs`).
// glue: PoC coexistence bridge for init_input_encoder without ClientConn
pub fn init_input_encoder_for_session(se: &mut Session) -> InputDecoder {
    let chs = match se
        .vars_mut()
        .get_session_or_global_system_var("character_set_client")
    {
        Ok(chs) => chs,
        Err(err) => {
            tidb_base::log_warn!(
                "get character_set_client system variable failed",
                "error" => &err,
            );
            String::new()
        }
    };
    InputDecoder::new(&chs)
}

/// Coexistence helper encoding a [`TiDBResultSet`] into [`ResultPackets`] for
/// `--protocol-engine=poc` (`Response::Encoded`). Production `--protocol-engine=server`
/// uses streaming [`ClientConn::write_result_set`] directly.
// glue: PoC coexistence bridge encoding ResultSet into buffered ResultPackets
pub async fn write_result_set_buffered(
    se: &mut Session,
    rs: &mut TiDBResultSet,
    binary: bool,
    rs_encoder: &mut Option<ResultEncoder>,
    out: &mut ResultPackets,
) -> Result<bool, Error> {
    let chs = match se
        .vars_mut()
        .get_session_or_global_system_var("character_set_results")
    {
        Ok(chs) => chs,
        Err(err) => {
            tidb_base::log_warn!(
                "get character_set_results system variable failed",
                "error" => &err,
            );
            String::new()
        }
    };
    let enc = rs_encoder.insert(ResultEncoder::new(&chs));
    let mut req = rs.new_chunk()?;
    let mut got_column_info = false;
    let mut first_next = true;

    let res: Result<bool, WriteChunkErr> = async {
        loop {
            rs.next(se, &mut req)
                .await
                .map_err(WriteChunkErr::FromNext)?;
            if !got_column_info {
                let cols = rs.columns(se).map_err(WriteChunkErr::FromWrite)?;
                for v in cols {
                    let mut data = Vec::with_capacity(128);
                    v.dump(&mut data, Some(enc));
                    out.columns.push(data);
                }
                got_column_info = true;
            }
            let row_count = req.num_rows();
            if row_count == 0 {
                break;
            }
            first_next = false;
            let columns = rs.columns(se).map_err(WriteChunkErr::FromWrite)?;
            for i in 0..row_count {
                let mut data = Vec::with_capacity(64);
                if binary {
                    dump_binary_row(&mut data, columns, &req.get_row(i), Some(enc))
                        .map_err(WriteChunkErr::FromWrite)?;
                } else {
                    dump_text_row(&mut data, columns, &req.get_row(i), Some(enc))
                        .map_err(WriteChunkErr::FromWrite)?;
                }
                out.rows.push(data);
            }
        }
        out.infos = rs.take_columns();
        rs.finish(se).await.map_err(WriteChunkErr::FromWrite)?;
        Ok(first_next)
    }
    .await;

    enc.clean();
    match res {
        Ok(first) => Ok(first),
        Err(WriteChunkErr::FromNext(err)) => Err(err),
        Err(WriteChunkErr::FromWrite(err)) => {
            if tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(&err) {
                let vars = se.vars();
                let normalized =
                    tidb_parser::normalize(&vars.stmt_ctx().original_sql, &vars.enable_redact_log);
                let last_sql = tidb_executor::adapter::format_sql(&normalized);
                let stack = tidb_base::errors::format_backtrace_string(
                    &std::backtrace::Backtrace::force_capture(),
                );
                tidb_base::log_error!(
                    "write query result panic",
                    "conn" => vars.connection_id,
                    "session_alias" => vars.session_alias.as_str(),
                    "lastSQL" => last_sql.as_str(),
                    "stack" => stack.as_str(),
                    "recover" => &err,
                );
            }
            Err(err)
        }
    }
}
