//! Integration tests for D03.1 Part 2a streaming `ClientConn::write_result_set`,
//! `KILL QUERY` packet-boundary guarantees, `catch_unwind_future` recovery (4 runtime codes
//! vs rethrow), `first_next` retryability, dynamic `max_allowed_packet` (`#215`), and
//! `ClientConn` packet/status helpers.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use tidb_base::mysql::{self, ClientDeprecateEOF, ClientProtocol41, ServerStatusAutocommit};
use tidb_base::{Error, errno};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_execdetails::execdetails::StmtExecDetails;
use tidb_memory::sqlkiller::{
    MaxExecTimeExceeded, QueryInterrupted, QueryMemoryExceeded, RunawayQueryExceeded,
    ServerMemoryExceeded, SqlKiller,
};
use tidb_parser::types::FieldType;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::{
    CONN_STATUS_DISPATCHING, CONN_STATUS_READING, CONN_STATUS_WAIT_SHUTDOWN, ClientConn,
    GetLastStmtInConn,
};
use tidb_server::driver::{QueryCtx, ResultSet as ServerResultSet};
use tidb_server::driver_tidb::TiDBContext;
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;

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

fn new_tidb_ctx(conn_id: u64) -> TiDBContext {
    struct MockTestStore;
    impl tidb_sessiontxn::sctx::Oracle for MockTestStore {
        fn get_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
            Box::pin(async { Ok(1) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
            Box::pin(async { Ok(1) })
        }
    }
    impl tidb_kv::kv::Storage for MockTestStore {
        fn begin<'a>(
            &'a self,
            _: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            unreachable!()
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            struct MockClient;
            impl tidb_kv::kv::Client for MockClient {
                fn send(
                    &self,
                    _: &tidb_kv::Context,
                    _: &tidb_kv::kv::Request,
                    _: Option<tidb_kv::kv::OptionValue>,
                    _: &tidb_kv::kv::ClientSendOption,
                ) -> Box<dyn tidb_kv::kv::Response> {
                    unreachable!("dual-table test does not issue KV requests")
                }
                fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
                    false
                }
            }
            Arc::new(MockClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }
    let store = Arc::new(MockTestStore);
    let mut se = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        store,
    );
    se.set_connection_id(conn_id);
    se.set_client_capability(ClientProtocol41 | ClientDeprecateEOF);
    TiDBContext::from_session(se)
}

async fn read_wire_packet(stream: &mut tokio::io::DuplexStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await?;
    let len = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
    let seq = hdr[3];
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await?;
    }
    Ok((seq, body))
}

/// Streaming producer that yields `total_chunks` chunks, each containing `rows_per_chunk` rows
/// of `row_bytes` payload. Before yielding chunk `gate_chunk`, it waits on `gate_release` so the
/// test can prove the client has already received earlier packets over a small pipe before later
/// chunks are even produced (constant-memory streaming over > 16 MiB).
struct StreamingBarrierResultSet {
    cols: Vec<Info>,
    field_types: Vec<FieldType>,
    total_chunks: usize,
    rows_per_chunk: usize,
    row_payload: Vec<u8>,
    emitted: usize,
    gate_chunk: usize,
    gate_release: Arc<Notify>,
    closed: bool,
}

impl StreamingBarrierResultSet {
    fn new(
        total_chunks: usize,
        rows_per_chunk: usize,
        row_bytes: usize,
        gate_chunk: usize,
        gate_release: Arc<Notify>,
    ) -> Self {
        let mut ft = tidb_types::field_type::new_field_type(mysql::TypeLongBlob);
        ft.set_flag(0);
        let col = Info {
            name: "payload".to_owned(),
            org_name: "payload".to_owned(),
            charset: mysql::BinaryDefaultCollationID as u16,
            column_length: row_bytes as u32,
            tp: mysql::TypeLongBlob,
            ..Default::default()
        };
        Self {
            cols: vec![col],
            field_types: vec![ft],
            total_chunks,
            rows_per_chunk,
            row_payload: vec![b'X'; row_bytes],
            emitted: 0,
            gate_chunk,
            gate_release,
            closed: false,
        }
    }
}

#[async_trait]
impl ServerResultSet for StreamingBarrierResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(new_chunk_with_capacity(
            &self.field_types,
            self.rows_per_chunk,
        ))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.emitted >= self.total_chunks {
            return Ok(());
        }
        if self.emitted == self.gate_chunk {
            self.gate_release.notified().await;
        }
        for _ in 0..self.rows_per_chunk {
            req.append_bytes(0, &self.row_payload);
        }
        self.emitted += 1;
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
        Ok(self.field_types.clone())
    }
}

#[tokio::test]
async fn streaming_write_result_set_over_16_mib_sends_first_packets_before_later_chunks() {
    // 20 chunks * 16 rows * 64 KiB = 20 MiB (> 16 MiB) streamed over a tiny 128 KiB pipe.
    // Producer blocks at chunk #5 until client has ALREADY received column metadata + first 16 rows.
    let total_chunks = 20;
    let rows_per_chunk = 16;
    let row_bytes = 64 * 1024;
    let total_rows = total_chunks * rows_per_chunk;
    let gate_release = Arc::new(Notify::new());

    let (server_io, mut client_io) = tokio::io::duplex(128 * 1024);
    let mut cc = ClientConn::new(101);
    cc.set_capability(ClientProtocol41 | ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server_io));
    cc.set_ctx(Some(Box::new(new_tidb_ctx(101))));

    let mut rs = StreamingBarrierResultSet::new(
        total_chunks,
        rows_per_chunk,
        row_bytes,
        5,
        Arc::clone(&gate_release),
    );

    let gate_for_client = Arc::clone(&gate_release);
    let client_task = tokio::spawn(async move {
        let mut expected_seq = 0u8;
        // 1. Column count packet (1 column).
        let (seq, body) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq, expected_seq);
        assert_eq!(body, vec![1]);
        expected_seq = expected_seq.wrapping_add(1);

        // 2. Column definition packet.
        let (seq, _col_def) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq, expected_seq);
        expected_seq = expected_seq.wrapping_add(1);

        // 3. Read all 320 row packets. After reading the first chunk's rows (while producer
        // is blocked before chunk #5), release the barrier — proving constant-memory streaming!
        let mut total_payload_bytes = 0usize;
        for row_idx in 0..total_rows {
            let (seq, body) = read_wire_packet(&mut client_io).await.unwrap();
            assert_eq!(seq, expected_seq);
            expected_seq = expected_seq.wrapping_add(1);
            total_payload_bytes += body.len();
            if row_idx + 1 == rows_per_chunk {
                gate_for_client.notify_one();
            }
        }

        // 4. Final EOF-as-OK packet (ClientDeprecateEOF).
        let (seq, eof) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq, expected_seq);
        assert_eq!(eof[0], mysql::EOFHeader);
        total_payload_bytes
    });

    let mut detail = StmtExecDetails::default();
    let (retryable, res) = cc
        .write_result_set(&mut rs, false, ServerStatusAutocommit, 0, Some(&mut detail))
        .await;
    assert!(!retryable);
    res.expect("streaming >16 MiB write_result_set must succeed");

    let received_bytes = client_task.await.unwrap();
    assert!(
        received_bytes > 20 * 1024 * 1024,
        "expected > 20 MiB streamed, got {received_bytes}"
    );
    assert!(
        cc.get_ctx()
            .unwrap()
            .as_tidb_session()
            .unwrap()
            .vars()
            .out_packet_bytes
            .load(Ordering::Relaxed)
            > 20 * 1024 * 1024
    );
}

#[tokio::test]
async fn streaming_single_row_over_16_mib_splits_and_reassembles_0xffffff_packets() {
    // Single row > MaxPayloadLen (0xffffff = 16_777_215 bytes) must split across multiple
    // MySQL packets on the wire and reassemble identically end-to-end through ClientConn.
    let row_bytes = (mysql::MaxPayloadLen as usize) + 4096;
    let gate_release = Arc::new(Notify::new());
    let (server_io, mut client_io) = tokio::io::duplex(256 * 1024);

    let mut cc = ClientConn::new(102);
    cc.set_capability(ClientProtocol41 | ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server_io));
    cc.set_ctx(Some(Box::new(new_tidb_ctx(102))));

    let mut rs = StreamingBarrierResultSet::new(1, 1, row_bytes, 99, gate_release);

    let client_task = tokio::spawn(async move {
        let (seq0, body0) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq0, 0);
        assert_eq!(body0, vec![1]);

        let (seq1, _col_def) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq1, 1);

        // First segment of the >16 MiB row must be exactly MaxPayloadLen (0xffffff).
        let (seq2, seg1) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq2, 2);
        assert_eq!(seg1.len(), mysql::MaxPayloadLen as usize);

        // Second segment carries the remaining bytes (< 0xffffff).
        let (seq3, seg2) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq3, 3);
        assert!(seg2.len() < mysql::MaxPayloadLen as usize);

        let (seq4, eof) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(seq4, 4);
        assert_eq!(eof[0], mysql::EOFHeader);

        // Reassemble and verify length-encoded string header + payload bytes.
        let mut full = Vec::with_capacity(seg1.len() + seg2.len());
        full.extend_from_slice(&seg1);
        full.extend_from_slice(&seg2);
        // For length >= 16 MiB (0x0100_0000), length-encoded int is 0xfe + 8-byte LE u64.
        assert_eq!(full[0], 0xfe);
        let decoded_len = u64::from_le_bytes(full[1..9].try_into().unwrap()) as usize;
        assert_eq!(decoded_len, row_bytes);
        let payload = &full[9..];
        assert_eq!(payload.len(), row_bytes);
        assert!(payload.iter().all(|&b| b == b'X'));
    });

    let (retryable, res) = cc
        .write_result_set(&mut rs, false, ServerStatusAutocommit, 0, None)
        .await;
    assert!(!retryable);
    res.expect("single row > 16 MiB write_result_set must succeed");
    client_task.await.unwrap();
}

#[tokio::test]
async fn kill_query_during_write_result_set_exits_at_packet_boundary_without_tearing_frames() {
    let gate_release = Arc::new(Notify::new());
    let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);

    let mgr = ServerSessionManager::new_standalone();
    let conn_id = mgr.next_conn_id();
    let tidb_ctx = new_tidb_ctx(conn_id);
    let killer = Arc::clone(tidb_ctx.sql_killer());
    let ctrl = ConnControl::from_parts(
        conn_id,
        Arc::clone(&killer),
        tidb_runtime::cancel::KillCancel::with_conn_id(
            killer.signal_handle(),
            killer.conn_id_handle(),
        ),
        Arc::new(tidb_sessionctx::session_mgr::ProcessInfoSlot::empty()),
    );
    mgr.register_conn(Arc::clone(&ctrl));
    let finish_cancel = ctrl.install_finish_cancel();

    let mut cc = ClientConn::new(conn_id);
    cc.set_capability(ClientProtocol41 | ClientDeprecateEOF);
    cc.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
    cc.set_finish_cancel(Some(Arc::clone(&finish_cancel)));
    cc.set_conn(BufferedReadConn::new(server_io));
    cc.set_ctx(Some(Box::new(tidb_ctx)));

    // Gate at chunk #3; client reads first 20 packets then fires ServerSessionManager::kill
    // (KILL QUERY) and unblocks gate.
    let mut rs = StreamingBarrierResultSet::new(10, 16, 4096, 3, Arc::clone(&gate_release));

    let mgr_c = Arc::clone(&mgr);
    let gate_c = Arc::clone(&gate_release);
    let client_task = tokio::spawn(async move {
        let mut expected_seq = 0u8;
        let mut packets = 0usize;
        // Read column count + col def + some rows, then fire ServerSessionManager::kill.
        while let Ok((seq, body)) = read_wire_packet(&mut client_io).await {
            assert_eq!(seq, expected_seq, "packet sequence must never skip or tear");
            expected_seq = expected_seq.wrapping_add(1);
            packets += 1;
            if packets == 20 {
                mgr_c.kill(conn_id, true, false, false);
                gate_c.notify_one();
            }
            if body.first() == Some(&mysql::ErrHeader) {
                // Received the clean ERR 1317 packet after KILL QUERY!
                let code = u16::from_le_bytes([body[1], body[2]]);
                return (packets, Some(code));
            }
        }
        (packets, None)
    });

    let (retryable, res) = cc
        .write_result_set(&mut rs, false, ServerStatusAutocommit, 0, None)
        .await;
    assert!(!retryable);
    let err = res.expect_err("KILL QUERY must abort write_result_set");
    assert_eq!(err.code(), errno::ErrQueryInterrupted as isize);

    // KILL QUERY must NOT cancel conn_shutdown, so writing the ERR packet afterwards works
    // cleanly on the exact next packet boundary with unbroken framing!
    assert!(!ctrl.conn_shutdown.is_cancelled());
    assert!(finish_cancel.is_cancelled());
    cc.write_error(&err, None).await.unwrap();
    drop(cc);

    let (packets, err_code) = client_task.await.unwrap();
    assert!(packets >= 20, "expected >=20 intact frames before kill");
    assert_eq!(err_code, Some(errno::ErrQueryInterrupted));
    mgr.unregister_conn(conn_id);
}

#[tokio::test]
async fn set_finish_func_cancels_write_result_set_via_finish_result_set_and_clears_on_drop() {
    let gate_release = Arc::new(Notify::new());
    let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);

    // Do NOT set a manual finish_cancel token on ClientConn: prove ClientConn::write_result_set
    // wires SqlKiller::set_finish_func / clear_finish_func itself!
    let mut cc = ClientConn::new(203);
    cc.set_capability(ClientProtocol41 | ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server_io));
    cc.set_ctx(Some(Box::new(new_tidb_ctx(203))));

    let killer = Arc::clone(cc.get_ctx().unwrap().sql_killer());
    // 6 chunks * 4 rows * 4096 B: first 2 chunks (32 KiB) exceed PacketIO's 16 KiB write buffer
    // so client receives >=6 packets before producer blocks at chunk #2.
    let mut rs = StreamingBarrierResultSet::new(6, 4, 4096, 2, Arc::clone(&gate_release));

    let killer_c = Arc::clone(&killer);
    let gate_c = Arc::clone(&gate_release);
    let client_task = tokio::spawn(async move {
        let mut packets = 0usize;
        while let Ok((_seq, _body)) = read_wire_packet(&mut client_io).await {
            packets += 1;
            if packets == 6 {
                // Trigger ONLY SqlKiller::finish_result_set() (no signal stored).
                killer_c.finish_result_set();
                gate_c.notify_one();
            }
        }
        packets
    });

    let (retryable, res) = cc
        .write_result_set(&mut rs, false, ServerStatusAutocommit, 0, None)
        .await;
    assert!(!retryable);
    let err = res.expect_err("finish_result_set callback must cancel write_result_set");
    assert_eq!(err.code(), errno::ErrQueryInterrupted as isize);

    // Guard must have cleared finish_func on exit so subsequent finish_result_set() is a no-op
    // and next write_result_set succeeds cleanly.
    killer.finish_result_set();
    assert!(!killer.in_write_result_set.load(Ordering::SeqCst));
    drop(cc);
    let _ = client_task.await.unwrap();
}

#[tokio::test]
async fn cursor_fetch_on_non_cursor_resultset_returns_error() {
    let (server_io, _client_io) = tokio::io::duplex(4096);
    let mut cc = ClientConn::new(204);
    cc.set_conn(BufferedReadConn::new(server_io));
    cc.set_ctx(Some(Box::new(new_tidb_ctx(204))));
    let mut rs = ScriptedResultSet::new(NextBehavior::ReturnErr {
        fail_on_call: 99,
        err: tidb_base::errors::new("unused"),
    });
    let (retryable, res) = cc
        .write_result_set(&mut rs, true, mysql::ServerStatusCursorExists, 10, None)
        .await;
    assert!(!retryable);
    let err = res.expect_err("cursor fetch on non-CursorResultSet must error");
    assert!(
        err.to_string().contains("this cursor is not a resultSet"),
        "got: {err}"
    );
}

enum NextBehavior {
    ReturnErr { fail_on_call: usize, err: Error },
    PanicError(Error),
    PanicStr(&'static str),
}

struct ScriptedResultSet {
    cols: Vec<Info>,
    field_types: Vec<FieldType>,
    behavior: Option<NextBehavior>,
    calls: usize,
    closed: bool,
}

impl ScriptedResultSet {
    fn new(behavior: NextBehavior) -> Self {
        let ft = tidb_types::field_type::new_field_type(mysql::TypeLonglong);
        let col = Info {
            name: "a".to_owned(),
            org_name: "a".to_owned(),
            charset: mysql::BinaryDefaultCollationID as u16,
            column_length: 20,
            tp: mysql::TypeLonglong,
            ..Default::default()
        };
        Self {
            cols: vec![col],
            field_types: vec![ft],
            behavior: Some(behavior),
            calls: 0,
            closed: false,
        }
    }
}

#[async_trait]
impl ServerResultSet for ScriptedResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(new_chunk_with_capacity(&self.field_types, 4))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        self.calls += 1;
        match self.behavior.as_ref() {
            Some(NextBehavior::ReturnErr { fail_on_call, err }) => {
                if self.calls == *fail_on_call {
                    return Err(err.clone());
                }
                req.append_int64(0, self.calls as i64);
                Ok(())
            }
            Some(NextBehavior::PanicError(err)) => {
                std::panic::panic_any(err.clone());
            }
            Some(NextBehavior::PanicStr(msg)) => {
                panic!("{msg}");
            }
            None => Ok(()),
        }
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
        Ok(self.field_types.clone())
    }
}

#[tokio::test]
async fn catch_unwind_future_recovers_four_runtime_errors_and_rethrows_others() {
    let runtime_signals = [
        (QueryInterrupted, errno::ErrQueryInterrupted),
        (MaxExecTimeExceeded, errno::ErrMaxExecTimeExceeded),
        (QueryMemoryExceeded, errno::ErrMemoryExceedForQuery),
        (ServerMemoryExceeded, errno::ErrMemoryExceedForInstance),
    ];

    for (sig, expected_code) in runtime_signals {
        let (server_io, _client_io) = tokio::io::duplex(4096);
        let mut cc = ClientConn::new(303);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(new_tidb_ctx(303))));
        let killer = Arc::clone(cc.get_ctx().unwrap().sql_killer());
        let panic_err = SqlKiller::signal_to_error(sig, 303);
        let mut rs = ScriptedResultSet::new(NextBehavior::PanicError(panic_err));

        let (retryable, res) = cc.write_result_set(&mut rs, false, 0, 0, None).await;
        assert!(!retryable);
        let err = res.expect_err("runtime panic must be recovered as Err");
        assert_eq!(err.code(), expected_code as isize);
        assert!(
            !killer.in_write_result_set.load(Ordering::SeqCst),
            "in_write_result_set must be cleared on recovery"
        );
        assert!(
            !killer.has_active_connection_alive_probe(),
            "connection alive probe must be inactive on recovery"
        );
    }

    // 8253 (RunawayQueryExceeded) and arbitrary string panics MUST NOT be swallowed — they rethrow!
    for behavior in [
        NextBehavior::PanicError(SqlKiller::signal_to_error(RunawayQueryExceeded, 304)),
        NextBehavior::PanicStr("unexpected bug in encoder"),
    ] {
        let (server_io, _client_io) = tokio::io::duplex(4096);
        let mut cc = ClientConn::new(304);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(new_tidb_ctx(304))));
        let killer = Arc::clone(cc.get_ctx().unwrap().sql_killer());
        let mut rs = ScriptedResultSet::new(behavior);

        let outer = tidb_base::panic_guard::catch_unwind_future(
            cc.write_result_set(&mut rs, false, 0, 0, None),
        )
        .await;
        assert!(outer.is_err(), "non-runtime panic must be rethrown");
        assert!(
            !killer.in_write_result_set.load(Ordering::SeqCst),
            "in_write_result_set must be cleared even when rethrowing"
        );
        assert!(
            !killer.has_active_connection_alive_probe(),
            "connection alive probe must be inactive even when rethrowing"
        );
    }
}

#[tokio::test]
async fn write_result_set_preserves_first_next_retryable_flag() {
    // Error on first rs.next() -> retryable = true (no column packets sent yet).
    let (server_io, _client_io) = tokio::io::duplex(4096);
    let mut cc = ClientConn::new(401);
    cc.set_conn(BufferedReadConn::new(server_io));
    cc.set_ctx(Some(Box::new(new_tidb_ctx(401))));
    let mut rs1 = ScriptedResultSet::new(NextBehavior::ReturnErr {
        fail_on_call: 1,
        err: tidb_base::errors::new("tiflash timeout"),
    });
    let (retryable1, res1) = cc.write_result_set(&mut rs1, false, 0, 0, None).await;
    assert!(retryable1, "error on first Next must be retryable");
    assert!(res1.is_err());

    // Error on second rs.next() -> retryable = false (columns & first chunk already sent).
    let mut rs2 = ScriptedResultSet::new(NextBehavior::ReturnErr {
        fail_on_call: 2,
        err: tidb_base::errors::new("mid-stream failure"),
    });
    let (retryable2, res2) = cc.write_result_set(&mut rs2, false, 0, 0, None).await;
    assert!(!retryable2, "error on second Next must NOT be retryable");
    assert!(res2.is_err());
}

#[tokio::test]
async fn client_conn_dynamic_max_allowed_packet_status_cas_and_response_packets() {
    let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::new(505);
    cc.set_capability(ClientProtocol41);
    cc.set_user("root");
    cc.set_peer_host("127.0.0.1");
    cc.set_conn(BufferedReadConn::new_with_addr(
        server_io,
        "127.0.0.1:50000",
    ));
    cc.set_ctx(Some(Box::new(new_tidb_ctx(505))));

    // Status transitions + CAS sync with SessionVars.connection_status.
    assert_eq!(cc.get_status(), CONN_STATUS_DISPATCHING);
    assert!(cc.compare_and_swap_status(CONN_STATUS_DISPATCHING, CONN_STATUS_READING));
    assert!(!cc.compare_and_swap_status(CONN_STATUS_DISPATCHING, CONN_STATUS_WAIT_SHUTDOWN));
    cc.set_status(CONN_STATUS_WAIT_SHUTDOWN);
    assert_eq!(
        cc.get_ctx()
            .unwrap()
            .as_tidb_session()
            .unwrap()
            .vars()
            .connection_status,
        CONN_STATUS_WAIT_SHUTDOWN
    );

    // String() and GetLastStmtInConn formatting.
    assert_eq!(
        cc.conn_string(),
        "id:505, addr:127.0.0.1:50000 status:10, collation:utf8mb4_bin, user:root"
    );
    cc.set_last_packet(b"\x03SELECT 1".to_vec());
    assert_eq!(GetLastStmtInConn::new(&cc).format(), "SELECT 1");

    // Dynamic max_allowed_packet (#215): update SessionVars.max_allowed_packet -> read_packet enforces it.
    cc.get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .max_allowed_packet = 16;

    // Small packet (5 bytes) succeeds and increments in_packet_bytes.
    client_io
        .write_all(&[5, 0, 0, 0, b'h', b'e', b'l', b'l', b'o'])
        .await
        .unwrap();
    let got = cc.read_packet().await.unwrap();
    assert_eq!(got, b"hello");
    assert_eq!(
        cc.get_ctx()
            .unwrap()
            .as_tidb_session()
            .unwrap()
            .vars()
            .in_packet_bytes
            .load(Ordering::Relaxed),
        5
    );

    // Next packet (32 bytes > 16) is rejected immediately with 1153.
    let mut big_frame = vec![32, 0, 0, 1];
    big_frame.resize(4 + 32, b'A');
    client_io.write_all(&big_frame).await.unwrap();
    let err = cc
        .read_packet()
        .await
        .expect_err("must enforce dynamic 1153");
    assert_eq!(err.code(), errno::ErrNetPacketTooLarge as isize);

    // Write OK, EOF (traditional without ClientDeprecateEOF), and ERR packets and verify wire bytes.
    cc.pkt_mut().unwrap().set_sequence(0);
    cc.write_ok(None).await.unwrap();
    let (seq, ok_pkt) = read_wire_packet(&mut client_io).await.unwrap();
    assert_eq!(seq, 0);
    assert_eq!(ok_pkt[0], mysql::OKHeader);

    cc.write_eof(ServerStatusAutocommit, None).await.unwrap();
    cc.flush(None).await.unwrap();
    let (seq, eof_pkt) = read_wire_packet(&mut client_io).await.unwrap();
    assert_eq!(seq, 1);
    assert_eq!(eof_pkt[0], mysql::EOFHeader);
    assert_eq!(eof_pkt.len(), 5);

    cc.write_error(&err, None).await.unwrap();
    assert_eq!(cc.last_code(), errno::ErrNetPacketTooLarge);
    let (seq, err_pkt) = read_wire_packet(&mut client_io).await.unwrap();
    assert_eq!(seq, 2);
    assert_eq!(err_pkt[0], mysql::ErrHeader);
    assert_eq!(
        u16::from_le_bytes([err_pkt[1], err_pkt[2]]),
        errno::ErrNetPacketTooLarge
    );
    assert_eq!(err_pkt[3], b'#');
    assert_eq!(&err_pkt[4..9], b"08S01");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sleep_does_not_starve_tokio_worker_threads() {
    use std::time::{Duration, Instant};

    // Pre-initialize sessions, parse, and build result sets before starting `t0` / `t_probe` so
    // session/parser setup latency under concurrent CI load is not charged to SLEEP concurrency.
    let mut prepared = Vec::with_capacity(6);
    for i in 0..6u64 {
        let mut ctx = new_tidb_ctx(700 + i);
        let (mut stmts, _) = ctx.parse("SELECT SLEEP(0.4)").unwrap();
        let mut rs = ctx
            .execute_stmt(stmts.remove(0))
            .await
            .unwrap()
            .expect("SELECT SLEEP(0.4) returns a result set");
        let chk = rs.new_chunk().unwrap();
        prepared.push((ctx, rs, chk));
    }
    let mut probe_ctx = new_tidb_ctx(799);
    let (mut probe_stmts, _) = probe_ctx.parse("SELECT 1").unwrap();
    let mut probe_rs = probe_ctx
        .execute_stmt(probe_stmts.remove(0))
        .await
        .unwrap()
        .expect("SELECT 1 returns a result set");
    let mut probe_chk = probe_rs.new_chunk().unwrap();

    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(6);
    for (mut ctx, mut rs, mut chk) in prepared {
        handles.push(tokio::spawn(async move {
            let task_t0 = Instant::now();
            rs.next(ctx.session_mut(), &mut chk).await.unwrap();
            let task_elapsed = task_t0.elapsed();
            assert!(
                task_elapsed >= Duration::from_millis(350),
                "SLEEP(0.4) should execute inside rs.next, not setup (task_elapsed={task_elapsed:?})"
            );
            assert_eq!(chk.num_rows(), 1);
            assert_eq!(chk.get_row(0).get_int64(0), 0);
            rs.close(ctx.session_mut()).await.unwrap();
        }));
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    let t_probe = Instant::now();
    let probe_elapsed = tokio::spawn(async move {
        probe_rs
            .next(probe_ctx.session_mut(), &mut probe_chk)
            .await
            .unwrap();
        assert_eq!(probe_chk.get_row(0).get_int64(0), 1);
        probe_rs.close(probe_ctx.session_mut()).await.unwrap();
        t_probe.elapsed()
    })
    .await
    .unwrap();

    for h in handles {
        h.await.unwrap();
    }
    let total_elapsed = t0.elapsed();

    assert!(
        probe_elapsed < Duration::from_millis(150),
        "concurrent SELECT 1 was starved by SLEEP (probe_elapsed={probe_elapsed:?})"
    );
    assert!(
        total_elapsed < Duration::from_millis(900),
        "6 concurrent SLEEP(0.4) on 2 workers serialized instead of running concurrently (total_elapsed={total_elapsed:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kill_query_during_sleep_resets_killer_and_returns_row_not_1317() {
    use std::time::{Duration, Instant};

    async fn run_sleep_with_kill(sql: &str, kill_after_ms: u64) -> (Duration, Vec<u8>) {
        let mgr = ServerSessionManager::new_standalone();
        let conn_id = mgr.next_conn_id();
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);

        let tidb_ctx = new_tidb_ctx(conn_id);
        let killer = Arc::clone(tidb_ctx.sql_killer());
        let ctrl = ConnControl::from_parts(
            conn_id,
            Arc::clone(&killer),
            tidb_ctx.kill_cancel(),
            Arc::new(tidb_sessionctx::session_mgr::ProcessInfoSlot::empty()),
        );
        mgr.register_conn(Arc::clone(&ctrl));
        let finish_cancel = ctrl.install_finish_cancel();

        let mut cc = ClientConn::new(conn_id);
        cc.set_capability(ClientProtocol41 | ClientDeprecateEOF);
        cc.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
        cc.set_finish_cancel(Some(Arc::clone(&finish_cancel)));
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(tidb_ctx)));

        let (mut stmts, warns) = cc.get_ctx_mut().unwrap().parse(sql).unwrap();
        let stmt = stmts.remove(0);

        let mgr_c = Arc::clone(&mgr);
        let killer_c = Arc::clone(&killer);
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_c = Arc::clone(&done);
        let killer_task = tokio::spawn(async move {
            // Wait until handle_stmt finishes reset_context_of_stmt and enters write_result_set
            // so KILL QUERY deterministically fires during SLEEP even under heavy CI load.
            while !killer_c.in_write_result_set.load(Ordering::SeqCst) {
                if done_c.load(Ordering::SeqCst) {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(kill_after_ms)).await;
            let kill_issued_at = Instant::now();
            mgr_c.kill(conn_id, true, false, false);
            Some(kill_issued_at)
        });

        let (_retryable, res) = cc.handle_stmt(stmt, &warns, true).await;
        let finished_at = Instant::now();
        done.store(true, Ordering::SeqCst);
        let kill_issued_at = killer_task
            .await
            .unwrap()
            .expect("KILL QUERY never fired before handle_stmt finished");
        // Measure strictly from when KILL QUERY was issued so pre-KILL planning/scheduling
        // latency under CI load does not inflate the post-KILL exit bound (or mask a short
        // second SLEEP in the lower-bound check).
        let since_kill = finished_at.saturating_duration_since(kill_issued_at);
        res.unwrap_or_else(|e| panic!("KILL QUERY during `{sql}` must return row, got err: {e}"));

        // Drain wire packets: col_count, col_def(s), row, EOF.
        let (_, col_cnt_pkt) = read_wire_packet(&mut client_io).await.unwrap();
        let col_cnt = col_cnt_pkt[0] as usize;
        for _ in 0..col_cnt {
            let _ = read_wire_packet(&mut client_io).await.unwrap();
        }
        let (_, row_pkt) = read_wire_packet(&mut client_io).await.unwrap();
        let (_, eof_pkt) = read_wire_packet(&mut client_io).await.unwrap();
        assert_eq!(eof_pkt[0], mysql::EOFHeader, "expected EOF after row");

        mgr.unregister_conn(conn_id);
        (since_kill, row_pkt)
    }

    // 1. SELECT SLEEP(5) killed after 100ms returns 1 promptly after KILL (not 1317).
    let (since_kill1, row1) = run_sleep_with_kill("SELECT SLEEP(5)", 100).await;
    assert!(
        since_kill1 < Duration::from_secs(2),
        "killed SELECT SLEEP(5) took too long after KILL: {since_kill1:?}"
    );
    // MySQL text row encoding for single column "1": [1, b'1'].
    assert_eq!(row1, vec![1, b'1']);

    // 2. SELECT SLEEP(5), SLEEP(0.25) killed after 100ms resets killer so second SLEEP runs full
    //    0.25s after KILL and returns (1, 0) (not 1317).
    let (since_kill2, row2) = run_sleep_with_kill("SELECT SLEEP(5), SLEEP(0.25)", 100).await;
    assert!(
        since_kill2 >= Duration::from_millis(250) && since_kill2 < Duration::from_secs(2),
        "SELECT SLEEP(5), SLEEP(0.25) since_kill={since_kill2:?}"
    );
    // MySQL text row encoding for ("1", "0"): [1, b'1', 1, b'0'].
    assert_eq!(row2, vec![1, b'1', 1, b'0']);
}
