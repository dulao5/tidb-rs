//! Integration and wire-parity tests for `COM_SHADOW_EXEC (0xf8)` and streaming
//! `DigestPacketSink` (`specs/tiproxy-shadow-reads/brief.md` §2.6, §3.3.1, §3.3.2, §4.2.3).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tidb_base::{Error, errno, mysql};
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::infoschema_v2::new_data;
use tidb_infoschema::new_builder;
use tidb_kv::context::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot, Storage,
    Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::ClientConn;
use tidb_server::driver::{IDriver, QueryCtx, ResultSet};
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_server::packetio::PacketIO;
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_server::shadow::{
    COM_SHADOW_EXEC, DigestPacketSink, SHADOW_ENVELOPE_HEADER_LEN, SHADOW_ENVELOPE_VERSION,
    SHADOW_FLAG_IN_EXPLICIT_TXN, SHADOW_FLAG_TS_PINNED, SHADOW_FLAG_TS_SOURCE_PD_INJECTED,
    SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH, SHADOW_MAX_SAMPLE_BYTES, SHADOW_MAX_SAMPLE_ROWS,
    SHADOW_PROTO_MODE_BINARY, SHADOW_PROTO_MODE_TEXT, SHADOW_RESULT_KIND_ERR,
    SHADOW_RESULT_KIND_OK, SHADOW_RESULT_KIND_RESULT_SET, ShadowCompareHandler,
    ShadowEnvelopeHeader, ShadowExecConfig, ShadowExecInput, ShadowExecOutcome, ShadowTsSource,
    WireDigest, default_shadow_digest_verdict, digest_error_message, max_shadow_inner_frame_len,
};
use tidb_session::{ExternalReadClassification, ExternalReadReport};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{ExternalReadTs, ReadTsSource};
use tidb_types::field_type::new_field_type;
use tokio::io::AsyncReadExt;

// ---------------------------------------------------------------------------
// Independent raw-wire-frame reference tap (mirrors TiProxy shadowDigestTap)
// ---------------------------------------------------------------------------

fn read_lenenc_int(buf: &[u8]) -> (u64, usize) {
    assert!(!buf.is_empty());
    match buf[0] {
        v @ 0..=0xfa => (u64::from(v), 1),
        0xfc => (u64::from(u16::from_le_bytes([buf[1], buf[2]])), 3),
        0xfd => (
            u64::from(buf[1]) | (u64::from(buf[2]) << 8) | (u64::from(buf[3]) << 16),
            4,
        ),
        0xfe => (
            u64::from_le_bytes(buf[1..9].try_into().expect("8 bytes")),
            9,
        ),
        other => panic!("unexpected lenenc prefix {other:#x}"),
    }
}

/// Parses a raw MySQL server response byte stream (4-byte headers, `0xffffff` multi-packet
/// reassembly, conditional col-end EOF skip, mid-stream ERR transition) into a [`WireDigest`]
/// using the exact formulas of `brief.md` §2.6.2 & §2.6.3.
fn raw_wire_stream_digest(mut stream: &[u8], proto_mode: u8, deprecate_eof: bool) -> WireDigest {
    // Reassemble physical 4-byte-header MySQL packets into logical payloads.
    let mut logical_packets: Vec<Vec<u8>> = Vec::new();
    while !stream.is_empty() {
        let mut payload = Vec::new();
        loop {
            assert!(stream.len() >= 4, "truncated physical MySQL packet header");
            let len = usize::from(stream[0])
                | (usize::from(stream[1]) << 8)
                | (usize::from(stream[2]) << 16);
            stream = &stream[4..];
            assert!(
                stream.len() >= len,
                "truncated physical MySQL packet body (need {len}, have {})",
                stream.len()
            );
            payload.extend_from_slice(&stream[..len]);
            stream = &stream[len..];
            if len < (mysql::MaxPayloadLen as usize) {
                break;
            }
        }
        logical_packets.push(payload);
    }

    assert!(!logical_packets.is_empty(), "empty wire response");
    let first = &logical_packets[0];
    assert!(!first.is_empty());

    // Standalone ERR
    if first[0] == mysql::ErrHeader {
        return parse_err_packet(first, proto_mode);
    }
    // Standalone OK
    if first[0] == mysql::OKHeader {
        let (affected_rows, n1) = read_lenenc_int(&first[1..]);
        let (_last_insert_id, n2) = read_lenenc_int(&first[1 + n1..]);
        let pos = 1 + n1 + n2;
        let warning_count = u16::from_le_bytes([first[pos + 2], first[pos + 3]]);
        return WireDigest {
            proto_mode,
            result_kind: SHADOW_RESULT_KIND_OK,
            affected_rows,
            warning_count,
            ..WireDigest::default()
        };
    }

    // ResultSet
    let (col_count, _) = read_lenenc_int(first);
    let col_count_u32 = u32::try_from(col_count).expect("col count fits u32");
    let mut idx = 1usize;

    let mut col_hasher = Sha256::new();
    col_hasher.update([proto_mode]);
    col_hasher.update(col_count_u32.to_le_bytes());
    for _ in 0..col_count_u32 {
        let col_pkt = &logical_packets[idx];
        idx += 1;
        col_hasher.update((col_pkt.len() as u32).to_le_bytes());
        col_hasher.update(col_pkt);
    }
    let col_digest: [u8; 32] = col_hasher.finalize().into();

    if !deprecate_eof {
        let eof_pkt = &logical_packets[idx];
        assert_eq!(eof_pkt[0], mysql::EOFHeader);
        assert!(eof_pkt.len() <= 5);
        idx += 1;
    }

    let mut ordered_hasher = Sha256::new();
    ordered_hasher.update([proto_mode]);
    ordered_hasher.update(col_digest);
    let mut unordered_acc = [0u64; 4];
    let mut row_count = 0u64;
    let mut warning_count = 0u16;

    while idx < logical_packets.len() {
        let pkt = &logical_packets[idx];
        idx += 1;
        if pkt[0] == mysql::ErrHeader {
            // Mid-stream ERR (0xff): discard partial ResultSet digest.
            return parse_err_packet(pkt, proto_mode);
        }
        let is_end = if !deprecate_eof {
            pkt.len() <= 5 && pkt[0] == mysql::EOFHeader
        } else {
            pkt[0] == mysql::EOFHeader
                && pkt.len() >= 7
                && pkt.len() < (mysql::MaxPayloadLen as usize)
        };
        if is_end {
            warning_count = if !deprecate_eof {
                u16::from_le_bytes([pkt[1], pkt[2]])
            } else {
                let (_aff, n1) = read_lenenc_int(&pkt[1..]);
                let (_lid, n2) = read_lenenc_int(&pkt[1 + n1..]);
                let pos = 1 + n1 + n2;
                u16::from_le_bytes([pkt[pos + 2], pkt[pos + 3]])
            };
            break;
        }
        let len_le = (pkt.len() as u32).to_le_bytes();
        ordered_hasher.update(len_le);
        ordered_hasher.update(pkt);

        let mut rh = Sha256::new();
        rh.update(len_le);
        rh.update(pkt);
        let r = rh.finalize();
        for (k, acc) in unordered_acc.iter_mut().enumerate() {
            let lane = u64::from_le_bytes(r[k * 8..(k + 1) * 8].try_into().unwrap());
            *acc = acc.wrapping_add(lane);
        }
        row_count += 1;
    }

    ordered_hasher.update(row_count.to_le_bytes());
    let ordered_digest: [u8; 32] = ordered_hasher.finalize().into();
    let mut unordered_digest = [0u8; 32];
    for (k, acc) in unordered_acc.iter().enumerate() {
        unordered_digest[k * 8..(k + 1) * 8].copy_from_slice(&acc.to_le_bytes());
    }

    WireDigest {
        proto_mode,
        result_kind: SHADOW_RESULT_KIND_RESULT_SET,
        col_digest,
        ordered_digest,
        unordered_digest,
        row_count,
        warning_count,
        ..WireDigest::default()
    }
}

fn parse_err_packet(pkt: &[u8], proto_mode: u8) -> WireDigest {
    assert_eq!(pkt[0], mysql::ErrHeader);
    let err_code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let (sql_state, msg) = if pkt.len() >= 9 && pkt[3] == b'#' {
        let mut st = [0u8; 5];
        st.copy_from_slice(&pkt[4..9]);
        (st, &pkt[9..])
    } else {
        (*b"HY000", &pkt[3..])
    };
    WireDigest {
        proto_mode,
        result_kind: SHADOW_RESULT_KIND_ERR,
        err_code,
        sql_state,
        err_msg_digest: digest_error_message(msg),
        ..WireDigest::default()
    }
}

/// Reads a single MySQL packet (4-byte header + payload) from an async duplex stream.
async fn read_one_mysql_packet(client: &mut tokio::io::DuplexStream) -> Vec<u8> {
    let mut hdr = [0u8; 4];
    client.read_exact(&mut hdr).await.expect("read header");
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut body = vec![0u8; len];
    client.read_exact(&mut body).await.expect("read body");
    body
}

/// Reads all available bytes from `client` after dropping the server half, or drains one packet.
async fn read_ok_info_message(pkt: &[u8]) -> String {
    assert_eq!(pkt[0], mysql::OKHeader, "expected OK packet, got {pkt:?}");
    let (_aff, n1) = read_lenenc_int(&pkt[1..]);
    let (_lid, n2) = read_lenenc_int(&pkt[1 + n1..]);
    let pos = 1 + n1 + n2 + 4; // status(2) + warnings(2)
    if pos >= pkt.len() {
        return String::new();
    }
    let (msg_len, n3) = read_lenenc_int(&pkt[pos..]);
    let start = pos + n3;
    String::from_utf8_lossy(&pkt[start..start + msg_len as usize]).into_owned()
}

// ---------------------------------------------------------------------------
// Minimal mock store / oracle / global vars for TiDBDriver
// ---------------------------------------------------------------------------

struct StaticGlobalVars;
impl GlobalVarAccessor for StaticGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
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

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<Box<dyn Any + Send + Sync>>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!()
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

struct MockSnapshot;
impl Getter for MockSnapshot {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl Retriever for MockSnapshot {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
}
impl BatchGetter for MockSnapshot {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Snapshot for MockSnapshot {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct MockTxn(u64);
impl Getter for MockTxn {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl Retriever for MockTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
}
impl BatchGetter for MockTxn {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Transaction for MockTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        format!("txn {}", self.0)
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        self.0
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::new(MockSnapshot)
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct MockStore(AtomicU64);
impl MockStore {
    fn new() -> Self {
        Self(AtomicU64::new(1000))
    }
}
impl tidb_sessiontxn::sctx::Oracle for MockStore {
    fn get_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        let ts = self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(ts) })
    }
    fn get_low_resolution_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        let ts = self.0.load(Ordering::SeqCst);
        Box::pin(async move { Ok(ts) })
    }
}
impl Storage for MockStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let ts = self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(Box::new(MockTxn(ts)) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(MockSnapshot)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(MockClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "shadow-exec-mock".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ts = self.0.load(Ordering::SeqCst);
        Box::pin(async move { Ok(Version { ver: ts }) })
    }
    fn name(&self) -> String {
        "shadow-exec-mock".to_owned()
    }
    fn describe(&self) -> String {
        "shadow-exec-mock".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

async fn make_test_infoschema() -> tidb_sessiontxn::sctx::InfoSchemaRef {
    let mut id_ft = new_field_type(mysql::TypeLonglong);
    id_ft.add_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let id_col = ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        state: StatePublic,
        field_type: id_ft,
        ..Default::default()
    };
    let val_col = ColumnInfo {
        id: 2,
        name: CIStr::new("val"),
        offset: 1,
        state: StatePublic,
        field_type: new_field_type(mysql::TypeVarchar),
        ..Default::default()
    };
    let tbl = TableInfo {
        id: 100,
        name: CIStr::new("t"),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(vec![Arc::new(id_col), Arc::new(val_col)]),
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(tbl)]);

    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    Arc::new(builder.build(u64::MAX).await)
}

async fn make_tidb_conn(
    capability: u32,
    shadow_cfg: Option<ShadowExecConfig>,
) -> (ClientConn, tokio::io::DuplexStream) {
    let store = Arc::new(MockStore::new());
    let gvars: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = make_test_infoschema().await;
    let driver = Arc::new(
        TiDBDriver::new(
            Arc::clone(&store) as Arc<dyn Storage>,
            Arc::clone(&store) as Arc<dyn tidb_sessiontxn::sctx::Oracle>,
            gvars,
        )
        .with_info_schema(is),
    );
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        ServerSessionManager::new_simple(),
        None,
    );
    if let Some(cfg) = shadow_cfg {
        server.set_shadow_exec_config(cfg);
    }

    let (server_io, client_io) = tokio::io::duplex(256 * 1024);
    let brc = BufferedReadConn::new(Box::new(server_io));
    let mut cc = ClientConn::with_server(42, Arc::clone(&server), brc);
    cc.set_capability(capability);
    let ctx = driver
        .open_ctx(
            42,
            capability,
            mysql::DefaultCollationID as u8,
            "test",
            None,
        )
        .await
        .expect("open_ctx");
    cc.set_ctx(Some(ctx));
    (cc, client_io)
}

#[derive(Default)]
struct RecordingHandler {
    captured: Mutex<Vec<CapturedShadow>>,
}

struct CapturedShadow {
    header: ShadowEnvelopeHeader,
    actual: WireDigest,
    sample_rows: Vec<Vec<u8>>,
    sample_truncated: bool,
    has_err: bool,
    err_msg: Option<String>,
    external_report: Option<ExternalReadReport>,
    has_plan: bool,
    raw_sql: String,
    verdict: String,
}

impl ShadowCompareHandler for RecordingHandler {
    fn on_shadow_exec(&self, input: ShadowExecInput) -> ShadowExecOutcome {
        let outcome = default_shadow_digest_verdict(&input);
        self.captured.lock().push(CapturedShadow {
            header: input.header,
            actual: input.actual,
            sample_rows: input.sample_rows,
            sample_truncated: input.sample_truncated,
            has_err: input.actual_err.is_some(),
            err_msg: input
                .actual_err_msg
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned()),
            external_report: input.external_report,
            has_plan: input.physical_plan.is_some(),
            raw_sql: input.raw_sql,
            verdict: outcome.verdict_label.clone(),
        });
        outcome
    }
}

// ---------------------------------------------------------------------------
// 1. 165-byte envelope codec & validation tests
// ---------------------------------------------------------------------------

#[test]
fn shadow_envelope_165_byte_layout_and_validation() {
    let expected = WireDigest {
        proto_mode: SHADOW_PROTO_MODE_TEXT,
        result_kind: SHADOW_RESULT_KIND_RESULT_SET,
        col_digest: [0x11; 32],
        ordered_digest: [0x22; 32],
        unordered_digest: [0x33; 32],
        row_count: 123456789,
        affected_rows: 0,
        warning_count: 2,
        err_code: 0,
        sql_state: [0; 5],
        err_msg_digest: [0; 32],
    };
    let header = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_PINNED
            | SHADOW_FLAG_TS_SOURCE_PD_INJECTED
            | SHADOW_FLAG_IN_EXPLICIT_TXN,
        read_ts: 450_000_000_000_000_000,
        external_read_ts: ExternalReadTs::Pinned(450_000_000_000_000_000),
        ts_source: ShadowTsSource::PdInjected,
        expected: expected.clone(),
        inner_cmd: mysql::ComQuery,
    };

    let sql = b"SELECT 1";
    let pkt = header.encode_packet(sql);
    assert_eq!(pkt[0], COM_SHADOW_EXEC);
    assert_eq!(pkt.len(), 1 + SHADOW_ENVELOPE_HEADER_LEN + sql.len());
    // Verify exact byte offsets from brief.md §4.2.3 (no last_insert_id field).
    let payload = &pkt[1..];
    assert_eq!(payload[0], 1); // spec_version
    assert_eq!(payload[1], header.flags);
    assert_eq!(
        u64::from_le_bytes(payload[2..10].try_into().unwrap()),
        450_000_000_000_000_000
    );
    assert_eq!(payload[10], SHADOW_RESULT_KIND_RESULT_SET);
    assert_eq!(&payload[11..43], &[0x11; 32]);
    assert_eq!(&payload[43..75], &[0x22; 32]);
    assert_eq!(&payload[75..107], &[0x33; 32]);
    assert_eq!(
        u64::from_le_bytes(payload[107..115].try_into().unwrap()),
        123456789
    );
    assert_eq!(u64::from_le_bytes(payload[115..123].try_into().unwrap()), 0);
    assert_eq!(u16::from_le_bytes(payload[123..125].try_into().unwrap()), 2);
    assert_eq!(u16::from_le_bytes(payload[125..127].try_into().unwrap()), 0);
    assert_eq!(&payload[127..132], &[0; 5]);
    assert_eq!(&payload[132..164], &[0; 32]);
    assert_eq!(payload[164], mysql::ComQuery);
    assert_eq!(&payload[165..], sql);

    let (decoded, inner_frame) = ShadowEnvelopeHeader::decode(payload).expect("decode valid");
    assert_eq!(decoded, header);
    assert_eq!(inner_frame[0], mysql::ComQuery);
    assert_eq!(&inner_frame[1..], sql);

    // UnpinnedFresh (read_ts = u64::MAX, ts_pinned = false)
    let mut unpinned = payload.to_vec();
    unpinned[1] = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    unpinned[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    let (dec_unpinned, _) = ShadowEnvelopeHeader::decode(&unpinned).expect("unpinned fresh valid");
    assert_eq!(dec_unpinned.external_read_ts, ExternalReadTs::UnpinnedFresh);
    assert_eq!(dec_unpinned.ts_source, ShadowTsSource::UnpinnedFresh);
    assert!(!dec_unpinned.ts_pinned());

    // ZeroNonKv (read_ts = 0)
    let mut zero_ts = payload.to_vec();
    zero_ts[1] = SHADOW_FLAG_TS_PINNED;
    zero_ts[2..10].copy_from_slice(&0u64.to_le_bytes());
    let (dec_zero, _) = ShadowEnvelopeHeader::decode(&zero_ts).expect("zero_ts valid");
    assert_eq!(dec_zero.external_read_ts, ExternalReadTs::ZeroNonKv);

    // Rejections — EVERY invalid header must map cleanly to mysql::ErrMalformPacket:
    let assert_malformed = |bytes: &[u8], label: &str| {
        let err = ShadowEnvelopeHeader::decode(bytes)
            .expect_err(&format!("expected ErrMalformPacket for {label}"));
        assert_eq!(
            err.error(),
            mysql::ErrMalformPacket.error(),
            "{label} must return mysql::ErrMalformPacket, got {err}"
        );
    };
    // 1) Truncated payload (< 165 bytes)
    assert_malformed(&payload[..164], "truncated payload");
    // 2) Bad spec_version
    let mut bad = payload.to_vec();
    bad[0] = 2;
    assert_malformed(&bad, "bad spec_version");
    // 3) Unknown flag bit
    let mut bad = payload.to_vec();
    bad[1] |= 0x10;
    assert_malformed(&bad, "unknown flag bit");
    // 4) Contradictory ts_source flags
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_PD_INJECTED | SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    assert_malformed(&bad, "pd_injected | unpinned_fresh");
    // 5) unpinned_fresh + ts_pinned (both pinned ts and u64::MAX)
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH | SHADOW_FLAG_TS_PINNED;
    assert_malformed(&bad, "unpinned_fresh | ts_pinned (pinned ts)");
    bad[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_malformed(&bad, "unpinned_fresh | ts_pinned (u64::MAX)");
    // 6) Reserved invalid read_ts in [i64::MAX .. u64::MAX)
    let mut bad = payload.to_vec();
    bad[2..10].copy_from_slice(&(i64::MAX as u64).to_le_bytes());
    assert_malformed(&bad, "reserved read_ts == i64::MAX");
    // 7) ts_pinned=true with read_ts=u64::MAX
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_PINNED;
    bad[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_malformed(&bad, "ts_pinned && u64::MAX");
    // 8) Bad result_kind
    let mut bad = payload.to_vec();
    bad[10] = 4;
    assert_malformed(&bad, "bad result_kind");
    // 9) Disallowed inner_cmd (COM_STMT_PREPARE 0x16)
    let mut bad = payload.to_vec();
    bad[164] = mysql::ComStmtPrepare;
    assert_malformed(&bad, "disallowed inner_cmd");
    // 10) unpinned_fresh with read_ts != u64::MAX
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    bad[2..10].copy_from_slice(&0u64.to_le_bytes());
    assert_malformed(&bad, "unpinned_fresh with read_ts=0");
    // 11) pd_injected with read_ts == u64::MAX or read_ts == 0 (must be Pinned(_))
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_PD_INJECTED;
    bad[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_malformed(&bad, "pd_injected with u64::MAX");
    bad[2..10].copy_from_slice(&0u64.to_le_bytes());
    assert_malformed(&bad, "pd_injected with read_ts=0");
    // 12) ts_pinned=false with non-zero < i64::MAX read_ts
    let mut bad = payload.to_vec();
    bad[1] = 0;
    bad[2..10].copy_from_slice(&12345u64.to_le_bytes());
    assert_malformed(&bad, "ts_pinned=false with positive ts");

    // max_allowed_packet exclusion boundary
    assert_eq!(
        max_shadow_inner_frame_len(64 * 1024 * 1024),
        (mysql::MaxPayloadLen as u64) - 165
    );
    assert_eq!(max_shadow_inner_frame_len(1024), 1024 - 165);
    assert_eq!(max_shadow_inner_frame_len(100), 0);
}

// ---------------------------------------------------------------------------
// 2. DigestPacketSink unit & >16 MiB multi-packet wire parity tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn digest_sink_matches_raw_wire_on_multipacket_row_duplicates_and_midstream_err() {
    // (a) Duplicate rows must NOT cancel out (4-lane wrapping add, never XOR), and row order
    //     permutations preserve unordered_digest while changing ordered_digest.
    let col0 =
        b"\x03def\x04test\x01t\x01t\x01a\x01a\x0c\x3f\x00\x0b\x00\x00\x00\x03\x00\x00\x00\x00\x00";
    let row_a = b"\x011";
    let row_b = b"\x012";

    let mut s1 = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    s1.begin_result_set(1);
    s1.push_column(col0);
    s1.push_row(row_a);
    s1.push_row(row_a);
    s1.finish_result_set(0);
    let d_dup = s1.finalize();
    assert_eq!(d_dup.digest.row_count, 2);
    assert_ne!(
        d_dup.digest.unordered_digest, [0u8; 32],
        "duplicate rows must accumulate (2*r), never XOR-cancel to zero"
    );

    let mut s_ab = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    s_ab.begin_result_set(1);
    s_ab.push_column(col0);
    s_ab.push_row(row_a);
    s_ab.push_row(row_b);
    s_ab.finish_result_set(0);
    let d_ab = s_ab.finalize();

    let mut s_ba = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    s_ba.begin_result_set(1);
    s_ba.push_column(col0);
    s_ba.push_row(row_b);
    s_ba.push_row(row_a);
    s_ba.finish_result_set(0);
    let d_ba = s_ba.finalize();

    assert_eq!(d_ab.digest.col_digest, d_ba.digest.col_digest);
    assert_eq!(d_ab.digest.unordered_digest, d_ba.digest.unordered_digest);
    assert_ne!(d_ab.digest.ordered_digest, d_ba.digest.ordered_digest);

    // (b) > 16 MiB (MaxPayloadLen + 128) single logical row: PacketIO splits into 2 physical
    //     packets (0xffffff + 128); raw_wire_stream_digest reassembles and MUST match
    //     DigestPacketSink bit-for-bit.
    let big_row_len = (mysql::MaxPayloadLen as usize) + 128;
    let mut big_row = vec![0x41u8; big_row_len];
    big_row[0] = 0x00; // avoid 0xfe ambiguity

    let mut sink_big = DigestPacketSink::new(SHADOW_PROTO_MODE_BINARY);
    sink_big.begin_result_set(1);
    sink_big.push_column(col0);
    sink_big.push_row(&big_row);
    sink_big.finish_result_set(1);
    let out_big = sink_big.finalize();
    assert_eq!(out_big.sample_rows.len(), 1);
    assert_eq!(out_big.sample_rows[0].len(), SHADOW_MAX_SAMPLE_BYTES);
    assert!(out_big.sample_truncated);

    // Write the exact same ResultSet through real PacketIO (triggers 0xffffff physical split)
    // and feed raw bytes to raw_wire_stream_digest for BOTH ClientDeprecateEOF=true & false.
    for deprecate_eof in [false, true] {
        let (server_io, mut client_io) = tokio::io::duplex(32 * 1024 * 1024);
        let big_row_copy = big_row.clone();
        let writer_task = tokio::spawn(async move {
            let mut pkt_io = PacketIO::new_for_test(tokio::io::BufWriter::new(Box::new(server_io)));
            let mut p = vec![0, 0, 0, 0, 1]; // 1 column
            pkt_io.write_packet(&mut p).await.unwrap();
            let mut c = Vec::with_capacity(4 + col0.len());
            c.extend_from_slice(&[0; 4]);
            c.extend_from_slice(col0);
            pkt_io.write_packet(&mut c).await.unwrap();
            if !deprecate_eof {
                let mut eof = vec![0, 0, 0, 0, mysql::EOFHeader, 0, 0, 2, 0];
                pkt_io.write_packet(&mut eof).await.unwrap();
            }
            let mut r = Vec::with_capacity(4 + big_row_copy.len());
            r.extend_from_slice(&[0; 4]);
            r.extend_from_slice(&big_row_copy);
            pkt_io.write_packet(&mut r).await.unwrap();
            if !deprecate_eof {
                let mut eof = vec![0, 0, 0, 0, mysql::EOFHeader, 1, 0, 2, 0]; // warning_count = 1
                pkt_io.write_packet(&mut eof).await.unwrap();
            } else {
                let mut ok_eof = vec![0, 0, 0, 0, mysql::EOFHeader, 0, 0, 2, 0, 1, 0]; // warning_count = 1
                pkt_io.write_packet(&mut ok_eof).await.unwrap();
            }
            pkt_io.flush().await.unwrap();
        });
        let mut wire_bytes = Vec::new();
        client_io.read_to_end(&mut wire_bytes).await.unwrap();
        writer_task.await.unwrap();

        let wire_digest =
            raw_wire_stream_digest(&wire_bytes, SHADOW_PROTO_MODE_BINARY, deprecate_eof);
        assert_eq!(
            wire_digest, out_big.digest,
            "multi-packet >16MiB row digest mismatch (deprecate_eof={deprecate_eof})"
        );
    }

    // (c) Mid-stream ResultSet -> ERR (0xff) discards partial ResultSet digest.
    let mut s_mid = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    s_mid.begin_result_set(1);
    s_mid.push_column(col0);
    s_mid.push_row(row_a);
    s_mid.record_error(
        9006,
        *b"HY000",
        b"GC life time is shorter than transaction duration",
    );
    let out_mid = s_mid.finalize();
    assert_eq!(out_mid.digest.result_kind, SHADOW_RESULT_KIND_ERR);
    assert_eq!(out_mid.digest.err_code, 9006);
    assert_eq!(out_mid.digest.sql_state, *b"HY000");
    assert_eq!(
        out_mid.digest.err_msg_digest,
        digest_error_message(b"GC life time is shorter than transaction duration")
    );
    assert_eq!(out_mid.digest.row_count, 0);
    assert_eq!(out_mid.digest.col_digest, [0u8; 32]);
    assert!(out_mid.sample_rows.is_empty());

    // (d) Sample row count cap (<= 5 rows).
    let mut s_cap = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    s_cap.begin_result_set(1);
    s_cap.push_column(col0);
    for i in 0..10u8 {
        s_cap.push_row(&[1, b'0' + i]);
    }
    s_cap.finish_result_set(0);
    let out_cap = s_cap.finalize();
    assert_eq!(out_cap.digest.row_count, 10);
    assert_eq!(out_cap.sample_rows.len(), SHADOW_MAX_SAMPLE_ROWS);
    assert!(out_cap.sample_truncated);
}

// ---------------------------------------------------------------------------
// 3. Opt-in default-off gate & max_allowed_packet enforcement
// ---------------------------------------------------------------------------

#[tokio::test]
async fn shadow_exec_is_disabled_by_default_and_enforces_max_allowed_packet() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    // Default config: shadow_exec_enabled == false.
    let (mut cc_off, _client_off) = make_tidb_conn(cap, None).await;
    let hdr = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: 0,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: WireDigest::default(),
        inner_cmd: mysql::ComQuery,
    };
    let pkt = hdr.encode_packet(b"SELECT 1");
    let err = cc_off
        .dispatch(&pkt)
        .await
        .expect_err("COM_SHADOW_EXEC must be rejected when disabled");
    assert_eq!(err.code(), errno::ErrUnknown as isize);
    assert!(err.to_string().contains("command 248 not supported now"));

    // Enabled config: enforce max_allowed_packet (1153).
    let (mut cc_on, _client_on) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    cc_on
        .get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .max_allowed_packet = 200;
    let big_sql = vec![b'a'; 100]; // 1 + 165 + 100 = 266 > 200
    let big_pkt = hdr.encode_packet(&big_sql);
    let err = cc_on
        .dispatch(&big_pkt)
        .await
        .expect_err("packet exceeding max_allowed_packet must fail with 1153");
    assert_eq!(err.code(), errno::ErrNetPacketTooLarge as isize);
}

// ---------------------------------------------------------------------------
// 4. End-to-end ClientConn COM_QUERY & COM_STMT_EXECUTE wire parity tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn shadow_exec_text_and_binary_match_raw_wire_for_both_deprecate_eof_modes() {
    for deprecate_eof in [false, true] {
        let cap = if deprecate_eof {
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF
        } else {
            mysql::ClientProtocol41
        };

        // --- Part A: Text COM_QUERY wire parity ---
        let sql = "SELECT 1 AS a, 'hello' AS b, NULL AS c, 3.5 AS d";

        // 1) Execute normally on connection 1 and hash the real wire bytes.
        let (mut cc_norm, mut client_norm) = make_tidb_conn(cap, None).await;
        let mut query_pkt = vec![mysql::ComQuery];
        query_pkt.extend_from_slice(sql.as_bytes());
        cc_norm.dispatch(&query_pkt).await.expect("normal query");
        drop(cc_norm);
        let mut norm_wire = Vec::new();
        client_norm.read_to_end(&mut norm_wire).await.unwrap();
        let expected_text =
            raw_wire_stream_digest(&norm_wire, SHADOW_PROTO_MODE_TEXT, deprecate_eof);
        assert_eq!(expected_text.result_kind, SHADOW_RESULT_KIND_RESULT_SET);
        assert_eq!(expected_text.row_count, 1);

        // 2) Execute via COM_SHADOW_EXEC on connection 2 and verify bit-exact digest + single OK packet.
        let handler = Arc::new(RecordingHandler::default());
        let (mut cc_sh, mut client_sh) = make_tidb_conn(
            cap,
            Some(ShadowExecConfig {
                enabled: true,
                schema_wait_timeout: Duration::ZERO,
            }),
        )
        .await;
        cc_sh.set_shadow_compare_handler(Some(
            Arc::clone(&handler) as Arc<dyn ShadowCompareHandler>
        ));

        let hdr = ShadowEnvelopeHeader {
            spec_version: SHADOW_ENVELOPE_VERSION,
            flags: SHADOW_FLAG_TS_PINNED,
            read_ts: 0,
            external_read_ts: ExternalReadTs::ZeroNonKv,
            ts_source: ShadowTsSource::LastQueryInfo,
            expected: expected_text.clone(),
            inner_cmd: mysql::ComQuery,
        };
        let shadow_pkt = hdr.encode_packet(sql.as_bytes());
        cc_sh
            .dispatch(&shadow_pkt)
            .await
            .expect("shadow text query");

        let ok_pkt = read_one_mysql_packet(&mut client_sh).await;
        let ok_msg = read_ok_info_message(&ok_pkt).await;
        assert_eq!(ok_msg, "shadow:match", "deprecate_eof={deprecate_eof}");

        {
            let recs = handler.captured.lock();
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].header, hdr);
            assert_eq!(recs[0].actual, expected_text);
            assert_eq!(recs[0].sample_rows.len(), 1);
            assert!(!recs[0].sample_truncated);
            assert_eq!(recs[0].verdict, "match");
            assert!(
                recs[0].has_plan,
                "text COM_QUERY must capture PhysicalPlanRef"
            );
            assert_eq!(recs[0].raw_sql, sql);
            let rep = recs[0].external_report.expect("external report present");
            assert_eq!(rep.mode, ExternalReadTs::ZeroNonKv);
            assert_eq!(rep.read_ts_source, Some(ReadTsSource::External(0)));
            assert_eq!(rep.classification, ExternalReadClassification::Normal);
        }

        // Cleanup invariant: ExternalReadConfig is cleared and next normal COM_QUERY writes to wire.
        assert!(
            cc_sh
                .get_ctx()
                .unwrap()
                .as_tidb_session()
                .unwrap()
                .external_read_config()
                .is_none()
        );
        cc_sh
            .dispatch(&query_pkt)
            .await
            .expect("post-shadow normal query");
        drop(cc_sh);
        let mut post_wire = Vec::new();
        client_sh.read_to_end(&mut post_wire).await.unwrap();
        let post_digest = raw_wire_stream_digest(&post_wire, SHADOW_PROTO_MODE_TEXT, deprecate_eof);
        assert_eq!(post_digest, expected_text);

        // --- Part B: Binary COM_STMT_EXECUTE wire parity + PhysicalPlanRef preservation ---
        let prep_sql = "SELECT ? + 10 AS x, ? AS y";
        let mut prep_pkt = vec![mysql::ComStmtPrepare];
        prep_pkt.extend_from_slice(prep_sql.as_bytes());

        // Build COM_STMT_EXECUTE payload for stmt_id=1 with 2 params: (32i64, "ok")
        let build_exec_payload = |stmt_id: u32| -> Vec<u8> {
            let mut p = Vec::new();
            p.extend_from_slice(&stmt_id.to_le_bytes());
            p.push(0); // flags = 0 (no cursor)
            p.extend_from_slice(&1u32.to_le_bytes()); // iteration_count = 1
            p.push(0x00); // null bitmap (2 params, neither NULL)
            p.push(0x01); // new_params_bound_flag = 1
            // param 0: MYSQL_TYPE_LONGLONG (0x08), signed (0x00)
            p.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
            // param 1: MYSQL_TYPE_VAR_STRING (0xfd), unsigned=0
            p.extend_from_slice(&[mysql::TypeVarString, 0x00]);
            // values:
            p.extend_from_slice(&32i64.to_le_bytes());
            p.push(2); // lenenc string "ok"
            p.extend_from_slice(b"ok");
            p
        };

        // 1) Normal PREPARE + EXECUTE on connection 1.
        let (mut cc_bin_norm, mut client_bin_norm) = make_tidb_conn(cap, None).await;
        cc_bin_norm.dispatch(&prep_pkt).await.expect("prepare norm");
        // Drain prepare response packets before executing.
        let mut exec_wire_pkt = vec![mysql::ComStmtExecute];
        exec_wire_pkt.extend_from_slice(&build_exec_payload(1));
        // Read prepare OK, num_params (+ EOF), num_cols (+ EOF) before executing.
        let prep_ok = read_one_mysql_packet(&mut client_bin_norm).await;
        let prep_cols = u16::from_le_bytes([prep_ok[5], prep_ok[6]]) as usize;
        let prep_params = u16::from_le_bytes([prep_ok[7], prep_ok[8]]) as usize;
        for _ in 0..prep_params {
            let _ = read_one_mysql_packet(&mut client_bin_norm).await;
        }
        if prep_params > 0 && !deprecate_eof {
            let _ = read_one_mysql_packet(&mut client_bin_norm).await;
        }
        for _ in 0..prep_cols {
            let _ = read_one_mysql_packet(&mut client_bin_norm).await;
        }
        if prep_cols > 0 && !deprecate_eof {
            let _ = read_one_mysql_packet(&mut client_bin_norm).await;
        }
        cc_bin_norm
            .dispatch(&exec_wire_pkt)
            .await
            .expect("exec norm");
        drop(cc_bin_norm);
        let mut bin_wire = Vec::new();
        client_bin_norm.read_to_end(&mut bin_wire).await.unwrap();
        let expected_bin =
            raw_wire_stream_digest(&bin_wire, SHADOW_PROTO_MODE_BINARY, deprecate_eof);
        assert_eq!(expected_bin.result_kind, SHADOW_RESULT_KIND_RESULT_SET);
        assert_eq!(expected_bin.row_count, 1);

        // 2) PREPARE + COM_SHADOW_EXEC wrapping COM_STMT_EXECUTE on connection 2.
        let bin_handler = Arc::new(RecordingHandler::default());
        let (mut cc_bin_sh, mut client_bin_sh) = make_tidb_conn(
            cap,
            Some(ShadowExecConfig {
                enabled: true,
                schema_wait_timeout: Duration::ZERO,
            }),
        )
        .await;
        cc_bin_sh.set_shadow_compare_handler(Some(
            Arc::clone(&bin_handler) as Arc<dyn ShadowCompareHandler>
        ));
        cc_bin_sh.dispatch(&prep_pkt).await.expect("prepare shadow");
        let prep_ok = read_one_mysql_packet(&mut client_bin_sh).await;
        let prep_cols = u16::from_le_bytes([prep_ok[5], prep_ok[6]]) as usize;
        let prep_params = u16::from_le_bytes([prep_ok[7], prep_ok[8]]) as usize;
        for _ in 0..prep_params {
            let _ = read_one_mysql_packet(&mut client_bin_sh).await;
        }
        if prep_params > 0 && !deprecate_eof {
            let _ = read_one_mysql_packet(&mut client_bin_sh).await;
        }
        for _ in 0..prep_cols {
            let _ = read_one_mysql_packet(&mut client_bin_sh).await;
        }
        if prep_cols > 0 && !deprecate_eof {
            let _ = read_one_mysql_packet(&mut client_bin_sh).await;
        }

        let bin_hdr = ShadowEnvelopeHeader {
            spec_version: SHADOW_ENVELOPE_VERSION,
            flags: SHADOW_FLAG_TS_PINNED,
            read_ts: 0,
            external_read_ts: ExternalReadTs::ZeroNonKv,
            ts_source: ShadowTsSource::LastQueryInfo,
            expected: expected_bin.clone(),
            inner_cmd: mysql::ComStmtExecute,
        };
        let bin_shadow_pkt = bin_hdr.encode_packet(&build_exec_payload(1));
        cc_bin_sh
            .dispatch(&bin_shadow_pkt)
            .await
            .expect("shadow binary execute");

        let ok_pkt = read_one_mysql_packet(&mut client_bin_sh).await;
        let ok_msg = read_ok_info_message(&ok_pkt).await;
        assert_eq!(
            ok_msg, "shadow:match",
            "binary deprecate_eof={deprecate_eof}"
        );

        let recs = bin_handler.captured.lock();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].actual, expected_bin);
        assert!(
            recs[0].has_plan,
            "binary COM_STMT_EXECUTE must preserve PhysicalPlanRef despite sctx.current_plan=None"
        );
        assert_eq!(recs[0].raw_sql, prep_sql);
    }
}

// ---------------------------------------------------------------------------
// 5. Inner SQL error capture, both_error vs mismatch_err_msg, and cursor/multi-stmt guard
// ---------------------------------------------------------------------------

#[tokio::test]
async fn shadow_exec_captures_inner_errors_and_guards_multistmt_and_cursor() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF | mysql::ClientMultiStatements;
    let handler = Arc::new(RecordingHandler::default());
    let (mut cc, mut client) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    cc.set_shadow_compare_handler(Some(Arc::clone(&handler) as Arc<dyn ShadowCompareHandler>));

    // (a) Inner SQL error: Table 'test.missing_tbl' doesn't exist (1146 / 42S02).
    let missing_sql = b"SELECT * FROM test.missing_tbl";
    let expected_msg = b"Table 'test.missing_tbl' doesn't exist";
    let hdr_both_err = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_PINNED,
        read_ts: 450_000_000_000_000_000,
        external_read_ts: ExternalReadTs::Pinned(450_000_000_000_000_000),
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_ERR,
            err_code: 1146,
            sql_state: *b"42S02",
            err_msg_digest: digest_error_message(expected_msg),
            ..WireDigest::default()
        },
        inner_cmd: mysql::ComQuery,
    };
    cc.dispatch(&hdr_both_err.encode_packet(missing_sql))
        .await
        .expect("inner SQL error still returns compact OK");
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:both_error");

    // (b) Same code + SQLSTATE but different error message -> mismatch_err_msg (NOT both_error).
    let mut hdr_diff_msg = hdr_both_err.clone();
    hdr_diff_msg.expected.err_msg_digest = digest_error_message(b"different error text");
    cc.dispatch(&hdr_diff_msg.encode_packet(missing_sql))
        .await
        .expect("diff err msg returns compact OK");
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(
        read_ok_info_message(&ok_pkt).await,
        "shadow:mismatch_err_msg"
    );

    // (c) Multi-statement inside COM_SHADOW_EXEC is rejected into ERR digest without executing stmt 2.
    let hdr_multi = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: 0,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_RESULT_SET,
            ..WireDigest::default()
        },
        inner_cmd: mysql::ComQuery,
    };
    cc.dispatch(&hdr_multi.encode_packet(b"SELECT 1; SELECT 2"))
        .await
        .expect("multi-statement handled inside shadow envelope");
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:unsupported");
    {
        let recs = handler.captured.lock();
        let last = recs.last().unwrap();
        assert!(last.has_err);
        assert_eq!(last.actual.result_kind, SHADOW_RESULT_KIND_ERR);
    }

    // (d) CursorTypeReadOnly inside COM_SHADOW_EXEC is rejected without opening a cursor.
    let mut prep_pkt = vec![mysql::ComStmtPrepare];
    prep_pkt.extend_from_slice(b"SELECT 1");
    cc.dispatch(&prep_pkt).await.expect("prepare");
    let _ = read_one_mysql_packet(&mut client).await; // prepare OK
    let _ = read_one_mysql_packet(&mut client).await; // 1 col def

    let mut cursor_exec = Vec::new();
    cursor_exec.extend_from_slice(&1u32.to_le_bytes());
    cursor_exec.push(mysql::CursorTypeReadOnly as u8);
    cursor_exec.extend_from_slice(&1u32.to_le_bytes());

    let hdr_cursor = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: 0,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_BINARY,
            result_kind: SHADOW_RESULT_KIND_RESULT_SET,
            ..WireDigest::default()
        },
        inner_cmd: mysql::ComStmtExecute,
    };
    cc.dispatch(&hdr_cursor.encode_packet(&cursor_exec))
        .await
        .expect("cursor rejected inside shadow envelope");
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:unsupported");
}

// ---------------------------------------------------------------------------
// 6. Mid-stream ResultSet -> ERR (0xff) through real ClientConn::write_result_set
// ---------------------------------------------------------------------------

struct MidStreamErrorResultSet {
    cols: Vec<Info>,
    step: usize,
    closed: bool,
}

#[async_trait]
impl ResultSet for MidStreamErrorResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let mut ft = new_field_type(mysql::TypeLonglong);
        ft.set_flen(20);
        Ok(tidb_chunk::chunk::new_chunk_with_capacity(&[ft], 4))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        self.step += 1;
        if self.step == 1 {
            req.append_int64(0, 7);
            Ok(())
        } else {
            Err(tidb_base::terror::ClassTiKV.synthesize(
                errno::ErrGCTooEarly,
                "GC life time is shorter than transaction duration",
            ))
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
        Ok(vec![new_field_type(mysql::TypeLonglong)])
    }
}

#[tokio::test]
async fn client_conn_write_result_set_midstream_err_transitions_digest_sink_to_err() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut cc, mut client) = make_tidb_conn(cap, None).await;
    cc.set_shadow_sink(Some(DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT)));

    let mut rs = MidStreamErrorResultSet {
        cols: vec![Info {
            schema: "test".to_owned(),
            table: "t".to_owned(),
            org_table: "t".to_owned(),
            name: "id".to_owned(),
            raw_name: None,
            org_name: "id".to_owned(),
            column_length: 20,
            charset: 63,
            flag: 0,
            decimal: 0,
            tp: mysql::TypeLonglong,
            default_value: None,
        }],
        step: 0,
        closed: false,
    };

    let (retryable, res) = cc.write_result_set(&mut rs, false, 0, 0, None).await;
    assert!(!retryable, "second chunk error is not retryable");
    let err = res.expect_err("second chunk must fail with 9006");
    assert_eq!(err.code(), errno::ErrGCTooEarly as isize);

    // Feed error through ClientConn::write_error (matching mid-stream ERR) into active shadow_sink.
    cc.write_error(&err, None)
        .await
        .expect("write_error into sink");
    let out = cc.take_shadow_sink().unwrap().finalize();
    assert_eq!(out.digest.result_kind, SHADOW_RESULT_KIND_ERR);
    assert_eq!(out.digest.err_code, errno::ErrGCTooEarly);
    assert_eq!(out.digest.row_count, 0);
    assert_eq!(out.digest.col_digest, [0u8; 32]);

    // Verify ZERO bytes leaked onto the underlying network stream.
    drop(cc);
    let mut leaked = Vec::new();
    client.read_to_end(&mut leaked).await.unwrap();
    assert!(leaked.is_empty(), "DigestPacketSink must leak 0 wire bytes");
}

// ---------------------------------------------------------------------------
// 7. Standalone OK packet digest ignores last_insert_id
// ---------------------------------------------------------------------------

#[tokio::test]
async fn shadow_ok_digest_ignores_last_insert_id() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut cc, mut client) = make_tidb_conn(cap, None).await;
    cc.get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .stmt_ctx_mut()
        .set_affected_rows(3);
    cc.get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .stmt_ctx_mut()
        .set_last_insert_id(999_999);

    cc.set_shadow_sink(Some(DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT)));
    cc.write_ok(None).await.expect("write_ok into sink");
    let out = cc.take_shadow_sink().unwrap().finalize();
    assert_eq!(out.digest.result_kind, SHADOW_RESULT_KIND_OK);
    assert_eq!(out.digest.affected_rows, 3);
    assert_eq!(out.digest.warning_count, 0);

    // Compare against real wire OK packet decoded by raw_wire_stream_digest (also ignores last_insert_id).
    cc.write_ok(None).await.expect("write_ok onto wire");
    drop(cc);
    let mut wire = Vec::new();
    client.read_to_end(&mut wire).await.unwrap();
    let wire_digest = raw_wire_stream_digest(&wire, SHADOW_PROTO_MODE_TEXT, true);
    assert_eq!(out.digest, wire_digest);
}

#[tokio::test]
async fn shadow_exec_zero_ts_kv_plan_classifies_mismatch_plan_kv_under_zero_ts() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let handler = Arc::new(RecordingHandler::default());
    let (mut cc, mut client) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    cc.set_shadow_compare_handler(Some(Arc::clone(&handler) as Arc<dyn ShadowCompareHandler>));

    // ZeroNonKv (read_ts=0) on a KV PointGet query `SELECT val FROM test.t WHERE id = 1`:
    // B2 refuses to send ts=0 to TiKV, falls back to local snapshot, and records
    // ExternalReadClassification::MismatchPlanKvUnderZeroTs!
    let hdr = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_PINNED,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_RESULT_SET,
            ..WireDigest::default()
        },
        inner_cmd: mysql::ComQuery,
    };
    cc.dispatch(&hdr.encode_packet(b"SELECT val FROM test.t WHERE id = 1"))
        .await
        .expect("zero_ts KV query handled cleanly");
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(
        read_ok_info_message(&ok_pkt).await,
        "shadow:mismatch_plan_kv_under_zero_ts"
    );

    let recs = handler.captured.lock();
    assert_eq!(recs.len(), 1);
    assert_eq!(
        recs[0].external_report.unwrap().classification,
        ExternalReadClassification::MismatchPlanKvUnderZeroTs
    );
    assert!(recs[0].has_plan);
}

#[tokio::test]
async fn shadow_exec_zero_row_and_warning_result_sets_match_raw_wire() {
    for deprecate_eof in [false, true] {
        let cap = if deprecate_eof {
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF
        } else {
            mysql::ClientProtocol41
        };

        for sql in [
            "SELECT id, val FROM test.t WHERE 1 = 0",
            "SELECT CAST('abc' AS SIGNED) AS v",
        ] {
            let (mut cc_norm, mut client_norm) = make_tidb_conn(cap, None).await;
            let mut q = vec![mysql::ComQuery];
            q.extend_from_slice(sql.as_bytes());
            cc_norm.dispatch(&q).await.expect("normal query");
            drop(cc_norm);
            let mut norm_wire = Vec::new();
            client_norm.read_to_end(&mut norm_wire).await.unwrap();
            let expected =
                raw_wire_stream_digest(&norm_wire, SHADOW_PROTO_MODE_TEXT, deprecate_eof);
            assert_eq!(expected.result_kind, SHADOW_RESULT_KIND_RESULT_SET);

            let handler = Arc::new(RecordingHandler::default());
            let (mut cc_sh, mut client_sh) = make_tidb_conn(
                cap,
                Some(ShadowExecConfig {
                    enabled: true,
                    schema_wait_timeout: Duration::ZERO,
                }),
            )
            .await;
            cc_sh.set_shadow_compare_handler(Some(
                Arc::clone(&handler) as Arc<dyn ShadowCompareHandler>
            ));

            let hdr = ShadowEnvelopeHeader {
                spec_version: SHADOW_ENVELOPE_VERSION,
                flags: SHADOW_FLAG_TS_PINNED,
                read_ts: 0,
                external_read_ts: ExternalReadTs::ZeroNonKv,
                ts_source: ShadowTsSource::LastQueryInfo,
                expected: expected.clone(),
                inner_cmd: mysql::ComQuery,
            };
            cc_sh
                .dispatch(&hdr.encode_packet(sql.as_bytes()))
                .await
                .expect("shadow query");
            let ok_pkt = read_one_mysql_packet(&mut client_sh).await;
            assert_eq!(
                read_ok_info_message(&ok_pkt).await,
                "shadow:match",
                "sql={sql} deprecate_eof={deprecate_eof}"
            );
            let recs = handler.captured.lock();
            assert_eq!(recs[0].actual, expected);
            if sql.contains("1 = 0") {
                assert_eq!(recs[0].actual.row_count, 0);
                assert_eq!(recs[0].actual.unordered_digest, [0u8; 32]);
            } else {
                assert!(recs[0].actual.warning_count >= 1);
            }
        }
    }
}

#[tokio::test]
async fn shadow_exec_full_run_loop_preserves_packet_sequence_and_subsequent_queries() {
    use tokio::io::AsyncWriteExt;

    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let sql = "SELECT 42 AS answer";

    // Compute expected digest from normal execution.
    let (mut cc_norm, mut client_norm) = make_tidb_conn(cap, None).await;
    let mut q = vec![mysql::ComQuery];
    q.extend_from_slice(sql.as_bytes());
    cc_norm.dispatch(&q).await.unwrap();
    drop(cc_norm);
    let mut norm_wire = Vec::new();
    client_norm.read_to_end(&mut norm_wire).await.unwrap();
    let expected = raw_wire_stream_digest(&norm_wire, SHADOW_PROTO_MODE_TEXT, true);

    // Run real ClientConn::run() loop over duplex stream.
    let (mut cc, mut client) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    let srv_task = tokio::spawn(async move {
        cc.run().await;
    });

    let write_frame = |body: &[u8]| -> Vec<u8> {
        let len = body.len();
        let mut frame = Vec::with_capacity(4 + len);
        frame.push((len & 0xff) as u8);
        frame.push(((len >> 8) & 0xff) as u8);
        frame.push(((len >> 16) & 0xff) as u8);
        frame.push(0); // seq = 0 for new command
        frame.extend_from_slice(body);
        frame
    };

    // 1) Send COM_SHADOW_EXEC over real MySQL wire framing.
    let hdr = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_PINNED,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: expected.clone(),
        inner_cmd: mysql::ComQuery,
    };
    let shadow_body = hdr.encode_packet(sql.as_bytes());
    client.write_all(&write_frame(&shadow_body)).await.unwrap();
    client.flush().await.unwrap();

    let mut resp_hdr = [0u8; 4];
    client.read_exact(&mut resp_hdr).await.unwrap();
    assert_eq!(
        resp_hdr[3], 1,
        "COM_SHADOW_EXEC compact OK must carry seq=1"
    );
    let resp_len = usize::from(resp_hdr[0])
        | (usize::from(resp_hdr[1]) << 8)
        | (usize::from(resp_hdr[2]) << 16);
    let mut resp_body = vec![0u8; resp_len];
    client.read_exact(&mut resp_body).await.unwrap();
    assert_eq!(read_ok_info_message(&resp_body).await, "shadow:match");

    // 2) Send normal COM_QUERY immediately afterwards on the same connection.
    client.write_all(&write_frame(&q)).await.unwrap();
    // 3) Send COM_QUIT to cleanly terminate run().
    client
        .write_all(&write_frame(&[mysql::ComQuit]))
        .await
        .unwrap();
    client.flush().await.unwrap();

    let mut tail_wire = Vec::new();
    client.read_to_end(&mut tail_wire).await.unwrap();
    srv_task.await.unwrap();

    // Verify sequence reset (first response packet of subsequent COM_QUERY has seq=1) and bit-exact ResultSet.
    assert_eq!(tail_wire[3], 1);
    let post_digest = raw_wire_stream_digest(&tail_wire, SHADOW_PROTO_MODE_TEXT, true);
    assert_eq!(post_digest, expected);
}

// ---------------------------------------------------------------------------
// 8. Round 2 tests: B3 (ZeroNonKv flags=0 + M1 blocked), S1 (non-read gate),
//    B2 (mid-await drop cleanup + fatal error propagation), retry sink.reset(),
//    and panic recovery in ClientConn::run()
// ---------------------------------------------------------------------------

#[tokio::test]
async fn shadow_exec_zero_non_kv_flags_zero_is_deterministic_and_blocked_is_unsupported() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let sql = "SELECT 1 AS a";

    // Obtain exact wire digest of SELECT 1 AS a.
    let (mut cc_norm, mut client_norm) = make_tidb_conn(cap, None).await;
    let mut q = vec![mysql::ComQuery];
    q.extend_from_slice(sql.as_bytes());
    cc_norm.dispatch(&q).await.unwrap();
    drop(cc_norm);
    let mut norm_wire = Vec::new();
    client_norm.read_to_end(&mut norm_wire).await.unwrap();
    let expected_match = raw_wire_stream_digest(&norm_wire, SHADOW_PROTO_MODE_TEXT, true);

    let (mut cc, mut client) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;

    // 1) ZeroNonKv (read_ts = 0) with flags = 0 (ts_pinned bit = 0) MUST return "match" (NOT "match_unpinned").
    let hdr_zero_match = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: 0,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: expected_match.clone(),
        inner_cmd: mysql::ComQuery,
    };
    cc.dispatch(&hdr_zero_match.encode_packet(sql.as_bytes()))
        .await
        .unwrap();
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:match");

    // 2) ZeroNonKv (read_ts = 0) with flags = 0 and wrong row digest MUST return "mismatch_rows"
    //    (NOT "mismatch_unpinned_maxts").
    let mut expected_wrong_row = expected_match.clone();
    expected_wrong_row.unordered_digest[0] ^= 0xff;
    let hdr_zero_wrong = ShadowEnvelopeHeader {
        expected: expected_wrong_row,
        ..hdr_zero_match.clone()
    };
    cc.dispatch(&hdr_zero_wrong.encode_packet(sql.as_bytes()))
        .await
        .unwrap();
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:mismatch_rows");

    // 3) Blocked 1235 error in default_shadow_digest_verdict -> "unsupported" (M1),
    //    and missing external_report on non-error ResultSet -> "unsupported" (B1 defense-in-depth).
    let blocked_err = tidb_base::blocked::blocked("D09.1", "test blocked feature");
    let input_blocked = ShadowExecInput {
        conn_id: 1,
        header: hdr_zero_match.clone(),
        actual: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_ERR,
            err_code: errno::ErrNotSupportedYet,
            sql_state: *b"42000",
            err_msg_digest: digest_error_message(&blocked_err.get_msg()),
            ..WireDigest::default()
        },
        sample_rows: Vec::new(),
        sample_truncated: false,
        actual_err: Some(blocked_err),
        actual_err_msg: None,
        external_report: None,
        physical_plan: None,
        raw_sql: "SELECT 1".to_owned(),
        elapsed: Duration::ZERO,
        redact_mode: "OFF".to_owned(),
        order_checked: false,
        order_violated: false,
        first_order_violation_row: None,
        param_types: Vec::new(),
        bound_params_redacted: Vec::new(),
    };
    assert_eq!(
        default_shadow_digest_verdict(&input_blocked).verdict_label,
        "unsupported"
    );

    // The new stack's refusal of a retry-unsafe subquery (#1627 R1-S4), a statement Go runs:
    // "unsupported", not "mismatch_err".
    let stmt = tidb_parser::parse(
        "SELECT @@tidb_current_ts > 0, (SELECT 1)",
        &Default::default(),
    )
    .unwrap()
    .stmts
    .remove(0);
    let guard_err = tidb_executor::retry_guard::check_retry_safe_subqueries(&stmt).unwrap_err();
    let input_guard = ShadowExecInput {
        actual: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_ERR,
            err_code: errno::ErrNotSupportedYet,
            sql_state: *b"42000",
            err_msg_digest: digest_error_message(&guard_err.get_msg()),
            ..WireDigest::default()
        },
        actual_err: Some(guard_err),
        ..input_blocked
    };
    assert_eq!(
        default_shadow_digest_verdict(&input_guard).verdict_label,
        "unsupported"
    );

    let input_missing_report = ShadowExecInput {
        conn_id: 1,
        header: hdr_zero_match,
        actual: expected_match,
        sample_rows: Vec::new(),
        sample_truncated: false,
        actual_err: None,
        actual_err_msg: None,
        external_report: None,
        physical_plan: None,
        raw_sql: "SELECT 1".to_owned(),
        elapsed: Duration::ZERO,
        redact_mode: "OFF".to_owned(),
        order_checked: false,
        order_violated: false,
        first_order_violation_row: None,
        param_types: Vec::new(),
        bound_params_redacted: Vec::new(),
    };
    assert_eq!(
        default_shadow_digest_verdict(&input_missing_report).verdict_label,
        "unsupported"
    );
}

/// A shadow read must not run inside a transaction of several statements: the envelope pins a
/// timestamp of its own. The same envelope matches again once the session is back to one
/// transaction per statement.
#[tokio::test]
async fn shadow_exec_is_refused_inside_a_transaction() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let sql = "SELECT 1 AS a";
    let com_query = |sql: &str| {
        let mut q = vec![mysql::ComQuery];
        q.extend_from_slice(sql.as_bytes());
        q
    };

    let (mut cc_norm, mut client_norm) = make_tidb_conn(cap, None).await;
    cc_norm.dispatch(&com_query(sql)).await.unwrap();
    drop(cc_norm);
    let mut norm_wire = Vec::new();
    client_norm.read_to_end(&mut norm_wire).await.unwrap();

    let (mut cc, mut client) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    let envelope = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: 0,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: raw_wire_stream_digest(&norm_wire, SHADOW_PROTO_MODE_TEXT, true),
        inner_cmd: mysql::ComQuery,
    }
    .encode_packet(sql.as_bytes());

    for (before, want) in [
        ("SET autocommit = 0", "shadow:unsupported"),
        ("SET autocommit = 1", "shadow:match"),
        ("BEGIN", "shadow:unsupported"),
        ("ROLLBACK", "shadow:match"),
    ] {
        cc.dispatch(&com_query(before)).await.unwrap();
        read_one_mysql_packet(&mut client).await;
        cc.dispatch(&envelope).await.unwrap();
        let ok_pkt = read_one_mysql_packet(&mut client).await;
        assert_eq!(read_ok_info_message(&ok_pkt).await, want, "after {before}");
    }
}

#[tokio::test]
async fn shadow_exec_rejects_non_read_session_state_statements() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut cc, mut client) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    let handler = Arc::new(RecordingHandler::default());
    cc.set_shadow_compare_handler(Some(Arc::clone(&handler) as Arc<dyn ShadowCompareHandler>));
    let initial_db = cc
        .get_ctx()
        .unwrap()
        .as_tidb_session()
        .unwrap()
        .vars()
        .current_db
        .clone();

    let hdr = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH,
        read_ts: u64::MAX,
        external_read_ts: ExternalReadTs::UnpinnedFresh,
        ts_source: ShadowTsSource::UnpinnedFresh,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_OK,
            ..WireDigest::default()
        },
        inner_cmd: mysql::ComQuery,
    };

    for (bad_sql, want_substr) in [
        ("BEGIN", "non-read statement"),
        ("SET autocommit = 0", "non-read statement"),
        ("USE mysql", "non-read statement"),
        ("SET NAMES latin1", "non-read statement"),
        ("KILL 1", "non-read statement"),
        ("COMMIT", "non-read statement"),
        ("ROLLBACK", "non-read statement"),
        ("SELECT 1 FOR UPDATE", "non-read statement"),
        ("SELECT 1 LOCK IN SHARE MODE", "non-read statement"),
        (
            "SELECT 1 INTO OUTFILE '/tmp/shadow_reject.csv'",
            "non-read statement",
        ),
        ("SELECT 1 UNION SELECT 2 FOR UPDATE", "non-read statement"),
        ("EXPLAIN BEGIN", "non-read statement"),
        ("SELECT @x := 1", "non-read statement"),
        ("SELECT LAST_INSERT_ID(42)", "non-read statement"),
        ("SELECT GET_LOCK('k', 0)", "non-read statement"),
        ("SELECT RELEASE_LOCK('k')", "non-read statement"),
        ("SELECT RELEASE_ALL_LOCKS()", "non-read statement"),
        ("SELECT NEXTVAL(seq)", "non-read statement"),
        ("SELECT SETVAL(seq, 10)", "non-read statement"),
        ("", "empty query"),
    ] {
        cc.dispatch(&hdr.encode_packet(bad_sql.as_bytes()))
            .await
            .unwrap();
        let ok_pkt = read_one_mysql_packet(&mut client).await;
        assert_eq!(
            read_ok_info_message(&ok_pkt).await,
            "shadow:unsupported",
            "non-read statement `{bad_sql}` must be rejected as unsupported inside COM_SHADOW_EXEC"
        );
        let recs = handler.captured.lock();
        let last = recs.last().expect("recorded rejection");
        let msg = last.err_msg.as_deref().unwrap_or("");
        assert!(
            msg.contains("shadow execution:") && msg.contains(want_substr),
            "statement `{bad_sql}` must be rejected by shadow read gate ({want_substr}), got `{msg}`"
        );
    }

    // Verify 0-arg `SELECT LAST_INSERT_ID()` is allowed by the read gate (`is_shadow_read_stmt`).
    let stmt_0arg = tidb_parser::Parser::new()
        .parse(
            "SELECT LAST_INSERT_ID()",
            &tidb_parser::ParseOptions::default(),
        )
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    assert!(
        tidb_server::shadow::is_shadow_read_stmt(&stmt_0arg),
        "0-arg LAST_INSERT_ID() is read-only and must pass is_shadow_read_stmt"
    );

    // Verify none of the rejected statements mutated shadow session state.
    let se = cc.get_ctx().unwrap().as_tidb_session().unwrap();
    assert!(!se.vars().in_txn(), "BEGIN must not have started a txn");
    assert!(se.vars().is_autocommit(), "SET autocommit=0 must not apply");
    assert_eq!(se.vars().current_db, initial_db, "USE mysql must not apply");
    assert_ne!(
        se.vars().get_system_var("character_set_client").0,
        "latin1",
        "SET NAMES latin1 must not apply"
    );

    // Binary prepared non-read statement must also be rejected before execution (simulate a
    // prepared BEGIN statement in `prepared_stmts` so `handle_stmt_execute`'s shadow read gate
    // is directly exercised regardless of prepare-time `blocked-by:D02.2`).
    let mut prep_sel = vec![mysql::ComStmtPrepare];
    prep_sel.extend_from_slice(b"SELECT 1");
    cc.dispatch(&prep_sel).await.unwrap();
    let _ = read_one_mysql_packet(&mut client).await; // prepare OK
    let _ = read_one_mysql_packet(&mut client).await; // column def

    let parse_begin = || {
        Box::new(
            tidb_parser::Parser::new()
                .parse("BEGIN", &tidb_parser::ParseOptions::default())
                .unwrap()
                .stmts
                .pop()
                .unwrap(),
        )
    };
    {
        let ps = cc
            .prepared_stmt_id_to_cache_prepared_stmt(1)
            .0
            .expect("prepared stmt 1");
        ps.lock().prepared_ast.stmt = parse_begin();
    }

    let mut exec_non_read = Vec::new();
    exec_non_read.extend_from_slice(&1u32.to_le_bytes());
    exec_non_read.push(0);
    exec_non_read.extend_from_slice(&1u32.to_le_bytes());
    let bin_hdr = ShadowEnvelopeHeader {
        inner_cmd: mysql::ComStmtExecute,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_BINARY,
            result_kind: SHADOW_RESULT_KIND_RESULT_SET,
            ..WireDigest::default()
        },
        ..hdr.clone()
    };
    cc.dispatch(&bin_hdr.encode_packet(&exec_non_read))
        .await
        .unwrap();
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:unsupported");
    {
        let recs = handler.captured.lock();
        let msg = recs.last().unwrap().err_msg.as_deref().unwrap_or("");
        assert!(
            msg.contains("shadow execution:") && msg.contains("non-read prepared statement"),
            "binary non-read EXECUTE must hit shadow read gate, got `{msg}`"
        );
    }

    // Text `EXECUTE p` referencing a non-read cached prepared AST must also be rejected before
    // execution (map name `"p"` to stmt_id 1 in SessionVars to exercise the `Stmt::Execute` branch).
    cc.get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .state
        .prepared_stmt_name_to_id
        .insert("p".to_owned(), 1);

    cc.dispatch(&hdr.encode_packet(b"EXECUTE p")).await.unwrap();
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:unsupported");
    {
        let recs = handler.captured.lock();
        let msg = recs.last().unwrap().err_msg.as_deref().unwrap_or("");
        assert!(
            msg.contains("shadow execution:") && msg.contains("non-read statement"),
            "text EXECUTE of non-read prepared stmt must hit shadow read gate, got `{msg}`"
        );
    }
    assert!(
        !cc.get_ctx()
            .unwrap()
            .as_tidb_session()
            .unwrap()
            .vars()
            .in_txn()
    );
}

/// Delegating `QueryCtx` wrapping a real `TiDBContext` to inject controlled mid-await hangs,
/// fatal errors (`ErrCritical` / `ErrResultUndetermined` / `ERR_EOF`), retryable errors, and
/// panics while preserving `as_tidb_session` / `as_tidb_session_mut`.
struct HookedQueryCtx {
    inner: Box<dyn QueryCtx>,
    mode: Arc<Mutex<HookMode>>,
    wrapped_stmts: std::collections::HashMap<u32, Box<dyn tidb_server::driver::PreparedStatement>>,
}

enum HookMode {
    PassThrough,
    HangOnNext { entered: Arc<tokio::sync::Notify> },
    FatalError(Error),
    RetryOnceWithDirtyAttempt { attempts: usize },
    PanicOnNext(&'static str),
}

struct HangingResultSet {
    entered: Arc<tokio::sync::Notify>,
    closed: bool,
}

#[async_trait]
impl ResultSet for HangingResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(tidb_chunk::chunk::new_chunk_with_capacity(
            &[new_field_type(mysql::TypeLonglong)],
            1,
        ))
    }
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, _req: &mut Chunk) -> Result<(), Error> {
        self.entered.notify_one();
        std::future::pending::<()>().await;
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
        Ok(&[])
    }
    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(vec![new_field_type(mysql::TypeLonglong)])
    }
}

struct PanicResultSet {
    msg: &'static str,
    closed: bool,
}

#[async_trait]
impl ResultSet for PanicResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(tidb_chunk::chunk::new_chunk_with_capacity(
            &[new_field_type(mysql::TypeLonglong)],
            1,
        ))
    }
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, _req: &mut Chunk) -> Result<(), Error> {
        panic!("{}", self.msg);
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
        Ok(&[])
    }
    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(vec![new_field_type(mysql::TypeLonglong)])
    }
}

/// First-attempt result set returning a retryable error on the first `next()` call so
/// `handle_query` / `execute_plan_cache_stmt_ref` exercises the retry + `sink.reset()` path.
struct RetryOnceResultSet {
    cols: Vec<Info>,
    closed: bool,
}

#[async_trait]
impl ResultSet for RetryOnceResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(tidb_chunk::chunk::new_chunk_with_capacity(
            &[new_field_type(mysql::TypeLonglong)],
            1,
        ))
    }
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, _req: &mut Chunk) -> Result<(), Error> {
        Err(Error::plain("transient retryable error"))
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
        Ok(vec![new_field_type(mysql::TypeLonglong)])
    }
}

struct HookedPreparedStmt {
    inner: Box<dyn tidb_server::driver::PreparedStatement>,
    mode: Arc<Mutex<HookMode>>,
}

#[async_trait]
impl tidb_server::driver::PreparedStatement for HookedPreparedStmt {
    fn id(&self) -> u32 {
        self.inner.id()
    }
    async fn execute(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: Vec<tidb_expression::param::BinaryParam>,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        self.execute_ref(ctx, &args).await
    }
    async fn execute_ref(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: &[tidb_expression::param::BinaryParam],
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let should_retry_fail = {
            let mut m = self.mode.lock();
            if let HookMode::RetryOnceWithDirtyAttempt { attempts } = &mut *m {
                *attempts += 1;
                *attempts == 1
            } else {
                false
            }
        };
        if should_retry_fail {
            return Ok(Some(Box::new(RetryOnceResultSet {
                cols: Vec::new(),
                closed: false,
            })));
        }
        let inner_ctx = ctx
            .as_any_mut()
            .downcast_mut::<HookedQueryCtx>()
            .expect("HookedQueryCtx");
        self.inner.execute_ref(&mut *inner_ctx.inner, args).await
    }
    fn needs_reset(&self, ctx: &dyn QueryCtx) -> bool {
        let inner_ctx = ctx
            .as_any()
            .downcast_ref::<HookedQueryCtx>()
            .expect("HookedQueryCtx");
        self.inner.needs_reset(&*inner_ctx.inner)
    }
    fn append_param(&mut self, ctx: &dyn QueryCtx, id: usize, data: &[u8]) -> Result<(), Error> {
        let inner_ctx = ctx.as_any().downcast_ref::<HookedQueryCtx>().unwrap();
        self.inner.append_param(&*inner_ctx.inner, id, data)
    }
    fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
        let inner_ctx = ctx.as_any().downcast_ref::<HookedQueryCtx>().unwrap();
        self.inner.check_long_data_size(&*inner_ctx.inner)
    }
    fn num_params(&self) -> usize {
        self.inner.num_params()
    }
    fn bound_params(&self) -> &[Option<Vec<u8>>] {
        self.inner.bound_params()
    }
    fn set_params_type(&mut self, pt: Vec<u8>) {
        self.inner.set_params_type(pt)
    }
    fn get_params_type(&self) -> &[u8] {
        self.inner.get_params_type()
    }
    fn store_result_set(&mut self, rs: Option<Box<dyn tidb_server::cursor::CursorResultSet>>) {
        self.inner.store_result_set(rs)
    }
    fn get_result_set(
        &mut self,
    ) -> Option<&mut (dyn tidb_server::cursor::CursorResultSet + 'static)> {
        self.inner.get_result_set()
    }
    fn take_result_set(&mut self) -> Option<Box<dyn tidb_server::cursor::CursorResultSet>> {
        self.inner.take_result_set()
    }
    async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let inner_ctx = ctx.as_any_mut().downcast_mut::<HookedQueryCtx>().unwrap();
        self.inner.reset(&mut *inner_ctx.inner).await
    }
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let inner_ctx = ctx.as_any_mut().downcast_mut::<HookedQueryCtx>().unwrap();
        self.inner.close(&mut *inner_ctx.inner).await
    }
    fn get_cursor_active(&self) -> bool {
        self.inner.get_cursor_active()
    }
    fn set_cursor_active(&mut self, a: bool) {
        self.inner.set_cursor_active(a)
    }
    fn store_row_container(&mut self, c: Option<Arc<tidb_server::cursor::CursorRowContainer>>) {
        self.inner.store_row_container(c)
    }
    fn get_row_container(&self) -> Option<&Arc<tidb_server::cursor::CursorRowContainer>> {
        self.inner.get_row_container()
    }
    fn sql(&self) -> &str {
        self.inner.sql()
    }
    fn cache_stmt_id(&self) -> Option<u32> {
        self.inner.cache_stmt_id()
    }
}

#[async_trait]
impl QueryCtx for HookedQueryCtx {
    fn status(&self) -> u16 {
        self.inner.status()
    }
    fn last_message(&self) -> String {
        self.inner.last_message()
    }
    fn affected_rows(&self) -> u64 {
        self.inner.affected_rows()
    }
    fn last_insert_id(&self) -> u64 {
        self.inner.last_insert_id()
    }
    fn warnings(&self) -> Vec<tidb_base::contextutil::SQLWarn> {
        self.inner.warnings()
    }
    fn warning_count(&self) -> u16 {
        self.inner.warning_count()
    }
    fn max_allowed_packet(&self) -> u64 {
        self.inner.max_allowed_packet()
    }
    fn connection_id(&self) -> u64 {
        self.inner.connection_id()
    }
    fn session_alias(&self) -> String {
        self.inner.session_alias()
    }
    fn enable_redact_log(&self) -> String {
        self.inner.enable_redact_log()
    }
    fn set_connection_status(&mut self, s: i32) {
        self.inner.set_connection_status(s)
    }
    fn add_in_packet_bytes(&self, b: u64) {
        self.inner.add_in_packet_bytes(b)
    }
    fn add_out_packet_bytes(&self, b: u64) {
        self.inner.add_out_packet_bytes(b)
    }
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        self.inner.get_character_set_results()
    }
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        self.inner.get_character_set_client()
    }
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        self.inner.get_global_system_var(name)
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        self.inner.match_identity(user, host)
    }
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        self.inner.auth_plugin_for_user(auth_user, auth_host)
    }
    async fn auth(
        &mut self,
        user: &tidb_parser::auth::UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        self.inner.auth(user, auth_data, salt, is_unix_socket).await
    }
    fn set_port(&mut self, port: &str) {
        self.inner.set_port(port)
    }
    fn set_compression_level(&mut self, level: i32) {
        self.inner.set_compression_level(level)
    }
    fn set_compression_algorithm(&mut self, alg: isize) {
        self.inner.set_compression_algorithm(alg)
    }
    fn has_connection_admin_priv(&self) -> bool {
        self.inner.has_connection_admin_priv()
    }
    fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        self.inner.set_collation(co_id)
    }
    fn set_session_manager(
        &mut self,
        sm: Option<Arc<dyn tidb_sessionctx::session_mgr::SessionManager>>,
    ) {
        self.inner.set_session_manager(sm)
    }
    fn show_process(&self) -> Option<Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
        self.inner.show_process()
    }
    fn sql_killer(&self) -> Arc<tidb_server::driver::SqlKiller> {
        self.inner.sql_killer()
    }
    fn idle_transaction_timeout(&self) -> i64 {
        self.inner.idle_transaction_timeout()
    }
    fn in_txn(&self) -> bool {
        self.inner.in_txn()
    }
    fn set_process_info(&mut self, s: &str, t: std::time::SystemTime, c: u8, ts: u64) {
        self.inner.set_process_info(s, t, c, ts)
    }
    fn set_command_value(&mut self, c: u8) {
        self.inner.set_command_value(c)
    }
    fn reset_packet_bytes(&self) {
        self.inner.reset_packet_bytes()
    }
    fn set_in_multi_stmts(&mut self, b: bool) {
        self.inner.set_in_multi_stmts(b)
    }
    fn multi_statement_mode(&self) -> i64 {
        self.inner.multi_statement_mode()
    }
    fn append_warnings(&mut self, w: &[tidb_base::contextutil::SQLWarn]) {
        self.inner.append_warnings(w)
    }
    fn parse(
        &mut self,
        s: &str,
    ) -> Result<
        (
            Vec<tidb_server::driver::QueryStmt>,
            Vec<tidb_base::contextutil::SQLWarn>,
        ),
        Error,
    > {
        self.inner.parse(s)
    }
    async fn execute_stmt(
        &mut self,
        stmt: tidb_server::driver::QueryStmt,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let action = {
            let mut m = self.mode.lock();
            match &mut *m {
                HookMode::PassThrough => None,
                HookMode::HangOnNext { entered } => Some(Ok(Some(Box::new(HangingResultSet {
                    entered: Arc::clone(entered),
                    closed: false,
                })
                    as Box<dyn ResultSet>))),
                HookMode::FatalError(err) => Some(Err(err.clone())),
                HookMode::RetryOnceWithDirtyAttempt { attempts } => {
                    *attempts += 1;
                    if *attempts == 1 {
                        Some(Ok(Some(Box::new(RetryOnceResultSet {
                            cols: Vec::new(),
                            closed: false,
                        }) as Box<dyn ResultSet>)))
                    } else {
                        None
                    }
                }
                HookMode::PanicOnNext(msg) => {
                    Some(Ok(Some(
                        Box::new(PanicResultSet { msg, closed: false }) as Box<dyn ResultSet>
                    )))
                }
            }
        };
        if let Some(res) = action {
            return res;
        }
        self.inner.execute_stmt(stmt).await
    }
    async fn field_list(&mut self, t: &str) -> Result<Vec<Info>, Error> {
        self.inner.field_list(t).await
    }
    fn get_statement(&self, id: u32) -> Option<&dyn tidb_server::driver::PreparedStatement> {
        self.wrapped_stmts
            .get(&id)
            .map(|s| s.as_ref())
            .or_else(|| self.inner.get_statement(id))
    }
    fn take_statement(
        &mut self,
        id: u32,
    ) -> Option<Box<dyn tidb_server::driver::PreparedStatement>> {
        if let Some(s) = self.wrapped_stmts.remove(&id) {
            return Some(s);
        }
        self.inner.take_statement(id).map(|s| {
            Box::new(HookedPreparedStmt {
                inner: s,
                mode: Arc::clone(&self.mode),
            }) as Box<dyn tidb_server::driver::PreparedStatement>
        })
    }
    fn put_statement(&mut self, s: Box<dyn tidb_server::driver::PreparedStatement>) {
        self.wrapped_stmts.insert(s.id(), s);
    }
    async fn prepare(&mut self, s: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        self.inner.prepare(s).await
    }
    fn set_status_flag(&mut self, f: u16, on: bool) {
        self.inner.set_status_flag(f, on)
    }
    fn set_client_capability(&mut self, c: u32) {
        self.inner.set_client_capability(c)
    }
    fn set_retrying(&mut self, r: bool) {
        self.inner.set_retrying(r)
    }
    fn on_stmt_error_for_next_action(
        &mut self,
        p: tidb_sessiontxn::StmtErrorHandlePoint,
        e: Error,
    ) -> (tidb_sessiontxn::StmtErrorAction, Result<(), Error>) {
        if matches!(
            &*self.mode.lock(),
            HookMode::RetryOnceWithDirtyAttempt { attempts: 1 }
        ) {
            return (
                tidb_sessiontxn::StmtErrorAction::StmtActionRetryReady,
                Ok(()),
            );
        }
        self.inner.on_stmt_error_for_next_action(p, e)
    }
    fn as_tidb_session(&self) -> Option<&tidb_session::Session> {
        self.inner.as_tidb_session()
    }
    fn as_tidb_session_mut(&mut self) -> Option<&mut tidb_session::Session> {
        self.inner.as_tidb_session_mut()
    }
    fn close(&mut self) -> Result<(), Error> {
        self.inner.close()
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

async fn make_hooked_conn(mode: Arc<Mutex<HookMode>>) -> (ClientConn, tokio::io::DuplexStream) {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut cc, client_io) = make_tidb_conn(
        cap,
        Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }),
    )
    .await;
    // Wrap existing TiDBContext inside HookedQueryCtx.
    let store = Arc::new(MockStore::new());
    let gvars: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = make_test_infoschema().await;
    let driver = TiDBDriver::new(
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn tidb_sessiontxn::sctx::Oracle>,
        gvars,
    )
    .with_info_schema(is);
    let inner = driver
        .open_ctx(42, cap, mysql::DefaultCollationID as u8, "test", None)
        .await
        .unwrap();
    cc.set_ctx(Some(Box::new(HookedQueryCtx {
        inner,
        mode,
        wrapped_stmts: std::collections::HashMap::new(),
    })));
    (cc, client_io)
}

#[tokio::test]
async fn shadow_exec_drop_cancellation_cleans_up_and_fatal_errors_propagate() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let mode = Arc::new(Mutex::new(HookMode::HangOnNext {
        entered: Arc::clone(&entered),
    }));
    let (mut cc, mut client) = make_hooked_conn(Arc::clone(&mode)).await;

    let hdr = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_PINNED,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_RESULT_SET,
            ..WireDigest::default()
        },
        inner_cmd: mysql::ComQuery,
    };
    let shadow_pkt = hdr.encode_packet(b"SELECT 42");

    // 1) Mid-await drop/cancellation (CLAUDE.md Rule 8): suspend inside ResultSet::next, then drop.
    {
        let dispatch_fut = cc.dispatch(&shadow_pkt);
        tokio::pin!(dispatch_fut);
        tokio::select! {
            _ = &mut dispatch_fut => panic!("hanging ResultSet must not complete"),
            () = entered.notified() => {
                // Future is now suspended mid-await with shadow_sink & ExternalReadConfig installed;
                // dropping dispatch_fut must trigger ShadowDispatchGuard::drop immediately.
            }
        }
    }

    assert!(
        cc.take_shadow_sink().is_none(),
        "dropping dispatch future mid-await must clear shadow_sink"
    );
    assert!(
        cc.get_ctx()
            .unwrap()
            .as_tidb_session()
            .unwrap()
            .external_read_config()
            .is_none(),
        "dropping dispatch future mid-await must clear ExternalReadConfig"
    );

    // Subsequent normal COM_QUERY must write a real ResultSet onto the wire.
    *mode.lock() = HookMode::PassThrough;
    let mut normal_q = vec![mysql::ComQuery];
    normal_q.extend_from_slice(b"SELECT 42");
    cc.dispatch(&normal_q).await.unwrap();
    let col_cnt = read_one_mysql_packet(&mut client).await;
    assert_eq!(
        col_cnt,
        vec![1],
        "subsequent normal COM_QUERY must reach wire"
    );
    let _ = read_one_mysql_packet(&mut client).await; // col def
    let row = read_one_mysql_packet(&mut client).await;
    assert_eq!(row, vec![2, b'4', b'2']);
    let _ = read_one_mysql_packet(&mut client).await; // OK-EOF

    // 2) Fatal errors (ERR_EOF, ErrResultUndetermined, ErrCritical) must propagate out of
    //    dispatch(&shadow_pkt) instead of being swallowed into `shadow:*` OK.
    for fatal in [
        tidb_server::packetio::ERR_EOF.share(),
        tidb_base::terror::ErrResultUndetermined.clone(),
        tidb_base::terror::ErrCritical.clone(),
    ] {
        *mode.lock() = HookMode::FatalError(fatal.clone());
        let err = cc
            .dispatch(&shadow_pkt)
            .await
            .expect_err("fatal error must propagate out of COM_SHADOW_EXEC");
        assert!(
            tidb_server::packetio::is_eof_error(&err)
                || tidb_base::terror::ErrResultUndetermined.equal(&err)
                || tidb_base::terror::ErrCritical.equal(&err),
            "unexpected propagated error: {err}"
        );
        assert!(cc.take_shadow_sink().is_none());
        assert!(
            cc.get_ctx()
                .unwrap()
                .as_tidb_session()
                .unwrap()
                .external_read_config()
                .is_none()
        );
    }
}

#[tokio::test]
async fn shadow_exec_retry_and_panic_in_run_loop_recover_cleanly() {
    use tokio::io::AsyncWriteExt;

    // 1) Retry path for both COM_QUERY and COM_STMT_EXECUTE produces exact clean digest.
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let sql = "SELECT 7 AS v";
    let (mut cc_norm, mut client_norm) = make_tidb_conn(cap, None).await;
    let mut q = vec![mysql::ComQuery];
    q.extend_from_slice(sql.as_bytes());
    cc_norm.dispatch(&q).await.unwrap();
    drop(cc_norm);
    let mut norm_wire = Vec::new();
    client_norm.read_to_end(&mut norm_wire).await.unwrap();
    let expected_text = raw_wire_stream_digest(&norm_wire, SHADOW_PROTO_MODE_TEXT, true);

    let mode = Arc::new(Mutex::new(HookMode::RetryOnceWithDirtyAttempt {
        attempts: 0,
    }));
    let (mut cc, mut client) = make_hooked_conn(Arc::clone(&mode)).await;
    let hdr = ShadowEnvelopeHeader {
        spec_version: SHADOW_ENVELOPE_VERSION,
        flags: SHADOW_FLAG_TS_PINNED,
        read_ts: 0,
        external_read_ts: ExternalReadTs::ZeroNonKv,
        ts_source: ShadowTsSource::LastQueryInfo,
        expected: expected_text,
        inner_cmd: mysql::ComQuery,
    };
    cc.dispatch(&hdr.encode_packet(sql.as_bytes()))
        .await
        .unwrap();
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:match");
    assert!(matches!(
        *mode.lock(),
        HookMode::RetryOnceWithDirtyAttempt { attempts: 2 }
    ));

    // 1b) Prepared COM_STMT_EXECUTE retry path produces exact clean binary digest.
    let (mut cc_bin_norm, mut client_bin_norm) = make_tidb_conn(cap, None).await;
    let mut prep = vec![mysql::ComStmtPrepare];
    prep.extend_from_slice(sql.as_bytes());
    cc_bin_norm.dispatch(&prep).await.unwrap();
    let _ = read_one_mysql_packet(&mut client_bin_norm).await; // prepare OK
    let _ = read_one_mysql_packet(&mut client_bin_norm).await; // col def
    let mut exec_payload = Vec::new();
    exec_payload.extend_from_slice(&1u32.to_le_bytes());
    exec_payload.push(0);
    exec_payload.extend_from_slice(&1u32.to_le_bytes());
    let mut exec_cmd = vec![mysql::ComStmtExecute];
    exec_cmd.extend_from_slice(&exec_payload);
    cc_bin_norm.dispatch(&exec_cmd).await.unwrap();
    drop(cc_bin_norm);
    let mut bin_wire = Vec::new();
    client_bin_norm.read_to_end(&mut bin_wire).await.unwrap();
    let expected_bin = raw_wire_stream_digest(&bin_wire, SHADOW_PROTO_MODE_BINARY, true);

    *mode.lock() = HookMode::PassThrough;
    cc.dispatch(&prep).await.unwrap();
    let _ = read_one_mysql_packet(&mut client).await; // prepare OK
    let _ = read_one_mysql_packet(&mut client).await; // col def
    *mode.lock() = HookMode::RetryOnceWithDirtyAttempt { attempts: 0 };
    let bin_hdr = ShadowEnvelopeHeader {
        inner_cmd: mysql::ComStmtExecute,
        expected: expected_bin,
        ..hdr.clone()
    };
    cc.dispatch(&bin_hdr.encode_packet(&exec_payload))
        .await
        .unwrap();
    let ok_pkt = read_one_mysql_packet(&mut client).await;
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:match");
    assert!(matches!(
        *mode.lock(),
        HookMode::RetryOnceWithDirtyAttempt { attempts: 2 }
    ));

    // 1c) Direct DigestPacketSink::reset() clears partial ResultSet/rows/samples/errors cleanly.
    let mut dirty_sink = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    dirty_sink.begin_result_set(1);
    dirty_sink.push_column(b"col_dirty");
    dirty_sink.push_row(b"row_dirty");
    dirty_sink.record_error(1064, *b"42000", b"dirty err");
    dirty_sink.reset();
    dirty_sink.begin_result_set(1);
    dirty_sink.push_column(b"col_clean");
    dirty_sink.push_row(b"row_clean");
    dirty_sink.finish_result_set(0);
    let reset_out = dirty_sink.finalize();

    let mut clean_sink = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    clean_sink.begin_result_set(1);
    clean_sink.push_column(b"col_clean");
    clean_sink.push_row(b"row_clean");
    clean_sink.finish_result_set(0);
    let clean_out = clean_sink.finalize();
    assert_eq!(reset_out.digest, clean_out.digest);
    assert_eq!(reset_out.sample_rows, clean_out.sample_rows);
    assert_eq!(reset_out.sample_truncated, clean_out.sample_truncated);

    // 2) Panic inside ClientConn::run() during COM_SHADOW_EXEC clears shadow_sink and writes
    //    a real 1105 MySQL ERR packet onto the wire instead of swallowing it into shadow_sink.
    let panic_mode = Arc::new(Mutex::new(HookMode::PanicOnNext("shadow-boom")));
    let (mut cc_panic, mut client_panic) = make_hooked_conn(panic_mode).await;
    let srv_task = tokio::spawn(async move {
        cc_panic.run().await;
    });
    let shadow_body = hdr.encode_packet(sql.as_bytes());
    let len = shadow_body.len();
    let mut frame = Vec::with_capacity(4 + len);
    frame.push((len & 0xff) as u8);
    frame.push(((len >> 8) & 0xff) as u8);
    frame.push(((len >> 16) & 0xff) as u8);
    frame.push(0);
    frame.extend_from_slice(&shadow_body);
    client_panic.write_all(&frame).await.unwrap();
    client_panic.flush().await.unwrap();

    let err_pkt = read_one_mysql_packet(&mut client_panic).await;
    assert_eq!(
        err_pkt[0],
        mysql::ErrHeader,
        "panic must write real ERR packet on wire"
    );
    let code = u16::from_le_bytes([err_pkt[1], err_pkt[2]]);
    assert_eq!(code, errno::ErrUnknown);
    assert!(
        String::from_utf8_lossy(&err_pkt).contains("shadow-boom"),
        "wire ERR packet must carry panic message"
    );
    drop(client_panic);
    srv_task.await.unwrap();
}
