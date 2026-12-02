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

    // Rejections:
    // 1) Truncated payload (< 165 bytes)
    assert!(ShadowEnvelopeHeader::decode(&payload[..164]).is_err());
    // 2) Bad spec_version
    let mut bad = payload.to_vec();
    bad[0] = 2;
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 3) Unknown flag bit
    let mut bad = payload.to_vec();
    bad[1] |= 0x10;
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 4) Contradictory ts_source flags
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_PD_INJECTED | SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 5) unpinned_fresh + ts_pinned
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH | SHADOW_FLAG_TS_PINNED;
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 6) Reserved invalid read_ts in [i64::MAX .. u64::MAX)
    let mut bad = payload.to_vec();
    bad[2..10].copy_from_slice(&(i64::MAX as u64).to_le_bytes());
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 7) ts_pinned=true with read_ts=u64::MAX
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_PINNED;
    bad[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 8) Bad result_kind
    let mut bad = payload.to_vec();
    bad[10] = 4;
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 9) Disallowed inner_cmd (COM_STMT_PREPARE 0x16)
    let mut bad = payload.to_vec();
    bad[164] = mysql::ComStmtPrepare;
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 10) unpinned_fresh with read_ts != u64::MAX
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    bad[2..10].copy_from_slice(&0u64.to_le_bytes());
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());
    // 11) pd_injected with read_ts == u64::MAX
    let mut bad = payload.to_vec();
    bad[1] = SHADOW_FLAG_TS_SOURCE_PD_INJECTED;
    bad[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(ShadowEnvelopeHeader::decode(&bad).is_err());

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
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:mismatch_err");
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
    assert_eq!(read_ok_info_message(&ok_pkt).await, "shadow:mismatch_err");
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
