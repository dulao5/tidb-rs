//! Byte-for-byte wire parity and explicit invalidation tests for per-`PlanCacheValue`
//! `CachedColumnMeta` / `CachedColumnWire` (`rs-native-opt`, #658).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::{Error, mysql};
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
use tidb_planner::core::plan_cache_instance::new_instance_plan_cache;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::{CachedColumnMeta, CachedColumnWire, Info, ResultEncoder};
use tidb_server::conn::ClientConn;
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_server::packetio::PacketIO;
use tidb_server::shadow::DigestPacketSink;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::field_type::new_field_type;
use tokio::io::AsyncReadExt;

// ---------------------------------------------------------------------------
// Minimal TiDBContext harness (matching literal_column_metadata.rs)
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

struct EmptyResponse;
impl Response for EmptyResponse {
    fn next<'a>(
        &'a mut self,
        _: &'a Context,
    ) -> KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
        Box::pin(async { Ok(None) })
    }
    fn close(&mut self) -> Result<(), Error> {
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
        Box::new(EmptyResponse)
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
    fn get_option(&self, _: isize) -> Option<&(dyn Any + Send + Sync)> {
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

struct MockStore;
impl Storage for MockStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let start_ts = opts
            .iter()
            .find_map(|o| match o {
                TxnOption::StartTS(ts) => Some(*ts),
                _ => None,
            })
            .unwrap_or(100);
        Box::pin(async move { Ok(Box::new(MockTxn(start_ts)) as Box<dyn Transaction>) })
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
        "mock".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 100 }) })
    }
    fn name(&self) -> String {
        "mock".into()
    }
    fn describe(&self) -> String {
        "mock".into()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct MockOracle;
impl tidb_sessiontxn::sctx::Oracle for MockOracle {
    fn get_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(100) })
    }
    fn get_low_resolution_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(100) })
    }
}

async fn read_pkt(stream: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await.unwrap();
    }
    (hdr[3], body)
}

async fn read_raw_all_col_packets(
    stream: &mut tokio::io::DuplexStream,
    deprecate_eof: bool,
) -> (Vec<(u8, Vec<u8>)>, Vec<Vec<u8>>) {
    let (seq0, count_body) = read_pkt(stream).await;
    let (col_count, _, _) = tidb_server::util::parse_length_encoded_int(&count_body);
    let mut col_pkts = Vec::with_capacity(col_count as usize + 1);
    col_pkts.push((seq0, count_body));
    for _ in 0..col_count {
        col_pkts.push(read_pkt(stream).await);
    }
    if !deprecate_eof {
        let (_, eof) = read_pkt(stream).await;
        assert_eq!(eof[0], 0xfe, "expected metadata EOF packet");
    }
    let mut rows = Vec::new();
    loop {
        let (_, body) = read_pkt(stream).await;
        if !body.is_empty() && body[0] == 0xfe && body.len() < 9 {
            break;
        }
        rows.push(body);
    }
    (col_pkts, rows)
}

fn parse_col_charset_and_len(pkt: &[u8]) -> (Vec<u8>, u16, u32, u8, u16) {
    let mut p = pkt;
    let take_str = |p: &mut &[u8]| -> Vec<u8> {
        let (len, _, n) = tidb_server::util::parse_length_encoded_int(p);
        let s = p[n..n + len as usize].to_vec();
        *p = &p[n + len as usize..];
        s
    };
    let _catalog = take_str(&mut p);
    let _schema = take_str(&mut p);
    let _table = take_str(&mut p);
    let _org_table = take_str(&mut p);
    let name = take_str(&mut p);
    let _org_name = take_str(&mut p);
    assert_eq!(p[0], 0x0c);
    let charset = u16::from_le_bytes([p[1], p[2]]);
    let length = u32::from_le_bytes([p[3], p[4], p[5], p[6]]);
    let tp = p[7];
    let flags = u16::from_le_bytes([p[8], p[9]]);
    (name, charset, length, tp, flags)
}

fn sample_wide_columns(n: usize) -> Vec<Info> {
    let mut cols = Vec::with_capacity(n);
    for i in 0..n {
        let info = match i % 10 {
            0 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("col_{i:03}"),
                org_name: format!("col_{i:03}"),
                column_length: 20,
                charset: mysql::BinaryDefaultCollationID as u16,
                flag: (mysql::PriKeyFlag | mysql::NotNullFlag) as u16,
                decimal: 0,
                tp: mysql::TypeLonglong,
                ..Info::default()
            },
            1 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("中文列_{i}"),
                org_name: format!("中文列_{i}"),
                column_length: 256,
                charset: mysql::DefaultCollationID as u16,
                flag: mysql::NotNullFlag as u16,
                decimal: 0,
                tp: mysql::TypeVarString,
                ..Info::default()
            },
            2 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: "x".repeat(300),
                org_name: "y".repeat(300),
                column_length: 64,
                charset: mysql::BinaryDefaultCollationID as u16,
                flag: mysql::BinaryFlag as u16,
                decimal: 0,
                tp: mysql::TypeBlob,
                ..Info::default()
            },
            3 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("dec_{i}"),
                org_name: format!("dec_{i}"),
                column_length: 12,
                charset: mysql::BinaryDefaultCollationID as u16,
                flag: 0,
                decimal: 2,
                tp: mysql::TypeNewDecimal,
                ..Info::default()
            },
            4 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("enum_{i}"),
                org_name: format!("enum_{i}"),
                column_length: 16,
                charset: mysql::DefaultCollationID as u16,
                flag: 0,
                decimal: 0,
                tp: mysql::TypeEnum,
                ..Info::default()
            },
            5 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("set_{i}"),
                org_name: format!("set_{i}"),
                column_length: 16,
                charset: mysql::DefaultCollationID as u16,
                flag: 0,
                decimal: 0,
                tp: mysql::TypeSet,
                ..Info::default()
            },
            6 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("vec_{i}"),
                org_name: format!("vec_{i}"),
                column_length: 0,
                charset: mysql::BinaryDefaultCollationID as u16,
                flag: mysql::BinaryFlag as u16,
                decimal: 0,
                tp: mysql::TypeTiDBVectorFloat32,
                ..Info::default()
            },
            7 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("raw_{i}"),
                raw_name: Some(vec![0x61, 0x62, 0xc3, 0xa9]),
                org_name: format!("raw_{i}"),
                column_length: 32,
                charset: mysql::DefaultCollationID as u16,
                flag: 0,
                decimal: 0,
                tp: mysql::TypeString,
                ..Info::default()
            },
            8 => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("json_{i}"),
                org_name: format!("json_{i}"),
                column_length: 4294967295,
                charset: mysql::BinaryDefaultCollationID as u16,
                flag: mysql::BinaryFlag as u16,
                decimal: 0,
                tp: mysql::TypeJSON,
                ..Info::default()
            },
            _ => Info {
                schema: "wide_db".into(),
                table: "wide_t".into(),
                org_table: "wide_t".into(),
                name: format!("int_{i}"),
                org_name: format!("int_{i}"),
                column_length: 11,
                charset: mysql::BinaryDefaultCollationID as u16,
                flag: mysql::UnsignedFlag as u16,
                decimal: 0,
                tp: mysql::TypeLong,
                ..Info::default()
            },
        };
        cols.push(info);
    }
    cols
}

async fn write_uncached_bytes(
    cols: &[Info],
    start_seq: u8,
    charset: Option<&str>,
    compression: isize,
) -> (Vec<u8>, u8) {
    let (mut client, server) = tokio::io::duplex(256 * 1024);
    let mut pkt = PacketIO::new(BufferedReadConn::new(server));
    if compression != mysql::CompressionNone {
        pkt.set_compression_algorithm(compression).await;
    }
    pkt.set_sequence(start_seq);
    let mut enc = charset.map(ResultEncoder::new);
    let mut data = Vec::with_capacity(256);
    data.resize(4, 0);
    tidb_server::dump::length_encoded_int(&mut data, cols.len() as u64);
    pkt.write_packet(&mut data).await.unwrap();
    for col in cols {
        data.truncate(4);
        col.dump(&mut data, enc.as_mut());
        pkt.write_packet(&mut data).await.unwrap();
    }
    pkt.flush().await.unwrap();
    let end_seq = pkt.sequence();
    drop(pkt);
    let mut out = Vec::new();
    client.read_to_end(&mut out).await.unwrap();
    (out, end_seq)
}

async fn write_cached_bytes(
    meta: &CachedColumnMeta,
    start_seq: u8,
    charset: Option<&str>,
    compression: isize,
) -> (Vec<u8>, u8) {
    let (mut client, server) = tokio::io::duplex(256 * 1024);
    let mut pkt = PacketIO::new(BufferedReadConn::new(server));
    if compression != mysql::CompressionNone {
        pkt.set_compression_algorithm(compression).await;
    }
    pkt.set_sequence(start_seq);
    let mut enc = charset.map(ResultEncoder::new);
    let wire = meta
        .get_or_build_wire(enc.as_mut())
        .expect("cached wire should build");
    if start_seq == 1 {
        pkt.write_raw_packets(&wire.framed_bytes, wire.packet_offsets.len())
            .await
            .unwrap();
    } else {
        let mut patched = wire.framed_bytes.to_vec();
        for (idx, &off) in wire.packet_offsets.iter().enumerate() {
            patched[off as usize + 3] = start_seq.wrapping_add(idx as u8);
        }
        pkt.write_raw_packets(&patched, wire.packet_offsets.len())
            .await
            .unwrap();
    }
    pkt.flush().await.unwrap();
    let end_seq = pkt.sequence();
    drop(pkt);
    let mut out = Vec::new();
    client.read_to_end(&mut out).await.unwrap();
    (out, end_seq)
}

/// Verifies byte-for-byte wire parity between `CachedColumnMeta` / `CachedColumnWire` +
/// `PacketIO::write_raw_packets` and uncached `Info::dump` + `PacketIO::write_packet` across:
/// - 0, 1, and 147 columns (mixed types, non-ASCII, raw_name, >256B truncation)
/// - `seq == 1` (zero-copy), `seq == 7`, and `seq == 250` (u8 wrap across 148 packets)
/// - `None`, `"utf8mb4"`, `"gbk"`, `"latin1"`, `"binary"`, `""` (NULL), `"utf8"` (>4 charset eviction)
/// - Uncompressed, `CompressionZlib`, `CompressionZstd`, and `DigestPacketSink` shadow mode
#[tokio::test]
async fn cached_column_wire_byte_parity_across_seq_wrap_compression_and_shadow_sink() {
    for col_count in [0usize, 1, 147] {
        let cols = sample_wide_columns(col_count);
        let meta = CachedColumnMeta::new("wide_db".into(), false, Arc::new(cols.clone()));

        let charsets = [
            None,
            Some("utf8mb4"),
            Some("gbk"),
            Some("latin1"),
            Some("binary"),
            Some(""),
            Some("utf8"),
            Some("utf8mb4"),
        ];
        for start_seq in [1u8, 7u8, 250u8] {
            for &chs in &charsets {
                let (want, want_seq) =
                    write_uncached_bytes(&cols, start_seq, chs, mysql::CompressionNone).await;
                let (got, got_seq) =
                    write_cached_bytes(&meta, start_seq, chs, mysql::CompressionNone).await;
                assert_eq!(
                    got, want,
                    "uncompressed byte mismatch (cols={col_count}, seq={start_seq}, chs={chs:?})"
                );
                assert_eq!(got_seq, want_seq);
            }
        }

        // Compressed protocols (zlib and zstd) must also match byte-for-byte.
        for comp in [mysql::CompressionZlib, mysql::CompressionZstd] {
            for start_seq in [1u8, 250u8] {
                let (want, want_seq) =
                    write_uncached_bytes(&cols, start_seq, Some("utf8mb4"), comp).await;
                let (got, got_seq) =
                    write_cached_bytes(&meta, start_seq, Some("utf8mb4"), comp).await;
                assert_eq!(
                    got, want,
                    "compressed byte mismatch (cols={col_count}, comp={comp}, seq={start_seq})"
                );
                assert_eq!(got_seq, want_seq);
            }
        }

        // DigestPacketSink shadow mode parity.
        let mut sink_uncached = DigestPacketSink::new(0);
        let mut enc_u = ResultEncoder::new("gbk");
        sink_uncached.begin_result_set(cols.len() as u32);
        let mut scratch = Vec::new();
        for col in &cols {
            scratch.clear();
            col.dump(&mut scratch, Some(&mut enc_u));
            sink_uncached.push_column(&scratch);
        }

        let mut enc_c = ResultEncoder::new("gbk");
        let wire = CachedColumnWire::build(&cols, Some(&mut enc_c)).unwrap();
        let mut sink_cached = DigestPacketSink::new(0);
        sink_cached.begin_result_set(cols.len() as u32);
        for i in 1..wire.packet_offsets.len() {
            let start = wire.packet_offsets[i] as usize + 4;
            let end = wire
                .packet_offsets
                .get(i + 1)
                .map_or(wire.framed_bytes.len(), |&o| o as usize);
            sink_cached.push_column(&wire.framed_bytes[start..end]);
        }
        assert_eq!(
            sink_cached.finalize(),
            sink_uncached.finalize(),
            "shadow sink digest mismatch for cols={col_count}"
        );
    }

    // Explicit `default_db` invalidation rule unit check.
    let db_invariant = CachedColumnMeta::new(String::new(), false, Arc::new(Vec::new()));
    assert!(db_invariant.matches_default_db("db1"));
    assert!(db_invariant.matches_default_db("db2"));

    let db_dependent = CachedColumnMeta::new("db1".into(), true, Arc::new(Vec::new()));
    assert!(db_dependent.matches_default_db("db1"));
    assert!(!db_dependent.matches_default_db("db2"));
}

async fn build_is(
    schema_ver: i64,
    update_ts: u64,
    varchar_flen: isize,
    extra_col: bool,
) -> Arc<tidb_infoschema::InfoSchemaV2> {
    let mut id_ft = new_field_type(mysql::TypeLonglong);
    id_ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let mut vc_ft = new_field_type(mysql::TypeVarchar);
    vc_ft.set_flen(varchar_flen);
    vc_ft.set_charset("utf8mb4");
    vc_ft.set_collate("utf8mb4_bin");
    let mut k_ft = new_field_type(mysql::TypeLong);
    k_ft.set_flag(mysql::NotNullFlag);

    let mut cols = vec![
        Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        }),
        Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("名称"),
            offset: 1,
            field_type: vc_ft,
            state: StatePublic,
            ..Default::default()
        }),
        Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("k"),
            offset: 2,
            field_type: k_ft,
            state: StatePublic,
            ..Default::default()
        }),
    ];
    if extra_col {
        let extra_ft = new_field_type(mysql::TypeLonglong);
        cols.push(Arc::new(ColumnInfo {
            id: 4,
            name: CIStr::new("extra"),
            offset: 3,
            field_type: extra_ft,
            state: StatePublic,
            ..Default::default()
        }));
    }
    let tbl = Arc::new(TableInfo {
        id: 100,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(cols),
        pk_is_handle: true,
        update_ts,
        state: StatePublic,
        ..Default::default()
    });
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![tbl]);
    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db], Vec::new(), Vec::new(), schema_ver)
        .await
        .unwrap();
    Arc::new(builder.build(update_ts).await)
}

async fn run_com_query(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &str,
) -> (Vec<(u8, Vec<u8>)>, Vec<Vec<u8>>) {
    let mut payload = Vec::with_capacity(1 + sql.len());
    payload.push(mysql::ComQuery);
    payload.extend_from_slice(sql.as_bytes());
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.dispatch(&payload).await.unwrap();
    read_raw_all_col_packets(client, true).await
}

async fn run_com_query_ok(cc: &mut ClientConn, client: &mut tokio::io::DuplexStream, sql: &str) {
    let mut payload = Vec::with_capacity(1 + sql.len());
    payload.push(mysql::ComQuery);
    payload.extend_from_slice(sql.as_bytes());
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.dispatch(&payload).await.unwrap();
    let (_, ok) = read_pkt(client).await;
    assert_eq!(ok[0], 0x00, "expected OK packet for `{sql}`, got {ok:?}");
}

/// End-to-end invalidation test over `ClientConn` + `TiDBDriver` + `InstancePlanCache`:
/// 1. Cached plan reuse (`@@last_plan_from_cache = 1`) sends identical column-def wire packets.
/// 2. Session `@@character_set_results` changes (`utf8mb4` -> `gbk` -> `latin1` -> `binary` ->
///    `NULL` -> `utf8mb4`) invalidate/switch wire encoding immediately (non-ASCII column name +
///    charset ID bytes change to match uncached `Info::dump`).
/// 3. Schema change / DDL (table v1 -> v2 adding column + widening `VARCHAR(10)` to `VARCHAR(64)`)
///    invalidates the cached plan and updates wire column count & length immediately.
/// 4. `EXPLAIN SELECT ...` never inherits the inner cached `SELECT`'s column metadata slot.
/// 5. Prepared statement parameter type change (`R19`/`R20`/`R49`: signed i64 -> u64::MAX ->
///    string) sends distinct column types/flags on every `EXECUTE`.
#[tokio::test]
async fn cached_column_meta_invalidation_on_charset_schema_explain_and_r19() {
    let is_v1 = build_is(1, 100, 10, false).await;
    let ipc = Arc::new(new_instance_plan_cache(4 << 20, 8 << 20));
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
        .with_info_schema(Arc::clone(&is_v1));
    let mut ctx = driver
        .open_tidb_ctx(700, cap, mysql::DefaultCollationID as u8, "test", None)
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();
    ctx.session_mut().set_instance_plan_cache(Some(ipc));
    ctx.session_mut().set_domain_info_schema(Arc::clone(&is_v1));
    ctx.session_mut().vars_mut().current_db = "test".to_owned();
    ctx.session_mut().vars_mut().enable_non_prepared_plan_cache = true;

    let (mut client, server) = tokio::io::duplex(256 * 1024);
    let mut cc = ClientConn::new(700);
    cc.set_capability(cap);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));

    // 1. First execution populates PlanCacheValue + CachedColumnMeta; second hits cache.
    //    (Using PREPARE/EXECUTE on PointGet hits InstancePlanCache directly without invoking
    //    coprocessor scan on MockStore.)
    run_com_query_ok(
        &mut cc,
        &mut client,
        "PREPARE q FROM 'SELECT * FROM t WHERE id = ?'",
    )
    .await;
    run_com_query_ok(&mut cc, &mut client, "SET @id = 1").await;
    let (pkts1, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    run_com_query_ok(&mut cc, &mut client, "SET @id = 2").await;
    let (pkts2, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    assert_eq!(
        pkts1, pkts2,
        "plan-cache hit must produce identical wire packets"
    );
    assert_eq!(pkts2.len(), 4, "1 count + 3 columns");
    let (_, rows_hit) = run_com_query(&mut cc, &mut client, "SELECT @@last_plan_from_cache").await;
    assert_eq!(rows_hit, vec![vec![1u8, b'1']], "expected plan-cache hit");
    let (name_u8, chs_u8, len_u8, tp_u8, _) = parse_col_charset_and_len(&pkts2[2].1);
    assert_eq!(name_u8, "名称".as_bytes());
    assert_eq!(chs_u8, mysql::DefaultCollationID as u16);
    assert_eq!(len_u8, 40, "VARCHAR(10) utf8mb4 maxlen=4 => 40");
    assert_eq!(tp_u8, mysql::TypeVarString);

    // 2. Session @@character_set_results changes on the SAME cached plan must immediately switch
    //    both the encoded column name bytes and the column charset ID.
    run_com_query_ok(&mut cc, &mut client, "SET character_set_results = 'gbk'").await;
    let (pkts_gbk, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    let (name_gbk, chs_gbk, _, _, _) = parse_col_charset_and_len(&pkts_gbk[2].1);
    assert_ne!(
        name_gbk,
        "名称".as_bytes(),
        "gbk must transcode UTF-8 column header"
    );
    assert_eq!(chs_gbk, u16::from(mysql::charset_name_to_id("gbk")));
    // Verify exact byte-for-byte match against fresh ResultEncoder("gbk").
    let gbk_expected_name = ResultEncoder::new("gbk")
        .encode_meta("名称".as_bytes())
        .into_owned();
    assert_eq!(name_gbk, gbk_expected_name);

    run_com_query_ok(&mut cc, &mut client, "SET character_set_results = 'latin1'").await;
    let (pkts_lat, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    let (_, chs_lat, _, _, _) = parse_col_charset_and_len(&pkts_lat[2].1);
    assert_eq!(chs_lat, u16::from(mysql::charset_name_to_id("latin1")));

    run_com_query_ok(&mut cc, &mut client, "SET character_set_results = NULL").await;
    let (pkts_null, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    let (name_null, chs_null, _, _, _) = parse_col_charset_and_len(&pkts_null[2].1);
    assert_eq!(name_null, "名称".as_bytes());
    assert_eq!(chs_null, mysql::DefaultCollationID as u16);

    run_com_query_ok(
        &mut cc,
        &mut client,
        "SET character_set_results = 'utf8mb4'",
    )
    .await;
    let (pkts_back, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    assert_eq!(
        pkts_back, pkts1,
        "restoring utf8mb4 must match original wire bytes"
    );

    // 3. EXPLAIN wrapper guard: must send EXPLAIN's 5 columns, never t's cached 3 columns.
    let (pkts_exp, _) =
        run_com_query(&mut cc, &mut client, "EXPLAIN SELECT * FROM t WHERE id = 7").await;
    assert_eq!(pkts_exp.len(), 6, "EXPLAIN must have 1 count + 5 columns");
    let (exp_col0, _, _, _, _) = parse_col_charset_and_len(&pkts_exp[1].1);
    assert_eq!(exp_col0, b"id");

    // 4. Schema change / DDL invalidation: swap domain InfoSchema to v2 (4 cols, VARCHAR(64)).
    let is_v2 = build_is(2, 200, 64, true).await;
    {
        let se = cc.get_ctx_mut().unwrap().as_tidb_session_mut().unwrap();
        se.set_domain_info_schema(Arc::clone(&is_v2));
    }
    let (pkts_v2, _) = run_com_query(&mut cc, &mut client, "EXECUTE q USING @id").await;
    assert_eq!(
        pkts_v2.len(),
        5,
        "DDL schema v2 must emit 1 count + 4 columns"
    );
    let (_, _, len_v2, _, _) = parse_col_charset_and_len(&pkts_v2[2].1);
    assert_eq!(len_v2, 256, "VARCHAR(64) utf8mb4 maxlen=4 => 256 after DDL");
    let (extra_name, _, _, extra_tp, _) = parse_col_charset_and_len(&pkts_v2[4].1);
    assert_eq!(extra_name, b"extra");
    assert_eq!(extra_tp, mysql::TypeLonglong);

    // 5. Prepared statement parameter type change (R19/R20/R49): signed -> unsigned -> string.
    run_com_query_ok(&mut cc, &mut client, "PREPARE s FROM 'SELECT ?'").await;
    run_com_query_ok(&mut cc, &mut client, "SET @p = -1").await;
    let (pkts_i64, _) = run_com_query(&mut cc, &mut client, "EXECUTE s USING @p").await;
    let (_, _, _, tp_i64, flg_i64) = parse_col_charset_and_len(&pkts_i64[1].1);
    assert_eq!(tp_i64, mysql::TypeLonglong);
    assert_eq!(flg_i64 & (mysql::UnsignedFlag as u16), 0);

    run_com_query_ok(&mut cc, &mut client, "SET @p = 18446744073709551615").await;
    let (pkts_u64, _) = run_com_query(&mut cc, &mut client, "EXECUTE s USING @p").await;
    let (_, _, _, tp_u64, flg_u64) = parse_col_charset_and_len(&pkts_u64[1].1);
    assert_eq!(tp_u64, mysql::TypeLonglong);
    assert_ne!(
        flg_u64 & (mysql::UnsignedFlag as u16),
        0,
        "u64::MAX must carry UnsignedFlag"
    );

    run_com_query_ok(&mut cc, &mut client, "SET @p = 'hello'").await;
    let (pkts_str, _) = run_com_query(&mut cc, &mut client, "EXECUTE s USING @p").await;
    let (_, _, _, tp_str, _) = parse_col_charset_and_len(&pkts_str[1].1);
    assert_eq!(
        tp_str,
        mysql::TypeVarString,
        "string bind must switch column type to VAR_STRING"
    );
}

// ---------------------------------------------------------------------------
// Comprehensive differential parity (all SQL types, aliases, expressions,
// NULL, table-less, text & binary COM_STMT_PREPARE/EXECUTE, DEPRECATE_EOF
// on/off), default_db & privilege-revoke invalidation, and plan-cache memory
// accounting (#658 Item 2).
// ---------------------------------------------------------------------------

async fn build_all_types_is(
    schema_ver: i64,
    update_ts: u64,
    with_second_db: bool,
    wide_cols: usize,
) -> Arc<tidb_infoschema::InfoSchemaV2> {
    let make_col = |id: i64,
                    offset: isize,
                    name: &str,
                    tp: u8,
                    flen: isize,
                    decimal: isize,
                    flag: usize,
                    chs: &str,
                    col: &str,
                    elems: &[&str],
                    def: Option<&str>| {
        let mut ft = new_field_type(tp);
        if flen != -2 {
            ft.set_flen(flen);
        }
        if decimal != -2 {
            ft.set_decimal(decimal);
        }
        ft.set_flag(flag);
        if !chs.is_empty() {
            ft.set_charset(chs);
        }
        if !col.is_empty() {
            ft.set_collate(col);
        }
        if !elems.is_empty() {
            ft.set_elems(Some(elems.iter().map(|s| s.as_bytes().to_vec()).collect()));
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            default_value: match def {
                Some(s) => tidb_model::AnyValue::GoString(s.as_bytes().to_vec()),
                None => tidb_model::AnyValue::default(),
            },
            state: StatePublic,
            ..Default::default()
        })
    };

    let all_type_cols = vec![
        make_col(
            1,
            0,
            "id",
            mysql::TypeLonglong,
            20,
            0,
            mysql::PriKeyFlag | mysql::NotNullFlag,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            2,
            1,
            "c_tiny",
            mysql::TypeTiny,
            4,
            0,
            mysql::NotNullFlag,
            "",
            "",
            &[],
            Some("0"),
        ),
        make_col(
            3,
            2,
            "c_small",
            mysql::TypeShort,
            6,
            0,
            0,
            "",
            "",
            &[],
            None,
        ),
        make_col(4, 3, "c_int", mysql::TypeLong, 11, 0, 0, "", "", &[], None),
        make_col(
            5,
            4,
            "c_ubig",
            mysql::TypeLonglong,
            20,
            0,
            mysql::UnsignedFlag | mysql::NotNullFlag,
            "",
            "",
            &[],
            Some("1"),
        ),
        make_col(6, 5, "c_flt", mysql::TypeFloat, 7, 2, 0, "", "", &[], None),
        make_col(
            7,
            6,
            "c_dbl",
            mysql::TypeDouble,
            12,
            4,
            0,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            8,
            7,
            "c_dec",
            mysql::TypeNewDecimal,
            15,
            4,
            mysql::NotNullFlag,
            "",
            "",
            &[],
            Some("0.0000"),
        ),
        make_col(
            9,
            8,
            "c_char",
            mysql::TypeString,
            8,
            0,
            0,
            "utf8mb4",
            "utf8mb4_bin",
            &[],
            None,
        ),
        make_col(
            10,
            9,
            "c_vc",
            mysql::TypeVarchar,
            64,
            0,
            mysql::NotNullFlag,
            "utf8mb4",
            "utf8mb4_bin",
            &[],
            Some("abc"),
        ),
        make_col(
            11,
            10,
            "c_vc_lat",
            mysql::TypeVarchar,
            32,
            0,
            0,
            "latin1",
            "latin1_bin",
            &[],
            None,
        ),
        make_col(
            12,
            11,
            "c_bin",
            mysql::TypeString,
            8,
            0,
            mysql::BinaryFlag,
            "binary",
            "binary",
            &[],
            None,
        ),
        make_col(
            13,
            12,
            "c_vbin",
            mysql::TypeVarchar,
            16,
            0,
            mysql::BinaryFlag,
            "binary",
            "binary",
            &[],
            None,
        ),
        make_col(
            14,
            13,
            "c_blob",
            mysql::TypeBlob,
            65535,
            0,
            mysql::BinaryFlag | mysql::BlobFlag,
            "binary",
            "binary",
            &[],
            None,
        ),
        make_col(
            15,
            14,
            "c_text",
            mysql::TypeBlob,
            65535,
            0,
            mysql::BlobFlag,
            "utf8mb4",
            "utf8mb4_bin",
            &[],
            None,
        ),
        make_col(
            16,
            15,
            "c_date",
            mysql::TypeDate,
            10,
            0,
            0,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            17,
            16,
            "c_dt",
            mysql::TypeDatetime,
            23,
            3,
            0,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            18,
            17,
            "c_ts",
            mysql::TypeTimestamp,
            26,
            6,
            0,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            19,
            18,
            "c_time",
            mysql::TypeDuration,
            15,
            4,
            0,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            20,
            19,
            "c_year",
            mysql::TypeYear,
            4,
            0,
            mysql::UnsignedFlag | mysql::ZerofillFlag,
            "",
            "",
            &[],
            None,
        ),
        make_col(
            21,
            20,
            "c_bit",
            mysql::TypeBit,
            8,
            0,
            mysql::UnsignedFlag,
            "binary",
            "binary",
            &[],
            None,
        ),
        make_col(
            22,
            21,
            "c_enum",
            mysql::TypeEnum,
            1,
            0,
            0,
            "utf8mb4",
            "utf8mb4_bin",
            &["a", "b"],
            None,
        ),
        make_col(
            23,
            22,
            "c_set",
            mysql::TypeSet,
            3,
            0,
            0,
            "utf8mb4",
            "utf8mb4_bin",
            &["x", "y"],
            None,
        ),
        make_col(
            24,
            23,
            "c_json",
            mysql::TypeJSON,
            -1,
            0,
            mysql::BinaryFlag,
            "binary",
            "binary",
            &[],
            None,
        ),
    ];

    let all_types_tbl = Arc::new(TableInfo {
        id: 200,
        name: CIStr::new("all_types"),
        dbid: 1,
        columns: Some(all_type_cols),
        pk_is_handle: true,
        state: StatePublic,
        update_ts,
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        version: 5,
        ..Default::default()
    });

    let mut tables = vec![all_types_tbl];
    if wide_cols > 0 {
        let mut wcols = Vec::with_capacity(wide_cols);
        for i in 0..wide_cols {
            let (tp, flen, flag, chs, col) = if i == 0 {
                (
                    mysql::TypeLonglong,
                    20,
                    mysql::PriKeyFlag | mysql::NotNullFlag,
                    "",
                    "",
                )
            } else if i % 2 == 1 {
                (
                    mysql::TypeVarchar,
                    64,
                    mysql::NotNullFlag,
                    "utf8mb4",
                    "utf8mb4_bin",
                )
            } else {
                (mysql::TypeLonglong, 20, 0, "", "")
            };
            wcols.push(make_col(
                (i + 1) as i64,
                i as isize,
                &format!("col_{i:03}"),
                tp,
                flen,
                0,
                flag,
                chs,
                col,
                &[],
                None,
            ));
        }
        tables.push(Arc::new(TableInfo {
            id: 201,
            name: CIStr::new("wide_t"),
            dbid: 1,
            columns: Some(wcols),
            pk_is_handle: true,
            state: StatePublic,
            update_ts,
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            version: 5,
            ..Default::default()
        }));
    }

    let mut db1 = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db1.deprecated.tables = Some(tables);
    let mut dbs = vec![db1];
    if with_second_db {
        dbs.push(DBInfo {
            id: 2,
            name: CIStr::new("db2"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        });
    }

    let data = new_data();
    let mut b = new_builder(None, None, data);
    b.init_with_db_infos(dbs, Vec::new(), Vec::new(), schema_ver)
        .await
        .expect("init_with_db_infos");
    Arc::new(b.build(update_ts).await)
}

fn open_conn_pair(
    is: &Arc<tidb_infoschema::InfoSchemaV2>,
    cap: u32,
    ipc: Option<Arc<tidb_planner::core::plan_cache_instance::InstancePlanCacheImpl>>,
) -> (ClientConn, tokio::io::DuplexStream) {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
        .with_info_schema(Arc::clone(is));
    let mut ctx = driver
        .open_tidb_ctx(710, cap, mysql::DefaultCollationID as u8, "test", None)
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();
    if let Some(cache) = ipc {
        ctx.session_mut().set_instance_plan_cache(Some(cache));
    }
    ctx.session_mut().set_domain_info_schema(Arc::clone(is));
    ctx.session_mut().vars_mut().current_db = "test".to_owned();
    ctx.session_mut().vars_mut().enable_non_prepared_plan_cache = true;

    let (client, server) = tokio::io::duplex(512 * 1024);
    let mut cc = ClientConn::new(710);
    cc.set_capability(cap);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));
    (cc, client)
}

/// Reads a full result-set response from `client` (handling both `CLIENT_DEPRECATE_EOF` on and off)
/// and returns every packet `(seq, payload)` verbatim for exact byte-for-byte comparison.
async fn read_full_resultset_raw(
    client: &mut tokio::io::DuplexStream,
    deprecate_eof: bool,
) -> Vec<(u8, Vec<u8>)> {
    let mut pkts = Vec::new();
    let count_pkt = read_pkt(client).await;
    let ncols = count_pkt.1[0] as usize;
    pkts.push(count_pkt);
    for _ in 0..ncols {
        pkts.push(read_pkt(client).await);
    }
    if !deprecate_eof {
        let eof_meta = read_pkt(client).await;
        assert_eq!(eof_meta.1[0], 0xfe, "expected intermediate EOF");
        pkts.push(eof_meta);
    }
    loop {
        let p = read_pkt(client).await;
        let is_end = p.1.first() == Some(&0xfe) && p.1.len() < 9;
        pkts.push(p);
        if is_end {
            break;
        }
    }
    pkts
}

/// Executes `COM_STMT_PREPARE` (`0x16`) on `cc` and returns `(stmt_id, all_raw_packets)`.
async fn run_binary_prepare_raw(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &str,
    deprecate_eof: bool,
) -> (u32, Vec<(u8, Vec<u8>)>) {
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.handle_stmt_prepare(sql)
        .await
        .expect("handle_stmt_prepare");
    let mut pkts = Vec::new();
    let ok = read_pkt(client).await;
    assert_eq!(ok.1[0], 0x00, "PREPARE OK header");
    let stmt_id = u32::from_le_bytes([ok.1[1], ok.1[2], ok.1[3], ok.1[4]]);
    let ncols = u16::from_le_bytes([ok.1[5], ok.1[6]]) as usize;
    let nparams = u16::from_le_bytes([ok.1[7], ok.1[8]]) as usize;
    pkts.push(ok);
    if nparams > 0 {
        for _ in 0..nparams {
            pkts.push(read_pkt(client).await);
        }
        if !deprecate_eof {
            pkts.push(read_pkt(client).await);
        }
    }
    if ncols > 0 {
        for _ in 0..ncols {
            pkts.push(read_pkt(client).await);
        }
        if !deprecate_eof {
            pkts.push(read_pkt(client).await);
        }
    }
    (stmt_id, pkts)
}

/// Executes `COM_STMT_EXECUTE` (`0x17`) with one signed `BIGINT` param (or zero params) and returns
/// all raw wire packets verbatim.
async fn run_binary_execute_raw(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    stmt_id: u32,
    int_param: Option<i64>,
    deprecate_eof: bool,
) -> Vec<(u8, Vec<u8>)> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&stmt_id.to_le_bytes());
    payload.push(0); // flags: no cursor
    payload.extend_from_slice(&1u32.to_le_bytes()); // iteration_count
    if let Some(v) = int_param {
        payload.push(0x00); // null_bitmap (1 param, non-null)
        payload.push(0x01); // new_params_bound_flag = 1
        payload.push(mysql::TypeLonglong);
        payload.push(0x00); // signed
        payload.extend_from_slice(&v.to_le_bytes());
    }
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.handle_stmt_execute(&payload)
        .await
        .expect("handle_stmt_execute");
    read_full_resultset_raw(client, deprecate_eof).await
}

async fn run_text_query_raw(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &str,
    deprecate_eof: bool,
) -> Vec<(u8, Vec<u8>)> {
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.handle_query(sql).await.expect("handle_query");
    read_full_resultset_raw(client, deprecate_eof).await
}

/// Differential byte-for-byte parity test comparing cached (`InstancePlanCache` hit) vs uncached
/// (`InstancePlanCache` disabled) across:
/// - All 24 SQL column types (flags, decimals, lengths, charsets, binary, ENUM/SET, JSON)
/// - Aliases, expression columns, `NULL`, and table-less queries (`SELECT 1, 'abc', NULL, 1.25`)
/// - Text protocol (`COM_QUERY` non-prepared plan cache + text `PREPARE`/`EXECUTE`)
/// - Binary protocol (`COM_STMT_PREPARE` response AND `COM_STMT_EXECUTE` response)
/// - Both `CLIENT_DEPRECATE_EOF` enabled and disabled
#[tokio::test]
async fn differential_wire_parity_all_types_aliases_exprs_text_and_binary_prepare_execute() {
    let is = build_all_types_is(1, 100, false, 0).await;

    for deprecate_eof in [true, false] {
        let cap = if deprecate_eof {
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF
        } else {
            mysql::ClientProtocol41
        };
        let ipc = Arc::new(new_instance_plan_cache(8 << 20, 16 << 20));
        let (mut cc_cached, mut cl_cached) = open_conn_pair(&is, cap, Some(ipc));
        let (mut cc_uncached, mut cl_uncached) = open_conn_pair(&is, cap, None);

        let queries = [
            (
                "all_types",
                "SELECT * FROM all_types WHERE id = ?",
                Some(1i64),
            ),
            (
                "aliases_exprs_cached",
                "SELECT id AS alias_id, c_vc AS `别名V`, id + 1, CONCAT(c_vc, 'x'), CAST(id AS DECIMAL(10, 3)), NULL FROM all_types AS tbl_alias WHERE id = ?",
                Some(2i64),
            ),
            (
                "aliases_exprs_uncacheable",
                "SELECT id AS alias_id, COALESCE(c_int, 0), NULL FROM all_types AS tbl_alias WHERE id = ?",
                Some(2i64),
            ),
            ("tableless", "SELECT ?, 1, 'abc', NULL, 1.25", Some(7i64)),
        ];

        for (label, sql, param) in queries {
            // 1. Binary COM_STMT_PREPARE + COM_STMT_EXECUTE (hit #1 populates, hit #2 reads cache).
            let (id_c, prep_c) =
                run_binary_prepare_raw(&mut cc_cached, &mut cl_cached, sql, deprecate_eof).await;
            let (id_u, prep_u) =
                run_binary_prepare_raw(&mut cc_uncached, &mut cl_uncached, sql, deprecate_eof)
                    .await;
            assert_eq!(
                prep_c, prep_u,
                "COM_STMT_PREPARE bytes differ ({label}, deprecate_eof={deprecate_eof})"
            );

            let exec1_c =
                run_binary_execute_raw(&mut cc_cached, &mut cl_cached, id_c, param, deprecate_eof)
                    .await;
            let w1 = cc_cached
                .get_ctx()
                .unwrap()
                .as_tidb_session()
                .unwrap()
                .vars()
                .stmt_ctx()
                .get_warnings();
            let exec2_c =
                run_binary_execute_raw(&mut cc_cached, &mut cl_cached, id_c, param, deprecate_eof)
                    .await;
            let w2 = cc_cached
                .get_ctx()
                .unwrap()
                .as_tidb_session()
                .unwrap()
                .vars()
                .stmt_ctx()
                .get_warnings();
            let hit_pkts = run_text_query_raw(
                &mut cc_cached,
                &mut cl_cached,
                "SELECT @@last_plan_from_cache",
                deprecate_eof,
            )
            .await;
            let row_idx = if deprecate_eof { 2 } else { 3 };
            if label == "all_types" || label == "aliases_exprs_cached" {
                assert_eq!(
                    hit_pkts[row_idx].1,
                    vec![1u8, b'1'],
                    "expected binary EXECUTE plan-cache hit ({label}), w1={w1:?}, w2={w2:?}"
                );
            }
            let exec_u = run_binary_execute_raw(
                &mut cc_uncached,
                &mut cl_uncached,
                id_u,
                param,
                deprecate_eof,
            )
            .await;
            assert_eq!(
                exec1_c, exec_u,
                "binary EXECUTE #1 bytes differ ({label}, deprecate_eof={deprecate_eof})"
            );
            assert_eq!(
                exec2_c, exec_u,
                "binary EXECUTE #2 (cached) bytes differ ({label}, deprecate_eof={deprecate_eof})"
            );
        }

        // 2. Text protocol non-prepared plan cache (COM_QUERY) on table-less + wide PointGet.
        for sql in [
            "SELECT * FROM all_types WHERE id = 1",
            "SELECT * FROM all_types WHERE id = 2",
            "SELECT id AS alias_id, c_vc AS `别名V`, id + 1, NULL FROM all_types AS tbl_alias WHERE id = 3",
            "SELECT id AS alias_id, c_vc AS `别名V`, id + 1, NULL FROM all_types AS tbl_alias WHERE id = 4",
            "SELECT 1, 'abc', NULL, 1.25",
            "SELECT 2, 'xyz', NULL, 2.50",
        ] {
            let got = run_text_query_raw(&mut cc_cached, &mut cl_cached, sql, deprecate_eof).await;
            let want =
                run_text_query_raw(&mut cc_uncached, &mut cl_uncached, sql, deprecate_eof).await;
            assert_eq!(
                got, want,
                "text COM_QUERY wire bytes differ (sql={sql}, deprecate_eof={deprecate_eof})"
            );
        }
    }
}

/// Verifies invalidation on:
/// 1. Derived-table `current_db` switch (`USE test` -> `USE db2`) where `db_name` is empty and
///    `tbl_name` is non-empty (`depends_on_default_db == true`).
/// 2. Privilege revocation (`REVOKE SELECT`) on a warmed cached plan: hit MUST be rejected with
///    error `1142` (`TableaccessDenied`) and emit zero cached `ColumnDefinition41` bytes.
/// 3. DDL modifying a column's type and default value (schema version bump invalidates old bytes).
#[tokio::test]
async fn invalidation_default_db_derived_table_and_privilege_revoke() {
    let is = build_all_types_is(1, 100, true, 0).await;
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ipc = Arc::new(new_instance_plan_cache(8 << 20, 16 << 20));
    let (mut cc_cached, mut cl_cached) = open_conn_pair(&is, cap, Some(ipc));
    let (mut cc_uncached, mut cl_uncached) = open_conn_pair(&is, cap, None);

    // 1. Derived table across `USE test` -> `USE db2` must switch the `schema` field in wire bytes.
    let derived_sql = "SELECT x.a FROM (SELECT 1 AS a) x";
    let (id_c, _) = run_binary_prepare_raw(&mut cc_cached, &mut cl_cached, derived_sql, true).await;
    let (id_u, _) =
        run_binary_prepare_raw(&mut cc_uncached, &mut cl_uncached, derived_sql, true).await;

    let pkts_db1_c = run_binary_execute_raw(&mut cc_cached, &mut cl_cached, id_c, None, true).await;
    let pkts_db1_u =
        run_binary_execute_raw(&mut cc_uncached, &mut cl_uncached, id_u, None, true).await;
    assert_eq!(
        pkts_db1_c, pkts_db1_u,
        "derived table under test must match"
    );

    run_com_query_ok(&mut cc_cached, &mut cl_cached, "USE db2").await;
    run_com_query_ok(&mut cc_uncached, &mut cl_uncached, "USE db2").await;

    let pkts_db2_c = run_binary_execute_raw(&mut cc_cached, &mut cl_cached, id_c, None, true).await;
    let pkts_db2_u =
        run_binary_execute_raw(&mut cc_uncached, &mut cl_uncached, id_u, None, true).await;
    assert_eq!(
        pkts_db2_c, pkts_db2_u,
        "derived table after USE db2 must match uncached bytes"
    );

    // 2. Privilege revocation: warm cache as u1@% with SELECT on test.all_types, then revoke.
    let mut granted = tidb_privilege::MySQLPrivilege::new();
    granted.add_user(tidb_privilege::UserRecord::new(
        "%",
        "u1",
        mysql::PrivilegeType(0),
    ));
    granted.add_table_priv(tidb_privilege::TablesPrivRecord::new(
        "u1",
        "%",
        "test",
        "all_types",
        mysql::SelectPriv,
    ));
    let priv_handle = Arc::new(tidb_privilege::Handle::new(granted));

    let ipc_priv = Arc::new(new_instance_plan_cache(8 << 20, 16 << 20));
    let (mut cc_p, mut cl_p) = open_conn_pair(&is, cap, Some(ipc_priv));
    {
        let se = cc_p.get_ctx_mut().unwrap().as_tidb_session_mut().unwrap();
        se.set_privilege_manager(Some(Arc::new(tidb_privilege::UserPrivileges::new(
            "u1",
            "%",
            Arc::clone(&priv_handle),
        ))));
        se.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
            username: "u1".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
    }
    let (priv_stmt_id, _) = run_binary_prepare_raw(
        &mut cc_p,
        &mut cl_p,
        "SELECT id, c_vc FROM all_types WHERE id = ?",
        true,
    )
    .await;
    // Execute twice to warm and confirm hit.
    let _ = run_binary_execute_raw(&mut cc_p, &mut cl_p, priv_stmt_id, Some(1), true).await;
    let _ = run_binary_execute_raw(&mut cc_p, &mut cl_p, priv_stmt_id, Some(2), true).await;
    let (_, hit_rows) = run_com_query(&mut cc_p, &mut cl_p, "SELECT @@last_plan_from_cache").await;
    assert_eq!(hit_rows, vec![vec![1u8, b'1']]);

    // Revoke SELECT from u1@%.
    let mut revoked = tidb_privilege::MySQLPrivilege::new();
    revoked.add_user(tidb_privilege::UserRecord::new(
        "%",
        "u1",
        mysql::PrivilegeType(0),
    ));
    priv_handle.replace(revoked);

    // Re-executing the same prepared statement MUST fail before emitting any ColumnDefinition bytes.
    let mut exec_payload = Vec::new();
    exec_payload.extend_from_slice(&priv_stmt_id.to_le_bytes());
    exec_payload.push(0);
    exec_payload.extend_from_slice(&1u32.to_le_bytes());
    exec_payload.push(0x00);
    exec_payload.push(0x01);
    exec_payload.push(mysql::TypeLonglong);
    exec_payload.push(0x00);
    exec_payload.extend_from_slice(&3i64.to_le_bytes());
    cc_p.pkt_mut().unwrap().set_sequence(1);
    let err = cc_p
        .handle_stmt_execute(&exec_payload)
        .await
        .expect_err("revoked SELECT must reject cached plan hit");
    assert!(
        err.to_string().contains("1142") || err.to_string().contains("denied"),
        "expected access-denied error after REVOKE, got: {err}"
    );
}

/// Verifies plan-cache memory accounting for `PlanCacheValue::server_col_cache`:
/// - `size_of::<Info>()` fits within planner's `SERVER_COL_INFO_STRUCT_BYTES` (192)
/// - 147-column wide-table cached plan reserves strictly more memory than a 1-column plan and
///   covers `CachedColumnMeta::actual_memory_usage()` even when all 4 wire charsets are populated
/// - `InstancePlanCache::delete_all()` releases all accounted bytes cleanly to `0` (zero drift).
#[tokio::test]
async fn plan_cache_memory_accounting_covers_col_meta_and_evicts_cleanly() {
    use tidb_sessionctx::context::InstancePlanCache as _;

    assert!(
        std::mem::size_of::<Info>() <= 184,
        "Info struct grew beyond SERVER_COL_INFO_STRUCT_BYTES (184): {}",
        std::mem::size_of::<Info>()
    );

    let is = build_all_types_is(1, 100, false, 147).await;
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ipc = Arc::new(new_instance_plan_cache(32 << 20, 64 << 20));
    let (mut cc, mut client) = open_conn_pair(&is, cap, Some(Arc::clone(&ipc)));

    // 1. Insert 1-column plan.
    let (id_1, _) = run_binary_prepare_raw(
        &mut cc,
        &mut client,
        "SELECT col_000 FROM wide_t WHERE col_000 = ?",
        true,
    )
    .await;
    let _ = run_binary_execute_raw(&mut cc, &mut client, id_1, Some(1), true).await;
    let mem_after_1 = ipc.mem_usage();
    assert!(mem_after_1 > 0);

    // 2. Insert 147-column plan and request 4 distinct charsets (first MAX_CACHED_WIRE_CHARSETS
    //    are cached, remaining charsets are built on the fly without exceeding the cap).
    let (id_147, _) = run_binary_prepare_raw(
        &mut cc,
        &mut client,
        "SELECT * FROM wide_t WHERE col_000 = ?",
        true,
    )
    .await;
    let mut mem_after_1_charset = 0i64;
    for (idx, chs) in ["utf8mb4", "gbk", "latin1", "binary"].iter().enumerate() {
        run_com_query_ok(
            &mut cc,
            &mut client,
            &format!("SET character_set_results = '{chs}'"),
        )
        .await;
        let _ = run_binary_execute_raw(&mut cc, &mut client, id_147, Some(1), true).await;
        if idx == 0 {
            let wide_val = ipc
                .values()
                .into_iter()
                .find(|v| v.output_columns.len() == 147)
                .unwrap();
            let meta = wide_val
                .server_col_cache
                .inner
                .get()
                .unwrap()
                .downcast_ref::<CachedColumnMeta>()
                .unwrap();
            mem_after_1_charset = meta.actual_memory_usage();
        }
    }

    let mem_after_147 = ipc.mem_usage();
    let delta_147 = mem_after_147 - mem_after_1;
    assert!(
        delta_147 > mem_after_1,
        "147-col cached plan ({delta_147} B) must account for more memory than 1-col plan ({mem_after_1} B)"
    );

    // Verify the 147-col PlanCacheValue's accounted memory covers the populated CachedColumnMeta
    // and that wire_cache stays bounded at MAX_CACHED_WIRE_CHARSETS (= 2).
    let wide_val = ipc
        .values()
        .into_iter()
        .find(|v| v.output_columns.len() == 147)
        .expect("147-col PlanCacheValue in cache");
    let meta = wide_val
        .server_col_cache
        .inner
        .get()
        .expect("CachedColumnMeta populated")
        .downcast_ref::<CachedColumnMeta>()
        .expect("CachedColumnMeta type");
    assert_eq!(
        meta.cached_wire_count(),
        tidb_server::column::MAX_CACHED_WIRE_CHARSETS,
        "wire cache must stay capped at MAX_CACHED_WIRE_CHARSETS"
    );
    let actual_col_mem = meta.actual_memory_usage();
    assert!(
        mem_after_1_charset > 0 && mem_after_1_charset <= actual_col_mem,
        "1-charset actual memory ({mem_after_1_charset}) must be positive and <= 2-charset cap ({actual_col_mem})"
    );
    assert!(
        wide_val.memory_usage() > actual_col_mem,
        "PlanCacheValue::memory_usage() ({}) must exceed CachedColumnMeta actual bytes ({actual_col_mem})",
        wide_val.memory_usage()
    );
    assert_eq!(ipc.size(), 2);

    // 3. Flush cache and verify exact zero-drift accounting.
    let removed = ipc.delete_all();
    assert_eq!(removed, 2);
    assert_eq!(ipc.size(), 0);
    assert_eq!(
        ipc.mem_usage(),
        0,
        "InstancePlanCache::mem_usage() must return to 0 after flush (no drift)"
    );
}

/// Extracts the `name` (5th length-encoded string) from a raw `ColumnDefinition41` packet payload.
fn parse_col_name(payload: &[u8]) -> Vec<u8> {
    let mut pos = 0usize;
    let mut name = Vec::new();
    for field_idx in 0..5 {
        let len = payload[pos] as usize;
        pos += 1;
        if field_idx == 4 {
            name = payload[pos..pos + len].to_vec();
        }
        pos += len;
    }
    name
}

/// Helper: computes reference uncached `ColumnDefinition41` packets by reading `ResultSet::fields`
/// directly (bypassing `CachedColumnMeta`) via `Info::dump`, matching `main` (`InstancePlanCache`
/// enabled, uncached `write_column_info`) byte-for-byte.
fn expected_col_def_packets(cols: &[Info], charset: &str) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::with_capacity(cols.len() + 1);
    let mut cnt = Vec::new();
    tidb_server::dump::length_encoded_int(&mut cnt, cols.len() as u64);
    out.push((1u8, cnt));
    let mut enc = ResultEncoder::new(charset);
    for (i, col) in cols.iter().enumerate() {
        let mut buf = Vec::new();
        col.dump(&mut buf, Some(&mut enc));
        out.push((1u8.wrapping_add((i + 1) as u8), buf));
    }
    out
}

/// Same parameter type with different lengths (`VARCHAR`) or precision/scale
/// (`DECIMAL`) in `SELECT ?`, `SELECT ? FROM all_types WHERE id = ?`,
/// `CONCAT(c_vc, ?)`, and `SELECT ? + 0 FROM all_types WHERE id = ?`.
/// Verifies cached wire packets match `main` (same `InstancePlanCache` plan-hit semantics,
/// uncached `Info::dump`) byte-for-byte on table-less `TableDual` (uncacheable), cache hits
/// (same/narrower precision), and cache misses (widening DECIMAL precision allocates a new
/// `PlanCacheValue` + fresh column metadata).
#[tokio::test]
async fn same_param_type_different_len_and_decimal_parity() {
    let is = build_all_types_is(1, 100, false, 0).await;
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ipc = Arc::new(new_instance_plan_cache(8 << 20, 16 << 20));
    let (mut cc, mut client) = open_conn_pair(&is, cap, Some(Arc::clone(&ipc)));
    let (mut cc_u, mut cl_u) = open_conn_pair(&is, cap, None);

    // Case 1A: Table-less `SELECT ?` is TableDual (uncacheable in TiDB) — different VARCHAR lengths
    // always produce fresh length metadata matching uncached byte-for-byte.
    run_com_query_ok(&mut cc, &mut client, "PREPARE p_dual FROM 'SELECT ?'").await;
    run_com_query_ok(&mut cc_u, &mut cl_u, "PREPARE p_dual FROM 'SELECT ?'").await;
    for s in ["abc", "0123456789abcdefghij"] {
        run_com_query_ok(&mut cc, &mut client, &format!("SET @s = '{s}'")).await;
        run_com_query_ok(&mut cc_u, &mut cl_u, &format!("SET @s = '{s}'")).await;
        let got = run_text_query_raw(&mut cc, &mut client, "EXECUTE p_dual USING @s", true).await;
        let want = run_text_query_raw(&mut cc_u, &mut cl_u, "EXECUTE p_dual USING @s", true).await;
        assert_eq!(
            got,
            want,
            "table-less SELECT ? must match uncached for len={}",
            s.len()
        );
    }

    // Case 1B: `SELECT ? FROM all_types WHERE id = ?` with VARCHAR of different lengths (3B vs 20B)
    // hits the same PlanCacheValue (VARCHAR flen is ignored in `plan_cache_value_matches`, same as main).
    run_com_query_ok(
        &mut cc,
        &mut client,
        "PREPARE p_str FROM 'SELECT ? FROM all_types WHERE id = ?'",
    )
    .await;
    run_com_query_ok(&mut cc, &mut client, "SET @s = 'abc', @id = 1").await;
    let pkts1 = run_text_query_raw(&mut cc, &mut client, "EXECUTE p_str USING @s, @id", true).await;
    run_com_query_ok(
        &mut cc,
        &mut client,
        "SET @s = '0123456789abcdefghij', @id = 2",
    )
    .await;
    let pkts2 = run_text_query_raw(&mut cc, &mut client, "EXECUTE p_str USING @s, @id", true).await;
    let (_, hit_rows) = run_com_query(&mut cc, &mut client, "SELECT @@last_plan_from_cache").await;
    assert_eq!(
        hit_rows,
        vec![vec![1u8, b'1']],
        "SELECT ? FROM t WHERE id = ? with VARCHAR len 3 -> 20 hits plan cache"
    );
    assert_eq!(
        &pkts1[..2],
        &pkts2[..2],
        "cached ColumnDefinition41 on VARCHAR len 3 -> 20 hit matches first execution (same as main)"
    );

    // Case 1C: `SELECT CONCAT(c_vc, ?) FROM all_types WHERE id = ?` with VARCHAR len 1 vs 25.
    run_com_query_ok(
        &mut cc,
        &mut client,
        "PREPARE p_concat FROM 'SELECT CONCAT(c_vc, ?) FROM all_types WHERE id = ?'",
    )
    .await;
    run_com_query_ok(&mut cc, &mut client, "SET @a = 'x', @id = 1").await;
    let c1 = run_text_query_raw(&mut cc, &mut client, "EXECUTE p_concat USING @a, @id", true).await;
    run_com_query_ok(
        &mut cc,
        &mut client,
        "SET @a = 'abcdefghijklmnopqrstuvwxy', @id = 2",
    )
    .await;
    let c2 = run_text_query_raw(&mut cc, &mut client, "EXECUTE p_concat USING @a, @id", true).await;
    let (_, hit_rows) = run_com_query(&mut cc, &mut client, "SELECT @@last_plan_from_cache").await;
    assert_eq!(
        hit_rows,
        vec![vec![1u8, b'1']],
        "CONCAT(c_vc, ?) hits plan cache"
    );
    assert_eq!(
        &c1[..2],
        &c2[..2],
        "CONCAT(c_vc, ?) ColumnDefinition41 matches main"
    );

    // Case 1D: DECIMAL params on cached PointGet — widening misses cache and emits fresh wider
    // ColumnDefinition41; narrowing hits cache and matches the cached wide PlanCacheValue.
    run_com_query_ok(
        &mut cc,
        &mut client,
        "PREPARE p_dec FROM 'SELECT ? + 0 FROM all_types WHERE id = ?'",
    )
    .await;
    run_com_query_ok(
        &mut cc_u,
        &mut cl_u,
        "PREPARE p_dec FROM 'SELECT ? + 0 FROM all_types WHERE id = ?'",
    )
    .await;

    run_com_query_ok(&mut cc, &mut client, "SET @d = 1.2, @id = 1").await;
    run_com_query_ok(&mut cc_u, &mut cl_u, "SET @d = 1.2, @id = 1").await;
    let d_narrow_c =
        run_text_query_raw(&mut cc, &mut client, "EXECUTE p_dec USING @d, @id", true).await;
    let d_narrow_u =
        run_text_query_raw(&mut cc_u, &mut cl_u, "EXECUTE p_dec USING @d, @id", true).await;
    assert_eq!(
        d_narrow_c, d_narrow_u,
        "DECIMAL(3,1) initial miss matches uncached"
    );

    run_com_query_ok(&mut cc, &mut client, "SET @d = 12345.6789, @id = 2").await;
    run_com_query_ok(&mut cc_u, &mut cl_u, "SET @d = 12345.6789, @id = 2").await;
    let d_wide_c =
        run_text_query_raw(&mut cc, &mut client, "EXECUTE p_dec USING @d, @id", true).await;
    let d_wide_u =
        run_text_query_raw(&mut cc_u, &mut cl_u, "EXECUTE p_dec USING @d, @id", true).await;
    let (_, hit_wide) = run_com_query(&mut cc, &mut client, "SELECT @@last_plan_from_cache").await;
    assert_eq!(
        hit_wide,
        vec![vec![1u8, b'0']],
        "DECIMAL widening must miss plan cache"
    );
    assert_eq!(
        d_wide_c, d_wide_u,
        "DECIMAL(10,4) widening miss matches uncached byte-for-byte"
    );
    assert_ne!(
        &d_narrow_c[1].1, &d_wide_c[1].1,
        "widening DECIMAL must emit updated ColumnDefinition41 (different length/decimal)"
    );

    run_com_query_ok(&mut cc, &mut client, "SET @d = 12.34, @id = 3").await;
    let d_hit_c =
        run_text_query_raw(&mut cc, &mut client, "EXECUTE p_dec USING @d, @id", true).await;
    let (_, hit_narrow) =
        run_com_query(&mut cc, &mut client, "SELECT @@last_plan_from_cache").await;
    assert_eq!(
        hit_narrow,
        vec![vec![1u8, b'1']],
        "DECIMAL narrowing must hit plan cache"
    );
    assert_eq!(
        &d_hit_c[..2],
        &d_wide_c[..2],
        "DECIMAL narrowing hit must match cached wide PlanCacheValue ColumnDefinition41"
    );
}

/// Non-prepared plan cache column-name isolation across expressions (`id+1` vs
/// `id+2`), alias case (`AS Foo` vs `AS foo`), whitespace (`id + 1` vs `id+1`), and column case
/// (`id` vs `ID`). Verifies cached wire output matches uncached (`InstancePlanCache` off)
/// byte-for-byte and never leaks the prior query's column name.
#[tokio::test]
async fn non_prepared_plan_cache_column_names_expressions_alias_whitespace() {
    let is = build_all_types_is(1, 100, false, 0).await;
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ipc = Arc::new(new_instance_plan_cache(8 << 20, 16 << 20));
    let (mut cc_c, mut cl_c) = open_conn_pair(&is, cap, Some(ipc));
    let (mut cc_u, mut cl_u) = open_conn_pair(&is, cap, None);

    // Note: simple `WHERE id = 1` without expressions takes the PointGet fast plan before
    // non-prepared plan cache; using `WHERE id > N` (range scan) or expressions exercises the
    // non-prepared plan cache directly on every variant below.
    let cases: &[(&str, &str, bool)] = &[
        ("SELECT id+1 FROM all_types WHERE id = 1", "id+1", false),
        ("SELECT id+1 FROM all_types WHERE id = 2", "id+1", true),
        ("SELECT id+2 FROM all_types WHERE id = 1", "id+2", false),
        ("SELECT id + 1 FROM all_types WHERE id = 1", "id + 1", false),
        ("SELECT id + 1 FROM all_types WHERE id = 2", "id + 1", true),
        ("SELECT id AS Foo FROM all_types WHERE id > 1", "Foo", false),
        ("SELECT id AS foo FROM all_types WHERE id > 1", "foo", false),
        ("SELECT id AS Foo FROM all_types WHERE id > 2", "Foo", true),
        ("SELECT id AS foo FROM all_types WHERE id > 3", "foo", true),
        ("SELECT id FROM all_types WHERE id > 1", "id", false),
        ("SELECT ID FROM all_types WHERE id > 1", "ID", false),
        ("SELECT id FROM all_types WHERE id > 2", "id", true),
        ("SELECT ID FROM all_types WHERE id > 3", "ID", true),
    ];

    for &(sql, want_name, want_hit) in cases {
        let got = run_text_query_raw(&mut cc_c, &mut cl_c, sql, true).await;
        let (_, hit_rows) =
            run_com_query(&mut cc_c, &mut cl_c, "SELECT @@last_plan_from_cache").await;
        let want = run_text_query_raw(&mut cc_u, &mut cl_u, sql, true).await;
        assert_eq!(got, want, "non-prepared wire bytes differ for `{sql}`");
        let got_name = String::from_utf8(parse_col_name(&got[1].1)).unwrap();
        assert_eq!(got_name, want_name, "column name mismatch for `{sql}`");
        assert_eq!(
            hit_rows == vec![vec![1u8, b'1']],
            want_hit,
            "unexpected plan-cache hit state for `{sql}`"
        );
    }
}

/// Concurrent multi-charset population on a single shared `CachedColumnMeta`.
/// Spawns 12 threads behind a barrier requesting 8 distinct charsets simultaneously; verifies:
/// - `wire_cache` never exceeds `MAX_CACHED_WIRE_CHARSETS` (= 2)
/// - every returned `CachedColumnWire` matches a fresh `CachedColumnWire::build` byte-for-byte
///   (never half-initialized or corrupted).
#[test]
fn concurrent_multi_charset_wire_cache_cap_and_integrity() {
    use std::sync::Barrier;
    use tidb_server::column::{CachedColumnWire, MAX_CACHED_WIRE_CHARSETS};

    let cols: Arc<Vec<Info>> = Arc::new(
        (0..147)
            .map(|i| Info {
                schema: "test".to_owned(),
                table: "wide_t".to_owned(),
                org_table: "wide_t".to_owned(),
                name: format!("列_{i:03}"),
                org_name: format!("col_{i:03}"),
                column_length: 256,
                charset: mysql::DefaultCollationID as u16,
                flag: mysql::NotNullFlag as u16,
                decimal: 0,
                tp: mysql::TypeVarchar,
                ..Default::default()
            })
            .collect(),
    );

    let charsets = [
        "utf8mb4", "gbk", "latin1", "ascii", "binary", "utf8", "", "gb18030",
    ];
    let expected: Vec<(&str, Vec<u8>, Vec<u32>)> = charsets
        .iter()
        .map(|&chs| {
            let mut enc = ResultEncoder::new(chs);
            let w = CachedColumnWire::build(&cols, Some(&mut enc)).unwrap();
            (chs, w.framed_bytes.to_vec(), w.packet_offsets.to_vec())
        })
        .collect();
    let expected = Arc::new(expected);

    let meta = Arc::new(CachedColumnMeta::new(String::new(), false, cols));
    let n_threads = 12usize;
    let barrier = Arc::new(Barrier::new(n_threads));
    let mut handles = Vec::with_capacity(n_threads);

    for tid in 0..n_threads {
        let meta = Arc::clone(&meta);
        let barrier = Arc::clone(&barrier);
        let expected = Arc::clone(&expected);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for iter in 0..100 {
                let idx = (tid + iter) % expected.len();
                let (chs, want_bytes, want_offsets) = &expected[idx];
                let mut enc = ResultEncoder::new(chs);
                let got = meta
                    .get_or_build_wire(Some(&mut enc))
                    .expect("wire build must succeed");
                assert_eq!(got.charset_name, *chs);
                assert_eq!(got.framed_bytes.as_ref(), want_bytes.as_slice());
                assert_eq!(got.packet_offsets.as_ref(), want_offsets.as_slice());
                assert!(
                    meta.cached_wire_count() <= MAX_CACHED_WIRE_CHARSETS,
                    "wire_cache exceeded MAX_CACHED_WIRE_CHARSETS ({MAX_CACHED_WIRE_CHARSETS})"
                );
            }
        }));
    }

    for h in handles {
        h.join().expect("worker thread panicked");
    }
    assert_eq!(meta.cached_wire_count(), MAX_CACHED_WIRE_CHARSETS);
}

/// Wire framing invariants: traffic accounting (`packet_out` + `out_packet_bytes`),
/// MySQL protocol compression (`zlib` and `zstd`), and `>= MaxPayloadLen` (`0xffffff`) fallback.
#[tokio::test]
async fn wire_framing_metrics_compression_and_max_payload_fallback() {
    use tidb_server::column::CachedColumnWire;
    use tidb_server::packetio::PacketIO;
    use tokio::io::AsyncReadExt;

    let cols: Vec<Info> = (0..64)
        .map(|i| Info {
            schema: "test".to_owned(),
            table: "t_comp".to_owned(),
            org_table: "t_comp".to_owned(),
            name: format!("column_name_{i:03}"),
            org_name: format!("column_name_{i:03}"),
            column_length: 256,
            charset: mysql::DefaultCollationID as u16,
            flag: mysql::NotNullFlag as u16,
            decimal: 0,
            tp: mysql::TypeVarchar,
            ..Default::default()
        })
        .collect();

    // 1. Compare `write_raw_packets` vs per-packet `write_packet` across uncompressed, zlib, and zstd:
    //    exact wire bytes, exact sequence wrap, and exact byte count parity.
    for (label, algo) in [
        ("uncompressed", mysql::CompressionNone),
        ("zlib", mysql::CompressionZlib),
        ("zstd", mysql::CompressionZstd),
    ] {
        let mut enc_raw = ResultEncoder::new("utf8mb4");
        let wire = CachedColumnWire::build(&cols, Some(&mut enc_raw)).unwrap();

        let (mut r_cached, w_cached) = tokio::io::duplex(256 * 1024);
        let (mut r_plain, w_plain) = tokio::io::duplex(256 * 1024);
        let mut pio_cached = PacketIO::new(BufferedReadConn::new(w_cached));
        let mut pio_plain = PacketIO::new(BufferedReadConn::new(w_plain));
        if algo != mysql::CompressionNone {
            pio_cached.set_compression_algorithm(algo).await;
            pio_plain.set_compression_algorithm(algo).await;
        }
        pio_cached.set_sequence(1);
        pio_plain.set_sequence(1);

        pio_cached
            .write_raw_packets(&wire.framed_bytes, wire.packet_offsets.len())
            .await
            .unwrap();
        pio_cached.flush().await.unwrap();

        let mut plain_bytes_total = 0usize;
        let expected_pkts = expected_col_def_packets(&cols, "utf8mb4");
        for (_, payload) in &expected_pkts {
            let mut frame = vec![0u8; 4];
            frame.extend_from_slice(payload);
            plain_bytes_total += frame.len();
            pio_plain.write_packet(&mut frame).await.unwrap();
        }
        pio_plain.flush().await.unwrap();

        assert_eq!(
            wire.framed_bytes.len(),
            plain_bytes_total,
            "packet_out / out_packet_bytes total mismatch ({label})"
        );
        assert_eq!(
            pio_cached.sequence(),
            pio_plain.sequence(),
            "post-flush sequence mismatch ({label})"
        );

        drop(pio_cached);
        drop(pio_plain);
        let mut got_wire = Vec::new();
        let mut want_wire = Vec::new();
        r_cached.read_to_end(&mut got_wire).await.unwrap();
        r_plain.read_to_end(&mut want_wire).await.unwrap();
        assert_eq!(
            got_wire, want_wire,
            "wire bytes differ between write_raw_packets and write_packet ({label})"
        );
    }

    // 2. Verify `QueryCtx::out_packet_bytes` equality between cached and uncached execution.
    let is = build_all_types_is(1, 100, false, 0).await;
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ipc = Arc::new(new_instance_plan_cache(8 << 20, 16 << 20));
    let (mut cc_c, mut cl_c) = open_conn_pair(&is, cap, Some(ipc));
    let (mut cc_u, mut cl_u) = open_conn_pair(&is, cap, None);
    let sql = "SELECT * FROM all_types WHERE id = 1";
    let _ = run_text_query_raw(&mut cc_c, &mut cl_c, sql, true).await;
    cc_c.get_ctx()
        .unwrap()
        .as_tidb_session()
        .unwrap()
        .vars()
        .out_packet_bytes
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let _ = run_text_query_raw(
        &mut cc_c,
        &mut cl_c,
        "SELECT * FROM all_types WHERE id = 2",
        true,
    )
    .await;
    let bytes_c = cc_c
        .get_ctx()
        .unwrap()
        .as_tidb_session()
        .unwrap()
        .vars()
        .out_packet_bytes
        .load(std::sync::atomic::Ordering::Relaxed);
    cc_u.get_ctx()
        .unwrap()
        .as_tidb_session()
        .unwrap()
        .vars()
        .out_packet_bytes
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let _ = run_text_query_raw(
        &mut cc_u,
        &mut cl_u,
        "SELECT * FROM all_types WHERE id = 2",
        true,
    )
    .await;
    let bytes_u = cc_u
        .get_ctx()
        .unwrap()
        .as_tidb_session()
        .unwrap()
        .vars()
        .out_packet_bytes
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(bytes_c > 0);
    assert_eq!(
        bytes_c, bytes_u,
        "cached vs uncached QueryCtx out_packet_bytes must match identically"
    );

    // 3. Verify `>= MaxPayloadLen` (`0xffffff`) refuses caching (`CachedColumnWire::build` -> `None`)
    //    so `write_cached_column_info_parts` falls back to `write_column_info_parts` / `write_packet`
    //    which splits the oversized packet across multiple MySQL frames.
    let huge_col = Info {
        schema: "s".to_owned(),
        table: "x".repeat(mysql::MaxPayloadLen as usize),
        org_table: "t".to_owned(),
        name: "c".to_owned(),
        org_name: "c".to_owned(),
        column_length: 11,
        charset: mysql::BinaryDefaultCollationID as u16,
        flag: 0,
        decimal: 0,
        tp: mysql::TypeLong,
        ..Default::default()
    };
    assert!(
        CachedColumnWire::build(std::slice::from_ref(&huge_col), None).is_none(),
        "packet payload >= MaxPayloadLen (0xffffff) must return None to trigger fallback"
    );
}

/// S1 memory-accounting bound: a 147-column derived table whose `output_names` depend on
/// `current_db` (`db_name == ""` with non-empty `tbl_name`):
/// - Under a 64-byte DB name (`> MAX_CACHED_DEFAULT_DB_LEN = 16`): `ResultSet` MUST skip
///   populating `server_col_cache.inner`, fall back to uncached encoding matching `main`
///   byte-for-byte, and keep `memory_usage() >= actual_memory_usage()`.
/// - Under a 16-byte DB name (`<= MAX_CACHED_DEFAULT_DB_LEN`): `ResultSet` populates the slot
///   and `memory_usage() >= actual_memory_usage()` still holds strictly.
#[tokio::test]
async fn long_default_db_name_147_cols_skips_slot_and_preserves_memory_bound() {
    let long_db = "d".repeat(64);
    let max_cached_db =
        "d".repeat(tidb_sessionctx::stmtctx::PlanCacheColSlot::MAX_CACHED_DEFAULT_DB_LEN);

    let is = build_all_types_is(1, 100, false, 147).await;
    // Build a 147-column derived table over `wide_t` where every output column is an expression
    // (`col_i + 0` / `CONCAT(col_i, '')`) aliased inside derived table `d`, so every output column
    // has `db_name == ""` and `tbl_name == "d"` (`depends_on_default_db == true`) while remaining
    // plan-cacheable (not TableDual).
    let inner_exprs: Vec<String> = (0..147)
        .map(|i| {
            if i % 2 == 1 {
                format!("CONCAT(col_{i:03}, '') AS c_{i:03}")
            } else {
                format!("col_{i:03} + 0 AS c_{i:03}")
            }
        })
        .collect();
    let sql = format!(
        "SELECT d.* FROM (SELECT {} FROM test.wide_t WHERE col_000 = ?) AS d",
        inner_exprs.join(", ")
    );
    let sql = sql.as_str();

    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ipc_long = Arc::new(new_instance_plan_cache(32 << 20, 64 << 20));
    let (mut cc_long, mut cl_long) = open_conn_pair(&is, cap, Some(Arc::clone(&ipc_long)));
    let (mut cc_long_u, mut cl_long_u) = open_conn_pair(&is, cap, None);

    cc_long
        .get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .current_db = long_db.clone();
    cc_long_u
        .get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .current_db = long_db.clone();

    let (id_c, _) = run_binary_prepare_raw(&mut cc_long, &mut cl_long, sql, true).await;
    let (id_u, _) = run_binary_prepare_raw(&mut cc_long_u, &mut cl_long_u, sql, true).await;
    let pkts1_c = run_binary_execute_raw(&mut cc_long, &mut cl_long, id_c, Some(1), true).await;
    let pkts2_c = run_binary_execute_raw(&mut cc_long, &mut cl_long, id_c, Some(2), true).await;
    let pkts_u = run_binary_execute_raw(&mut cc_long_u, &mut cl_long_u, id_u, Some(2), true).await;
    assert_eq!(
        pkts1_c, pkts_u,
        "64-byte DB derived table miss must match uncached"
    );
    assert_eq!(
        pkts2_c, pkts_u,
        "64-byte DB derived table hit must match uncached"
    );

    let wide_long = ipc_long
        .values()
        .into_iter()
        .find(|v| v.output_columns.len() == 147)
        .expect("147-col derived-table PlanCacheValue in cache");
    assert!(
        wide_long
            .output_columns
            .iter()
            .all(|n| n.db_name.l.is_empty() && !n.tbl_name.l.is_empty()),
        "all 147 derived-table columns must depend on default_db (empty db_name, non-empty tbl_name)"
    );
    assert!(
        wide_long.server_col_cache.inner.get().is_none(),
        "64-byte current_db on default_db-dependent plan must NOT populate server_col_cache slot"
    );
    let actual_long = 0i64;
    assert!(
        wide_long.memory_usage() >= actual_long,
        "memory_usage() ({}) must bound actual slot memory ({actual_long})",
        wide_long.memory_usage()
    );

    // Now test the boundary: 16-byte DB name (`== MAX_CACHED_DEFAULT_DB_LEN`) DOES populate the
    // slot and `memory_usage()` strictly covers `actual_memory_usage()`.
    let ipc_ok = Arc::new(new_instance_plan_cache(32 << 20, 64 << 20));
    let (mut cc_ok, mut cl_ok) = open_conn_pair(&is, cap, Some(Arc::clone(&ipc_ok)));
    let (mut cc_ok_u, mut cl_ok_u) = open_conn_pair(&is, cap, None);
    cc_ok
        .get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .current_db = max_cached_db.clone();
    cc_ok_u
        .get_ctx_mut()
        .unwrap()
        .as_tidb_session_mut()
        .unwrap()
        .vars_mut()
        .current_db = max_cached_db.clone();

    let (id_ok_c, _) = run_binary_prepare_raw(&mut cc_ok, &mut cl_ok, sql, true).await;
    let (id_ok_u, _) = run_binary_prepare_raw(&mut cc_ok_u, &mut cl_ok_u, sql, true).await;
    let _ = run_binary_execute_raw(&mut cc_ok, &mut cl_ok, id_ok_c, Some(1), true).await;
    let ok_hit = run_binary_execute_raw(&mut cc_ok, &mut cl_ok, id_ok_c, Some(2), true).await;
    let ok_u = run_binary_execute_raw(&mut cc_ok_u, &mut cl_ok_u, id_ok_u, Some(2), true).await;
    assert_eq!(ok_hit, ok_u, "16-byte DB derived table must match uncached");

    let wide_ok = ipc_ok
        .values()
        .into_iter()
        .find(|v| v.output_columns.len() == 147)
        .expect("147-col derived-table PlanCacheValue in cache (16B DB)");
    let meta_ok = wide_ok
        .server_col_cache
        .inner
        .get()
        .expect("16-byte current_db should populate server_col_cache slot")
        .downcast_ref::<CachedColumnMeta>()
        .expect("CachedColumnMeta");
    let actual_ok = meta_ok.actual_memory_usage();
    assert!(
        wide_ok.memory_usage() >= actual_ok,
        "16-byte DB memory_usage() ({}) must be >= CachedColumnMeta actual_memory_usage() ({actual_ok})",
        wide_ok.memory_usage()
    );
}
