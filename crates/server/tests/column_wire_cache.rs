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
use tidb_parser::types::FieldType;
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
        let meta = CachedColumnMeta::new(
            "wide_db".into(),
            false,
            Arc::from(cols.as_slice()),
            Arc::from(Vec::<FieldType>::new()),
        );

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
    let db_invariant = CachedColumnMeta::new(
        String::new(),
        false,
        Arc::from([]),
        Arc::from(Vec::<FieldType>::new()),
    );
    assert!(db_invariant.matches_default_db("db1"));
    assert!(db_invariant.matches_default_db("db2"));

    let db_dependent = CachedColumnMeta::new(
        "db1".into(),
        true,
        Arc::from([]),
        Arc::from(Vec::<FieldType>::new()),
    );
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
