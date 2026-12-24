//! Plan-cache drop-bytes memory-accounting accuracy test with populated `tidb-server`
//! `CachedColumnMeta` + `CachedColumnWire` (`#658` Item 2).
//!
//! Mirrors `tidb-session`'s `plan_cache_entry_memory_is_what_its_drop_frees` using the same
//! `CountingAlloc` tracking allocator, verifying that when the lazy `server_col_cache` slot is
//! actually populated through `ClientConn`, `PlanCacheValue::memory_usage()` stays within 10%
//! of the actual bytes freed on drop for both a 1-column narrow table and a 147-column wide table.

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
use tidb_server::column::CachedColumnMeta;
use tidb_server::conn::ClientConn;
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_sessionctx::context::InstancePlanCache as _;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::field_type::new_field_type;
use tokio::io::AsyncReadExt;

struct CountingAlloc;

thread_local! {
    static FREED: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

// SAFETY: forwards every call to the system allocator unchanged.
#[allow(unsafe_code)]
unsafe impl std::alloc::GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        // SAFETY: the caller's contract is the system allocator's.
        unsafe { std::alloc::System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        let _ = FREED.try_with(|f| {
            if let Some(n) = f.get() {
                f.set(Some(n + layout.size() as u64));
            }
        });
        // SAFETY: the caller's contract is the system allocator's.
        unsafe { std::alloc::System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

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
        "drop-mem-mock".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 100 }) })
    }
    fn name(&self) -> String {
        "drop-mem-mock".into()
    }
    fn describe(&self) -> String {
        "drop-mem-mock".into()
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

async fn read_pkt(client: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    client.read_exact(&mut hdr).await.unwrap();
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let mut body = vec![0u8; len];
    if len > 0 {
        client.read_exact(&mut body).await.unwrap();
    }
    (hdr[3], body)
}

async fn run_prepare_and_execute_one(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &str,
) {
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.handle_stmt_prepare(sql).await.unwrap();
    let ok = read_pkt(client).await;
    assert_eq!(ok.1[0], 0x00);
    let stmt_id = u32::from_le_bytes([ok.1[1], ok.1[2], ok.1[3], ok.1[4]]);
    let ncols = u16::from_le_bytes([ok.1[5], ok.1[6]]) as usize;
    let nparams = u16::from_le_bytes([ok.1[7], ok.1[8]]) as usize;
    for _ in 0..nparams {
        let _ = read_pkt(client).await;
    }
    for _ in 0..ncols {
        let _ = read_pkt(client).await;
    }

    let mut payload = Vec::new();
    payload.extend_from_slice(&stmt_id.to_le_bytes());
    payload.push(0);
    payload.extend_from_slice(&1u32.to_le_bytes());
    payload.push(0x00);
    payload.push(0x01);
    payload.push(mysql::TypeLonglong);
    payload.push(0x00);
    payload.extend_from_slice(&1i64.to_le_bytes());
    cc.pkt_mut().unwrap().set_sequence(1);
    cc.handle_stmt_execute(&payload).await.unwrap();
    let cnt = read_pkt(client).await;
    let res_cols = cnt.1[0] as usize;
    for _ in 0..res_cols {
        let _ = read_pkt(client).await;
    }
    loop {
        let p = read_pkt(client).await;
        if p.1.first() == Some(&0xfe) && p.1.len() < 9 {
            break;
        }
    }
}

async fn build_narrow_and_wide_is(num_cols: usize) -> Arc<tidb_infoschema::InfoSchemaV2> {
    let mut narrow_ft = new_field_type(mysql::TypeLonglong);
    narrow_ft.set_flen(20);
    narrow_ft.set_decimal(0);
    narrow_ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let narrow_tbl = Arc::new(TableInfo {
        id: 300,
        dbid: 1,
        name: CIStr::new("narrow_t"),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: narrow_ft,
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: true,
        update_ts: 100,
        state: StatePublic,
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        version: 5,
        ..Default::default()
    });

    let mut cols = Vec::with_capacity(num_cols);
    for i in 0..num_cols {
        let mut ft = if i == 0 {
            let mut f = new_field_type(mysql::TypeLonglong);
            f.set_flen(20);
            f.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
            f
        } else if i % 2 == 1 {
            let mut f = new_field_type(mysql::TypeVarchar);
            f.set_flen(64);
            f.set_flag(mysql::NotNullFlag);
            f.set_charset("utf8mb4");
            f.set_collate("utf8mb4_bin");
            f
        } else {
            let mut f = new_field_type(mysql::TypeLonglong);
            f.set_flen(20);
            f
        };
        ft.set_decimal(0);
        cols.push(Arc::new(ColumnInfo {
            id: (i + 1) as i64,
            name: CIStr::new(&format!("col_{i:03}")),
            offset: i as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        }));
    }
    let tbl = Arc::new(TableInfo {
        id: 301,
        dbid: 1,
        name: CIStr::new("wide_t"),
        columns: Some(cols),
        pk_is_handle: true,
        update_ts: 100,
        state: StatePublic,
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        version: 5,
        ..Default::default()
    });
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![narrow_tbl, tbl]);
    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    Arc::new(b.build(100).await)
}

#[test]
fn populated_server_col_cache_memory_matches_drop_bytes_within_10_pct() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let is = rt.block_on(build_narrow_and_wide_is(147));

    for (label, sql, want_cols) in [
        (
            "narrow_1col",
            "SELECT id FROM narrow_t WHERE id = ?",
            1usize,
        ),
        (
            "wide_147col",
            "SELECT * FROM wide_t WHERE col_000 = ?",
            147usize,
        ),
    ] {
        let ipc = Arc::new(new_instance_plan_cache(32 << 20, 64 << 20));
        let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
        let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
        let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
            .with_info_schema(Arc::clone(&is));
        let mut ctx = driver
            .open_tidb_ctx(720, cap, mysql::DefaultCollationID as u8, "test", None)
            .unwrap();
        ctx.session_mut()
            .load_common_global_variables_if_needed()
            .unwrap();
        ctx.session_mut()
            .set_instance_plan_cache(Some(Arc::clone(&ipc) as _));
        ctx.session_mut().set_domain_info_schema(Arc::clone(&is));
        ctx.session_mut().vars_mut().current_db = "test".to_owned();

        let (mut client, server) = tokio::io::duplex(512 * 1024);
        let mut cc = ClientConn::new(720);
        cc.set_capability(cap);
        cc.set_conn(BufferedReadConn::new(server));
        cc.set_ctx(Some(Box::new(ctx)));

        rt.block_on(run_prepare_and_execute_one(&mut cc, &mut client, sql));

        let values = ipc.values();
        assert_eq!(values.len(), 1, "{label}");
        // Drop connection/session and evict from cache so `v` holds the sole reference.
        drop(cc);
        drop(client);
        ipc.delete_all();

        let v = values.into_iter().next().unwrap();
        assert_eq!(v.output_columns.len(), want_cols, "{label}");
        assert_eq!(Arc::strong_count(&v), 1, "{label}");
        assert_eq!(Arc::strong_count(&v.plan), 1, "{label}");
        let meta = v
            .server_col_cache
            .inner
            .get()
            .expect("server_col_cache must be populated after ClientConn execution")
            .downcast_ref::<CachedColumnMeta>()
            .expect("CachedColumnMeta");
        assert_eq!(meta.cached_wire_count(), 1, "{label}");
        let actual_col = meta.actual_memory_usage();
        let charged = v.memory_usage();
        assert!(
            charged >= actual_col,
            "{label}: charged {charged} < actual_col {actual_col}"
        );

        FREED.with(|f| f.set(Some(0)));
        drop(v);
        let freed = FREED.with(|f| f.replace(None)).unwrap() as f64;
        let charged_f = charged as f64;
        eprintln!(
            "{label}: charged {charged} B, actual_col {actual_col} B, freed {freed:.0} B, diff={:+.2}%",
            (charged_f - freed) / freed * 100.0
        );
        assert!(
            (charged_f - freed).abs() <= 0.10 * freed,
            "{label}: charged {charged_f} vs freed {freed} exceeded 10% tolerance"
        );
    }
}
