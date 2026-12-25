//! End-to-end tests for `UnionScanExec`, `MemTableReader`, `MemIndexReader`,
//! `MemIndexLookUpReader`, and `IndexJoin` inner `UnionScan` over cached tables (D06.4 part 2 C3).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::kv::TiKV;
use tidb_base::mysql::{PriKeyFlag, TypeLonglong, TypeTimestamp, TypeVarchar};
use tidb_chunk::chunk::Chunk;
use tidb_expression::ast_funcs;
use tidb_expression::scalar_function::new_function;
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, Expr, ExprRef};
use tidb_infoschema::table::{
    CachedTableLockType, CancellationToken, ImmutableKvCache, ImmutableKvCacheBuilder,
    TableCacheMetaRow, TableCacheMetaStore, TableCacheMetaTxn, TableCacheRuntime,
    TableSnapshotLoader,
};
use tidb_infoschema::{new_builder, new_data, table_cache_factory};
use tidb_kv::key::{Handle, IntHandle, new_common_handle};
use tidb_model::{
    AnyValue, ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableCacheStatusEnable,
    TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_planner::PhysicalPlanRef;
use tidb_planner::core::physical_plans::{
    PhysicalIndexJoin, PhysicalIndexLookUpReader, PhysicalIndexReader, PhysicalIndexScan,
    PhysicalSelection, PhysicalTableDual, PhysicalTableReader, PhysicalTableScan,
    PhysicalUnionScan,
};
use tidb_planner::core::util::PhysicalSchemaProducer;
use tidb_planner::property::stats_info::StatsInfo;
use tidb_planner::util::byitem::ByItems;
use tidb_planner::util::handle_cols::{new_common_handle_cols, new_int_handle_cols};
use tidb_sessionctx::ranger::Range;
use tidb_store::distsql::{SelectResult, SelectResultIter};
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::field_type::new_field_type;
use tokio::sync::watch;

use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::{ExecutorBuilder, new_executor_builder};
use crate::exec::ExecCtx;
use crate::glue::{Plan, SessionContext};
use crate::internal::exec::executor::{self as exec, Executor};
use crate::join::index_lookup_join_core::IndexJoinLookUpContent;
use crate::table_reader::{SelectResultHook, TableReaderExecutor};

fn ts_ms(ms: u64) -> u64 {
    ms << 18
}

struct MockMetaStore {
    lock_calls: AtomicUsize,
    now_ts: u64,
}

struct MockMetaTxn {
    start_ts: u64,
}

#[async_trait]
impl TableCacheMetaTxn for MockMetaTxn {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }
    async fn load_meta_row(&mut self, _tid: i64) -> Result<TableCacheMetaRow, Error> {
        Ok(TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        })
    }
    async fn update_meta_row(
        &mut self,
        _tid: i64,
        _lock_type: CachedTableLockType,
        _lease: u64,
        _old_read_lease: u64,
    ) -> Result<(), Error> {
        Ok(())
    }
    async fn commit(self: Box<Self>) -> Result<(), Error> {
        Ok(())
    }
    async fn rollback(self: Box<Self>) -> Result<(), Error> {
        Ok(())
    }
}

#[async_trait]
impl TableCacheMetaStore for MockMetaStore {
    async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error> {
        self.lock_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(MockMetaTxn {
            start_ts: self.now_ts,
        }))
    }
    async fn load_meta_row(&self, _tid: i64) -> Result<TableCacheMetaRow, Error> {
        Ok(TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        })
    }
}

struct GatedSnapshotLoader {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    scan_start_ts: u64,
    use_gate: AtomicBool,
    entered_tx: watch::Sender<bool>,
    release_rx: parking_lot::Mutex<watch::Receiver<bool>>,
}

#[async_trait]
impl TableSnapshotLoader for GatedSnapshotLoader {
    async fn scan_table_kv(
        &self,
        _table_id: i64,
        max_bytes: usize,
        _cancel: &CancellationToken,
    ) -> Result<(ImmutableKvCache, u64), Error> {
        if self.use_gate.load(Ordering::SeqCst) {
            self.entered_tx.send_replace(true);
            let mut rx = self.release_rx.lock().clone();
            let _ = rx.wait_for(|v| *v).await;
        }
        let mut b = ImmutableKvCacheBuilder::new(max_bytes);
        for (k, v) in &self.pairs {
            b.push(k, v)?;
        }
        Ok((b.finish(), self.scan_start_ts))
    }
}

struct StaticSelectResult {
    rows: Vec<(i64, i64, String)>,
    emitted: bool,
}

#[async_trait]
impl SelectResult for StaticSelectResult {
    async fn next_raw(&mut self, _ctx: &tidb_kv::Context) -> Result<Option<Vec<u8>>, Error> {
        Ok(None)
    }

    async fn next(&mut self, _ctx: &tidb_kv::Context, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        if self.emitted {
            return Ok(());
        }
        self.emitted = true;
        for (id, k, c) in &self.rows {
            chk.append_int64(0, *id);
            if chk.num_cols() > 1 {
                chk.append_int64(1, *k);
            }
            if chk.num_cols() > 2 {
                chk.append_string(2, c.as_bytes());
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn into_iter(
        &mut self,
        _field_types: Vec<Vec<Arc<FieldType>>>,
    ) -> Result<Box<dyn SelectResultIter>, Error> {
        Err(Error::plain("not used"))
    }
}

fn make_cached_table_info(tid: i64) -> Arc<TableInfo> {
    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.add_flag(PriKeyFlag);
    let c_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: id_ft,
        state: StatePublic,
        ..Default::default()
    });
    let c_k = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("k"),
        offset: 1,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let mut c_ft = FieldType::default();
    c_ft.set_type(TypeVarchar);
    c_ft.set_flen(32);
    c_ft.set_charset("utf8mb4");
    c_ft.set_collate("utf8mb4_bin");
    let c_c = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("c"),
        offset: 2,
        field_type: c_ft,
        state: StatePublic,
        origin_default_value: AnyValue::GoString(b"def".to_vec()),
        ..Default::default()
    });
    let idx_k = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_k"),
        table: CIStr::new("tc"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        unique: false,
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("tc"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![c_id, c_k, c_c]),
        indices: Some(vec![idx_k]),
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    })
}

fn schema_cols(tbl: &TableInfo, idxs: &[usize]) -> Vec<Arc<Column>> {
    let cols = tbl.columns.as_deref().unwrap();
    idxs.iter()
        .enumerate()
        .map(|(pos, &o)| {
            Arc::new(Column {
                id: cols[o].id,
                unique_id: (o + 1) as i64,
                index: pos as isize,
                ret_type: Arc::new(cols[o].field_type.clone()),
                ..Column::default()
            })
        })
        .collect()
}

fn encode_row_kv(tid: i64, id: i64, k: i64, c: Option<&str>) -> (Vec<u8>, Vec<u8>) {
    let mut enc = Encoder::default();
    enc.enable = true;
    let mut dk = Datum::default();
    dk.set_int64(k);
    let val = if let Some(cs) = c {
        let mut dc = Datum::default();
        dc.set_string(cs.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        tablecodec::encode_row(None, &[dk, dc], &[2, 3], None, Some(&mut enc)).unwrap()
    } else {
        // Omit col 3 to exercise ADD COLUMN origin_default_value ("def") decoding!
        tablecodec::encode_row(None, &[dk], &[2], None, Some(&mut enc)).unwrap()
    };
    let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(id))).0;
    (key, val)
}

fn encode_non_unique_index_kv(tid: i64, idx_id: i64, k: i64, id: i64) -> (Vec<u8>, Vec<u8>) {
    let mut encoded = Vec::new();
    tidb_codec::encode_key(
        &tidb_base::gostd::time::utc(),
        &mut encoded,
        &[new_int_datum(k), new_int_datum(id)],
    )
    .unwrap();
    let key = tablecodec::encode_index_seek_key(tid, idx_id, &encoded).0;
    // Non-unique index value for v0 (unrestored): single byte 0x00.
    (key, vec![0u8])
}

fn make_union_scan_over_table_reader(
    tbl: &Arc<TableInfo>,
    ranges: Vec<Range>,
    desc: bool,
    keep_order: bool,
    conds: Vec<ExprRef>,
) -> Plan {
    let cols = tbl.columns.as_deref().unwrap().to_vec();
    let scols = schema_cols(tbl, &[0, 1, 2]);
    let schema = new_schema(scols.clone());
    let mut ts = PhysicalTableScan {
        table: Arc::clone(tbl),
        columns: cols.into(),
        ranges,
        desc,
        keep_order,
        ..PhysicalTableScan::default()
    };
    ts.sp.set_schema(Some(schema.clone()));
    ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut tr = PhysicalTableReader {
        sp: PhysicalSchemaProducer::default(),
        table_plan: Some(Arc::clone(&ts_ref)),
        table_plans: vec![ts_ref],
        store_type: TiKV,
        ..PhysicalTableReader::default()
    };
    tr.sp.set_schema(Some(schema));
    tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let tr_ref: PhysicalPlanRef = Arc::new(tr);

    let mut us = PhysicalUnionScan {
        conditions: conds,
        handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
        ..PhysicalUnionScan::default()
    };
    us.base.set_children(vec![tr_ref]);
    Arc::new(us)
}

fn make_union_scan_over_index_reader(
    tbl: &Arc<TableInfo>,
    ranges: Vec<Range>,
    desc: bool,
    keep_order: bool,
    conds: Vec<ExprRef>,
) -> Plan {
    let cols = tbl.columns.as_deref().unwrap();
    // Covering index scan outputs [k, id] matching index cols + handle.
    let out_cols = vec![Arc::clone(&cols[1]), Arc::clone(&cols[0])];
    let scols = schema_cols(tbl, &[1, 0]);
    let schema = new_schema(scols.clone());
    let idx = Arc::clone(&tbl.indices.as_deref().unwrap()[0]);

    let mut is = PhysicalIndexScan {
        table: Arc::clone(tbl),
        index: idx,
        columns: out_cols.into(),
        ranges,
        desc,
        keep_order,
        ..PhysicalIndexScan::default()
    };
    is.sp.set_schema(Some(schema.clone()));
    is.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let is_ref: PhysicalPlanRef = Arc::new(is);

    let mut ir = PhysicalIndexReader {
        sp: PhysicalSchemaProducer::default(),
        index_plan: Some(Arc::clone(&is_ref)),
        index_plans: vec![is_ref],
        output_columns: scols.clone().into(),
        ..PhysicalIndexReader::default()
    };
    ir.sp.set_schema(Some(schema));
    ir.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let ir_ref: PhysicalPlanRef = Arc::new(ir);

    let mut us = PhysicalUnionScan {
        conditions: conds,
        handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[1]))),
        ..PhysicalUnionScan::default()
    };
    us.base.set_children(vec![ir_ref]);
    Arc::new(us)
}

fn make_union_scan_over_index_lookup(
    tbl: &Arc<TableInfo>,
    ranges: Vec<Range>,
    desc: bool,
    keep_order: bool,
    by_items: Vec<ByItems>,
    conds: Vec<ExprRef>,
) -> Plan {
    let cols = tbl.columns.as_deref().unwrap().to_vec();
    let scols = schema_cols(tbl, &[0, 1, 2]);
    let schema = new_schema(scols.clone());
    let idx = Arc::clone(&tbl.indices.as_deref().unwrap()[0]);

    let mut is = PhysicalIndexScan {
        table: Arc::clone(tbl),
        index: idx,
        columns: vec![Arc::clone(&cols[1]), Arc::clone(&cols[0])].into(),
        ranges,
        desc,
        keep_order,
        by_items,
        ..PhysicalIndexScan::default()
    };
    is.sp
        .set_schema(Some(new_schema(schema_cols(tbl, &[1, 0]))));
    is.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let is_ref: PhysicalPlanRef = Arc::new(is);

    let mut ts = PhysicalTableScan {
        table: Arc::clone(tbl),
        columns: cols.into(),
        ..PhysicalTableScan::default()
    };
    ts.sp.set_schema(Some(schema.clone()));
    ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut il = PhysicalIndexLookUpReader {
        sp: PhysicalSchemaProducer::default(),
        index_plan: Some(Arc::clone(&is_ref)),
        table_plan: Some(Arc::clone(&ts_ref)),
        index_plans: vec![is_ref],
        table_plans: vec![ts_ref].into(),
        keep_order,
        ..PhysicalIndexLookUpReader::default()
    };
    il.sp.set_schema(Some(schema));
    il.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let il_ref: PhysicalPlanRef = Arc::new(il);

    let mut us = PhysicalUnionScan {
        conditions: conds,
        handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
        ..PhysicalUnionScan::default()
    };
    us.base.set_children(vec![il_ref]);
    Arc::new(us)
}

fn attach_mock_hook(exec: &mut dyn Executor, hook: SelectResultHook) {
    if let Some(us) = exec
        .as_any_mut()
        .and_then(|a| a.downcast_mut::<crate::union_scan::UnionScanExec>())
        && us.base.base.meta.children_len() > 0
    {
        let child = us.base.base.meta.children(0).as_mut();
        if let Some(tr) = child
            .as_any_mut()
            .and_then(|a| a.downcast_mut::<TableReaderExecutor>())
        {
            tr.select_result_hook = hook;
        } else if let Some(sel) = child
            .as_any_mut()
            .and_then(|a| a.downcast_mut::<crate::select::SelectionExec>())
            && sel.base().meta.children_len() > 0
            && let Some(tr) = sel
                .base_mut()
                .meta
                .children(0)
                .as_any_mut()
                .and_then(|a| a.downcast_mut::<TableReaderExecutor>())
        {
            tr.select_result_hook = hook;
        }
    }
}

async fn collect_rows_3(
    e: &mut dyn Executor,
    s: &MockSession,
) -> Result<Vec<(i64, i64, String)>, Error> {
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    exec::open(&ctx, e).await?;
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(e);
    loop {
        exec::next(&ctx, e, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            out.push((
                row.get_int64(0),
                row.get_int64(1),
                String::from_utf8_lossy(row.get_string(2)).into_owned(),
            ));
        }
    }
    exec::close(e).await?;
    Ok(out)
}

async fn collect_rows_2i(e: &mut dyn Executor, s: &MockSession) -> Result<Vec<(i64, i64)>, Error> {
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    exec::open(&ctx, e).await?;
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(e);
    loop {
        exec::next(&ctx, e, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            out.push((row.get_int64(0), row.get_int64(1)));
        }
    }
    exec::close(e).await?;
    Ok(out)
}

#[tokio::test]
async fn cached_table_union_scan_lifecycle_table_index_lookup_and_order() {
    let tid = 200;
    let tbl = make_cached_table_info(tid);

    // Seed 3 rows:
    //   id=1, k=30, c="one"
    //   id=2, k=10, c="two"
    //   id=3, k=20, c=<omitted -> origin default "def">
    let mut pairs = vec![
        encode_row_kv(tid, 1, 30, Some("one")),
        encode_row_kv(tid, 2, 10, Some("two")),
        encode_row_kv(tid, 3, 20, None),
        encode_non_unique_index_kv(tid, 1, 10, 2),
        encode_non_unique_index_kv(tid, 1, 20, 3),
        encode_non_unique_index_kv(tid, 1, 30, 1),
    ];
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let meta_store = Arc::new(MockMetaStore {
        lock_calls: AtomicUsize::new(0),
        now_ts: ts_ms(10_000),
    });
    let (entered_tx, mut entered_rx) = watch::channel(false);
    let (release_tx, release_rx) = watch::channel(false);
    let loader = Arc::new(GatedSnapshotLoader {
        pairs,
        scan_start_ts: ts_ms(10_000),
        use_gate: AtomicBool::new(true),
        entered_tx,
        release_rx: parking_lot::Mutex::new(release_rx),
    });
    let rt = Arc::new(TableCacheRuntime::new(
        Arc::clone(&meta_store) as Arc<dyn TableCacheMetaStore>,
        Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
        tokio::runtime::Handle::current(),
        CancellationToken::new(),
    ));

    let data = new_data();
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::clone(&tbl)]);
    let mut is_builder = new_builder(None, Some(table_cache_factory(rt)), data);
    is_builder
        .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is = Arc::new(is_builder.build(ts_ms(10_000)).await);

    let full_int_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        low_exclude: false,
        high_exclude: false,
        collators: vec![tidb_types::collate::get_collator("binary")],
    };

    let rpc_calls = Arc::new(AtomicUsize::new(0));
    let make_hook =
        |counter: Arc<AtomicUsize>, fallback_rows: Vec<(i64, i64, String)>| SelectResultHook {
            select_result_func: Some(Arc::new(move |_ctx, _dctx, _req, _fts, _ids| {
                counter.fetch_add(1, Ordering::SeqCst);
                let rows = fallback_rows.clone();
                Box::pin(async move {
                    Ok(Box::new(StaticSelectResult {
                        rows,
                        emitted: false,
                    }) as Box<dyn SelectResult>)
                })
            })),
        };

    // 1. EXPLAIN on cold cache: falls back to TiKV passthrough and does NOT call UpdateLockForRead.
    {
        let mut s = MockSession::new(ts_ms(10_000));
        s.vars.stmt_ctx_mut().in_explain_stmt = true;
        let plan = make_union_scan_over_table_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
        );
        let mut b: ExecutorBuilder = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            !s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        attach_mock_hook(
            exec.as_mut(),
            make_hook(Arc::clone(&rpc_calls), vec![(99, 99, "tikv".to_owned())]),
        );
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(rows, vec![(99, 99, "tikv".to_owned())]);
        assert_eq!(rpc_calls.load(Ordering::SeqCst), 1);
        assert_eq!(meta_store.lock_calls.load(Ordering::SeqCst), 0);
    }

    // 2. Non-EXPLAIN cold miss: triggers UpdateLockForRead once and falls back to TiKV.
    {
        let mut s = MockSession::new(ts_ms(10_000));
        let plan = make_union_scan_over_table_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            !s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        attach_mock_hook(
            exec.as_mut(),
            make_hook(Arc::clone(&rpc_calls), vec![(99, 99, "tikv".to_owned())]),
        );
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(rows, vec![(99, 99, "tikv".to_owned())]);
        assert_eq!(rpc_calls.load(Ordering::SeqCst), 2);
        entered_rx.wait_for(|v| *v).await.unwrap();
        assert_eq!(meta_store.lock_calls.load(Ordering::SeqCst), 1);
    }

    // 3. Loading in progress: falls back to TiKV WITHOUT re-triggering UpdateLockForRead.
    {
        let mut s = MockSession::new(ts_ms(10_100));
        let plan = make_union_scan_over_table_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        attach_mock_hook(
            exec.as_mut(),
            make_hook(Arc::clone(&rpc_calls), vec![(99, 99, "tikv".to_owned())]),
        );
        let _ = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(rpc_calls.load(Ordering::SeqCst), 3);
        assert_eq!(
            meta_store.lock_calls.load(Ordering::SeqCst),
            1,
            "Loading state must not re-trigger UpdateLockForRead"
        );
    }

    // Release loader and wait for snapshot publication.
    release_tx.send_replace(true);
    let ct_ref = is
        .table_by_id(tidb_infoschema::infoschema_v2::Ctx::default(), tid)
        .await
        .unwrap();
    for _ in 0..100 {
        if ct_ref
            .as_cached_table()
            .unwrap()
            .try_read_from_cache(ts_ms(10_200), Duration::from_secs(3))
            .0
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let panic_hook = SelectResultHook {
        select_result_func: Some(Arc::new(|_, _, _, _, _| {
            panic!("TiKV SelectResult must NEVER be called on cached-table hit!");
        })),
    };

    // 4a. TableReader cache HIT (ASC full scan + ADD COLUMN default "def"): 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_table_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        attach_mock_hook(exec.as_mut(), panic_hook.clone());
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            rows,
            vec![
                (1, 30, "one".to_owned()),
                (2, 10, "two".to_owned()),
                (3, 20, "def".to_owned()),
            ]
        );
    }

    // 4b. TableReader cache HIT (DESC full scan + filter condition k >= 20): 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let cond = new_function(
            &*s.get_expr_ctx(),
            ast_funcs::GE,
            new_field_type(TypeLonglong),
            vec![
                Arc::new(Expr::Column((*scols[1]).clone())),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(20),
                    new_field_type(TypeLonglong),
                ))),
            ],
        )
        .unwrap();
        let plan = make_union_scan_over_table_reader(
            &tbl,
            vec![full_int_range.clone()],
            true,
            true,
            vec![cond],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        attach_mock_hook(exec.as_mut(), panic_hook.clone());
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            rows,
            vec![(3, 20, "def".to_owned()), (1, 30, "one".to_owned())]
        );
    }

    // 5a. IndexReader covering scan cache HIT (ASC): 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_index_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        let rows = collect_rows_2i(exec.as_mut(), &s).await.unwrap();
        assert_eq!(rows, vec![(10, 2), (20, 3), (30, 1)]);
    }

    // 5b. IndexReader covering scan cache HIT (DESC): 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_index_reader(
            &tbl,
            vec![full_int_range.clone()],
            true,
            true,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        let rows = collect_rows_2i(exec.as_mut(), &s).await.unwrap();
        assert_eq!(rows, vec![(30, 1), (20, 3), (10, 2)]);
    }

    // 6a. IndexLookUp cache HIT (ASC by k): returns full rows in index k order with 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_index_lookup(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            rows,
            vec![
                (2, 10, "two".to_owned()),
                (3, 20, "def".to_owned()),
                (1, 30, "one".to_owned()),
            ]
        );
    }

    // 6b. IndexLookUp cache HIT (DESC by k with by_items -> need_extra_sorting = true):
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let by_k = vec![ByItems {
            expr: Arc::new(Expr::Column((*scols[1]).clone())),
            desc: true,
        }];
        let plan = make_union_scan_over_index_lookup(
            &tbl,
            vec![full_int_range.clone()],
            true,
            true,
            by_k,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            rows,
            vec![
                (1, 30, "one".to_owned()),
                (3, 20, "def".to_owned()),
                (2, 10, "two".to_owned()),
            ]
        );
    }

    // 7. IndexJoin inner UnionScan cache HIT (TableReader inner): 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let inner_plan = make_union_scan_over_table_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            false,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let prepared = crate::builder::prepare_index_join_inner(&mut b, &mut s, &inner_plan)
            .await
            .expect("prepare_index_join_inner for UnionScan");
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed),
            "prepare_index_join_inner must resolve cached table once pre-open"
        );
        let drb = crate::builder::DataReaderBuilder {
            plan: Some(Arc::clone(&inner_plan)),
            builder: b,
            dctx: s.get_dist_sql_ctx(),
            select_result_hook: panic_hook.clone(),
            index_join_inner: Some(Arc::new(parking_lot::Mutex::new(prepared))),
            sql_digest_prefetch: None,
        };
        let mut outer_chk = tidb_chunk::chunk::new(&[Arc::new(new_field_type(TypeLonglong))], 2, 2);
        outer_chk.append_int64(0, 3);
        outer_chk.append_int64(0, 1);
        let lookup = [
            IndexJoinLookUpContent {
                keys: vec![new_int_datum(3)],
                row: outer_chk.get_row(0),
                key_cols: Arc::from([0usize]),
                key_col_ids: Arc::from([]),
            },
            IndexJoinLookUpContent {
                keys: vec![new_int_datum(1)],
                row: outer_chk.get_row(1),
                key_cols: Arc::from([0usize]),
                key_col_ids: Arc::from([]),
            },
        ];
        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let st = tidb_expression::EvalState::new();
        let interrupt = Arc::new(AtomicBool::new(false));
        let mut idx_ranges = vec![full_int_range.clone()];
        let mut inner_exec = drb
            .build_executor_for_index_join(
                &ctx,
                &lookup,
                &mut idx_ranges,
                &[0],
                None,
                &st,
                true,
                None,
                &interrupt,
            )
            .await
            .expect("build_executor_for_index_join with cached inner UnionScan");
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        // Inner executor is already opened by build_union_scan_for_index_join; read directly.
        let mut out = Vec::new();
        let mut chk = exec::new_first_chunk(inner_exec.as_ref());
        loop {
            exec::next(&ctx, inner_exec.as_mut(), &mut chk)
                .await
                .unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                out.push((
                    row.get_int64(0),
                    row.get_int64(1),
                    String::from_utf8_lossy(row.get_string(2)).into_owned(),
                ));
            }
        }
        exec::close(inner_exec.as_mut()).await.unwrap();
        assert_eq!(
            out,
            vec![(1, 30, "one".to_owned()), (3, 20, "def".to_owned())]
        );
        let _ = PhysicalIndexJoin::default();
    }
}

async fn build_ready_cached_is(
    tbl: Arc<TableInfo>,
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
) -> Arc<tidb_infoschema::InfoSchemaV2> {
    let tid = tbl.id;
    let meta_store = Arc::new(MockMetaStore {
        lock_calls: AtomicUsize::new(0),
        now_ts: ts_ms(10_000),
    });
    let (entered_tx, _entered_rx) = watch::channel(false);
    let (_release_tx, release_rx) = watch::channel(true);
    let loader = Arc::new(GatedSnapshotLoader {
        pairs,
        scan_start_ts: ts_ms(10_000),
        use_gate: AtomicBool::new(false),
        entered_tx,
        release_rx: parking_lot::Mutex::new(release_rx),
    });
    let rt = Arc::new(TableCacheRuntime::new(
        Arc::clone(&meta_store) as Arc<dyn TableCacheMetaStore>,
        Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
        tokio::runtime::Handle::current(),
        CancellationToken::new(),
    ));
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![tbl]);
    let mut is_builder = new_builder(None, Some(table_cache_factory(rt)), new_data());
    is_builder
        .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is = Arc::new(is_builder.build(ts_ms(10_000)).await);
    let cached_tbl = is
        .table_by_id(tidb_infoschema::infoschema_v2::Ctx::default(), tid)
        .await
        .unwrap();
    let ct = cached_tbl.as_cached_table().unwrap();
    ct.update_lock_for_read(ts_ms(10_100), Duration::from_secs(3));
    for _ in 0..100 {
        if ct
            .try_read_from_cache(ts_ms(10_200), Duration::from_secs(3))
            .0
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    is
}

fn make_panic_hook() -> SelectResultHook {
    SelectResultHook {
        select_result_func: Some(Arc::new(|_, _, _, _, _| {
            panic!("TiKV SelectResult must NEVER be called on cached-table hit!");
        })),
    }
}

#[tokio::test]
async fn cached_table_union_scan_virtual_column_and_filter() {
    let tid = 201;
    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.add_flag(PriKeyFlag);
    let c_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: id_ft,
        state: StatePublic,
        ..Default::default()
    });
    let c_k = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("k"),
        offset: 1,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let c_v = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("v"),
        offset: 2,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        generated_expr_string: "k + 1".to_owned(),
        generated_stored: false,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("tc_vir"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![c_id, c_k, c_v]),
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    });

    let mut pairs = Vec::new();
    for (id, k) in [(1, 10), (2, 20), (3, 30)] {
        let mut enc = Encoder::default();
        enc.enable = true;
        let val =
            tablecodec::encode_row(None, &[new_int_datum(k)], &[2], None, Some(&mut enc)).unwrap();
        let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(id))).0;
        pairs.push((key, val));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
    let full_int_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        low_exclude: false,
        high_exclude: false,
        collators: vec![tidb_types::collate::get_collator("binary")],
    };

    // Build PhysicalUnionScan with virtual column `v = k + 1` and `v >= 21`.
    let mut s = MockSession::new(ts_ms(10_200));
    let base_cols = schema_cols(&tbl, &[0, 1, 2]);
    let v_expr = new_function(
        &*s.get_expr_ctx(),
        ast_funcs::Plus,
        new_field_type(TypeLonglong),
        vec![
            Arc::new(Expr::Column((*base_cols[1]).clone())),
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(1),
                new_field_type(TypeLonglong),
            ))),
        ],
    )
    .unwrap();
    let mut v_col = (*base_cols[2]).clone();
    v_col.virtual_expr = Some(v_expr);
    let scols = vec![
        Arc::clone(&base_cols[0]),
        Arc::clone(&base_cols[1]),
        Arc::new(v_col),
    ];
    let schema = new_schema(scols.clone());
    let vir_cond = new_function(
        &*s.get_expr_ctx(),
        ast_funcs::GE,
        new_field_type(TypeLonglong),
        vec![
            Arc::new(Expr::Column((*scols[2]).clone())),
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(21),
                new_field_type(TypeLonglong),
            ))),
        ],
    )
    .unwrap();

    let mut ts = PhysicalTableScan {
        table: Arc::clone(&tbl),
        columns: tbl.columns.as_deref().unwrap().to_vec().into(),
        ranges: vec![full_int_range],
        keep_order: true,
        ..PhysicalTableScan::default()
    };
    ts.sp.set_schema(Some(schema.clone()));
    ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut tr = PhysicalTableReader {
        sp: PhysicalSchemaProducer::default(),
        table_plan: Some(Arc::clone(&ts_ref)),
        table_plans: vec![ts_ref],
        store_type: TiKV,
        ..PhysicalTableReader::default()
    };
    tr.sp.set_schema(Some(schema));
    tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..StatsInfo::default()
    })));
    let tr_ref: PhysicalPlanRef = Arc::new(tr);

    let mut us = PhysicalUnionScan {
        conditions: vec![vir_cond],
        handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
        ..PhysicalUnionScan::default()
    };
    us.base.set_children(vec![tr_ref]);
    let plan: Plan = Arc::new(us);

    let mut b = new_executor_builder(
        &s,
        Some(Arc::clone(&is)),
        Arc::new(TelemetryInfo::default()),
    );
    let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
    assert!(b.err.is_none());
    attach_mock_hook(exec.as_mut(), make_panic_hook());

    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    exec::open(&ctx, exec.as_mut()).await.unwrap();
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(exec.as_ref());
    loop {
        exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            out.push((row.get_int64(0), row.get_int64(1), row.get_int64(2)));
        }
    }
    exec::close(exec.as_mut()).await.unwrap();
    assert_eq!(out, vec![(2, 20, 21), (3, 30, 31)]);
}

#[tokio::test]
async fn cached_table_union_scan_timestamp_cross_timezone() {
    let tid = 202;
    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.add_flag(PriKeyFlag);
    let c_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: id_ft,
        state: StatePublic,
        ..Default::default()
    });
    let mut ts_ft = new_field_type(TypeTimestamp);
    ts_ft.set_decimal(0);
    let c_ts = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("ts"),
        offset: 1,
        field_type: ts_ft,
        state: StatePublic,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("tc_ts"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![c_id, c_ts]),
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    });

    // Encode 2026-01-01 00:00:00 UTC into TiKV raw row bytes (always stored in UTC).
    let utc = tidb_base::gostd::time::utc();
    let tctx_utc = tidb_types::context::new_context(
        tidb_types::context::Flags(0),
        Arc::clone(&utc),
        Arc::new(tidb_types::context::IgnoreWarn),
    );
    let (parsed_ts, err) =
        tidb_types::time::parse_time(&tctx_utc, b"2026-01-01 00:00:00", TypeTimestamp, 0);
    err.unwrap();
    let mut d_ts = Datum::default();
    d_ts.set_mysql_time(parsed_ts);
    let mut enc = Encoder::default();
    enc.enable = true;
    let val = tablecodec::encode_row(Some(&utc), &[d_ts], &[2], None, Some(&mut enc)).unwrap();
    let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(1))).0;

    let is = build_ready_cached_is(Arc::clone(&tbl), vec![(key, val)]).await;

    let make_plan = || -> Plan {
        let scols = schema_cols(&tbl, &[0, 1]);
        let schema = new_schema(scols.clone());
        let mut ts_plan = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.as_deref().unwrap().to_vec().into(),
            ranges: vec![Range {
                low_val: vec![new_int_datum(i64::MIN)],
                high_val: vec![new_int_datum(i64::MAX)],
                low_exclude: false,
                high_exclude: false,
                collators: vec![tidb_types::collate::get_collator("binary")],
            }],
            keep_order: true,
            ..PhysicalTableScan::default()
        };
        ts_plan.sp.set_schema(Some(schema.clone()));
        ts_plan.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts_plan);
        let mut tr = PhysicalTableReader {
            sp: PhysicalSchemaProducer::default(),
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![ts_ref],
            store_type: TiKV,
            ..PhysicalTableReader::default()
        };
        tr.sp.set_schema(Some(schema));
        tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let tr_ref: PhysicalPlanRef = Arc::new(tr);
        let mut us = PhysicalUnionScan {
            handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
            ..PhysicalUnionScan::default()
        };
        us.base.set_children(vec![tr_ref]);
        Arc::new(us)
    };

    let read_ts_str = |loc: Arc<tidb_base::gostd::time::Location>| {
        let is = Arc::clone(&is);
        let plan = make_plan();
        async move {
            let mut s = MockSession::new(ts_ms(10_200));
            s.vars.time_zone = Some(Arc::clone(&loc));
            s.vars.stmt_ctx_mut().set_time_zone(loc);
            let mut b = new_executor_builder(&s, Some(is), Arc::new(TelemetryInfo::default()));
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            assert!(b.err.is_none());
            attach_mock_hook(exec.as_mut(), make_panic_hook());
            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            exec::open(&ctx, exec.as_mut()).await.unwrap();
            let mut chk = exec::new_first_chunk(exec.as_ref());
            exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
            assert_eq!(chk.num_rows(), 1);
            let ts_str = String::from_utf8_lossy(&chk.get_row(0).get_time(1).string()).into_owned();
            exec::close(exec.as_mut()).await.unwrap();
            ts_str
        }
    };

    let utc_str = read_ts_str(Arc::clone(&utc)).await;
    let plus8 = tidb_base::gostd::time::fixed_zone("+08:00", 8 * 3600);
    let plus8_str = read_ts_str(plus8).await;
    assert_eq!(utc_str, "2026-01-01 00:00:00");
    assert_eq!(plus8_str, "2026-01-01 08:00:00");
}

#[tokio::test]
async fn cached_table_union_scan_common_handle_table_and_index_lookup() {
    let tid = 203;
    let mut a_ft = FieldType::default();
    a_ft.set_type(TypeVarchar);
    a_ft.set_flen(16);
    a_ft.set_charset("utf8mb4");
    a_ft.set_collate("utf8mb4_bin");
    a_ft.add_flag(PriKeyFlag);
    let mut b_ft = new_field_type(TypeLonglong);
    b_ft.add_flag(PriKeyFlag);

    let c_a = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("a"),
        offset: 0,
        field_type: a_ft,
        state: StatePublic,
        ..Default::default()
    });
    let c_b = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("b"),
        offset: 1,
        field_type: b_ft,
        state: StatePublic,
        ..Default::default()
    });
    let c_v = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("v"),
        offset: 2,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let pk_idx = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("PRIMARY"),
        table: CIStr::new("tc_ch"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("a"),
                offset: 0,
                length: UnspecifiedLength,
                ..Default::default()
            },
            IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: UnspecifiedLength,
                ..Default::default()
            },
        ]),
        primary: true,
        unique: true,
        state: StatePublic,
        ..Default::default()
    });
    let sec_idx = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("idx_v"),
        table: CIStr::new("tc_ch"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("v"),
            offset: 2,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        unique: false,
        state: StatePublic,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("tc_ch"),
        pk_is_handle: false,
        is_common_handle: true,
        common_handle_version: 1,
        state: StatePublic,
        columns: Some(vec![c_a, c_b, c_v]),
        indices: Some(vec![Arc::clone(&pk_idx), Arc::clone(&sec_idx)]),
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    });

    let utc = tidb_base::gostd::time::utc();
    let mut pairs = Vec::new();
    for (a_str, b_val, v_val) in [
        ("aa", 1i64, 300i64),
        ("bb", 2i64, 100i64),
        ("cc", 3i64, 200i64),
    ] {
        let mut da = Datum::default();
        da.set_string(a_str.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        let db = new_int_datum(b_val);
        let dv = new_int_datum(v_val);
        let mut ch_bytes = Vec::new();
        tidb_codec::encode_key(&utc, &mut ch_bytes, &[da.clone(), db.clone()]).unwrap();
        let handle = Handle::Common(Arc::new(new_common_handle(ch_bytes).unwrap()));

        let mut enc = Encoder::default();
        enc.enable = true;
        let row_val = tablecodec::encode_row(
            Some(&utc),
            &[da, db, dv.clone()],
            &[1, 2, 3],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let row_key = tablecodec::encode_row_key_with_handle(tid, &handle).0;
        pairs.push((row_key, row_val));

        let (idx_key, distinct) = tablecodec::gen_index_key(
            &utc,
            &tbl,
            &sec_idx,
            tid,
            &mut [dv.clone()],
            Some(&handle),
            None,
        )
        .unwrap();
        let idx_val = tablecodec::gen_index_value_portal(
            Some(&utc),
            &tbl,
            &sec_idx,
            false,
            distinct,
            false,
            &[dv],
            &handle,
            0,
            &[],
            None,
        )
        .unwrap();
        pairs.push((idx_key, idx_val));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;

    // 1. CommonHandle TableReader full scan (ASC):
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let schema = new_schema(scols.clone());
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.as_deref().unwrap().to_vec().into(),
            ranges: vec![Range {
                low_val: vec![tidb_types::datum::min_not_null_datum()],
                high_val: vec![tidb_types::datum::max_value_datum()],
                low_exclude: false,
                high_exclude: false,
                collators: vec![tidb_types::collate::get_collator("utf8mb4_bin")],
            }],
            keep_order: true,
            ..PhysicalTableScan::default()
        };
        ts.sp.set_schema(Some(schema.clone()));
        ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts);
        let mut tr = PhysicalTableReader {
            sp: PhysicalSchemaProducer::default(),
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![ts_ref],
            store_type: TiKV,
            ..PhysicalTableReader::default()
        };
        tr.sp.set_schema(Some(schema));
        tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let tr_ref: PhysicalPlanRef = Arc::new(tr);
        let ch_cols = new_common_handle_cols(Arc::clone(&tbl), Arc::clone(&pk_idx), &scols);
        let mut us = PhysicalUnionScan {
            handle_cols: Some(tidb_planner::util::HandleCols::Common(ch_cols)),
            ..PhysicalUnionScan::default()
        };
        us.base.set_children(vec![tr_ref]);
        let plan: Plan = Arc::new(us);

        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        attach_mock_hook(exec.as_mut(), make_panic_hook());

        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        exec::open(&ctx, exec.as_mut()).await.unwrap();
        let mut out = Vec::new();
        let mut chk = exec::new_first_chunk(exec.as_ref());
        loop {
            exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                out.push((
                    String::from_utf8_lossy(row.get_string(0)).into_owned(),
                    row.get_int64(1),
                    row.get_int64(2),
                ));
            }
        }
        exec::close(exec.as_mut()).await.unwrap();
        assert_eq!(
            out,
            vec![
                ("aa".to_owned(), 1, 300),
                ("bb".to_owned(), 2, 100),
                ("cc".to_owned(), 3, 200),
            ]
        );
    }

    // 2. CommonHandle IndexLookUp by idx_v (ASC by v):
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let schema = new_schema(scols.clone());
        let tbl_cols = tbl.columns.as_deref().unwrap();
        let mut is_plan = PhysicalIndexScan {
            table: Arc::clone(&tbl),
            index: Arc::clone(&sec_idx),
            columns: vec![
                Arc::clone(&tbl_cols[2]),
                Arc::clone(&tbl_cols[0]),
                Arc::clone(&tbl_cols[1]),
            ]
            .into(),
            ranges: vec![Range {
                low_val: vec![new_int_datum(i64::MIN)],
                high_val: vec![new_int_datum(i64::MAX)],
                low_exclude: false,
                high_exclude: false,
                collators: vec![tidb_types::collate::get_collator("binary")],
            }],
            keep_order: true,
            ..PhysicalIndexScan::default()
        };
        is_plan
            .sp
            .set_schema(Some(new_schema(schema_cols(&tbl, &[2, 0, 1]))));
        is_plan.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let is_ref: PhysicalPlanRef = Arc::new(is_plan);

        let mut ts_plan = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl_cols.to_vec().into(),
            ..PhysicalTableScan::default()
        };
        ts_plan.sp.set_schema(Some(schema.clone()));
        ts_plan.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts_plan);

        let mut il = PhysicalIndexLookUpReader {
            sp: PhysicalSchemaProducer::default(),
            index_plan: Some(Arc::clone(&is_ref)),
            table_plan: Some(Arc::clone(&ts_ref)),
            index_plans: vec![is_ref],
            table_plans: vec![ts_ref].into(),
            keep_order: true,
            ..PhysicalIndexLookUpReader::default()
        };
        il.sp.set_schema(Some(schema));
        il.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let il_ref: PhysicalPlanRef = Arc::new(il);

        let ch_cols = new_common_handle_cols(Arc::clone(&tbl), Arc::clone(&pk_idx), &scols);
        let mut us = PhysicalUnionScan {
            handle_cols: Some(tidb_planner::util::HandleCols::Common(ch_cols)),
            ..PhysicalUnionScan::default()
        };
        us.base.set_children(vec![il_ref]);
        let plan: Plan = Arc::new(us);

        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());

        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        exec::open(&ctx, exec.as_mut()).await.unwrap();
        let mut out = Vec::new();
        let mut chk = exec::new_first_chunk(exec.as_ref());
        loop {
            exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                out.push((
                    String::from_utf8_lossy(row.get_string(0)).into_owned(),
                    row.get_int64(1),
                    row.get_int64(2),
                ));
            }
        }
        exec::close(exec.as_mut()).await.unwrap();
        assert_eq!(
            out,
            vec![
                ("bb".to_owned(), 2, 100),
                ("cc".to_owned(), 3, 200),
                ("aa".to_owned(), 1, 300),
            ]
        );
    }
}

#[tokio::test]
async fn cached_table_union_scan_historical_snapshot_and_table_dual() {
    let tid = 204;
    let tbl = make_cached_table_info(tid);
    let mut pairs = vec![encode_row_kv(tid, 1, 10, Some("cached"))];
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;

    // 1. Historical read (`start_ts = 9_000 < cache.start = 10_000`, as produced by
    //    `SET @@tidb_snapshot`) must NOT hit cache; it passes through to the child TableReader (TiKV).
    {
        let mut s = MockSession::new(ts_ms(9_000));
        s.vars.snapshot_ts = ts_ms(9_000);
        let plan = make_union_scan_over_table_reader(
            &tbl,
            vec![Range {
                low_val: vec![new_int_datum(i64::MIN)],
                high_val: vec![new_int_datum(i64::MAX)],
                low_exclude: false,
                high_exclude: false,
                collators: vec![tidb_types::collate::get_collator("binary")],
            }],
            false,
            true,
            vec![],
        );
        let tikv_calls = Arc::new(AtomicUsize::new(0));
        let tikv_calls_c = Arc::clone(&tikv_calls);
        let hook = SelectResultHook {
            select_result_func: Some(Arc::new(move |_, _, _, _, _| {
                tikv_calls_c.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    Ok(Box::new(StaticSelectResult {
                        rows: vec![(1, 99, "historical".to_owned())],
                        emitted: false,
                    }) as Box<dyn SelectResult>)
                })
            })),
        };
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            !s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        attach_mock_hook(exec.as_mut(), hook);
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(tikv_calls.load(Ordering::SeqCst), 1);
        assert_eq!(rows, vec![(1, 99, "historical".to_owned())]);
    }

    // 2. PhysicalUnionScan over PhysicalTableDual skips UnionScan cleanly and returns TableDualExec.
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let schema = new_schema(scols.clone());
        let mut dual = PhysicalTableDual {
            sp: PhysicalSchemaProducer::default(),
            row_count: 0,
            names: tidb_types::field_name::NameSlice::new(),
        };
        dual.sp.set_schema(Some(schema));
        let dual_ref: PhysicalPlanRef = Arc::new(dual);
        let mut us = PhysicalUnionScan {
            handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
            ..PhysicalUnionScan::default()
        };
        us.base.set_children(vec![dual_ref]);
        let plan: Plan = Arc::new(us);

        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            exec.as_any()
                .and_then(|a| a.downcast_ref::<crate::union_scan::UnionScanExec>())
                .is_none(),
            "TableDual child should bypass UnionScanExec"
        );
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert!(rows.is_empty());
    }
}

#[tokio::test]
async fn cached_table_union_scan_unique_index_and_selection_child() {
    let tid = 205;
    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.add_flag(PriKeyFlag);
    let c_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: id_ft,
        state: StatePublic,
        ..Default::default()
    });
    let c_k = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("k"),
        offset: 1,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let mut c_ft = FieldType::default();
    c_ft.set_type(TypeVarchar);
    c_ft.set_flen(32);
    c_ft.set_charset("utf8mb4");
    c_ft.set_collate("utf8mb4_bin");
    let c_c = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("c"),
        offset: 2,
        field_type: c_ft,
        state: StatePublic,
        ..Default::default()
    });
    let uk_k = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("uk_k"),
        table: CIStr::new("tc_uk"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        unique: true,
        state: StatePublic,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("tc_uk"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![c_id, c_k, c_c]),
        indices: Some(vec![Arc::clone(&uk_k)]),
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    });

    // Encode both row KVs and UNIQUE index KVs (8-byte handle value <= MaxOldEncodeValueLen=9).
    let utc = tidb_base::gostd::time::utc();
    let mut pairs = Vec::new();
    for (id, k, c) in [(1i64, 30i64, "one"), (2, 10, "two"), (3, 20, "three")] {
        pairs.push(encode_row_kv(tid, id, k, Some(c)));
        let handle = Handle::Int(IntHandle(id));
        let (idx_key, distinct) = tablecodec::gen_index_key(
            &utc,
            &tbl,
            &uk_k,
            tid,
            &mut [new_int_datum(k)],
            Some(&handle),
            None,
        )
        .unwrap();
        assert!(distinct);
        let idx_val = tablecodec::gen_index_value_portal(
            Some(&utc),
            &tbl,
            &uk_k,
            false,
            distinct,
            false,
            &[new_int_datum(k)],
            &handle,
            0,
            &[],
            None,
        )
        .unwrap();
        assert_eq!(idx_val.len(), 8);
        pairs.push((idx_key, idx_val));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
    let full_int_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        low_exclude: false,
        high_exclude: false,
        collators: vec![tidb_types::collate::get_collator("binary")],
    };

    // 1. Unique secondary index covering scan (IndexReader) -> must decode BOTH k and 8-byte id!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_index_reader(
            &tbl,
            vec![full_int_range.clone()],
            false,
            true,
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        let rows = collect_rows_2i(exec.as_mut(), &s).await.unwrap();
        assert_eq!(rows, vec![(10, 2), (20, 3), (30, 1)]);
    }

    // 2. SelectionExec under UnionScan (`UnionScan -> Selection -> TableReader`):
    //    - On cache hit: 0 TiKV RPCs, filtered by UnionScan conditions.
    //    - On cache miss (historical ts): passes through to Selection -> TableReader, filtered by Selection!
    let make_us_sel_tr = |s: &MockSession| -> Plan {
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let schema = new_schema(scols.clone());
        let cond = new_function(
            &*s.get_expr_ctx(),
            ast_funcs::GE,
            new_field_type(TypeLonglong),
            vec![
                Arc::new(Expr::Column((*scols[1]).clone())),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(20),
                    new_field_type(TypeLonglong),
                ))),
            ],
        )
        .unwrap();
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.as_deref().unwrap().to_vec().into(),
            ranges: vec![full_int_range.clone()],
            keep_order: true,
            ..PhysicalTableScan::default()
        };
        ts.sp.set_schema(Some(schema.clone()));
        ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts);

        let mut tr = PhysicalTableReader {
            sp: PhysicalSchemaProducer::default(),
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![ts_ref],
            store_type: TiKV,
            ..PhysicalTableReader::default()
        };
        tr.sp.set_schema(Some(schema));
        tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let tr_ref: PhysicalPlanRef = Arc::new(tr);

        let mut sel = PhysicalSelection {
            conditions: vec![Arc::clone(&cond)].into(),
            ..PhysicalSelection::default()
        };
        sel.base.set_children(vec![tr_ref]);
        let sel_ref: PhysicalPlanRef = Arc::new(sel);

        let mut us = PhysicalUnionScan {
            conditions: vec![cond],
            handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
            ..PhysicalUnionScan::default()
        };
        us.base.set_children(vec![sel_ref]);
        Arc::new(us)
    };

    // 2a. Cache hit through Selection child (0 TiKV RPCs):
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_us_sel_tr(&s);
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        attach_mock_hook(exec.as_mut(), make_panic_hook());
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            rows,
            vec![(1, 30, "one".to_owned()), (3, 20, "three".to_owned())]
        );
    }

    // 2b. Cache miss through Selection child (TiKV returns 3 rows, Selection filters k >= 20):
    {
        let mut s = MockSession::new(ts_ms(9_000));
        let plan = make_us_sel_tr(&s);
        let hook = SelectResultHook {
            select_result_func: Some(Arc::new(move |_, _, _, _, _| {
                Box::pin(async move {
                    Ok(Box::new(StaticSelectResult {
                        rows: vec![
                            (1, 30, "one".to_owned()),
                            (2, 10, "two".to_owned()),
                            (3, 20, "three".to_owned()),
                        ],
                        emitted: false,
                    }) as Box<dyn SelectResult>)
                })
            })),
        };
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        assert!(
            !s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        attach_mock_hook(exec.as_mut(), hook);
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            rows,
            vec![(1, 30, "one".to_owned()), (3, 20, "three".to_owned())]
        );
    }

    // 3. IndexJoin inner UnionScan over IndexLookUpReader (unique index uk_k): 0 TiKV RPCs!
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let inner_plan = make_union_scan_over_index_lookup(
            &tbl,
            vec![full_int_range.clone()],
            false,
            false,
            vec![],
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let prepared = crate::builder::prepare_index_join_inner(&mut b, &mut s, &inner_plan)
            .await
            .expect("prepare_index_join_inner for UnionScan over IndexLookUp");
        let drb = crate::builder::DataReaderBuilder {
            plan: Some(Arc::clone(&inner_plan)),
            builder: b,
            dctx: s.get_dist_sql_ctx(),
            select_result_hook: make_panic_hook(),
            index_join_inner: Some(Arc::new(parking_lot::Mutex::new(prepared))),
            sql_digest_prefetch: None,
        };
        let mut outer_chk = tidb_chunk::chunk::new(&[Arc::new(new_field_type(TypeLonglong))], 2, 2);
        outer_chk.append_int64(0, 20);
        outer_chk.append_int64(0, 10);
        let lookup = [
            IndexJoinLookUpContent {
                keys: vec![new_int_datum(20)],
                row: outer_chk.get_row(0),
                key_cols: Arc::from([0usize]),
                key_col_ids: Arc::from([]),
            },
            IndexJoinLookUpContent {
                keys: vec![new_int_datum(10)],
                row: outer_chk.get_row(1),
                key_cols: Arc::from([0usize]),
                key_col_ids: Arc::from([]),
            },
        ];
        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let st = tidb_expression::EvalState::new();
        let interrupt = Arc::new(AtomicBool::new(false));
        let mut idx_ranges = vec![full_int_range.clone()];
        let mut inner_exec = drb
            .build_executor_for_index_join(
                &ctx,
                &lookup,
                &mut idx_ranges,
                &[0],
                None,
                &st,
                true,
                None,
                &interrupt,
            )
            .await
            .expect("build_executor_for_index_join with cached inner UnionScan IndexLookUp");
        assert!(
            s.vars
                .stmt_ctx()
                .read_from_table_cache
                .load(Ordering::Relaxed)
        );
        let mut out = Vec::new();
        let mut chk = exec::new_first_chunk(inner_exec.as_ref());
        loop {
            exec::next(&ctx, inner_exec.as_mut(), &mut chk)
                .await
                .unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                out.push((
                    row.get_int64(0),
                    row.get_int64(1),
                    String::from_utf8_lossy(row.get_string(2)).into_owned(),
                ));
            }
        }
        exec::close(inner_exec.as_mut()).await.unwrap();
        assert_eq!(
            out,
            vec![(2, 10, "two".to_owned()), (3, 20, "three".to_owned())]
        );
    }
}

/// D16.1 PR-3 (Item 2): verifies `MemIndexLookUpReader` sorted batch lookup preserves exact
/// original index order for both `keep_order=false` and `keep_order=true`, handles `desc=true`,
/// `i64::MIN`/`i64::MAX`, duplicate handles, `v.is_empty()` tombstones, `CommonHandle`, and
/// multi-partition `grouped_kv_ranges`.
#[tokio::test]
async fn d161_mem_index_lookup_batch_order_tombstone_common_handle_and_multipart() {
    let tid = 290;
    let tbl = make_cached_table_info(tid);
    let idx_id = tbl.indices.as_deref().unwrap()[0].id;

    // 1. IntHandle: scrambled handle order (incl. i64::MIN/MAX) + empty-value tombstone (id=400).
    let rows_spec: &[(i64, i64, &str, bool)] = &[
        (500, 10, "r500", false),
        (i64::MIN, 20, "rmin", false),
        (400, 30, "rtomb", true), // tombstone: empty record value
        (10, 40, "r10", false),
        (i64::MAX, 50, "rmax", false),
        (200, 60, "r200", false),
    ];
    let mut pairs = Vec::new();
    for &(id, k, c, is_tombstone) in rows_spec {
        let (rk, rv) = encode_row_kv(tid, id, k, Some(c));
        pairs.push((rk, if is_tombstone { Vec::new() } else { rv }));
        pairs.push(encode_non_unique_index_kv(tid, idx_id, k, id));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;

    let full_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        high_exclude: false,
        ..Range::default()
    };
    let expected_asc = vec![
        (500, 10, "r500".to_owned()),
        (i64::MIN, 20, "rmin".to_owned()),
        (10, 40, "r10".to_owned()),
        (i64::MAX, 50, "rmax".to_owned()),
        (200, 60, "r200".to_owned()),
    ];
    let mut expected_desc = expected_asc.clone();
    expected_desc.reverse();

    for (keep_order, desc, expected) in [
        (false, false, &expected_asc),
        (true, false, &expected_asc),
        (false, true, &expected_desc),
        (true, true, &expected_desc),
    ] {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_index_lookup(
            &tbl,
            vec![full_range.clone()],
            desc,
            keep_order,
            vec![],
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        assert!(b.err.is_none());
        attach_mock_hook(exec.as_mut(), make_panic_hook());
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        assert_eq!(
            &rows, expected,
            "IntHandle mismatch for keep_order={keep_order} desc={desc}"
        );
    }

    // Duplicate handles across overlapping index ranges preserve duplicates in exact order.
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let plan = make_union_scan_over_index_lookup(
            &tbl,
            vec![full_range.clone(), full_range.clone()],
            false,
            false,
            vec![],
            vec![],
        );
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        attach_mock_hook(exec.as_mut(), make_panic_hook());
        let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
        let mut expected_dup = expected_asc.clone();
        expected_dup.extend(expected_asc.iter().cloned());
        assert_eq!(
            rows, expected_dup,
            "duplicate handle lookup must preserve order"
        );
    }

    // 2. CommonHandle scrambled order + tombstone across keep_order={false,true}, desc={false,true}.
    {
        let ch_tid = 291;
        let mut a_ft = FieldType::default();
        a_ft.set_type(TypeVarchar);
        a_ft.set_flen(16);
        a_ft.set_charset("utf8mb4");
        a_ft.set_collate("utf8mb4_bin");
        a_ft.add_flag(PriKeyFlag);
        let mut b_ft = new_field_type(TypeLonglong);
        b_ft.add_flag(PriKeyFlag);
        let c_a = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("a"),
            offset: 0,
            field_type: a_ft,
            state: StatePublic,
            ..Default::default()
        });
        let c_b = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("b"),
            offset: 1,
            field_type: b_ft,
            state: StatePublic,
            ..Default::default()
        });
        let c_v = Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("v"),
            offset: 2,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        });
        let pk_idx = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("tc_ch_d161"),
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("a"),
                    offset: 0,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("b"),
                    offset: 1,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
            ]),
            primary: true,
            unique: true,
            state: StatePublic,
            ..Default::default()
        });
        let sec_idx = Arc::new(IndexInfo {
            id: 2,
            name: CIStr::new("idx_v"),
            table: CIStr::new("tc_ch_d161"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("v"),
                offset: 2,
                length: UnspecifiedLength,
                ..Default::default()
            }]),
            unique: false,
            state: StatePublic,
            ..Default::default()
        });
        let ch_tbl = Arc::new(TableInfo {
            id: ch_tid,
            name: CIStr::new("tc_ch_d161"),
            pk_is_handle: false,
            is_common_handle: true,
            common_handle_version: 1,
            state: StatePublic,
            columns: Some(vec![c_a, c_b, c_v]),
            indices: Some(vec![Arc::clone(&pk_idx), Arc::clone(&sec_idx)]),
            table_cache_status_type: TableCacheStatusEnable,
            ..Default::default()
        });

        let utc = tidb_base::gostd::time::utc();
        let mut ch_pairs = Vec::new();
        for (a_str, b_val, v_val, is_tombstone) in [
            ("zz", 9i64, 100i64, false),
            ("mm", 5i64, 200i64, true), // tombstone
            ("aa", 1i64, 300i64, false),
            ("kk", 3i64, 400i64, false),
        ] {
            let mut da = Datum::default();
            da.set_string(a_str.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
            let db = new_int_datum(b_val);
            let dv = new_int_datum(v_val);
            let mut ch_bytes = Vec::new();
            tidb_codec::encode_key(&utc, &mut ch_bytes, &[da.clone(), db.clone()]).unwrap();
            let handle = Handle::Common(Arc::new(new_common_handle(ch_bytes).unwrap()));

            let mut enc = Encoder::default();
            enc.enable = true;
            let row_val = if is_tombstone {
                Vec::new()
            } else {
                tablecodec::encode_row(
                    Some(&utc),
                    &[da, db, dv.clone()],
                    &[1, 2, 3],
                    None,
                    Some(&mut enc),
                )
                .unwrap()
            };
            ch_pairs.push((
                tablecodec::encode_row_key_with_handle(ch_tid, &handle).0,
                row_val,
            ));

            let (idx_key, distinct) = tablecodec::gen_index_key(
                &utc,
                &ch_tbl,
                &sec_idx,
                ch_tid,
                &mut [dv.clone()],
                Some(&handle),
                None,
            )
            .unwrap();
            let idx_val = tablecodec::gen_index_value_portal(
                Some(&utc),
                &ch_tbl,
                &sec_idx,
                false,
                distinct,
                false,
                &[dv],
                &handle,
                0,
                &[],
                None,
            )
            .unwrap();
            ch_pairs.push((idx_key, idx_val));
        }
        ch_pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let ch_is = build_ready_cached_is(Arc::clone(&ch_tbl), ch_pairs).await;

        let cols = ch_tbl.columns.as_deref().unwrap().to_vec();
        let scols = schema_cols(&ch_tbl, &[0, 1, 2]);
        let schema = new_schema(scols.clone());
        let expected_ch_asc = vec![
            ("zz".to_owned(), 9i64, 100i64),
            ("aa".to_owned(), 1i64, 300i64),
            ("kk".to_owned(), 3i64, 400i64),
        ];
        let mut expected_ch_desc = expected_ch_asc.clone();
        expected_ch_desc.reverse();

        for (keep_order, desc, expected) in [
            (false, false, &expected_ch_asc),
            (true, false, &expected_ch_asc),
            (false, true, &expected_ch_desc),
            (true, true, &expected_ch_desc),
        ] {
            let mut s = MockSession::new(ts_ms(10_200));
            let mut idx_scan = PhysicalIndexScan {
                table: Arc::clone(&ch_tbl),
                index: Arc::clone(&sec_idx),
                columns: vec![
                    Arc::clone(&cols[2]),
                    Arc::clone(&cols[0]),
                    Arc::clone(&cols[1]),
                ]
                .into(),
                ranges: vec![full_range.clone()],
                desc,
                keep_order,
                ..PhysicalIndexScan::default()
            };
            idx_scan
                .sp
                .set_schema(Some(new_schema(schema_cols(&ch_tbl, &[2, 0, 1]))));
            idx_scan.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
                row_count: 10.0,
                ..StatsInfo::default()
            })));
            let is_ref: PhysicalPlanRef = Arc::new(idx_scan);

            let mut ts = PhysicalTableScan {
                table: Arc::clone(&ch_tbl),
                columns: cols.clone().into(),
                ..PhysicalTableScan::default()
            };
            ts.sp.set_schema(Some(schema.clone()));
            ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
                row_count: 10.0,
                ..StatsInfo::default()
            })));
            let ts_ref: PhysicalPlanRef = Arc::new(ts);

            let mut il = PhysicalIndexLookUpReader {
                sp: PhysicalSchemaProducer::default(),
                index_plan: Some(Arc::clone(&is_ref)),
                table_plan: Some(Arc::clone(&ts_ref)),
                index_plans: vec![is_ref],
                table_plans: vec![ts_ref].into(),
                keep_order,
                ..PhysicalIndexLookUpReader::default()
            };
            il.sp.set_schema(Some(schema.clone()));
            il.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
                row_count: 10.0,
                ..StatsInfo::default()
            })));
            let il_ref: PhysicalPlanRef = Arc::new(il);

            let ch_cols = new_common_handle_cols(Arc::clone(&ch_tbl), Arc::clone(&pk_idx), &scols);
            let mut us = PhysicalUnionScan {
                handle_cols: Some(tidb_planner::util::HandleCols::Common(ch_cols)),
                ..PhysicalUnionScan::default()
            };
            us.base.set_children(vec![il_ref]);
            let plan: Plan = Arc::new(us);

            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&ch_is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            assert!(b.err.is_none());
            attach_mock_hook(exec.as_mut(), make_panic_hook());

            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            exec::open(&ctx, exec.as_mut()).await.unwrap();
            let mut chk = exec::new_first_chunk(exec.as_ref());
            let mut got = Vec::new();
            loop {
                exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for r in 0..chk.num_rows() {
                    let row = chk.get_row(r);
                    got.push((
                        String::from_utf8_lossy(row.get_string(0)).into_owned(),
                        row.get_int64(1),
                        row.get_int64(2),
                    ));
                }
            }
            exec::close(exec.as_mut()).await.unwrap();
            assert_eq!(
                &got, expected,
                "CommonHandle mismatch for keep_order={keep_order} desc={desc}"
            );
        }
    }

    // 3. Multi-partition MemIndexLookUpReader via grouped_kv_ranges (physical IDs 301 & 302).
    {
        let p1 = 301i64;
        let p2 = 302i64;
        let mut mp_pairs = Vec::new();
        for (pid, id, k, c) in [
            (p1, 90, 10, "p1_90"),
            (p1, 20, 20, "p1_20"),
            (p2, 70, 5, "p2_70"),
            (p2, 15, 30, "p2_15"),
        ] {
            mp_pairs.push(encode_row_kv(pid, id, k, Some(c)));
            mp_pairs.push(encode_non_unique_index_kv(pid, idx_id, k, id));
        }
        mp_pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut bld = ImmutableKvCacheBuilder::new(1024 * 1024);
        for (k, v) in &mp_pairs {
            bld.push(k, v).unwrap();
        }
        let cache = Arc::new(bld.finish());
        let p1_range = tidb_kv::key::KeyRange {
            start_key: tablecodec::encode_index_seek_key(p1, idx_id, &[]),
            end_key: tablecodec::encode_index_seek_key(p1, idx_id + 1, &[]),
        };
        let p2_range = tidb_kv::key::KeyRange {
            start_key: tablecodec::encode_index_seek_key(p2, idx_id, &[]),
            end_key: tablecodec::encode_index_seek_key(p2, idx_id + 1, &[]),
        };
        for (desc, expected_ids) in [(false, vec![90, 20, 70, 15]), (true, vec![15, 70, 20, 90])] {
            let mut s = MockSession::new(ts_ms(10_200));
            let plan = make_union_scan_over_index_lookup(
                &tbl,
                vec![full_range.clone()],
                desc,
                false,
                vec![],
                vec![],
            );
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            assert!(b.err.is_none());
            let us = exec
                .as_any_mut()
                .expect("any")
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .expect("UnionScanExec");
            us.cache_table = Some(Arc::clone(&cache));
            us.compare_exec.desc = desc;
            let idx_lookup = us
                .base
                .base
                .meta
                .children(0)
                .as_mut()
                .as_any_mut()
                .expect("any")
                .downcast_mut::<crate::distsql::IndexLookUpExecutor>()
                .expect("IndexLookUpExecutor");
            idx_lookup.grouped_kv_ranges = vec![
                crate::distsql::KvRangesWithPhysicalTblID {
                    physical_table_id: p1,
                    key_ranges: vec![p1_range.clone()],
                },
                crate::distsql::KvRangesWithPhysicalTblID {
                    physical_table_id: p2,
                    key_ranges: vec![p2_range.clone()],
                },
            ];
            let child_ref = us
                .base
                .base
                .meta
                .child_ref(0)
                .expect("child ref")
                .as_any()
                .expect("any")
                .downcast_ref::<crate::distsql::IndexLookUpExecutor>()
                .expect("IndexLookUpExecutor");
            let reader = crate::mem_reader::build_mem_index_look_up_reader(us, child_ref);
            let eval_ctx = us.expr_ctx.get_eval_ctx();
            let mut iter = reader.get_mem_rows_iter(eval_ctx.as_ref()).unwrap();
            let mut ids = Vec::new();
            while let Some(row) = iter.next(eval_ctx.as_ref()).unwrap() {
                ids.push(row[0].get_int64());
            }
            iter.close();
            assert_eq!(ids, expected_ids, "multi-partition mismatch desc={desc}");
        }
    }
}

/// D16.1 PR-4 (Item 3, Option B): verifies 1024-row batch decode + single-conjunct
/// `vectorized_filter` / multi-conjunct row-major `eval_bool_with_type_ctx` across batch_size
/// boundaries (pre-filled `req`, low/0%/100% selectivity across >1024 rows), mixed new/old row
/// formats, NULL short-circuiting (no spurious warnings on NULL rows), prepared `?` `ParamMarker`,
/// `enable_vectorized_expression = false` fallback, and `TruncateAsWarning` parity.
#[tokio::test]
async fn d161_cached_table_vectorized_filter_null_short_circuit_and_warnings() {
    let tid = 295;
    let tbl = make_cached_table_info(tid);
    let full_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        high_exclude: false,
        ..Range::default()
    };

    // 1. Multi-batch (>1024 rows) + mixed new-format & old-format rows + prepared `?` ParamMarker.
    {
        let mut pairs = Vec::with_capacity(2500);
        for id in 1i64..=2500 {
            let k = id;
            let c_str = format!("r{id}");
            let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(id))).0;
            let dk = new_int_datum(k);
            let mut dc = Datum::default();
            dc.set_string(c_str.into_bytes(), "utf8mb4_bin".to_owned());
            // Interleave old-format rows every 317th row (across batch boundaries).
            let val = if id % 317 == 0 {
                tablecodec::encode_row(None, &[dk, dc], &[2, 3], None, None).unwrap()
            } else {
                let mut enc = Encoder::default();
                enc.enable = true;
                tablecodec::encode_row(None, &[dk, dc], &[2, 3], None, Some(&mut enc)).unwrap()
            };
            pairs.push((key, val));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;

        let scols = schema_cols(&tbl, &[0, 1, 2]);
        for enable_vec in [true, false] {
            // (a) Low selectivity across 3 batches using prepared ParamMarker `?` (k >= 2450).
            {
                let mut s = MockSession::new(ts_ms(10_200));
                s.vars.enable_vectorized_expression = enable_vec;
                let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(vec![
                    tidb_sessionctx::exprstatic::with_param_list(&[new_int_datum(2450)]),
                ]);
                s.expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
                    tidb_sessionctx::exprstatic::with_eval_ctx(eval_ctx),
                ]);
                let mut param_c = Constant::new(Datum::default(), new_field_type(TypeLonglong));
                param_c.param_marker = Some(tidb_expression::constant::ParamMarker { order: 0 });
                let cond = new_function(
                    &*s.get_expr_ctx(),
                    ast_funcs::GE,
                    new_field_type(TypeLonglong),
                    vec![
                        Arc::new(Expr::Column((*scols[1]).clone())),
                        Arc::new(Expr::Constant(param_c)),
                    ],
                )
                .unwrap();
                let plan = make_union_scan_over_table_reader(
                    &tbl,
                    vec![full_range.clone()],
                    false,
                    true,
                    vec![cond],
                );
                let mut b = new_executor_builder(
                    &s,
                    Some(Arc::clone(&is)),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut exec = b
                    .build(&mut s, Some(&plan))
                    .await
                    .unwrap_or_else(|| panic!("b.build failed: {:?}", b.err));
                attach_mock_hook(exec.as_mut(), make_panic_hook());
                let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
                let got_ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
                let exp_ids: Vec<i64> = (2450..=2500).collect();
                assert_eq!(
                    got_ids, exp_ids,
                    "param marker mismatch enable_vec={enable_vec}"
                );
            }

            // (b) 0% selectivity (k >= 999999) and 100% selectivity (k >= 1) + pre-filled req boundary.
            for (threshold, expected_len) in [(999_999i64, 0usize), (1i64, 2500usize)] {
                let mut s = MockSession::new(ts_ms(10_200));
                s.vars.enable_vectorized_expression = enable_vec;
                let cond = new_function(
                    &*s.get_expr_ctx(),
                    ast_funcs::GE,
                    new_field_type(TypeLonglong),
                    vec![
                        Arc::new(Expr::Column((*scols[1]).clone())),
                        Arc::new(Expr::Constant(Constant::new(
                            new_int_datum(threshold),
                            new_field_type(TypeLonglong),
                        ))),
                    ],
                )
                .unwrap();
                let plan = make_union_scan_over_table_reader(
                    &tbl,
                    vec![full_range.clone()],
                    false,
                    true,
                    vec![cond],
                );
                let mut b = new_executor_builder(
                    &s,
                    Some(Arc::clone(&is)),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut exec = b
                    .build(&mut s, Some(&plan))
                    .await
                    .unwrap_or_else(|| panic!("b.build failed: {:?}", b.err));
                attach_mock_hook(exec.as_mut(), make_panic_hook());
                let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
                assert_eq!(
                    rows.len(),
                    expected_len,
                    "selectivity threshold={threshold} enable_vec={enable_vec}"
                );
            }

            // (c) Direct `next_batch` call with pre-filled `req` (req.num_rows() > 0) must never
            // overflow `batch_size`.
            {
                let mut s = MockSession::new(ts_ms(10_200));
                s.vars.enable_vectorized_expression = enable_vec;
                let cond = new_function(
                    &*s.get_expr_ctx(),
                    ast_funcs::GE,
                    new_field_type(TypeLonglong),
                    vec![
                        Arc::new(Expr::Column((*scols[1]).clone())),
                        Arc::new(Expr::Constant(Constant::new(
                            new_int_datum(1),
                            new_field_type(TypeLonglong),
                        ))),
                    ],
                )
                .unwrap();
                let plan = make_union_scan_over_table_reader(
                    &tbl,
                    vec![full_range.clone()],
                    false,
                    true,
                    vec![cond],
                );
                let mut b = new_executor_builder(
                    &s,
                    Some(Arc::clone(&is)),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut exec = b
                    .build(&mut s, Some(&plan))
                    .await
                    .unwrap_or_else(|| panic!("b.build failed: {:?}", b.err));
                let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
                exec::open(&ctx, exec.as_mut()).await.unwrap();
                let us = exec
                    .as_any_mut()
                    .expect("any")
                    .downcast_mut::<crate::union_scan::UnionScanExec>()
                    .expect("UnionScanExec");
                let eval_ctx = us.expr_ctx.get_eval_ctx();
                let mut req = tidb_chunk::chunk::new(exec::ret_types(us), 64, 64);
                // Pre-fill 10 dummy rows in `req`.
                for i in 0..10i64 {
                    req.append_int64(0, -i);
                    req.append_int64(1, -i);
                    req.append_string(2, b"pre");
                }
                let iter = us.added_rows_iter.as_mut().expect("iter");
                assert!(iter.next_batch(eval_ctx.as_ref(), &mut req, 32).unwrap());
                assert_eq!(req.num_rows(), 32, "next_batch must stop at batch_size=32");
                assert_eq!(req.get_row(10).get_int64(0), 1);
                assert_eq!(req.get_row(31).get_int64(0), 22);
                iter.close();
            }
        }
    }

    // 2. NULL short-circuiting anti-regression + #1370 multi-conjunct warning count/content parity.
    {
        let mut pairs = Vec::new();
        // Rows 1 & 2 have `k = NULL` and `c = "bad_num"`: conjunct 1 (`k > 0`) evaluates to NULL
        // (ETInt), so conjunct 2 (`CAST(c AS SIGNED) > 0`) MUST NOT run and MUST emit 0 warnings!
        // Rows 3 & 4 have `k = 10` and `c = "12x"` / `"34y"`: conjunct 1 passes, so conjunct 2
        // runs and emits 1 TruncateAsWarning per row (2 total).
        for (id, k_opt, c_str) in [
            (1i64, None, "bad_num_1"),
            (2i64, None, "bad_num_2"),
            (3i64, Some(10i64), "12x"),
            (4i64, Some(20i64), "34y"),
            (5i64, Some(0i64), "bad_zero_row"),
        ] {
            let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(id))).0;
            let mut dc = Datum::default();
            dc.set_string(c_str.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
            let mut enc = Encoder::default();
            enc.enable = true;
            let val = if let Some(k) = k_opt {
                tablecodec::encode_row(None, &[new_int_datum(k), dc], &[2, 3], None, Some(&mut enc))
                    .unwrap()
            } else {
                tablecodec::encode_row(None, &[dc], &[3], None, Some(&mut enc)).unwrap()
            };
            pairs.push((key, val));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
        let scols = schema_cols(&tbl, &[0, 1, 2]);

        let mut results_by_mode = Vec::new();
        for enable_vec in [true, false] {
            let mut s = MockSession::new(ts_ms(10_200));
            s.vars.enable_vectorized_expression = enable_vec;
            let warn_handler = Arc::new(tidb_base::contextutil::StaticWarnHandler::default());
            let flags = tidb_types::context::Flags::default().with_truncate_as_warning(true);
            let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(vec![
                tidb_sessionctx::exprstatic::with_type_flags(flags),
                tidb_sessionctx::exprstatic::with_warn_handler(Some(Arc::clone(&warn_handler)
                    as Arc<dyn tidb_base::contextutil::WarnHandler + Send + Sync>)),
            ]);
            s.expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
                tidb_sessionctx::exprstatic::with_eval_ctx(eval_ctx),
            ]);
            let ectx = s.get_expr_ctx();
            let c1 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    Arc::new(Expr::Column((*scols[1]).clone())),
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let cast_c = tidb_expression::builtin_cast::build_cast_function(
                &*ectx,
                Arc::new(Expr::Column((*scols[2]).clone())),
                new_field_type(TypeLonglong),
            )
            .unwrap();
            let c2 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    cast_c,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let plan = make_union_scan_over_table_reader(
                &tbl,
                vec![full_range.clone()],
                false,
                true,
                vec![c1, c2],
            );
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            attach_mock_hook(exec.as_mut(), make_panic_hook());
            let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
            let mut warns: Vec<String> =
                tidb_base::contextutil::WarnHandler::copy_warnings(&*warn_handler, Vec::new())
                    .into_iter()
                    .map(|w| w.err.to_string())
                    .collect();
            warns.sort();
            results_by_mode.push((rows, warns));
        }

        // Exact rows and exact 2 warnings (ONLY for rows 3 & 4 — ZERO warnings for NULL rows 1 & 2!).
        assert_eq!(
            results_by_mode[0].0,
            vec![(3, 10, "12x".to_owned()), (4, 20, "34y".to_owned())]
        );
        assert_eq!(results_by_mode[0].1.len(), 2);
        assert_eq!(
            results_by_mode[0], results_by_mode[1],
            "multi-conjunct filter must match across vec=true/false on rows and warnings"
        );
    }
}

/// D16.1 PR-4 (Item 3, Option B): multi-conjunct predicates (`conditions.len() > 1`) must evaluate
/// strictly row-major via `eval_bool_with_type_ctx` in both `enable_vectorized_expression = true`
/// and `false`, matching Go cached-table `memTableReader` on:
/// 1. First-error identity when two conjuncts error on different rows of the same batch
///    (Lucky's BIGINT overflow repro: row 1 conjunct 2 must error before row 2 conjunct 1).
/// 2. Warning count accumulated before an error (only rows preceding the failing row/conjunct).
/// 3. Row-major warning ordering across multiple warning-producing conjuncts on success paths.
#[tokio::test]
async fn d161_cached_table_multi_conjunct_row_major_error_and_warnings() {
    let tid = 296;
    let tbl = make_cached_table_info(tid);
    let full_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        high_exclude: false,
        ..Range::default()
    };

    let encode_rows = |rows: &[(i64, i64, &str)]| {
        let mut pairs = Vec::with_capacity(rows.len());
        for &(id, k, c_str) in rows {
            let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(id))).0;
            let mut dc = Datum::default();
            dc.set_string(c_str.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
            let mut enc = Encoder::default();
            enc.enable = true;
            let val = tablecodec::encode_row(
                None,
                &[new_int_datum(k), dc],
                &[2, 3],
                None,
                Some(&mut enc),
            )
            .unwrap();
            pairs.push((key, val));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        pairs
    };

    let scols = schema_cols(&tbl, &[0, 1, 2]);

    // 1. Lucky's exact BIGINT overflow repro:
    //    rows (1, 5), (2, 0); conditions [id + 9223372036854775806 > 0, k + 9223372036854775807 > 0].
    //    Row 1: c1 = i64::MAX (ok), c2 = 5 + i64::MAX (overflows -> 1690 naming 9223372036854775807).
    //    Conjunct-major would evaluate c1 on row 2 first and return 1690 naming 9223372036854775806.
    {
        let is =
            build_ready_cached_is(Arc::clone(&tbl), encode_rows(&[(1, 5, "a"), (2, 0, "b")])).await;
        for enable_vec in [true, false] {
            let mut s = MockSession::new(ts_ms(10_200));
            s.vars.enable_vectorized_expression = enable_vec;
            let ectx = s.get_expr_ctx();
            let id_plus = new_function(
                &*ectx,
                ast_funcs::Plus,
                new_field_type(TypeLonglong),
                vec![
                    Arc::new(Expr::Column((*scols[0]).clone())),
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(i64::MAX - 1),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let c1 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    id_plus,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let k_plus = new_function(
                &*ectx,
                ast_funcs::Plus,
                new_field_type(TypeLonglong),
                vec![
                    Arc::new(Expr::Column((*scols[1]).clone())),
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(i64::MAX),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let c2 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    k_plus,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let plan = make_union_scan_over_table_reader(
                &tbl,
                vec![full_range.clone()],
                false,
                true,
                vec![c1, c2],
            );
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            attach_mock_hook(exec.as_mut(), make_panic_hook());
            let err = collect_rows_3(exec.as_mut(), &s)
                .await
                .expect_err("expected BIGINT overflow error");
            let msg = err.to_string();
            assert!(
                msg.contains("1690") && msg.contains("9223372036854775807"),
                "expected row-1 conjunct-2 overflow (9223372036854775807) for enable_vec={enable_vec}, got: {msg}"
            );
        }
    }

    // 2. Warning count before error: row 1 emits 1 warning on c1 then errors on c2; row 2's c1
    //    MUST NOT run before row 1's c2 errors (exact 1 warning, not 2).
    {
        let is = build_ready_cached_is(
            Arc::clone(&tbl),
            encode_rows(&[(1, 5, "12x"), (2, 0, "34y")]),
        )
        .await;
        for enable_vec in [true, false] {
            let mut s = MockSession::new(ts_ms(10_200));
            s.vars.enable_vectorized_expression = enable_vec;
            let warn_handler = Arc::new(tidb_base::contextutil::StaticWarnHandler::default());
            let flags = tidb_types::context::Flags::default().with_truncate_as_warning(true);
            let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(vec![
                tidb_sessionctx::exprstatic::with_type_flags(flags),
                tidb_sessionctx::exprstatic::with_warn_handler(Some(Arc::clone(&warn_handler)
                    as Arc<dyn tidb_base::contextutil::WarnHandler + Send + Sync>)),
            ]);
            s.expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
                tidb_sessionctx::exprstatic::with_eval_ctx(eval_ctx),
            ]);
            let ectx = s.get_expr_ctx();
            let cast_c = tidb_expression::builtin_cast::build_cast_function(
                &*ectx,
                Arc::new(Expr::Column((*scols[2]).clone())),
                new_field_type(TypeLonglong),
            )
            .unwrap();
            let c1 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    cast_c,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let k_plus = new_function(
                &*ectx,
                ast_funcs::Plus,
                new_field_type(TypeLonglong),
                vec![
                    Arc::new(Expr::Column((*scols[1]).clone())),
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(i64::MAX),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let c2 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    k_plus,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let plan = make_union_scan_over_table_reader(
                &tbl,
                vec![full_range.clone()],
                false,
                true,
                vec![c1, c2],
            );
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            attach_mock_hook(exec.as_mut(), make_panic_hook());
            let err = collect_rows_3(exec.as_mut(), &s)
                .await
                .expect_err("expected BIGINT overflow error");
            assert!(err.to_string().contains("1690"));
            let warns: Vec<String> =
                tidb_base::contextutil::WarnHandler::copy_warnings(&*warn_handler, Vec::new())
                    .into_iter()
                    .map(|w| w.err.to_string())
                    .collect();
            assert_eq!(
                warns.len(),
                1,
                "expected exactly 1 warning before row-1 c2 error (enable_vec={enable_vec}), got: {warns:?}"
            );
            assert!(
                warns[0].contains("12x"),
                "expected row-1 warning '12x', got: {}",
                warns[0]
            );
        }
    }

    // 3. Row-major warning order on success path: two warning-producing conjuncts over 2 rows must
    //    interleave by row (row1-c1, row1-c2, row2-c1, row2-c2), not conjunct-major.
    {
        let is = build_ready_cached_is(
            Arc::clone(&tbl),
            encode_rows(&[(1, 10, "12a"), (2, 20, "34b")]),
        )
        .await;
        for enable_vec in [true, false] {
            let mut s = MockSession::new(ts_ms(10_200));
            s.vars.enable_vectorized_expression = enable_vec;
            let warn_handler = Arc::new(tidb_base::contextutil::StaticWarnHandler::default());
            let flags = tidb_types::context::Flags::default().with_truncate_as_warning(true);
            let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(vec![
                tidb_sessionctx::exprstatic::with_type_flags(flags),
                tidb_sessionctx::exprstatic::with_warn_handler(Some(Arc::clone(&warn_handler)
                    as Arc<dyn tidb_base::contextutil::WarnHandler + Send + Sync>)),
            ]);
            s.expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
                tidb_sessionctx::exprstatic::with_eval_ctx(eval_ctx),
            ]);
            let ectx = s.get_expr_ctx();
            let cast_c1 = tidb_expression::builtin_cast::build_cast_function(
                &*ectx,
                Arc::new(Expr::Column((*scols[2]).clone())),
                new_field_type(TypeLonglong),
            )
            .unwrap();
            let c1 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    cast_c1,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let mut z_datum = Datum::default();
            z_datum.set_string("z".as_bytes().to_vec(), "utf8mb4_bin".to_owned());
            let concat_c = new_function(
                &*ectx,
                ast_funcs::Concat,
                new_field_type(TypeVarchar),
                vec![
                    Arc::new(Expr::Column((*scols[2]).clone())),
                    Arc::new(Expr::Constant(Constant::new(
                        z_datum,
                        new_field_type(TypeVarchar),
                    ))),
                ],
            )
            .unwrap();
            let cast_c2 = tidb_expression::builtin_cast::build_cast_function(
                &*ectx,
                concat_c,
                new_field_type(TypeLonglong),
            )
            .unwrap();
            let c2 = new_function(
                &*ectx,
                ast_funcs::GT,
                new_field_type(TypeLonglong),
                vec![
                    cast_c2,
                    Arc::new(Expr::Constant(Constant::new(
                        new_int_datum(0),
                        new_field_type(TypeLonglong),
                    ))),
                ],
            )
            .unwrap();
            let plan = make_union_scan_over_table_reader(
                &tbl,
                vec![full_range.clone()],
                false,
                true,
                vec![c1, c2],
            );
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            attach_mock_hook(exec.as_mut(), make_panic_hook());
            let rows = collect_rows_3(exec.as_mut(), &s).await.unwrap();
            assert_eq!(rows.len(), 2);
            let warns: Vec<String> =
                tidb_base::contextutil::WarnHandler::copy_warnings(&*warn_handler, Vec::new())
                    .into_iter()
                    .map(|w| w.err.to_string())
                    .collect();
            assert_eq!(warns.len(), 4, "enable_vec={enable_vec}: {warns:?}");
            assert!(
                warns[0].contains("'12a'")
                    && warns[1].contains("'12az'")
                    && warns[2].contains("'34b'")
                    && warns[3].contains("'34bz'"),
                "expected row-major warning order [12a, 12az, 34b, 34bz] for enable_vec={enable_vec}, got: {warns:?}"
            );
        }
    }
}

fn make_wide_cached_table_info(tid: i64, num_cols: usize) -> Arc<TableInfo> {
    assert!(num_cols >= 3);
    let mut cols = Vec::with_capacity(num_cols);
    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.add_flag(PriKeyFlag);
    cols.push(Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: id_ft,
        state: StatePublic,
        ..Default::default()
    }));
    cols.push(Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("k"),
        offset: 1,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..Default::default()
    }));
    for i in 2..num_cols {
        let ft = if i % 3 == 0 {
            let mut vft = FieldType::default();
            vft.set_type(TypeVarchar);
            vft.set_flen(64);
            vft.set_charset("utf8mb4");
            vft.set_collate("utf8mb4_bin");
            vft
        } else {
            new_field_type(TypeLonglong)
        };
        cols.push(Arc::new(ColumnInfo {
            id: (i + 1) as i64,
            name: CIStr::new(&format!("c{i}")),
            offset: i as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        }));
    }
    let idx_k = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_k"),
        table: CIStr::new("tc_wide"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        unique: false,
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("tc_wide"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(cols),
        indices: Some(vec![idx_k]),
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    })
}

fn encode_wide_row_kv(tid: i64, num_cols: usize, id: i64, k: i64) -> (Vec<u8>, Vec<u8>) {
    let mut enc = Encoder::default();
    enc.enable = true;
    let mut datums = Vec::with_capacity(num_cols - 1);
    let mut col_ids = Vec::with_capacity(num_cols - 1);
    datums.push(new_int_datum(k));
    col_ids.push(2i64);
    for i in 2..num_cols {
        if i % 3 == 0 {
            let mut d = Datum::default();
            d.set_string(
                format!("val_{id}_{i}").into_bytes(),
                "utf8mb4_bin".to_owned(),
            );
            datums.push(d);
        } else {
            datums.push(new_int_datum(id * 1000 + i as i64));
        }
        col_ids.push((i + 1) as i64);
    }
    let val = tablecodec::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
    let key = tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(id))).0;
    (key, val)
}

fn make_wide_union_scan_over_index_lookup(
    tbl: &Arc<TableInfo>,
    ranges: Vec<Range>,
    conds: Vec<ExprRef>,
) -> Plan {
    let cols = tbl.columns.as_deref().unwrap().to_vec();
    let all_idxs: Vec<usize> = (0..cols.len()).collect();
    let scols = schema_cols(tbl, &all_idxs);
    let schema = new_schema(scols.clone());
    let idx = Arc::clone(&tbl.indices.as_deref().unwrap()[0]);

    let mut is = PhysicalIndexScan {
        table: Arc::clone(tbl),
        index: idx,
        columns: vec![Arc::clone(&cols[1]), Arc::clone(&cols[0])].into(),
        ranges,
        ..PhysicalIndexScan::default()
    };
    is.sp
        .set_schema(Some(new_schema(schema_cols(tbl, &[1, 0]))));
    is.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 1.0,
        ..StatsInfo::default()
    })));
    let is_ref: PhysicalPlanRef = Arc::new(is);

    let mut ts = PhysicalTableScan {
        table: Arc::clone(tbl),
        columns: cols.into(),
        ..PhysicalTableScan::default()
    };
    ts.sp.set_schema(Some(schema.clone()));
    ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 1.0,
        ..StatsInfo::default()
    })));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut il = PhysicalIndexLookUpReader {
        sp: PhysicalSchemaProducer::default(),
        index_plan: Some(Arc::clone(&is_ref)),
        table_plan: Some(Arc::clone(&ts_ref)),
        index_plans: vec![is_ref],
        table_plans: vec![ts_ref].into(),
        ..PhysicalIndexLookUpReader::default()
    };
    il.sp.set_schema(Some(schema));
    il.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 1.0,
        ..StatsInfo::default()
    })));
    let il_ref: PhysicalPlanRef = Arc::new(il);

    let mut us = PhysicalUnionScan {
        conditions: conds,
        handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
        ..PhysicalUnionScan::default()
    };
    us.base.set_children(vec![il_ref]);
    Arc::new(us)
}

#[tokio::test]
#[ignore]
async fn bench_1415_wide_147_cached_table_index_lookup() {
    use std::time::Instant;
    const NUM_COLS: usize = 147;
    const NUM_ROWS: usize = 500;
    let tid = 91415;
    let tbl = make_wide_cached_table_info(tid, NUM_COLS);
    let mut kvs = Vec::with_capacity(NUM_ROWS * 2);
    for id in 1..=(NUM_ROWS as i64) {
        let k = id; // 1 row per k
        kvs.push(encode_wide_row_kv(tid, NUM_COLS, id, k));
        kvs.push(encode_non_unique_index_kv(tid, 1, k, id));
    }
    // Also add 5 rows sharing k = 9999 for the 5-row lookup case.
    for j in 1..=5i64 {
        let id = 10_000 + j;
        kvs.push(encode_wide_row_kv(tid, NUM_COLS, id, 9999));
        kvs.push(encode_non_unique_index_kv(tid, 1, 9999, id));
    }
    kvs.sort_by(|a, b| a.0.cmp(&b.0));

    let is: crate::glue::InfoSchemaRef = build_ready_cached_is(Arc::clone(&tbl), kvs).await;
    let mut s = MockSession::new(ts_ms(10_200));
    let ectx = s.get_expr_ctx();
    let all_idxs: Vec<usize> = (0..NUM_COLS).collect();
    let scols = schema_cols(&tbl, &all_idxs);

    // Condition: k = 250 (typical pushed-down predicate on UnionScan).
    let cond_eq_250 = new_function(
        &*ectx,
        ast_funcs::EQ,
        new_field_type(TypeLonglong),
        vec![
            Arc::new(Expr::Column((*scols[1]).clone())),
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(250),
                new_field_type(TypeLonglong),
            ))),
        ],
    )
    .unwrap();
    let cond_eq_9999 = new_function(
        &*ectx,
        ast_funcs::EQ,
        new_field_type(TypeLonglong),
        vec![
            Arc::new(Expr::Column((*scols[1]).clone())),
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(9999),
                new_field_type(TypeLonglong),
            ))),
        ],
    )
    .unwrap();

    let range_250 = Range {
        low_val: vec![new_int_datum(250)],
        high_val: vec![new_int_datum(250)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let range_9999 = Range {
        low_val: vec![new_int_datum(9999)],
        high_val: vec![new_int_datum(9999)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    let plan_1row_cond =
        make_wide_union_scan_over_index_lookup(&tbl, vec![range_250.clone()], vec![cond_eq_250]);
    let plan_1row_nocond = make_wide_union_scan_over_index_lookup(&tbl, vec![range_250], vec![]);
    let plan_5row_cond =
        make_wide_union_scan_over_index_lookup(&tbl, vec![range_9999], vec![cond_eq_9999]);

    let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());

    // 1. Chunk::reset() microbenchmark (147 cols)
    let ret_fts: Vec<Arc<FieldType>> = tbl
        .columns
        .as_deref()
        .unwrap()
        .iter()
        .map(|c| Arc::new(c.field_type.clone()))
        .collect();
    let mut reset_chk = tidb_chunk::chunk::new(&ret_fts, 32, 1024);
    let reset_iters = 50_000usize;
    let t0 = Instant::now();
    for _ in 0..reset_iters {
        reset_chk.reset();
        std::hint::black_box(reset_chk.num_rows());
    }
    let reset_ns = t0.elapsed().as_nanos() as f64 / reset_iters as f64;
    eprintln!("[BENCH #1415] chunk_reset_147cols: {reset_ns:.1} ns/op");

    // Helper to run build+open+next+next(EOF)+close loop.
    async fn run_case(
        label: &str,
        plan: &Plan,
        s: &mut MockSession,
        is: &crate::glue::InfoSchemaRef,
        exec_ctx: &ExecCtx,
        iters: usize,
        expected_rows: usize,
    ) {
        // Warmup
        for _ in 0..20 {
            let mut b =
                new_executor_builder(s, Some(Arc::clone(is)), Arc::new(TelemetryInfo::default()));
            let mut exec = b.build(s, Some(plan)).await.unwrap();
            exec.open(exec_ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(exec.as_ref());
            let mut rows = 0usize;
            loop {
                exec.next(exec_ctx, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                rows += chk.num_rows();
            }
            assert_eq!(rows, expected_rows);
            exec.close().await.unwrap();
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            let mut b =
                new_executor_builder(s, Some(Arc::clone(is)), Arc::new(TelemetryInfo::default()));
            let mut exec = b.build(s, Some(plan)).await.unwrap();
            exec.open(exec_ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(exec.as_ref());
            let mut rows = 0usize;
            loop {
                exec.next(exec_ctx, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                rows += chk.num_rows();
            }
            assert_eq!(rows, expected_rows);
            exec.close().await.unwrap();
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        eprintln!("[BENCH #1415] {label} (fresh req): {us:.2} us/query");
    }

    run_case(
        "147col_idx_lookup_1row_with_cond",
        &plan_1row_cond,
        &mut s,
        &is,
        &exec_ctx,
        2000,
        1,
    )
    .await;
    run_case(
        "147col_idx_lookup_1row_no_cond",
        &plan_1row_nocond,
        &mut s,
        &is,
        &exec_ctx,
        2000,
        1,
    )
    .await;
    run_case(
        "147col_idx_lookup_5row_with_cond",
        &plan_5row_cond,
        &mut s,
        &is,
        &exec_ctx,
        1000,
        5,
    )
    .await;

    // Also measure with reused req chunk (simulating ClientConn::write_chunks chunk reuse).
    let mut reused_chk: Option<Chunk> = None;
    let iters = 2000usize;
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan_1row_cond)).await.unwrap();
        exec.open(&exec_ctx).await.unwrap();
        let mut chk = reused_chk
            .take()
            .unwrap_or_else(|| exec::new_first_chunk(exec.as_ref()));
        let mut rows = 0usize;
        loop {
            exec.next(&exec_ctx, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            rows += chk.num_rows();
        }
        assert_eq!(rows, 1);
        exec.close().await.unwrap();
        reused_chk = Some(chk);
    }
    let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
    eprintln!("[BENCH #1415] 147col_idx_lookup_1row_with_cond (reused req): {us:.2} us/query");
}

#[tokio::test]
async fn issue_1415_wide_147_cached_table_index_lookup_and_range_parity() {
    const NUM_COLS: usize = 147;
    let tid = 91416;
    let tbl = make_wide_cached_table_info(tid, NUM_COLS);
    let mut kvs = Vec::new();
    // Single-row key k = 42, multi-row key k = 77 (5 rows), and non-matching filter row k = 88.
    for (id, k) in [
        (1, 42),
        (10, 77),
        (11, 77),
        (12, 77),
        (13, 77),
        (14, 77),
        (20, 88),
    ] {
        kvs.push(encode_wide_row_kv(tid, NUM_COLS, id, k));
        kvs.push(encode_non_unique_index_kv(tid, 1, k, id));
    }
    kvs.sort_by(|a, b| a.0.cmp(&b.0));

    let is: crate::glue::InfoSchemaRef = build_ready_cached_is(Arc::clone(&tbl), kvs).await;
    let mut s = MockSession::new(ts_ms(10_200));
    let ectx = s.get_expr_ctx();
    let all_idxs: Vec<usize> = (0..NUM_COLS).collect();
    let scols = schema_cols(&tbl, &all_idxs);
    let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());

    let eq_col = |col_idx: usize, val: i64| {
        new_function(
            &*ectx,
            ast_funcs::EQ,
            new_field_type(TypeLonglong),
            vec![
                Arc::new(Expr::Column((*scols[col_idx]).clone())),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(val),
                    new_field_type(TypeLonglong),
                ))),
            ],
        )
        .unwrap()
    };
    let gt_col = |col_idx: usize, val: i64| {
        new_function(
            &*ectx,
            ast_funcs::GT,
            new_field_type(TypeLonglong),
            vec![
                Arc::new(Expr::Column((*scols[col_idx]).clone())),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(val),
                    new_field_type(TypeLonglong),
                ))),
            ],
        )
        .unwrap()
    };
    let pt_range = |v: i64| Range {
        low_val: vec![new_int_datum(v)],
        high_val: vec![new_int_datum(v)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    // Helper: execute plan (reusing `cached_req` via `try_reuse_for`), assert every single column
    // value on every returned row, and return the matched `id`s.
    async fn run_and_verify(
        plan: &Plan,
        s: &mut MockSession,
        is: &crate::glue::InfoSchemaRef,
        exec_ctx: &ExecCtx,
        cached_req: &mut Option<Chunk>,
    ) -> Vec<i64> {
        let mut b =
            new_executor_builder(s, Some(Arc::clone(is)), Arc::new(TelemetryInfo::default()));
        let mut exec = b.build(s, Some(plan)).await.unwrap();
        attach_mock_hook(exec.as_mut(), make_panic_hook());
        exec.open(exec_ctx).await.unwrap();
        let mut req = if let Some(mut chk) = cached_req.take()
            && chk.try_reuse_for(
                exec.ret_field_types(),
                exec.init_cap().max(0) as usize,
                exec.max_chunk_size().max(0) as usize,
            ) {
            chk
        } else {
            exec::new_first_chunk(exec.as_ref())
        };
        let mut ids = Vec::new();
        loop {
            exec.next(exec_ctx, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for r in 0..req.num_rows() {
                let row = req.get_row(r);
                let id = row.get_int64(0);
                ids.push(id);
                for i in 2..NUM_COLS {
                    if i % 3 == 0 {
                        assert_eq!(row.get_string(i), format!("val_{id}_{i}").as_bytes());
                    } else {
                        assert_eq!(row.get_int64(i), id * 1000 + i as i64);
                    }
                }
            }
        }
        exec.close().await.unwrap();
        *cached_req = Some(req);
        ids
    }

    let mut cached_req: Option<Chunk> = None;

    // 1. 1-row IndexLookUp with matching 1-conjunct predicate (direct-into-req fast path).
    let plan =
        make_wide_union_scan_over_index_lookup(&tbl, vec![pt_range(42)], vec![eq_col(1, 42)]);
    assert_eq!(
        run_and_verify(&plan, &mut s, &is, &exec_ctx, &mut cached_req).await,
        vec![1]
    );
    let p0 = tidb_chunk::ColArc::as_ptr(cached_req.as_ref().unwrap().column_arc(0));

    // 2. 1-row IndexLookUp with non-matching predicate (direct-into-req + reset, reuses req).
    let plan =
        make_wide_union_scan_over_index_lookup(&tbl, vec![pt_range(88)], vec![eq_col(0, 999)]);
    assert!(
        run_and_verify(&plan, &mut s, &is, &exec_ctx, &mut cached_req)
            .await
            .is_empty()
    );
    assert_eq!(
        tidb_chunk::ColArc::as_ptr(cached_req.as_ref().unwrap().column_arc(0)),
        p0,
        "req chunk columns must be reused across identical-schema queries"
    );

    // 3. 1-row IndexLookUp predicate-free (`conditions.is_empty()`).
    let plan = make_wide_union_scan_over_index_lookup(&tbl, vec![pt_range(42)], vec![]);
    assert_eq!(
        run_and_verify(&plan, &mut s, &is, &exec_ctx, &mut cached_req).await,
        vec![1]
    );

    // 4. 5-row IndexLookUp with 1-conjunct filter keeping rows 12, 13, 14 (row 1 rejected in
    //    direct probe, rows 2..5 filtered via right-sized 4-row scratch chunk).
    let plan =
        make_wide_union_scan_over_index_lookup(&tbl, vec![pt_range(77)], vec![gt_col(0, 11)]);
    assert_eq!(
        run_and_verify(&plan, &mut s, &is, &exec_ctx, &mut cached_req).await,
        vec![12, 13, 14]
    );

    // 5. 5-row IndexLookUp with multi-conjunct (>1) filter (row-major path: row 10 matched,
    //    rows 11..14 filtered via multi-conjunct scratch chunk).
    let plan = make_wide_union_scan_over_index_lookup(
        &tbl,
        vec![pt_range(77)],
        vec![eq_col(1, 77), gt_col(0, 9)],
    );
    assert_eq!(
        run_and_verify(&plan, &mut s, &is, &exec_ctx, &mut cached_req).await,
        vec![10, 11, 12, 13, 14]
    );
}

/// Helper: collect all rows from an opened `Executor` into `Vec<Vec<Datum>>` via `next` (`Chunk`).
async fn collect_exec_datums(exec: &mut Box<dyn Executor>, exec_ctx: &ExecCtx) -> Vec<Vec<Datum>> {
    let fts: Vec<FieldType> = exec
        .ret_field_types()
        .iter()
        .map(|ft| (**ft).clone())
        .collect();
    let mut chk = exec::new_first_chunk(exec.as_ref());
    let mut out = Vec::new();
    let mut buf = vec![Datum::default(); fts.len()];
    loop {
        exec.next(exec_ctx, &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r).get_datum_row_with_buffer(&fts, &mut buf);
            out.push(row.to_vec());
        }
    }
    out
}

/// Helper: encode a legacy row-v1 (old format, non-0x80 leading byte) table record value.
fn encode_old_format_row_kv(
    tid: i64,
    handle: &Handle,
    cols: &[(i64, Datum)],
) -> (Vec<u8>, Vec<u8>) {
    let col_ids: Vec<i64> = cols.iter().map(|(id, _)| *id).collect();
    let datums: Vec<Datum> = cols.iter().map(|(_, d)| d.clone()).collect();
    let val = tablecodec::encode_row(None, &datums, &col_ids, None, None).unwrap();
    assert!(
        !tidb_tablecodec::rowcodec::is_new_format(&val),
        "must produce legacy row-v1 format"
    );
    let key = tablecodec::encode_row_key_with_handle(tid, handle).0;
    (key, val)
}

/// Helper: compare two `Vec<Vec<Datum>>` row-by-row and column-by-column using `Datum::compare`
/// (with NULL == NULL) plus exact kind equality.
fn assert_datum_rows_eq(
    actual: &[Vec<Datum>],
    expected: &[Vec<Datum>],
    fts: &[Arc<FieldType>],
    label: &str,
) {
    assert_eq!(actual.len(), expected.len(), "{label}: row count mismatch");
    let tc = &tidb_types::context::DefaultStmtNoWarningContext;
    for (r, (ar, er)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(ar.len(), er.len(), "{label} row {r}: col count mismatch");
        for (c, ((ad, ed), ft)) in ar.iter().zip(er.iter()).zip(fts.iter()).enumerate() {
            assert_eq!(
                ad.is_null(),
                ed.is_null(),
                "{label} row {r} col {c}: null mismatch (actual={ad:?}, expected={ed:?})"
            );
            if !ad.is_null() {
                let coll = tidb_types::collate::get_collator(ft.get_collate());
                let (cmp, err) = ad.compare(tc, ed, coll);
                err.unwrap();
                assert_eq!(
                    cmp, 0,
                    "{label} row {r} col {c}: value mismatch (actual={ad:?}, expected={ed:?})"
                );
                assert_eq!(
                    ad.kind(),
                    ed.kind(),
                    "{label} row {r} col {c}: datum kind mismatch (actual={ad:?}, expected={ed:?})"
                );
            }
        }
    }
}

/// `#658` Item 3 differential test 1: row-by-row comparison between new `SortedChunkRowsIter`
/// (`ChunkDecoder` + `CompareExec::compare_rows`) and legacy `MemTableReader::get_mem_rows`
/// (`BytesDecoder` + `CompareExec::compare`) covering:
/// - `BIGINT UNSIGNED` `pk_is_handle` (`0`, `1`, `u64::MAX`),
/// - newly added column origin defaults (including non-strict default under strict SQL mode),
/// - explicit `NULL`s,
/// - interleaved legacy `row-v1` + `row-v2` rows (with & without predicates),
/// - `_tidb_rowid` (`ExtraHandleID`),
/// - clustered `CommonHandle` with `utf8mb4_general_ci` (`need_restored_data == true`),
/// - virtual generated column fallback (`SortedChunkRowsIter::next`),
/// - timezone-sensitive `TIMESTAMP` (row value + default value) across `SET time_zone` switches
///   reusing the SAME sealed `PhysicalUnionScan` plan.
#[tokio::test]
async fn item3_mem_reader_sorted_chunk_differential_vs_legacy_bytes_decoder() {
    use tidb_base::mysql::{NotNullFlag, UnsignedFlag};
    use tidb_model::ExtraHandleID;
    use tidb_planner::core::plan_cache_heap_size::seal_exec_meta_tree;

    let full_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    // --- Subcase A: BIGINT UNSIGNED pk_is_handle (u64::MAX), NULLs, non-strict origin default
    //     under strict SQL mode, interleaved row-v1 + row-v2, and TIMESTAMP across time_zone ---
    {
        let tid = 92001i64;
        let mut id_ft = new_field_type(TypeLonglong);
        id_ft.add_flag(PriKeyFlag | UnsignedFlag | NotNullFlag);
        let c_id = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        });
        let c_k = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("k"),
            offset: 1,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        });
        let mut ts_ft = new_field_type(TypeTimestamp);
        ts_ft.set_decimal(0);
        let c_ts = Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("ts"),
            offset: 2,
            field_type: ts_ft,
            state: StatePublic,
            origin_default_value: AnyValue::GoString(b"2026-06-15 10:00:00".to_vec()),
            ..Default::default()
        });
        // Newly added column with origin default "42" omitted from row-v2 bytes.
        let mut def_ft = new_field_type(TypeLonglong);
        def_ft.add_flag(NotNullFlag);
        let c_def = Arc::new(ColumnInfo {
            id: 4,
            name: CIStr::new("def_int"),
            offset: 3,
            field_type: def_ft,
            state: StatePublic,
            origin_default_value: AnyValue::GoString(b"42".to_vec()),
            ..Default::default()
        });
        let idx_k = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_k"),
            table: CIStr::new("t_unsigned"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 1,
                length: UnspecifiedLength,
                ..Default::default()
            }]),
            unique: false,
            state: StatePublic,
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: tid,
            name: CIStr::new("t_unsigned"),
            pk_is_handle: true,
            state: StatePublic,
            revision: 3,
            update_ts: 999,
            columns: Some(vec![c_id, c_k, c_ts, c_def]),
            indices: Some(vec![idx_k]),
            table_cache_status_type: TableCacheStatusEnable,
            ..Default::default()
        });

        let utc_loc = tidb_base::gostd::time::utc();
        let make_ts_datum = |s: &str| {
            let (t, err) = tidb_types::time::parse_time(
                &tidb_types::context::DefaultStmtNoWarningContext,
                s.as_bytes(),
                TypeTimestamp,
                0,
            );
            err.unwrap();
            let mut d = Datum::default();
            d.set_mysql_time(t);
            d
        };

        // Rows with handles 0, 1, u64::MAX (stored as i64 = -1), mix of v2, v1, NULL k, omitted defaults.
        let mut pairs = Vec::new();
        let mut enc_v2 = Encoder::default();
        enc_v2.enable = true;

        // Row 1: handle = u64::MAX, v2, k = 10, ts = explicit, def_int omitted (non-strict default!)
        let h_max = Handle::Int(IntHandle(u64::MAX as i64));
        let v1 = tablecodec::encode_row(
            Some(&utc_loc),
            &[new_int_datum(10), make_ts_datum("2026-06-15 01:02:03")],
            &[2, 3],
            None,
            Some(&mut enc_v2),
        )
        .unwrap();
        pairs.push((tablecodec::encode_row_key_with_handle(tid, &h_max).0, v1));

        // Row 2: handle = 0, v1 (legacy format!), k = 5, ts = explicit, def_int = 77
        let h_0 = Handle::Int(IntHandle(0));
        pairs.push(encode_old_format_row_kv(
            tid,
            &h_0,
            &[
                (2, new_int_datum(5)),
                (3, make_ts_datum("2026-06-15 02:03:04")),
                (4, new_int_datum(77)),
            ],
        ));

        // Row 3: handle = 1, v2, k = NULL, ts omitted (timezone-sensitive default!), def_int = 88
        let h_1 = Handle::Int(IntHandle(1));
        let v3 = tablecodec::encode_row(
            Some(&utc_loc),
            &[Datum::default(), new_int_datum(88)],
            &[2, 4],
            None,
            Some(&mut enc_v2),
        )
        .unwrap();
        pairs.push((tablecodec::encode_row_key_with_handle(tid, &h_1).0, v3));

        // Row 4: handle = 2, v2, k = 10 (tie with u64::MAX!), ts = NULL, def_int = 99
        let h_2 = Handle::Int(IntHandle(2));
        let v4 = tablecodec::encode_row(
            Some(&utc_loc),
            &[new_int_datum(10), Datum::default(), new_int_datum(99)],
            &[2, 3, 4],
            None,
            Some(&mut enc_v2),
        )
        .unwrap();
        pairs.push((tablecodec::encode_row_key_with_handle(tid, &h_2).0, v4));
        pairs.sort_by(|a, b| a.0.cmp(&b.0));

        let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
        let scols = schema_cols(&tbl, &[0, 1, 2, 3]);
        let schema = new_schema(scols.clone());

        let mut u_lo = Datum::default();
        u_lo.set_uint64(0);
        let mut u_hi = Datum::default();
        u_hi.set_uint64(u64::MAX);
        let unsigned_full_range = Range {
            low_val: vec![u_lo],
            high_val: vec![u_hi],
            collators: vec![tidb_types::collate::get_binary_collator()],
            ..Default::default()
        };

        // Build ONE sealed PhysicalUnionScan -> TableReader with `keep_order=true`, `by_items=[id]`
        // (and test both ASC and DESC across two different session timezones!).
        for desc in [false, true] {
            let mut ts = PhysicalTableScan {
                table: Arc::clone(&tbl),
                columns: tbl.columns.as_deref().unwrap().to_vec().into(),
                ranges: vec![unsigned_full_range.clone()],
                desc,
                keep_order: true,
                ..PhysicalTableScan::default()
            };
            ts.sp.set_schema(Some(schema.clone()));
            ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
                row_count: 10.0,
                ..StatsInfo::default()
            })));
            let ts_ref: PhysicalPlanRef = Arc::new(ts);
            let mut tr = PhysicalTableReader {
                table_plan: Some(Arc::clone(&ts_ref)),
                table_plans: vec![ts_ref],
                store_type: TiKV,
                ..PhysicalTableReader::default()
            };
            tr.sp.set_schema(Some(schema.clone()));
            tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
                row_count: 10.0,
                ..StatsInfo::default()
            })));
            let tr_ref: PhysicalPlanRef = Arc::new(tr);
            let mut us_plan = PhysicalUnionScan {
                conditions: vec![],
                handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
                ..PhysicalUnionScan::default()
            };
            us_plan.base.set_children(vec![tr_ref]);
            // Seal the plan ONCE, then reuse across UTC and +08:00 sessions!
            seal_exec_meta_tree(&us_plan);
            assert!(us_plan.sealed_row_decoder_meta().is_some());
            let plan: Plan = Arc::new(us_plan);

            for tz_offset in [0i32, 8 * 3600, -5 * 3600] {
                let mut s = MockSession::new(ts_ms(10_200));
                s.vars.sql_mode |= tidb_base::mysql::ModeStrictTransTables.0;
                let loc = tidb_base::gostd::time::fixed_zone("custom", tz_offset);
                s.vars.time_zone = Some(Arc::clone(&loc));
                s.vars.stmt_ctx_mut().set_time_zone(loc);
                let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());

                let mut b = new_executor_builder(
                    &s,
                    Some(Arc::clone(&is)),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut exec = b
                    .build(&mut s, Some(&plan))
                    .await
                    .unwrap_or_else(|| panic!("b.build failed: {:?}", b.err));
                // Force `need_extra_sorting = true` on `k` (col 1) + `id` (handle col 0)
                // so both `used_index` (nullable k) and `handle_cols` (BIGINT UNSIGNED u64::MAX)
                // are exercised in `CompareExec::compare_rows` vs `CompareExec::compare`!
                {
                    let us = exec
                        .as_any_mut()
                        .unwrap()
                        .downcast_mut::<crate::union_scan::UnionScanExec>()
                        .unwrap();
                    us.keep_order = true;
                    us.compare_exec.need_extra_sorting = true;
                    us.compare_exec.used_index = vec![1];
                }
                exec.open(&exec_ctx).await.unwrap();

                // Reference: legacy `MemTableReader::get_mem_rows` (`BytesDecoder` + `CompareExec::compare`).
                let expected = {
                    let us = exec
                        .as_any()
                        .unwrap()
                        .downcast_ref::<crate::union_scan::UnionScanExec>()
                        .unwrap();
                    let tr_child = us
                        .base
                        .base
                        .meta
                        .child_ref(0)
                        .unwrap()
                        .as_any()
                        .unwrap()
                        .downcast_ref::<TableReaderExecutor>()
                        .unwrap();
                    let kv_ranges = tr_child
                        .kv_ranges
                        .iter()
                        .flat_map(|p| p.iter().cloned())
                        .collect();
                    let mut legacy_reader =
                        crate::mem_reader::build_mem_table_reader(us, kv_ranges);
                    let ectx = us.expr_ctx.get_eval_ctx();
                    legacy_reader.get_mem_rows(ectx.as_ref()).unwrap()
                };

                let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
                let fts = exec.ret_field_types().to_vec();
                exec::close(exec.as_mut()).await.unwrap();

                assert_datum_rows_eq(
                    &actual,
                    &expected,
                    &fts,
                    &format!("unsigned_tz_v1v2 desc={desc} tz={tz_offset}"),
                );
                // Verify unsigned ordering: for k=10 tie, handle 2 < u64::MAX in ASC, u64::MAX > 2 in DESC.
                let ids: Vec<u64> = actual.iter().map(|r| r[0].get_uint64()).collect();
                if !desc {
                    assert_eq!(ids, vec![1, 0, 2, u64::MAX]);
                } else {
                    assert_eq!(ids, vec![u64::MAX, 2, 0, 1]);
                }
                // Verify omitted origin default decoded to 42 on row with u64::MAX.
                let row_max = actual
                    .iter()
                    .find(|r| r[0].get_uint64() == u64::MAX)
                    .unwrap();
                assert_eq!(row_max[3].get_int64(), 42);
            }
        }

        // Direct strict-SQL-mode check: `new_mem_row_decoder_with_meta` uses
        // `get_col_origin_default_value_without_strict_sql_mode` (matching Go mem_reader.go:285,1171),
        // so an omitted NOT NULL INT column with `origin_default_value = Null` (no default)
        // decodes to its zero value (0) even under `ModeStrictTransTables` (whereas strict
        // `new_row_decoder_with_meta` errors with ErrNoDefaultForField).
        {
            let mut strict_tbl = (*tbl).clone();
            let mut cols = strict_tbl.columns.clone().unwrap();
            let mut bad_def_col = (*cols[3]).clone();
            bad_def_col.origin_default_value = AnyValue::default();
            cols[3] = Arc::new(bad_def_col);
            strict_tbl.columns = Some(cols);
            let strict_tbl = Arc::new(strict_tbl);

            let mut s = MockSession::new(ts_ms(10_200));
            s.vars.sql_mode |= tidb_base::mysql::ModeStrictTransTables.0;
            let ectx = s.get_expr_ctx();
            let loc = s.vars.location();
            let fts: Vec<Arc<FieldType>> = schema
                .columns
                .iter()
                .map(|c| Arc::clone(&c.ret_type))
                .collect();
            let meta = Arc::new(
                tidb_planner::core::point_get_plan::build_chunk_decoder_meta(&schema, &strict_tbl),
            );

            let mem_cd = crate::builder::new_mem_row_decoder_with_meta(
                &ectx,
                Arc::clone(&loc),
                || std::borrow::Cow::Borrowed(&schema),
                &strict_tbl,
                4,
                Some(Arc::clone(&meta)),
            );
            let mut chk = tidb_chunk::chunk::new(&fts, 2, 2);
            let mut enc_v2 = Encoder::default();
            enc_v2.enable = true;
            let val =
                tablecodec::encode_row(None, &[new_int_datum(10)], &[2], None, Some(&mut enc_v2))
                    .unwrap();
            mem_cd
                .decode_to_chunk(&val, 0, Some(&Handle::Int(IntHandle(7))), &mut chk)
                .unwrap();
            assert_eq!(chk.get_row(0).get_int64(3), 0);

            let strict_cd = crate::builder::new_row_decoder_with_meta(
                &ectx,
                loc,
                &schema,
                &strict_tbl,
                Some(meta),
            );
            let mut chk2 = tidb_chunk::chunk::new(&fts, 2, 2);
            assert!(
                strict_cd
                    .decode_to_chunk(&val, 0, Some(&Handle::Int(IntHandle(7))), &mut chk2)
                    .is_err(),
                "strict new_row_decoder_with_meta must reject non-strict empty default under strict SQL mode"
            );
        }
    }

    // --- Subcase B: `_tidb_rowid` (ExtraHandleID, pk_is_handle = false) ---
    {
        let tid = 92002i64;
        let c_a = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("a"),
            offset: 0,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        });
        let c_rowid = Arc::new(ColumnInfo {
            id: ExtraHandleID as i64,
            name: CIStr::new("_tidb_rowid"),
            offset: 1,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: tid,
            name: CIStr::new("t_rowid"),
            pk_is_handle: false,
            state: StatePublic,
            columns: Some(vec![c_a, c_rowid]),
            table_cache_status_type: TableCacheStatusEnable,
            ..Default::default()
        });
        let mut enc_v2 = Encoder::default();
        enc_v2.enable = true;
        let mut pairs = Vec::new();
        for (rid, a) in [(100i64, 30i64), (200, 10), (300, 20)] {
            let h = Handle::Int(IntHandle(rid));
            let v =
                tablecodec::encode_row(None, &[new_int_datum(a)], &[1], None, Some(&mut enc_v2))
                    .unwrap();
            pairs.push((tablecodec::encode_row_key_with_handle(tid, &h).0, v));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
        let scols = schema_cols(&tbl, &[0, 1]);
        let schema = new_schema(scols.clone());
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.as_deref().unwrap().to_vec().into(),
            ranges: vec![full_range.clone()],
            keep_order: true,
            ..PhysicalTableScan::default()
        };
        ts.sp.set_schema(Some(schema.clone()));
        ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts);
        let mut tr = PhysicalTableReader {
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![ts_ref],
            store_type: TiKV,
            ..PhysicalTableReader::default()
        };
        tr.sp.set_schema(Some(schema));
        tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let mut us_plan = PhysicalUnionScan {
            handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[1]))),
            ..PhysicalUnionScan::default()
        };
        us_plan.base.set_children(vec![Arc::new(tr)]);
        seal_exec_meta_tree(&us_plan);
        let plan: Plan = Arc::new(us_plan);

        let mut s = MockSession::new(ts_ms(10_200));
        let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let mut b = new_executor_builder(&s, Some(is), Arc::new(TelemetryInfo::default()));
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![0];
        }
        exec.open(&exec_ctx).await.unwrap();
        let expected = {
            let us = exec
                .as_any()
                .unwrap()
                .downcast_ref::<crate::union_scan::UnionScanExec>()
                .unwrap();
            let tr_child = us
                .base
                .base
                .meta
                .child_ref(0)
                .unwrap()
                .as_any()
                .unwrap()
                .downcast_ref::<TableReaderExecutor>()
                .unwrap();
            let kv_ranges = tr_child
                .kv_ranges
                .iter()
                .flat_map(|p| p.iter().cloned())
                .collect();
            let mut legacy = crate::mem_reader::build_mem_table_reader(us, kv_ranges);
            let ectx = us.expr_ctx.get_eval_ctx();
            legacy.get_mem_rows(ectx.as_ref()).unwrap()
        };
        let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
        let fts = exec.ret_field_types().to_vec();
        exec::close(exec.as_mut()).await.unwrap();
        assert_datum_rows_eq(&actual, &expected, &fts, "extra_handle_rowid");
        assert_eq!(
            actual.iter().map(|r| r[1].get_int64()).collect::<Vec<_>>(),
            vec![200, 300, 100]
        );
    }

    // --- Subcase C: CommonHandle with utf8mb4_general_ci (need_restored_data == true) ---
    {
        let tid = 92003i64;
        let mut s_ft = FieldType::default();
        s_ft.set_type(TypeVarchar);
        s_ft.set_flen(16);
        s_ft.set_charset("utf8mb4");
        s_ft.set_collate("utf8mb4_general_ci");
        s_ft.add_flag(PriKeyFlag | NotNullFlag);
        assert!(
            tidb_types::etc::need_restored_data(&s_ft),
            "utf8mb4_general_ci must trigger need_restored_data"
        );
        let c_s = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("s"),
            offset: 0,
            field_type: s_ft,
            state: StatePublic,
            ..Default::default()
        });
        let mut p2_ft = new_field_type(TypeLonglong);
        p2_ft.add_flag(PriKeyFlag | NotNullFlag);
        let c_p2 = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("p2"),
            offset: 1,
            field_type: p2_ft,
            state: StatePublic,
            ..Default::default()
        });
        let c_v = Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("v"),
            offset: 2,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        });
        let pk_idx = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("t_ch_ci"),
            primary: true,
            unique: true,
            state: StatePublic,
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("s"),
                    offset: 0,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("p2"),
                    offset: 1,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
            ]),
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: tid,
            name: CIStr::new("t_ch_ci"),
            is_common_handle: true,
            common_handle_version: 1,
            state: StatePublic,
            columns: Some(vec![c_s, c_p2, c_v]),
            indices: Some(vec![Arc::clone(&pk_idx)]),
            table_cache_status_type: TableCacheStatusEnable,
            ..Default::default()
        });
        let mut enc_v2 = Encoder::default();
        enc_v2.enable = true;
        let utc_loc = tidb_base::gostd::time::utc();
        let mut pairs = Vec::new();
        for (s_val, p2_val, v_val) in [("Beta", 2i64, 10i64), ("alpha", 3, 10), ("ALPHA", 1, 10)] {
            let mut ds = Datum::default();
            ds.set_string(s_val.as_bytes().to_vec(), "utf8mb4_general_ci".to_owned());
            let mut ch_bytes = Vec::new();
            tidb_codec::encode_key(
                &utc_loc,
                &mut ch_bytes,
                &[ds.clone(), new_int_datum(p2_val)],
            )
            .unwrap();
            let h = Handle::Common(Arc::new(new_common_handle(ch_bytes).unwrap()));
            // Restored data: `s` is encoded in row value because `need_restored_data == true`.
            let row_val = tablecodec::encode_row(
                None,
                &[ds, new_int_datum(v_val)],
                &[1, 3],
                None,
                Some(&mut enc_v2),
            )
            .unwrap();
            pairs.push((tablecodec::encode_row_key_with_handle(tid, &h).0, row_val));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        let schema = new_schema(scols.clone());
        let mut ds_lo = Datum::default();
        ds_lo.set_string(b"".to_vec(), "utf8mb4_general_ci".to_owned());
        let mut ds_hi = Datum::default();
        ds_hi.set_string(b"zzzz".to_vec(), "utf8mb4_general_ci".to_owned());
        let ch_range = Range {
            low_val: vec![ds_lo, new_int_datum(i64::MIN)],
            high_val: vec![ds_hi, new_int_datum(i64::MAX)],
            collators: vec![
                tidb_types::collate::get_collator("utf8mb4_general_ci"),
                tidb_types::collate::get_binary_collator(),
            ],
            ..Default::default()
        };
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.as_deref().unwrap().to_vec().into(),
            ranges: vec![ch_range],
            keep_order: true,
            ..PhysicalTableScan::default()
        };
        ts.sp.set_schema(Some(schema.clone()));
        ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts);
        let mut tr = PhysicalTableReader {
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![ts_ref],
            store_type: TiKV,
            is_common_handle: true,
            ..PhysicalTableReader::default()
        };
        tr.sp.set_schema(Some(schema));
        tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let mut us_plan = PhysicalUnionScan {
            handle_cols: Some(tidb_planner::util::HandleCols::Common(
                new_common_handle_cols(Arc::clone(&tbl), pk_idx, &scols),
            )),
            ..PhysicalUnionScan::default()
        };
        us_plan.base.set_children(vec![Arc::new(tr)]);
        seal_exec_meta_tree(&us_plan);
        let plan: Plan = Arc::new(us_plan);

        let mut s = MockSession::new(ts_ms(10_200));
        let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let mut b = new_executor_builder(&s, Some(is), Arc::new(TelemetryInfo::default()));
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![2]; // all v=10 -> tie broken by CommonHandle (s CI, p2)
        }
        exec.open(&exec_ctx).await.unwrap();
        let expected = {
            let us = exec
                .as_any()
                .unwrap()
                .downcast_ref::<crate::union_scan::UnionScanExec>()
                .unwrap();
            let tr_child = us
                .base
                .base
                .meta
                .child_ref(0)
                .unwrap()
                .as_any()
                .unwrap()
                .downcast_ref::<TableReaderExecutor>()
                .unwrap();
            let kv_ranges = tr_child
                .kv_ranges
                .iter()
                .flat_map(|p| p.iter().cloned())
                .collect();
            let mut legacy = crate::mem_reader::build_mem_table_reader(us, kv_ranges);
            let ectx = us.expr_ctx.get_eval_ctx();
            legacy.get_mem_rows(ectx.as_ref()).unwrap()
        };
        let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
        let fts = exec.ret_field_types().to_vec();
        exec::close(exec.as_mut()).await.unwrap();
        assert_datum_rows_eq(&actual, &expected, &fts, "common_handle_restored_ci");
        // Under utf8mb4_general_ci, "ALPHA" == "alpha" -> tie broken by p2 (1 < 3), then "Beta".
        assert_eq!(
            actual.iter().map(|r| r[1].get_int64()).collect::<Vec<_>>(),
            vec![1, 3, 2]
        );
    }

    // --- Subcase D: Virtual generated column with keep_order && need_extra_sorting (exercises
    //     `SortedChunkRowsIter::next` fallback!) ---
    {
        let tid = 92004i64;
        let mut id_ft = new_field_type(TypeLonglong);
        id_ft.add_flag(PriKeyFlag);
        let c_id = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        });
        let c_k = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("k"),
            offset: 1,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        });
        let c_v = Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("v"),
            offset: 2,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            generated_expr_string: "k + 10".to_owned(),
            generated_stored: false,
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: tid,
            name: CIStr::new("t_vir"),
            pk_is_handle: true,
            state: StatePublic,
            columns: Some(vec![c_id, c_k, c_v]),
            table_cache_status_type: TableCacheStatusEnable,
            ..Default::default()
        });
        let mut enc_v2 = Encoder::default();
        enc_v2.enable = true;
        let mut pairs = Vec::new();
        for (id, k) in [(1i64, 30i64), (2, 10), (3, 20)] {
            let h = Handle::Int(IntHandle(id));
            let val =
                tablecodec::encode_row(None, &[new_int_datum(k)], &[2], None, Some(&mut enc_v2))
                    .unwrap();
            pairs.push((tablecodec::encode_row_key_with_handle(tid, &h).0, val));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
        let mut s = MockSession::new(ts_ms(10_200));
        let ectx = s.get_expr_ctx();
        let mut scols = schema_cols(&tbl, &[0, 1, 2]);
        let v_expr = new_function(
            &*ectx,
            ast_funcs::Plus,
            new_field_type(TypeLonglong),
            vec![
                Arc::new(Expr::Column((*scols[1]).clone())),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(10),
                    new_field_type(TypeLonglong),
                ))),
            ],
        )
        .unwrap();
        let mut v_col = (*scols[2]).clone();
        v_col.virtual_expr = Some(v_expr);
        scols[2] = Arc::new(v_col);
        let schema = new_schema(scols.clone());

        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.as_deref().unwrap().to_vec().into(),
            ranges: vec![full_range],
            keep_order: true,
            ..PhysicalTableScan::default()
        };
        ts.sp.set_schema(Some(schema.clone()));
        ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let ts_ref: PhysicalPlanRef = Arc::new(ts);
        let mut tr = PhysicalTableReader {
            table_plan: Some(Arc::clone(&ts_ref)),
            table_plans: vec![ts_ref],
            store_type: TiKV,
            ..PhysicalTableReader::default()
        };
        tr.sp.set_schema(Some(schema));
        tr.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..StatsInfo::default()
        })));
        let mut us_plan = PhysicalUnionScan {
            handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
            ..PhysicalUnionScan::default()
        };
        us_plan.base.set_children(vec![Arc::new(tr)]);
        seal_exec_meta_tree(&us_plan);
        let plan: Plan = Arc::new(us_plan);

        let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let mut b = new_executor_builder(&s, Some(is), Arc::new(TelemetryInfo::default()));
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![1];
        }
        exec.open(&exec_ctx).await.unwrap();
        let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
        exec::close(exec.as_mut()).await.unwrap();
        let got: Vec<(i64, i64, i64)> = actual
            .iter()
            .map(|r| (r[0].get_int64(), r[1].get_int64(), r[2].get_int64()))
            .collect();
        assert_eq!(got, vec![(2, 10, 20), (3, 20, 30), (1, 30, 40)]);
    }
}

/// `#658` Item 3 regression guard:
/// 1. `UnionScanExec::next_impl` fills up to `req.capacity()` (matching Go `union_scan.go:148`,
///    NOT clamping to `req.required_rows()`), so `ORDER BY ... LIMIT 1` reports the same
///    `UnionScan` `actRows` as Go and takes O(1) `swap_columns` when `total_rows <= capacity`.
/// 2. `SortedChunkRowsIter::next_batch` strictly enforces `batch_size` (catching any mutant that
///    ignores `batch_size` or over-swaps when `total_rows > batch_size`), verified both directly
///    and via small-capacity `UnionScanExec::next` pagination.
/// 3. Equal sort keys (ties, with `handle_cols = None`) preserve exact legacy scan order in BOTH
///    ascending (`desc = false`) and descending (`desc = true`), verified row-by-row against legacy
///    `MemTableReader::get_mem_rows`.
#[tokio::test]
async fn item3_sorted_chunk_tie_order_asc_desc_and_capacity_batch_boundary() {
    use tidb_planner::core::plan_cache_heap_size::seal_exec_meta_tree;

    let tid = 92005i64;
    let tbl = make_cached_table_info(tid);
    // 10 rows with ties on `k` (multiple rows with k=10 and k=20) so both tie stability and
    // LIMIT/required_rows boundaries are exercised.
    let raw_rows: Vec<(i64, i64, &str)> = vec![
        (1, 20, "r1"),
        (2, 10, "r2"),
        (3, 20, "r3"),
        (4, 10, "r4"),
        (5, 10, "r5"),
        (6, 30, "r6"),
        (7, 20, "r7"),
        (8, 10, "r8"),
        (9, 30, "r9"),
        (10, 20, "r10"),
    ];
    let mut pairs = Vec::new();
    for &(id, k, c) in &raw_rows {
        pairs.push(encode_row_kv(tid, id, k, Some(c)));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let is = build_ready_cached_is(Arc::clone(&tbl), pairs).await;
    let full_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    // Part 1: Tie-key stability in BOTH ASC and DESC (`handle_cols = None`, `used_index = [1]`).
    for desc in [false, true] {
        let mut s = MockSession::new(ts_ms(10_200));
        let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let plan =
            make_union_scan_over_table_reader(&tbl, vec![full_range.clone()], desc, true, vec![]);
        seal_exec_meta_tree(plan.as_ref());
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.desc = desc;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![1]; // sort ONLY by `k`, with ties!
            us.compare_exec.handle_cols = None; // pure tie-key stability check
        }
        exec.open(&exec_ctx).await.unwrap();

        let expected = {
            let us = exec
                .as_any()
                .unwrap()
                .downcast_ref::<crate::union_scan::UnionScanExec>()
                .unwrap();
            let tr_child = us
                .base
                .base
                .meta
                .child_ref(0)
                .unwrap()
                .as_any()
                .unwrap()
                .downcast_ref::<TableReaderExecutor>()
                .unwrap();
            let kv_ranges = tr_child
                .kv_ranges
                .iter()
                .flat_map(|p| p.iter().cloned())
                .collect();
            let mut legacy = crate::mem_reader::build_mem_table_reader(us, kv_ranges);
            let ectx = us.expr_ctx.get_eval_ctx();
            legacy.get_mem_rows(ectx.as_ref()).unwrap()
        };

        let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
        let fts = exec.ret_field_types().to_vec();
        exec::close(exec.as_mut()).await.unwrap();
        assert_datum_rows_eq(
            &actual,
            &expected,
            &fts,
            &format!("tie_stability desc={desc}"),
        );

        let ids: Vec<i64> = actual.iter().map(|r| r[0].get_int64()).collect();
        if !desc {
            // Forward scan sees ids 1..=10; ties within k=10 stay [2,4,5,8], k=20 stay [1,3,7,10], k=30 stay [6,9].
            assert_eq!(ids, vec![2, 4, 5, 8, 1, 3, 7, 10, 6, 9]);
        } else {
            // Reverse scan sees ids 10..=1; ties within k=30 stay [9,6], k=20 stay [10,7,3,1], k=10 stay [8,5,4,2].
            assert_eq!(ids, vec![9, 6, 10, 7, 3, 1, 8, 5, 4, 2]);
        }
    }

    // Part 2: `req.capacity()` Go parity (LIMIT 1 actRows) + `next_batch` `batch_size` cap guard
    //         on an already-sorted (`is_identity_order = true`) 10-row `SortedChunkRowsIter`.
    {
        let mut s = MockSession::new(ts_ms(10_200));
        let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let plan = make_union_scan_over_table_reader(&tbl, vec![full_range], false, true, vec![]);
        seal_exec_meta_tree(plan.as_ref());

        // Case 2a (Go union_scan.go:148 parity): even when upstream LIMIT sets required_rows = 1,
        // UnionScanExec::next fills up to req.capacity() (all 10 rows, matching Go's actRows)
        // and takes the O(1) swap_columns fast path cleanly.
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![0]; // already sorted by id 1..=10 -> is_identity_order = true!
        }
        exec.open(&exec_ctx).await.unwrap();
        let max_chk = exec.max_chunk_size().max(1) as usize;
        let mut req = exec::new_first_chunk(exec.as_ref());
        assert!(
            req.capacity() >= 10,
            "req capacity must exceed total_rows=10"
        );
        req.set_required_rows(1, max_chk);
        let orig_ptr = tidb_chunk::ColArc::as_ptr(req.column_arc(0));
        exec.next(&exec_ctx, &mut req).await.unwrap();
        assert_eq!(
            req.num_rows(),
            10,
            "UnionScanExec must fill up to req.capacity() (matching Go union_scan.go:148 actRows), not clamp to required_rows=1"
        );
        assert_ne!(
            tidb_chunk::ColArc::as_ptr(req.column_arc(0)),
            orig_ptr,
            "total_rows <= req.capacity() must take O(1) swap_columns even when required_rows=1"
        );
        assert_eq!(
            (0..10)
                .map(|r| req.get_row(r).get_int64(0))
                .collect::<Vec<_>>(),
            (1..=10).collect::<Vec<_>>()
        );
        exec.next(&exec_ctx, &mut req).await.unwrap();
        assert_eq!(req.num_rows(), 0);
        exec::close(exec.as_mut()).await.unwrap();

        // Case 2b (mutation guard on SortedChunkRowsIter::next_batch): call next_batch directly
        // with batch_size < total_rows on a large-capacity chunk (capacity >= 10) to prove
        // next_batch itself strictly enforces batch_size and does NOT over-swap.
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![0];
        }
        exec.open(&exec_ctx).await.unwrap();
        let mut req = exec::new_first_chunk(exec.as_ref());
        assert!(req.capacity() >= 10);
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            let eval_ctx = us.expr_ctx.get_eval_ctx();
            let iter = us
                .added_rows_iter
                .as_mut()
                .expect("SortedChunkRowsIter initialized");

            let orig_ptr = tidb_chunk::ColArc::as_ptr(req.column_arc(0));
            assert!(iter.next_batch(eval_ctx.as_ref(), &mut req, 3).unwrap());
            assert_eq!(
                req.num_rows(),
                3,
                "next_batch must strictly enforce batch_size=3 (catches ignored limit mutant)"
            );
            assert_eq!(
                tidb_chunk::ColArc::as_ptr(req.column_arc(0)),
                orig_ptr,
                "must not swap_columns when total_rows > batch_size"
            );
            assert_eq!(
                (0..3)
                    .map(|r| req.get_row(r).get_int64(0))
                    .collect::<Vec<_>>(),
                vec![1, 2, 3]
            );

            req.reset();
            assert!(iter.next_batch(eval_ctx.as_ref(), &mut req, 4).unwrap());
            assert_eq!(req.num_rows(), 4);
            assert_eq!(
                (0..4)
                    .map(|r| req.get_row(r).get_int64(0))
                    .collect::<Vec<_>>(),
                vec![4, 5, 6, 7]
            );

            req.reset();
            assert!(iter.next_batch(eval_ctx.as_ref(), &mut req, 10).unwrap());
            assert_eq!(req.num_rows(), 3);
            assert_eq!(
                (0..3)
                    .map(|r| req.get_row(r).get_int64(0))
                    .collect::<Vec<_>>(),
                vec![8, 9, 10]
            );

            req.reset();
            assert!(iter.next_batch(eval_ctx.as_ref(), &mut req, 10).unwrap());
            assert_eq!(req.num_rows(), 0);
        }
        exec::close(exec.as_mut()).await.unwrap();

        // Case 2c (UnionScanExec small capacity pagination): when req.capacity() == 4 < total_rows
        // == 10 (with max_chunk_size = 4), UnionScanExec::next paginates cleanly in 4 + 4 + 2 batches.
        let mut s_small = MockSession::new(ts_ms(10_200));
        s_small.vars.init_chunk_size = 4;
        s_small.vars.max_chunk_size = 4;
        let exec_ctx_small = ExecCtx::new(s_small.vars.stmt_ctx_arc());
        let mut b = new_executor_builder(
            &s_small,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s_small, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![0];
        }
        exec.open(&exec_ctx_small).await.unwrap();
        let mut req = exec::new_first_chunk(exec.as_ref());
        assert_eq!(req.capacity(), 4);
        let mut seen = Vec::new();
        let mut batch_lens = Vec::new();
        loop {
            exec.next(&exec_ctx_small, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            batch_lens.push(req.num_rows());
            for r in 0..req.num_rows() {
                seen.push(req.get_row(r).get_int64(0));
            }
        }
        assert_eq!(batch_lens, vec![4, 4, 2]);
        assert_eq!(seen, (1..=10).collect::<Vec<_>>());
        exec::close(exec.as_mut()).await.unwrap();
    }
}

/// `#658` Item 3 test 3: verifies Maya's mandatory addition #3 + schema revision invalidation:
/// 1. Partitioned table (`TableInfo.id = 2000` logical ID, physical partitions `p1 = 2001`,
///    `p2 = 2002`): verifies `ChunkDecoderMeta.table_id` stores the logical table ID (`2000`) and
///    differential parity on multi-partition `MemIndexLookUpReader` with `keep_order && need_extra_sorting`.
/// 2. Schema `revision` / `update_ts` bump invalidates stale sealed `ChunkDecoderMeta` and falls
///    back to rebuilding cleanly.
/// 3. Normal non-cached table (`TableCacheStatusDisable`) in `UnionScan`:
///    - End-to-end `PhysicalUnionScan` -> `UnionScanExec` zero-copy passthrough (on this read-only
///      server, `txn.GetMemBuffer()` is empty, `union_scan.rs:10-12`).
///    - Direct differential test of `MemTableReader` (`SortedChunkRowsIter` vs legacy `get_mem_rows`)
///      on a `TableCacheStatusDisable` table backed by an in-memory KV overlay with simulated
///      uncommitted writes (inserts, updates, empty-value delete tombstones, row-v1 & row-v2).
#[tokio::test]
async fn item3_partitioned_table_and_non_cached_union_scan_differential_and_revision_invalidation()
{
    use tidb_model::{PartitionDefinition, PartitionInfo, TableCacheStatusDisable};
    use tidb_planner::core::plan_cache_heap_size::seal_exec_meta_tree;

    let full_range = Range {
        low_val: vec![new_int_datum(i64::MIN)],
        high_val: vec![new_int_datum(i64::MAX)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    // --- Part 1: Partitioned table (logical id = 2000, physical partitions 2001 & 2002) ---
    {
        let logical_tid = 2000i64;
        let p1 = 2001i64;
        let p2 = 2002i64;
        let mut tbl_val = (*make_cached_table_info(logical_tid)).clone();
        tbl_val.table_cache_status_type = TableCacheStatusDisable;
        tbl_val.revision = 5;
        tbl_val.update_ts = 5555;
        tbl_val.partition = Some(Box::new(PartitionInfo {
            enable: true,
            definitions: Some(vec![
                PartitionDefinition {
                    id: p1,
                    ..PartitionDefinition::default()
                },
                PartitionDefinition {
                    id: p2,
                    ..PartitionDefinition::default()
                },
            ]),
            ..PartitionInfo::default()
        }));
        let tbl = Arc::new(tbl_val);
        let idx_id = 1i64;
        let mut mp_pairs = Vec::new();
        for (pid, id, k, c) in [
            (p1, 90, 20, Some("p1_90")),
            (p1, 20, 10, None), // default value "def"
            (p2, 70, 10, Some("p2_70")),
            (p2, 15, 30, Some("p2_15")),
        ] {
            mp_pairs.push(encode_row_kv(pid, id, k, c));
            mp_pairs.push(encode_non_unique_index_kv(pid, idx_id, k, id));
        }
        mp_pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut bld = ImmutableKvCacheBuilder::new(1024 * 1024);
        for (k, v) in &mp_pairs {
            bld.push(k, v).unwrap();
        }
        let mp_cache = Arc::new(bld.finish());

        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&tbl)]);
        let mut is_builder = new_builder(None, None, new_data());
        is_builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is: crate::glue::InfoSchemaRef = Arc::new(is_builder.build(ts_ms(10_000)).await);

        let p1_range = tidb_kv::key::KeyRange {
            start_key: tablecodec::encode_index_seek_key(p1, idx_id, &[]),
            end_key: tablecodec::encode_index_seek_key(p1, idx_id + 1, &[]),
        };
        let p2_range = tidb_kv::key::KeyRange {
            start_key: tablecodec::encode_index_seek_key(p2, idx_id, &[]),
            end_key: tablecodec::encode_index_seek_key(p2, idx_id + 1, &[]),
        };
        let scols = schema_cols(&tbl, &[0, 1, 2]);
        for desc in [false, true] {
            let plan = make_union_scan_over_index_lookup(
                &tbl,
                vec![full_range.clone()],
                desc,
                true,
                vec![ByItems {
                    expr: Arc::new(Expr::Column((*scols[1]).clone())),
                    desc,
                }],
                vec![],
            );
            seal_exec_meta_tree(plan.as_ref());
            let us_plan = plan.as_any().downcast_ref::<PhysicalUnionScan>().unwrap();
            let dm = us_plan.sealed_row_decoder_meta().unwrap();
            assert_eq!(
                dm.table_id, logical_tid,
                "partitioned ChunkDecoderMeta must key on logical TableInfo.id"
            );

            let mut s = MockSession::new(ts_ms(10_200));
            let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
            {
                let us = exec
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<crate::union_scan::UnionScanExec>()
                    .unwrap();
                assert!(us.row_decoder_meta.is_some());
                us.cache_table = Some(Arc::clone(&mp_cache));
                let il = us
                    .base
                    .base
                    .meta
                    .children(0)
                    .as_mut()
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<crate::distsql::IndexLookUpExecutor>()
                    .unwrap();
                il.set_dummy();
            }
            // Open child reader first, then inject multi-partition `grouped_kv_ranges` for
            // physical partitions `p1` and `p2` and re-init `UnionScanExec::open_self`.
            exec.open(&exec_ctx).await.unwrap();
            {
                let us = exec
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<crate::union_scan::UnionScanExec>()
                    .unwrap();
                let il = us
                    .base
                    .base
                    .meta
                    .children(0)
                    .as_mut()
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<crate::distsql::IndexLookUpExecutor>()
                    .unwrap();
                il.grouped_kv_ranges = vec![
                    crate::distsql::KvRangesWithPhysicalTblID {
                        physical_table_id: p1,
                        key_ranges: vec![p1_range.clone()],
                    },
                    crate::distsql::KvRangesWithPhysicalTblID {
                        physical_table_id: p2,
                        key_ranges: vec![p2_range.clone()],
                    },
                ];
                us.open_self(&exec_ctx).unwrap();
            }
            let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
            exec::close(exec.as_mut()).await.unwrap();

            let got: Vec<(i64, i64, Vec<u8>)> = actual
                .iter()
                .map(|r| {
                    (
                        r[0].get_int64(),
                        r[1].get_int64(),
                        r[2].get_bytes().to_vec(),
                    )
                })
                .collect();
            if !desc {
                assert_eq!(
                    got,
                    vec![
                        (20, 10, b"def".to_vec()),
                        (70, 10, b"p2_70".to_vec()),
                        (90, 20, b"p1_90".to_vec()),
                        (15, 30, b"p2_15".to_vec()),
                    ]
                );
            } else {
                assert_eq!(
                    got,
                    vec![
                        (15, 30, b"p2_15".to_vec()),
                        (90, 20, b"p1_90".to_vec()),
                        (70, 10, b"p2_70".to_vec()),
                        (20, 10, b"def".to_vec()),
                    ]
                );
            }
        }
    }

    // --- Part 2: Schema revision / update_ts invalidation rejects stale ChunkDecoderMeta ---
    {
        let tid = 92006i64;
        let mut tbl_v1 = (*make_cached_table_info(tid)).clone();
        tbl_v1.revision = 1;
        tbl_v1.update_ts = 100;
        let tbl_v1 = Arc::new(tbl_v1);
        let scols_v1 = schema_cols(&tbl_v1, &[0, 1, 2]);
        let schema_v1 = new_schema(scols_v1);
        let meta_v1 = Arc::new(
            tidb_planner::core::point_get_plan::build_chunk_decoder_meta(&schema_v1, &tbl_v1),
        );
        assert!(crate::builder::chunk_decoder_meta_matches(
            &meta_v1, &tbl_v1, 3
        ));

        // Bumping revision or update_ts or changing table_id or column count invalidates reuse.
        let mut tbl_v2 = (*tbl_v1).clone();
        tbl_v2.revision = 2;
        assert!(!crate::builder::chunk_decoder_meta_matches(
            &meta_v1, &tbl_v2, 3
        ));

        let mut tbl_ts = (*tbl_v1).clone();
        tbl_ts.update_ts = 200;
        assert!(!crate::builder::chunk_decoder_meta_matches(
            &meta_v1, &tbl_ts, 3
        ));

        let mut tbl_other = (*tbl_v1).clone();
        tbl_other.id = tid + 1;
        assert!(!crate::builder::chunk_decoder_meta_matches(
            &meta_v1, &tbl_other, 3
        ));

        assert!(!crate::builder::chunk_decoder_meta_matches(
            &meta_v1, &tbl_v1, 2
        ));

        // Verify `new_mem_row_decoder_with_meta` falls back cleanly on revision mismatch and
        // still decodes rows accurately without panicking.
        let s = MockSession::new(ts_ms(10_200));
        let ectx = s.get_expr_ctx();
        let loc = s.vars.location();
        let fallback_called = AtomicBool::new(false);
        let tbl_v2_arc = Arc::new(tbl_v2);
        let cd = crate::builder::new_mem_row_decoder_with_meta(
            &ectx,
            loc,
            || {
                fallback_called.store(true, Ordering::SeqCst);
                std::borrow::Cow::Borrowed(&schema_v1)
            },
            &tbl_v2_arc,
            3,
            Some(meta_v1),
        );
        assert!(
            fallback_called.load(Ordering::SeqCst),
            "revision mismatch must fall back to rebuilding ChunkDecoderMeta"
        );
        let fts: Vec<Arc<FieldType>> = schema_v1
            .columns
            .iter()
            .map(|c| Arc::clone(&c.ret_type))
            .collect();
        let mut chk = tidb_chunk::chunk::new(&fts, 4, 4);
        let (_k, v) = encode_row_kv(tid, 42, 7, None);
        cd.decode_to_chunk(&v, 0, Some(&Handle::Int(IntHandle(42))), &mut chk)
            .unwrap();
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_int64(0), 42);
        assert_eq!(chk.get_row(0).get_int64(1), 7);
        assert_eq!(chk.get_row(0).get_string(2), b"def");
    }

    // --- Part 3: Normal non-cached table (`TableCacheStatusDisable`) in UnionScan ---
    {
        let tid = 92007i64;
        let mut tbl_val = (*make_cached_table_info(tid)).clone();
        tbl_val.table_cache_status_type = TableCacheStatusDisable;
        let tbl = Arc::new(tbl_val);

        // Build InfoSchema with normal non-cached table (`TableCacheStatusDisable`).
        let data = new_data();
        let mut builder = new_builder(None, None, data);
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&tbl)]);
        builder
            .init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        let is: crate::glue::InfoSchemaRef = Arc::new(builder.build(u64::MAX).await);

        // 3a. Normal non-cached UnionScanExec passthrough (`cache_table.is_none()` on read-only server).
        let plan =
            make_union_scan_over_table_reader(&tbl, vec![full_range.clone()], false, true, vec![]);
        seal_exec_meta_tree(plan.as_ref());
        let mut s = MockSession::new(ts_ms(10_200));
        let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any()
                .unwrap()
                .downcast_ref::<crate::union_scan::UnionScanExec>()
                .unwrap();
            assert!(
                us.cache_table.is_none(),
                "normal non-cached table must not attach cache_table"
            );
            assert!(
                us.row_decoder_meta.is_some(),
                "sealed PhysicalUnionScan still forwards ChunkDecoderMeta cleanly"
            );
        }
        let static_rows = vec![(1, 10, "a".to_owned()), (2, 20, "b".to_owned())];
        attach_mock_hook(
            exec.as_mut(),
            SelectResultHook {
                select_result_func: Some(Arc::new(move |_, _, _, _, _| {
                    let rows = static_rows.clone();
                    Box::pin(async move {
                        Ok(Box::new(StaticSelectResult {
                            rows,
                            emitted: false,
                        }) as Box<dyn SelectResult>)
                    })
                })),
            },
        );
        exec.open(&exec_ctx).await.unwrap();
        let passthrough = collect_exec_datums(&mut exec, &exec_ctx).await;
        exec::close(exec.as_mut()).await.unwrap();
        assert_eq!(passthrough.len(), 2);
        assert_eq!(passthrough[0][0].get_int64(), 1);
        assert_eq!(passthrough[1][0].get_int64(), 2);

        // 3b. Direct differential check on `TableCacheStatusDisable` table backed by an in-memory
        //     KV overlay simulating uncommitted writes (inserts + updated row + empty-value delete
        //     tombstone + legacy row-v1), ensuring `SortedChunkRowsIter` has zero assumption on
        //     `TableCacheStatusEnable`.
        let mut overlay_pairs = vec![
            encode_row_kv(tid, 1, 30, Some("ins_v2")),
            // Empty-value tombstone simulating uncommitted DELETE of id=2:
            (
                tablecodec::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(2))).0,
                Vec::new(),
            ),
            encode_old_format_row_kv(
                tid,
                &Handle::Int(IntHandle(3)),
                &[
                    (2, new_int_datum(10)),
                    (3, {
                        let mut d = Datum::default();
                        d.set_string(b"upd_v1".to_vec(), "utf8mb4_bin".to_owned());
                        d
                    }),
                ],
            ),
            encode_row_kv(tid, 4, 20, None), // default "def"
        ];
        overlay_pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut bld = ImmutableKvCacheBuilder::new(1024 * 1024);
        for (k, v) in &overlay_pairs {
            bld.push(k, v).unwrap();
        }
        let overlay = Arc::new(bld.finish());

        let mut b = new_executor_builder(&s, Some(is), Arc::new(TelemetryInfo::default()));
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.cache_table = Some(overlay);
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![1];
            let tr = us
                .base
                .base
                .meta
                .children(0)
                .as_mut()
                .as_any_mut()
                .unwrap()
                .downcast_mut::<TableReaderExecutor>()
                .unwrap();
            tr.set_dummy();
        }
        exec.open(&exec_ctx).await.unwrap();
        let expected = {
            let us = exec
                .as_any()
                .unwrap()
                .downcast_ref::<crate::union_scan::UnionScanExec>()
                .unwrap();
            let tr_child = us
                .base
                .base
                .meta
                .child_ref(0)
                .unwrap()
                .as_any()
                .unwrap()
                .downcast_ref::<TableReaderExecutor>()
                .unwrap();
            let kv_ranges = tr_child
                .kv_ranges
                .iter()
                .flat_map(|p| p.iter().cloned())
                .collect();
            let mut legacy = crate::mem_reader::build_mem_table_reader(us, kv_ranges);
            let ectx = us.expr_ctx.get_eval_ctx();
            legacy.get_mem_rows(ectx.as_ref()).unwrap()
        };
        let actual = collect_exec_datums(&mut exec, &exec_ctx).await;
        let fts = exec.ret_field_types().to_vec();
        exec::close(exec.as_mut()).await.unwrap();
        assert_datum_rows_eq(&actual, &expected, &fts, "non_cached_mem_overlay");
        assert_eq!(
            actual.iter().map(|r| r[0].get_int64()).collect::<Vec<_>>(),
            vec![3, 4, 1],
            "deleted id=2 must be skipped and remaining rows sorted by k=[10, 20, 30]"
        );
    }
}

/// `#658` Item 3 release microbenchmark: 147-column cached-table `IndexLookUp` with
/// `keep_order = true` and `by_items = [id]` (`need_extra_sorting = true`, matching
/// `SELECT * FROM wide_t WHERE group_id IN (g1, g2, g3) ORDER BY item_id`).
///
/// Compares the new `SortedChunkRowsIter` + sealed `ChunkDecoderMeta` path against the legacy
/// `MemTableReader::get_mem_rows` (`BytesDecoder` + `Vec<Vec<Datum>>` + `CompareExec::compare`)
/// path in release mode (`-- --ignored --nocapture`).
#[tokio::test]
#[ignore]
async fn bench_658_item3_wide147_sorted_index_lookup() {
    use std::time::Instant;
    use tidb_planner::core::plan_cache_heap_size::seal_exec_meta_tree;

    const NUM_COLS: usize = 147;
    let tid = 92147i64;
    let tbl = make_wide_cached_table_info(tid, NUM_COLS);
    let mut kvs = Vec::new();
    // 20 groups x 5 rows/group = 100 rows; 3-group IN query returns 15 rows needing sort by `id`.
    for g in 0i64..20 {
        for r in 0i64..5 {
            let id = r * 100 + (19 - g); // non-monotonic ids across groups to force real merge-sort
            kvs.push(encode_wide_row_kv(tid, NUM_COLS, id, g));
            kvs.push(encode_non_unique_index_kv(tid, 1, g, id));
        }
    }
    kvs.sort_by(|a, b| a.0.cmp(&b.0));

    let is: crate::glue::InfoSchemaRef = build_ready_cached_is(Arc::clone(&tbl), kvs).await;
    let mut s = MockSession::new(ts_ms(10_200));
    let exec_ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let all_idxs: Vec<usize> = (0..NUM_COLS).collect();
    let scols = schema_cols(&tbl, &all_idxs);
    let schema = new_schema(scols.clone());

    let pt_range = |v: i64| Range {
        low_val: vec![new_int_datum(v)],
        high_val: vec![new_int_datum(v)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let ranges_3grp = vec![pt_range(3), pt_range(7), pt_range(12)];

    let cols = tbl.columns.as_deref().unwrap().to_vec();
    let idx = Arc::clone(&tbl.indices.as_deref().unwrap()[0]);
    let mut is_plan = PhysicalIndexScan {
        table: Arc::clone(&tbl),
        index: Arc::clone(&idx),
        columns: vec![Arc::clone(&cols[1]), Arc::clone(&cols[0])].into(),
        ranges: ranges_3grp,
        keep_order: true,
        ..PhysicalIndexScan::default()
    };
    is_plan.sp.set_schema(Some(schema.clone()));
    is_plan.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 15.0,
        ..StatsInfo::default()
    })));
    let is_ref: PhysicalPlanRef = Arc::new(is_plan);

    let mut ts = PhysicalTableScan {
        table: Arc::clone(&tbl),
        columns: cols.into(),
        keep_order: true,
        ..PhysicalTableScan::default()
    };
    ts.sp.set_schema(Some(schema.clone()));
    ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 15.0,
        ..StatsInfo::default()
    })));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut il = PhysicalIndexLookUpReader {
        index_plan: Some(Arc::clone(&is_ref)),
        index_plans: vec![is_ref],
        table_plan: Some(Arc::clone(&ts_ref)),
        table_plans: vec![ts_ref].into(),
        keep_order: true,
        ..PhysicalIndexLookUpReader::default()
    };
    il.sp.set_schema(Some(schema));
    il.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 15.0,
        ..StatsInfo::default()
    })));
    let il_ref: PhysicalPlanRef = Arc::new(il);

    let mut us_plan = PhysicalUnionScan {
        conditions: vec![],
        handle_cols: Some(new_int_handle_cols(Arc::clone(&scols[0]))),
        ..PhysicalUnionScan::default()
    };
    us_plan.base.set_children(vec![il_ref]);
    seal_exec_meta_tree(&us_plan);
    let plan: Plan = Arc::new(us_plan);

    let iters = 2000usize;
    let mut reused_chk: Option<Chunk> = None;
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut b = new_executor_builder(
            &s,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec = b.build(&mut s, Some(&plan)).await.unwrap();
        {
            let us = exec
                .as_any_mut()
                .unwrap()
                .downcast_mut::<crate::union_scan::UnionScanExec>()
                .unwrap();
            us.keep_order = true;
            us.compare_exec.need_extra_sorting = true;
            us.compare_exec.used_index = vec![0];
        }
        exec.open(&exec_ctx).await.unwrap();
        let mut chk = reused_chk
            .take()
            .unwrap_or_else(|| exec::new_first_chunk(exec.as_ref()));
        let mut rows = 0usize;
        loop {
            exec.next(&exec_ctx, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            rows += chk.num_rows();
        }
        assert_eq!(rows, 15);
        exec.close().await.unwrap();
        reused_chk = Some(chk);
    }
    let new_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
    eprintln!(
        "[BENCH #658 Item3] 147col_idx_lookup_15row_sorted (sealed+SortedChunkRowsIter): {new_us:.2} us/query"
    );
}
