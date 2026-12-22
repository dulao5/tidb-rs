//! go-file: pkg/executor/sample.go
//!
//! `TableSampleExecutor` (`SELECT ... FROM t TABLESAMPLE REGIONS()`): the first row of each
//! region of the table (or of each partition), read with a snapshot `Iter` per region.
//!
//! Carriers:
//! - **The session (N2).** Go's sampler keeps `ctx sessionctx.Context` and reads the session
//!   when it writes a chunk. Here what it reads is taken when the executor is built: the
//!   store (`GetStore()`), the expression context and time zone of the row decoder, and
//!   `tidb_executor_concurrency`. The statement context of `setOptionForTopSQL` is the
//!   executor's `ExecCtx`.
//! - **The plan is not written (A3, `crates/executor/clippy.toml`).** Go resolves a virtual
//!   column's expression against the full schema and stores it back into the plan's schema
//!   column (`schemaCol.VirtualExpr, err = ...ResolveIndices(...)`); here the resolved
//!   expression is kept in the decoder's column map only. The values are the same: Go
//!   resolves the same expression again at every call.
//! - **Region boundaries** come from the store's region cache through
//!   [`tidb_kv::kv::Storage::as_region_cache_storage`] (Go's `store.(tikv.Storage)` type
//!   assertion; client-rust `CopSender::load_regions_in_key_range`, client-rust#140).
//! - **Fetcher goroutines** are tasks on the session's ExecPool (M-GO); Go's unbuffered
//!   channel is a channel of capacity 1 (M-CH: the smallest a tokio channel can have; a
//!   fetcher is at most one range ahead, the receiver still consumes the ranges in order).
//!   Because of that one buffered message, a fetcher error found on its next range can be
//!   returned before the buffered row of its previous range is consumed; the statement fails
//!   with the same error as in Go, only the rows already in the discarded chunk differ.
//!   `sampleFetcher.err`, written by the fetcher and read by the syncer after a receive, is
//!   a shared slot.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_expression::Schema;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::table::column::{Column as TableColumn, ColumnRef};
use tidb_infoschema::util::rowdecoder::{self, Column as DecoderColumn};
use tidb_kv::key::{Handle, Key, KeyRange};
use tidb_kv::kv::Storage;
use tidb_kv::version::Version;
use tidb_model::{ExtraHandleID, new_extra_handle_col_info};
use tidb_parser::types::FieldType;
use tidb_planner::util::tablesampler::PartitionedTables;
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::Datum;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::builder::ExecutorBuilder;
use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor, new_base_executor};
use crate::select::set_option_for_top_sql;
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_model::{TempTableGlobal, TempTableNone};
use tidb_parser::ast::SampleMethodType;
use tidb_planner::PhysicalPlan;
use tidb_planner::core::physical_plans::PhysicalTableSample;

impl ExecutorBuilder {
    /// The table is the plan's table opened from the builder's InfoSchema (Go's plan holds
    /// the `table.Table`), looked up only for the region sampler: a global temporary table
    /// gets the empty sampler and a local one the error, as in Go, before any lookup.
    // go: pkg/executor/builder.go executorBuilder.buildTableSample L2 (the table is opened from the InfoSchema; the session values the sampler reads are taken here [M-CTX])
    pub async fn build_table_sample(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalTableSample,
    ) -> Option<TableSampleExecutor> {
        let start_ts = match self.get_snapshot_ts(sctx).await {
            Ok(ts) => ts,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        sctx.get_session_vars()
            .stmt_ctx()
            .is_tikv
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut e = TableSampleExecutor {
            base: new_base_executor(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            start_ts,
            sampler: None,
        };

        let tbl_info = v
            .table_info
            .as_ref()
            .expect("invalid memory address or nil pointer dereference");
        let sample_info = v
            .table_sample_info
            .as_ref()
            .expect("invalid memory address or nil pointer dereference");
        if tbl_info.temp_table_type != TempTableNone {
            if tbl_info.temp_table_type != TempTableGlobal {
                self.err = Some(tidb_base::errors::new(
                    "TABLESAMPLE clause can not be applied to local temporary tables",
                ));
                return None;
            }
            e.sampler = Some(Box::new(EmptySampler));
        } else if sample_info.ast_node.sample_method == SampleMethodType::TiDBRegion {
            let table = match &self.is {
                Some(is) => match is
                    .table_by_id_checked(IsCtx::background(), tbl_info.id)
                    .await
                {
                    Ok(t) => t,
                    Err(err) => {
                        self.err = Some(err);
                        return None;
                    }
                },
                None => None,
            };
            let Some(table) = table else {
                // glue: Go's plan holds the table; the InfoSchema the plan was built on has it
                self.err = Some(Error::plain(format!(
                    "table id {} not found in infoschema",
                    tbl_info.id
                )));
                return None;
            };
            let Some(store) = sctx.get_store() else {
                // glue: a session always has a store (contexts without one are tests)
                self.err = Some(Error::plain("TABLESAMPLE: the session has no store"));
                return None;
            };
            let vars = sctx.get_session_vars();
            let session = SamplerSession {
                store,
                expr_ctx: sctx.get_expr_ctx(),
                location: vars.location(),
                executor_concurrency: vars.executor_concurrency.max(0) as usize,
            };
            let ret_types: Vec<FieldType> = e
                .base
                .base
                .meta
                .ret_field_types()
                .iter()
                .map(|t| FieldType::clone(t))
                .collect();
            e.sampler = Some(Box::new(new_table_region_sampler(
                session,
                table,
                e.start_ts,
                v.physical_table_id,
                sample_info.partitions.clone(),
                v.schema().clone(),
                sample_info.full_schema.clone(),
                ret_types,
                v.desc,
            )));
        }

        Some(e)
    }
}

/// TableSampleExecutor fetches a few rows through kv.Scan
/// according to the specific sample method.
///
/// Go's `table` field is read only by the sampler, which holds the table.
pub struct TableSampleExecutor {
    pub(crate) base: BaseExecutor,

    pub(crate) start_ts: u64,

    /// Go's nil interface (a sample method other than REGIONS, which the preprocessor
    /// rejects) is `None`.
    pub(crate) sampler: Option<Box<dyn RowSampler>>,
}

#[async_trait]
impl Executor for TableSampleExecutor {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.TableSampleExecutor"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open initializes necessary variables for using this executor.
    ///
    /// Go's `tracing.StartRegion(ctx, "TableSampleExecutor.Open")` is not ported (the trace
    /// regions are D14.2).
    // go: TableSampleExecutor.Open L2 (the tracing region is not ported: D14.2)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        Ok(())
    }

    /// Next fills data into the chunk passed by its caller.
    /// The task was actually done by sampler.
    // go: TableSampleExecutor.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        let sampler = self
            .sampler
            .as_mut()
            .expect("invalid memory address or nil pointer dereference");
        if sampler.finished() {
            return Ok(());
        }
        // TODO(tangenta): add runtime stat & memory tracing
        sampler.write_chunk(ctx, req).await
    }

    /// Close implements the Executor Close interface.
    // go: TableSampleExecutor.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// `rowSampler`.
#[async_trait]
pub trait RowSampler: Send {
    // glue: Go interface method rowSampler.writeChunk
    async fn write_chunk(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error>;
    // glue: Go interface method rowSampler.finished
    fn finished(&self) -> bool;
}

/// What the sampler reads from the session (Go's `ctx sessionctx.Context`), taken when the
/// executor is built (N2).
pub(crate) struct SamplerSession {
    /// `ctx.GetStore()`.
    pub(crate) store: Arc<dyn Storage>,
    /// `ctx.GetExprCtx()`.
    pub(crate) expr_ctx: ExprContextRef,
    /// `ctx.GetSessionVars().Location()`.
    pub(crate) location: Arc<Location>,
    /// `ctx.GetSessionVars().ExecutorConcurrency`.
    pub(crate) executor_concurrency: usize,
}

pub(crate) struct TableRegionSampler {
    ctx: SamplerSession,
    table: TableRef,
    start_ts: u64,
    physical_table_id: i64,
    part_tables: PartitionedTables,

    schema: Schema,
    full_schema: Schema,
    is_desc: bool,
    ret_types: Vec<FieldType>,

    row_map: HashMap<i64, Datum>,
    /// Go's nil slice (the ranges are not split yet) is `None`.
    rest_kv_ranges: Option<Vec<KeyRange>>,
    is_finished: bool,
}

// go: newTableRegionSampler L1
#[allow(clippy::too_many_arguments)]
pub(crate) fn new_table_region_sampler(
    ctx: SamplerSession,
    t: TableRef,
    start_ts: u64,
    pyhsical_table_id: i64,
    part_tables: PartitionedTables,
    schema: Schema,
    full_schema: Schema,
    ret_types: Vec<FieldType>,
    desc: bool,
) -> TableRegionSampler {
    TableRegionSampler {
        ctx,
        table: t,
        start_ts,
        part_tables,
        physical_table_id: pyhsical_table_id,
        schema,
        full_schema,
        is_desc: desc,
        ret_types,
        row_map: HashMap::new(),
        rest_kv_ranges: None,
        is_finished: false,
    }
}

#[async_trait]
impl RowSampler for TableRegionSampler {
    // go: tableRegionSampler.writeChunk L1
    async fn write_chunk(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        self.init_ranges().await?;
        let mut expected_row_count = req.required_rows();
        while expected_row_count > 0 && self.rest_kv_ranges.as_ref().is_some_and(|r| !r.is_empty())
        {
            let ranges = self.pick_ranges(expected_row_count);
            self.write_chunk_from_ranges(ctx, ranges, req).await?;
            expected_row_count = req.required_rows().saturating_sub(req.num_rows());
        }
        if self.rest_kv_ranges.as_ref().is_none_or(Vec::is_empty) {
            self.is_finished = true;
        }
        Ok(())
    }

    // go: tableRegionSampler.finished L1
    fn finished(&self) -> bool {
        self.is_finished
    }
}

impl TableRegionSampler {
    // go: tableRegionSampler.initRanges L1
    async fn init_ranges(&mut self) -> Result<(), Error> {
        if self.rest_kv_ranges.is_none() {
            let mut ranges = self.split_table_ranges().await?;
            sort_ranges(&mut ranges, self.is_desc);
            self.rest_kv_ranges = Some(ranges);
        }
        Ok(())
    }

    /// Go returns a nil error, never read: the ranges only.
    // go: tableRegionSampler.pickRanges L1 [M-ERRVAL]
    fn pick_ranges(&mut self, count: usize) -> Vec<KeyRange> {
        let rest = self.rest_kv_ranges.get_or_insert_with(Vec::new);
        let mut cut_point = count;
        if rest.len() < cut_point {
            cut_point = rest.len();
        }
        let tail = rest.split_off(cut_point);
        std::mem::replace(rest, tail)
    }

    // go: tableRegionSampler.writeChunkFromRanges L1
    async fn write_chunk_from_ranges(
        &mut self,
        ctx: &ExecCtx,
        ranges: Vec<KeyRange>,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let dec_loc = Arc::clone(&self.ctx.location);
        let (cols, dec_col_map) = self.build_sample_col_and_decode_col_map()?;
        let offsets: Vec<usize> = self
            .schema
            .columns
            .iter()
            .map(|col| dec_col_map[&col.id].col.offset as usize)
            .collect();
        let mut row_decoder = rowdecoder::new_row_decoder(&self.table, &cols, dec_col_map);
        let expr_ctx = Arc::clone(&self.ctx.expr_ctx);
        let ret_types = &self.ret_types;
        let row_map = &mut self.row_map;
        let fetch = SampleFetchArgs {
            store: Arc::clone(&self.ctx.store),
            start_ts: self.start_ts,
            concurrency: self.ctx.executor_concurrency,
        };
        scan_first_kv_for_each_range(ctx, fetch, ranges, &mut |handle, value| {
            let decoded = row_decoder.decode_and_eval_row_with_map(
                expr_ctx.as_ref(),
                &handle,
                value,
                &dec_loc,
                std::mem::take(row_map),
            )?;
            *row_map = decoded;
            let current_row = row_decoder.current_row_with_default_val();
            let mut mut_row = mut_row_from_types(ret_types);
            for (i, &offset) in offsets.iter().enumerate() {
                let target = current_row.get_datum(offset, &ret_types[i]);
                mut_row.set_datum(i, &target);
            }
            req.append_row(mut_row.to_row());
            reset_row_map(row_map);
            Ok(())
        })
        .await
    }

    // go: tableRegionSampler.splitTableRanges L1
    async fn split_table_ranges(&self) -> Result<Vec<KeyRange>, Error> {
        let Some(partition_table) = self.table.get_partitioned_table() else {
            let start_key = self.table.record_prefix().clone();
            let end_key = start_key.prefix_next();
            return split_into_multi_ranges(self.ctx.store.as_ref(), start_key, end_key).await;
        };

        let mut part_ids: Vec<i64> = Vec::new();
        if partition_table.meta().id == self.physical_table_id {
            for p in &self.part_tables.0 {
                let pt = p
                    .get_partitioned_table()
                    .expect("planner keeps partitioned tables only");
                part_ids.extend(pt.get_all_partition_ids());
            }
        } else {
            part_ids = vec![self.physical_table_id];
        }
        let mut ranges = Vec::with_capacity(part_ids.len());
        for pid in part_ids {
            let start = tablecodec::gen_table_record_prefix(pid);
            let end = start.prefix_next();
            let rs = split_into_multi_ranges(self.ctx.store.as_ref(), start, end).await?;
            ranges.extend(rs);
        }
        Ok(ranges)
    }

    // go: tableRegionSampler.buildSampleColAndDecodeColMap L2 (the resolved virtual expression is kept in the column map, not written into the plan's schema)
    fn build_sample_col_and_decode_col_map(
        &self,
    ) -> Result<(Vec<ColumnRef>, HashMap<i64, DecoderColumn>), Error> {
        let schema_cols = &self.schema.columns;
        let mut cols: Vec<ColumnRef> = Vec::with_capacity(schema_cols.len());
        let mut col_map: HashMap<i64, DecoderColumn> = HashMap::with_capacity(schema_cols.len());
        let table_cols = self.table.cols();

        for schema_col in schema_cols {
            for table_col in table_cols {
                if table_col.id != schema_col.id {
                    continue;
                }
                // The `MutRow` produced by `DecodeAndEvalRowWithMap` used `ColumnInfo.Offset` as indices.
                // To evaluate the columns in virtual generated expression properly,
                // indices of column(Column.Index) needs to be resolved against full column's schema.
                let gen_expr = match &schema_col.virtual_expr {
                    Some(e) => Some(e.resolve_indices(&self.full_schema)?),
                    None => None,
                };
                col_map.insert(
                    table_col.id,
                    DecoderColumn {
                        col: Arc::clone(table_col),
                        gen_expr,
                    },
                );
                cols.push(Arc::clone(table_col));
            }
        }
        // Schema columns contain _tidb_rowid, append extra handle column info.
        if cols.len() < schema_cols.len()
            && schema_cols[schema_cols.len() - 1].id == ExtraHandleID as i64
        {
            let mut extra_handle = new_extra_handle_col_info();
            extra_handle.offset = cols.len() as isize;
            let table_col: ColumnRef = Arc::new(TableColumn {
                info: Arc::new(extra_handle),
                generated_expr: None,
                default_expr: None,
            });
            col_map.insert(
                ExtraHandleID as i64,
                DecoderColumn {
                    col: Arc::clone(&table_col),
                    gen_expr: None,
                },
            );
            cols.push(table_col);
        }
        Ok((cols, col_map))
    }
}

/// Go's `resetRowMap` (the map is never nil here: the `nil` branch is unreachable).
// go: tableRegionSampler.resetRowMap L1
fn reset_row_map(row_map: &mut HashMap<i64, Datum>) {
    row_map.clear();
}

// go: splitIntoMultiRanges L1
async fn split_into_multi_ranges(
    store: &dyn Storage,
    start_key: Key,
    end_key: Key,
) -> Result<Vec<KeyRange>, Error> {
    let Some(s) = store.as_region_cache_storage() else {
        return Ok(vec![KeyRange { start_key, end_key }]);
    };

    let max_sleep = 10000; // ms
    let regions = s
        .load_regions_in_key_range(max_sleep, &start_key, &end_key)
        .await?;
    let mut ranges: Vec<KeyRange> = Vec::with_capacity(regions.len());
    for r in regions {
        let (mut start, mut end) = (r.start_key, r.end_key);
        if start.cmp(&start_key.0) < 0 {
            start = start_key.clone();
        }
        // An empty end key is the last region's nil end key.
        if end.0.is_empty() || end.cmp(&end_key.0) > 0 {
            end = end_key.clone();
        }
        ranges.push(KeyRange {
            start_key: start,
            end_key: end,
        });
    }
    if ranges.is_empty() {
        return Err(tidb_base::errors::new("no regions found"));
    }
    Ok(ranges)
}

// go: sortRanges L1
fn sort_ranges(ranges: &mut [KeyRange], is_desc: bool) {
    ranges.sort_by(|i, j| {
        let (ir, jr) = (&i.start_key, &j.start_key);
        if !is_desc {
            return ir.cmp(&jr.0).cmp(&0);
        }
        (-ir.cmp(&jr.0)).cmp(&0)
    });
}

/// Go's `func(handle kv.Handle, value []byte) error` callback of the sampler.
// glue: type alias for the Go func type of the consume callback
type ConsumeFn<'f> = dyn FnMut(Handle, &[u8]) -> Result<(), Error> + Send + 'f;

/// The store, timestamp and session concurrency `scanFirstKVForEachRange` reads from the
/// sampler.
// glue: N2 (the sampler's session values a scan reads)
struct SampleFetchArgs {
    store: Arc<dyn Storage>,
    start_ts: u64,
    concurrency: usize,
}

// go: tableRegionSampler.scanFirstKVForEachRange L1 [M-GO, M-CH]
async fn scan_first_kv_for_each_range(
    ctx: &ExecCtx,
    args: SampleFetchArgs,
    ranges: Vec<KeyRange>,
    f: &mut ConsumeFn<'_>,
) -> Result<(), Error> {
    let ver = Version { ver: args.start_ts };
    let snap = args.store.get_snapshot(ver);
    set_option_for_top_sql(&ctx.stmt, Some(snap.as_ref()));
    let mut concurrency = args.concurrency;
    if ranges.len() < concurrency {
        concurrency = ranges.len();
    }

    let total_count = ranges.len();
    let ranges = Arc::new(ranges);
    let mut fetchers: Vec<FetcherReceiver> = Vec::with_capacity(concurrency);
    for i in 0..concurrency {
        let (kv_chan, kv_rx) = mpsc::channel(1);
        let err = Arc::new(Mutex::new(None));
        let fetcher = SampleFetcher {
            worker_id: i,
            concurrency,
            kv_chan,
            err: Arc::clone(&err),
            snapshot: Arc::clone(&snap),
            ranges: Arc::clone(&ranges),
        };
        spawn(ctx, fetcher.run());
        fetchers.push(FetcherReceiver {
            kv_chan: kv_rx,
            err,
        });
    }
    let mut syncer = SampleSyncer {
        fetchers,
        total_count,
        consume_fn: f,
    };
    syncer.sync().await
}

// glue: go f() on the N3 ExecPool
fn spawn<F>(ctx: &ExecCtx, fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match &ctx.pool {
        Some(pool) => pool.spawn("table-sample-fetcher", fut),
        None => tokio::spawn(fut),
    }
}

struct SampleKV {
    handle: Handle,
    value: Vec<u8>,
}

/// The fetcher's half of a `sampleFetcher`: it sends on `kvChan` and writes `err`.
struct SampleFetcher {
    worker_id: usize,
    concurrency: usize,
    /// Go's `nil` message (a region without a row) is `None`.
    kv_chan: mpsc::Sender<Option<SampleKV>>,
    err: Arc<Mutex<Option<Error>>>,
    snapshot: Arc<dyn tidb_kv::kv::Snapshot>,
    ranges: Arc<Vec<KeyRange>>,
}

/// The syncer's half of a `sampleFetcher`: it receives from `kvChan` and reads `err`.
// glue: the receiving end of sampleFetcher (M-CH)
struct FetcherReceiver {
    kv_chan: mpsc::Receiver<Option<SampleKV>>,
    err: Arc<Mutex<Option<Error>>>,
}

impl SampleFetcher {
    /// `defer close(s.kvChan)`: the sender is dropped when `run` returns. A send fails only
    /// when the syncer is gone (the statement was cancelled): the fetcher stops then.
    // go: sampleFetcher.run L1 [M-CH, M-DEFER]
    async fn run(self) {
        for (i, r) in self.ranges.iter().enumerate() {
            if i % self.concurrency != self.worker_id {
                continue;
            }
            let mut it = match self.snapshot.iter(&r.start_key, &r.end_key).await {
                Ok(it) => it,
                Err(err) => {
                    *self.err.lock() = Some(err);
                    return;
                }
            };
            let mut has_value = false;
            while it.valid() {
                if !tablecodec::is_record_key(&it.key().0) {
                    if let Err(err) = it.next().await {
                        *self.err.lock() = Some(err);
                        return;
                    }
                    continue;
                }
                let handle = match tablecodec::decode_row_key(&it.key().0) {
                    Ok(h) => h,
                    Err(err) => {
                        *self.err.lock() = Some(err);
                        return;
                    }
                };
                has_value = true;
                let kv = SampleKV {
                    handle,
                    value: it.value().to_vec(),
                };
                if self.kv_chan.send(Some(kv)).await.is_err() {
                    return;
                }
                break;
            }
            if !has_value && self.kv_chan.send(None).await.is_err() {
                return;
            }
        }
    }
}

struct SampleSyncer<'a> {
    fetchers: Vec<FetcherReceiver>,
    total_count: usize,
    consume_fn: &'a mut ConsumeFn<'a>,
}

impl SampleSyncer<'_> {
    /// Go's deferred `channel.Clear` of every fetcher's channel runs after the loop, on
    /// every return path (it waits for the fetchers to finish their ranges). When the
    /// statement is cancelled the receivers are dropped instead and the fetchers stop at
    /// their next send.
    // go: sampleSyncer.sync L1 [M-CH, M-DEFER]
    async fn sync(&mut self) -> Result<(), Error> {
        let res = self.sync_loop().await;
        for f in &mut self.fetchers {
            // Cleanup channels to terminate fetcher goroutines.
            tidb_runtime::channel::clear(&mut f.kv_chan).await;
        }
        res
    }

    // go-part: sampleSyncer.sync L1 (the loop before the deferred cleanup)
    async fn sync_loop(&mut self) -> Result<(), Error> {
        let n = self.fetchers.len();
        for i in 0..self.total_count {
            let f = &mut self.fetchers[i % n];
            let v = f.kv_chan.recv().await;
            if let Some(err) = f.err.lock().clone() {
                return Err(err);
            }
            if let Some(Some(v)) = v {
                (self.consume_fn)(v.handle, &v.value)?;
            }
        }
        Ok(())
    }
}

/// emptySampler: the sampler of a global temporary table (no rows on disk).
pub(crate) struct EmptySampler;

#[async_trait]
impl RowSampler for EmptySampler {
    // go: pkg/executor/builder.go emptySampler.writeChunk L1
    async fn write_chunk(&mut self, _ctx: &ExecCtx, _req: &mut Chunk) -> Result<(), Error> {
        Ok(())
    }

    // go: pkg/executor/builder.go emptySampler.finished L1
    fn finished(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kr(s: &[u8], e: &[u8]) -> KeyRange {
        KeyRange {
            start_key: Key(s.to_vec()),
            end_key: Key(e.to_vec()),
        }
    }

    #[test]
    fn sort_ranges_by_start_key_both_orders() {
        let mut rs = vec![kr(b"b", b"c"), kr(b"a", b"b"), kr(b"c", b"d")];
        sort_ranges(&mut rs, false);
        let starts: Vec<&[u8]> = rs.iter().map(|r| r.start_key.0.as_slice()).collect();
        assert_eq!(starts, vec![&b"a"[..], b"b", b"c"]);
        sort_ranges(&mut rs, true);
        let starts: Vec<&[u8]> = rs.iter().map(|r| r.start_key.0.as_slice()).collect();
        assert_eq!(starts, vec![&b"c"[..], b"b", b"a"]);
    }

    fn kv(h: i64) -> Option<SampleKV> {
        Some(SampleKV {
            handle: Handle::Int(tidb_kv::key::IntHandle(h)),
            value: vec![h as u8],
        })
    }

    /// A fetcher that sends `msgs` (one per range it owns), then sets `err` (if any) and
    /// closes its channel, as `sampleFetcher.run` does; it reports how many sends succeeded.
    fn fetcher(
        msgs: Vec<Option<SampleKV>>,
        err: Option<Error>,
    ) -> (FetcherReceiver, tokio::task::JoinHandle<usize>) {
        let (tx, rx) = mpsc::channel(1);
        let slot = Arc::new(Mutex::new(None));
        let w = Arc::clone(&slot);
        let h = tokio::spawn(async move {
            let mut sent = 0;
            for m in msgs {
                if tx.send(m).await.is_err() {
                    return sent;
                }
                sent += 1;
            }
            if let Some(e) = err {
                *w.lock() = Some(e);
            }
            sent
        });
        (
            FetcherReceiver {
                kv_chan: rx,
                err: slot,
            },
            h,
        )
    }

    /// The rows are consumed in range order, round-robin over the fetchers; a range without
    /// a row (`nil`) is skipped.
    #[tokio::test]
    async fn sync_consumes_in_range_order() {
        let (f0, h0) = fetcher(vec![kv(1), None, kv(5)], None);
        let (f1, h1) = fetcher(vec![kv(2), kv(4)], None);
        let mut got = Vec::new();
        let mut consume = |h: Handle, _: &[u8]| {
            got.push(h.int_value());
            Ok(())
        };
        let mut syncer = SampleSyncer {
            fetchers: vec![f0, f1],
            total_count: 5,
            consume_fn: &mut consume,
        };
        syncer.sync().await.unwrap();
        assert_eq!(got, vec![1, 2, 4, 5]);
        assert_eq!((h0.await.unwrap(), h1.await.unwrap()), (3, 2));
    }

    /// Go's deferred `channel.Clear`: when the consumer fails, every fetcher's channel is
    /// still drained to its end, so each fetcher finishes all its sends.
    #[tokio::test]
    async fn sync_drains_the_fetchers_after_an_error() {
        let (f0, h0) = fetcher(vec![kv(1), kv(3), kv(5)], None);
        let (f1, h1) = fetcher(vec![kv(2), kv(4), kv(6)], None);
        let mut consume = |_: Handle, _: &[u8]| Err(Error::plain("consume failed"));
        let mut syncer = SampleSyncer {
            fetchers: vec![f0, f1],
            total_count: 6,
            consume_fn: &mut consume,
        };
        let err = syncer.sync().await.unwrap_err();
        assert_eq!(err.to_string(), "consume failed");
        assert_eq!((h0.await.unwrap(), h1.await.unwrap()), (3, 3));
    }

    /// A fetcher's error (set before its channel closes) is returned by the first receive
    /// after it is set (as in Go, a row received while the fetcher runs ahead may or may not
    /// be consumed before that).
    #[tokio::test]
    async fn sync_returns_the_fetcher_error() {
        let (f0, h0) = fetcher(vec![kv(1)], Some(Error::plain("iter failed")));
        let mut got = Vec::new();
        let mut consume = |h: Handle, _: &[u8]| {
            got.push(h.int_value());
            Ok(())
        };
        let mut syncer = SampleSyncer {
            fetchers: vec![f0],
            total_count: 3,
            consume_fn: &mut consume,
        };
        let err = syncer.sync().await.unwrap_err();
        assert_eq!(err.to_string(), "iter failed");
        assert!(got.len() <= 1);
        assert_eq!(h0.await.unwrap(), 1);
    }
}
