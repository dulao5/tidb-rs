//! go-file: pkg/executor/union_scan.go
//!
//! `UnionScanExec` merges rows from an in-memory source (a cached table's [`ImmutableKvCache`]
//! on this read-only server) and its child reader executor.
//!
//! - On cache hit (`cache_table.is_some()`): the child reader is marked `dummy` (zero TiKV RPCs;
//!   it computes `kv_ranges` / `grouped_kv_ranges` only), and `UnionScanExec` streams rows from
//!   `MemTableReader` / `MemIndexReader` / `MemIndexLookUpReader`, evaluates virtual generated
//!   columns and `conditions_with_vir_col`, and appends matching rows to `req`.
//! - On cache miss / loading / `IndexMerge` (`cache_table.is_none()`): because this read-only
//!   node never has uncommitted transaction writes, `UnionScanExec::next` passes chunks through
//!   zero-copy from the child reader.

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_base::mysql::{self, SQLMode};
use tidb_chunk::Row;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_expression::expression::eval_bool_with_type_ctx;
use tidb_expression::{EvalState, ExprRef};
use tidb_infoschema::table::column::{cast_value_with_stmt_ctx, get_zero_value};
use tidb_infoschema::table::{ImmutableKvCache, TableRef};
use tidb_model::ExtraPhysTblID;
use tidb_parser::types::FieldType;
use tidb_planner::util::HandleCols;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_tablecodec::rowcodec::ChunkDecoderMeta;
use tidb_types::collate::Collator;
use tidb_types::context::{Context as TypeContext, DefaultStmtNoWarningContext};
use tidb_types::datum::Datum;

use crate::distsql::{IndexLookUpExecutor, IndexReaderExecutor};
use crate::exec::ExecCtx;
use crate::index_merge::IndexMergeReaderExecutor;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};
use crate::mem_reader::{
    MemRowsIter, build_mem_index_look_up_reader, build_mem_index_reader, build_mem_table_reader,
};
use crate::select::SelectionExec;
use crate::table_reader::TableReaderExecutor;
use tidb_sessionctx::exprctx::ExprContextRef;

/// UnionScanExec reads from a cached table's in-memory KV snapshot or passes through from its
/// child DistSQL reader (`union_scan.go:38`).
pub struct UnionScanExec {
    pub base: BaseExecutor,
    pub expr_ctx: ExprContextRef,
    pub stmt_ctx: Arc<StatementContext>,
    pub loc: Arc<Location>,
    pub sql_mode: SQLMode,
    pub connection_id: u64,

    pub conditions: Vec<ExprRef>,
    pub conditions_with_vir_col: Vec<ExprRef>,
    pub columns: tidb_model::ColInfos,
    pub table: Option<TableRef>,

    pub added_rows_iter: Option<Box<dyn MemRowsIter + Send>>,
    pub cursor4_add_rows: Option<Vec<Datum>>,
    /// Indices of virtual columns sorted in definition order.
    pub virtual_column_index: Vec<usize>,

    /// `Some` means reading from cached table snapshot (child reader is marked `dummy`).
    pub cache_table: Option<Arc<ImmutableKvCache>>,

    /// Column index of `ExtraPhysTblID` if present, else `-1`.
    pub phys_tbl_id_idx: isize,
    /// Partition ID filter required by union scan with global index.
    pub partition_id_map: HashSet<i64>,

    pub keep_order: bool,
    pub compare_exec: CompareExec,
    /// Session `tidb_enable_vectorized_expression` forwarded to cached table batch filtering
    /// (`D16.1 Item 3`, `rs-native-opt`).
    pub enable_vectorized_expression: bool,
    /// Optional pre-sealed immutable [`ChunkDecoderMeta`] from `PhysicalUnionScan::seal_exec_meta`
    /// (`#658` Item 3, `rs-native-opt`), validated against logical `TableInfo` identity/revision
    /// before reuse in `MemTableReader` / `MemIndexLookUpReader`.
    pub row_decoder_meta: Option<Arc<ChunkDecoderMeta>>,
    /// Optional per-operator lazy full-snapshot async prefetch for `TIDB_DECODE_SQL_DIGESTS` in
    /// cached-table `conditions` / `conditions_with_vir_col` (`#1526` PR-2).
    pub sql_digest_prefetch: Option<Arc<crate::decode_sql_digests::LazyFullSnapshotPrefetch>>,
}

impl UnionScanExec {
    /// Returns the lazy SQL-digest prefetcher when this `UnionScanExec` reads from a non-empty
    /// cached table snapshot (`#1526` PR-2). Extracting the `Arc` synchronously keeps `open()`
    /// futures `Send` (`UnionScanExec` itself is `Send` but not `Sync`).
    // glue: lazy cached-table TIDB_DECODE_SQL_DIGESTS prefetch extractor for UnionScanExec (#1526)
    pub fn cached_sql_digest_prefetch(
        &self,
    ) -> Option<Arc<crate::decode_sql_digests::LazyFullSnapshotPrefetch>> {
        if self.cache_table.as_ref().is_some_and(|c| !c.is_empty()) {
            self.sql_digest_prefetch.clone()
        } else {
            None
        }
    }

    /// Open implements the Executor Open interface (`union_scan.go:75`).
    // go: UnionScanExec.Open L1 [M-GOCTX]
    pub async fn open_impl(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let (_trace_region, open_span) = tidb_execdetails::tracing::util::start_region_ex(
            ctx.trace_span.as_ref(),
            "UnionScanExec.Open",
        );
        let open_ctx;
        let ctx = if let Some(span) = open_span {
            open_ctx = ctx.with_trace_span(Some(span));
            &open_ctx
        } else {
            ctx
        };
        self.base.base.open(ctx).await?;
        if let Some(prefetch) = self.cached_sql_digest_prefetch() {
            prefetch.on_non_empty_chunk(0).await?;
            self.base.base.killer.handle_sql_killer_signal()?;
        }
        self.open_self(ctx)
    }

    /// Initializes the in-memory reader iterator from the already-opened child reader
    /// (`union_scan.go:85`). Also called by `build_union_scan_for_index_join`.
    // go: UnionScanExec.open L2 (read-only server has empty txn MemBuffer; builds mem reader when cache_table is Some)
    pub fn open_self(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.phys_tbl_id_idx = -1;
        for (i, col) in self.columns.iter().enumerate().rev() {
            if col.id == ExtraPhysTblID as i64 {
                self.phys_tbl_id_idx = i as isize;
                break;
            }
        }
        self.cursor4_add_rows = None;
        self.added_rows_iter = None;

        // Read-only server never has dirty txn MemBuffer writes; when not hitting table cache,
        // `next_impl` passes chunks straight through from `children[0]`.
        if self.cache_table.is_none() {
            return Ok(());
        }

        let eval_ctx = self.expr_ctx.get_eval_ctx();
        let child = self
            .base
            .base
            .meta
            .child_ref(0)
            .ok_or_else(|| tidb_base::errors::new("UnionScanExec missing child"))?;
        let reader: &dyn Executor = if let Some(sel) = child
            .as_any()
            .and_then(|a| a.downcast_ref::<SelectionExec>())
        {
            sel.base().meta.child_ref(0).ok_or_else(|| {
                tidb_base::errors::new("SelectionExec under UnionScan missing child")
            })?
        } else {
            child
        };

        let any = reader
            .as_any()
            .ok_or_else(|| tidb_base::errors::new("unexpected union scan child executor"))?;
        let trace_span = _ctx.trace_span.as_ref();
        let iter = if let Some(tr) = any.downcast_ref::<TableReaderExecutor>() {
            let kv_ranges = tr
                .kv_ranges
                .iter()
                .flat_map(|part| part.iter().cloned())
                .collect();
            let reader = {
                let _r = tidb_execdetails::tracing::util::start_region(
                    trace_span,
                    "buildMemTableReader",
                );
                build_mem_table_reader(self, kv_ranges)
            };
            let _r = tidb_execdetails::tracing::util::start_region(
                trace_span,
                "memTableReader.getMemRows",
            );
            reader.get_mem_rows_iter(eval_ctx.as_ref())?
        } else if let Some(ir) = any.downcast_ref::<IndexReaderExecutor>() {
            let reader = {
                let _r = tidb_execdetails::tracing::util::start_region(
                    trace_span,
                    "buildMemIndexReader",
                );
                build_mem_index_reader(self, ir)
            };
            let _r = tidb_execdetails::tracing::util::start_region(
                trace_span,
                "memIndexReader.getMemRows",
            );
            reader.get_mem_rows_iter(eval_ctx.as_ref())?
        } else if let Some(il) = any.downcast_ref::<IndexLookUpExecutor>() {
            let reader = {
                let _r = tidb_execdetails::tracing::util::start_region(
                    trace_span,
                    "buildMemIndexLookUpReader",
                );
                build_mem_index_look_up_reader(self, il)
            };
            reader.get_mem_rows_iter(eval_ctx.as_ref())?
        } else if any.downcast_ref::<IndexMergeReaderExecutor>().is_some() {
            // Reachable via cached table + use_index_merge (`UnionScan -> IndexMerge`), where Go
            // calls `buildMemIndexMergeReader(...).getMemRowsIter`, but Go's
            // `buildUnionScanFromReader` skips `handleCachedTable` for IndexMerge
            // (`builder.go:1517`), so it only reads txn-dirty / temp-table data (always empty on
            // the read-only node). Returning early yields identical rows; reopen for write path.
            return Ok(());
        } else {
            return Err(tidb_base::errors::new(
                "unexpected union scan child executor",
            ));
        };
        self.added_rows_iter = Some(iter);
        Ok(())
    }

    /// Next implements the Executor Next interface (`union_scan.go:139`).
    // go: UnionScanExec.Next L2 (zero-copy passthrough on cache miss since txn MemBuffer is empty on read-only server)
    pub async fn next_impl(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if self.cache_table.is_none() {
            // Safe to pass child chunks straight through: `conditions_with_vir_col` is always
            // empty (`PredicatePushDown` keeps virtual-column predicates in the parent Selection)
            // and the underlying readers already fill virtual columns.
            return exec::next(ctx, self.base.base.meta.children(0).as_mut(), req).await;
        }

        let max_chunk_size = self.max_chunk_size().max(1) as usize;
        req.grow_and_reset(max_chunk_size);
        let eval_ctx = self.expr_ctx.get_eval_ctx();
        let batch_size = req.capacity();

        // Fast path for cached-table reads without virtual columns or post-virtual predicates:
        // decode directly into `req` in a tight batch without per-row `Vec<Datum>` / `MutRow`
        // round-trips or redundant `TypeContext` `Arc` clones.
        if self.virtual_column_index.is_empty()
            && self.conditions_with_vir_col.is_empty()
            && self.cursor4_add_rows.is_none()
            && req.num_cols() > 0
            && let Some(ref mut iter) = self.added_rows_iter
            && iter.next_batch(eval_ctx.as_ref(), req, batch_size)?
        {
            return Ok(());
        }

        let ret_types: Vec<FieldType> = exec::ret_types(self)
            .iter()
            .map(|ft| (**ft).clone())
            .collect();
        let mut mutable_row = mut_row_from_types(&ret_types);
        let eval_state = EvalState::new();
        let schema = self.schema();
        let vir_tc = (!self.conditions_with_vir_col.is_empty()).then(|| eval_ctx.type_ctx_ref());

        while req.num_rows() < batch_size {
            let Some(row) = self.get_one_row(ctx, eval_ctx.as_ref()).await? else {
                return Ok(());
            };
            mutable_row.set_datums(&row);

            for &idx in &self.virtual_column_index {
                let col_expr = &schema.columns[idx];
                let datum = col_expr.eval_virtual_column(
                    eval_ctx.as_ref(),
                    &eval_state,
                    mutable_row.to_row(),
                )?;
                let (mut cast_datum, err) = cast_value_with_stmt_ctx(
                    &self.stmt_ctx,
                    self.sql_mode,
                    self.connection_id,
                    datum,
                    &self.columns[idx],
                    false,
                    true,
                );
                err?;
                let flag = self.columns[idx].field_type.get_flag();
                if (mysql::has_not_null_flag(flag) || mysql::has_prevent_null_insert_flag(flag))
                    && cast_datum.is_null()
                {
                    cast_datum = get_zero_value(&self.columns[idx]);
                }
                mutable_row.set_datum(idx, &cast_datum);
            }

            if let Some(ref tc) = vir_tc {
                let (matched, _) = eval_bool_with_type_ctx(
                    eval_ctx.as_ref(),
                    &eval_state,
                    tc,
                    &self.conditions_with_vir_col,
                    mutable_row.to_row(),
                )?;
                if !matched {
                    continue;
                }
            }
            req.append_row(mutable_row.to_row());
        }
        Ok(())
    }

    /// Close implements the Executor Close interface (`union_scan.go:190`).
    // go: UnionScanExec.Close L1
    pub async fn close_impl(&mut self) -> Result<(), Error> {
        self.cursor4_add_rows = None;
        if let Some(ref mut iter) = self.added_rows_iter {
            iter.close();
        }
        self.added_rows_iter = None;
        if self.base.base.meta.children_len() > 0 {
            return exec::close(self.base.base.meta.children(0).as_mut()).await;
        }
        Ok(())
    }

    // go: UnionScanExec.getOneRow L2 (on cache hit snapshot row is always None)
    async fn get_one_row(
        &mut self,
        ctx: &ExecCtx,
        eval_ctx: &dyn tidb_expression::EvalContext,
    ) -> Result<Option<Vec<Datum>>, Error> {
        let snapshot_row = self.get_snapshot_row(ctx).await?;
        let added_row = self.get_added_row(eval_ctx)?;
        match (snapshot_row, added_row) {
            (None, None) => Ok(None),
            (Some(s), None) => Ok(Some(s)),
            (None, Some(a)) => Ok(Some(a)),
            (Some(s), Some(a)) => {
                let cmp = self.compare_exec.compare(&self.stmt_ctx, &s, &a)?;
                if cmp < 0 {
                    self.cursor4_add_rows = Some(a);
                    Ok(Some(s))
                } else {
                    Ok(Some(a))
                }
            }
        }
    }

    // go: UnionScanExec.getSnapshotRow L2 (returns None when reading from cache_table)
    async fn get_snapshot_row(&mut self, _ctx: &ExecCtx) -> Result<Option<Vec<Datum>>, Error> {
        if self.cache_table.is_some() {
            return Ok(None);
        }
        Ok(None)
    }

    // go: UnionScanExec.getAddedRow L1
    fn get_added_row(
        &mut self,
        eval_ctx: &dyn tidb_expression::EvalContext,
    ) -> Result<Option<Vec<Datum>>, Error> {
        if let Some(row) = self.cursor4_add_rows.take() {
            return Ok(Some(row));
        }
        let Some(ref mut iter) = self.added_rows_iter else {
            return Ok(None);
        };
        iter.next(eval_ctx)
    }
}

#[async_trait::async_trait]
impl Executor for UnionScanExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.UnionScanExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
    // glue: Go interface method Executor.Open
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.open_impl(ctx).await
    }
    // glue: Go interface method Executor.Next
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        self.next_impl(ctx, req).await
    }
    // glue: Go interface method Executor.Close
    async fn close(&mut self) -> Result<(), Error> {
        self.close_impl().await
    }
}

/// Sort comparator embedded in `UnionScanExec` (`union_scan.go:294`).
#[derive(Clone, Default)]
pub struct CompareExec {
    pub collators: Vec<&'static dyn Collator>,
    /// Column offsets of the index/order-by columns used by the child executor.
    pub used_index: Vec<usize>,
    pub desc: bool,
    pub need_extra_sorting: bool,
    pub handle_cols: Option<HandleCols>,
}

impl CompareExec {
    // go: compareExec.compare L1
    pub fn compare(
        &self,
        sctx: &StatementContext,
        a: &[Datum],
        b: &[Datum],
    ) -> Result<isize, Error> {
        let tc = sctx.type_ctx();
        for &col_off in &self.used_index {
            let (cmp, err) = a[col_off].compare(&tc, &b[col_off], self.collators[col_off]);
            err?;
            if cmp == 0 {
                continue;
            }
            if self.desc {
                return Ok(-cmp);
            }
            return Ok(cmp);
        }
        if let Some(ref hc) = self.handle_cols {
            let cmp = hc.compare(a, b, &self.collators, &tc)?;
            if self.desc {
                return Ok(-cmp);
            }
            return Ok(cmp);
        }
        Ok(0)
    }

    /// Compares two rows directly inside a [`Chunk`] by `used_index` and `handle_cols`
    /// (`#658` Item 3, `rs-native-opt`), avoiding full-row `Vec<Datum>` materialization.
    ///
    /// Matches [`Self::compare`] and `HandleCols::compare` semantics bit-for-bit, including
    /// NULL ordering, collations (`CommonHandleCols` `ctors[i]`, `IntHandleCols`
    /// `DefaultStmtNoWarningContext` & `ctors[col_idx]`), and `self.desc` sign flip.
    // glue: direct Chunk::Row comparator for SortedChunkRowsIter (#658 Item 3, rs-native-opt)
    pub fn compare_rows(
        &self,
        sctx: &StatementContext,
        ret_types: &[Arc<FieldType>],
        a: Row<'_>,
        b: Row<'_>,
    ) -> Result<isize, Error> {
        let tc = sctx.type_ctx();
        for &col_off in &self.used_index {
            let cmp = compare_row_col(
                a,
                b,
                col_off,
                &ret_types[col_off],
                &tc,
                self.collators[col_off],
            )?;
            if cmp != 0 {
                return Ok(if self.desc { -cmp } else { cmp });
            }
        }
        if let Some(ref hc) = self.handle_cols {
            let cmp = match hc {
                HandleCols::Int(ih) => {
                    let col_idx = ih.get_col(0).expect("IntHandleCols column").index as usize;
                    compare_row_col(
                        a,
                        b,
                        col_idx,
                        &ret_types[col_idx],
                        &DefaultStmtNoWarningContext,
                        self.collators[col_idx],
                    )?
                }
                HandleCols::Common(ch) => {
                    let mut res = 0isize;
                    for (i, col) in ch.get_columns().iter().enumerate() {
                        let col_idx = col.index as usize;
                        // Match `CommonHandleCols::compare` (`ctors[i]`, upstream-pitfall #226).
                        let c = compare_row_col(
                            a,
                            b,
                            col_idx,
                            &ret_types[col_idx],
                            &tc,
                            self.collators[i],
                        )?;
                        if c != 0 {
                            res = c;
                            break;
                        }
                    }
                    res
                }
            };
            if cmp != 0 {
                return Ok(if self.desc { -cmp } else { cmp });
            }
        }
        Ok(0)
    }
}

// glue: compares one column between two Row views for UnionScan merge-sort
#[inline]
fn compare_row_col(
    a: Row<'_>,
    b: Row<'_>,
    col_off: usize,
    ft: &FieldType,
    tc: &TypeContext,
    collator: &'static dyn Collator,
) -> Result<isize, Error> {
    let a_null = a.is_null(col_off);
    let b_null = b.is_null(col_off);
    if a_null || b_null {
        return Ok(match (a_null, b_null) {
            (true, true) => 0,
            (true, false) => -1,
            (false, true) => 1,
            (false, false) => unreachable!(),
        });
    }
    match ft.get_type() {
        mysql::TypeLonglong
        | mysql::TypeLong
        | mysql::TypeInt24
        | mysql::TypeShort
        | mysql::TypeTiny => {
            if mysql::has_unsigned_flag(ft.get_flag()) {
                Ok(match a.get_uint64(col_off).cmp(&b.get_uint64(col_off)) {
                    std::cmp::Ordering::Less => -1,
                    std::cmp::Ordering::Equal => 0,
                    std::cmp::Ordering::Greater => 1,
                })
            } else {
                Ok(match a.get_int64(col_off).cmp(&b.get_int64(col_off)) {
                    std::cmp::Ordering::Less => -1,
                    std::cmp::Ordering::Equal => 0,
                    std::cmp::Ordering::Greater => 1,
                })
            }
        }
        _ => {
            let da = a.get_datum(col_off, ft);
            let db = b.get_datum(col_off, ft);
            let (cmp, err) = da.compare(tc, &db, collator);
            err?;
            Ok(cmp)
        }
    }
}

#[cfg(test)]
mod tests;
