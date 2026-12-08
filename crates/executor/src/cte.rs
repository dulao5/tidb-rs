//! go-file: pkg/executor/cte.go
//!
//! `CTEExec` (`D09.5`): executes materialized non-recursive and recursive CTEs.
//!
//! Concurrency & cancellation mapping (M-LOCK, N3):
//! - Multiple `CTEExec` consumers referencing the same CTE share one
//!   `Arc<tokio::sync::Mutex<CteProducer>>`, replacing Go's `e.producer.resTbl.Lock()` so the
//!   producer lock can be held safely across `.await` points and is released immediately if a
//!   consumer future is cancelled mid-iteration.
//! - `iter_in_tbl`, `res_tbl`, and `iter_out_tbl` use RAII [`StorageGuard`] / [`CteStorageLease`]
//!   drop guards: dropping `CTEExec` mid-iteration without calling `close()` automatically
//!   releases and closes every `RowContainer` and its trackers.
//! - Recursion-depth (`ErrCTEMaxRecursionDepth` 3636) and memory-quota errors are normal TiDB
//!   runtime errors (never `blocked-by:*`), so they are returned directly to the client with no
//!   post-`open()` fallback.

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::dbterror::exeerrors::ErrCTEMaxRecursionDepth;
use tidb_base::gofmt::Arg;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::RowPtr;
use tidb_chunk::row::Row;
use tidb_codec::codec;
use tidb_expression::CorrelatedColumn;
use tidb_expression::expression::EvalState;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::{LabelForCTEStorage, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_types::context::Context as TypeContext;
use tokio::sync::Mutex as AsyncMutex;

use crate::cteutil::{CteStorageLease, StorageGuard, StorageRC, new_storage_row_container};
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};
use crate::join::hash_table_v1::{
    BaseHashTable, ConcurrentMapHashTable, HashContext, new_concurrent_map_hash_table,
};

/// `CTEExec` implements materialized non-recursive and recursive CTE execution.
pub struct CTEExec {
    pub(crate) base: BaseExecutorV2,
    chk_idx: usize,
    producer: Arc<AsyncMutex<CteProducer>>,
    // limit in recursive CTE.
    cursor: u64,
    meet_first_batch: bool,
}

impl CTEExec {
    // glue: constructor for ExecutorBuilder::build_cte
    pub fn new(base: BaseExecutorV2, producer: Arc<AsyncMutex<CteProducer>>) -> Self {
        Self {
            base,
            chk_idx: 0,
            producer,
            cursor: 0,
            meet_first_batch: false,
        }
    }

    // go: CTEExec.reset L1
    fn reset(&mut self) {
        self.chk_idx = 0;
        self.cursor = 0;
        self.meet_first_batch = false;
    }
}

// go: setFirstErr L1
fn set_first_err(mut first_err: Option<Error>, new_err: Option<Error>, msg: &str) -> Option<Error> {
    if let Some(err) = new_err {
        tidb_base::log_error!("cte got error", "err" => &err, "extra msg" => msg);
        if first_err.is_none() {
            first_err = Some(err);
        }
    }
    first_err
}

#[async_trait]
impl Executor for CTEExec {
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // go: CTEExec.Open L1 [M-LOCK]
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.reset();
        self.base.open(ctx).await?;

        let mut p = self.producer.lock().await;
        if p.check_and_update_cor_col_hash_code(&ctx.eval_state) {
            p.reset()?;
        }
        if let Some(err) = &p.open_err {
            return Err(err.clone());
        }
        if !p.has_cte_result() && !p.executor_opened {
            p.open_producer_executor(
                ctx,
                self.base.meta.id(),
                self.base.meta.ret_field_types(),
                self.base.alloc.max_chunk_size().max(1) as usize,
            )
            .await?;
        }
        Ok(())
    }

    // go: CTEExec.Next L1 [M-LOCK]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let mut p = self.producer.lock().await;
        if !p.has_cte_result() {
            // in case that another CTEExec call close without generate CTE result.
            if !p.executor_opened {
                p.open_producer_executor(
                    ctx,
                    self.base.meta.id(),
                    self.base.meta.ret_field_types(),
                    self.base.alloc.max_chunk_size().max(1) as usize,
                )
                .await?;
            }
            p.gen_cte_result(ctx).await?;
        }
        p.get_chunk(
            &mut self.chk_idx,
            &mut self.cursor,
            &mut self.meet_first_batch,
            req,
        )
    }

    // go: CTEExec.Close L1 [M-LOCK]
    async fn close(&mut self) -> Result<(), Error> {
        let mut first_err: Option<Error> = None;
        {
            let mut p = self.producer.lock().await;
            if p.executor_opened {
                // closeProducerExecutor() only closes seedExec and recursiveExec, not resTbl.
                let err = p.close_producer_executor().await;
                first_err = set_first_err(first_err, err.err(), "close cte producer error");
                if !p.has_cte_result() {
                    // CTE result is not generated, in this case, we reset it.
                    let err = p.reset();
                    first_err = set_first_err(first_err, err.err(), "close cte producer error");
                }
            }
        }
        let err = self.base.close().await;
        first_err = set_first_err(first_err, err.err(), "close cte children error");
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// Shared producer state for all `CTEExec` instances referencing the same materialized CTE.
///
/// Field declaration order is significant for RAII cleanup when dropped mid-iteration:
/// `seed_exec` and `recursive_exec` (which holds `CTETableReaderExec`) drop before
/// `iter_out_tbl` and `lease`, so storage drop guards always run after child executors drop.
pub struct CteProducer {
    // Dropped first: child executors.
    seed_exec: Option<Box<dyn Executor>>,
    recursive_exec: Option<Box<dyn Executor>>,

    // Dropped next: per-open iterOutTbl guard, then shared resTbl/iterInTbl lease.
    iter_out_tbl: Option<StorageGuard>,
    _lease: Arc<CteStorageLease>,
    res_tbl: Arc<StorageRC>,
    iter_in_tbl: Arc<StorageRC>,

    // State & dedup.
    executor_opened: bool,
    open_err: Option<Error>,
    hash_tbl: Option<ConcurrentMapHashTable>,
    is_distinct: bool,
    cur_iter: isize,
    h_ctx: HashContext,
    sel: Vec<usize>,

    // Limit related info.
    has_limit: bool,
    limit_beg: u64,
    limit_end: u64,

    // Session/statement context snapshots (N2: executors do not hold SessionContext).
    type_ctx: TypeContext,
    cte_max_recursion_depth: i64,
    stmt_mem_tracker: Arc<Tracker>,
    stmt_disk_tracker: Arc<Tracker>,
    mem_tracker: Option<Arc<Tracker>>,
    disk_tracker: Option<Arc<Tracker>>,

    // Correlated columns from outer Apply scopes.
    cor_cols: Vec<Arc<CorrelatedColumn>>,
    cor_col_hash_codes: Vec<Vec<u8>>,
}

/// Parameters for constructing a [`CteProducer`].
pub struct CteProducerInit {
    pub seed_exec: Option<Box<dyn Executor>>,
    pub recursive_exec: Option<Box<dyn Executor>>,
    pub lease: Arc<CteStorageLease>,
    pub is_distinct: bool,
    pub sel: Vec<usize>,
    pub has_limit: bool,
    pub limit_beg: u64,
    pub limit_end: u64,
    pub type_ctx: TypeContext,
    pub cte_max_recursion_depth: i64,
    pub stmt_mem_tracker: Arc<Tracker>,
    pub stmt_disk_tracker: Arc<Tracker>,
    pub cor_cols: Vec<Arc<CorrelatedColumn>>,
    pub cor_col_hash_codes: Vec<Vec<u8>>,
}

impl CteProducer {
    // glue: constructor for ExecutorBuilder::build_cte
    pub fn new(init: CteProducerInit) -> Self {
        let res_tbl = Arc::clone(init.lease.res_tbl());
        let iter_in_tbl = Arc::clone(init.lease.iter_in_tbl());
        Self {
            seed_exec: init.seed_exec,
            recursive_exec: init.recursive_exec,
            iter_out_tbl: None,
            _lease: init.lease,
            res_tbl,
            iter_in_tbl,
            executor_opened: false,
            open_err: None,
            hash_tbl: None,
            is_distinct: init.is_distinct,
            cur_iter: 0,
            h_ctx: HashContext::default(),
            sel: init.sel,
            has_limit: init.has_limit,
            limit_beg: init.limit_beg,
            limit_end: init.limit_end,
            type_ctx: init.type_ctx,
            cte_max_recursion_depth: init.cte_max_recursion_depth,
            stmt_mem_tracker: init.stmt_mem_tracker,
            stmt_disk_tracker: init.stmt_disk_tracker,
            mem_tracker: None,
            disk_tracker: None,
            cor_cols: init.cor_cols,
            cor_col_hash_codes: init.cor_col_hash_codes,
        }
    }

    // go: cteProducer.openProducerExecutor L1 [M-CTX]
    async fn open_producer_executor(
        &mut self,
        ctx: &ExecCtx,
        cte_exec_id: isize,
        ret_field_types: &[Arc<FieldType>],
        max_chunk_size: usize,
    ) -> Result<(), Error> {
        // Mark opened before awaiting so a mid-open cancellation still triggers cleanup on Close().
        self.executor_opened = true;
        let res = self
            .open_producer_executor_inner(ctx, cte_exec_id, ret_field_types, max_chunk_size)
            .await;
        self.open_err = res.as_ref().err().cloned();
        res
    }

    // go-part: cteProducer.openProducerExecutor
    async fn open_producer_executor_inner(
        &mut self,
        ctx: &ExecCtx,
        cte_exec_id: isize,
        ret_field_types: &[Arc<FieldType>],
        max_chunk_size: usize,
    ) -> Result<(), Error> {
        let Some(seed_exec) = self.seed_exec.as_deref_mut() else {
            return Err(Error::plain("seedExec for CTEExec is nil"));
        };
        exec::open(ctx, seed_exec).await?;

        self.reset_tracker();
        let mem_tracker = new_tracker(cte_exec_id, -1);
        let disk_tracker = new_tracker(cte_exec_id, -1);
        mem_tracker.attach_to(&self.stmt_mem_tracker)?;
        disk_tracker.attach_to(&self.stmt_disk_tracker)?;
        self.mem_tracker = Some(Arc::clone(&mem_tracker));
        self.disk_tracker = Some(disk_tracker);

        if let Some(recursive_exec) = self.recursive_exec.as_deref_mut() {
            exec::open(ctx, recursive_exec).await?;
            // For non-recursive CTE, the result will be put into resTbl directly.
            // Construct iterOutTbl in Open() instead of buildCTE(), guarded by StorageGuard.
            let recursive_types: Vec<FieldType> = recursive_exec
                .ret_field_types()
                .iter()
                .map(|ft| (**ft).clone())
                .collect();
            let out_storage = new_storage_row_container(recursive_types, max_chunk_size);
            self.iter_out_tbl = Some(StorageGuard::open(out_storage)?);
        }

        if self.is_distinct {
            let alloc = TrackedAlloc::new(mem_tracker);
            self.hash_tbl = Some(new_concurrent_map_hash_table(&alloc));
            let all_types: Vec<FieldType> =
                ret_field_types.iter().map(|ft| (**ft).clone()).collect();
            let key_col_idx: Vec<usize> = (0..all_types.len()).collect();
            self.h_ctx = HashContext {
                all_types,
                key_col_idx,
                ..HashContext::default()
            };
        }
        Ok(())
    }

    // go: cteProducer.closeProducerExecutor L1
    async fn close_producer_executor(&mut self) -> Result<(), Error> {
        let mut first_err: Option<Error> = None;
        if let Some(seed_exec) = self.seed_exec.as_deref_mut() {
            let err = exec::close(seed_exec).await;
            first_err = set_first_err(first_err, err.err(), "close seedExec err");
        }
        if let Some(recursive_exec) = self.recursive_exec.as_deref_mut() {
            let err = exec::close(recursive_exec).await;
            first_err = set_first_err(first_err, err.err(), "close recursiveExec err");

            // `iterInTbl` and `resTbl` are shared by multiple operators,
            // so they are closed when the SQL finishes (or on CteStorageLease drop).
            if let Some(mut guard) = self.iter_out_tbl.take() {
                let err = guard.close();
                first_err = set_first_err(first_err, err.err(), "deref iterOutTbl err");
            }
        }
        // Reset to None instead of detaching, because ExplainExec still reads mem usage.
        self.mem_tracker = None;
        self.disk_tracker = None;
        self.executor_opened = false;
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // go: cteProducer.getChunk L1
    fn get_chunk(
        &self,
        chk_idx: &mut usize,
        cursor: &mut u64,
        meet_first_batch: &mut bool,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        req.reset();
        if self.has_limit {
            return self.next_chunk_limit(chk_idx, cursor, meet_first_batch, req);
        }
        if *chk_idx < self.res_tbl.num_chunks() {
            let mut copied = self.res_tbl.get_chunk_copy_sel(*chk_idx)?;
            // Copy chunk so upper operators will not mutate chunks in resTbl,
            // and materialize selection because Projection does not swap chunks with sel != None.
            req.swap_columns(&mut copied);
            *chk_idx += 1;
        }
        Ok(())
    }

    // go: cteProducer.nextChunkLimit L1
    fn next_chunk_limit(
        &self,
        chk_idx: &mut usize,
        cursor: &mut u64,
        meet_first_batch: &mut bool,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        if !*meet_first_batch {
            while *chk_idx < self.res_tbl.num_chunks() {
                let tmp_chk = self.res_tbl.get_chunk_copy_sel(*chk_idx)?;
                *chk_idx += 1;
                let num_rows = tmp_chk.num_rows() as u64;
                let new_cursor = *cursor + num_rows;
                if new_cursor >= self.limit_beg {
                    *meet_first_batch = true;
                    let beg_in_chk = self.limit_beg - *cursor;
                    let end_in_chk = if new_cursor > self.limit_end {
                        self.limit_end - *cursor
                    } else {
                        num_rows
                    };
                    *cursor += end_in_chk;
                    if beg_in_chk == end_in_chk {
                        break;
                    }
                    req.append(&tmp_chk, beg_in_chk as usize, end_in_chk as usize);
                    return Ok(());
                }
                *cursor += num_rows;
            }
        }
        if *chk_idx < self.res_tbl.num_chunks() && *cursor < self.limit_end {
            let mut copied = self.res_tbl.get_chunk_copy_sel(*chk_idx)?;
            *chk_idx += 1;
            let mut num_rows = copied.num_rows() as u64;
            if *cursor + num_rows > self.limit_end {
                num_rows = self.limit_end - *cursor;
                req.append(&copied, 0, num_rows as usize);
            } else {
                req.swap_columns(&mut copied);
            }
            *cursor += num_rows;
        }
        Ok(())
    }

    // go: cteProducer.hasCTEResult L1
    fn has_cte_result(&self) -> bool {
        self.res_tbl.done()
    }

    // go: cteProducer.genCTEResult L1 [M-PANIC]
    async fn gen_cte_result(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if let Some(err) = self.res_tbl.error() {
            return Err(err);
        }
        setup_cte_storage_tracker(
            &self.res_tbl,
            self.mem_tracker.as_ref(),
            self.disk_tracker.as_ref(),
        )?;
        setup_cte_storage_tracker(
            &self.iter_in_tbl,
            self.mem_tracker.as_ref(),
            self.disk_tracker.as_ref(),
        )?;
        if let Some(iter_out) = &self.iter_out_tbl {
            setup_cte_storage_tracker(
                iter_out.storage(),
                self.mem_tracker.as_ref(),
                self.disk_tracker.as_ref(),
            )?;
        }

        if let Err(err) = self.compute_seed_part(ctx).await {
            self.res_tbl.set_error(err.clone());
            return Err(err);
        }
        if let Err(err) = self.compute_recursive_part(ctx).await {
            self.res_tbl.set_error(err.clone());
            return Err(err);
        }
        self.res_tbl.set_done();
        Ok(())
    }

    // go: cteProducer.computeSeedPart L1 [M-PANIC]
    async fn compute_seed_part(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.cur_iter = 0;
        self.iter_in_tbl.set_iter(self.cur_iter);
        let mut chks: Vec<Chunk> = Vec::with_capacity(10);
        loop {
            if self.limit_done(&self.iter_in_tbl) {
                break;
            }
            let mut chk = {
                let seed_exec = self
                    .seed_exec
                    .as_deref_mut()
                    .ok_or_else(|| Error::plain("seedExec for CTEExec is nil"))?;
                let mut chk = exec::try_new_cache_chunk(seed_exec);
                exec::next(ctx, seed_exec, &mut chk).await?;
                chk
            };
            if chk.num_rows() == 0 {
                break;
            }
            if self.is_distinct {
                let iter_in_tbl = Arc::clone(&self.iter_in_tbl);
                let mut hash_tbl = self
                    .hash_tbl
                    .take()
                    .expect("is_distinct CTEProducer must have hash_tbl");
                let dedup_res = self.deduplicate(&mut chk, &iter_in_tbl, &mut hash_tbl);
                self.hash_tbl = Some(hash_tbl);
                dedup_res?;
            }
            if chk.num_rows() > 0 {
                let chk_for_res = chk.copy_construct_sel();
                self.iter_in_tbl.add(chk)?;
                chks.push(chk_for_res);
            }
        }
        // Initial resTbl is empty, so no need to deduplicate chk using resTbl.
        for chk in chks {
            self.res_tbl.add(chk)?;
        }
        self.cur_iter += 1;
        self.iter_in_tbl.set_iter(self.cur_iter);
        Ok(())
    }

    // go: cteProducer.computeRecursivePart L1 [M-PANIC]
    async fn compute_recursive_part(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.recursive_exec.is_none() || self.iter_in_tbl.num_chunks() == 0 {
            return Ok(());
        }

        // Exact Go v8.5.8 order: check recursion depth BEFORE limitDone(resTbl).
        if (self.cur_iter as i64) > self.cte_max_recursion_depth {
            return Err(
                ErrCTEMaxRecursionDepth.gen_with_stack_by_args(vec![Arg::from(self.cur_iter)])
            );
        }

        if self.limit_done(&self.res_tbl) {
            return Ok(());
        }

        let mut iter_num: u64 = 0;
        loop {
            let chk = {
                let rec_exec = self
                    .recursive_exec
                    .as_deref_mut()
                    .expect("recursive_exec checked above");
                let mut chk = exec::try_new_cache_chunk(rec_exec);
                exec::next(ctx, rec_exec, &mut chk).await?;
                chk
            };
            if chk.num_rows() == 0 {
                if iter_num.is_multiple_of(1000) {
                    self.log_tbls(iter_num);
                }
                iter_num += 1;

                self.setup_tbls_for_new_iteration()?;
                // Exact Go v8.5.8 order: limitDone -> empty iterInTbl -> curIter++ & depth check -> Close/Open.
                if self.limit_done(&self.res_tbl) {
                    break;
                }
                if self.iter_in_tbl.num_chunks() == 0 {
                    break;
                }
                self.cur_iter += 1;
                self.iter_in_tbl.set_iter(self.cur_iter);
                if (self.cur_iter as i64) > self.cte_max_recursion_depth {
                    return Err(ErrCTEMaxRecursionDepth
                        .gen_with_stack_by_args(vec![Arg::from(self.cur_iter)]));
                }
                // Make sure iterInTbl is setup before Close/Open,
                // because some executors read iterInTbl in Open() (like IndexLookupJoin).
                let rec_exec = self
                    .recursive_exec
                    .as_deref_mut()
                    .expect("recursive_exec checked above");
                exec::close(rec_exec).await?;
                exec::open(ctx, rec_exec).await?;
            } else {
                let iter_out = self
                    .iter_out_tbl
                    .as_ref()
                    .ok_or_else(|| Error::plain("iterOutTbl for recursive CTE is nil"))?;
                iter_out.storage().add(chk)?;
            }
        }
        Ok(())
    }

    // go: cteProducer.setupTblsForNewIteration L1
    fn setup_tbls_for_new_iteration(&mut self) -> Result<(), Error> {
        let iter_out_storage = Arc::clone(
            self.iter_out_tbl
                .as_ref()
                .ok_or_else(|| Error::plain("iterOutTbl for recursive CTE is nil"))?
                .storage(),
        );
        let num = iter_out_storage.num_chunks();
        let mut chks: Vec<Chunk> = Vec::with_capacity(if self.is_distinct { num } else { 0 });

        // Setup resTbl's data.
        for i in 0..num {
            let mut chk = iter_out_storage.get_chunk_copy(i)?;
            if self.is_distinct {
                let res_tbl = Arc::clone(&self.res_tbl);
                let mut hash_tbl = self
                    .hash_tbl
                    .take()
                    .expect("is_distinct CTEProducer must have hash_tbl");
                let dedup_res = self.deduplicate(&mut chk, &res_tbl, &mut hash_tbl);
                self.hash_tbl = Some(hash_tbl);
                dedup_res?;
                if chk.num_rows() > 0 {
                    let chk_for_iter_in = chk.copy_construct_sel();
                    self.res_tbl.add(chk)?;
                    chks.push(chk_for_iter_in);
                }
            } else {
                self.res_tbl.add(chk)?;
            }
        }

        // Setup new iteration data in iterInTbl.
        self.iter_in_tbl.reopen()?;
        setup_cte_storage_tracker(
            &self.iter_in_tbl,
            self.mem_tracker.as_ref(),
            self.disk_tracker.as_ref(),
        )?;

        if self.is_distinct {
            // Already deduplicated by resTbl, adding directly is ok.
            for chk in chks {
                self.iter_in_tbl.add(chk)?;
            }
        } else {
            self.iter_in_tbl.swap_data(&iter_out_storage)?;
        }

        // Clear data in iterOutTbl.
        iter_out_storage.reopen()?;
        setup_cte_storage_tracker(
            &iter_out_storage,
            self.mem_tracker.as_ref(),
            self.disk_tracker.as_ref(),
        )?;
        Ok(())
    }

    // go: cteProducer.reset L1
    fn reset(&mut self) -> Result<(), Error> {
        self.cur_iter = 0;
        self.hash_tbl = None;
        self.executor_opened = false;
        self.open_err = None;

        // Normally we need to setup tracker after calling Reopen(),
        // but reopening resTbl means genCTEResult() will run again and attach trackers.
        self.res_tbl.reopen()?;
        self.iter_in_tbl.reopen()
    }

    // go: cteProducer.resetTracker L1
    fn reset_tracker(&mut self) {
        if let Some(t) = self.mem_tracker.take() {
            let _ = t.reset();
        }
        if let Some(t) = self.disk_tracker.take() {
            let _ = t.reset();
        }
    }

    // go: cteProducer.limitDone L1
    fn limit_done(&self, tbl: &StorageRC) -> bool {
        self.has_limit && (tbl.num_rows() as u64) >= self.limit_end
    }

    // go: cteProducer.computeChunkHash L1
    fn compute_chunk_hash(&mut self, chk: &Chunk) -> Result<Vec<usize>, Error> {
        let num_rows = chk.num_rows();
        let hash_len = if chk.sel().is_some() {
            chk.capacity().max(num_rows)
        } else {
            num_rows
        };
        self.h_ctx.init_hash(hash_len);
        for h in &mut self.h_ctx.hash_vals[hash_len..] {
            h.reset();
        }
        let (sel_ori, hash_bit_map) = if let Some(sel) = chk.sel() {
            let mut bitmap = vec![false; chk.capacity()];
            for &val in sel {
                bitmap[val] = true;
            }
            (sel.to_vec(), Some(bitmap))
        } else {
            if self.sel.len() < num_rows {
                let start = self.sel.len();
                self.sel.extend(start..num_rows);
            }
            (self.sel[..num_rows].to_vec(), None)
        };

        for i in 0..chk.num_cols() {
            codec::hash_chunk_selected(
                &self.type_ctx,
                &mut self.h_ctx.hash_vals,
                chk,
                &self.h_ctx.all_types[i],
                i,
                &mut self.h_ctx.buf,
                &mut self.h_ctx.has_null,
                hash_bit_map.as_deref(),
                false,
            )?;
        }
        Ok(sel_ori)
    }

    // go: cteProducer.deduplicate L1
    fn deduplicate(
        &mut self,
        chk: &mut Chunk,
        storage: &StorageRC,
        hash_tbl: &mut ConcurrentMapHashTable,
    ) -> Result<(), Error> {
        let num_rows = chk.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        // 1. Compute hash values for chunk.
        let alloc = self
            .mem_tracker
            .as_ref()
            .map(|t| TrackedAlloc::new(Arc::clone(t)))
            .unwrap_or_else(|| TrackedAlloc::new(new_tracker(LabelForCTEStorage, -1)));
        let mut chk_hash_tbl = new_concurrent_map_hash_table(&alloc);
        let sel_ori = self.compute_chunk_hash(chk)?;

        // 2. Filter rows duplicated within input chunk.
        let mut sel_chk = Vec::with_capacity(num_rows);
        for (i, &phys_idx) in sel_ori.iter().enumerate() {
            let key = self.h_ctx.hash_vals[phys_idx].sum64();
            let row = chk.get_row(i);
            let has_dup = self.check_has_dup(key, row, Some(chk), storage, &chk_hash_tbl)?;
            if has_dup {
                continue;
            }
            sel_chk.push(phys_idx);
            let row_ptr = RowPtr {
                chk_idx: 0,
                row_idx: i as u32,
            };
            chk_hash_tbl.put(key, row_ptr);
        }
        chk.set_sel(Some(sel_chk.clone()));
        let chk_idx = storage.num_chunks();

        // 3. Filter rows duplicated in RowContainer storage.
        let mut sel_storage = Vec::with_capacity(sel_chk.len());
        for (i, &phys_idx) in sel_chk.iter().enumerate() {
            let key = self.h_ctx.hash_vals[phys_idx].sum64();
            let row = chk.get_row(i);
            let has_dup = self.check_has_dup(key, row, None, storage, hash_tbl)?;
            if has_dup {
                continue;
            }
            let row_idx = sel_storage.len();
            sel_storage.push(phys_idx);
            let row_ptr = RowPtr {
                chk_idx: chk_idx as u32,
                row_idx: row_idx as u32,
            };
            hash_tbl.put(key, row_ptr);
        }

        chk.set_sel(Some(sel_storage));
        Ok(())
    }

    // go: cteProducer.checkHasDup L1
    fn check_has_dup(
        &self,
        probe_key: u64,
        row: Row<'_>,
        cur_chk: Option<&Chunk>,
        storage: &StorageRC,
        hash_tbl: &ConcurrentMapHashTable,
    ) -> Result<bool, Error> {
        let mut entry = hash_tbl.get(probe_key);
        while !entry.is_nil() {
            let e = hash_tbl.entry(entry);
            let ptr = e.ptr;
            let is_equal = if let Some(chk) = cur_chk {
                let matched_row = chk.get_row(ptr.row_idx as usize);
                codec::equal_chunk_row(
                    &self.type_ctx,
                    row,
                    &self.h_ctx.all_types,
                    &self.h_ctx.key_col_idx,
                    matched_row,
                    &self.h_ctx.all_types,
                    &self.h_ctx.key_col_idx,
                )?
            } else {
                storage.with_row(ptr, |matched_row| {
                    codec::equal_chunk_row(
                        &self.type_ctx,
                        row,
                        &self.h_ctx.all_types,
                        &self.h_ctx.key_col_idx,
                        matched_row,
                        &self.h_ctx.all_types,
                        &self.h_ctx.key_col_idx,
                    )
                })?
            };
            if is_equal {
                return Ok(true);
            }
            entry = e.next;
        }
        Ok(false)
    }

    // go: cteProducer.checkAndUpdateCorColHashCode L1
    fn check_and_update_cor_col_hash_code(&mut self, eval_state: &EvalState) -> bool {
        let mut changed = false;
        for (i, cor_col) in self.cor_cols.iter().enumerate() {
            let new_hash_code = get_cor_col_hash_code(cor_col, eval_state);
            if new_hash_code != self.cor_col_hash_codes[i] {
                changed = true;
                self.cor_col_hash_codes[i] = new_hash_code;
            }
        }
        changed
    }

    // go: cteProducer.logTbls L2 (only DebugLevel is called outside Go failpoints)
    fn log_tbls(&self, iter_num: u64) {
        let (out_mem, out_disk) = self.iter_out_tbl.as_ref().map_or((0, 0), |g| {
            (g.storage().get_mem_bytes(), g.storage().get_disk_bytes())
        });
        tidb_base::log_debug!(
            "cte iteration info",
            "iterInTbl mem usage" => self.iter_in_tbl.get_mem_bytes(),
            "iterInTbl disk usage" => self.iter_in_tbl.get_disk_bytes(),
            "iterOutTbl mem usage" => out_mem,
            "iterOutTbl disk usage" => out_disk,
            "resTbl mem usage" => self.res_tbl.get_mem_bytes(),
            "resTbl disk usage" => self.res_tbl.get_disk_bytes(),
            "resTbl rows" => self.res_tbl.num_rows(),
            "iteration num" => iter_num,
        );
    }
}

// go: getCorColHashCode L1
pub(crate) fn get_cor_col_hash_code(cor_col: &CorrelatedColumn, eval_state: &EvalState) -> Vec<u8> {
    let mut res = Vec::new();
    codec::hash_code(&mut res, eval_state.correlated(cor_col));
    res
}

// go: setupCTEStorageTracker L2 (in-memory RowContainer: no SpillDiskAction until VS-Spill; ruling R64)
fn setup_cte_storage_tracker(
    tbl: &StorageRC,
    parent_mem_tracker: Option<&Arc<Tracker>>,
    parent_disk_tracker: Option<&Arc<Tracker>>,
) -> Result<(), Error> {
    if let Some(mem_tracker) = tbl.get_mem_tracker() {
        mem_tracker.set_label(LabelForCTEStorage)?;
        if let Some(parent) = parent_mem_tracker {
            mem_tracker.attach_to(parent)?;
        }
    }
    if let Some(disk_tracker) = tbl.get_disk_tracker() {
        disk_tracker.set_label(LabelForCTEStorage)?;
        if let Some(parent) = parent_disk_tracker {
            disk_tracker.attach_to(parent)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tidb_base::mysql::TypeLonglong;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::{Column, CorrSlot, CorrelatedColumn, Schema, new_schema};
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;
    use tokio::sync::Notify;

    use super::*;
    use crate::cte_table_reader::CTETableReaderExec;
    use crate::internal::exec::executor::new_base_executor_v2;

    struct TestAcc;
    impl GlobalVarAccessor for TestAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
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

    fn int_schema() -> Schema {
        new_schema(vec![Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        })])
    }

    fn test_base(id: isize, max_chunk_size: isize) -> BaseExecutorV2 {
        let mut vars = SessionVars::new(Box::new(TestAcc));
        vars.max_chunk_size = max_chunk_size as i64;
        vars.init_chunk_size = max_chunk_size as i64;
        let killer = Arc::new(SqlKiller::new());
        new_base_executor_v2(&vars, &killer, Some(int_schema()), id, Vec::new())
    }

    fn test_exec_ctx() -> (ExecCtx, TypeContext) {
        let stmt = Arc::new(new_stmt_ctx());
        let type_ctx = stmt.type_ctx();
        (ExecCtx::new(stmt), type_ctx)
    }

    /// Mock executor yielding predefined batches of `Option<i64>` rows per open cycle.
    struct MockIntExec {
        base: BaseExecutorV2,
        batches_template: Vec<Vec<Option<i64>>>,
        remaining: VecDeque<Vec<Option<i64>>>,
    }

    impl MockIntExec {
        fn new(batches: Vec<Vec<Option<i64>>>, max_chunk_size: isize) -> Self {
            Self {
                base: test_base(10, max_chunk_size),
                batches_template: batches,
                remaining: VecDeque::new(),
            }
        }
    }

    #[async_trait]
    impl Executor for MockIntExec {
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
            self.remaining = self.batches_template.iter().cloned().collect();
            Ok(())
        }
        async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
            req.reset();
            if let Some(batch) = self.remaining.pop_front() {
                for v in batch {
                    match v {
                        Some(i) => req.append_int64(0, i),
                        None => req.append_null(0),
                    }
                }
            }
            Ok(())
        }
    }

    /// Mock recursive step reading from `CTETableReaderExec`, transforming `x -> f(x)`.
    struct MockRecStepExec<F: Fn(i64) -> Option<i64> + Send + Sync> {
        base: BaseExecutorV2,
        reader: CTETableReaderExec,
        step: F,
    }

    impl<F: Fn(i64) -> Option<i64> + Send + Sync> MockRecStepExec<F> {
        fn new(iter_in_tbl: Arc<StorageRC>, max_chunk_size: isize, step: F) -> Self {
            Self {
                base: test_base(20, max_chunk_size),
                reader: CTETableReaderExec::new(test_base(21, max_chunk_size), iter_in_tbl),
                step,
            }
        }
    }

    #[async_trait]
    impl<F: Fn(i64) -> Option<i64> + Send + Sync> Executor for MockRecStepExec<F> {
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
            exec::open(ctx, &mut self.reader).await
        }
        async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
            req.reset();
            let mut in_chk = exec::try_new_cache_chunk(&self.reader);
            loop {
                exec::next(ctx, &mut self.reader, &mut in_chk).await?;
                if in_chk.num_rows() == 0 {
                    return Ok(());
                }
                for i in 0..in_chk.num_rows() {
                    let row = in_chk.get_row(i);
                    if !row.is_null(0)
                        && let Some(next_val) = (self.step)(row.get_int64(0))
                    {
                        req.append_int64(0, next_val);
                    }
                }
                if req.num_rows() > 0 {
                    return Ok(());
                }
            }
        }
        async fn close(&mut self) -> Result<(), Error> {
            exec::close(&mut self.reader).await
        }
    }

    async fn drain_ints(exec: &mut dyn Executor, ctx: &ExecCtx) -> Result<Vec<Option<i64>>, Error> {
        let mut out = Vec::new();
        let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 4);
        loop {
            exec::next(ctx, exec, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                out.push(if row.is_null(0) {
                    None
                } else {
                    Some(row.get_int64(0))
                });
            }
        }
        Ok(out)
    }

    #[tokio::test]
    async fn cte_exec_nonrecursive_shared_consumers_and_distinct_dedup() {
        let tps = vec![new_field_type(TypeLonglong)];
        let lease = CteStorageLease::open(tps, 4).unwrap();
        let seed = MockIntExec::new(
            vec![
                vec![Some(1), Some(2), Some(1), None],
                vec![Some(2), None, Some(3)],
            ],
            4,
        );
        let stmt_mem = new_tracker(LabelForCTEStorage, -1);
        let stmt_disk = new_tracker(LabelForCTEStorage, -1);
        let (ctx, type_ctx) = test_exec_ctx();
        let producer = Arc::new(AsyncMutex::new(CteProducer::new(CteProducerInit {
            seed_exec: Some(Box::new(seed)),
            recursive_exec: None,
            lease: Arc::clone(&lease),
            is_distinct: true,
            sel: (0..4).collect(),
            has_limit: false,
            limit_beg: 0,
            limit_end: 0,
            type_ctx,
            cte_max_recursion_depth: 1000,
            stmt_mem_tracker: stmt_mem,
            stmt_disk_tracker: stmt_disk,
            cor_cols: Vec::new(),
            cor_col_hash_codes: Vec::new(),
        })));
        let mut c1 = CTEExec::new(test_base(1, 4), Arc::clone(&producer));
        let mut c2 = CTEExec::new(test_base(2, 4), Arc::clone(&producer));

        exec::open(&ctx, &mut c1).await.unwrap();
        exec::open(&ctx, &mut c2).await.unwrap();

        let (r1, r2) = tokio::join!(drain_ints(&mut c1, &ctx), drain_ints(&mut c2, &ctx));
        assert_eq!(r1.unwrap(), vec![Some(1), Some(2), None, Some(3)]);
        assert_eq!(r2.unwrap(), vec![Some(1), Some(2), None, Some(3)]);

        exec::close(&mut c1).await.unwrap();
        exec::close(&mut c2).await.unwrap();
        lease.close().unwrap();
        assert!(!lease.res_tbl().is_open());
        assert!(!lease.iter_in_tbl().is_open());
    }

    #[tokio::test]
    async fn cte_exec_recursive_limit_and_exact_go_error_order() {
        async fn run_recursive(
            seed_rows: Vec<Vec<Option<i64>>>,
            is_distinct: bool,
            has_limit: bool,
            limit_beg: u64,
            limit_end: u64,
            max_depth: i64,
            step: impl Fn(i64) -> Option<i64> + Send + Sync + 'static,
        ) -> Result<Vec<Option<i64>>, Error> {
            let lease = CteStorageLease::open(vec![new_field_type(TypeLonglong)], 2).unwrap();
            let rec = MockRecStepExec::new(Arc::clone(lease.iter_in_tbl()), 2, step);
            let (ctx, type_ctx) = test_exec_ctx();
            let producer = Arc::new(AsyncMutex::new(CteProducer::new(CteProducerInit {
                seed_exec: Some(Box::new(MockIntExec::new(seed_rows, 2))),
                recursive_exec: Some(Box::new(rec)),
                lease: Arc::clone(&lease),
                is_distinct,
                sel: if is_distinct { vec![0, 1] } else { Vec::new() },
                has_limit,
                limit_beg,
                limit_end,
                type_ctx,
                cte_max_recursion_depth: max_depth,
                stmt_mem_tracker: new_tracker(LabelForCTEStorage, -1),
                stmt_disk_tracker: new_tracker(LabelForCTEStorage, -1),
                cor_cols: Vec::new(),
                cor_col_hash_codes: Vec::new(),
            })));
            let mut cte = CTEExec::new(test_base(1, 2), producer);
            exec::open(&ctx, &mut cte).await?;
            let res = drain_ints(&mut cte, &ctx).await;
            let _ = exec::close(&mut cte).await;
            lease.close().unwrap();
            res
        }

        // 1. Go error order: depth=0 + non-empty seed + LIMIT 1 -> 3636 (after 1 iterations) BEFORE limitDone!
        let err = run_recursive(vec![vec![Some(1)]], false, true, 0, 1, 0, |x| Some(x + 1))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            tidb_base::errno::ErrCTEMaxRecursionDepth as isize
        );
        assert!(
            err.to_string().contains("after 1 iterations"),
            "unexpected error: {err}"
        );

        // 2. depth=0 + EMPTY seed -> succeeds with 0 rows (checked before depth check).
        let empty = run_recursive(vec![], false, false, 0, 0, 0, |x| Some(x + 1))
            .await
            .unwrap();
        assert!(empty.is_empty());

        // 3. depth=3 + LIMIT 4 (1 row/iter: seed=1, iter1=2, iter2=3, iter3=4) -> limitDone breaks BEFORE curIter=4!
        let limited = run_recursive(vec![vec![Some(1)]], false, true, 0, 4, 3, |x| Some(x + 1))
            .await
            .unwrap();
        assert_eq!(limited, vec![Some(1), Some(2), Some(3), Some(4)]);

        // 4. depth=3 + LIMIT 5 -> iter3 finishes with 4 rows, curIter becomes 4 > 3 -> 3636 (after 4 iterations)!
        let err = run_recursive(vec![vec![Some(1)]], false, true, 0, 5, 3, |x| Some(x + 1))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            tidb_base::errno::ErrCTEMaxRecursionDepth as isize
        );
        assert!(
            err.to_string().contains("after 4 iterations"),
            "unexpected error: {err}"
        );

        // 5. depth=2 + UNION DISTINCT cycling mod 3 -> iter2 produces 3, iter3 produces 1 (dup -> 0 new rows)
        //    Wait: seed=1 (curIter->1), iter1=2 (curIter->2), iter2=3 (curIter->3 > 2 -> error).
        //    With depth=3: iter3 produces 1 (deduped -> iterInTbl empty -> breaks before curIter=4 -> OK!).
        let distinct_ok = run_recursive(vec![vec![Some(1)]], true, false, 0, 0, 3, |x| {
            Some((x % 3) + 1)
        })
        .await
        .unwrap();
        assert_eq!(distinct_ok, vec![Some(1), Some(2), Some(3)]);

        // 6. LIMIT offset=2, end=5 across multi-chunk storage -> exact slice [3, 4, 5].
        let sliced = run_recursive(vec![vec![Some(1)]], false, true, 2, 5, 10, |x| {
            (x < 10).then_some(x + 1)
        })
        .await
        .unwrap();
        assert_eq!(sliced, vec![Some(3), Some(4), Some(5)]);
    }

    #[tokio::test]
    async fn cte_exec_drop_mid_iteration_releases_all_storage_guards() {
        /// Recursive child that pauses on iteration 2 so the caller can cancel & drop CTEExec mid-iteration.
        struct PausingRecExec {
            base: BaseExecutorV2,
            reader: CTETableReaderExec,
            iters_seen: Arc<AtomicUsize>,
            paused: Arc<Notify>,
            resume: Arc<Notify>,
        }

        #[async_trait]
        impl Executor for PausingRecExec {
            fn base(&self) -> &BaseExecutorV2 {
                &self.base
            }
            fn base_mut(&mut self) -> &mut BaseExecutorV2 {
                &mut self.base
            }
            async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
                exec::open(ctx, &mut self.reader).await
            }
            async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
                req.reset();
                let mut in_chk = exec::try_new_cache_chunk(&self.reader);
                exec::next(ctx, &mut self.reader, &mut in_chk).await?;
                if in_chk.num_rows() == 0 {
                    return Ok(());
                }
                let n = self.iters_seen.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 2 {
                    // Pause mid-iteration while iterOutTbl has rows from iter 1 and iterInTbl/resTbl are populated.
                    self.paused.notify_one();
                    self.resume.notified().await;
                }
                for i in 0..in_chk.num_rows() {
                    req.append_int64(0, in_chk.get_row(i).get_int64(0) + 1);
                }
                Ok(())
            }
            async fn close(&mut self) -> Result<(), Error> {
                exec::close(&mut self.reader).await
            }
        }

        // Case A: cancel `next()` future mid-iteration and DROP CTEExec without calling `close()`.
        let res_tbl_ref;
        let iter_in_ref;
        let stmt_mem = new_tracker(LabelForCTEStorage, -1);
        {
            let lease = CteStorageLease::open(vec![new_field_type(TypeLonglong)], 4).unwrap();
            res_tbl_ref = Arc::clone(lease.res_tbl());
            iter_in_ref = Arc::clone(lease.iter_in_tbl());
            let paused = Arc::new(Notify::new());
            let resume = Arc::new(Notify::new());
            let iters_seen = Arc::new(AtomicUsize::new(0));
            let rec = PausingRecExec {
                base: test_base(20, 4),
                reader: CTETableReaderExec::new(test_base(21, 4), Arc::clone(&iter_in_ref)),
                iters_seen: Arc::clone(&iters_seen),
                paused: Arc::clone(&paused),
                resume: Arc::clone(&resume),
            };
            let (ctx, type_ctx) = test_exec_ctx();
            let producer = Arc::new(AsyncMutex::new(CteProducer::new(CteProducerInit {
                seed_exec: Some(Box::new(MockIntExec::new(vec![vec![Some(1), Some(2)]], 4))),
                recursive_exec: Some(Box::new(rec)),
                lease,
                is_distinct: false,
                sel: Vec::new(),
                has_limit: false,
                limit_beg: 0,
                limit_end: 0,
                type_ctx,
                cte_max_recursion_depth: 100,
                stmt_mem_tracker: Arc::clone(&stmt_mem),
                stmt_disk_tracker: new_tracker(LabelForCTEStorage, -1),
                cor_cols: Vec::new(),
                cor_col_hash_codes: Vec::new(),
            })));
            let mut cte = CTEExec::new(test_base(1, 4), producer);
            exec::open(&ctx, &mut cte).await.unwrap();

            let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 4);
            {
                let next_fut = exec::next(&ctx, &mut cte, &mut chk);
                tokio::pin!(next_fut);
                tokio::select! {
                    _ = &mut next_fut => panic!("expected pause mid-iteration"),
                    _ = paused.notified() => {}
                }
                // Mid-iteration: storages are open and holding rows from seed + iter 1.
                assert!(res_tbl_ref.is_open());
                assert!(iter_in_ref.is_open());
                assert!(res_tbl_ref.num_rows() > 0);
                assert!(stmt_mem.bytes_consumed() > 0);
                // Dropping `next_fut` here cancels mid-iteration.
            }
            // Drop `cte` directly WITHOUT calling `close()`!
            drop(cte);
        }
        // Drop guards on iter_out_tbl, iter_in_tbl, and res_tbl MUST have closed all storages!
        assert!(
            !res_tbl_ref.is_open(),
            "res_tbl drop guard must close storage"
        );
        assert_eq!(res_tbl_ref.ref_count(), -1);
        assert!(
            !iter_in_ref.is_open(),
            "iter_in_tbl drop guard must close storage"
        );
        assert_eq!(iter_in_ref.ref_count(), -1);
        assert_eq!(
            stmt_mem.bytes_consumed(),
            0,
            "all RowContainer memory must be released on mid-iteration drop"
        );

        // Case B: cancel `next()` future mid-iteration and then call `close()` -> no deadlock & resets cleanly.
        let lease = CteStorageLease::open(vec![new_field_type(TypeLonglong)], 4).unwrap();
        let paused = Arc::new(Notify::new());
        let resume = Arc::new(Notify::new());
        let rec = PausingRecExec {
            base: test_base(20, 4),
            reader: CTETableReaderExec::new(test_base(21, 4), Arc::clone(lease.iter_in_tbl())),
            iters_seen: Arc::new(AtomicUsize::new(0)),
            paused: Arc::clone(&paused),
            resume: Arc::clone(&resume),
        };
        let (ctx, type_ctx) = test_exec_ctx();
        let producer = Arc::new(AsyncMutex::new(CteProducer::new(CteProducerInit {
            seed_exec: Some(Box::new(MockIntExec::new(vec![vec![Some(1)]], 4))),
            recursive_exec: Some(Box::new(rec)),
            lease: Arc::clone(&lease),
            is_distinct: false,
            sel: Vec::new(),
            has_limit: false,
            limit_beg: 0,
            limit_end: 0,
            type_ctx,
            cte_max_recursion_depth: 100,
            stmt_mem_tracker: new_tracker(LabelForCTEStorage, -1),
            stmt_disk_tracker: new_tracker(LabelForCTEStorage, -1),
            cor_cols: Vec::new(),
            cor_col_hash_codes: Vec::new(),
        })));
        let mut cte = CTEExec::new(test_base(1, 4), producer);
        exec::open(&ctx, &mut cte).await.unwrap();
        {
            let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 4);
            let next_fut = exec::next(&ctx, &mut cte, &mut chk);
            tokio::pin!(next_fut);
            tokio::select! {
                _ = &mut next_fut => panic!("expected pause mid-iteration"),
                _ = paused.notified() => {}
            }
        }
        // Producer lock was released on future drop -> close() succeeds immediately without deadlock.
        exec::close(&mut cte).await.unwrap();
        assert!(!lease.res_tbl().done());
        assert_eq!(lease.res_tbl().num_rows(), 0);
        lease.close().unwrap();
    }

    #[tokio::test]
    async fn cte_exec_correlated_reopen_resets_storage() {
        struct CorSeedExec {
            base: BaseExecutorV2,
            cor: Arc<CorrelatedColumn>,
            val: i64,
            emitted: bool,
        }

        #[async_trait]
        impl Executor for CorSeedExec {
            fn base(&self) -> &BaseExecutorV2 {
                &self.base
            }
            fn base_mut(&mut self) -> &mut BaseExecutorV2 {
                &mut self.base
            }
            async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
                self.val = ctx.eval_state.correlated(&self.cor).get_int64();
                self.emitted = false;
                Ok(())
            }
            async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
                req.reset();
                if !self.emitted {
                    self.emitted = true;
                    req.append_int64(0, self.val * 10);
                }
                Ok(())
            }
        }

        let cor = Arc::new(CorrelatedColumn {
            column: Column {
                unique_id: 99,
                ret_type: Arc::new(new_field_type(TypeLonglong)),
                ..Column::default()
            },
            slot: CorrSlot(99),
        });
        let lease = CteStorageLease::open(vec![new_field_type(TypeLonglong)], 4).unwrap();
        let seed = CorSeedExec {
            base: test_base(10, 4),
            cor: Arc::clone(&cor),
            val: 0,
            emitted: false,
        };
        let empty = EvalState::new();
        let (base_ctx, type_ctx) = test_exec_ctx();
        let producer = Arc::new(AsyncMutex::new(CteProducer::new(CteProducerInit {
            seed_exec: Some(Box::new(seed)),
            recursive_exec: None,
            lease: Arc::clone(&lease),
            is_distinct: false,
            sel: Vec::new(),
            has_limit: false,
            limit_beg: 0,
            limit_end: 0,
            type_ctx,
            cte_max_recursion_depth: 1000,
            stmt_mem_tracker: new_tracker(LabelForCTEStorage, -1),
            stmt_disk_tracker: new_tracker(LabelForCTEStorage, -1),
            cor_cols: vec![Arc::clone(&cor)],
            cor_col_hash_codes: vec![get_cor_col_hash_code(&cor, &empty)],
        })));
        let mut cte = CTEExec::new(test_base(1, 4), producer);

        for outer_val in [3i64, 7i64] {
            let mut st = EvalState::new();
            st.set_correlated(&cor, new_int_datum(outer_val));
            let ctx = base_ctx.with_eval_state(st);
            exec::open(&ctx, &mut cte).await.unwrap();
            let rows = drain_ints(&mut cte, &ctx).await.unwrap();
            assert_eq!(rows, vec![Some(outer_val * 10)]);
            exec::close(&mut cte).await.unwrap();
        }
        lease.close().unwrap();
    }
}
