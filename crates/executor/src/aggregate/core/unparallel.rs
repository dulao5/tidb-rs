//! go-file: pkg/executor/aggregate/agg_hash_executor.go
//!
//! The synchronous core of the single-threaded `HashAggExec` (N6; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2–§4.3): the group-key computation, the group
//! table, the per-row body of `execute` and the output part of `unparallelExec`, generic over
//! the [`GroupTable`]. The executor (`agg_hash_executor.rs`) keeps the child chunks, the spill
//! state and the memory checkpoint at the end of each chunk; [`HashAggUnparallelCore`]
//! dispatches to the statement's kernel once per call.
//!
//! A table that does not keep the first-appearance order itself (L1, and the compare table,
//! whose results are L1's) is used with Go's `groupSet` and `groupKeys`; the flat table is
//! its own group set and emits in group order (spec §4.3).

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use allocator_api2::boxed::Box as AllocBox;
use allocator_api2::vec::Vec as AllocVec;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_expression::ExprRef;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_kv::set::{StringSetWithMemoryUsage, new_string_set_with_memory_usage};

use crate::aggfuncs::PartialResult;
use crate::exec::ExecCtx;

use super::super::agg_hash_executor::{nil_agg_func, tracked_key_box};
use super::compare::CompareGroupTable;
use super::faithful::FaithfulGroupTable;
use super::flat::FlatGroupTable;
use super::{AggCtx, GroupTable, KernelCtx, KeyBuffer};

/// The algorithm state of the single-threaded `HashAggExec` with table `T` (Go's
/// `groupSet`, `groupKeys`, `partialResultMap` and `cursor4GroupKey`). `None` / empty before
/// `Open` and after `Close`.
pub(crate) struct UnparallelIn<T: GroupTable> {
    ctx: T::Ctx,
    partial_result_map: Option<T>,
    /// `groupSet` and `groupKeys` (tables that are not [`GroupTable::ORDERED`]).
    group_set: Option<StringSetWithMemoryUsage<ColAlloc>>,
    group_keys: AllocVec<AllocBox<[u8], ColAlloc>, ColAlloc>,
    cursor4_group_key: usize,
    /// The table being output (ordered tables).
    emit_src: Option<T::EmitSrc>,
    /// The empty group of an aggregation without GROUP BY and input, not inserted yet
    /// (ordered tables).
    empty_group: bool,
    keys: T::KeyBuf,
    batch: u64,
}

/// The single-threaded state of the statement's kernel.
enum Kernel {
    Faithful(UnparallelIn<FaithfulGroupTable>),
    Flat(UnparallelIn<FlatGroupTable>),
    Compare(UnparallelIn<CompareGroupTable>),
}

/// The algorithm state of the single-threaded `HashAggExec`, of the statement's kernel.
pub(crate) struct HashAggUnparallelCore {
    k: Kernel,
}

macro_rules! dispatch {
    ($self:expr, $u:ident => $e:expr) => {
        match &mut $self.k {
            Kernel::Faithful($u) => $e,
            Kernel::Flat($u) => $e,
            Kernel::Compare($u) => $e,
        }
    };
}

impl<T: GroupTable> UnparallelIn<T> {
    // glue: N6 step 1 (Rule 14 split: unparallel core)
    fn new(ctx: T::Ctx) -> Self {
        UnparallelIn {
            ctx,
            partial_result_map: None,
            group_set: None,
            group_keys: AllocVec::new_in(ColAlloc::Global),
            cursor4_group_key: 0,
            emit_src: None,
            empty_group: false,
            keys: T::KeyBuf::default(),
            batch: 0,
        }
    }

    // glue: N6 step 1 (Rule 14 split: the container reset of initForUnparallelExec / resetSpillMode)
    fn reset(&mut self, alloc: ColAlloc) {
        if !T::ORDERED {
            let (group_set, _) = new_string_set_with_memory_usage(alloc.clone());
            self.group_set = Some(group_set);
        }
        self.partial_result_map = Some(T::new_in(alloc.clone(), &self.ctx));
        self.group_keys = AllocVec::new_in(alloc);
        self.cursor4_group_key = 0;
        self.emit_src = None;
        self.empty_group = false;
    }

    // glue: N6 step 1 (Rule 14 split: the container release of HashAggExec's drop_unparallel_tracked_state)
    fn drop_tracked_state(&mut self) {
        self.group_keys = AllocVec::new_in(ColAlloc::Global);
        self.group_set = None;
        self.partial_result_map = None;
        self.emit_src = None;
    }

    // glue: N6 step 1 (Rule 14 split: groupSet.Count in unparallelExec)
    fn group_count(&self) -> isize {
        if T::ORDERED {
            let t = self
                .partial_result_map
                .as_ref()
                .expect("Open initialized partialResultMap");
            return (t.group_count() + usize::from(self.empty_group)) as isize;
        }
        self.group_set
            .as_ref()
            .expect("Open initialized groupSet")
            .count()
    }

    // glue: N6 step 1 (Rule 14 split: the empty group of unparallelExec)
    fn add_empty_group(&mut self, alloc: ColAlloc) {
        if T::ORDERED {
            self.empty_group = true;
            return;
        }
        self.group_set
            .as_mut()
            .expect("Open initialized groupSet")
            .insert(b"");
        self.group_keys.push(tracked_key_box(b"", alloc));
    }

    /// Looks up (or allocates) the partial results slice for `group_key`.
    ///
    /// Takes the table instead of `self` so callers can borrow `group_key` zero-copy from the
    /// key buffer or from `group_keys` (D12.3 spec §4.1). Runs the memory checkpoint only when
    /// a new group is created (matching Go's positive `Consume` in `getPartialResults`, A1
    /// §3.3).
    // go: HashAggExec.getPartialResults L2 (generic over the group table; split borrows for zero-copy key; A1 checkpoint only on new group; returns Result for nil AggFunc/quota)
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn get_partial_results_in<'a>(
        partial_result_map: &'a mut T,
        ctx: &T::Ctx,
        agg: &AggCtx<'_>,
        group_key: &[u8],
        hash: u64,
        row: usize,
        batch: u64,
    ) -> Result<&'a mut [PartialResult], Error> {
        let (gid, new) = partial_result_map.find_or_insert_new(
            group_key,
            hash,
            agg.agg_funcs,
            agg.agg_funcs.len(),
        )?;
        if T::CHECKS {
            partial_result_map.check_lookup(ctx, group_key, row, batch)?;
        }
        if new {
            agg.alloc.flush();
            agg.mem_tracker.checkpoint()?;
        }
        Ok(partial_result_map.results_mut(gid, group_key))
    }

    // glue: N6 step 1 (Rule 14 split: output loop of HashAggExec.unparallelExec)
    fn emit(
        &mut self,
        chk: &mut Chunk,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
    ) -> Result<bool, Error> {
        if T::ORDERED {
            return self.emit_ordered(chk, agg, eval_ctx);
        }
        // Since we return e.MaxChunkSize() rows every time, we should not traverse
        // `groupSet` because of its randomness.
        while self.cursor4_group_key < self.group_keys.len() {
            let map = self
                .partial_result_map
                .as_mut()
                .expect("Open initialized partialResultMap");
            let key = self.group_keys[self.cursor4_group_key].as_ref();
            let hash = T::hash_key(&self.ctx, key);
            let partial_results = Self::get_partial_results_in(
                map,
                &self.ctx,
                agg,
                key,
                hash,
                self.cursor4_group_key,
                self.batch,
            )?;
            if agg.agg_funcs.is_empty() {
                chk.set_num_virtual_rows(chk.num_rows() + 1);
            }
            for (i, af) in agg.agg_funcs.iter().enumerate() {
                nil_agg_func(af)?.append_final_result2_chunk(
                    eval_ctx,
                    &mut partial_results[i],
                    chk,
                )?;
            }
            if chk.is_full() {
                self.cursor4_group_key += 1;
                return Ok(true);
            }
            self.cursor4_group_key += 1;
        }
        Ok(false)
    }

    /// The output loop for a table that keeps the first-appearance order: the table is
    /// emitted in group order, each group freed after its row.
    // go-exception: EXC-N6 HashAggExec.unparallelExec (output part: the flat table in group order, spec §4.3)
    fn emit_ordered(
        &mut self,
        chk: &mut Chunk,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
    ) -> Result<bool, Error> {
        if self.emit_src.is_none() {
            let mut map = self
                .partial_result_map
                .take()
                .expect("Open initialized partialResultMap");
            if self.empty_group {
                // The empty group's partial results are allocated when it is output.
                self.empty_group = false;
                let hash = T::hash_key(&self.ctx, b"");
                Self::get_partial_results_in(&mut map, &self.ctx, agg, b"", hash, 0, self.batch)?;
            }
            self.emit_src = Some(map.into_emit_src());
        }
        let src = self.emit_src.as_mut().expect("set above");
        let (_, full) = T::emit_step(
            src,
            usize::MAX,
            |partial_results: &mut [PartialResult]| {
                if agg.agg_funcs.is_empty() {
                    chk.set_num_virtual_rows(chk.num_rows() + 1);
                }
                for (i, af) in agg.agg_funcs.iter().enumerate() {
                    nil_agg_func(af)?.append_final_result2_chunk(
                        eval_ctx,
                        &mut partial_results[i],
                        chk,
                    )?;
                }
                Ok(chk.is_full())
            },
        )?;
        Ok(full)
    }

    // glue: N6 step 1 (Rule 14 split: per-row loop of HashAggExec.execute)
    #[allow(clippy::too_many_arguments)]
    fn update_chunk(
        &mut self,
        ctx: &ExecCtx,
        chk: &Chunk,
        group_by_items: &[ExprRef],
        vec_enabled: bool,
        rpn: &mut RpnState,
        in_spill_mode: &AtomicU32,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        sel: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let loc = ctx.stmt.time_zone();
        let err_ctx = ctx.stmt.err_ctx();
        self.keys.encode(
            eval_ctx,
            &err_ctx,
            &loc,
            vec_enabled,
            eval_state,
            rpn,
            chk,
            group_by_items,
        )?;
        self.batch += 1;
        if T::ORDERED {
            self.update_chunk_ordered(chk, in_spill_mode, agg, eval_ctx, eval_state, sel)
        } else {
            self.update_chunk_with_group_set(chk, in_spill_mode, agg, eval_ctx, eval_state, sel)
        }
    }

    /// Updates the partial results of every row of `chk`. In spill mode (`in_spill_mode ==
    /// 1`, read per row) a row of a new group is not aggregated but appended to `sel` once the
    /// group set is not empty.
    /// The per-row loop with `groupSet` / `groupKeys` of `HashAggExec.execute` (whose `// go:`
    /// site is the shell's `execute`), generic over the group table.
    // go-part: HashAggExec.execute
    #[allow(clippy::needless_range_loop)] // The loop of HashAggExec.execute, moved as is.
    fn update_chunk_with_group_set(
        &mut self,
        chk: &Chunk,
        in_spill_mode: &AtomicU32,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        sel: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let num_rows = chk.num_rows();
        let group_set = self.group_set.as_mut().expect("Open initialized groupSet");
        let partial_result_map = self
            .partial_result_map
            .as_mut()
            .expect("Open initialized partialResultMap");
        for j in 0..num_rows {
            let group_key = self.keys.key(j);
            if !group_set.exist(group_key) {
                if in_spill_mode.load(Ordering::SeqCst) == 1 && group_set.count() > 0 {
                    sel.push(j);
                    continue;
                }
                group_set.insert(group_key);
                self.group_keys.push(tracked_key_box(
                    group_key,
                    ColAlloc::Tracked(agg.alloc.clone()),
                ));
            }
            let hash = T::hash_key(&self.ctx, group_key);
            let partial_results = Self::get_partial_results_in(
                partial_result_map,
                &self.ctx,
                agg,
                group_key,
                hash,
                j,
                self.batch,
            )?;
            let tmp_buf = [chk.get_row(j)];
            for (i, af) in agg.agg_funcs.iter().enumerate() {
                nil_agg_func(af)?.update_partial_result(
                    eval_ctx,
                    eval_state,
                    &tmp_buf,
                    &mut partial_results[i],
                )?;
            }
        }
        Ok(())
    }

    /// The per-row loop for a table that is its own group set: one hash and one lookup per
    /// row. In spill mode a row of a new group goes to `sel` as above.
    // go-exception: EXC-N6 HashAggExec.execute (the groupSet / groupKeys part: the flat table keeps the groups and their order, spec §4.3)
    fn update_chunk_ordered(
        &mut self,
        chk: &Chunk,
        in_spill_mode: &AtomicU32,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        sel: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let num_rows = chk.num_rows();
        let t = self
            .partial_result_map
            .as_mut()
            .expect("Open initialized partialResultMap");
        for j in 0..num_rows {
            let group_key = self.keys.key(j);
            let hash = T::hash_key(&self.ctx, group_key);
            let gid = if in_spill_mode.load(Ordering::SeqCst) == 1 && t.group_count() > 0 {
                match t.find(group_key, hash) {
                    Some(gid) => gid,
                    None => {
                        sel.push(j);
                        continue;
                    }
                }
            } else {
                let (gid, new) =
                    t.find_or_insert_new(group_key, hash, agg.agg_funcs, agg.agg_funcs.len())?;
                if new {
                    agg.alloc.flush();
                    agg.mem_tracker.checkpoint()?;
                }
                gid
            };
            let partial_results = t.results_mut(gid, group_key);
            let tmp_buf = [chk.get_row(j)];
            for (i, af) in agg.agg_funcs.iter().enumerate() {
                nil_agg_func(af)?.update_partial_result(
                    eval_ctx,
                    eval_state,
                    &tmp_buf,
                    &mut partial_results[i],
                )?;
            }
        }
        Ok(())
    }
}

impl HashAggUnparallelCore {
    /// The state before `Open`.
    // glue: N6 step 1 (Rule 14 split: unparallel core)
    pub(crate) fn new() -> Self {
        HashAggUnparallelCore {
            k: Kernel::Faithful(UnparallelIn::new(())),
        }
    }

    /// Fresh empty containers of the statement's kernel in `alloc` and the output cursor at
    /// the start (`initForUnparallelExec`, `resetSpillMode`).
    // glue: N6 step 2 (kernel dispatch of the container reset)
    pub(crate) fn reset(&mut self, alloc: ColAlloc, kernel: &KernelCtx) {
        match (&mut self.k, kernel) {
            (Kernel::Faithful(u), KernelCtx::Faithful) => u.reset(alloc),
            (Kernel::Flat(u), KernelCtx::Flat(h)) => {
                u.ctx = h.clone();
                u.reset(alloc);
            }
            (Kernel::Compare(u), KernelCtx::Compare(c)) => {
                u.ctx = Arc::clone(c);
                u.reset(alloc);
            }
            (k, kernel) => {
                *k = match kernel {
                    KernelCtx::Faithful => Kernel::Faithful(UnparallelIn::new(())),
                    KernelCtx::Flat(h) => Kernel::Flat(UnparallelIn::new(h.clone())),
                    KernelCtx::Compare(c) => Kernel::Compare(UnparallelIn::new(Arc::clone(c))),
                };
                self.reset(alloc, kernel);
            }
        }
    }

    /// Drops the `TrackedAlloc`-backed containers (the caller flushes the account).
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn drop_tracked_state(&mut self) {
        dispatch!(self, u => u.drop_tracked_state())
    }

    /// Rewinds the output cursor (`resetSpillMode`).
    // glue: N6 step 1 (Rule 14 split: e.cursor4GroupKey = 0 of resetSpillMode)
    pub(crate) fn rewind(&mut self) {
        dispatch!(self, u => u.cursor4_group_key = 0)
    }

    /// The number of groups (`groupSet.Count()`).
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn group_count(&mut self) -> isize {
        dispatch!(self, u => u.group_count())
    }

    /// Adds the empty group of an aggregation without GROUP BY and without input (its partial
    /// results are allocated when it is output).
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn add_empty_group(&mut self, alloc: ColAlloc) {
        dispatch!(self, u => u.add_empty_group(alloc))
    }

    /// Appends the final results of the groups after the cursor, in first-appearance order,
    /// to `chk`. Returns `true` when it stopped because `chk` is full (the cursor is past the
    /// last group appended), `false` when every group was output.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn emit(
        &mut self,
        chk: &mut Chunk,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
    ) -> Result<bool, Error> {
        dispatch!(self, u => u.emit(chk, agg, eval_ctx))
    }

    /// Computes the group keys of `chk` and updates the partial results of every row. In
    /// spill mode a row of a new group is not aggregated but appended to `sel` once the table
    /// is not empty.
    // glue: N6 step 2 (kernel dispatch of the key computation and the per-row loop of HashAggExec.execute)
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn update_chunk(
        &mut self,
        ctx: &ExecCtx,
        chk: &Chunk,
        group_by_items: &[ExprRef],
        vec_enabled: bool,
        rpn: &mut RpnState,
        in_spill_mode: &AtomicU32,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        sel: &mut Vec<usize>,
    ) -> Result<(), Error> {
        dispatch!(self, u => u.update_chunk(
            ctx,
            chk,
            group_by_items,
            vec_enabled,
            rpn,
            in_spill_mode,
            agg,
            eval_ctx,
            eval_state,
            sel,
        ))
    }
}
