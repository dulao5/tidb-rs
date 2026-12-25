//! go-file: pkg/session/session.go
//!
//! `execStmtResult`: the record set `ExecuteStmt` returns (spec `specs/D05.3-session/spec.md`
//! §2.3).
//!
//! The statement (`ExecStmt`) stays in the session ([`RunningStmt`]) while its rows are read;
//! every method of the result takes the session. The record set itself is in a slot shared by
//! the result and the session:
//!
//! - a result kept but never closed: the next statement finishes it first
//!   (`Session::finish_unfinished_stmt`) and takes the record set from the slot, so the
//!   executors are closed and the statement context is released as with Go's `Close`;
//! - a result dropped (or a method's future cancelled while the record set was taken out):
//!   the record set is gone with it; the session does the session side of `Close` only
//!   (`finishStmt`, `CloseRecordSet`); the executors' `Close` does not run (spec §4).
//!
//! Each result carries its statement's sequence number: once the session finished that
//! statement, `next` / `fields` fail and `finish` / `close` do nothing, so an old result never
//! acts on a newer statement (Lucky, #235).

use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_executor::adapter::{ExecStmt, RecordSet};
use tidb_executor::glue::ResultField;
use tidb_executor::internal::exec::executor::Executor;

use crate::session::Session;
use crate::start_ts_guards::ClearGuards;
use crate::tidb::finish_stmt;

/// The slot of a statement's record set, shared by its result and the session. The lock is
/// only held to take or put the record set (never across `await`).
pub(crate) type RecordSetSlot = Arc<Mutex<Option<RecordSet>>>;

/// The statement of an open result (the `sql` and `once` of Go's `execStmtResult`, and the
/// errors the record set met, for a finish after a drop).
pub(crate) struct RunningStmt {
    pub(crate) stmt: ExecStmt,
    pub(crate) txn_start_ts: u64,
    /// Errors returned by `Next` (the record set's `lastErrs`, kept here too).
    pub(crate) last_errs: Vec<Error>,
    /// `once` of `Finish` ran.
    pub(crate) finished: bool,
    /// An `execStmtResult` (its `Finish` runs `finishStmt`); `false`: the bare `recordSet` of
    /// the point get short path.
    pub(crate) wrapped: bool,
    /// The statement's sequence number in the session (its result carries the same).
    pub(crate) seq: u64,
    /// The record set, while the result holds it.
    pub(crate) rs: RecordSetSlot,
    /// Optional Top SQL SQL-digest task-tag guard attached in `Session::execute_stmt`
    /// (kept alive across `Next` and `finish_execute_stmt`, restored when dropped).
    // glue: N9/D14.3 Top SQL SQL-digest guard spanning open RecordSet lifetime
    pub(crate) sql_tag_guard: Option<tidb_runtime::topsql_cpu::TopSqlTagGuard>,
}

impl RunningStmt {
    // glue: constructor
    pub(crate) fn new(
        stmt: ExecStmt,
        txn_start_ts: u64,
        wrapped: bool,
        seq: u64,
        rs: RecordSetSlot,
    ) -> RunningStmt {
        RunningStmt {
            stmt,
            txn_start_ts,
            last_errs: Vec::new(),
            finished: false,
            wrapped,
            seq,
            rs,
            sql_tag_guard: None,
        }
    }
}

/// `errors.Join(errs...)`: `None` for none, the messages joined by newlines otherwise.
// go-std: errors.Join L1
pub(crate) fn join_errors(errs: &[Error]) -> Option<Error> {
    match errs {
        [] => None,
        [e] => Some(e.clone()),
        _ => {
            let msg: Vec<String> = errs.iter().map(|e| e.to_string()).collect();
            Some(Error::plain(msg.join("\n")))
        }
    }
}

/// The error of a result whose statement the session already finished.
// glue: spec §2.3
fn closed_error() -> Error {
    Error::plain("the record set is closed")
}

/// The record set of a statement with rows (Go `execStmtResult`, or the bare `recordSet` of
/// the point get short path).
pub struct ExecStmtResult {
    slot: RecordSetSlot,
    closed: bool,
    seq: u64,
    /// Ends the registration of the statement's start timestamp when the result is closed or
    /// dropped.
    start_ts: Option<ClearGuards>,
}

/// Outcome of [`ExecStmtResult::try_detach`], preserving Go's `(RecordSet, ok, err)` contract.
pub enum TryDetachOutcome {
    /// Not detachable; caller may fall back to eager execution using the original result set.
    NotDetached,
    /// Detached successfully into a session-independent cursor record set (`finishStmt` succeeded).
    Detached(tidb_executor::staticrecordset::CursorRecordSet),
    /// Detached, but `finishStmt` failed; the original result set is consumed and must not be reused.
    DetachedFinishFailed(Error),
}

impl ExecStmtResult {
    // glue: constructor
    pub(crate) fn new(slot: RecordSetSlot, seq: u64) -> ExecStmtResult {
        ExecStmtResult {
            slot,
            closed: false,
            seq,
            start_ts: None,
        }
    }

    /// Keeps the statement's start timestamp registered until the result is closed or dropped.
    // glue: holds the statement's MinStartTsTracker registration
    pub(crate) fn hold_start_ts(&mut self, start_ts: ClearGuards) {
        self.start_ts = Some(start_ts);
    }

    /// Whether the session's running statement is this result's.
    // glue: spec §2.3
    fn is_current(&self, se: &Session) -> bool {
        se.running.as_ref().is_some_and(|r| r.seq == self.seq)
    }

    /// Takes the record set out of the slot (put back with [`Self::put`]).
    // glue: spec §2.3
    fn take(&self) -> Option<RecordSet> {
        self.slot.lock().take()
    }

    // glue: spec §2.3
    fn put(&self, rs: RecordSet) {
        *self.slot.lock() = Some(rs);
    }

    /// `Fields()` (copied: the record set is behind the slot); an error once the statement
    /// is finished.
    // glue: delegation to recordSet.Fields (embedded RecordSet)
    pub fn fields(&mut self, se: &Session) -> Result<Vec<ResultField>, Error> {
        Ok(self.fields_arc(se)?.to_vec())
    }

    /// `Fields()` as a shared `Arc<[ResultField]>` without deep-cloning (`rs-native-opt`, #658).
    // glue: zero-clone Arc delegation to RecordSet::fields_arc
    pub fn fields_arc(&mut self, se: &Session) -> Result<Arc<[ResultField]>, Error> {
        let run = se
            .running
            .as_ref()
            .filter(|r| r.seq == self.seq)
            .ok_or_else(closed_error)?;
        let mut slot = self.slot.lock();
        let rs = slot.as_mut().ok_or_else(closed_error)?;
        Ok(rs.fields_arc(&run.stmt, &se.core))
    }

    /// Returns the per-`PlanCacheValue` server column-metadata cache slot for this result set,
    /// if eligible (`rs-native-opt`, #658).
    // glue: delegation to RecordSet::plan_cache_col_slot
    pub fn plan_cache_col_slot(
        &self,
        se: &Session,
    ) -> Result<Option<Arc<tidb_sessionctx::stmtctx::PlanCacheColSlot>>, Error> {
        if !self.is_current(se) {
            return Err(closed_error());
        }
        let slot = self.slot.lock();
        let rs = slot.as_ref().ok_or_else(closed_error)?;
        Ok(rs.plan_cache_col_slot())
    }

    /// Reports whether any output column name of this running statement has an empty `db_name`
    /// with a non-empty `tbl_name` (meaning `col_names2_result_fields` falls back to
    /// `current_db`, so cached column metadata must check `default_db == current_db`).
    // glue: one-time check on CachedColumnMeta construction (#658)
    pub fn output_names_depend_on_default_db(&self, se: &Session) -> Result<bool, Error> {
        let run = se
            .running
            .as_ref()
            .filter(|r| r.seq == self.seq)
            .ok_or_else(closed_error)?;
        Ok(run
            .stmt
            .output_names
            .iter()
            .any(|n| n.db_name.l.is_empty() && !n.tbl_name.l.is_empty()))
    }

    /// `Next(ctx, chk)`. The error is also kept for a finish after a drop.
    // glue: delegation to recordSet.Next (embedded RecordSet)
    pub async fn next(&mut self, se: &mut Session, req: &mut Chunk) -> Result<(), Error> {
        if !self.is_current(se) {
            return Err(closed_error());
        }
        let Some(mut rs) = self.take() else {
            return Err(closed_error());
        };
        let Session { core, running, .. } = se;
        let run = running.as_mut().expect("checked above");
        let r = rs.next(&mut run.stmt, core, req).await;
        self.put(rs);
        if let Err(e) = &r {
            core.sctx.record_external_read_runtime_error(e);
            run.last_errs.push(e.clone());
        }
        r
    }

    /// `OnFetchReturned` of the embedded record set: the slow log of a cursor execute or
    /// fetch (`Has_more_results: true`). Nothing once the statement is finished.
    // glue: delegation to recordSet.OnFetchReturned (embedded RecordSet)
    pub fn on_fetch_returned(&self, se: &mut Session) {
        if !self.is_current(se) {
            return;
        }
        let slot = self.slot.lock();
        let Some(rs) = slot.as_ref() else {
            return;
        };
        let Session { core, running, .. } = se;
        let run = running.as_ref().expect("checked above");
        rs.on_fetch_returned(&run.stmt, core);
    }

    /// `NewChunk(nil)`.
    // glue: delegation to recordSet.NewChunk (embedded RecordSet)
    pub fn new_chunk(&self) -> Result<Chunk, Error> {
        let slot = self.slot.lock();
        let rs = slot.as_ref().ok_or_else(closed_error)?;
        Ok(rs.new_chunk(None))
    }

    /// Reuses `cached` if compatible with this record set's top-level executor, otherwise
    /// allocates a fresh chunk (#1415).
    // glue: delegation to RecordSet::reuse_or_new_chunk
    pub fn reuse_or_new_chunk(&self, cached: &mut Option<Chunk>) -> Result<Chunk, Error> {
        let slot = self.slot.lock();
        let rs = slot.as_ref().ok_or_else(closed_error)?;
        Ok(rs.reuse_or_new_chunk(cached))
    }

    // go: execStmtResult.Finish L1
    pub async fn finish(&mut self, se: &mut Session) -> Result<(), Error> {
        if !self.is_current(se) {
            // The session finished the statement already.
            return Ok(());
        }
        let Some(mut rs) = self.take() else {
            return Ok(());
        };
        let r = finish_running(se, &mut rs).await;
        self.put(rs);
        r
    }

    /// Close: `Finish`, then the record set's `Close` (`ExecStmt.CloseRecordSet`); the
    /// statement leaves the session.
    // go: execStmtResult.Close L2 (consumes the result; the statement leaves the session)
    pub async fn close(mut self, se: &mut Session) -> Result<(), Error> {
        if self.closed || !self.is_current(se) {
            // Closed, or the session finished the statement already (and maybe runs another
            // one now): nothing to do.
            return Ok(());
        }
        let Some(mut rs) = self.take() else {
            return Ok(());
        };
        self.closed = true;
        close_running(se, &mut rs).await
    }

    /// TryDetach creates a session-independent [`CursorRecordSet`] for lazy cursor fetch
    /// (`COM_STMT_FETCH`) and finishes the current autocommit read-only statement on `se`.
    // go: execStmtResult.TryDetach L1
    pub async fn try_detach(&mut self, se: &mut Session) -> Result<TryDetachOutcome, Error> {
        let vars = se.vars();
        debug_assert!(
            vars.has_status_flag(tidb_base::mysql::ServerStatusCursorExists),
            "TryDetach requires ServerStatusCursorExists so StatementContext is not reused"
        );
        let run_matches = se.running.as_ref().is_some_and(|r| r.seq == self.seq);
        if !run_matches {
            return Err(closed_error());
        }
        let read_only = se
            .running
            .as_ref()
            .expect("checked above")
            .stmt
            .is_read_only(vars)?;
        if !read_only {
            return Ok(TryDetachOutcome::NotDetached);
        }
        if !tidb_planner::core::common_plans::is_auto_commit_txn(vars) {
            return Ok(TryDetachOutcome::NotDetached);
        }
        let detached_rs = {
            let mut slot = self.slot.lock();
            let rs = slot.as_mut().ok_or_else(closed_error)?;
            let run = se.running.as_ref().expect("checked above");
            match rs.try_detach(&run.stmt, &se.core)? {
                None => return Ok(TryDetachOutcome::NotDetached),
                Some(drs) => drs,
            }
        };

        let start_ts = se.core.sctx.vars.state.txn_ctx.start_ts;
        let cursor_handle = se
            .get_cursor_tracker()
            .new_cursor(tidb_sessionctx::cursor::State { start_ts });
        let mut crs =
            tidb_executor::staticrecordset::wrap_record_set_with_cursor(cursor_handle, detached_rs);

        // Detach owns execution now: mark the original ExecStmtResult consumed and finish the
        // session's autocommit transaction cleanly so subsequent statements can run on `se`.
        self.closed = true;
        self.slot.lock().take();
        let run = se.running.take().expect("checked above");
        let finish_res = {
            let mut suspend = crate::session::TraceSpanSuspendGuard::suspend(&mut se.core);
            finish_stmt(suspend.core_mut(), None, &run.stmt).await
        };
        se.start_ts.sync(&se.core.sctx.vars);
        self.start_ts = None;
        if let Err(err) = finish_res {
            if let Err(err2) = crs.close().await {
                tidb_base::log_error!(
                    "close detached record set failed",
                    "error" => &err2,
                );
            }
            return Ok(TryDetachOutcome::DetachedFinishFailed(err));
        }

        Ok(TryDetachOutcome::Detached(crs))
    }

    /// GetExecutor4Test exports the internal executor for test purpose (the record set is
    /// behind the slot: `f` sees it).
    // go: execStmtResult.GetExecutor4Test L2 (a closure over the executor: the record set is behind the slot)
    pub fn get_executor4_test<R>(&self, f: impl FnOnce(Option<&dyn Executor>) -> R) -> R {
        let slot = self.slot.lock();
        f(slot.as_ref().and_then(|rs| rs.get_executor4_test()))
    }
}

/// `execStmtResult.Finish` of the session's running statement with its record set.
// go-part: execStmtResult.Finish
async fn finish_running(se: &mut Session, rs: &mut RecordSet) -> Result<(), Error> {
    let Session { core, running, .. } = se;
    let Some(run) = running.as_mut() else {
        return Ok(());
    };
    if !run.wrapped {
        // The bare recordSet of the point get short path: recordSet.Finish.
        return rs.finish(core).await;
    }
    if run.finished {
        return Ok(());
    }
    run.finished = true;
    let err1 = rs.finish(core).await;
    // Go `execStmtResult.Finish` calls `finishStmt(context.Background(), rs.se, err, rs.sql)`
    // (`pkg/session/session.go:2408`), outside any active runtime `TRACE` span.
    let err2 = {
        let mut suspend = crate::session::TraceSpanSuspendGuard::suspend(core);
        finish_stmt(suspend.core_mut(), None, &run.stmt).await
    };
    err1?;
    err2
}

/// `execStmtResult.Close` of the session's running statement with its record set: `Finish`,
/// then `recordSet.Close`; the statement leaves the session.
// go-part: execStmtResult.Close
pub(crate) async fn close_running(se: &mut Session, rs: &mut RecordSet) -> Result<(), Error> {
    let err1 = finish_running(se, rs).await;
    let Session { core, running, .. } = se;
    let err2 = match running.as_mut() {
        Some(run) => rs.close(&mut run.stmt, core).await,
        None => Ok(()),
    };
    core.sctx.prefetched_sql_digests.clear();
    core.sctx.vars.stmt_ctx().detach_without_resetting_killer();
    se.running = None;
    se.start_ts.sync(&se.core.sctx.vars);
    err1?;
    err2
}
