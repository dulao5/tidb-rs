//! The context executors run with (N3 §3.1). The executor interface itself is
//! [`crate::internal::exec::executor::Executor`] (D12.0, VS1-13), re-exported here.
//!
//! glue: N3 (`ExecCtx`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_execdetails::clientgo::AtomicExecDetails;
use tidb_execdetails::tracing::util::SpanHandle;
use tidb_expression::expression::EvalState;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_runtime::blocking::BlockingKind;
use tidb_runtime::cancel::KillCancel;
use tidb_runtime::pool::ExecPool;
use tidb_runtime::slice::CpuRecorder;
use tidb_runtime::{CheckpointHook, StoreWindows};
use tidb_sessionctx::stmtctx::StatementContext;

/// Shared per-statement list of `(unique_id, flen)` updates published by `ShowExec::next`.
pub type ShowWidenedFlens = Arc<std::sync::Mutex<Vec<(i64, isize)>>>;

/// What an executor (and any worker task it spawns) may use while the statement runs (N3
/// §3.1, N2): cheap to clone, `Send + Sync`, no `SessionVars`.
#[derive(Clone)]
pub struct ExecCtx {
    /// The statement context, frozen for the execution (N2 `Arc<StmtCtx>`).
    pub stmt: Arc<StatementContext>,
    /// The `ExecPool` the tasks of an executor are spawned on (mapping rule M-GO; the parallel
    /// sort's workers, D12.5, and the parallel projection's, D12.2): the session's pool
    /// (`SessionContext::exec_pool`), so that the tasks' checkpoints yield and their stalls are
    /// detected (N3-A1 §3.1 item 5, §3.6). `None` spawns them on the current tokio runtime, as
    /// the coprocessor client does without a pool: contexts that are not a session, and tests.
    pub pool: Option<ExecPool>,
    /// Per-session SQL killer carrying kill / OOM / timeout signals and 1s connection-alive probes.
    pub killer: Arc<SqlKiller>,
    /// Resettable session-level cancellation notifier paired with [`Self::killer`].
    pub cancel: KillCancel,
    /// Optional per-statement CPU time recorder.
    pub cpu: Option<CpuRecorder>,
    /// Optional per-store latency/concurrency windows.
    pub store_windows: Option<Arc<StoreWindows>>,
    /// Per-statement client-go `util.ExecDetails` accumulator (`KV_total` / `PD_total` / `Backoff_total`).
    pub kv_exec_details: Option<Arc<AtomicExecDetails>>,
    /// Per-statement resource-unit accumulator (`RRU` / `WRU` / `RUWaitDuration`, block D15.2).
    pub ru_details: Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>>,
    /// Per-execution correlated column values written by Apply and read by inner operators
    /// and DistSQL request builders (N4 §3.4). Empty (`None`-backed, zero allocation) outside Apply.
    pub eval_state: EvalState,
    /// Per-statement dynamic `VARCHAR` `(unique_id, flen)` updates recorded by `ShowExec::next`
    /// so `RecordSet::fields` observes widened column lengths even when `ShowExec` runs inside
    /// a multi-child join/apply task (`None` on non-`SHOW` statements: zero allocation).
    pub show_widened_flens: Option<ShowWidenedFlens>,
    /// Optional active `TRACE` span handle (D14.3, `None` outside `TRACE`: zero allocation).
    pub trace_span: Option<SpanHandle>,
    /// Optional `tracing.TraceInfo` (`connection_id`, `session_alias`) forwarded into outbound
    /// TiKV `kvrpcpb::Context.source_stmt` (`#1454`, mirroring Go `injectTraceClient`).
    pub trace_info: Option<tidb_kv::TraceInfo>,
    /// Test-only override for [`Self::blocking_pool`], letting unit tests inject a 1-slot
    /// [`BlockingPool`](tidb_runtime::blocking::BlockingPool) to deterministically hold
    /// `BlockingKind::Spill` permits across cancellation points.
    #[cfg(test)]
    pub(crate) blocking_pool_override: Option<tidb_runtime::blocking::BlockingPool>,
}

impl ExecCtx {
    /// A context for the statement `stmt` with an isolated [`SqlKiller`] and [`KillCancel`].
    // glue: N3
    pub fn new(stmt: Arc<StatementContext>) -> ExecCtx {
        let killer = SqlKiller::new();
        let cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        ExecCtx {
            stmt,
            pool: None,
            killer,
            cancel,
            cpu: None,
            store_windows: None,
            kv_exec_details: None,
            ru_details: None,
            eval_state: EvalState::new(),
            show_widened_flens: None,
            trace_span: None,
            trace_info: None,
            #[cfg(test)]
            blocking_pool_override: None,
        }
    }

    /// A context for `stmt` wired to an existing [`SqlKiller`] and [`KillCancel`].
    // glue: N3
    pub fn with_killer(
        stmt: Arc<StatementContext>,
        killer: Arc<SqlKiller>,
        cancel: KillCancel,
    ) -> ExecCtx {
        ExecCtx {
            stmt,
            pool: None,
            killer,
            cancel,
            cpu: None,
            store_windows: None,
            kv_exec_details: None,
            ru_details: None,
            eval_state: EvalState::new(),
            show_widened_flens: None,
            trace_span: None,
            trace_info: None,
            #[cfg(test)]
            blocking_pool_override: None,
        }
    }

    /// Enables dynamic `ShowExec` `VARCHAR` `Flen` propagation across worker tasks for this statement.
    // glue: N13 dynamic ShowExec VARCHAR flen propagation across join/apply worker tasks
    pub fn enable_show_widened_flens(&mut self) {
        self.show_widened_flens = Some(Arc::new(std::sync::Mutex::new(Vec::new())));
    }

    /// Records a widened `VARCHAR` `(unique_id, max_flen)` from `ShowExec::next`.
    // glue: N13 dynamic ShowExec VARCHAR flen publisher
    pub fn record_show_widened_flen(&self, unique_id: i64, flen: isize) {
        if let Some(slot) = &self.show_widened_flens
            && let Ok(mut guard) = slot.lock()
        {
            guard.push((unique_id, flen));
        }
    }

    /// Applies any widened `ShowExec` `VARCHAR` `Flen` entries onto `schema` by `unique_id`.
    // glue: N13 dynamic ShowExec VARCHAR flen consumer for RecordSet::fields
    pub fn apply_show_widened_flens(&self, schema: &mut tidb_expression::Schema) {
        let Some(slot) = &self.show_widened_flens else {
            return;
        };
        let Ok(guard) = slot.lock() else {
            return;
        };
        if guard.is_empty() {
            return;
        }
        for col in &mut schema.columns {
            if !tidb_types::etc::is_type_varchar(col.ret_type.get_type()) {
                continue;
            }
            for &(uid, flen) in guard.iter() {
                if uid == col.unique_id && flen > col.ret_type.get_flen() {
                    let c = Arc::make_mut(col);
                    Arc::make_mut(&mut c.ret_type).set_flen(flen);
                }
            }
        }
    }

    /// Clones this context with a new [`EvalState`] for an Apply inner execution (N4 §3.4).
    // glue: N4 §3.4 correlated evaluation state propagation into inner executors
    pub fn with_eval_state(&self, eval_state: EvalState) -> ExecCtx {
        let mut next = self.clone();
        next.eval_state = eval_state;
        next
    }

    /// Clones this context with a new active [`SpanHandle`] (D14.3).
    // glue: D14.3 TRACE span propagation into child executors
    pub fn with_trace_span(&self, trace_span: Option<SpanHandle>) -> ExecCtx {
        let mut next = self.clone();
        next.trace_span = trace_span;
        next
    }

    /// Builds a `tidb_kv::Context` carrying this statement's `KillCancel`, `ExecDetails`,
    /// active `TRACE` span handle, and `TraceInfo` (`connection_id`, `session_alias`).
    // glue: M-GOCTX KV context for point/batch point get executors
    pub fn kv_context(&self) -> tidb_kv::Context {
        let mut ctx = tidb_kv::Context::background().with_kill_cancel(self.cancel.clone());
        if let Some(d) = &self.kv_exec_details {
            ctx = ctx.with_exec_details(Arc::clone(d));
        }
        if let Some(d) = &self.ru_details {
            ctx = ctx.with_ru_details(Arc::clone(d));
        }
        if let Some(span) = &self.trace_span {
            ctx = ctx.with_trace_span(Some(span.clone()));
        }
        if let Some(info) = &self.trace_info {
            ctx = ctx.with_trace_info(Some(info.clone()));
        }
        ctx
    }

    /// Yields cleanly at a checkpoint and checks the statement's kill / OOM signal.
    // glue: N3 §3.1 cooperative checkpoint
    #[inline]
    pub async fn checkpoint(&self) -> Result<(), Error> {
        tidb_runtime::checkpoint(self).await
    }

    /// Returns the session root memory tracker (`SessionVars.mem_root`) if this statement's
    /// `mem_tracker` is attached to it (D01.10 §1.1, N2-compliant narrow accessor).
    // glue: D01.10 narrow accessor to SessionVars.mem_root without exposing SessionVars
    pub fn session_mem_tracker(&self) -> Option<Arc<Tracker>> {
        self.stmt.mem_tracker.as_ref().and_then(|t| t.get_parent())
    }

    /// Returns the runtime's shared Q3 [`BlockingPool`](tidb_runtime::blocking::BlockingPool) if
    /// this context carries an [`ExecPool`].
    // glue: N3 §3.6 Q3 blocking pool accessor
    pub fn blocking_pool(&self) -> Option<&tidb_runtime::blocking::BlockingPool> {
        #[cfg(test)]
        if let Some(bp) = &self.blocking_pool_override {
            return Some(bp);
        }
        self.pool.as_ref().map(ExecPool::blocking)
    }

    /// Captures `(BlockingPool, tokio::runtime::Handle)` for non-blocking spill offload from
    /// synchronous read-only OOM actions (`D01.10 §3.4`).
    ///
    /// The handle is the one of the statements' tasks, not of the calling thread: the statement
    /// may have left that thread by the time it spills
    /// ([`RuntimeConfig::idle_statements`](tidb_runtime::RuntimeConfig::idle_statements)).
    // glue: D01.10 §3.4 blocking pool + tokio handle capture for try_spawn_blocking
    pub fn blocking_handle(
        &self,
    ) -> Option<(tidb_runtime::blocking::BlockingPool, tokio::runtime::Handle)> {
        let handle = match &self.pool {
            Some(pool) => Some(pool.statement_runtime().clone()),
            None => tokio::runtime::Handle::try_current().ok(),
        };
        self.blocking_pool().cloned().zip(handle)
    }
}

/// Runs blocking spill I/O on `ctx.blocking_pool()` under [`BlockingKind::Spill`], falling back
/// to `tokio::task::spawn_blocking` when `ctx.pool` is `None` (unit tests without an `ExecPool`).
// glue: N3 §3.6 Q3 blocking spill I/O dispatch
pub(crate) async fn spawn_spill_blocking<F, R>(ctx: &ExecCtx, f: F) -> Result<R, Error>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let res = match ctx.blocking_pool() {
        Some(bp) => bp.spawn_blocking(BlockingKind::Spill, f).await,
        None => tokio::task::spawn_blocking(f).await,
    };
    res.map_err(|e| Error::plain(format!("spill blocking task failed: {e}")))
}

impl CheckpointHook for ExecCtx {
    type Error = Error;

    // Invariant (A1 §3.3): never call `stmt.mem_tracker.checkpoint()` here; only leaf
    // operators owning allocations flush & checkpoint their own tracker.
    #[inline]
    fn check(&self) -> Result<(), Error> {
        self.killer.handle_signal()
    }
}

/// Combined leaf-memory and kill checkpoint hook for tight operator loops that both allocate
/// via `TrackedAlloc` and check kill signals.
pub struct OpCheckpoint<'a> {
    pub ctx: &'a ExecCtx,
    pub mem: &'a Arc<Tracker>,
}

impl CheckpointHook for OpCheckpoint<'_> {
    type Error = Error;

    #[inline]
    fn check(&self) -> Result<(), Error> {
        self.mem.checkpoint()?;
        self.ctx.check()
    }
}

pub use crate::internal::exec::executor::Executor;

const _: () = {
    // glue: compile-time check
    const fn send_sync<T: Send + Sync>() {}
    // glue: compile-time check
    const fn send<T: Send + ?Sized>() {}
    send_sync::<ExecCtx>();
    send::<Box<dyn Executor>>();
};
