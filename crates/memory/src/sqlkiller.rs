//! go-file: pkg/util/sqlkiller/sqlkiller.go
//!
//! `pkg/util/sqlkiller` (block D00.3, ported whole per constitution 4.4 into the lowest crate
//! that uses it: the memory tracker calls `Killer.HandleSignal` in `Consume`). N3 3.3 item 1:
//! the signal values, the CAS in `SendKillSignal`, the error mapping of `HandleSignal`, the
//! connection-alive check, `FinishResultSet` and `Reset` are L1.
//!
//! Not here yet: the wake-up channel of N3 3.3 item 2 (`M-GOCTX`, a `CancellationToken`
//! triggered by `SendKillSignal`). It belongs with `ExecCtx` (block D00.1) and is attached
//! through [`SqlKiller::set_on_kill`]. The `randomPanic` failpoint of `HandleSignal` is not
//! ported (no failpoints in tidb-rs yet); the two `InjectCall` failpoints of the go-fix below
//! are test-only hooks (`inject_call`).
//!
//! go-fix pingcap/tidb#70776 (commit 05c7dd7b96, release-8.5 after v8.5.8): `Reset` swaps the
//! signal to 0 instead of load + store, so a kill signal sent between the two is not lost;
//! `SendKillSignal` logs the reason it stored instead of re-loading the signal.

// Signal constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::{self, SeqCst};
use std::time::Duration;
use std::time::Instant;

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::dbterror::exeerrors;
use tidb_base::go_args;

/// Go `killSignal` (`uint32`).
pub type KillSignal = u32;

/// The zero value: no signal.
pub const UnspecifiedKillSignal: KillSignal = 0;
/// `KILL QUERY` / connection gone.
pub const QueryInterrupted: KillSignal = 1;
/// `max_execution_time`.
pub const MaxExecTimeExceeded: KillSignal = 2;
/// `tidb_mem_quota_query` with `tidb_mem_oom_action = CANCEL`.
pub const QueryMemoryExceeded: KillSignal = 3;
/// `tidb_server_memory_limit`.
pub const ServerMemoryExceeded: KillSignal = 4;
/// Runaway query.
pub const RunawayQueryExceeded: KillSignal = 5;

/// Go `SQLKiller.Finish` / `IsConnectionAlive` callbacks.
pub type FinishFn = Box<dyn Fn() + Send + Sync>;
/// Go `*func() bool` in `IsConnectionAlive`.
pub type AliveFn = Box<dyn Fn() -> bool + Send + Sync>;

/// Go `sqlkiller.SQLKiller`: kills a running statement. Shared (`Arc`) by the session, KILL,
/// the memory controller and the trackers.
#[derive(Default)]
pub struct SqlKiller {
    /// Go `Signal` (accessed with atomics). Shared: the coprocessor client of the session
    /// reads it (Go `tikv.Variables.Killed = &SQLKiller.Signal`, [`SqlKiller::signal_handle`]).
    pub signal: Arc<AtomicU32>,
    /// Go `ConnID`. Shared with [`KillCancel`] so store/coprocessor cancellations format the
    /// live `[conn=<id>]` on `8175` / `8176`.
    pub conn_id: Arc<AtomicU64>,
    /// Go `FinishFuncLock` + `Finish`: the lock guards the callback (L2: one `Mutex<Option<_>>`).
    finish: Mutex<Option<FinishFn>>,
    /// Go `InWriteResultSet`.
    pub in_write_result_set: AtomicBool,
    /// Go `lastCheckTime atomic.Pointer[time.Time]`: an atomic time, nil or a point in time
    /// ([`AtomicInstant`]).
    last_check_time: AtomicInstant,
    /// Per-statement / per-second throttle for `8176` NeedKill WARN logs so high-frequency
    /// Rust checkpoints do not flood logs while still logging immediately on first receipt.
    last_server_mem_kill_log: AtomicInstant,
    /// Whether `is_connection_alive` is active for the current statement/result-set write.
    /// Toggled with Release/Acquire stores by `ConnectionAliveGuard` instead of per-query
    /// `ArcSwapOption::store` debt coordination (D16.1 Item 1, `rs-native-opt`).
    alive_probe_enabled: AtomicBool,
    /// Go `IsConnectionAlive`.
    pub is_connection_alive: ArcSwapOption<AliveFn>,
    on_kill: ArcSwapOption<FinishFn>,
    on_reset: ArcSwapOption<FinishFn>,
    /// Monotonic epoch incremented on every [`Self::reset`] call.
    reset_epoch: AtomicU64,
    /// `epoch + 1` of the most recent [`Self::finish_result_set`] call (`0` = never triggered).
    finish_epoch: AtomicU64,
}

/// An `atomic.Pointer[time.Time]` that is nil or holds a monotonic time: nanoseconds since
/// a process-wide base, plus one, in an `AtomicU64`; 0 is nil. The `+ 1` keeps a time equal
/// to the base apart from nil.
// glue: atomic.Pointer[time.Time] as an atomic integer (a time value, no shared object)
#[derive(Debug, Default)]
struct AtomicInstant(AtomicU64);

/// The base of [`AtomicInstant`]: the first time one is used.
static INSTANT_BASE: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

impl AtomicInstant {
    // glue: encoding of AtomicInstant (0 = nil)
    fn encode(t: Option<Instant>) -> u64 {
        match t {
            None => 0,
            // An Instant taken before the base was set reads as the base (it is only
            // compared with later times).
            Some(t) => u64::try_from(t.saturating_duration_since(*INSTANT_BASE).as_nanos())
                .unwrap_or(u64::MAX - 1)
                .saturating_add(1),
        }
    }

    // glue: decoding of AtomicInstant
    fn decode(v: u64) -> Option<Instant> {
        (v != 0).then(|| *INSTANT_BASE + Duration::from_nanos(v - 1))
    }

    // glue: atomic.Pointer.Load
    fn load(&self) -> Option<Instant> {
        Self::decode(self.0.load(SeqCst))
    }

    // glue: atomic.Pointer.Store
    fn store(&self, t: Option<Instant>) {
        self.0.store(Self::encode(t), SeqCst);
    }
}

impl std::fmt::Debug for SqlKiller {
    // glue: Debug for a struct holding callbacks
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlKiller")
            .field("signal", &self.signal.load(SeqCst))
            .field("conn_id", &self.conn_id.load(SeqCst))
            .finish_non_exhaustive()
    }
}

/// `intest.InTest`: Go sets it in every test binary (build tag `intest`); here it is this
/// crate's unit tests.
// glue: Go intest.InTest
const fn in_test() -> bool {
    cfg!(test)
}

/// A Go `failpoint.InjectCall` site: a callback set by a test (Go `testfailpoint.EnableCall`).
// glue: Go failpoint.InjectCall (tests only)
type InjectCallFp = std::thread::LocalKey<std::cell::RefCell<Option<Box<dyn Fn()>>>>;

thread_local! {
    /// Go failpoint `beforeLogKillSignal`.
    static BEFORE_LOG_KILL_SIGNAL: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
    /// Go failpoint `afterResetKillSignalSwap`.
    static AFTER_RESET_KILL_SIGNAL_SWAP: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs the callback of failpoint `fp` if a test set one; a no-op outside this crate's tests.
// glue: Go failpoint.InjectCall (tests only)
#[inline]
fn inject_call(fp: &'static InjectCallFp) {
    if in_test() {
        fp.with(|f| {
            if let Some(f) = f.borrow().as_ref() {
                f();
            }
        });
    }
}

impl SqlKiller {
    // glue: constructor (Go: zero value `sqlkiller.SQLKiller{}`)
    pub fn new() -> Arc<SqlKiller> {
        Arc::new(SqlKiller::default())
    }

    /// `&SQLKiller.Signal`: the signal shared with the coprocessor client
    /// (`tikv.Variables.Killed`), whose workers stop when it is set.
    // glue: Go's pointer to the Signal field
    pub fn signal_handle(&self) -> Arc<AtomicU32> {
        Arc::clone(&self.signal)
    }

    /// Shared connection ID handle paired with [`Self::signal_handle`] for `KillCancel`.
    // glue: shared atomic handle so KillCancel formats live [conn=<id>] on 8175/8176
    pub fn conn_id_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.conn_id)
    }

    /// Runs `f` after a successful `SendKillSignal` (N3 3.3 item 2, `M-GOCTX`): `ExecCtx`
    /// cancels its token here so that waits on channels wake up.
    // glue: wake-up hook of N3 3.3 item 2
    pub fn set_on_kill(&self, f: Option<FinishFn>) {
        self.on_kill.store(f.map(Arc::new));
    }

    /// Runs `f` after `Reset` swaps the kill signal back to `0` so the paired `KillCancel`
    /// stays synchronized with `signal == 0`.
    // glue: reset hook of N3 3.3 item 2
    pub fn set_on_reset(&self, f: Option<FinishFn>) {
        self.on_reset.store(f.map(Arc::new));
    }

    // go: SQLKiller.SendKillSignal L1
    // go-fix: pingcap/tidb@05c7dd7b96 #70776
    pub fn send_kill_signal(&self, reason: KillSignal) {
        if self
            .signal
            .compare_exchange(0, reason, SeqCst, SeqCst)
            .is_ok()
        {
            // go-fix pingcap/tidb#70776: use `reason`, not a re-load (a concurrent `Reset`
            // may already have cleared the signal).
            inject_call(&BEFORE_LOG_KILL_SIGNAL);
            let err = self.get_kill_error(reason);
            let reason_str = err
                .as_ref()
                .map(|e| String::from_utf8_lossy(&e.error()).into_owned())
                .unwrap_or_else(|| "<nil>".to_owned());
            tidb_base::log_warn!(
                "kill initiated",
                "connection ID" => self.conn_id.load(SeqCst),
                "reason" => &reason_str,
            );
            if let Some(f) = self.on_kill.load().as_ref() {
                f();
            }
        }
    }

    // go: SQLKiller.GetKillSignal L1
    pub fn get_kill_signal(&self) -> KillSignal {
        self.signal.load(SeqCst)
    }

    /// Maps `status` and `conn_id` to Go's corresponding kill / OOM / runaway error (`None` for 0).
    // go-part: SQLKiller.getKillError
    pub fn error_for_signal(status: KillSignal, conn_id: u64) -> Option<Error> {
        match status {
            QueryInterrupted => Some(exeerrors::ErrQueryInterrupted.gen_with_stack_by_args(vec![])),
            MaxExecTimeExceeded => {
                Some(exeerrors::ErrMaxExecTimeExceeded.gen_with_stack_by_args(vec![]))
            }
            QueryMemoryExceeded => {
                Some(exeerrors::ErrMemoryExceedForQuery.gen_with_stack_by_args(go_args![conn_id]))
            }
            ServerMemoryExceeded => Some(
                exeerrors::ErrMemoryExceedForInstance.gen_with_stack_by_args(go_args![conn_id]),
            ),
            RunawayQueryExceeded => Some(
                exeerrors::ErrResourceGroupQueryRunawayInterrupted
                    .fast_gen_by_args(go_args!["runaway exceed tidb side"]),
            ),
            _ => None,
        }
    }

    /// Maps a non-zero kill signal to its error, falling back to `ErrQueryInterrupted` if `0`.
    // glue: signal error fallback for async cancellation branches
    pub fn signal_to_error(status: KillSignal, conn_id: u64) -> Error {
        Self::error_for_signal(status, conn_id)
            .unwrap_or_else(|| exeerrors::ErrQueryInterrupted.gen_with_stack_by_args(vec![]))
    }

    // go: SQLKiller.getKillError L1
    fn get_kill_error(&self, status: KillSignal) -> Option<Error> {
        Self::error_for_signal(status, self.conn_id.load(SeqCst))
    }

    /// Returns the current monotonic reset epoch (incremented by [`Self::reset`]).
    // glue: epoch accessor for race-safe FinishResultSet across SLEEP::Reset
    pub fn reset_epoch(&self) -> u64 {
        self.reset_epoch.load(SeqCst)
    }

    /// Returns whether [`Self::finish_result_set`] fired since the most recent [`Self::reset`].
    // glue: epoch check so a KILL consumed by SLEEP::Reset does not keep aborting write_result_set
    pub fn is_finish_result_set_triggered(&self) -> bool {
        let epoch = self.reset_epoch.load(SeqCst);
        self.finish_epoch.load(SeqCst) == epoch.wrapping_add(1)
    }

    /// Triggers the registered `FinishResultSet` callback only if `reset_epoch` still equals
    /// `epoch`, preventing a concurrent `KILL` that was already consumed and reset by `SLEEP`
    /// from cancelling result writing after `reset()`.
    // glue: epoch-guarded FinishResultSet for kill_query
    pub fn finish_result_set_at(&self, epoch: u64) {
        if self.reset_epoch.load(SeqCst) != epoch {
            return;
        }
        self.finish_epoch.store(epoch.wrapping_add(1), SeqCst);
        let g = self.finish.lock();
        if let Some(f) = g.as_ref() {
            f();
        }
    }

    // go: SQLKiller.FinishResultSet L1
    pub fn finish_result_set(&self) {
        let epoch = self.reset_epoch.load(SeqCst);
        self.finish_result_set_at(epoch);
    }

    // go: SQLKiller.SetFinishFunc L1
    pub fn set_finish_func(&self, f: FinishFn) {
        *self.finish.lock() = Some(f);
    }

    // go: SQLKiller.ClearFinishFunc L1
    pub fn clear_finish_func(&self) {
        *self.finish.lock() = None;
    }

    /// Installs or clears the connection-alive probe and toggles `alive_probe_enabled`
    /// (`true` when `Some`, `false` when `None`).
    // glue: install/clear connection-alive probe and toggle enabled flag together
    pub fn set_connection_alive_probe(&self, probe: Option<Arc<AliveFn>>) {
        let enabled = probe.is_some();
        self.is_connection_alive.store(probe);
        self.alive_probe_enabled.store(enabled, Ordering::Release);
    }

    /// Installs or clears the persistent connection-alive probe without enabling it (clearing
    /// with `None` also disables it). Used by `ClientConn` so per-query guards only toggle
    /// `alive_probe_enabled`.
    // glue: one-time probe installation for ConnectionAliveGuard fast path
    pub fn install_connection_alive_probe(&self, probe: Option<Arc<AliveFn>>) {
        if probe.is_none() {
            self.alive_probe_enabled.store(false, Ordering::Release);
        }
        self.is_connection_alive.store(probe);
    }

    /// Enables the installed connection-alive probe and returns its previous enabled state.
    // glue: zero-CAS activation for ConnectionAliveGuard
    #[inline]
    pub fn enable_alive_probe(&self) -> bool {
        let prev = self.alive_probe_enabled.load(Ordering::Relaxed);
        if !prev {
            self.alive_probe_enabled.store(true, Ordering::Release);
        }
        prev
    }

    /// Restores or disables the connection-alive probe enabled flag.
    // glue: zero-CAS deactivation for ConnectionAliveGuard::drop
    #[inline]
    pub fn set_alive_probe_enabled(&self, enabled: bool) {
        self.alive_probe_enabled.store(enabled, Ordering::Release);
    }

    /// Reports whether a connection-alive probe is currently installed and active.
    // glue: introspection helper for tests verifying guard teardown
    #[inline]
    pub fn has_active_connection_alive_probe(&self) -> bool {
        self.alive_probe_enabled.load(Ordering::Acquire)
            && self.is_connection_alive.load().is_some()
    }

    /// Go `HandleSignal`: the error of the current kill signal, `Ok` when there is none.
    // go: SQLKiller.HandleSignal L1
    pub fn handle_signal(&self) -> Result<(), Error> {
        // Checks if the connection is alive. For performance reasons, the check interval
        // should be at least `checkConnectionAliveDur` (1 second).
        if self.alive_probe_enabled.load(Ordering::Acquire)
            && let Some(f) = self.is_connection_alive.load().as_ref()
        {
            let check_connection_alive_dur = if in_test() {
                Duration::from_millis(1)
            } else {
                Duration::from_secs(1)
            };
            let now = Instant::now();
            match self.last_check_time.load() {
                None => self.last_check_time.store(Some(now)),
                Some(last) if now.duration_since(last) > check_connection_alive_dur => {
                    self.last_check_time.store(Some(now));
                    if !f() {
                        self.send_kill_signal(QueryInterrupted);
                    }
                }
                Some(_) => {}
            }
        }

        let status = self.signal.load(SeqCst);
        let err = self.get_kill_error(status);
        if status == ServerMemoryExceeded {
            let now = Instant::now();
            let should_log = match self.last_server_mem_kill_log.load() {
                None => true,
                Some(last) => now.duration_since(last) >= Duration::from_secs(1),
            };
            if should_log {
                self.last_server_mem_kill_log.store(Some(now));
                tidb_base::log_warn!(
                    "global memory controller, NeedKill signal is received successfully",
                    "conn" => self.conn_id.load(SeqCst),
                );
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // go: SQLKiller.CheckConnectionAlive L1
    pub fn check_connection_alive(&self) {
        if self.alive_probe_enabled.load(Ordering::Acquire)
            && let Some(f) = self.is_connection_alive.load().as_ref()
            && !f()
        {
            self.send_kill_signal(QueryInterrupted);
        }
    }

    // go: SQLKiller.Reset L1
    // go-fix: pingcap/tidb@05c7dd7b96 #70776
    pub fn reset(&self) {
        // go-fix pingcap/tidb#70776: one swap instead of load + store, so a signal sent in
        // between is not overwritten.
        let status = self.signal.swap(UnspecifiedKillSignal, SeqCst);
        self.reset_epoch.fetch_add(1, SeqCst);
        inject_call(&AFTER_RESET_KILL_SIGNAL_SWAP);
        if status != UnspecifiedKillSignal {
            tidb_base::log_warn!("kill finished", "conn" => self.conn_id.load(SeqCst));
        }
        self.last_check_time.store(None);
        self.last_server_mem_kill_log.store(None);
        if let Some(f) = self.on_reset.load().as_ref() {
            f();
        }
    }
}

/// Returns whether `err` is one of the 4 runtime kill / timeout / OOM errors
/// (`1317`, `3024`, `8175`, `8176`) that Go recovers and logs at `Compiler.Compile`,
/// `ExecStmt.Exec`, and `clientConn.writeResultSet`.
// go-part: Compiler.Compile / ExecStmt.Exec / clientConn.writeResultSet recover guard (4 codes)
pub fn is_runtime_kill_or_oom_error(err: &Error) -> bool {
    exeerrors::ErrQueryInterrupted.equal(err)
        || exeerrors::ErrMaxExecTimeExceeded.equal(err)
        || exeerrors::ErrMemoryExceedForQuery.equal(err)
        || exeerrors::ErrMemoryExceedForInstance.equal(err)
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_instant_keeps_nil_apart_from_the_base() {
        let t = AtomicInstant::default();
        assert_eq!(t.load(), None);
        // A time exactly at the base is not nil.
        t.store(Some(*INSTANT_BASE));
        assert_eq!(t.load(), Some(*INSTANT_BASE));
        assert_eq!(t.0.load(SeqCst), 1);
        let later = *INSTANT_BASE + Duration::from_nanos(12_345);
        t.store(Some(later));
        assert_eq!(t.load(), Some(later));
        t.store(None);
        assert_eq!(t.load(), None);
    }

    #[test]
    fn kill_signals_map_to_go_errors() {
        let k = SqlKiller::new();
        k.conn_id.store(7, SeqCst);
        assert!(k.handle_signal().is_ok());
        k.send_kill_signal(QueryMemoryExceeded);
        // A second signal does not replace the first (CAS from 0).
        k.send_kill_signal(QueryInterrupted);
        let e = k.handle_signal().unwrap_err();
        assert_eq!(e.code(), 8175);
        assert!(String::from_utf8_lossy(&e.error()).ends_with("[conn=7]"));
        k.reset();
        assert!(k.handle_signal().is_ok());
    }

    #[test]
    fn connection_alive_check() {
        let k = SqlKiller::new();
        k.set_connection_alive_probe(Some(Arc::new(Box::new(|| false) as AliveFn)));
        assert!(k.has_active_connection_alive_probe());
        // The first call only records the time.
        assert!(k.handle_signal().is_ok());
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(k.handle_signal().unwrap_err().code(), 1317);

        // Disabling via `set_alive_probe_enabled(false)` skips the probe even when installed.
        k.reset();
        k.set_alive_probe_enabled(false);
        assert!(!k.has_active_connection_alive_probe());
        assert!(k.handle_signal().is_ok());
        std::thread::sleep(Duration::from_millis(5));
        assert!(k.handle_signal().is_ok());
        k.check_connection_alive();
        assert!(k.handle_signal().is_ok());
    }

    /// Go `testfailpoint.EnableCall`: sets the callback of `fp` until the guard is dropped.
    struct EnableCall(&'static InjectCallFp);

    impl EnableCall {
        fn new(fp: &'static InjectCallFp, f: impl Fn() + 'static) -> EnableCall {
            fp.with(|c| *c.borrow_mut() = Some(Box::new(f)));
            EnableCall(fp)
        }
    }

    impl Drop for EnableCall {
        fn drop(&mut self) {
            self.0.with(|c| *c.borrow_mut() = None);
        }
    }

    // Go TestSQLKillerConcurrentReset (pingcap/tidb#70776).
    #[test]
    fn concurrent_reset_after_successful_kill_signal_cas() {
        let killer = SqlKiller::new();
        let k = killer.clone();
        let _fp = EnableCall::new(&BEFORE_LOG_KILL_SIGNAL, move || k.reset());

        killer.send_kill_signal(QueryInterrupted);
        assert_eq!(killer.get_kill_signal(), UnspecifiedKillSignal);
        assert!(killer.handle_signal().is_ok());
    }

    #[test]
    fn concurrent_reset_kill_signal_after_reset_clear() {
        let killer = SqlKiller::new();
        killer.send_kill_signal(QueryInterrupted);
        let k = killer.clone();
        let _fp = EnableCall::new(&AFTER_RESET_KILL_SIGNAL_SWAP, move || {
            k.send_kill_signal(MaxExecTimeExceeded)
        });

        killer.reset();
        assert_eq!(killer.get_kill_signal(), MaxExecTimeExceeded);
        assert!(killer.handle_signal().is_err());
    }

    #[test]
    fn finish_func() {
        let k = SqlKiller::new();
        let hit = Arc::new(AtomicBool::new(false));
        let h = hit.clone();
        k.set_finish_func(Box::new(move || h.store(true, SeqCst)));
        k.finish_result_set();
        assert!(hit.load(SeqCst));
        k.clear_finish_func();
        k.finish_result_set();
    }

    #[test]
    fn on_kill_and_on_reset_hooks_fire_in_order() {
        let k = SqlKiller::new();
        let killed_hits = Arc::new(AtomicU32::new(0));
        let reset_hits = Arc::new(AtomicU32::new(0));
        let kh = killed_hits.clone();
        let rh = reset_hits.clone();
        k.set_on_kill(Some(Box::new(move || {
            kh.fetch_add(1, SeqCst);
        })));
        k.set_on_reset(Some(Box::new(move || {
            rh.fetch_add(1, SeqCst);
        })));
        k.send_kill_signal(QueryInterrupted);
        assert_eq!(killed_hits.load(SeqCst), 1);
        assert_eq!(reset_hits.load(SeqCst), 0);
        k.reset();
        assert_eq!(k.get_kill_signal(), UnspecifiedKillSignal);
        assert_eq!(reset_hits.load(SeqCst), 1);
    }

    #[test]
    fn runtime_kill_or_oom_matches_go_four_panic_recover_codes_only() {
        let mut runtime_codes = [
            QueryInterrupted,
            MaxExecTimeExceeded,
            QueryMemoryExceeded,
            ServerMemoryExceeded,
        ]
        .into_iter();
        assert!(runtime_codes.all(|sig| {
            let err = SqlKiller::error_for_signal(sig, 42).unwrap();
            is_runtime_kill_or_oom_error(&err)
        }));
        let runaway = SqlKiller::error_for_signal(RunawayQueryExceeded, 42).unwrap();
        assert_eq!(runaway.code(), 8253);
        assert!(!is_runtime_kill_or_oom_error(&runaway));
    }
}
