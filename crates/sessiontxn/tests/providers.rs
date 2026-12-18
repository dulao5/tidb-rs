//! Scenario tests of the read path of the isolation providers (D05.4 part 1), on a mock
//! session, store and TSO: the shapes of Go's `pkg/sessiontxn/isolation/*_test.go`
//! (`TestOptimisticTxnContextProvider*`, `TestPessimisticRRTxnContextProvider*`,
//! `TestPessimisticRCTxnContextProvider*`, `TestTidbSnapshotVar*`) that do not need a store:
//! when a TSO is requested and waited, which ts each statement reads, the point-get MaxTS,
//! explicit transactions, `tidb_snapshot`, and the `tidb_rc_read_check_ts` rejection.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::sync::atomic::Ordering::SeqCst;

use futures::executor::block_on;
use parking_lot::Mutex;
use tidb_sessiontxn::isolation::{
    BaseTxnContextProvider, new_pessimistic_rc_txn_context_provider,
    new_pessimistic_rr_txn_context_provider, new_pessimistic_serializable_txn_context_provider,
};
use tidb_sessiontxn::sctx::{ExternalReadTs, ReadTsSource};
use tidb_sessiontxn::{EnterNewTxnType, TxnContextProvider};

mod common;

use common::*;

// ---------------------------------------------------------------- scenarios

/// The RC tests read the global `tidb_rc_read_check_ts`, which one of them sets.
static RC_GLOBAL: Mutex<()> = Mutex::new(());

/// An autocommit read: the provider enters lazily, `AdviseWarmup` issues the TSO before
/// planning (prefetch), the first `GetStmtReadTS` waits for it and activates the txn.
#[test]
fn optimistic_autocommit_read_prefetches_tso() {
    let mut s = MockSession::new();
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    assert!(!s.txn.valid);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(s.oracle.requests.load(SeqCst), 1, "TSO issued at warmup");
    assert_eq!(s.oracle.waits.load(SeqCst), 0, "not waited yet");
    let ts = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(ts, 10);
    assert!(s.txn.valid);
    assert_eq!(s.vars.state.txn_ctx.start_ts, 10);
    assert_eq!(s.oracle.waits.load(SeqCst), 1);
    // A second warmup / read in the statement does not issue another TSO.
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 10);
    assert_eq!(s.oracle.requests.load(SeqCst), 1);
    assert!(!s.vars.in_txn(), "autocommit: not in a transaction");
    assert_eq!(p.read_ts_source(&s), ReadTsSource::Tso);
    assert_eq!(p.stmt_tso_requests(), 1);
}

/// The autocommit point get reads at MaxUint64 without any TSO and without activating.
#[test]
fn optimistic_point_get_uses_max_ts() {
    let mut s = MockSession::new();
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), u64::MAX);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert!(!s.txn.valid);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::MaxTs);
    assert_eq!(p.stmt_tso_requests(), 0);
    // The statement priority becomes high (Go: kv.PriorityHigh).
    assert_eq!(
        s.vars.stmt_ctx().priority,
        tidb_base::mysql::PriorityEnum(2)
    );
}

/// An explicit read-only transaction (BEGIN, then two SELECTs) under RR: one start ts for
/// both statements; BEGIN activates at once and sets InTxn; no MaxTS inside a transaction.
#[test]
fn pessimistic_rr_explicit_txn_reads_one_ts() {
    let mut s = MockSession::new();
    let mut p = new_pessimistic_rr_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    assert!(s.vars.in_txn());
    assert!(s.txn.valid);
    assert_eq!(s.vars.state.txn_ctx.isolation, "REPEATABLE-READ");
    assert!(s.vars.state.txn_ctx.is_pessimistic);
    assert!(s.txn.options.contains(&tidb_kv::option::Pessimistic));
    for _ in 0..2 {
        p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
        p.advise_optimize_with_plan(&mut s, Some(&PointGet))
            .unwrap();
        p.advise_warmup(&mut s).unwrap();
        assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 10);
    }
    assert_eq!(s.oracle.requests.load(SeqCst), 1);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::TxnStart(10));
    assert_eq!(p.stmt_tso_requests(), 0);
    // The snapshot of the statement is the transaction's (start ts == for-update ts == ts).
    block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
    assert!(s.store.snapshots.lock().is_empty());
    // BEGIN again when the txn is not the first statement: the old txn is committed first.
    s.vars.state.txn_ctx.is_staleness = true;
    let mut p2 = new_pessimistic_rr_txn_context_provider(false);
    block_on(p2.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    assert_eq!(s.commits, 1);
    assert_eq!(block_on(p2.get_stmt_read_ts(&mut s)).unwrap(), 20);
}

/// RC: after BEGIN (the txn is already prepared) every statement reads at a new TSO,
/// prefetched at warmup; in a lazy transaction (`autocommit=0`) the first statement reads at
/// the start ts.
#[test]
fn pessimistic_rc_per_statement_ts() {
    let _g = RC_GLOBAL.lock();
    let mut s = MockSession::new();
    let mut p = new_pessimistic_rc_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    // BEGIN already activated the txn (ts 10): `prepareStmt(!isTxnPrepared)` does not reuse it.
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_warmup(&mut s).unwrap();
    let ts1 = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_warmup(&mut s).unwrap();
    let before = s.oracle.waits.load(SeqCst);
    let ts2 = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(s.oracle.waits.load(SeqCst), before + 1);
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    let ts3 = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(ts1, 20);
    assert!(ts2 > ts1 && ts3 > ts2, "{ts1} {ts2} {ts3}");
    assert_eq!(s.vars.state.txn_ctx.get_for_update_ts(), ts3);
    assert_eq!(s.vars.state.txn_ctx.isolation, "READ-COMMITTED");
    // The RC read snapshot is at the statement ts, not the txn's snapshot.
    block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(*s.store.snapshots.lock(), vec![ts3]);
}

/// RC in a lazy transaction: the first statement reads at the start ts.
#[test]
fn pessimistic_rc_lazy_first_statement_uses_start_ts() {
    let _g = RC_GLOBAL.lock();
    let mut s = MockSession::new();
    s.vars
        .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false);
    let mut p = new_pessimistic_rc_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 10);
    assert_eq!(s.txn.start_ts, 10);
    assert_eq!(s.oracle.requests.load(SeqCst), 1);
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 20);
}

/// `tidb_rc_read_check_ts` is rejected where Go would read with RCCheckTS (N11 D11).
#[test]
fn pessimistic_rc_read_check_ts_is_rejected() {
    let _g = RC_GLOBAL.lock();
    let mut s = MockSession::new();
    let mut p = new_pessimistic_rc_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(true, SeqCst);
    let err = p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap_err();
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(false, SeqCst);
    assert_eq!(err.code(), 1235);
    assert!(String::from_utf8_lossy(&err.get_msg()).contains("tidb_rc_read_check_ts"));
    // A real error, not a boundary stub: the router must not fall back to the PoC.
    assert_eq!(tidb_base::blocked::blocked_by(&err), None);
    // Outside a transaction Go does not use RCCheckTS either.
    s.end_txn();
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(true, SeqCst);
    let r = p.on_stmt_start(&mut s, Some(&ReadOnlyStmt));
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(false, SeqCst);
    r.unwrap();
}

/// `tidb_snapshot`: the txn is prepared with the snapshot ts (no TSO), statements read it,
/// the MaxTS optimization is off, and InTxn stays false.
#[test]
fn tidb_snapshot_reads_snapshot_ts() {
    let mut s = MockSession::new();
    s.vars.snapshot_ts = 777;
    s.vars
        .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false);
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 777);
    assert_eq!(s.txn.start_ts, 777);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert!(!s.vars.in_txn());
    assert_eq!(p.read_ts_source(&s), ReadTsSource::Snapshot(777));
}

/// `autocommit=0`: the lazy txn sets InTxn when it is activated; `tidb_low_resolution_tso`
/// takes the low-resolution oracle.
#[test]
fn autocommit_off_sets_in_txn_and_low_resolution_tso() {
    let mut s = MockSession::new();
    s.vars
        .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false);
    s.vars.low_resolution_tso = true;
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 10);
    assert!(s.vars.in_txn());
    assert_eq!(s.oracle.low_res.load(SeqCst), 1);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::LowResolution);
    // The second statement of the lazy transaction reads at its start ts.
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 10);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::TxnStart(10));
}

/// The staleness provider skeleton: its read ts is the stale ts; entering is part 2.
#[test]
fn staleness_skeleton() {
    let mut s = MockSession::new();
    let mut p = tidb_sessiontxn::staleread::new_staleness_txn_context_provider(42, None);
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 42);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::Stale(42));
    let err =
        block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap_err();
    assert_eq!(err.code(), 1235);
}

/// Wire contract validation for `ExternalReadTs::from_wire`.
#[test]
fn external_read_ts_from_wire_validates_bounds_and_flags() {
    assert_eq!(
        ExternalReadTs::from_wire(1, true).unwrap(),
        ExternalReadTs::Pinned(1)
    );
    assert_eq!(
        ExternalReadTs::from_wire((i64::MAX as u64) - 1, true).unwrap(),
        ExternalReadTs::Pinned((i64::MAX as u64) - 1)
    );
    assert_eq!(
        ExternalReadTs::from_wire(u64::MAX, false).unwrap(),
        ExternalReadTs::UnpinnedFresh
    );
    assert_eq!(
        ExternalReadTs::from_wire(0, false).unwrap(),
        ExternalReadTs::ZeroNonKv
    );
    assert_eq!(
        ExternalReadTs::from_wire(0, true).unwrap(),
        ExternalReadTs::ZeroNonKv
    );

    // Illegal half-open range [i64::MAX, u64::MAX).
    assert!(ExternalReadTs::from_wire(i64::MAX as u64, true).is_err());
    assert!(ExternalReadTs::from_wire(i64::MAX as u64, false).is_err());
    assert!(ExternalReadTs::from_wire(u64::MAX - 1, true).is_err());
    assert!(ExternalReadTs::from_wire(u64::MAX - 1, false).is_err());

    // Mismatched ts_pinned flags.
    assert!(ExternalReadTs::from_wire(u64::MAX, true).is_err());
    assert!(ExternalReadTs::from_wire(42, false).is_err());
}

/// Pinned external read TS on Optimistic point-get disables MaxTS and low-resolution TSO,
/// issues zero PD TSO requests, and reports `ReadTsSource::External(ts)`.
#[test]
fn external_pinned_ts_disables_max_ts_and_low_res_tso() {
    let mut s = MockSession::new();
    s.vars.low_resolution_tso = true;
    s.external_read_ts = Some(ExternalReadTs::Pinned(123_456));
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 123_456);
    assert_eq!(s.txn.start_ts, 123_456);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert_eq!(s.oracle.low_res.load(SeqCst), 0);
    assert_eq!(p.stmt_tso_requests(), 0);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::External(123_456));
}

/// Pinned external read TS across explicit RR, RC (advancing per-statement ts), and Serializable
/// transactions issues zero PD TSO requests and uses the exact external snapshot timestamps.
#[test]
fn external_pinned_ts_across_rr_rc_and_serializable() {
    let _g = RC_GLOBAL.lock();

    // PessimisticRR
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::Pinned(500));
    let mut p = new_pessimistic_rr_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 500);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::External(500));

    // PessimisticRC: N11 D11 (`tidb_rc_read_check_ts = ON`) MUST still reject with 1235 even
    // when external read_ts is pinned (brief.md §2.4.1 #3 / §3.3.3 #1 / §4.4 #5).
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::Pinned(600));
    let mut p = new_pessimistic_rc_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(true, SeqCst);
    let rc_err = p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap_err();
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(false, SeqCst);
    assert_eq!(rc_err.code(), 1235);
    assert!(String::from_utf8_lossy(&rc_err.get_msg()).contains("tidb_rc_read_check_ts"));

    // With tidb_rc_read_check_ts = OFF, RC executes at pinned 600 and advances to 650 with 0 TSO.
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 600);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::External(600));

    // Second statement in RC advances to external ts 650 with 0 PD TSO RPCs and reads snapshot 650.
    s.external_read_ts = Some(ExternalReadTs::Pinned(650));
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 650);
    block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(*s.store.snapshots.lock(), vec![650]);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert_eq!(p.stmt_tso_requests(), 0);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::External(650));

    // PessimisticSerializable
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::Pinned(700));
    let mut p = new_pessimistic_serializable_txn_context_provider(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 700);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::External(700));
}

/// UnpinnedFresh (`u64::MAX`, `ts_pinned = false`) runs on normal local fresh semantics:
/// MaxTS for autocommit point-get and fresh oracle TSO for table scans.
#[test]
fn external_unpinned_fresh_uses_local_fresh_snapshot() {
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::UnpinnedFresh);
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), u64::MAX);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::MaxTs);
    assert_eq!(s.oracle.requests.load(SeqCst), 0);

    // Non-point-get scan under UnpinnedFresh fetches a fresh local TSO.
    s.end_txn();
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&TableScanPlan))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    let ts = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(ts, 10);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::Tso);
    assert_eq!(s.oracle.requests.load(SeqCst), 1);
}

/// ZeroNonKv (`read_ts == 0`) skips PD TSO warmup for non-KV plans, and falls back to a safe
/// local fresh snapshot (never `ts == 0`) while notifying the session if a KV plan appears.
#[test]
fn external_zero_non_kv_skips_warmup_or_falls_back_safely() {
    // Non-KV plan: 0 TSO requests, 0 mismatch notes, ReadTsSource::External(0).
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::ZeroNonKv);
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&NonKvPlan))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(s.oracle.requests.load(SeqCst), 0);
    assert_eq!(s.zero_ts_kv_plans, 0);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::External(0));

    // KV table-scan plan under ZeroNonKv: advise_optimize_with_plan detects reads_kv() == true,
    // notes mismatch immediately, and allows advise_warmup to prefetch a fresh TSO (never 0).
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::ZeroNonKv);
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&TableScanPlan))
        .unwrap();
    assert_eq!(
        s.zero_ts_kv_plans, 1,
        "reads_kv() must flag ZeroNonKv KV plan at optimize time"
    );
    p.advise_warmup(&mut s).unwrap();
    assert_eq!(
        s.oracle.requests.load(SeqCst),
        1,
        "reads_kv() must enable TSO prefetch at advise_warmup before get_stmt_read_ts"
    );
    let ts = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    assert_ne!(ts, 0);
    assert_eq!(ts, 10);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::Tso);

    // KV point-get plan under ZeroNonKv: notes mismatch and uses MaxTs (never 0).
    let mut s = MockSession::new();
    s.external_read_ts = Some(ExternalReadTs::ZeroNonKv);
    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
    p.advise_optimize_with_plan(&mut s, Some(&PointGet))
        .unwrap();
    p.advise_warmup(&mut s).unwrap();
    let ts = block_on(p.get_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(ts, u64::MAX);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::MaxTs);
    assert!(s.zero_ts_kv_plans >= 1);
}

/// When `external_info_schema` is set on the session, `BaseTxnContextProvider` binds both
/// `txn_ctx.info_schema` and `get_txn_info_schema` to that historical snapshot schema.
#[test]
fn external_info_schema_overrides_domain_schema() {
    let mut s = MockSession::new();
    let hist_data = tidb_infoschema::new_data();
    let hist_is = std::sync::Arc::new(tidb_infoschema::infoschema_v2::new_info_schema_v2(
        None, None, hist_data,
    ));
    s.external_is = Some(hist_is.clone());
    s.external_read_ts = Some(ExternalReadTs::Pinned(100));

    let mut p = BaseTxnContextProvider::reset_for_new_txn(false);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap();
    let bound = p.get_txn_info_schema(&mut s).expect("bound info schema");
    assert!(std::sync::Arc::ptr_eq(&bound, &(hist_is as _)));
}

/// Plain `BEGIN` (without external_read_ts) followed by multiple `Pinned(ext_ts)` statements in
/// PessimisticRR shares a single snapshot at `ext_ts` instead of allocating a fresh snapshot per
/// statement.
#[test]
fn external_pinned_rr_after_plain_begin_shares_snapshot() {
    let mut s = MockSession::new();
    let mut p = new_pessimistic_rr_txn_context_provider(false);
    // Plain BEGIN activates txn at local TSO 10.
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    assert_eq!(s.txn.start_ts, 10);

    // Two statements pinned to ext_ts=500 share 1 snapshot allocation at 500.
    s.external_read_ts = Some(ExternalReadTs::Pinned(500));
    for _ in 0..2 {
        p.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
        p.advise_warmup(&mut s).unwrap();
        let snap1 = block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
        assert!(std::sync::Arc::strong_count(&snap1) >= 2);
    }
    assert_eq!(*s.store.snapshots.lock(), vec![500]);
    assert_eq!(s.oracle.requests.load(SeqCst), 1);
}
