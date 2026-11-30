//! Whole-line golden log parity and behavioral integration tests for `#542` Parts 2 & 3:
//! - `ExpensiveQueryHandle`: `"memory exceeds quota"` (sample 2), `"expensive_query during bootstrap phase"`,
//!   silent return when `sm.is_some()` & conn missing, `"expensive_query"` (sample 1),
//!   `"expensive_txn"`, `"execution timeout, kill it"` (exact 3 fields, unconditional kill).
//! - `ServerMemoryLimitHandle`: all 5 WARN messages, `128 MiB` threshold, `Top1 == None` branch,
//!   `8176` kill, 60s `FinishResultSet()` (no extra `sm.kill`), and 50-slot `MEMORY_USAGE_OPS_HISTORY`.
//! - `SqlKiller`: `8176` `NeedKill` WARN exact format + per-statement/per-second throttling.
//!
//! Dedicated integration test binary so it exclusively owns the global `tidb_log::MemorySink`
//! and jemalloc global allocator for `ServerMemoryLimitHandle` live-heap verification.

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use tidb_base::config::LogConfig;
use tidb_log::sink::MemorySink;
use tidb_memory::sqlkiller::{ServerMemoryExceeded, SqlKiller};
use tidb_memory::tracker::{
    LabelForSession, MemUsageTop1Tracker, ServerMemoryLimitSessMinSize, new_tracker,
};
use tidb_session::expensive_query::{ExpensiveQueryHandle, ExpensiveQueryRunState};
use tidb_session::server_memory_limit::{
    IS_KILLING, MEMORY_OPS_HISTORY_CAPACITY, MemoryOpsHistoryManager, SESSION_KILL_TOTAL,
    SessionToBeKilled, kill_sess_if_needed_with_stats,
};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::tidb_vars::{
    ExpensiveQueryTimeThreshold, ExpensiveTxnTimeThreshold,
};

struct MockSessionManager {
    procs: Mutex<HashMap<u64, Arc<ProcessInfo>>>,
    kills: Mutex<Vec<(u64, bool, bool, bool)>>,
}

impl MockSessionManager {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            procs: Mutex::new(HashMap::new()),
            kills: Mutex::new(Vec::new()),
        })
    }

    fn insert(&self, pi: ProcessInfo) {
        self.procs.lock().insert(pi.id, Arc::new(pi));
    }

    fn remove(&self, id: u64) {
        self.procs.lock().remove(&id);
    }

    fn take_kills(&self) -> Vec<(u64, bool, bool, bool)> {
        std::mem::take(&mut *self.kills.lock())
    }
}

impl SessionManager for MockSessionManager {
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        self.procs.lock().clone()
    }

    fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
        self.procs.lock().get(&id).cloned()
    }

    fn kill(&self, connection_id: u64, query: bool, max_execution_time: bool, runaway: bool) {
        self.kills
            .lock()
            .push((connection_id, query, max_execution_time, runaway));
    }

    fn kill_all_connections(&self) {}

    fn server_id(&self) -> u64 {
        1
    }
}

fn normalize_caller(line: &str) -> String {
    assert!(
        !line.contains('\n') && !line.contains('\r'),
        "log line must be single-line: {line:?}"
    );
    let Some((level_part, rest)) = line.split_once("] [") else {
        return line.to_owned();
    };
    let Some((caller, tail)) = rest.split_once("] ") else {
        return line.to_owned();
    };
    let Some((file, line_no)) = caller.rsplit_once(':') else {
        return line.to_owned();
    };
    assert!(
        !line_no.is_empty() && line_no.bytes().all(|b| b.is_ascii_digit()),
        "expected numeric caller line in {line:?}"
    );
    format!("{level_part}] [{file}:<LINE>] {tail}")
}

fn normalize_cost_time(line: &str) -> String {
    let needle = "[cost_time=";
    let Some((head, tail)) = line.split_once(needle) else {
        return line.to_owned();
    };
    let Some((val, rest)) = tail.split_once(']') else {
        return line.to_owned();
    };
    assert!(
        val.ends_with('s'),
        "expected seconds suffix on cost_time in {line:?}"
    );
    format!("{head}[cost_time=<COST>]{rest}")
}

fn normalize_process_info_time(line: &str) -> String {
    let needle = "time:";
    let Some((head, tail)) = line.split_once(needle) else {
        return line.to_owned();
    };
    let Some((digits, rest)) = tail.split_once(", state:") else {
        return line.to_owned();
    };
    assert!(
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        "expected integer time in processInfo: {line:?}"
    );
    format!("{head}time:<T>, state:{rest}")
}

#[test]
fn watchdog_and_oom_golden_log_parity_and_behavior() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "info".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(
        &cfg,
        "",
        Arc::clone(&sink) as Arc<dyn tidb_log::LogSink>,
        None,
    )
    .unwrap();

    // ------------------------------------------------------------------
    // 1. LogOnQueryExceedMemQuota: bootstrap vs missing conn vs hit
    // ------------------------------------------------------------------
    let eq = ExpensiveQueryHandle::new();
    // 1a. sm == None -> INFO "expensive_query during bootstrap phase" [conn=42]
    eq.log_on_query_exceed_mem_quota(42);
    let bootstrap_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_caller(bootstrap_line.trim_end_matches('\n')),
        "[INFO] [expensive_query.rs:<LINE>] [\"expensive_query during bootstrap phase\"] [conn=42]"
    );

    // 1b. sm == Some, conn not found -> silent (NO log!)
    let sm = MockSessionManager::new();
    eq.set_session_manager(Arc::clone(&sm) as Arc<dyn SessionManager>);
    eq.log_on_query_exceed_mem_quota(999_999);
    assert!(
        sink.take().is_empty(),
        "sm.is_some() with missing conn must return silently with no log"
    );

    // 1c. sm == Some, conn found -> exact 14-field WARN "memory exceeds quota" (Sample 2)
    // Wire a real LogOnExceed + LogHook onto mem_t so exceeding quota routes exclusively through
    // ExpensiveQueryHandle (no fallback action.rs log).
    let mem_t = new_tracker(LabelForSession, 1024);
    let log_action = tidb_memory::action::LogOnExceed::new(2097198);
    let eq_hook = Arc::clone(&eq);
    log_action.set_log_hook(Some(Arc::new(move |conn_id| {
        eq_hook.log_on_query_exceed_mem_quota(conn_id);
    })));
    mem_t.set_action_on_exceed(Some(log_action));
    sm.insert(ProcessInfo {
        id: 2097198,
        user: "root".to_owned(),
        host: "127.0.0.1".to_owned(),
        command: tidb_base::mysql::ComQuery,
        time: SystemTime::now() - Duration::from_millis(5),
        info: "SELECT COUNT(*) FROM test.t ORDER BY id".to_owned(),
        redact_sql: "OFF".to_owned(),
        mem_tracker: Some(Arc::clone(&mem_t)),
        ..Default::default()
    });
    mem_t.consume(2032).unwrap();
    let oom_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_cost_time(&normalize_caller(oom_line.trim_end_matches('\n'))),
        "[WARN] [expensive_query.rs:<LINE>] [\"memory exceeds quota\"] [cost_time=<COST>] [conn=2097198] [user=root] [txn_start_ts=0] [mem_max=\"2032 Bytes (1.98 KB)\"] [sql=\"SELECT COUNT(*) FROM test.t ORDER BY id\"] [session_alias=] [\"affected rows\"=0]"
    );

    // 1d. Log level > Warn suppresses OOM log
    tidb_log::set_level("error").unwrap();
    eq.log_on_query_exceed_mem_quota(2097198);
    assert!(sink.take().is_empty());
    tidb_log::set_level("info").unwrap();
    sm.remove(2097198);

    // ------------------------------------------------------------------
    // 2. ExpensiveQueryHandle::tick_once: expensive_query, expensive_txn,
    //    and execution timeout (max_execution_time -> 3024, unconditional)
    // ------------------------------------------------------------------
    let now_sys = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let now_inst = Instant::now();
    let old_q_thresh = ExpensiveQueryTimeThreshold.swap(60, Ordering::SeqCst);
    let old_txn_thresh = ExpensiveTxnTimeThreshold.swap(600, Ordering::SeqCst);

    let q_mem = new_tracker(LabelForSession, -1);
    q_mem.consume(2146).unwrap();
    sm.insert(ProcessInfo {
        id: 2097176,
        user: "root".to_owned(),
        host: "127.0.0.1".to_owned(),
        command: tidb_base::mysql::ComQuery,
        time: now_sys - Duration::from_secs(65),
        cur_txn_start_ts: 470743179645681664,
        cur_txn_create_time: Some(now_sys - Duration::from_secs(610)),
        info: "SELECT COUNT(*) FROM test.big".to_owned(),
        redact_sql: "OFF".to_owned(),
        table_ids: vec![112],
        stats_info: "big:pseudo".to_owned(),
        mem_tracker: Some(q_mem),
        ..Default::default()
    });
    let mut eq_state = ExpensiveQueryRunState::default();
    eq.tick_once(&mut eq_state, now_inst, now_sys);
    let eq_out = String::from_utf8(sink.take()).unwrap();
    let eq_lines: Vec<String> = eq_out.lines().map(normalize_caller).collect();
    assert_eq!(
        eq_lines.len(),
        2,
        "expected expensive_txn + expensive_query: {eq_lines:?}"
    );
    assert_eq!(
        eq_lines[0],
        "[WARN] [expensive_query.rs:<LINE>] [expensive_txn] [cost_time=610s] [stats=big:pseudo] [conn=2097176] [user=root] [table_ids=\"[112]\"] [txn_start_ts=470743179645681664] [mem_max=\"2146 Bytes (2.10 KB)\"] [sql=\"SELECT COUNT(*) FROM test.big\"] [session_alias=] [\"affected rows\"=0]"
    );
    assert_eq!(
        eq_lines[1],
        "[WARN] [expensive_query.rs:<LINE>] [expensive_query] [cost_time=65s] [stats=big:pseudo] [conn=2097176] [user=root] [table_ids=\"[112]\"] [txn_start_ts=470743179645681664] [mem_max=\"2146 Bytes (2.10 KB)\"] [sql=\"SELECT COUNT(*) FROM test.big\"] [session_alias=] [\"affected rows\"=0]"
    );
    // Second immediate tick must NOT re-log expensive_query (60s) or expensive_txn (10m).
    eq.tick_once(
        &mut eq_state,
        now_inst + Duration::from_secs(1),
        now_sys + Duration::from_secs(1),
    );
    assert!(sink.take().is_empty());
    sm.remove(2097176);

    // 2b. max_execution_time -> exact 3-field WARN + sm.kill(id, true, true, false)
    sm.insert(ProcessInfo {
        id: 2097154,
        user: "root".to_owned(),
        host: "127.0.0.1".to_owned(),
        db: "test".to_owned(),
        command: tidb_base::mysql::ComQuery,
        time: now_sys - Duration::from_millis(1250),
        state: tidb_base::mysql::ServerStatusAutocommit,
        info: "SELECT * FROM t ORDER BY v".to_owned(),
        max_execution_time: 1000,
        ..Default::default()
    });
    eq.tick_once(&mut eq_state, now_inst + Duration::from_secs(2), now_sys);
    let timeout_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_process_info_time(&normalize_caller(timeout_line.trim_end_matches('\n'))),
        "[WARN] [expensive_query.rs:<LINE>] [\"execution timeout, kill it\"] [costTime=1.25s] [maxExecutionTime=1s] [processInfo=\"{id:2097154, user:root, host:127.0.0.1, db:test, command:Query, time:<T>, state:autocommit, info:SELECT * FROM t ORDER BY v}\"]"
    );
    assert_eq!(sm.take_kills(), vec![(2097154, true, true, false)]);

    // 2c. max_execution_time kill fires UNCONDITIONALLY even when log level is Error (> Warn)!
    tidb_log::set_level("error").unwrap();
    eq.tick_once(&mut eq_state, now_inst + Duration::from_secs(3), now_sys);
    assert!(
        sink.take().is_empty(),
        "log level Error filters WARN output"
    );
    assert_eq!(
        sm.take_kills(),
        vec![(2097154, true, true, false)],
        "max_execution_time kill must NOT be gated on log level"
    );
    tidb_log::set_level("info").unwrap();
    sm.remove(2097154);

    ExpensiveQueryTimeThreshold.store(old_q_thresh, Ordering::SeqCst);
    ExpensiveTxnTimeThreshold.store(old_txn_thresh, Ordering::SeqCst);

    // ------------------------------------------------------------------
    // 3. ServerMemoryLimitHandle: all 5 WARN messages, 128 MiB threshold,
    //    Top1 == None, 8176 kill, 60s FinishResultSet(), 50-slot ring buffer
    // ------------------------------------------------------------------
    let old_min_size = ServerMemoryLimitSessMinSize.swap(128 << 20, Ordering::SeqCst);
    MemUsageTop1Tracker.store(None);
    IS_KILLING.store(false, Ordering::SeqCst);
    let history = MemoryOpsHistoryManager::new();
    let mut s = SessionToBeKilled::default();
    let t0 = Instant::now();
    let bt = 512 << 20; // 512 MiB
    let resident = 600 << 20; // 600 MiB > bt

    // 3a. Top1 == None branch: first tick records last_log_time, after 5s logs WARN #5.
    kill_sess_if_needed_with_stats(&mut s, bt, resident, sm.as_ref(), t0, now_sys, &history);
    assert!(sink.take().is_empty());
    kill_sess_if_needed_with_stats(
        &mut s,
        bt,
        resident,
        sm.as_ref(),
        t0 + Duration::from_secs(5),
        now_sys + Duration::from_secs(5),
        &history,
    );
    let no_one_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_caller(no_one_line.trim_end_matches('\n')),
        "[WARN] [server_memory_limit.rs:<LINE>] [\"global memory controller tries to kill the top1 memory consumer, but no one larger than tidb_server_memory_limit_sess_min_size is found\"] [tidb_server_memory_limit_sess_min_size=134217728]"
    );

    // 3b. Top1 below 128 MiB -> CAS cleared to None and does NOT kill.
    let small_killer = SqlKiller::new();
    small_killer.conn_id.store(7001, Ordering::SeqCst);
    let small_root = new_tracker(LabelForSession, -1);
    small_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    small_root.session_id.store(7001, Ordering::SeqCst);
    small_root.set_killer(Some(Arc::clone(&small_killer)));
    small_root.consume(64 << 20).unwrap();
    MemUsageTop1Tracker.store(Some(Arc::clone(&small_root)));
    kill_sess_if_needed_with_stats(
        &mut s,
        bt,
        resident,
        sm.as_ref(),
        t0 + Duration::from_secs(11),
        now_sys + Duration::from_secs(11),
        &history,
    );
    assert!(
        MemUsageTop1Tracker.load().is_none(),
        "small Top1 must be CAS cleared"
    );
    assert_eq!(
        small_killer.get_kill_signal(),
        0,
        "must not kill session < 128 MiB"
    );
    let _ = sink.take();

    // 3c. Top1 >= 128 MiB -> sends ServerMemoryExceeded (8176), logs WARN #1, records history.
    let big_killer = SqlKiller::new();
    big_killer.conn_id.store(7002, Ordering::SeqCst);
    let finish_calls = Arc::new(AtomicUsize::new(0));
    let fc = Arc::clone(&finish_calls);
    big_killer.set_finish_func(Box::new(move || {
        fc.fetch_add(1, Ordering::SeqCst);
    }));
    let big_root = new_tracker(LabelForSession, -1);
    big_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    big_root.session_id.store(7002, Ordering::SeqCst);
    big_root.set_killer(Some(Arc::clone(&big_killer)));
    big_root.consume(200 << 20).unwrap();
    assert!(MemUsageTop1Tracker.load().is_some());

    let sql_start = now_sys + Duration::from_secs(12);
    sm.insert(ProcessInfo {
        id: 7002,
        user: "root".to_owned(),
        host: "127.0.0.1".to_owned(),
        port: "54321".to_owned(),
        db: "test".to_owned(),
        command: tidb_base::mysql::ComQuery,
        time: sql_start,
        info: "SELECT * FROM huge_tbl ORDER BY payload".to_owned(),
        digest: "abcd1234".to_owned(),
        mem_tracker: Some(Arc::clone(&big_root)),
        ..Default::default()
    });
    let kill_before = SESSION_KILL_TOTAL.load(Ordering::SeqCst);
    let t_kill = t0 + Duration::from_secs(12);
    kill_sess_if_needed_with_stats(
        &mut s,
        bt,
        resident,
        sm.as_ref(),
        t_kill,
        sql_start,
        &history,
    );
    assert_eq!(big_killer.get_kill_signal(), ServerMemoryExceeded);
    assert!(IS_KILLING.load(Ordering::SeqCst));
    assert_eq!(SESSION_KILL_TOTAL.load(Ordering::SeqCst), kill_before + 1);
    let try_kill_out = String::from_utf8(sink.take()).unwrap();
    let try_kill_lines: Vec<String> = try_kill_out.lines().map(normalize_caller).collect();
    assert_eq!(
        try_kill_lines[0],
        "[WARN] [server_memory_limit.rs:<LINE>] [\"global memory controller tries to kill the top1 memory consumer\"] [conn=7002] [\"sql digest\"=abcd1234] [\"sql text\"=\"SELECT * FROM huge_tbl ORDER BY payload\"] [tidb_server_memory_limit=536870912] [\"heap inuse\"=629145600] [\"sql memory usage\"=209715200]"
    );
    assert_eq!(
        try_kill_lines[1],
        "[WARN] [sqlkiller.rs:<LINE>] [\"kill initiated\"] [\"connection ID\"=7002] [reason=\"[executor:8176]Your query has been cancelled due to exceeding the allowed memory limit for the tidb-server instance and this query is currently using the most memory. Please try narrowing your query scope or increase the tidb_server_memory_limit and try again.[conn=7002]\"]"
    );

    // 3d. SqlKiller::handle_signal() emits exact 8176 NeedKill WARN and throttles per-second/stmt.
    let err1 = big_killer.handle_signal().unwrap_err();
    assert_eq!(err1.code(), 8176);
    let err2 = big_killer.handle_signal().unwrap_err();
    assert_eq!(err2.code(), 8176);
    let need_kill_lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_caller)
        .collect();
    assert_eq!(
        need_kill_lines,
        vec![
            "[WARN] [sqlkiller.rs:<LINE>] [\"global memory controller, NeedKill signal is received successfully\"] [conn=7002]"
        ],
        "rapid repeated checkpoints must throttle 8176 NeedKill WARN"
    );

    // 3e. Still running after 6s -> WARN #2 ("failed to kill the top-consumer in 6s"), no FinishResultSet yet.
    kill_sess_if_needed_with_stats(
        &mut s,
        bt,
        resident,
        sm.as_ref(),
        t_kill + Duration::from_secs(6),
        sql_start + Duration::from_secs(6),
        &history,
    );
    assert_eq!(finish_calls.load(Ordering::SeqCst), 0);
    assert!(sm.take_kills().is_empty());
    let fail6_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_caller(fail6_line.trim_end_matches('\n')),
        "[WARN] [server_memory_limit.rs:<LINE>] [\"global memory controller failed to kill the top-consumer in 6s\"] [conn=7002] [\"sql digest\"=abcd1234] [\"sql text\"=\"SELECT * FROM huge_tbl ORDER BY payload\"] [\"sql memory usage\"=209715200]"
    );

    // 3f. Still running at 60s (and >5s since last log at 6s): logs WARN #2 + WARN #3,
    //     calls ONLY FinishResultSet() (NO extra sm.kill!), then Succ: WARN #4!
    // Pass resident=0 so after Succ: we don't immediately start a second kill on the same tick.
    kill_sess_if_needed_with_stats(
        &mut s,
        bt,
        0,
        sm.as_ref(),
        t_kill + Duration::from_secs(60),
        sql_start + Duration::from_secs(60),
        &history,
    );
    assert_eq!(
        finish_calls.load(Ordering::SeqCst),
        1,
        "must call FinishResultSet() at >=60s"
    );
    assert!(
        sm.take_kills().is_empty(),
        "must NOT call extra sm.kill at 60s"
    );
    assert!(!IS_KILLING.load(Ordering::SeqCst));
    assert!(!s.is_killing);
    let force_lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_caller)
        .collect();
    assert_eq!(
        force_lines,
        vec![
            "[WARN] [server_memory_limit.rs:<LINE>] [\"global memory controller failed to kill the top-consumer in 60s\"] [conn=7002] [\"sql digest\"=abcd1234] [\"sql text\"=\"SELECT * FROM huge_tbl ORDER BY payload\"] [\"sql memory usage\"=209715200]",
            "[WARN] [server_memory_limit.rs:<LINE>] [\"global memory controller failed to kill the top-consumer in 60 seconds. Attempting to force close the executors.\"]",
            "[WARN] [server_memory_limit.rs:<LINE>] [\"global memory controller killed the top1 memory consumer successfully\"]",
        ]
    );

    // 3g. 50-slot MEMORY_USAGE_OPS_HISTORY ring buffer & 256-char SQL_TEXT truncation
    let ring = MemoryOpsHistoryManager::new();
    let long_sql = "S".repeat(400);
    for i in 1..=60u64 {
        let pi = ProcessInfo {
            id: i,
            user: "root".to_owned(),
            host: "10.0.0.1".to_owned(),
            port: "4000".to_owned(),
            db: "test".to_owned(),
            info: format!("{i}:{long_sql}"),
            digest: format!("d{i}"),
            ..Default::default()
        };
        ring.record_one(&pi, UNIX_EPOCH + Duration::from_secs(i), bt, resident);
    }
    let rows = ring.get_rows();
    assert_eq!(rows.len(), MEMORY_OPS_HISTORY_CAPACITY);
    assert_eq!(rows[0].process_id, 11);
    assert_eq!(rows[49].process_id, 60);
    assert_eq!(rows[0].ops, "SessionKill");
    assert_eq!(rows[0].client, "10.0.0.1:4000");
    assert_eq!(rows[0].sql_text.chars().count(), 256);

    MemUsageTop1Tracker.store(None);
    ServerMemoryLimitSessMinSize.store(old_min_size, Ordering::SeqCst);

    // ------------------------------------------------------------------
    // 4. Must-Fix #1: Real production Session transaction -> idle-in-txn
    //    `expensive_txn` (with `[sql=]`) + `ongoing_txn_duration` metric
    // ------------------------------------------------------------------
    struct DefaultGlobals;
    impl tidb_sessionctx::variable::session::GlobalVarAccessor for DefaultGlobals {
        fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_base::Error> {
            Ok(tidb_sessionctx::variable::get_sys_var(name)
                .map(|v| v.value.clone())
                .unwrap_or_default())
        }
        fn set_global_sys_var_only(
            &mut self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }
    struct MockTestStore;
    impl tidb_sessiontxn::sctx::Oracle for MockTestStore {
        fn get_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
            Box::pin(async { Ok(1) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
            Box::pin(async { Ok(1) })
        }
    }
    impl tidb_kv::kv::Storage for MockTestStore {
        fn begin<'a>(
            &'a self,
            _: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            unreachable!()
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            unreachable!()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }
    let mock_store = Arc::new(MockTestStore);
    let mut sess = tidb_session::Session::with_store(
        tidb_session::Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&mock_store) as Arc<dyn tidb_kv::kv::Storage>,
        mock_store,
    );
    sess.vars_mut().connection_id = 8801;
    sess.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        ..Default::default()
    });
    sess.vars_mut().current_db = "test".to_owned();
    // Initialize TransactionContext through production `prepare_txn_ctx` (sets `create_time`),
    // then mark `in_txn = true` and backdate the session's txn `create_time` by 610s (testing
    // the production `set_process_info` -> `ProcessInfo` -> `ExpensiveQueryHandle` pipeline
    // without hand-constructing `ProcessInfo.cur_txn_create_time`).
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(sess.core_mut().prepare_txn_ctx()).unwrap();
    assert!(
        sess.vars().state.txn_ctx.create_time.is_some(),
        "production prepare_txn_ctx must set TransactionContext.create_time"
    );
    let real_txn_start = now_sys - Duration::from_secs(610);
    sess.vars_mut().state.txn_ctx.start_ts = 470743179645681777;
    sess.vars_mut().state.txn_ctx.create_time = Some(real_txn_start);
    sess.vars_mut().set_in_txn(true);
    sess.core_mut()
        .set_process_info("", now_sys, tidb_base::mysql::ComSleep, 0);
    let prod_pi = sess
        .core()
        .show_process_info()
        .expect("production ProcessInfo");
    assert_eq!(prod_pi.cur_txn_create_time, Some(real_txn_start));
    assert_eq!(prod_pi.command, tidb_base::mysql::ComSleep);
    assert_eq!(prod_pi.info, "");

    let metric_before = tidb_metrics::ongoing_txn_duration_sample_count(false);
    sm.insert((*prod_pi).clone());
    let mut prod_eq_state = ExpensiveQueryRunState::default();
    eq.tick_once(
        &mut prod_eq_state,
        now_inst + Duration::from_secs(20),
        now_sys,
    );
    let prod_txn_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_caller(prod_txn_line.trim_end_matches('\n')),
        "[WARN] [expensive_query.rs:<LINE>] [expensive_txn] [cost_time=610s] [conn=8801] [user=root] [database=test] [txn_start_ts=470743179645681777] [mem_max=\"0 Bytes (0 Bytes)\"] [sql=] [session_alias=] [\"affected rows\"=0]"
    );
    let metric_after = tidb_metrics::ongoing_txn_duration_sample_count(false);
    assert_eq!(
        metric_after,
        metric_before + 1,
        "ongoing_txn_duration metric must be observed for production open txn"
    );
    sm.remove(8801);

    // ------------------------------------------------------------------
    // 5. Must-Fix #2: Real `ProcessInfoForLog::from_process_info` golden
    //    test with real `SyncExecDetails::cop_tasks_details()` + `stats`
    // ------------------------------------------------------------------
    let sync_details = Arc::new(tidb_execdetails::execdetails::SyncExecDetails::default());
    sync_details.merge_cop_exec_details(
        Some(&tidb_execdetails::execdetails::CopExecDetails {
            time_detail: tidb_execdetails::clientgo::TimeDetail {
                process_time: 2_000_000, // 2ms
                wait_time: 1_000_000,    // 1ms
                ..Default::default()
            },
            scan_detail: tidb_execdetails::clientgo::ScanDetail {
                total_keys: 100,
                processed_keys: 80,
                ..Default::default()
            },
            callee_address: "127.0.0.1:20160".to_owned(),
            ..Default::default()
        }),
        3_000_000, // 3ms cop_time
    );
    sync_details.merge_cop_exec_details(
        Some(&tidb_execdetails::execdetails::CopExecDetails {
            time_detail: tidb_execdetails::clientgo::TimeDetail {
                process_time: 4_000_000, // 4ms
                wait_time: 3_000_000,    // 3ms
                ..Default::default()
            },
            scan_detail: tidb_execdetails::clientgo::ScanDetail {
                total_keys: 200,
                processed_keys: 160,
                ..Default::default()
            },
            callee_address: "127.0.0.1:20161".to_owned(),
            ..Default::default()
        }),
        5_000_000, // 5ms cop_time
    );
    let cop_mem = new_tracker(LabelForSession, -1);
    cop_mem.consume(4096).unwrap();
    sm.insert(ProcessInfo {
        id: 8802,
        user: "root".to_owned(),
        host: "127.0.0.1".to_owned(),
        db: "test".to_owned(),
        command: tidb_base::mysql::ComQuery,
        time: SystemTime::now() - Duration::from_millis(20),
        cur_txn_start_ts: 123456,
        info: "SELECT * FROM sbtest1 ORDER BY k".to_owned(),
        redact_sql: "OFF".to_owned(),
        table_ids: vec![110],
        stats_info: "sbtest1:pseudo".to_owned(),
        mem_tracker: Some(cop_mem),
        sync_exec_details: Some(sync_details),
        ..Default::default()
    });
    eq.log_on_query_exceed_mem_quota(8802);
    let cop_line = String::from_utf8(sink.take()).unwrap();
    assert_eq!(
        normalize_cost_time(&normalize_caller(cop_line.trim_end_matches('\n'))),
        "[WARN] [expensive_query.rs:<LINE>] [\"memory exceeds quota\"] [cost_time=<COST>] [cop_time=0.008s] [process_time=0.006s] [wait_time=0.004s] [request_count=2] [total_keys=300] [process_keys=240] [num_cop_tasks=2] [process_avg_time=0.003s] [process_p90_time=0.004s] [process_max_time=0.004s] [process_max_addr=127.0.0.1:20161] [wait_avg_time=0.002s] [wait_p90_time=0.003s] [wait_max_time=0.003s] [wait_max_addr=127.0.0.1:20161] [stats=sbtest1:pseudo] [conn=8802] [user=root] [database=test] [table_ids=\"[110]\"] [txn_start_ts=123456] [mem_max=\"4096 Bytes (4 KB)\"] [sql=\"SELECT * FROM sbtest1 ORDER BY k\"] [session_alias=] [\"affected rows\"=0]"
    );
    sm.remove(8802);

    // ------------------------------------------------------------------
    // 6. Should-Fix #1: Invalid stored value in the 5 whitelisted globals
    //    logs Go's exact ERROR and preserves the previous atomic value
    // ------------------------------------------------------------------
    let prev_limit = tidb_memory::tracker::ServerMemoryLimit.swap(2 << 30, Ordering::SeqCst);
    let prev_text = tidb_memory::tracker::ServerMemoryLimitOriginText.load_full();
    let prev_min = tidb_memory::tracker::ServerMemoryLimitSessMinSize.load(Ordering::SeqCst);
    let prev_oom = tidb_sessionctx::variable::tidb_vars::OOMAction.load();
    let prev_tmp =
        tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(Ordering::SeqCst);
    let prev_qlen = tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(Ordering::SeqCst);

    tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| match name {
        "tidb_server_memory_limit" => Some("not-a-valid-size".to_owned()),
        "tidb_server_memory_limit_sess_min_size" => Some("not-a-number".to_owned()),
        _ => None,
    });
    assert_eq!(
        tidb_memory::tracker::ServerMemoryLimit.load(Ordering::SeqCst),
        2 << 30,
        "invalid tidb_server_memory_limit must preserve previous value"
    );
    assert_eq!(
        tidb_memory::tracker::ServerMemoryLimitSessMinSize.load(Ordering::SeqCst),
        prev_min,
        "invalid tidb_server_memory_limit_sess_min_size must preserve previous value"
    );
    let bad_var_lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_caller)
        .collect();
    assert_eq!(
        bad_var_lines.len(),
        2,
        "expected 2 ERROR logs: {bad_var_lines:?}"
    );
    assert!(
        bad_var_lines[0].starts_with(
            "[ERROR] [session.rs:<LINE>] [\"load global variable tidb_server_memory_limit error\"] [error="
        ),
        "unexpected line[0]: {}",
        bad_var_lines[0]
    );
    assert!(
        bad_var_lines[1].starts_with(
            "[ERROR] [session.rs:<LINE>] [\"load global variable tidb_server_memory_limit_sess_min_size error\"] [error="
        ),
        "unexpected line[1]: {}",
        bad_var_lines[1]
    );

    tidb_memory::tracker::ServerMemoryLimit.store(prev_limit, Ordering::SeqCst);
    tidb_memory::tracker::ServerMemoryLimitOriginText.store(prev_text);
    tidb_memory::tracker::ServerMemoryLimitSessMinSize.store(prev_min, Ordering::SeqCst);
    tidb_sessionctx::variable::tidb_vars::OOMAction.store(prev_oom);
    tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.store(prev_tmp, Ordering::SeqCst);
    tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.store(prev_qlen, Ordering::SeqCst);

    // ------------------------------------------------------------------
    // 7. Fix 2 (#569 E2E): Post-free jemalloc retained RSS does NOT cause
    //    false 8176 kills or 5s warning spam when `heap_inuse` (`allocated`)
    //    has dropped back below `tidb_server_memory_limit`
    // ------------------------------------------------------------------
    let baseline = tidb_memory::memstats::force_read_mem_stats();
    let limit_bt = baseline.heap_inuse + (32 << 20); // baseline + 32 MiB

    // Allocate a 64 MiB spike (> limit_bt) and touch every page so jemalloc allocates & commits it.
    let mut spike = vec![0u8; 64 << 20];
    for i in (0..spike.len()).step_by(4096) {
        spike[i] = (i & 0xff) as u8;
    }
    std::hint::black_box(&spike);
    let peak = tidb_memory::memstats::force_read_mem_stats();
    assert!(
        peak.heap_inuse > limit_bt,
        "peak jemalloc allocated ({}) must exceed limit ({limit_bt})",
        peak.heap_inuse
    );

    // Free the spike and refresh stats: `heap_inuse` (`allocated`) drops below `limit_bt`
    // immediately even if jemalloc retains dirty/muzzy pages in `sys` (`resident`).
    drop(spike);
    let post_free = tidb_memory::memstats::force_read_mem_stats();
    assert!(
        post_free.heap_inuse < limit_bt,
        "post-free jemalloc allocated ({}) must drop below limit ({limit_bt}) (sys={})",
        post_free.heap_inuse,
        post_free.sys
    );

    // Register a moderate active session (> 128 MiB tracked usage) as Top1 and tick the
    // production `kill_sess_if_needed` (which reads `read_mem_stats().heap_inuse`).
    let mod_killer = SqlKiller::new();
    mod_killer.conn_id.store(9901, Ordering::SeqCst);
    let mod_root = new_tracker(LabelForSession, -1);
    mod_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    mod_root.session_id.store(9901, Ordering::SeqCst);
    mod_root.set_killer(Some(Arc::clone(&mod_killer)));
    mod_root.consume(150 << 20).unwrap();
    MemUsageTop1Tracker.store(Some(Arc::clone(&mod_root)));
    sm.insert(ProcessInfo {
        id: 9901,
        user: "root".to_owned(),
        host: "127.0.0.1".to_owned(),
        db: "test".to_owned(),
        command: tidb_base::mysql::ComQuery,
        time: SystemTime::now(),
        info: "SELECT * FROM moderate_tbl ORDER BY id".to_owned(),
        mem_tracker: Some(Arc::clone(&mod_root)),
        ..Default::default()
    });

    let kills_before = SESSION_KILL_TOTAL.load(Ordering::SeqCst);
    let mut post_free_state = SessionToBeKilled::default();
    for _ in 0..3 {
        tidb_session::server_memory_limit::kill_sess_if_needed(
            &mut post_free_state,
            limit_bt,
            sm.as_ref(),
        );
    }
    assert_eq!(
        mod_killer.get_kill_signal(),
        0,
        "post-free moderate query must NOT receive a false 8176 kill"
    );
    assert_eq!(
        SESSION_KILL_TOTAL.load(Ordering::SeqCst),
        kills_before,
        "SESSION_KILL_TOTAL must not increment after spike is freed"
    );
    assert!(
        sink.take().is_empty(),
        "must emit zero servermemorylimit warnings when live allocated heap is below limit"
    );
    MemUsageTop1Tracker.store(None);
    sm.remove(9901);
}
