//! Whole-line golden log parity and behavioral integration tests for `#542` Parts 2 & 3:
//! - `ExpensiveQueryHandle`: `"memory exceeds quota"` (sample 2), `"expensive_query during bootstrap phase"`,
//!   silent return when `sm.is_some()` & conn missing, `"expensive_query"` (sample 1),
//!   `"expensive_txn"`, `"execution timeout, kill it"` (exact 3 fields, unconditional kill).
//! - `ServerMemoryLimitHandle`: all 5 WARN messages, `128 MiB` threshold, `Top1 == None` branch,
//!   `8176` kill, 60s `FinishResultSet()` (no extra `sm.kill`), and 50-slot `MEMORY_USAGE_OPS_HISTORY`.
//! - `SqlKiller`: `8176` `NeedKill` WARN exact format + per-statement/per-second throttling.
//!
//! Dedicated integration test binary so it exclusively owns the global `tidb_log::MemorySink`.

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
}
