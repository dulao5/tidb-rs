//! Expensive query monitoring and OOM memory-exceeded log formatting.
//!
//! go-file: pkg/util/expensivequery/expensivequery.go
//! go-file: pkg/util/util.go
//!
//! Aligns byte-for-byte with Go TiDB v8.5.8 `util.GenLogFields` (14-field order),
//! `expensive_query`, and `memory exceeds quota` (`specs/D00.3-logging/spec.md` §4.4).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwapOption;
use tidb_base::gostd::strconv::format_float;
use tidb_base::structured_log::{LogField, LogLevel, LogRecord, LogTarget};
use tidb_execdetails::execdetails::{
    CopTasksDetails, ExecDetails, LogField as ExecLogField, LogValue as ExecLogValue,
};
use tidb_log::{OwnedLogField, OwnedLogValue};
use tidb_memory::tracker::format_bytes;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::tidb_vars::{
    ExpensiveQueryTimeThreshold, ExpensiveTxnTimeThreshold,
};

/// Default SQL truncation length for `util.GenLogFields` (`bigIntMaxLen = 8192`).
pub const EXPENSIVE_QUERY_SQL_MAX_LEN: usize = 8192;

/// Snapshot of process/statement metadata consumed by [`gen_log_fields`].
#[derive(Clone, Debug, Default)]
pub struct ProcessInfoForLog {
    pub conn_id: u64,
    pub user: String,
    pub db: String,
    /// Table IDs accessed by the statement (Go preserves duplicates, e.g. `[100,100,200]`).
    pub table_ids: Vec<i64>,
    pub index_names: Vec<String>,
    pub txn_start_ts: u64,
    /// Maximum memory bytes tracked (`None` omits `mem_max`).
    pub mem_max_bytes: Option<i64>,
    /// Pre-formatted stats summary (e.g. `"big:pseudo"` or `"t:123"`).
    pub stats_info: String,
    /// SQL text (normalized / redacted by caller; raw `\n` is preserved per Go `GenLogFields`).
    pub sql: String,
    pub session_alias: String,
    pub affected_rows: u64,
    pub exec_details: Option<ExecDetails>,
    pub cop_tasks: Option<CopTasksDetails>,
}

/// Build the exact 14-section field list of Go `util.GenLogFields(costTime, info, true)`.
///
/// Field order (optional sections omitted when empty/zero):
/// 1. `cost_time` (always: `strconv.FormatFloat(costTime.Seconds(), 'f', -1, 64) + "s"`)
/// 2. `ExecDetails::to_zap_fields` (`cop_time`, `process_time`, `wait_time`, `backoff_time`,
///    stringified `request_count`, `total_keys`, `process_keys`, ...)
/// 3. `CopTasksDetails::to_zap_fields` (`num_cop_tasks`, `process_{avg,p90,max}_time`,
///    `process_max_addr`, `wait_{avg,p90,max}_time`, `wait_max_addr`)
/// 4. `stats`
/// 5. `conn` (when `conn_id != 0`)
/// 6. `user`
/// 7. `database`
/// 8. `table_ids` (preserves duplicates, e.g. `"[100,100,200]"`)
/// 9. `index_names`
/// 10. `txn_start_ts` (always)
/// 11. `mem_max` (when `Some`, `"<N> Bytes (<memory.FormatBytes(N)>)"`)
/// 12. `sql` (preserves `\n`, truncates at `max_sql_len` with `" len(<total>)"`)
/// 13. `session_alias` (always)
/// 14. `"affected rows"` (always)
// go: pkg/util/util.go GenLogFields L2 (takes ProcessInfoForLog snapshot + tidb_execdetails::ExecDetails)
pub fn gen_log_fields(
    cost_time: Duration,
    info: &ProcessInfoForLog,
    max_sql_len: usize,
) -> Vec<OwnedLogField> {
    let mut fields = Vec::with_capacity(24);

    // 1. cost_time: Go pkg/util/util.go:108 `strconv.FormatFloat(costTime.Seconds(), 'f', -1, 64) + "s"`.
    let cost_s = format!("{}s", format_float(cost_time.as_secs_f64(), b'f', -1, 64));
    fields.push(OwnedLogField::string("cost_time", cost_s));

    // 2. ExecDetails::to_zap_fields (keeps request_count/total_keys/process_keys as strings)
    if let Some(detail) = &info.exec_details {
        for f in detail.to_zap_fields() {
            fields.push(convert_exec_field(f));
        }
    }

    // 3. CopTasksDetails::to_zap_fields
    if let Some(cop) = &info.cop_tasks
        && cop.num_cop_tasks > 0
    {
        for f in CopTasksDetails::to_zap_fields(Some(cop)) {
            fields.push(convert_exec_field(f));
        }
    }

    // 4. stats
    if !info.stats_info.is_empty() {
        fields.push(OwnedLogField::string("stats", &info.stats_info));
    }

    // 5. conn
    if info.conn_id != 0 {
        fields.push(OwnedLogField::u64("conn", info.conn_id));
    }

    // 6. user
    if !info.user.is_empty() {
        fields.push(OwnedLogField::string("user", &info.user));
    }

    // 7. database
    if !info.db.is_empty() {
        fields.push(OwnedLogField::string("database", &info.db));
    }

    // 8. table_ids (Go preserves duplicates, formatted as "[id1,id2,...]")
    if !info.table_ids.is_empty() {
        let mut s = String::from("[");
        for (i, id) in info.table_ids.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&id.to_string());
        }
        s.push(']');
        fields.push(OwnedLogField::string("table_ids", s));
    }

    // 9. index_names
    if !info.index_names.is_empty() {
        let mut s = String::from("[");
        for (i, idx) in info.index_names.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(idx);
        }
        s.push(']');
        fields.push(OwnedLogField::string("index_names", s));
    }

    // 10. txn_start_ts
    fields.push(OwnedLogField::u64("txn_start_ts", info.txn_start_ts));

    // 11. mem_max: Go pkg/util/util.go:152 `fmt.Sprintf("%v Bytes (%v)", memMax, memory.FormatBytes(memMax))`
    if let Some(mem) = info.mem_max_bytes {
        let formatted = format!("{mem} Bytes ({})", format_bytes(mem));
        fields.push(OwnedLogField::string("mem_max", formatted));
    }

    // 12. sql (always emitted even when empty per Go pkg/util/util.go:164; preserves raw \n;
    // truncates at max_sql_len with " len(<total>)")
    let sql_str = truncate_expensive_sql(&info.sql, max_sql_len);
    fields.push(OwnedLogField::string("sql", sql_str));

    // 13. session_alias
    fields.push(OwnedLogField::string("session_alias", &info.session_alias));

    // 14. "affected rows"
    fields.push(OwnedLogField::u64("affected rows", info.affected_rows));

    fields
}

fn convert_exec_field(f: ExecLogField) -> OwnedLogField {
    let value = match f.value {
        ExecLogValue::String(s) => OwnedLogValue::Str(s),
        ExecLogValue::Int(n) => OwnedLogValue::I64(n),
    };
    OwnedLogField { key: f.key, value }
}

fn truncate_expensive_sql(sql: &str, max_len: usize) -> String {
    if max_len == 0 || sql.len() <= max_len {
        return sql.to_owned();
    }
    let mut end = max_len;
    while end > 0 && !sql.is_char_boundary(end) {
        end -= 1;
    }
    format!("{} len({})", &sql[..end], sql.len())
}

impl ProcessInfoForLog {
    /// Constructs a [`ProcessInfoForLog`] snapshot from a live [`ProcessInfo`] (matching Go
    /// `pkg/util/util.go:101-168`).
    // go-part: pkg/util/util.go GenLogFields
    pub fn from_process_info(info: &ProcessInfo) -> Self {
        let sql = if info.info.is_empty() {
            String::new()
        } else {
            tidb_parser::normalize(&info.info, &info.redact_sql)
        };
        let exec_details = info
            .sync_exec_details
            .as_ref()
            .map(|d| d.get_exec_details())
            .or_else(|| info.stmt_ctx.as_ref().map(|sc| sc.get_exec_details()));
        let cop_tasks = info
            .sync_exec_details
            .as_ref()
            .and_then(|d| d.cop_tasks_details())
            .or_else(|| {
                info.stmt_ctx
                    .as_ref()
                    .and_then(|sc| sc.sync_exec_details.cop_tasks_details())
            });
        let affected_rows = info
            .stmt_ctx
            .as_ref()
            .map_or(info.affected_rows, |sc| sc.affected_rows());
        Self {
            conn_id: info.id,
            user: info.user.clone(),
            db: info.db.clone(),
            table_ids: info.table_ids.clone(),
            index_names: info.index_names.clone(),
            txn_start_ts: info.cur_txn_start_ts,
            mem_max_bytes: info.mem_tracker.as_ref().map(|t| t.max_consumed()),
            stats_info: info.stats_info.clone(),
            sql,
            session_alias: info.session_alias.clone(),
            affected_rows,
            exec_details,
            cop_tasks,
        }
    }
}

struct SmSlot(Arc<dyn SessionManager>);

/// Per-tick state carried by [`ExpensiveQueryHandle::run`] (exposed for deterministic unit tests).
#[derive(Default)]
pub struct ExpensiveQueryRunState {
    pub last_metric_time: Option<Instant>,
}

/// Handler for the 100ms expensive-query / `max_execution_time` watchdog and OOM quota logging
/// (Go `expensivequery.Handle`).
#[derive(Default)]
pub struct ExpensiveQueryHandle {
    sm: ArcSwapOption<SmSlot>,
}

impl ExpensiveQueryHandle {
    /// Builds a new expensive query handler (Go `NewExpensiveQueryHandle`).
    // go: pkg/util/expensivequery/expensivequery.go NewExpensiveQueryHandle L2 (exit signal passed to run() as watch::Receiver<bool>)
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Sets the `SessionManager` used to inspect active sessions (Go `Handle.SetSessionManager`).
    // go: pkg/util/expensivequery/expensivequery.go Handle.SetSessionManager L1
    pub fn set_session_manager(&self, sm: Arc<dyn SessionManager>) -> &Self {
        self.sm.store(Some(Arc::new(SmSlot(sm))));
        self
    }

    /// Returns the currently installed `SessionManager`, if any.
    pub fn session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.sm.load_full().map(|slot| Arc::clone(&slot.0))
    }

    /// Runs the 100ms expensive query / transaction / `max_execution_time` monitor loop until
    /// `exit_rx` signals `true` (Go `Handle.Run`).
    // go: pkg/util/expensivequery/expensivequery.go Handle.Run L2 (omits auto-analyze and runaway checker)
    pub async fn run(&self, mut exit_rx: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(Duration::from_millis(100));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut state = ExpensiveQueryRunState::default();
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.tick_once(&mut state, Instant::now(), SystemTime::now());
                }
                res = exit_rx.changed() => {
                    if res.is_err() || *exit_rx.borrow() {
                        return;
                    }
                }
            }
        }
    }

    /// Executes one 100ms check cycle over `sm.show_process_list()`.
    // go-part: pkg/util/expensivequery/expensivequery.go Handle.Run
    pub fn tick_once(
        &self,
        state: &mut ExpensiveQueryRunState,
        now_inst: Instant,
        now_sys: SystemTime,
    ) {
        let Some(sm) = self.session_manager() else {
            return;
        };
        let threshold = ExpensiveQueryTimeThreshold.load(Ordering::SeqCst);
        let txn_threshold = ExpensiveTxnTimeThreshold.load(Ordering::SeqCst);
        let need_metrics = match state.last_metric_time {
            None => {
                state.last_metric_time = Some(now_inst);
                true
            }
            Some(last) if now_inst.duration_since(last) > Duration::from_secs(15) => {
                state.last_metric_time = Some(now_inst);
                true
            }
            Some(_) => false,
        };
        let logger = tidb_base::structured_log::logger();
        let process_list = sm.show_process_list();
        for info in process_list.values() {
            if info.cur_txn_start_ts != 0
                && let Some(create_time) = info.cur_txn_create_time
            {
                let txn_cost_time = now_sys
                    .duration_since(create_time)
                    .unwrap_or(Duration::ZERO);
                if txn_cost_time >= Duration::from_secs(txn_threshold) {
                    if need_metrics {
                        tidb_metrics::observe_ongoing_txn_duration(
                            info.in_restricted_sql,
                            txn_cost_time.as_secs_f64(),
                        );
                    }
                    let should_log_txn = info.expensive_txn_log_time.load().is_none_or(|t| {
                        now_sys.duration_since(t).unwrap_or(Duration::ZERO)
                            > Duration::from_secs(600)
                    });
                    if should_log_txn && logger.level() <= LogLevel::Warn {
                        let for_log = ProcessInfoForLog::from_process_info(info);
                        log_expensive_query_with_msg(txn_cost_time, &for_log, "expensive_txn");
                        info.expensive_txn_log_time.store(Some(now_sys));
                    }
                }
            }
            if info.info.is_empty() {
                continue;
            }
            let cost_time = now_sys.duration_since(info.time).unwrap_or(Duration::ZERO);
            let should_log_query = info.expensive_log_time.load().is_none_or(|t| {
                now_sys.duration_since(t).unwrap_or(Duration::ZERO) > Duration::from_secs(60)
            });
            if should_log_query
                && cost_time >= Duration::from_secs(threshold)
                && logger.level() <= LogLevel::Warn
            {
                let for_log = ProcessInfoForLog::from_process_info(info);
                log_expensive_query_with_msg(cost_time, &for_log, "expensive_query");
                info.expensive_log_time.store(Some(now_sys));
            }
            if info.max_execution_time > 0
                && cost_time > Duration::from_millis(info.max_execution_time)
            {
                let max_exec = Duration::from_millis(info.max_execution_time);
                let pi_str = info.summary_string();
                tidb_base::log_warn!(
                    "execution timeout, kill it",
                    "costTime" => cost_time,
                    "maxExecutionTime" => max_exec,
                    "processInfo" => pi_str.as_str(),
                );
                sm.kill(info.id, true, true, false);
            }
            // log-skip: Handle.Run:104 auto analyze is not ported on the read-only node
            if let Some(checker) = &info.runaway_checker {
                let (cause, kill) = checker.check_rule_kill_action();
                if kill {
                    let pi_str = info.summary_string();
                    tidb_base::log_warn!(
                        "runaway query timeout",
                        "costTime" => cost_time,
                        "groupName" => info.resource_group_name.as_str(),
                        "exceedCause" => cause.as_str(),
                        "processInfo" => pi_str.as_str(),
                    );
                    sm.kill(info.id, true, false, true);
                }
            }
        }
    }

    /// Prints a log when memory usage of `conn_id` exceeds its memory quota
    /// (Go `Handle.LogOnQueryExceedMemQuota`, `expensivequery.go:126-145`).
    // go-part: pkg/util/expensivequery/expensivequery.go Handle.LogOnQueryExceedMemQuota
    pub fn log_on_query_exceed_mem_quota(&self, conn_id: u64) {
        let sm = self.session_manager();
        log_on_query_exceed_mem_quota_with_sm(sm.as_deref(), conn_id);
    }
}

/// Emits `[WARN]` with [`gen_log_fields`] and message `msg` (`"expensive_query"`,
/// `"expensive_txn"`, or `"memory exceeds quota"`).
// go: pkg/util/expensivequery/expensivequery.go logExpensiveQuery L1
pub fn log_expensive_query_with_msg(cost_time: Duration, info: &ProcessInfoForLog, msg: &str) {
    let logger = tidb_base::structured_log::logger();
    if logger.level() > LogLevel::Warn {
        return;
    }
    let owned = gen_log_fields(cost_time, info, EXPENSIVE_QUERY_SQL_MAX_LEN);
    let borrowed: Vec<LogField<'_>> = owned.iter().map(OwnedLogField::as_field).collect();
    logger.log(&LogRecord {
        target: LogTarget::Main,
        level: LogLevel::Warn,
        logger_name: "",
        file: file!(),
        line: line!(),
        msg,
        fields: &borrowed,
    });
}

/// Emit `[WARN] [expensive_query]` with [`gen_log_fields`], gated on `logger().level() <= Warn`
/// before constructing fields (Go `expensivequery.go:92-95`).
// go-part: pkg/util/expensivequery/expensivequery.go logExpensiveQuery
pub fn log_expensive_query(cost_time: Duration, info: &ProcessInfoForLog) {
    log_expensive_query_with_msg(cost_time, info, "expensive_query");
}

/// Go `Handle.LogOnQueryExceedMemQuota` (`expensivequery.go:126-145`):
/// 1. Returns immediately when `logger().level() > LogLevel::Warn`.
/// 2. When `sm` is `None` (bootstrap phase), emits `[INFO] "expensive_query during bootstrap phase" ["conn"=conn_id]`.
/// 3. When `sm` is `Some` and `sm.get_process_info(conn_id)` is `None`, returns silently with NO log.
/// 4. Otherwise emits `[WARN] ["memory exceeds quota"]` with exact 14-section fields.
// go: pkg/util/expensivequery/expensivequery.go Handle.LogOnQueryExceedMemQuota L1
pub fn log_on_query_exceed_mem_quota_with_sm(sm: Option<&dyn SessionManager>, conn_id: u64) {
    let logger = tidb_base::structured_log::logger();
    if logger.level() > LogLevel::Warn {
        return;
    }
    let Some(sm) = sm else {
        tidb_base::log_info!("expensive_query during bootstrap phase", "conn" => conn_id);
        return;
    };
    let Some(info) = sm.get_process_info(conn_id) else {
        return;
    };
    let cost_time = SystemTime::now()
        .duration_since(info.time)
        .unwrap_or(Duration::ZERO);
    let for_log = ProcessInfoForLog::from_process_info(&info);
    log_expensive_query_with_msg(cost_time, &for_log, "memory exceeds quota");
}

/// Emit `[WARN] ["memory exceeds quota"]` directly from a pre-built [`ProcessInfoForLog`] snapshot
/// (test / formatting helper; production OOM hooks use [`log_on_query_exceed_mem_quota_with_sm`]).
// glue: direct ProcessInfoForLog formatter for golden log parity tests
pub fn log_on_query_exceed_mem_quota(
    conn_id: u64,
    cost_time: Duration,
    info: Option<&ProcessInfoForLog>,
) {
    let logger = tidb_base::structured_log::logger();
    if logger.level() > LogLevel::Warn {
        return;
    }
    let Some(info) = info else {
        tidb_base::log_info!("expensive_query during bootstrap phase", "conn" => conn_id);
        return;
    };
    log_expensive_query_with_msg(cost_time, info, "memory exceeds quota");
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_execdetails::clientgo::ScanDetail;
    use tidb_execdetails::execdetails::{CopTasksDetails, ExecDetails};

    #[test]
    fn gen_log_fields_matches_go_14_field_order_and_json_types() {
        let detail = ExecDetails {
            cop_time: 204_207, // 0.000204207s
            request_count: 1,
            scan_detail: Some(Box::new(ScanDetail {
                total_keys: 10,
                processed_keys: 8,
                ..ScanDetail::default()
            })),
            ..ExecDetails::default()
        };
        let cop = CopTasksDetails {
            num_cop_tasks: 1,
            max_process_address: "store1".to_owned(),
            max_wait_address: "store1".to_owned(),
            ..CopTasksDetails::default()
        };
        let info = ProcessInfoForLog {
            conn_id: 2097176,
            user: "root".to_owned(),
            db: "test".to_owned(),
            table_ids: vec![100, 100, 200], // duplicates preserved per Go
            index_names: vec!["idx_k".to_owned()],
            txn_start_ts: 470743179645681664,
            mem_max_bytes: Some(2146),
            stats_info: "big:pseudo".to_owned(),
            sql: "SELECT\n  1\nFROM t".to_owned(),
            session_alias: String::new(),
            affected_rows: 0,
            exec_details: Some(detail),
            cop_tasks: Some(cop),
        };
        let fields = gen_log_fields(Duration::from_nanos(10_043_440_202), &info, 8192);
        let keys: Vec<&str> = fields.iter().map(|f| f.key.as_str()).collect();
        // Verify exact section ordering: cost_time -> execdetails -> cop_tasks -> stats -> conn
        // -> user -> database -> table_ids -> index_names -> txn_start_ts -> mem_max -> sql
        // -> session_alias -> "affected rows".
        assert_eq!(keys[0], "cost_time");
        assert!(keys.contains(&"cop_time"));
        assert!(keys.contains(&"request_count"));
        assert!(keys.contains(&"num_cop_tasks"));
        let tail_start = keys.iter().position(|k| *k == "stats").unwrap();
        assert_eq!(
            &keys[tail_start..],
            &[
                "stats",
                "conn",
                "user",
                "database",
                "table_ids",
                "index_names",
                "txn_start_ts",
                "mem_max",
                "sql",
                "session_alias",
                "affected rows",
            ]
        );
        // Verify stringified request_count/total_keys/process_keys (Go JSON string parity).
        let req_cnt = fields.iter().find(|f| f.key == "request_count").unwrap();
        assert_eq!(req_cnt.value, OwnedLogValue::Str("1".to_owned()));
        // Verify duplicate table_ids preserved.
        let tids = fields.iter().find(|f| f.key == "table_ids").unwrap();
        assert_eq!(tids.value, OwnedLogValue::Str("[100,100,200]".to_owned()));
        // Verify mem_max human formatting and raw \n preserved in sql.
        let mem = fields.iter().find(|f| f.key == "mem_max").unwrap();
        assert_eq!(
            mem.value,
            OwnedLogValue::Str("2146 Bytes (2.10 KB)".to_owned())
        );
        let sql_f = fields.iter().find(|f| f.key == "sql").unwrap();
        assert_eq!(
            sql_f.value,
            OwnedLogValue::Str("SELECT\n  1\nFROM t".to_owned())
        );

        // Verify cost_time uses seconds float (not µs/ms) matching Go pkg/util/util.go:108.
        let sub_ms = gen_log_fields(Duration::from_nanos(197_248), &info, 8192);
        assert_eq!(
            sub_ms[0].value,
            OwnedLogValue::Str("0.000197248s".to_owned())
        );
        // Verify 1024 boundary uses memory::format_bytes (> 1024 -> KB, <= 1024 -> Bytes).
        let exact_kb = ProcessInfoForLog {
            mem_max_bytes: Some(1024),
            ..ProcessInfoForLog::default()
        };
        let kb_fields = gen_log_fields(Duration::from_millis(1), &exact_kb, 8192);
        let kb_mem = kb_fields.iter().find(|f| f.key == "mem_max").unwrap();
        assert_eq!(
            kb_mem.value,
            OwnedLogValue::Str("1024 Bytes (1024 Bytes)".to_owned())
        );

        // Verify SQL truncation at max_sql_len with " len(<total>)".
        let long_info = ProcessInfoForLog {
            sql: "SELECT 1234567890".to_owned(),
            ..ProcessInfoForLog::default()
        };
        let trunc = gen_log_fields(Duration::from_millis(1), &long_info, 10);
        let trunc_sql = trunc.iter().find(|f| f.key == "sql").unwrap();
        assert_eq!(
            trunc_sql.value,
            OwnedLogValue::Str("SELECT 123 len(17)".to_owned())
        );
    }

    fn normalize_ts_and_caller(line: &str) -> String {
        let mut s = line.trim_end_matches('\n').to_owned();
        if s.starts_with('[')
            && let Some(end) = s.find(']')
            && end == 31
        {
            s.replace_range(1..end, "<TS>");
        }
        if let Some(lvl_end) = s.find("] [").and_then(|i| {
            let rest = &s[i + 3..];
            rest.find("] [").map(|j| i + 3 + j + 3)
        }) && let Some(caller_end) = s[lvl_end..].find(']')
        {
            let caller = &s[lvl_end..lvl_end + caller_end];
            if caller.contains(':') && !caller.contains(' ') {
                s.replace_range(lvl_end..lvl_end + caller_end, "<CALLER>");
            }
        }
        s
    }

    /// The lines about connection `conn`: the logger belongs to the process, so tests running at
    /// the same time write to it too.
    fn lines_of(conn: u64, sink: &tidb_log::MemorySink) -> String {
        let text = String::from_utf8(sink.take()).unwrap();
        let conn = format!("[conn={conn}]");
        text.split_inclusive('\n')
            .filter(|l| l.contains(&conn))
            .collect()
    }

    static LOG_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    #[test]
    fn log_expensive_query_and_oom_match_go_golden_samples_byte_for_byte() {
        let _log_guard = LOG_TEST_LOCK.lock();
        let sink = tidb_log::MemorySink::new();
        let cfg = tidb_base::config::LogConfig {
            level: "warn".to_owned(),
            format: "text".to_owned(),
            disable_timestamp: false,
            disable_error_verbose: true,
            ..tidb_base::config::LogConfig::default()
        };
        tidb_log::init_logger_with_sinks(
            &cfg,
            "",
            std::sync::Arc::clone(&sink) as std::sync::Arc<dyn tidb_log::LogSink>,
            None,
        )
        .unwrap();

        // Spec §4.4 Golden Sample 1: expensive_query (exact whole-line Go v8.5.8 comparison).
        let sample1_info = ProcessInfoForLog {
            conn_id: 2097176,
            user: "root".to_owned(),
            db: String::new(),
            table_ids: vec![112],
            index_names: Vec::new(),
            txn_start_ts: 470743179645681664,
            mem_max_bytes: Some(2146),
            stats_info: "big:pseudo".to_owned(),
            sql: "SELECT\n  COUNT(*),\n  SUM(b1.id + SLEEP(1.25 + b1.id * 0.0))\nFROM test.big b1"
                .to_owned(),
            session_alias: String::new(),
            affected_rows: 0,
            exec_details: Some(ExecDetails {
                cop_time: 204_207,
                request_count: 1,
                ..ExecDetails::default()
            }),
            cop_tasks: Some(CopTasksDetails {
                num_cop_tasks: 1,
                max_process_address: "store1".to_owned(),
                max_wait_address: "store1".to_owned(),
                ..CopTasksDetails::default()
            }),
        };
        log_expensive_query(Duration::from_nanos(10_043_440_202), &sample1_info);
        let line1 = lines_of(2097176, &sink);
        let go_sample1 = "[2026/11/27 01:25:30.249 +00:00] [WARN] [expensivequery.go:153] \
            [expensive_query] [cost_time=10.043440202s] [cop_time=0.000204207s] \
            [request_count=1] [num_cop_tasks=1] [process_avg_time=0s] [process_p90_time=0s] \
            [process_max_time=0s] [process_max_addr=store1] [wait_avg_time=0s] \
            [wait_p90_time=0s] [wait_max_time=0s] [wait_max_addr=store1] [stats=big:pseudo] \
            [conn=2097176] [user=root] [table_ids=\"[112]\"] [txn_start_ts=470743179645681664] \
            [mem_max=\"2146 Bytes (2.10 KB)\"] \
            [sql=\"SELECT\\n  COUNT(*),\\n  SUM(b1.id + SLEEP(1.25 + b1.id * 0.0))\\nFROM test.big b1\"] \
            [session_alias=] [\"affected rows\"=0]";
        assert_eq!(
            normalize_ts_and_caller(&line1),
            normalize_ts_and_caller(go_sample1)
        );

        // Spec §4.4 Golden Sample 2: memory exceeds quota (exact whole-line Go v8.5.8 comparison).
        let sample2_info = ProcessInfoForLog {
            conn_id: 2097198,
            user: "root".to_owned(),
            txn_start_ts: 0,
            mem_max_bytes: Some(2032),
            sql: "WITH RECURSIVE cte(n, s) AS (SELECT 1, REPEAT('x', 2048) UNION ALL \
                  SELECT n + 1, CONCAT(s, REPEAT('x', 2048)) FROM cte WHERE n < 64) \
                  SELECT COUNT(*), MAX(LENGTH(s)) FROM cte"
                .to_owned(),
            session_alias: String::new(),
            affected_rows: 0,
            ..ProcessInfoForLog::default()
        };
        log_on_query_exceed_mem_quota(2097198, Duration::from_nanos(197_248), Some(&sample2_info));
        let line2 = lines_of(2097198, &sink);
        let go_sample2 = "[2026/11/27 01:22:45.887 +00:00] [WARN] [expensivequery.go:153] \
            [\"memory exceeds quota\"] [cost_time=0.000197248s] [conn=2097198] [user=root] \
            [txn_start_ts=0] [mem_max=\"2032 Bytes (1.98 KB)\"] \
            [sql=\"WITH RECURSIVE cte(n, s) AS (SELECT 1, REPEAT('x', 2048) UNION ALL \
            SELECT n + 1, CONCAT(s, REPEAT('x', 2048)) FROM cte WHERE n < 64) \
            SELECT COUNT(*), MAX(LENGTH(s)) FROM cte\"] \
            [session_alias=] [\"affected rows\"=0]";
        assert_eq!(
            normalize_ts_and_caller(&line2),
            normalize_ts_and_caller(go_sample2)
        );

        // Level > Warn suppresses both without building fields.
        tidb_log::set_level("error").unwrap();
        log_expensive_query(Duration::from_secs(10), &sample1_info);
        log_on_query_exceed_mem_quota(2097198, Duration::from_secs(10), Some(&sample2_info));
        let text = String::from_utf8(sink.take()).unwrap();
        assert!(!text.contains("[conn=2097176]"), "{text}");
        assert!(!text.contains("[conn=2097198]"), "{text}");
        tidb_log::set_level("info").unwrap();
    }

    #[test]
    fn runaway_checker_kill_action_triggers_runaway_kill_on_tick() {
        let _log_guard = LOG_TEST_LOCK.lock();
        use std::collections::HashMap;
        use tidb_kv::copr::{RunawayAction, RunawayChecker, RunawayCopRequestMut};
        use tidb_sessionctx::session_mgr::ProcessInfo;

        #[derive(Debug)]
        struct KillChecker(bool);
        impl RunawayChecker for KillChecker {
            fn before_executor(&self) -> Result<String, tidb_base::Error> {
                Ok(String::new())
            }
            fn before_cop_request(
                &self,
                _req: &mut RunawayCopRequestMut<'_>,
            ) -> Result<(), tidb_base::Error> {
                Ok(())
            }
            fn check_thresholds(
                &self,
                _ru_details: Option<&tidb_execdetails::clientgo::RUDetails>,
                _process_keys: i64,
                _err: Option<&tidb_base::Error>,
            ) -> Result<(), tidb_base::Error> {
                Ok(())
            }
            fn check_action(&self) -> RunawayAction {
                RunawayAction::Kill
            }
            fn check_rule_kill_action(&self) -> (String, bool) {
                if self.0 {
                    ("ElapsedTime exceeded".to_owned(), true)
                } else {
                    (String::new(), false)
                }
            }
            fn reset_total_processed_keys(&self) {}
        }

        struct FakeSM {
            procs: HashMap<u64, Arc<ProcessInfo>>,
            kills: parking_lot::Mutex<Vec<(u64, bool, bool, bool)>>,
        }
        impl SessionManager for FakeSM {
            fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
                self.procs.clone()
            }
            fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
                self.procs.get(&id).cloned()
            }
            fn kill(&self, id: u64, query: bool, max_exec: bool, runaway: bool) {
                self.kills.lock().push((id, query, max_exec, runaway));
            }
            fn kill_all_connections(&self) {}
            fn server_id(&self) -> u64 {
                1
            }
        }

        let mut procs = HashMap::new();
        procs.insert(
            77,
            Arc::new(ProcessInfo {
                id: 77,
                info: "SELECT SLEEP(10)".to_owned(),
                resource_group_name: "rg_kill".to_owned(),
                time: SystemTime::now() - Duration::from_secs(2),
                runaway_checker: Some(Arc::new(KillChecker(true))),
                ..ProcessInfo::default()
            }),
        );
        procs.insert(
            78,
            Arc::new(ProcessInfo {
                id: 78,
                info: "SELECT 1".to_owned(),
                resource_group_name: "rg_ok".to_owned(),
                time: SystemTime::now(),
                runaway_checker: Some(Arc::new(KillChecker(false))),
                ..ProcessInfo::default()
            }),
        );
        let sm = Arc::new(FakeSM {
            procs,
            kills: parking_lot::Mutex::new(Vec::new()),
        });
        let handle = ExpensiveQueryHandle::new();
        handle.set_session_manager(Arc::clone(&sm) as Arc<dyn SessionManager>);
        let mut state = ExpensiveQueryRunState::default();
        handle.tick_once(&mut state, Instant::now(), SystemTime::now());
        assert_eq!(*sm.kills.lock(), vec![(77, true, false, true)]);
    }
}
