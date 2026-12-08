//! The slow log of statements that finish on the new stack (`ExecStmt.LogSlowQuery`, the slow
//! log writer of D14.2, the statements summary and slow log block).
//!
//! Dedicated integration test binary: the tests install the process-wide logger with a
//! memory sink for the slow query logger and set the process-wide `tidb_slow_log_threshold`
//! to 0, which would make every statement of the other tests of a shared binary write a
//! record (some of them run plans without statistics, which only test doubles build).

use std::sync::Arc;

use tidb_base::Error;
use tidb_kv::kv::{
    Client, ClientSendOption, KvFuture, OptionValue, Request, Response, ResultSubset, Snapshot,
    Storage, Transaction, TxnOption,
};
use tidb_kv::version::{Version, new_version};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};

struct MockTestClient;

impl Client for MockTestClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        struct ErrResp;
        impl Response for ErrResp {
            fn next<'a>(
                &'a mut self,
                _: &'a tidb_kv::Context,
            ) -> KvFuture<'a, Option<Box<dyn ResultSubset>>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn close(&mut self) -> Result<(), Error> {
                Ok(())
            }
        }
        Box::new(ErrResp)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

struct MockTestStore;

impl Oracle for MockTestStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(1) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(1) })
    }
}

impl Storage for MockTestStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unused")) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        unreachable!()
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(MockTestClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(new_version(1)) })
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

struct Defaults;

impl GlobalVarAccessor for Defaults {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|v| v.value.clone())
            .unwrap_or_default())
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

/// The cluster's global variables at their defaults, `tidb_slow_log_rules` set to a value
/// (as a `SET GLOBAL` on a Go TiDB leaves it).
struct GlobalSlowLogRulesValue(&'static str);

impl GlobalVarAccessor for GlobalSlowLogRulesValue {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        if name == "tidb_slow_log_rules" {
            return Ok(self.0.to_owned());
        }
        Defaults.get_global_sys_var(name)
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

/// Serializes the tests of this binary: each installs the logger and sets the threshold,
/// both process-wide, and the rate limiter test sets the process-wide slow log limiter.
/// Every test holds it for its whole body, not only while the threshold is 0: a statement
/// another test runs before taking it (a warm-up `SELECT 1`) would otherwise see the
/// threshold at 0 and take the limiter's only token.
static PROCESS_LOGGER: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Holds [`PROCESS_LOGGER`] until dropped (a test that panicked while holding it poisons it;
/// the next test still runs).
fn serial() -> std::sync::MutexGuard<'static, ()> {
    PROCESS_LOGGER.lock().unwrap_or_else(|e| e.into_inner())
}

fn session() -> Session {
    session_with_globals(Box::new(Defaults))
}

/// A session reading the cluster's global variables from `globals`.
fn session_with_globals(globals: Box<dyn GlobalVarAccessor>) -> Session {
    let store = Arc::new(MockTestStore);
    let mut s = Session::with_store(
        Dialect::MySQL,
        globals,
        Arc::clone(&store) as Arc<dyn Storage>,
        store,
    );
    s.vars_mut().connection_id = 1;
    s
}

fn parse(sql: &str) -> tidb_parser::ast::Stmt {
    tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0)
}

/// Runs `sql` on the new stack, reads its rows and closes its result; the number of rows.
fn run(s: &mut Session, sql: &str) -> usize {
    futures::executor::block_on(async {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .unwrap_or_else(|| panic!("{sql}: no record set"));
        let mut rows = 0;
        loop {
            let mut chk = rs.new_chunk().unwrap();
            rs.next(s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            rows += chk.num_rows();
        }
        rs.close(s).await.unwrap();
        rows
    })
}

/// Installs a logger whose slow query logger writes to a memory sink, sets
/// `tidb_slow_log_threshold` to 0 while `f` runs (restored also when it panics), and returns
/// what the slow query logger wrote.
fn with_slow_log_threshold_zero(f: impl FnOnce()) -> String {
    with_slow_log_threshold_zero_logs(f).1
}

/// [`with_slow_log_threshold_zero`], returning what the main logger and the slow query
/// logger wrote.
fn with_slow_log_threshold_zero_logs(f: impl FnOnce()) -> (String, String) {
    let main_sink = tidb_log::MemorySink::new();
    let slow_sink = tidb_log::MemorySink::new();
    tidb_log::init_logger_with_slow_query_sink(
        &tidb_base::config::LogConfig {
            level: "info".to_owned(),
            ..Default::default()
        },
        "",
        Arc::clone(&main_sink) as Arc<dyn tidb_log::LogSink>,
        Arc::clone(&slow_sink) as Arc<dyn tidb_log::LogSink>,
    )
    .unwrap();
    struct Restore(u64);
    impl Drop for Restore {
        fn drop(&mut self) {
            let old = self.0;
            tidb_base::config::update_global_config(|c| c.instance.slow_threshold = old);
        }
    }
    let restore = Restore(
        tidb_base::config::get_global_config()
            .instance
            .slow_threshold,
    );
    tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 0);
    f();
    drop(restore);
    (main_sink.snapshot_string(), slow_sink.snapshot_string())
}

/// The records of a slow log text (each starts with its `# Time:` line) whose SQL text
/// contains `marker`.
fn slow_log_records_with(text: &str, marker: &str) -> Vec<String> {
    text.split("# Time: ")
        .skip(1)
        .filter(|part| part.contains(marker))
        .map(|part| format!("# Time: {part}"))
        .collect()
}

/// The values of a record that vary per run (times, the start ts) replaced by `<t>`: the
/// rest of the record is compared whole.
fn mask_slow_log_record(record: &str) -> String {
    const VARYING: [&str; 7] = [
        "# Time: ",
        "# Txn_start_ts: ",
        "# Query_time: ",
        "# Compile_time: ",
        "# Optimize_time: ",
        "# Wait_TS: ",
        "# Rewrite_time: ",
    ];
    let mut out = String::new();
    for line in record.lines() {
        match VARYING.iter().find(|p| line.starts_with(**p)) {
            Some(p) => {
                out.push_str(p);
                out.push_str("<t>");
            }
            None => out.push_str(line),
        }
        out.push('\n');
    }
    out
}

/// The digest and the plan digest of `SELECT 1` (`select ?`, a Projection over a TableDual)
/// as a Go v8.5.8 server reports them (the same values as the statements summary tests of
/// this crate).
const GO_SELECT_LITERAL_DIGEST: &str =
    "e1c71d1661ae46e09b7aaec1c390957f0d6260410df4e4bc71b9c8d681021471";
const GO_SELECT_LITERAL_PLAN_DIGEST: &str =
    "4df89435536060a4528770d1c135410a71890415043b7cd580da88c2e5ebcfbf";

/// The masked record of `SELECT '<literal>'` (`select ?`) run by the session of
/// [`literal_select_session`], its encoded plan replaced by `<encoded plan>`: the Go
/// `SlowLogFormat` text of the statement with the uncollected fields listed in its
/// `Blocked_fields` line (D14.2 spec §5.4).
fn select_literal_record(sql: &str) -> String {
    format!(
        "# Time: <t>\n\
         # Txn_start_ts: <t>\n\
         # User@Host: root[root] @ % [%]\n\
         # Conn_ID: 1\n\
         # Query_time: <t>\n\
         # Parse_time: 0\n\
         # Compile_time: <t>\n\
         # Rewrite_time: <t>\n\
         # Optimize_time: <t>\n\
         # Wait_TS: <t>\n\
         # DB: slowlogtest\n\
         # Is_internal: false\n\
         # Digest: {GO_SELECT_LITERAL_DIGEST}\n\
         # Prepared: false\n\
         # Plan_from_cache: false\n\
         # Plan_from_binding: false\n\
         # Has_more_results: false\n\
         # KV_total: 0\n\
         # PD_total: 0\n\
         # Backoff_total: 0\n\
         # Write_sql_response_total: 0\n\
         # Result_rows: 1\n\
         # Blocked_fields: Mem_max,Disk_max,use\n\
         # Succ: true\n\
         # IsExplicitTxn: false\n\
         # IsSyncStatsFailed: false\n\
         # Plan: tidb_decode_plan('<encoded plan>')\n\
         # Plan_digest: {GO_SELECT_LITERAL_PLAN_DIGEST}\n\
         # Resource_group: default\n\
         # Storage_from_kv: false\n\
         # Storage_from_mpp: false\n\
         {sql};\n"
    )
}

/// A session with a current database and a user, as the record of
/// [`select_literal_record`] has them.
fn literal_select_session() -> Session {
    literal_select_session_with_globals(Box::new(Defaults))
}

/// [`literal_select_session`] reading the cluster's global variables from `globals`.
fn literal_select_session_with_globals(globals: Box<dyn GlobalVarAccessor>) -> Session {
    let mut s = session_with_globals(globals);
    s.vars_mut().current_db = "SlowLogTest".to_owned();
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s
}

/// A SELECT that finishes on the new stack with `tidb_slow_log_threshold = 0` writes one
/// record through the slow query logger (`LogSlowQuery` from `FinishExecuteStmt`, when its
/// result closes). The record is compared whole with Go's `SlowLogFormat` text for the
/// statement, the values that vary per run masked; the uncollected fields are not written
/// and are listed in its `Blocked_fields` line (D14.2 spec §5.4).
#[test]
fn slow_log_entry_is_written_with_threshold_zero() {
    let _serial = serial();
    let mut s = literal_select_session();
    let sql = "SELECT 'slow log entry marker'";
    let text = with_slow_log_threshold_zero(|| {
        assert_eq!(run(&mut s, sql), 1);
    });
    let records = slow_log_records_with(&text, "slow log entry marker");
    assert_eq!(records.len(), 1, "{text}");
    // The plan carries the statement's runtime stats (its time varies): it is the encoded
    // plan the statement context keeps (getPlanTree); its static columns are pinned by the
    // statements summary tests of this crate.
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    assert!(!encoded.is_empty());
    let got = mask_slow_log_record(&records[0]).replace(&encoded, "<encoded plan>");
    let want = select_literal_record(sql);
    assert_eq!(got, want);
}

/// A statement that stops at a boundary stub (here the built-in function `SLEEP`, D08.9, the
/// built-in functions block) is not slow-logged: in fallback mode the prototype runs it again.
#[test]
fn blocked_statement_is_not_slow_logged() {
    let _serial = serial();
    let mut s = session();
    let sql = "SELECT SLEEP(0), 'blocked statement marker'";
    let text = with_slow_log_threshold_zero(|| {
        let err = match futures::executor::block_on(s.execute_stmt(parse(sql), sql)) {
            Ok(_) => panic!("{sql}: SLEEP is a boundary"),
            Err(err) => err,
        };
        assert_eq!(tidb_base::blocked::blocked_by(&err), Some("D08.9"), "{err}");
    });
    assert_eq!(
        slow_log_records_with(&text, "blocked statement marker"),
        Vec::<String>::new()
    );
}

/// With a slow log rule in effect (`tidb_slow_log_rules`, here on the SQL digest of
/// `select ?`), the rule alone decides (`ShouldWriteSlowLog`): a statement it matches is
/// written (compared whole), one it does not match is not, even with
/// `tidb_slow_log_threshold = 0`.
#[test]
fn slow_log_rule_decides_which_statements_are_written() {
    let _serial = serial();
    let mut s = literal_select_session();
    // The first statement loads the global variables, tidb_slow_log_rules among them: the
    // session rules are set after it.
    assert_eq!(run(&mut s, "SELECT 1"), 1);
    tidb_sessionctx::variable::get_sys_var("tidb_slow_log_rules")
        .unwrap()
        .set_session_from_hook(s.vars_mut(), &format!("Digest:{GO_SELECT_LITERAL_DIGEST}"))
        .unwrap();
    let miss = "SELECT 'rule miss marker', 2";
    let hit = "SELECT 'rule hit marker'";
    let text = with_slow_log_threshold_zero(|| {
        assert_eq!(run(&mut s, miss), 1);
        assert_eq!(run(&mut s, hit), 1);
    });
    assert_eq!(
        slow_log_records_with(&text, "rule miss marker"),
        Vec::<String>::new()
    );
    let records = slow_log_records_with(&text, "rule hit marker");
    assert_eq!(records.len(), 1, "{text}");
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    assert!(!encoded.is_empty());
    let got = mask_slow_log_record(&records[0]).replace(&encoded, "<encoded plan>");
    assert_eq!(got, select_literal_record(hit));
    assert_eq!(
        s.vars()
            .state
            .slow_log_rules
            .effective_fields
            .iter()
            .collect::<Vec<_>>(),
        ["digest"]
    );
}

/// Runs `sql` on the new stack and returns the error it stops with before it executes (no
/// record set, nothing run).
fn blocked_before_execution(s: &mut Session, sql: &str) -> Error {
    match futures::executor::block_on(s.execute_stmt(parse(sql), sql)) {
        Ok(_) => panic!("{sql}: expected to stop before it executes"),
        Err(err) => err,
    }
}

/// A global slow log rule on a field the new stack does not collect (`Mem_max`), set on a Go
/// TiDB and loaded from the cluster when the session loads its global variables (session.go
/// `loadCommonGlobalVariablesIfNeeded`), is accepted as in Go: the session loads. A statement
/// the rule would judge stops before it executes (D14.2 spec §5.4), so fallback mode runs it
/// on the prototype and strict mode returns 1235; it writes no record.
#[test]
fn uncollected_global_slow_log_rule_blocks_statements_before_execution() {
    let _serial = serial();
    let mut s =
        literal_select_session_with_globals(Box::new(GlobalSlowLogRulesValue("Mem_max:100")));
    let sql = "SELECT 'uncollected rule marker'";
    let want = "[blocked-by:D14.2]This version of TiDB doesn't yet support \
                'a slow log rule on Mem_max (the statement memory is not tracked) \
                (blocked-by:D14.2)'";
    let text = with_slow_log_threshold_zero(|| {
        let err = blocked_before_execution(&mut s, sql);
        assert_eq!(tidb_base::blocked::blocked_by(&err), Some("D14.2"), "{err}");
        assert_eq!(err.code(), 1235);
        assert_eq!(err.to_string(), want);
    });
    // The session loaded its global variables: the rule is its session rule.
    assert_eq!(
        s.vars()
            .state
            .slow_log_rules
            .slow_log_rules
            .as_ref()
            .map(|r| r.raw_rules.as_str()),
        Some("mem_max:100")
    );
    assert_eq!(
        slow_log_records_with(&text, "uncollected rule marker"),
        Vec::<String>::new()
    );

    // The cluster's global rules of the sysvar cache rebuild (rebuildSysVarCache: relaxed
    // validation, then SetGlobal, sysvar_cache.go:137-146) are accepted too, and judge the
    // statements of the connection they name. They are process-wide: set and restored while
    // the logger lock is held.
    use tidb_sessionctx::variable::get_sys_var;
    use tidb_sessionctx::variable::slow_log_rules::GlobalSlowLogRules;
    use tidb_sessionctx::variable::variable::ScopeGlobal;
    fn set_global_rules_from_cluster(s: &mut Session, raw: &str) {
        let sv = get_sys_var("tidb_slow_log_rules").unwrap();
        let val = sv.validate_with_relaxed_validation(s.vars_mut(), raw, ScopeGlobal);
        sv.set_global_from_hook(s.vars_mut(), &val, false).unwrap();
    }
    struct RestoreGlobalRules(Session);
    impl Drop for RestoreGlobalRules {
        fn drop(&mut self) {
            set_global_rules_from_cluster(&mut self.0, "");
        }
    }
    let mut s = literal_select_session();
    let text = with_slow_log_threshold_zero(|| {
        let mut restore = RestoreGlobalRules(session());
        set_global_rules_from_cluster(&mut restore.0, "Conn_ID:1,Mem_max:100");
        assert_eq!(GlobalSlowLogRules.read().raw_rules, "conn_id:1,mem_max:100");
        let err = blocked_before_execution(&mut s, sql);
        assert_eq!(
            err.to_string(),
            "[blocked-by:D14.2]This version of TiDB doesn't yet support \
             'a slow log rule on Mem_max (the statement memory is not tracked) \
             (blocked-by:D14.2)'"
        );
        // With the slow log disabled the rules are not used: the statement runs (and
        // writes no record).
        struct EnableSlowLog;
        impl Drop for EnableSlowLog {
            fn drop(&mut self) {
                tidb_base::config::get_global_config()
                    .instance
                    .enable_slow_log
                    .store(true);
            }
        }
        let cfg = tidb_base::config::get_global_config();
        assert!(cfg.instance.enable_slow_log.load());
        let _enable = EnableSlowLog;
        cfg.instance.enable_slow_log.store(false);
        assert_eq!(run(&mut s, sql), 1);
    });
    assert_eq!(
        slow_log_records_with(&text, "uncollected rule marker"),
        Vec::<String>::new()
    );
}

/// A global slow log rule on a collected field (`Query_time`) loaded from the cluster runs
/// the statement and decides its record as before: a rule every statement matches writes
/// the record (compared whole).
#[test]
fn collected_global_slow_log_rule_runs_and_logs() {
    let _serial = serial();
    let mut s =
        literal_select_session_with_globals(Box::new(GlobalSlowLogRulesValue("Query_time:0")));
    let sql = "SELECT 'collected rule marker'";
    let text = with_slow_log_threshold_zero(|| {
        assert_eq!(run(&mut s, sql), 1);
    });
    let records = slow_log_records_with(&text, "collected rule marker");
    assert_eq!(records.len(), 1, "{text}");
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    let got = mask_slow_log_record(&records[0]).replace(&encoded, "<encoded plan>");
    assert_eq!(got, select_literal_record(sql));
    assert_eq!(
        s.vars()
            .state
            .slow_log_rules
            .effective_fields
            .iter()
            .collect::<Vec<_>>(),
        ["query_time"]
    );
}

/// `tidb_slow_log_max_per_sec = 1` (the limiter's limit and burst, as its `SetGlobal` hook
/// sets them): of statements run within the same second only the first is written; each
/// skipped one is reported by the sampled logger, which writes its message once a minute
/// (`"slow log skipped due to rate limiting"`, compared whole with the caller and the time
/// masked).
#[test]
fn rate_limited_slow_log_writes_one_sample_message() {
    let _serial = serial();
    use tidb_sessionctx::variable::hook_state::GlobalSlowLogRateLimiter;
    struct Unlimited;
    impl Drop for Unlimited {
        fn drop(&mut self) {
            GlobalSlowLogRateLimiter.set_limit(tidb_base::rate::Inf);
        }
    }
    let mut s = session();
    assert_eq!(run(&mut s, "SELECT 1"), 1);
    let (main, slow) = with_slow_log_threshold_zero_logs(|| {
        let _unlimited = Unlimited;
        GlobalSlowLogRateLimiter.set_limit(1.0);
        GlobalSlowLogRateLimiter.set_burst(1);
        for sql in [
            "SELECT 'rate limit marker 1'",
            "SELECT 'rate limit marker 2'",
            "SELECT 'rate limit marker 3'",
        ] {
            assert_eq!(run(&mut s, sql), 1);
        }
    });
    let written: Vec<usize> = (1..=3)
        .filter(|i| !slow_log_records_with(&slow, &format!("rate limit marker {i}")).is_empty())
        .collect();
    assert_eq!(written, [1], "{slow}");
    let skipped: Vec<String> = main
        .lines()
        .filter(|l| l.contains("slow log skipped due to rate limiting"))
        .map(|l| {
            // `[<time>] [INFO] [<file>:<line>] ...`: the time and the caller masked.
            let rest = l.split_once("] [INFO] [").expect(l).1;
            format!(
                "[<t>] [INFO] [<caller>] {}",
                rest.split_once("] ").expect(l).1
            )
        })
        .collect();
    assert_eq!(
        skipped,
        [
            "[<t>] [INFO] [<caller>] [\"slow log skipped due to rate limiting\"] \
             [category=\"slow log\"] [sampled=] [tidb_slow_log_max_per_sec=1]"
        ],
        "{main}"
    );
}

/// Calling `ExecStmtResult::on_fetch_returned` (`recordSet.OnFetchReturned`, `adapter.go:235`)
/// directly writes a slow log record with `Has_more_results: true`, and closing the result writes
/// the final `Has_more_results: false` record. Note: in Go v8.5.8 `tidbCursorResultSet` embeds
/// the `ResultSet` interface (which omits `OnFetchReturned`), so server-level cursor EXECUTE and
/// `COM_STMT_FETCH` do not trigger this hook (verified by `crates/server/tests/cursor_slow_log.rs`).
#[test]
fn cursor_fetch_writes_a_record_with_more_results() {
    let _serial = serial();
    let mut s = session();
    let sql = "SELECT 'cursor fetch marker'";
    let text = with_slow_log_threshold_zero(|| {
        futures::executor::block_on(async {
            let mut rs = s
                .execute_stmt(parse(sql), sql)
                .await
                .unwrap()
                .expect("a record set");
            let mut chk = rs.new_chunk().unwrap();
            rs.next(&mut s, &mut chk).await.unwrap();
            assert_eq!(chk.num_rows(), 1);
            // The cursor execute, then one fetch.
            rs.on_fetch_returned(&mut s);
            rs.on_fetch_returned(&mut s);
            rs.close(&mut s).await.unwrap();
        });
    });
    let has_more: Vec<_> = slow_log_records_with(&text, "cursor fetch marker")
        .iter()
        .map(|r| {
            r.lines()
                .find(|l| l.starts_with("# Has_more_results: "))
                .unwrap_or_else(|| panic!("{r}"))
                .to_owned()
        })
        .collect();
    assert_eq!(
        has_more,
        [
            "# Has_more_results: true",
            "# Has_more_results: true",
            "# Has_more_results: false"
        ],
        "{text}"
    );
}

/// Runs `sql`, a statement without a record set (here `COMMIT`), on the new stack.
fn run_no_result(s: &mut Session, sql: &str) {
    let rs = futures::executor::block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert!(rs.is_none(), "{sql}: a record set");
}

/// The slow log record of a `COMMIT` carries the previous statement of the session
/// (`Prev_stmt`, `SetSlowLogItems` reading `SessionVars.PrevStmt`, which `updatePrevStmt`
/// sets after each statement's `LogSlowQuery` and `SummaryStmt`): the record is compared
/// whole. The `COMMIT` itself becomes the previous statement afterwards.
#[test]
fn commit_slow_log_carries_prev_stmt() {
    let _serial = serial();
    let mut s = literal_select_session();
    let select = "SELECT 'prev stmt marker',\n\t1";
    let text = with_slow_log_threshold_zero(|| {
        assert_eq!(run(&mut s, select), 1);
        run_no_result(&mut s, "COMMIT");
    });
    let records = slow_log_records_with(&text, "prev stmt marker");
    assert_eq!(records.len(), 2, "{text}");
    // The SELECT's record, then the COMMIT's, whose `Prev_stmt` is the SELECT's text as
    // `FormatSQL` writes it (new lines and tabs replaced by spaces).
    assert_eq!(
        mask_slow_log_record(&records[1]),
        "# Time: <t>\n\
         # Txn_start_ts: <t>\n\
         # User@Host: root[root] @ % [%]\n\
         # Conn_ID: 1\n\
         # Query_time: <t>\n\
         # Parse_time: 0\n\
         # Compile_time: <t>\n\
         # Rewrite_time: <t>\n\
         # Optimize_time: <t>\n\
         # Wait_TS: <t>\n\
         # DB: slowlogtest\n\
         # Is_internal: false\n\
         # Digest: 9505cacb7c710ed17125fcc6cb3669e8ddca6c8cd8af6a31f6b3cd64604c3098\n\
         # Prepared: false\n\
         # Plan_from_cache: false\n\
         # Plan_from_binding: false\n\
         # Has_more_results: false\n\
         # KV_total: 0\n\
         # PD_total: 0\n\
         # Backoff_total: 0\n\
         # Write_sql_response_total: 0\n\
         # Result_rows: 0\n\
         # Blocked_fields: Mem_max,Disk_max,use\n\
         # Succ: true\n\
         # IsExplicitTxn: false\n\
         # IsSyncStatsFailed: false\n\
         # Plan: tidb_decode_plan('JpQwCTBfMQkwCTAJCTAJdGltZTowcywgbG9vcHM6MAlOL0EJTi9BCg==')\n\
         # Resource_group: default\n\
         # Storage_from_kv: false\n\
         # Storage_from_mpp: false\n\
         # Prev_stmt: SELECT 'prev stmt marker',  1\n\
         COMMIT;\n"
    );
    // The COMMIT is the previous statement of the next one.
    assert_eq!(
        tidb_sessionctx::variable::lazy_text::LazyStmtText::string(s.vars_mut().prev_stmt.as_mut()),
        b"COMMIT"
    );
}

/// Rules from the cluster naming a field the new stack does not collect (accepted as in Go,
/// then every statement they judge stops before it executes) are reported by one WARN line
/// per value, the last value warned about remembered process-wide: new sessions loading the
/// same global value as their session rules write one line; the sysvar cache rebuild
/// applying another value twice writes one more; a new session loading the first value
/// after that writes it again. Compared whole, the time and the caller masked.
#[test]
fn uncollected_cluster_slow_log_rules_are_warned_once() {
    let _serial = serial();
    use tidb_sessionctx::variable::get_sys_var;
    use tidb_sessionctx::variable::variable::ScopeGlobal;
    fn set_global_rules_from_cluster(s: &mut Session, raw: &str) {
        let sv = get_sys_var("tidb_slow_log_rules").unwrap();
        let val = sv.validate_with_relaxed_validation(s.vars_mut(), raw, ScopeGlobal);
        sv.set_global_from_hook(s.vars_mut(), &val, false).unwrap();
    }
    struct RestoreGlobalRules(Session);
    impl Drop for RestoreGlobalRules {
        fn drop(&mut self) {
            set_global_rules_from_cluster(&mut self.0, "");
        }
    }
    /// A new session loading `raw` as the cluster's global value: its first statement loads
    /// the global variables and stops before it executes.
    fn load_session(raw: &'static str) {
        let mut s = literal_select_session_with_globals(Box::new(GlobalSlowLogRulesValue(raw)));
        let err = blocked_before_execution(&mut s, "SELECT 'warned once marker'");
        assert_eq!(err.code(), 1235, "{err}");
    }
    // Values no other test uses (the warned value is remembered process-wide); the global
    // rules judge only connection 7, which no test of this binary uses.
    const SESSION_RULES: &str = "Disk_max:7";
    const GLOBAL_RULES: &str = "Conn_ID:7,Mem_max:7";
    let (main, _) = with_slow_log_threshold_zero_logs(|| {
        load_session(SESSION_RULES);
        load_session(SESSION_RULES);
        let mut restore = RestoreGlobalRules(session());
        set_global_rules_from_cluster(&mut restore.0, GLOBAL_RULES);
        set_global_rules_from_cluster(&mut restore.0, GLOBAL_RULES);
        load_session(SESSION_RULES);
    });
    const MESSAGE: &str = "slow log rules name a field tidb-rs does not collect, \
                           statements they judge stop before execution";
    let warned: Vec<String> = main
        .lines()
        .filter(|l| l.contains(MESSAGE))
        .map(|l| {
            // `[<time>] [WARN] [<file>:<line>] ...`: the time and the caller masked.
            let rest = l.split_once("] [WARN] [").expect(l).1;
            format!(
                "[<t>] [WARN] [<caller>] {}",
                rest.split_once("] ").expect(l).1
            )
        })
        .collect();
    let disk_max = "[<t>] [WARN] [<caller>] [\"slow log rules name a field tidb-rs does not \
                    collect, statements they judge stop before execution\"] \
                    [tidb_slow_log_rules=Disk_max:7] \
                    [error=\"[blocked-by:D14.2]This version of TiDB doesn't yet support \
                    'a slow log rule on Disk_max (the statement disk use is not tracked) \
                    (blocked-by:D14.2)'\"]";
    let mem_max = "[<t>] [WARN] [<caller>] [\"slow log rules name a field tidb-rs does not \
                    collect, statements they judge stop before execution\"] \
                    [tidb_slow_log_rules=Conn_ID:7,Mem_max:7] \
                    [error=\"[blocked-by:D14.2]This version of TiDB doesn't yet support \
                    'a slow log rule on Mem_max (the statement memory is not tracked) \
                    (blocked-by:D14.2)'\"]";
    assert_eq!(warned, [disk_max, mem_max, disk_max], "{main}");
}

/// Pins whole-record emission and slow-log rule evaluation for `Parse_time`, `KV_total`,
/// `PD_total`, and `Backoff_total`:
/// - `CtxOracle` forwards the statement's `AtomicExecDetails` into `Oracle::get_timestamp_async_with_ctx`,
///   accumulating `PD_total` and `Backoff_total`.
/// - `ExecCtx::kv_context` forwards the same `AtomicExecDetails` into `Snapshot::batch_get`,
///   accumulating `KV_total`.
/// - `SessionVars.duration_parse` emits `Parse_time` and resets to `0` on `FinishExecuteStmt`.
/// - `SET tidb_slow_log_rules` on `Parse_time`, `KV_total`, and `PD_total` is accepted and
///   filters records by the collected values.
#[test]
fn timing_fields_and_rules_collect_parse_kv_pd_backoff() {
    let _serial = serial();
    use std::any::Any;
    use std::collections::HashMap;
    use tidb_base::mysql;
    use tidb_execdetails::clientgo::ExecDetails;
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_infoschema::new_builder;
    use tidb_kv::context::Context;
    use tidb_kv::key::Key;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, GetOption, Getter, Iterator as KvIterator, Retriever,
        ValueEntry,
    };
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_types::field_type::new_field_type;

    const KV_WAIT_NS: i64 = 25_000_000;
    const PD_WAIT_NS: i64 = 15_000_000;
    const BACKOFF_NS: i64 = 5_000_000;
    const PARSE_NS: i64 = 12_345_000;
    const TIKV_CPU_NS: i64 = 3_500_000;

    #[derive(Default)]
    struct TimingSnap {
        runtime_stats:
            parking_lot::Mutex<Option<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>>,
    }

    impl Getter for TimingSnap {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            _: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            if let Some(d) = ctx.exec_details() {
                d.add(ExecDetails {
                    wait_kv_resp_duration: KV_WAIT_NS,
                    ..Default::default()
                });
            }
            if let Some(stats) = self.runtime_stats.lock().as_ref() {
                stats.record_time_detail(tidb_execdetails::clientgo::TimeDetail {
                    process_time: TIKV_CPU_NS,
                    ..Default::default()
                });
            }
            Box::pin(async {
                Ok(ValueEntry {
                    value: vec![0x80, 0x00, 0x00, 0x00, 0x00, 0x00],
                    commit_ts: 0,
                })
            })
        }
    }

    impl BatchGetter for TimingSnap {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            if let Some(d) = ctx.exec_details() {
                d.add(ExecDetails {
                    wait_kv_resp_duration: KV_WAIT_NS,
                    ..Default::default()
                });
            }
            if let Some(stats) = self.runtime_stats.lock().as_ref() {
                stats.record_time_detail(tidb_execdetails::clientgo::TimeDetail {
                    process_time: TIKV_CPU_NS,
                    ..Default::default()
                });
            }
            let mut out = HashMap::with_capacity(keys.len());
            for k in keys {
                out.insert(
                    k.to_vec(),
                    ValueEntry {
                        value: vec![0x80, 0x00, 0x00, 0x00, 0x00, 0x00],
                        commit_ts: 0,
                    },
                );
            }
            Box::pin(async move { Ok(out) })
        }
    }

    impl Retriever for TimingSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unreachable!()
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unreachable!()
        }
    }

    impl Snapshot for TimingSnap {
        fn set_option(&self, opt: isize, val: OptionValue) {
            if opt == tidb_kv::option::CollectRuntimeStats {
                if let Some(stats) = val
                    .downcast_ref::<Option<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>>()
                {
                    *self.runtime_stats.lock() = stats.clone();
                } else if let Some(stats) =
                    val.downcast_ref::<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>()
                {
                    *self.runtime_stats.lock() = Some(Arc::clone(stats));
                }
            }
        }
    }

    struct TimingTxn {
        ts: u64,
        valid: bool,
        snap: Arc<TimingSnap>,
    }

    impl Getter for TimingTxn {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            self.snap.get(ctx, k, opts)
        }
    }

    impl BatchGetter for TimingTxn {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            self.snap.batch_get(ctx, keys, opts)
        }
    }

    impl Retriever for TimingTxn {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unreachable!()
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unreachable!()
        }
    }

    impl Transaction for TimingTxn {
        fn size(&self) -> isize {
            0
        }
        fn len(&self) -> isize {
            0
        }
        fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
            self.valid = false;
            Box::pin(async { Ok(()) })
        }
        fn rollback(&mut self) -> Result<(), Error> {
            self.valid = false;
            Ok(())
        }
        fn string(&self) -> String {
            format!("txn {}", self.ts)
        }
        fn valid(&self) -> bool {
            self.valid
        }
        fn start_ts(&self) -> u64 {
            self.ts
        }
        fn get_snapshot(&self) -> Arc<dyn Snapshot> {
            Arc::clone(&self.snap) as Arc<dyn Snapshot>
        }
        fn set_option(&mut self, opt: isize, val: OptionValue) {
            self.snap.set_option(opt, val);
        }
        fn get_option(&self, _: isize) -> Option<&(dyn Any + Send + Sync)> {
            None
        }
        fn is_read_only(&self) -> bool {
            true
        }
        fn is_pessimistic(&self) -> bool {
            false
        }
    }

    struct TimingStore;

    impl Oracle for TimingStore {
        fn get_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Ok(100) })
        }
        fn get_timestamp_async_with_ctx(&self, ctx: &Context, _: &str) -> TsFuture {
            if let Some(d) = ctx.exec_details() {
                d.add(ExecDetails {
                    wait_pd_resp_duration: PD_WAIT_NS,
                    backoff_duration: BACKOFF_NS,
                    backoff_count: 1,
                    ..Default::default()
                });
            }
            Box::pin(async { Ok(100) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Ok(100) })
        }
    }

    impl Storage for TimingStore {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            let mut ts = 100;
            for o in opts {
                if let TxnOption::StartTS(v) = o {
                    ts = *v;
                }
            }
            Box::pin(async move {
                Ok(Box::new(TimingTxn {
                    ts,
                    valid: true,
                    snap: Arc::new(TimingSnap::default()),
                }) as Box<dyn Transaction>)
            })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            Arc::new(TimingSnap::default())
        }
        fn get_client(&self) -> Arc<dyn Client> {
            Arc::new(MockTestClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "timing-mock".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(new_version(100)) })
        }
        fn name(&self) -> String {
            "timing-mock".to_owned()
        }
        fn describe(&self) -> String {
            "timing-mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    let is = futures::executor::block_on(async {
        let mut ft = new_field_type(mysql::TypeLonglong);
        ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
        let col = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("a"),
            offset: 0,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 10,
            dbid: 1,
            name: CIStr::new("t"),
            columns: Some(vec![col]),
            pk_is_handle: true,
            state: StatePublic,
            ..Default::default()
        });
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![tbl]);
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        Arc::new(builder.build(u64::MAX).await)
    });

    let store = Arc::new(TimingStore);
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(&store) as Arc<dyn Storage>,
        store,
    );
    s.set_domain_info_schema(is);
    s.vars_mut().connection_id = 1;
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // 1. Threshold 0: whole record emits exact Parse_time, KV_total, PD_total, Backoff_total
    //    and omits all four from Blocked_fields.
    let sql = "SELECT /* timing marker */ a FROM test.t WHERE a IN (1, 2)";
    let text = with_slow_log_threshold_zero(|| {
        s.vars_mut().duration_parse = PARSE_NS;
        assert_eq!(run(&mut s, sql), 2);
        // FinishExecuteStmt resets duration_parse to 0 for the next statement.
        assert_eq!(s.vars().duration_parse, 0);
    });
    let records = slow_log_records_with(&text, "timing marker");
    assert_eq!(records.len(), 1, "{text}");
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    let got = mask_slow_log_record(&records[0]).replace(&encoded, "<encoded plan>");
    assert_eq!(
        got,
        "# Time: <t>\n\
         # Txn_start_ts: <t>\n\
         # User@Host: root[root] @ % [%]\n\
         # Conn_ID: 1\n\
         # Query_time: <t>\n\
         # Parse_time: 0.012345\n\
         # Compile_time: <t>\n\
         # Rewrite_time: <t>\n\
         # Optimize_time: <t>\n\
         # Wait_TS: <t>\n\
         # DB: test\n\
         # Is_internal: false\n\
         # Digest: f6882558310a3c36e3f6412f76425bda669943b4242c474d6b2bbaca1766671b\n\
         # Prepared: false\n\
         # Plan_from_cache: false\n\
         # Plan_from_binding: false\n\
         # Has_more_results: false\n\
         # KV_total: 0.025\n\
         # PD_total: 0.015\n\
         # Backoff_total: 0.005\n\
         # Write_sql_response_total: 0\n\
         # Result_rows: 2\n\
         # Blocked_fields: Mem_max,Disk_max,Request_unit_read,Time_queued_by_rc,use\n\
         # Succ: true\n\
         # IsExplicitTxn: false\n\
         # IsSyncStatsFailed: false\n\
         # Plan: tidb_decode_plan('<encoded plan>')\n\
         # Plan_digest: 66bde693fd7f290a9aa4b38d8f0e404b38a39c608fa9dc8bf3dcc65fb1bce6d5\n\
         # Resource_group: default\n\
         # Tikv_cpu_time: 0.0035\n\
         # Storage_from_kv: true\n\
         # Storage_from_mpp: false\n\
         SELECT /* timing marker */ a FROM test.t WHERE a IN (1, 2);\n"
    );

    // 1b. Single-key PointGet also collects Tikv_cpu_time from SnapshotRuntimeStats::TimeDetail.
    let pg_text = with_slow_log_threshold_zero(|| {
        s.vars().sql_cpu_usages.reset_cpu_times();
        assert_eq!(
            run(
                &mut s,
                "SELECT /* pg cpu marker */ a FROM test.t WHERE a = 1"
            ),
            1
        );
    });
    let pg_records = slow_log_records_with(&pg_text, "pg cpu marker");
    assert_eq!(pg_records.len(), 1, "{pg_text}");
    assert!(
        pg_records[0].contains("# Tikv_cpu_time: 0.0035\n"),
        "{}",
        pg_records[0]
    );
    assert!(
        !pg_records[0].contains("Tikv_cpu_time,"),
        "{}",
        pg_records[0]
    );

    // 2. Slow-log rules on Parse_time, KV_total, PD_total are accepted and evaluate collected values.
    let rules_text = with_slow_log_threshold_zero(|| {
        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 60_000);
        s.vars_mut()
            .set_system_var(
                "tidb_slow_log_rules",
                "Parse_time:0.01,KV_total:0.02,PD_total:0.01",
            )
            .unwrap();
        // Matches all three thresholds -> logged.
        s.vars_mut().duration_parse = PARSE_NS;
        assert_eq!(
            run(
                &mut s,
                "SELECT /* timing rule hit */ a FROM test.t WHERE a IN (1, 2)"
            ),
            2
        );
        // Below Parse_time threshold (0 < 0.01) -> not logged.
        assert_eq!(
            run(
                &mut s,
                "SELECT /* timing rule miss */ a FROM test.t WHERE a IN (1, 2)"
            ),
            2
        );
    });
    assert_eq!(
        slow_log_records_with(&rules_text, "timing rule hit").len(),
        1,
        "{rules_text}"
    );
    assert!(
        slow_log_records_with(&rules_text, "timing rule miss").is_empty(),
        "{rules_text}"
    );
}

/// With `tidb_redact_log = ON`, the slow log writes `parser.NormalizeKeepHint` (`GetTextToLog(true)`):
/// literals are redacted to `?`/`...`, normal `/* ... */` comments are stripped, optimizer hints
/// (`/*+ ... */`, `FORCE/USE/IGNORE INDEX(...)`, `STRAIGHT_JOIN`) are preserved, and `Query` is
/// no longer listed in `# Blocked_fields:`.
#[test]
fn slow_log_with_redact_on_writes_normalize_keep_hint_query() {
    struct GlobalRedactLogValue(&'static str);
    impl GlobalVarAccessor for GlobalRedactLogValue {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            if name == "tidb_redact_log" {
                return Ok(self.0.to_owned());
            }
            Defaults.get_global_sys_var(name)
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

    let _serial = serial();
    let mut s = literal_select_session_with_globals(Box::new(GlobalRedactLogValue(
        tidb_base::errors::RedactLogEnable,
    )));

    // Use a valid SQL query that executes on the new stack without hitting a hint-parsing
    // boundary (here a bare literal SELECT with a non-optimizer-position `/*+ ... */` hint, which
    // Go's `NormalizeKeepHint` preserves because `sqlDigester` sets `keepHint = true`).
    let sql = "SELECT /* normal comment */ 'secret_val', 987654321 /*+ keep_me_hint */";
    let text = with_slow_log_threshold_zero(|| {
        assert_eq!(run(&mut s, sql), 1);
    });
    let records = slow_log_records_with(&text, "keep_me_hint");
    assert_eq!(records.len(), 1, "{text}");
    let rec = &records[0];
    assert!(
        !rec.contains("secret_val") && !rec.contains("987654321"),
        "literals must be redacted:\n{rec}"
    );
    assert!(
        !rec.contains("normal comment"),
        "normal comments must be stripped:\n{rec}"
    );
    assert!(
        rec.contains("# Blocked_fields: Mem_max,Disk_max,use\n"),
        "Query must not be in Blocked_fields:\n{rec}"
    );
    assert!(
        rec.ends_with("\nselect ... /*+ keep_me_hint */;\n"),
        "unexpected Query line:\n{rec}"
    );
}
