//! The slow log of statements that finish on the new stack (`ExecStmt.LogSlowQuery`, the slow
//! log writer of D14.2, the statements summary and slow log block).
//!
//! Dedicated integration test binary: the tests install the process-wide logger with a
//! memory sink for the slow query logger and set the process-wide `tidb_slow_log_threshold`
//! to 0, which would make every statement of the other tests of a shared binary write a
//! record (some of them run plans without statistics, which only test doubles build).
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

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

/// A statement that stops at a boundary stub (here the built-in function `JSON_SCHEMA_VALID`,
/// D08.10, JSON schema validation) is not slow-logged: in fallback mode the prototype runs it again.
#[test]
fn blocked_statement_is_not_slow_logged() {
    let _serial = serial();
    let mut s = session();
    let sql = "SELECT JSON_SCHEMA_VALID('{}', '{}'), 'blocked statement marker'";
    let text = with_slow_log_threshold_zero(|| {
        let err = match futures::executor::block_on(s.execute_stmt(parse(sql), sql)) {
            Ok(_) => panic!("{sql}: JSON_SCHEMA_VALID is a boundary"),
            Err(err) => err,
        };
        assert_eq!(
            tidb_base::blocked::blocked_by(&err),
            Some("D08.10"),
            "{err}"
        );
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

/// Cluster global slow log rules naming fields that were previously uncollected (`KV_total`,
/// `Mem_max`, `Disk_max`) are now collected: sessions load them from the cluster without warning,
/// and statements execute normally instead of stopping before execution.
#[test]
fn cluster_global_slow_log_rules_on_collected_fields_run_without_blocking() {
    let _serial = serial();
    let mut s =
        literal_select_session_with_globals(Box::new(GlobalSlowLogRulesValue("KV_total:1")));
    let sql = "SELECT 'collected cluster rule marker'";
    let (main, _) = with_slow_log_threshold_zero_logs(|| {
        assert_eq!(run(&mut s, sql), 1);
    });
    assert_eq!(
        s.vars()
            .state
            .slow_log_rules
            .slow_log_rules
            .as_ref()
            .map(|r| r.raw_rules.as_str()),
        Some("kv_total:1")
    );
    assert!(
        !main.contains("slow log rules name a field tidb-rs does not collect"),
        "{main}"
    );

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
    let (main, _) = with_slow_log_threshold_zero_logs(|| {
        let mut restore = RestoreGlobalRules(session());
        set_global_rules_from_cluster(&mut restore.0, "Conn_ID:1,Mem_max:100,Disk_max:50");
        assert_eq!(
            GlobalSlowLogRules.read().raw_rules,
            "conn_id:1,disk_max:50,mem_max:100"
        );
        assert_eq!(run(&mut s, sql), 1);
    });
    assert!(
        !main.contains("slow log rules name a field tidb-rs does not collect"),
        "{main}"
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
         # Blocked_fields: Request_unit_read,Time_queued_by_rc\n\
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

    // Put the `/*+ keep_me_hint */` comment after the SELECT list so the parser treats it as a
    // plain comment (avoiding the optimizer-hint AST boundary) while `NormalizeKeepHint` keeps
    // every `/*+ ... */` comment under the lexer's `keepHint` mode.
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
        !rec.contains("# Blocked_fields:"),
        "neither Query nor use should be in Blocked_fields:\n{rec}"
    );
    assert!(
        rec.ends_with("\nselect ... /*+ keep_me_hint */;\n"),
        "unexpected Query line:\n{rec}"
    );
}

/// Masks `# Mem_max: <n>` / `# Disk_max: <n>` to `<bytes>` after asserting `<n>` is a positive
/// integer, returning `(masked_record, mem_max_opt, disk_max_opt)` so tests can pin the whole
/// record while keeping Rust tracker byte counts flexible (D14.2 spec §5.7).
fn mask_mem_disk_fields(record: &str) -> (String, Option<i64>, Option<i64>) {
    let mut mem = None;
    let mut disk = None;
    let mut out = String::new();
    for line in record.lines() {
        if let Some(rest) = line.strip_prefix("# Mem_max: ") {
            let n: i64 = rest
                .parse()
                .unwrap_or_else(|e| panic!("non-integer Mem_max {rest:?}: {e}"));
            assert!(n > 0, "Mem_max must only be written when > 0, got {n}");
            mem = Some(n);
            out.push_str("# Mem_max: <bytes>");
        } else if let Some(rest) = line.strip_prefix("# Disk_max: ") {
            let n: i64 = rest
                .parse()
                .unwrap_or_else(|e| panic!("non-integer Disk_max {rest:?}: {e}"));
            assert!(n > 0, "Disk_max must only be written when > 0, got {n}");
            disk = Some(n);
            out.push_str("# Disk_max: <bytes>");
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    (out, mem, disk)
}

/// Executes `sql`, drains all rows, invokes `before_close(&mut s)` while the statement's
/// trackers are still attached to `mem_root` / `disk_root`, and closes the result set.
fn run_with_hook(s: &mut Session, sql: &str, before_close: impl FnOnce(&mut Session)) -> usize {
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
        before_close(s);
        rs.close(s).await.unwrap();
        rows
    })
}

/// Runs `sql` and returns all rows as `(i64, i64, i64, i64)` tuples.
fn query_i64x4(s: &mut Session, sql: &str) -> Vec<(i64, i64, i64, i64)> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .unwrap_or_else(|| panic!("{sql}: no record set"));
        let mut out = Vec::new();
        loop {
            let mut chk = rs.new_chunk().unwrap();
            rs.next(s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for row_idx in 0..chk.num_rows() {
                let row = chk.get_row(row_idx);
                out.push((
                    row.get_int64(0),
                    row.get_int64(1),
                    row.get_int64(2),
                    row.get_int64(3),
                ));
            }
        }
        rs.close(s).await.unwrap();
        out
    })
}

/// A statement whose statement memory / disk trackers consume `> 0` bytes emits `# Mem_max:`
/// and `# Disk_max:` (and omits each when `0`), pins the whole masked slow-log record, and
/// exposes `AVG_MEM`, `MAX_MEM`, `AVG_DISK`, `MAX_DISK` in `information_schema.statements_summary`.
#[test]
fn slow_log_and_summary_record_mem_max_and_disk_max() {
    let _serial = serial();
    let mut s = literal_select_session();
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    futures::executor::block_on(b.init_with_db_infos(vec![], vec![], vec![], 1)).unwrap();
    s.set_domain_info_schema(Arc::new(futures::executor::block_on(b.build(1))));
    // Dedicated schema keeps this test's summary rows isolated in the process-wide map.
    s.vars_mut().current_db = "MemDiskSummaryTest".to_owned();

    // 1. Non-zero Mem_max only (Disk_max == 0 -> omitted in slow log, 0 in summary).
    let sql_mem = "SELECT 'mem only marker'";
    let text_mem = with_slow_log_threshold_zero(|| {
        assert_eq!(
            run_with_hook(&mut s, sql_mem, |se| {
                se.vars()
                    .stmt_ctx()
                    .mem_tracker
                    .as_ref()
                    .expect("stmt mem_tracker attached")
                    .consume(2048)
                    .unwrap();
            }),
            1
        );
    });
    let records = slow_log_records_with(&text_mem, "mem only marker");
    assert_eq!(records.len(), 1, "{text_mem}");
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    let masked = mask_slow_log_record(&records[0]).replace(&encoded, "<encoded plan>");
    let (got, mem_val, disk_val) = mask_mem_disk_fields(&masked);
    assert!(mem_val.unwrap() >= 2048);
    assert_eq!(disk_val, None);
    let want_mem = select_literal_record(sql_mem)
        .replace("# DB: slowlogtest\n", "# DB: memdisksummarytest\n")
        .replace(
            "# Prepared: false\n",
            "# Mem_max: <bytes>\n# Prepared: false\n",
        );
    assert_eq!(got, want_mem);

    let summary = query_i64x4(
        &mut s,
        "SELECT AVG_MEM, MAX_MEM, AVG_DISK, MAX_DISK \
         FROM information_schema.statements_summary \
         WHERE SCHEMA_NAME = 'memdisksummarytest' \
           AND DIGEST = 'e1c71d1661ae46e09b7aaec1c390957f0d6260410df4e4bc71b9c8d681021471'",
    );
    assert_eq!(summary, vec![(mem_val.unwrap(), mem_val.unwrap(), 0, 0)]);

    // 2. Second execution of the same digest with higher Mem_max AND non-zero Disk_max.
    let sql_both = "SELECT 'mem and disk marker'";
    let text_both = with_slow_log_threshold_zero(|| {
        assert_eq!(
            run_with_hook(&mut s, sql_both, |se| {
                se.vars()
                    .stmt_ctx()
                    .mem_tracker
                    .as_ref()
                    .expect("stmt mem_tracker attached")
                    .consume(4096)
                    .unwrap();
                se.vars()
                    .stmt_ctx()
                    .disk_tracker
                    .as_ref()
                    .expect("stmt disk_tracker attached")
                    .consume(1024)
                    .unwrap();
            }),
            1
        );
    });
    let records = slow_log_records_with(&text_both, "mem and disk marker");
    assert_eq!(records.len(), 1, "{text_both}");
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    let masked = mask_slow_log_record(&records[0]).replace(&encoded, "<encoded plan>");
    let (got, mem_val2, disk_val2) = mask_mem_disk_fields(&masked);
    assert!(mem_val2.unwrap() >= 4096);
    assert_eq!(disk_val2, Some(1024));
    let want_both = select_literal_record(sql_both)
        .replace("# DB: slowlogtest\n", "# DB: memdisksummarytest\n")
        .replace(
            "# Prepared: false\n",
            "# Mem_max: <bytes>\n# Disk_max: <bytes>\n# Prepared: false\n",
        );
    assert_eq!(got, want_both);

    let summary = query_i64x4(
        &mut s,
        "SELECT AVG_MEM, MAX_MEM, AVG_DISK, MAX_DISK \
         FROM information_schema.statements_summary \
         WHERE SCHEMA_NAME = 'memdisksummarytest' \
           AND DIGEST = 'e1c71d1661ae46e09b7aaec1c390957f0d6260410df4e4bc71b9c8d681021471'",
    );
    let m1 = mem_val.unwrap();
    let m2 = mem_val2.unwrap();
    assert_eq!(summary, vec![((m1 + m2) / 2, m1.max(m2), 512, 1024)]);
}

/// `tidb_slow_log_rules` on `Mem_max` and `Disk_max` are accepted and match statements using
/// the session's `mem_root` / `disk_root` peak bytes.
#[test]
fn mem_max_and_disk_max_slow_log_rules_filter_statements() {
    let _serial = serial();
    let mut s = literal_select_session();
    s.vars_mut()
        .set_system_var("tidb_slow_log_rules", "Mem_max:1024;Disk_max:512")
        .unwrap();

    // Raise threshold above normal query time so only the rules decide whether to log.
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
    let prev_threshold = tidb_base::config::get_global_config()
        .instance
        .slow_threshold;
    tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 60_000);

    // 0-byte literal select does not match either rule.
    assert_eq!(run(&mut s, "SELECT 'rule below threshold'"), 1);
    // Mem_max >= 1024 matches the first rule.
    assert_eq!(
        run_with_hook(&mut s, "SELECT 'rule matches mem'", |se| {
            se.vars()
                .stmt_ctx()
                .mem_tracker
                .as_ref()
                .unwrap()
                .consume(2048)
                .unwrap();
        }),
        1
    );
    // Disk_max >= 512 matches the second rule even with Mem_max == 0.
    assert_eq!(
        run_with_hook(&mut s, "SELECT 'rule matches disk'", |se| {
            se.vars()
                .stmt_ctx()
                .disk_tracker
                .as_ref()
                .unwrap()
                .consume(768)
                .unwrap();
        }),
        1
    );

    tidb_base::config::update_global_config(|c| c.instance.slow_threshold = prev_threshold);
    let text = slow_sink.snapshot_string();
    assert_eq!(
        slow_log_records_with(&text, "rule below threshold").len(),
        0,
        "{text}"
    );
    assert_eq!(
        slow_log_records_with(&text, "rule matches mem").len(),
        1,
        "{text}"
    );
    assert_eq!(
        slow_log_records_with(&text, "rule matches disk").len(),
        1,
        "{text}"
    );
}

/// `USE <db>` executes on the new stack via `SimpleExec::execute_use`:
/// - sets `current_db`, `collation_database` / `character_set_database`, and
///   `current_db_changed = (dbname != prev_db)`;
/// - when `USE` itself is slow-logged (`slow_threshold = 0`), its own record emits
///   `use <lowercase_db>;` and clears `current_db_changed`, so the following `SELECT`
///   omits `use <db>;` and never lists `use` in `# Blocked_fields:`;
/// - when `USE` is faster than the slow threshold, `current_db_changed` stays `true`
///   until the next slow statement emits `use <lowercase_db>;` and clears it;
/// - repeating `USE <same_db>` clears `current_db_changed` (matching Go `!=`);
/// - empty DB (`1046`), missing DB (`1049`), and unauthorized DB (`1044`, checked
///   before `SchemaByName`) fail without modifying `current_db` or `current_db_changed`.
#[test]
fn use_db_slow_log_emits_use_line_and_tracks_current_db_changed() {
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_infoschema::new_builder;
    use tidb_model::{DBInfo, StatePublic};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::CIStr;
    use tidb_privilege::cache::{Handle, MySQLPrivilege, TablesPrivRecord, UserRecord};
    use tidb_privilege::privileges::UserPrivileges;

    let run_no_rows = |s: &mut Session, sql: &str| {
        let res = futures::executor::block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(res.is_none(), "{sql}: expected no result set");
    };
    let run_err = |s: &mut Session, sql: &str| -> Error {
        match futures::executor::block_on(s.execute_stmt(parse(sql), sql)) {
            Ok(_) => panic!("{sql}: expected error"),
            Err(e) => e,
        }
    };

    let _lock = serial();
    let is = futures::executor::block_on(async {
        let db1 = DBInfo {
            id: 1,
            name: CIStr::new("DbOne"),
            charset: "utf8".to_owned(),
            collate: "utf8_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        };
        let db2 = DBInfo {
            id: 2,
            name: CIStr::new("db_two"),
            charset: "latin1".to_owned(),
            collate: "latin1_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        };
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db1, db2], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        Arc::new(b.build(u64::MAX).await)
    });

    let mut s = session();
    s.set_domain_info_schema(is);
    s.vars_mut().user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // 1. Threshold = 0: `USE DbOne` itself is slow-logged with `use dbone;\nUSE DbOne;\n`
    //    and clears `current_db_changed`; the following SELECT does NOT emit `use dbone;`.
    let out1 = with_slow_log_threshold_zero(|| {
        run_no_rows(&mut s, "USE DbOne");
        assert_eq!(s.vars().current_db, "DbOne");
        assert!(!s.vars().current_db_changed);
        assert_eq!(
            s.vars()
                .systems()
                .get("collation_database")
                .map(String::as_str),
            Some("utf8_bin")
        );
        assert_eq!(
            s.vars()
                .systems()
                .get("character_set_database")
                .map(String::as_str),
            Some("utf8")
        );
        assert_eq!(run(&mut s, "SELECT /* after slow use */ 1"), 1);
    });
    let use_recs = slow_log_records_with(&out1, "USE DbOne;");
    assert_eq!(use_recs.len(), 1, "{out1}");
    assert!(
        use_recs[0].ends_with("use dbone;\nUSE DbOne;\n"),
        "expected `use dbone;` before `USE DbOne;`:\n{}",
        use_recs[0]
    );
    assert!(
        !use_recs[0].contains(",use") && !use_recs[0].contains("Blocked_fields: use"),
        "unexpected `use` in Blocked_fields:\n{}",
        use_recs[0]
    );
    let sel_recs = slow_log_records_with(&out1, "after slow use");
    assert_eq!(sel_recs.len(), 1, "{out1}");
    assert!(sel_recs[0].contains("# DB: dbone\n"), "{}", sel_recs[0]);
    assert!(!sel_recs[0].contains("\nuse "), "{}", sel_recs[0]);
    assert!(
        !sel_recs[0].contains(",use") && !sel_recs[0].contains("Blocked_fields: use"),
        "{}",
        sel_recs[0]
    );

    // 2. High threshold during `USE db_two`: not slow-logged, so `current_db_changed` stays
    //    `true`; the first subsequent slow SELECT emits `use db_two;` and clears it, and the
    //    second SELECT omits `use db_two;`.
    let out2 = with_slow_log_threshold_zero(|| {
        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 60_000);
        run_no_rows(&mut s, "USE db_two");
        assert_eq!(s.vars().current_db, "db_two");
        assert!(s.vars().current_db_changed);
        assert_eq!(
            s.vars()
                .systems()
                .get("collation_database")
                .map(String::as_str),
            Some("latin1_bin")
        );
        assert_eq!(
            s.vars()
                .systems()
                .get("character_set_database")
                .map(String::as_str),
            Some("latin1")
        );

        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 0);
        assert_eq!(run(&mut s, "SELECT /* first after fast use */ 2"), 1);
        assert!(!s.vars().current_db_changed);
        assert_eq!(run(&mut s, "SELECT /* second after fast use */ 3"), 1);
    });
    assert!(
        slow_log_records_with(&out2, "USE db_two;").is_empty(),
        "fast USE must not be logged:\n{out2}"
    );
    let first = slow_log_records_with(&out2, "first after fast use");
    assert_eq!(first.len(), 1, "{out2}");
    assert!(
        first[0].ends_with("use db_two;\nSELECT /* first after fast use */ 2;\n"),
        "first slow SELECT must emit `use db_two;`:\n{}",
        first[0]
    );
    let second = slow_log_records_with(&out2, "second after fast use");
    assert_eq!(second.len(), 1, "{out2}");
    assert!(
        !second[0].contains("\nuse "),
        "second slow SELECT must NOT repeat `use db_two;`:\n{}",
        second[0]
    );

    // 3. Repeating `USE <same_db>` clears `current_db_changed` (Go `dbname.O != vars.CurrentDB`).
    let out3 = with_slow_log_threshold_zero(|| {
        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 60_000);
        run_no_rows(&mut s, "USE DbOne");
        assert!(s.vars().current_db_changed);
        run_no_rows(&mut s, "USE DbOne");
        assert!(!s.vars().current_db_changed);

        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 0);
        assert_eq!(run(&mut s, "SELECT /* after repeat use */ 4"), 1);
    });
    let rep = slow_log_records_with(&out3, "after repeat use");
    assert_eq!(rep.len(), 1, "{out3}");
    assert!(
        !rep[0].contains("\nuse "),
        "repeat USE of same DB must clear current_db_changed:\n{}",
        rep[0]
    );

    // 4. Error paths: empty DB (1046), missing DB (1049), and unauthorized DB (1044, checked
    //    before SchemaByName) preserve `current_db` and `current_db_changed`.
    s.vars_mut().current_db_changed = true;
    let err_empty = run_err(&mut s, "USE ``");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err_empty).code,
        tidb_base::errno::ErrNoDB,
        "{err_empty:?}"
    );
    assert_eq!(s.vars().current_db, "DbOne");
    assert!(s.vars().current_db_changed);

    let err_missing = run_err(&mut s, "USE no_such_db");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err_missing).code,
        tidb_base::errno::ErrBadDB,
        "{err_missing:?}"
    );
    assert_eq!(s.vars().current_db, "DbOne");
    assert!(s.vars().current_db_changed);

    let mut privs = MySQLPrivilege::new();
    privs.add_user(UserRecord::new(
        "%",
        "limited",
        tidb_base::mysql::PrivilegeType(0),
    ));
    privs.add_table_priv(TablesPrivRecord::new(
        "limited",
        "%",
        "dbone",
        "t",
        tidb_base::mysql::SelectPriv,
    ));
    let handle = Arc::new(Handle::new(privs));
    s.vars_mut().user = Some(UserIdentity {
        username: "limited".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new("limited", "%", handle))));
    let err_denied = run_err(&mut s, "USE db_two");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err_denied).code,
        tidb_base::errno::ErrDBaccessDenied,
        "{err_denied:?}"
    );
    // Checked before SchemaByName: even a nonexistent DB returns 1044 for an unauthorized user.
    let err_denied_missing = run_err(&mut s, "USE ghost_db");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err_denied_missing).code,
        tidb_base::errno::ErrDBaccessDenied,
        "{err_denied_missing:?}"
    );
    assert_eq!(s.vars().current_db, "DbOne");
    assert!(s.vars().current_db_changed);
}

/// Prepared `USE <db>` (`COM_STMT_PREPARE` + `COM_STMT_EXECUTE`) builds the `Simple` plan at
/// prepare time (enforcing `1046 ErrNoDB` on empty DB name) and runs `SimpleExec::execute_use`
/// on execute, emitting `use <lowercase_db>;` with `# Prepared: true` in the slow log.
#[test]
fn prepared_use_db_emits_slow_log_use_line_and_enforces_empty_db_at_prepare() {
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_infoschema::new_builder;
    use tidb_model::{DBInfo, StatePublic};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::CIStr;

    let _lock = serial();
    let is = futures::executor::block_on(async {
        let db1 = DBInfo {
            id: 1,
            name: CIStr::new("DbOne"),
            charset: "utf8".to_owned(),
            collate: "utf8_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        };
        let db2 = DBInfo {
            id: 2,
            name: CIStr::new("db_two"),
            charset: "latin1".to_owned(),
            collate: "latin1_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        };
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db1, db2], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        Arc::new(b.build(u64::MAX).await)
    });

    let mut s = session();
    s.set_domain_info_schema(is);
    s.vars_mut().user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // Empty DB name fails at prepare time with 1046 ErrNoDB (matching Go plan_cache_utils.go).
    let err_empty = futures::executor::block_on(s.prepare_stmt("USE ``"))
        .expect_err("empty prepared USE must fail at prepare time");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err_empty).code,
        tidb_base::errno::ErrNoDB,
        "{err_empty:?}"
    );

    let p_two = futures::executor::block_on(s.prepare_stmt("USE db_two")).unwrap();
    assert_eq!(p_two.param_count, 0);
    assert!(p_two.fields.is_empty());

    let p_one = futures::executor::block_on(s.prepare_stmt("USE DbOne")).unwrap();
    assert_eq!(p_one.param_count, 0);
    assert!(p_one.fields.is_empty());

    // 1. Fast prepared USE (high threshold): leaves `current_db_changed = true` for next SELECT.
    let out1 = with_slow_log_threshold_zero(|| {
        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 60_000);
        let rs =
            futures::executor::block_on(s.execute_prepared_stmt(p_two.stmt_id, vec![])).unwrap();
        assert!(rs.is_none());
        assert_eq!(s.vars().current_db, "db_two");
        assert!(s.vars().current_db_changed);
        assert_eq!(
            s.vars()
                .systems()
                .get("collation_database")
                .map(String::as_str),
            Some("latin1_bin")
        );

        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 0);
        assert_eq!(run(&mut s, "SELECT /* after fast prep use */ 1"), 1);
        assert!(!s.vars().current_db_changed);
    });
    let sel_recs = slow_log_records_with(&out1, "after fast prep use");
    assert_eq!(sel_recs.len(), 1, "{out1}");
    assert!(
        sel_recs[0].ends_with("use db_two;\nSELECT /* after fast prep use */ 1;\n"),
        "expected `use db_two;` after fast prepared USE:\n{}",
        sel_recs[0]
    );

    // 2. Slow prepared USE (threshold = 0): logs `use dbone;\nUSE DbOne;\n` with Prepared: true
    //    and clears `current_db_changed`.
    let out2 = with_slow_log_threshold_zero(|| {
        let rs =
            futures::executor::block_on(s.execute_prepared_stmt(p_one.stmt_id, vec![])).unwrap();
        assert!(rs.is_none());
        assert_eq!(s.vars().current_db, "DbOne");
        assert!(!s.vars().current_db_changed);
        assert_eq!(run(&mut s, "SELECT /* after slow prep use */ 2"), 1);
    });
    let use_recs = slow_log_records_with(&out2, "USE DbOne;");
    assert_eq!(use_recs.len(), 1, "{out2}");
    assert!(
        use_recs[0].contains("# Prepared: true\n"),
        "{}",
        use_recs[0]
    );
    assert!(
        use_recs[0].ends_with("use dbone;\nUSE DbOne;\n"),
        "expected `use dbone;` on slow prepared USE:\n{}",
        use_recs[0]
    );
    let sel2 = slow_log_records_with(&out2, "after slow prep use");
    assert_eq!(sel2.len(), 1, "{out2}");
    assert!(!sel2[0].contains("\nuse "), "{}", sel2[0]);
}
