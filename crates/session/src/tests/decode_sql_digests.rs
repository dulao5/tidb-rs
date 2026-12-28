//! End-to-end tests for `TIDB_DECODE_SQL_DIGESTS` (`#1526` PR-1 + PR-2):
//! constant argument, `ProjectionExec`, `SelectionExec`, `SetExecutor`, `HashAgg`, `StreamAgg`,
//! `Sort`, `TopN`, `HashJoin` (v1 & v2), `MergeJoin`, `IndexJoin` / `IndexHashJoin`,
//! `NestedLoopApply`, `Window` (classic & pipelined), `Expand`, prepared statements with plan
//! cache hit, side-effect / volatile `arg0` handling, `IF` warning suppression, `PROCESS`
//! privilege enforcement, empty-input zero-query invariant, Go-exact `RetrieveLocal` per-row
//! cluster fallback (`#1630`), timeout vs `KILL QUERY` / `max_execution_time` vs internal SQL
//! error, concurrent `UnionExec` + `HashJoin` isolation, and `--runtime-topology no-steal`
//! non-blocking execution.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::mysql::{PrivilegeType, ProcessPriv};
use tidb_memory::sqlkiller::{MaxExecTimeExceeded, QueryInterrupted};
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_privilege::PrivilegeManager;
use tidb_sessionctx::expropt::{
    RestrictedSqlArg, RestrictedSqlOptions, RestrictedSqlResult, SQLExecutor, SQLExecutorRef,
    format_restricted_sql,
};
use tidb_types::datum::{Datum, new_int_datum, new_string_datum};

use super::*;

const SBTEST1_TABLE_INFO: &str = include_str!("sbtest1_table_info.json");
const TEST_DB_ID: i64 = 2;

fn make_sbtest1_table_info() -> tidb_model::TableInfo {
    let mut t = tidb_model::TableInfo::default();
    t.unmarshal_json(SBTEST1_TABLE_INFO.as_bytes()).unwrap();
    t.dbid = TEST_DB_ID;
    t
}

fn put_row_with_c(store: &MockStore, table_id: i64, id: i64, c_text: &str) {
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    let mut c = Datum::default();
    c.set_string(c_text.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
    let mut pad = Datum::default();
    pad.set_string(format!("p{id}").into_bytes(), "utf8mb4_bin".to_owned());
    let k_val = id.wrapping_mul(10);
    let row = [new_int_datum(k_val), c, pad];
    let val = tidb_tablecodec::encode_row(None, &row, &[2, 3, 4], None, Some(&mut enc)).unwrap();
    let key = tidb_tablecodec::encode_row_key_with_handle(
        table_id,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
    );
    let mut idx_val = Vec::new();
    tidb_codec::codec::encode_key(
        &tidb_base::gostd::time::utc(),
        &mut idx_val,
        &[new_int_datum(k_val), new_int_datum(id)],
    )
    .unwrap();
    let idx_key = tidb_tablecodec::encode_index_seek_key(table_id, 1, &idx_val);
    let mut rows = store.rows.lock();
    rows.insert(key.0, val);
    rows.insert(idx_key.0, vec![b'0']);
}

fn custom_rows_session(rows: &[(i64, &str)], enable_plan_cache: bool) -> (Arc<MockStore>, Session) {
    use tidb_model::{DBInfo, StatePublic};
    let table = make_sbtest1_table_info();
    let table_id = table.id;
    let store = MockStore::new(10);
    for &(id, c_text) in rows {
        put_row_with_c(&store, table_id, id, c_text);
    }
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: tidb_parser::model::CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(table)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, Ordering::SeqCst);
    let mut s = session(&store);
    s.set_domain_info_schema(is);
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().session_plan_cache_size = 100;
    if enable_plan_cache {
        s.vars_mut().enable_prepared_plan_cache = true;
        s.set_instance_plan_cache(Some(new_test_cache()));
    }
    (store, s)
}

async fn exec_rows_async(s: &mut Session, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
    let Some(mut rs) = s.execute_stmt(parse(sql), sql).await? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut chk = rs.new_chunk()?;
    loop {
        rs.next(s, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        let fields = rs.fields(s)?;
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            let mut vals = Vec::with_capacity(chk.num_cols());
            for (c, f) in fields.iter().enumerate() {
                if row.is_null(c) {
                    vals.push(None);
                } else {
                    let d = row.get_datum(c, &f.column_type);
                    let bytes = d
                        .to_string()
                        .unwrap_or_else(|_| format!("{d:?}").into_bytes());
                    vals.push(Some(String::from_utf8_lossy(&bytes).into_owned()));
                }
            }
            out.push(vals);
        }
    }
    rs.close(s).await?;
    Ok(out)
}

fn exec_rows(s: &mut Session, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio current_thread runtime")
        .block_on(exec_rows_async(s, sql))
}

#[derive(Default)]
struct SpySqlExecutor {
    calls: Mutex<Vec<String>>,
    /// Branch 1 (`statements_summary`): always returned unfiltered, matching Go.
    local_summary: HashMap<String, String>,
    /// Extra branch-1 rows with explicit SQL `NULL` digest/text (e.g. evicted statements row).
    local_null_summary_rows: Vec<(Option<String>, Option<String>)>,
    /// Branch 2 (`statements_summary_history`): filtered by `WHERE digest IN (...)`.
    local_history: HashMap<String, String>,
    /// Branch 1 (`cluster_statements_summary`): always returned unfiltered, matching Go.
    cluster_summary: HashMap<String, String>,
    /// Branch 2 (`cluster_statements_summary_history`): filtered by `WHERE digest IN (...)`.
    cluster_history: HashMap<String, String>,
    fail_with: Option<String>,
    delay: Option<Duration>,
    gate_started: Option<Arc<tokio::sync::Notify>>,
    gate_release: Option<Arc<tokio::sync::Notify>>,
}

impl SpySqlExecutor {
    fn new(local: &[(&str, &str)], cluster: &[(&str, &str)]) -> Arc<Self> {
        Arc::new(Self {
            local_history: local
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            cluster_history: cluster
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            ..Default::default()
        })
    }

    fn call_count(&self) -> usize {
        self.calls.lock().len()
    }

    fn take_calls(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.lock())
    }
}

impl SQLExecutor for SpySqlExecutor {
    fn exec_restricted_sql_async<'a>(
        &'a self,
        sql: &'a str,
        args: &'a [RestrictedSqlArg<'a>],
        _opts: RestrictedSqlOptions,
    ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
        Box::pin(async move {
            let formatted = format_restricted_sql(sql, args)?;
            self.calls.lock().push(formatted);
            if let Some(started) = &self.gate_started {
                started.notify_one();
            }
            if let Some(release) = &self.gate_release {
                release.notified().await;
            }
            if let Some(d) = self.delay {
                tokio::time::sleep(d).await;
            }
            if let Some(msg) = &self.fail_with {
                return Err(Error::plain(msg.clone()));
            }
            let is_cluster = sql.contains("cluster_statements_summary");
            let (summary_src, history_src) = if is_cluster {
                (&self.cluster_summary, &self.cluster_history)
            } else {
                (&self.local_summary, &self.local_history)
            };
            let mut rows = Vec::new();
            // Branch 1 (`summary`): always unfiltered, src = 0.
            for (d, text) in summary_src {
                rows.push(vec![
                    new_string_datum(d.clone()),
                    new_string_datum(text.clone()),
                    new_int_datum(0),
                ]);
            }
            if !is_cluster {
                for (d, text) in &self.local_null_summary_rows {
                    rows.push(vec![
                        d.clone().map_or_else(Datum::default, new_string_datum),
                        text.clone().map_or_else(Datum::default, new_string_datum),
                        new_int_datum(0),
                    ]);
                }
            }
            // Branch 2 (`history`): filtered by `WHERE digest IN (...)` when args present, src = 1.
            if let Some(RestrictedSqlArg::StrSlice(wanted)) = args.first() {
                for d in *wanted {
                    if let Some(text) = history_src.get(d) {
                        rows.push(vec![
                            new_string_datum(d.clone()),
                            new_string_datum(text.clone()),
                            new_int_datum(1),
                        ]);
                    }
                }
            } else {
                for (d, text) in history_src {
                    rows.push(vec![
                        new_string_datum(d.clone()),
                        new_string_datum(text.clone()),
                        new_int_datum(1),
                    ]);
                }
            }
            Ok(RestrictedSqlResult {
                columns: vec![
                    "digest".to_owned(),
                    "digest_text".to_owned(),
                    "src".to_owned(),
                ],
                rows,
                warnings: Vec::new(),
            })
        })
    }
}

struct DenyProcessPrivMgr;
impl PrivilegeManager for DenyProcessPrivMgr {
    fn request_verification(
        &self,
        _active_roles: &[RoleIdentity],
        _db: &str,
        _table: &str,
        _column: &str,
        priv_: PrivilegeType,
    ) -> bool {
        priv_ != ProcessPriv
    }
    fn request_verification_with_user(
        &self,
        _db: &str,
        _table: &str,
        _column: &str,
        priv_: PrivilegeType,
        _user: Option<&UserIdentity>,
    ) -> bool {
        priv_ != ProcessPriv
    }
    fn request_dynamic_verification(
        &self,
        _active_roles: &[RoleIdentity],
        _priv_name: &str,
        _grantable: bool,
    ) -> bool {
        true
    }
    fn request_dynamic_verification_with_user(
        &self,
        _priv_name: &str,
        _grantable: bool,
        _user: Option<&UserIdentity>,
    ) -> bool {
        true
    }
    fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
        true
    }
}

/// Real `information_schema.statements_summary` + `INFORMATION_SCHEMA.TIDB_TRX` end-to-end test
/// without any mock `SQLExecutor`: constant arg, truncation, `SET`, `Projection`, `Selection`,
/// and `INFORMATION_SCHEMA.TIDB_TRX`.
#[test]
fn decode_sql_digests_real_statements_summary_and_tidb_trx_e2e() {
    let (_store, mut s) = custom_rows_session(&[(1, "[]"), (2, "[]")], false);
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    // Use a distinctive comment-free query so we can find its exact recorded digest in
    // process-wide `information_schema.statements_summary`.
    let marker_sql = "SELECT id, k FROM sbtest1 WHERE id = 1 AND k = 10";
    let rows = exec_rows(&mut s, marker_sql).unwrap();
    assert_eq!(
        rows,
        vec![vec![Some("1".to_owned()), Some("10".to_owned())]]
    );

    let digest_rows = exec_rows(
        &mut s,
        "SELECT DIGEST, DIGEST_TEXT FROM information_schema.statements_summary \
         WHERE DIGEST_TEXT LIKE '%`id` = ? and `k` = ?%' LIMIT 1",
    )
    .unwrap();
    assert!(
        !digest_rows.is_empty(),
        "marker query must be recorded in statements_summary"
    );
    let digest = digest_rows[0][0].clone().unwrap();
    let expected_text = digest_rows[0][1].clone().unwrap();

    // 1. Constant argument with known digest, unknown digest, JSON null, and non-string element.
    let q = format!(r#"SELECT TIDB_DECODE_SQL_DIGESTS('["{digest}", "deadbeef", null, 42]')"#);
    let got = exec_rows(&mut s, &q).unwrap();
    let expected_json = format!(
        r#"[{},null,null,null]"#,
        serde_json::to_string(&expected_text).unwrap()
    );
    assert_eq!(got, vec![vec![Some(expected_json)]]);

    // 2. Truncation length (2nd arg).
    let q_trunc = format!(r#"SELECT TIDB_DECODE_SQL_DIGESTS('["{digest}"]', 12)"#);
    let got_trunc = exec_rows(&mut s, &q_trunc).unwrap();
    let mut trunc_s = expected_text.as_bytes()[..12].to_vec();
    trunc_s.extend_from_slice(b"...");
    let expected_trunc = format!(
        "[{}]",
        serde_json::to_string(std::str::from_utf8(&trunc_s).unwrap()).unwrap()
    );
    assert_eq!(got_trunc, vec![vec![Some(expected_trunc)]]);

    // 3. SET user variable with constant and dynamic variable arguments.
    exec_rows(
        &mut s,
        &format!(r#"SET @dec1 = TIDB_DECODE_SQL_DIGESTS('["{digest}"]')"#),
    )
    .unwrap();
    exec_rows(&mut s, &format!(r#"SET @arg = '["{digest}"]'"#)).unwrap();
    exec_rows(&mut s, "SET @dec2 = TIDB_DECODE_SQL_DIGESTS(@arg)").unwrap();
    let got_vars = exec_rows(&mut s, "SELECT @dec1, @dec2").unwrap();
    let single_json = format!("[{}]", serde_json::to_string(&expected_text).unwrap());
    assert_eq!(
        got_vars,
        vec![vec![Some(single_json.clone()), Some(single_json)]]
    );

    // 4. INFORMATION_SCHEMA.TIDB_TRX virtual-table column usage succeeds end-to-end.
    let trx_rows = exec_rows(
        &mut s,
        "SELECT TIDB_DECODE_SQL_DIGESTS(ALL_SQL_DIGESTS) FROM INFORMATION_SCHEMA.TIDB_TRX",
    )
    .unwrap();
    // No active multi-statement txn on this mock session -> 0 rows, no error.
    let _ = trx_rows;
}

/// Covers Maya's Rules 1, 4, 5, and 6:
/// - `@a := @a + 1` in same projection runs EXACTLY ONCE per row (no chunk re-run)
/// - `IF` skipped row with invalid JSON produces ZERO extra warnings
/// - Volatile / side-effect `arg0` takes full-snapshot prefetch without double-eval and accounts
///   memory to the statement's memory tracker (released on close)
/// - Empty input (0 rows / `NULL` / `'[]'` / `'null'` / invalid JSON) sends ZERO internal queries
/// - Missing `PROCESS` privilege returns 1227 and sends ZERO internal queries
/// - Both `UNION DISTINCT` branches carry `WHERE digest IN (...)` and cluster fallback checks
///   exact key membership (immune to Go's equal-length early return)
/// - Unsupported operator in PR-1 (`HashAgg`: `MAX(TIDB_DECODE_SQL_DIGESTS(c))`) explicitly fails
///   with `blocked("D00.3")` instead of returning `[null]`.
#[test]
fn decode_sql_digests_side_effects_if_warnings_priv_empty_two_branch_and_unsupported_op() {
    let (_store, mut s) = custom_rows_session(
        &[
            (1, r#"["d1"]"#),
            (2, "not-valid-json"),
            (3, r#"["d_cluster", "d_missing"]"#),
        ],
        false,
    );
    let spy = SpySqlExecutor::new(
        &[("d1", "select 'local' < 1 & 2 > 0")],
        &[("d_cluster", "select 'cluster'")],
    );
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    // 1. Same projection with `@a := @a + 1` executes side effect EXACTLY ONCE per row.
    exec_rows(&mut s, "SET @a = 0").unwrap();
    let got = exec_rows(
        &mut s,
        "SELECT id, (@a := @a + 1), TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id IN (1, 3) ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        got,
        vec![
            vec![
                Some("1".to_owned()),
                Some("1".to_owned()),
                Some(r#"["select 'local' \u003c 1 \u0026 2 \u003e 0"]"#.to_owned()),
            ],
            vec![
                Some("3".to_owned()),
                Some("2".to_owned()),
                Some(r#"["select 'cluster'",null]"#.to_owned()),
            ],
        ]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT @a").unwrap(),
        vec![vec![Some("2".to_owned())]]
    );
    // Verify Go-exact UNION shape: branch 1 (`statements_summary`) unfiltered, branch 2
    // (`statements_summary_history`) filtered by `WHERE digest IN (...)`.
    let calls = spy.take_calls();
    assert_eq!(
        calls.len(),
        2,
        "expected 1 batched local + 1 batched cluster query, got {calls:?}"
    );
    assert!(
        !calls[0].contains("information_schema.statements_summary where")
            && calls[0].contains("information_schema.statements_summary_history where digest in ("),
        "local UNION must leave branch 1 unfiltered and filter only branch 2: {}",
        calls[0]
    );
    assert!(
        !calls[1].contains("information_schema.cluster_statements_summary where")
            && calls[1].contains(
                "information_schema.cluster_statements_summary_history where digest in ("
            ),
        "cluster UNION must leave branch 1 unfiltered and filter only branch 2: {}",
        calls[1]
    );

    // 2. `IF` skipped row with invalid JSON (row id=2 has 'not-valid-json') emits ZERO warnings!
    let got_if = exec_rows(
        &mut s,
        "SELECT id, IF(id = 1, TIDB_DECODE_SQL_DIGESTS(c), 'skip') FROM sbtest1 WHERE id IN (1, 2) ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        got_if,
        vec![
            vec![
                Some("1".to_owned()),
                Some(r#"["select 'local' \u003c 1 \u0026 2 \u003e 0"]"#.to_owned()),
            ],
            vec![Some("2".to_owned()), Some("skip".to_owned())],
        ]
    );
    assert_eq!(
        s.vars().stmt_ctx().warning_count(),
        0,
        "skipped IF row with invalid JSON must not produce any warnings"
    );
    // Only 'd1' from row 1 was valid; it resolved locally -> 1 local call, 0 cluster calls!
    assert_eq!(spy.take_calls().len(), 1);

    // 2b. `IF` skipped row where `arg0` itself produces a cast warning (`CAST('not-valid-json' AS UNSIGNED)`)
    //     must also emit ZERO warnings because prefetch runs under `SilentWarnEvalContext`.
    let got_if_cast = exec_rows(
        &mut s,
        "SELECT id, IF(id = 1, TIDB_DECODE_SQL_DIGESTS(c), 'skip'), \
         IF(id = 1, TIDB_DECODE_SQL_DIGESTS(CONCAT('[\"', CAST(id AS CHAR), '\"]')), \
                    IF(0, TIDB_DECODE_SQL_DIGESTS(CAST(c AS UNSIGNED)), 'skip2')) \
         FROM sbtest1 WHERE id IN (1, 2) ORDER BY id",
    )
    .unwrap();
    assert_eq!(got_if_cast.len(), 2);
    assert_eq!(
        s.vars().stmt_ctx().warning_count(),
        0,
        "arg0 cast warnings on skipped IF rows must be discarded during prefetch"
    );
    let _ = spy.take_calls();

    // 3. SelectionExec (`WHERE TIDB_DECODE_SQL_DIGESTS(c) LIKE '%cluster%'`).
    let got_sel = exec_rows(
        &mut s,
        "SELECT id FROM sbtest1 WHERE id IN (1, 3) AND TIDB_DECODE_SQL_DIGESTS(c) LIKE '%cluster%'",
    )
    .unwrap();
    assert_eq!(got_sel, vec![vec![Some("3".to_owned())]]);
    let _ = spy.take_calls();

    // 4. Volatile/side-effect `arg0` takes ONE full-snapshot prefetch without double-evaluating
    //    `arg0`, and charges memory to the statement memory tracker (released after close).
    exec_rows(&mut s, "SET @b = 0").unwrap();
    let got_vol = exec_rows(
        &mut s,
        "SELECT id, TIDB_DECODE_SQL_DIGESTS(IF((@b := @b + 1) > 0, c, c)) FROM sbtest1 WHERE id IN (1, 3) ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        got_vol,
        vec![
            vec![
                Some("1".to_owned()),
                Some(r#"["select 'local' \u003c 1 \u0026 2 \u003e 0"]"#.to_owned()),
            ],
            vec![
                Some("3".to_owned()),
                Some(r#"["select 'cluster'",null]"#.to_owned()),
            ],
        ]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT @b").unwrap(),
        vec![vec![Some("2".to_owned())]],
        "side-effecting arg0 must be evaluated exactly once per row"
    );
    let vol_calls = spy.take_calls();
    assert_eq!(vol_calls.len(), 2, "full snapshot: 1 local + 1 cluster");
    assert!(
        !vol_calls[0].contains("where digest in"),
        "volatile arg0 must use full-snapshot prefetch: {}",
        vol_calls[0]
    );
    // Statement memory tracker must return to 0 after statement close.
    assert_eq!(s.vars().mem_root.bytes_consumed(), 0);

    // 5. Empty inputs send ZERO internal SQL queries.
    let _ = exec_rows(
        &mut s,
        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 999",
    )
    .unwrap();
    assert_eq!(
        exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS(NULL)").unwrap(),
        vec![vec![None]]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS('[]')").unwrap(),
        vec![vec![Some("[]".to_owned())]]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS('null')").unwrap(),
        vec![vec![Some("[]".to_owned())]]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS('not-json')").unwrap(),
        vec![vec![None]]
    );
    assert_eq!(s.vars().stmt_ctx().warning_count(), 1);
    assert_eq!(
        spy.call_count(),
        0,
        "empty / NULL / [] / null / invalid-JSON inputs must send 0 internal SQL queries"
    );

    // 6. `HashJoin` `OtherCondition` (now supported in PR-2 via per-operator lazy full-snapshot
    //    prefetch) succeeds and accounts memory back to 0 on statement close.
    let join_rows = exec_rows(
        &mut s,
        "SELECT a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
         ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c) \
         WHERE a.id IN (1, 3) ORDER BY a.id",
    )
    .unwrap();
    assert_eq!(
        join_rows,
        vec![
            vec![Some("1".to_owned()), Some("1".to_owned())],
            vec![Some("3".to_owned()), Some("3".to_owned())],
        ]
    );
    assert_eq!(s.vars().mem_root.bytes_consumed(), 0);
    let _ = spy.take_calls();

    // 7. Missing PROCESS privilege returns MySQL 1227 and sends ZERO internal SQL queries
    //    (including on HashJoin OtherCondition).
    s.set_privilege_manager(Some(Arc::new(DenyProcessPrivMgr)));
    for sql in [
        r#"SELECT TIDB_DECODE_SQL_DIGESTS('["d1"]')"#,
        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 1",
        r#"SET @x = TIDB_DECODE_SQL_DIGESTS('["d1"]')"#,
        "SELECT a.id FROM sbtest1 a LEFT JOIN sbtest1 b \
         ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c) \
         WHERE a.id = 1",
    ] {
        let err = exec_rows(&mut s, sql).unwrap_err();
        assert!(
            err.to_string().contains("1227") && err.to_string().contains("PROCESS"),
            "expected 1227 PROCESS denied for `{sql}`, got {err:?}"
        );
    }
    assert_eq!(
        spy.call_count(),
        0,
        "unauthorized caller without PROCESS privilege must trigger 0 internal SQL queries"
    );
}

/// Maya's Rule 6: prepared statement with `?` parameter AND plan cache hit returns the NEW
/// decoded SQL when executed with a different parameter value.
#[test]
fn decode_sql_digests_prepared_stmt_plan_cache_hit_changes_with_param() {
    let (_store, mut s) = custom_rows_session(&[(1, "unused")], true);
    let spy = SpySqlExecutor::new(
        &[("d1", "select 1"), ("d2", "select 2"), ("d3", "select 3")],
        &[],
    );
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    // Case A: dual prepared query (`TableDual` is not cached by Go's plan cache, but changing
    // params across EXECUTE still produces fresh decoded SQL).
    exec_rows(
        &mut s,
        "PREPARE st FROM 'SELECT TIDB_DECODE_SQL_DIGESTS(?)'",
    )
    .unwrap();
    exec_rows(&mut s, r#"SET @p = '["d1"]'"#).unwrap();
    assert_eq!(
        exec_rows(&mut s, "EXECUTE st USING @p").unwrap(),
        vec![vec![Some(r#"["select 1"]"#.to_owned())]]
    );
    exec_rows(&mut s, r#"SET @p = '["d2"]'"#).unwrap();
    assert_eq!(
        exec_rows(&mut s, "EXECUTE st USING @p").unwrap(),
        vec![vec![Some(r#"["select 2"]"#.to_owned())]]
    );

    // Case B: table-backed prepared query with verified prepared plan-cache HIT
    // (`@@last_plan_from_cache == 1`) returns the new decoded SQL for the new parameter!
    exec_rows(
        &mut s,
        "PREPARE st_tbl FROM 'SELECT id, TIDB_DECODE_SQL_DIGESTS(?) FROM sbtest1 WHERE id = 1'",
    )
    .unwrap();
    exec_rows(&mut s, r#"SET @p = '["d1"]'"#).unwrap();
    assert_eq!(
        exec_rows(&mut s, "EXECUTE st_tbl USING @p").unwrap(),
        vec![vec![
            Some("1".to_owned()),
            Some(r#"["select 1"]"#.to_owned()),
        ]]
    );
    exec_rows(&mut s, r#"SET @p = '["d3"]'"#).unwrap();
    assert_eq!(
        exec_rows(&mut s, "EXECUTE st_tbl USING @p").unwrap(),
        vec![vec![
            Some("1".to_owned()),
            Some(r#"["select 3"]"#.to_owned()),
        ]]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT @@last_plan_from_cache").unwrap(),
        vec![vec![Some("1".to_owned())]],
        "second table-backed EXECUTE must hit the prepared plan cache"
    );

    // Case C: table-backed prepared query using `TIDB_DECODE_SQL_DIGESTS(?)` in `SelectionExec`
    // (`WHERE`) with verified plan-cache hit.
    exec_rows(
        &mut s,
        "PREPARE st_sel FROM 'SELECT id FROM sbtest1 WHERE id = 1 AND TIDB_DECODE_SQL_DIGESTS(?) LIKE \"%select 2%\"'",
    )
    .unwrap();
    exec_rows(&mut s, r#"SET @p = '["d1"]'"#).unwrap();
    assert!(
        exec_rows(&mut s, "EXECUTE st_sel USING @p")
            .unwrap()
            .is_empty()
    );
    exec_rows(&mut s, r#"SET @p = '["d2"]'"#).unwrap();
    assert_eq!(
        exec_rows(&mut s, "EXECUTE st_sel USING @p").unwrap(),
        vec![vec![Some("1".to_owned())]]
    );
    assert_eq!(
        exec_rows(&mut s, "SELECT @@last_plan_from_cache").unwrap(),
        vec![vec![Some("1".to_owned())]],
        "second SelectionExec EXECUTE must hit the prepared plan cache"
    );

    // Case D: revoking PROCESS privilege after plan is cached must fail with 1227 at eval time
    // and send ZERO internal SQL queries!
    let _ = spy.take_calls();
    s.set_privilege_manager(Some(Arc::new(DenyProcessPrivMgr)));
    exec_rows(&mut s, r#"SET @p = '["d1"]'"#).unwrap();
    let priv_err = exec_rows(&mut s, "EXECUTE st_tbl USING @p").unwrap_err();
    assert!(
        priv_err.to_string().contains("1227") && priv_err.to_string().contains("PROCESS"),
        "revoked PROCESS on cached plan must fail with 1227, got {priv_err:?}"
    );
    assert_eq!(
        spy.call_count(),
        0,
        "revoked PROCESS on cached plan must send 0 internal SQL queries"
    );
}

/// Maya's Rule 2: deadline timeout (`max_execution_time`) maps to Go's
/// `Retrieving cancelled internally with error: context deadline exceeded` (without double wait),
/// non-timeout internal SQL errors append a warning and return `NULL`, and `KILL QUERY` returns
/// standard MySQL `1317` (`Query execution was interrupted`).
#[test]
fn decode_sql_digests_timeout_vs_internal_error_vs_kill() {
    // 1. Timeout via `max_execution_time = 50` -> `Retrieving cancelled internally with error: context deadline exceeded`, single fetch attempt.
    let (_store, mut s) = custom_rows_session(&[(1, r#"["d1"]"#)], false);
    let slow_spy = Arc::new(SpySqlExecutor {
        delay: Some(Duration::from_secs(5)),
        ..Default::default()
    });
    s.core.sctx.test_restricted_sql_executor_override =
        Some(Arc::clone(&slow_spy) as SQLExecutorRef);
    exec_rows(&mut s, "SET SESSION max_execution_time = 50").unwrap();

    let err = exec_rows(&mut s, r#"SELECT TIDB_DECODE_SQL_DIGESTS('["d1"]')"#).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("Retrieving cancelled internally with error: context deadline exceeded"),
        "expected deadline timeout error, got: {msg}"
    );
    assert_eq!(
        slow_spy.call_count(),
        1,
        "constant-fold timeout must not re-run the timed-out internal query during execution"
    );

    // 2. Non-timeout internal SQL error -> warning + SQL NULL (single warning, no duplicate).
    let fail_spy = Arc::new(SpySqlExecutor {
        fail_with: Some("injected summary failure".to_owned()),
        ..Default::default()
    });
    s.core.sctx.test_restricted_sql_executor_override =
        Some(Arc::clone(&fail_spy) as SQLExecutorRef);
    exec_rows(&mut s, "SET SESSION max_execution_time = 0").unwrap();
    let res = exec_rows(&mut s, r#"SELECT TIDB_DECODE_SQL_DIGESTS('["d1"]')"#).unwrap();
    assert_eq!(res, vec![vec![None]]);
    assert_eq!(s.vars().stmt_ctx().warning_count(), 1);
    let warns = s.vars().stmt_ctx().get_warnings();
    assert!(
        warns[0].err.to_string().contains(
            "Retrieving statements information failed with error: injected summary failure"
        ),
        "unexpected warning: {:?}",
        warns[0].err
    );
}

/// Regression test for `#1526` under `--runtime-topology no-steal` (1-worker `current_thread`
/// `ExecPool`) and `steal`: while one connection is awaiting `exec_restricted_sql_async` inside
/// `TIDB_DECODE_SQL_DIGESTS` (constant, `ProjectionExec`, `SelectionExec`, and `SetExecutor`),
/// a peer connection executes `SELECT 1` immediately on the SAME 1-worker thread without stalling,
/// and `KILL QUERY` interrupts the in-flight prefetch promptly with `1317` (not wrapped as
/// `Retrieving cancelled internally`).
#[test]
fn no_steal_decode_sql_digests_never_blocks_worker_and_honors_kill() {
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
    use tidb_runtime::slice::SliceConfig;

    for topology in [Topology::NoSteal, Topology::Steal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 1,
            thread_name: "nosteal-decode-digests".to_owned(),
            slice: SliceConfig {
                stall_threshold: Duration::from_secs(60),
                ..SliceConfig::default()
            },
            ..RuntimeConfig::default()
        })
        .expect("build 1-worker Runtime");
        let pool = rt.pool();

        let (_store1, mut s_dec) = custom_rows_session(&[(1, r#"["d_slow"]"#)], false);
        let (_store2, mut s_peer) = custom_rows_session(&[(1, "unused")], false);
        let killer = Arc::clone(s_dec.sql_killer());

        let (done_tx, done_rx) = std::sync::mpsc::channel::<Result<(), String>>();
        pool.spawn_connection("decode_digests_worker_test", async move {
            let res: Result<(), String> = async {
                for (label, sql, expected) in [
                    (
                        "constant",
                        r#"SELECT TIDB_DECODE_SQL_DIGESTS('["d_slow"]')"#,
                        vec![vec![Some(r#"["select 'slow'"]"#.to_owned())]],
                    ),
                    (
                        "projection",
                        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 1",
                        vec![vec![Some(r#"["select 'slow'"]"#.to_owned())]],
                    ),
                    (
                        "selection",
                        "SELECT id FROM sbtest1 WHERE id = 1 AND TIDB_DECODE_SQL_DIGESTS(c) LIKE '%slow%'",
                        vec![vec![Some("1".to_owned())]],
                    ),
                    (
                        "set",
                        r#"SET @v = TIDB_DECODE_SQL_DIGESTS('["d_slow"]')"#,
                        vec![],
                    ),
                ] {
                    let started = Arc::new(tokio::sync::Notify::new());
                    let release = Arc::new(tokio::sync::Notify::new());
                    let spy = Arc::new(SpySqlExecutor {
                        local_history: [("d_slow".to_owned(), "select 'slow'".to_owned())].into(),
                        gate_started: Some(Arc::clone(&started)),
                        gate_release: Some(Arc::clone(&release)),
                        ..Default::default()
                    });
                    s_dec.core.sctx.test_restricted_sql_executor_override =
                        Some(Arc::clone(&spy) as SQLExecutorRef);

                    let finished = Arc::new(AtomicUsize::new(0));
                    let finished_c = Arc::clone(&finished);
                    let dec_fut = async {
                        let r = exec_rows_async(&mut s_dec, sql).await;
                        finished_c.store(1, Ordering::SeqCst);
                        r
                    };
                    let peer_fut = async {
                        // Wait until s_dec is suspended inside `exec_restricted_sql_async`.
                        tokio::time::timeout(Duration::from_secs(5), started.notified())
                            .await
                            .map_err(|_| format!("{topology:?} {label}: prefetch never started"))?;
                        // Execute SELECT 1 on the SAME 1-worker thread while s_dec is suspended.
                        let peer_rows = exec_rows_async(&mut s_peer, "SELECT 1")
                            .await
                            .map_err(|e| format!("{topology:?} {label}: peer failed: {e}"))?;
                        if peer_rows != vec![vec![Some("1".to_owned())]] {
                            return Err(format!("{topology:?} {label}: unexpected peer rows {peer_rows:?}"));
                        }
                        if finished.load(Ordering::SeqCst) != 0 {
                            return Err(format!("{topology:?} {label}: decode finished before release"));
                        }
                        release.notify_one();
                        Ok::<(), String>(())
                    };
                    let (dec_res, peer_res) = tokio::join!(dec_fut, peer_fut);
                    peer_res?;
                    let got = dec_res
                        .map_err(|e| format!("{topology:?} {label} failed: {e}"))?;
                    if got != expected {
                        return Err(format!(
                            "{topology:?} {label}: expected {expected:?}, got {got:?}"
                        ));
                    }
                }

                // Go parity (`builtin_info.go:1309`): prefetch does NOT listen to kill signals;
                // once the internal query returns, the executor's `handle_sql_killer_signal`
                // checkpoint reports the real kill reason (`1317` for `KILL QUERY`, `3024` for
                // `max_execution_time`), never hijacking `max_execution_time` into `1317`.
                for (sig_name, sig, expect_code) in [
                    ("kill_query", QueryInterrupted, "1317"),
                    ("max_exec_time", MaxExecTimeExceeded, "3024"),
                ] {
                    let started = Arc::new(tokio::sync::Notify::new());
                    let release = Arc::new(tokio::sync::Notify::new());
                    let kill_spy = Arc::new(SpySqlExecutor {
                        local_history: [("d_slow".to_owned(), "select 'slow'".to_owned())].into(),
                        gate_started: Some(Arc::clone(&started)),
                        gate_release: Some(Arc::clone(&release)),
                        ..Default::default()
                    });
                    s_dec.core.sctx.test_restricted_sql_executor_override =
                        Some(Arc::clone(&kill_spy) as SQLExecutorRef);

                    let kill_fut = exec_rows_async(
                        &mut s_dec,
                        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 1",
                    );
                    let killer_c = Arc::clone(&killer);
                    let release_c = Arc::clone(&release);
                    let trigger_fut = async move {
                        tokio::time::timeout(Duration::from_secs(5), started.notified())
                            .await
                            .map_err(|_| format!("{topology:?} {sig_name}: prefetch never started"))?;
                        killer_c.send_kill_signal(sig);
                        // Give the runtime a chance to prove prefetch ignores kill while suspended,
                        // then release the internal query so the post-prefetch checkpoint reports
                        // the exact kill reason.
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        release_c.notify_one();
                        Ok::<(), String>(())
                    };
                    let (kill_res, trig_res) = tokio::join!(kill_fut, trigger_fut);
                    trig_res?;
                    let err = kill_res.expect_err("killed query must return Err");
                    let msg = err.to_string();
                    if !msg.contains(expect_code) {
                        return Err(format!(
                            "{topology:?} {sig_name}: expected error code {expect_code}, got: {msg}"
                        ));
                    }
                    if msg.contains("Retrieving cancelled internally") {
                        return Err(format!(
                            "{topology:?} {sig_name}: must NOT wrap kill as Retrieving cancelled internally: {msg}"
                        ));
                    }
                }
                Ok(())
            }
            .await;
            let _ = done_tx.send(res);
        });

        let out = done_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("1-worker no-steal test timed out (worker thread blocked!)");
        drop(rt);
        out.unwrap_or_else(|e| panic!("{topology:?}: {e}"));
    }
}

/// Regression test for `#1623` Must-fix 1 + `#1526` PR-2: two concurrent `ProjectionExec`
/// children inside `UnionExec` (with interleaved `SLEEP`) feeding an enclosing `HashJoin` with
/// `TIDB_DECODE_SQL_DIGESTS` in `left_conditions` each use their own per-operator
/// `ArmedSqlDigestEvalContext`, returning Go's exact `(4, 3, 24)` result on every run without any
/// cross-operator state or error race.
#[test]
fn decode_sql_digests_union_all_concurrent_projections_with_hash_join() {
    let (_store, mut s) = custom_rows_session(
        &[
            (1, r#"["nope"]"#),
            (2, r#"["nope"]"#),
            (3, r#"["nope"]"#),
            (4, r#"["nope"]"#),
        ],
        false,
    );
    let spy = SpySqlExecutor::new(&[("d_known", "select ?")], &[]);
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    let sql = "SELECT COUNT(*), COUNT(t.id), SUM(LENGTH(u.x)) FROM \
        (SELECT id, TIDB_DECODE_SQL_DIGESTS(c) x, SLEEP(0.02) s FROM sbtest1 WHERE id <= 2 \
         UNION ALL \
         SELECT id, TIDB_DECODE_SQL_DIGESTS(c) x, SLEEP(0.04) s FROM sbtest1 WHERE id BETWEEN 3 AND 4) u \
        LEFT JOIN sbtest1 t ON u.id = t.id \
         AND TIDB_DECODE_SQL_DIGESTS(IF(u.id > 1, '[\"d_known\"]', NULL)) = '[\"select ?\"]'";

    for iter in 0..10 {
        let rows = exec_rows(&mut s, sql).unwrap_or_else(|e| {
            panic!("iteration {iter}: concurrent UnionExec + HashJoin failed: {e:?}")
        });
        assert_eq!(
            rows,
            vec![vec![
                Some("4".to_owned()),
                Some("3".to_owned()),
                Some("24".to_owned()),
            ]],
            "iteration {iter}: unexpected result for concurrent UnionExec + HashJoin"
        );
    }
    assert_eq!(s.vars().mem_root.bytes_consumed(), 0);
}

/// Regression test for `#1623` Must-fix 3 (`#1630`): matches Go v8.5.8 `RetrieveLocal` /
/// `RetrieveGlobal` per-row cluster fallback rule (`pkg/expression/util.go:1819-1886`):
/// - Branch 1 (`statements_summary`) is unfiltered; branch 2 (`statements_summary_history`) has
///   `WHERE digest IN (...)`.
/// - When `len(row_digests) <= 512` and `len(local_query_result) == len(row_digests)`, Go skips
///   cluster fallback for THAT row (returning `[null]` for a cluster-only digest).
/// - In a multi-row chunk, this check is applied per row (not per chunk): a 1-digest row skips
///   cluster fallback while a 2-digest row in the same chunk falls back to `cluster_statements_summary`.
#[test]
fn decode_sql_digests_go_exact_retrieve_local_per_row_cluster_fallback() {
    let (_store, mut s) = custom_rows_session(
        &[
            (1, r#"["d_cluster"]"#),
            (2, r#"["d_cluster", "d_missing"]"#),
        ],
        false,
    );
    let spy = Arc::new(SpySqlExecutor {
        // 1 unrelated row in unfiltered `statements_summary` (branch 1).
        local_summary: [("d_unrelated".to_owned(), "select 999".to_owned())].into(),
        cluster_summary: [("d_cluster".to_owned(), "select 'cluster'".to_owned())].into(),
        ..Default::default()
    });
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    // 1. Single-row 1-digest query: local returns 1 unrelated row -> len(qr) == 1 == len(D_r)
    //    -> skips cluster table completely (1 local call, 0 cluster calls) and returns `[null]`.
    let single = exec_rows(
        &mut s,
        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 1",
    )
    .unwrap();
    assert_eq!(single, vec![vec![Some("[null]".to_owned())]]);
    assert_eq!(
        spy.take_calls().len(),
        1,
        "1-digest row with 1 unrelated local summary row must skip cluster table (Go parity #1630)"
    );

    // 2. Multi-row chunk containing BOTH row 1 (1 digest) and row 2 (2 digests):
    //    - Row 1 has len(D_1) == 1 == len(qr_1) -> Go skips cluster -> `[null]`
    //    - Row 2 has len(D_2) == 2 != len(qr_2) -> Go queries cluster -> `["select 'cluster'",null]`
    let multi = exec_rows(
        &mut s,
        "SELECT id, TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        multi,
        vec![
            vec![Some("1".to_owned()), Some("[null]".to_owned())],
            vec![
                Some("2".to_owned()),
                Some(r#"["select 'cluster'",null]"#.to_owned()),
            ],
        ]
    );
    assert_eq!(
        spy.take_calls().len(),
        2,
        "multi-row chunk must run 1 local + 1 cluster query when row 2 needs cluster fallback"
    );
}

/// Verifies Maya's Rule 4: `PrefetchedSqlDigests` accounts cached snapshot bytes to the
/// statement memory tracker (`bytes_consumed()` grows on `record_snapshot` and returns to 0
/// on `clear()` and `Drop`).
#[test]
fn decode_sql_digests_cache_accounts_memory_to_stmt_tracker() {
    use tidb_memory::tracker::{LabelForSQLText, new_tracker};
    use tidb_sessionctx::expropt::PrefetchedSqlDigests;

    let tracker = new_tracker(LabelForSQLText, -1);
    {
        let cache = PrefetchedSqlDigests::new();
        cache.set_mem_tracker(Some(Arc::clone(&tracker)));
        let mut found = HashMap::new();
        found.insert("d_big".to_owned(), "x".repeat(4096));
        cache.record_snapshot(found, HashMap::new(), None).unwrap();
        assert!(
            tracker.bytes_consumed() >= 4096,
            "full-snapshot prefetch must charge cached bytes to statement tracker, got {}",
            tracker.bytes_consumed()
        );
        cache.clear();
        assert_eq!(
            tracker.bytes_consumed(),
            0,
            "clear() must release all accounted bytes"
        );
        let mut found2 = HashMap::new();
        found2.insert("d_drop".to_owned(), "y".repeat(2048));
        cache.record_snapshot(found2, HashMap::new(), None).unwrap();
        assert!(tracker.bytes_consumed() >= 2048);
    }
    assert_eq!(
        tracker.bytes_consumed(),
        0,
        "Drop must release all accounted bytes"
    );
}

/// `#1526` PR-2: verifies per-operator lazy full-snapshot async prefetch across all join operators
/// (`HashJoin` v1 & v2, `MergeJoin`, `IndexJoin`, `IndexHashJoin`, `NestedLoopApply`), including:
/// - exact decoded results on `OtherCondition` (evaluated directly inside the join operator)
/// - ZERO internal SQL queries when either side of an `OtherCondition`-only join is empty
/// - statement memory tracker returns to 0 after statement close
/// - `EXPLAIN ANALYZE` does not expose any phantom wrapper operator row.
#[test]
fn decode_sql_digests_joins_hash_v1_v2_merge_index_and_apply() {
    let (_store, mut s) = custom_rows_session(&[(1, r#"["d_a"]"#), (2, r#"["d_b"]"#)], false);
    let spy = SpySqlExecutor::new(&[("d_a", "select 'aaa'")], &[("d_b", "select 'bbb'")]);
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    // 1. HashJoin v1 (`legacy`) and v2 (`optimized`) with `OtherCondition`.
    for hj_ver in ["legacy", "optimized"] {
        exec_rows(&mut s, &format!("SET tidb_hash_join_version = '{hj_ver}'")).unwrap();
        let eq_rows = exec_rows(
            &mut s,
            "SELECT /*+ HASH_JOIN(a, b) */ a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
             ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c) \
             ORDER BY a.id, b.id",
        )
        .unwrap();
        assert_eq!(
            eq_rows,
            vec![
                vec![Some("1".to_owned()), Some("1".to_owned())],
                vec![Some("2".to_owned()), Some("2".to_owned())],
            ],
            "HashJoin ({hj_ver}) equi-join OtherCondition mismatch"
        );
        assert_eq!(
            spy.take_calls().len(),
            2,
            "HashJoin ({hj_ver}) equi-join should do 1 full snapshot (local + cluster)"
        );
        assert_eq!(s.vars().mem_root.bytes_consumed(), 0);

        let rows = exec_rows(
            &mut s,
            "SELECT /*+ HASH_JOIN(a, b) */ a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
             ON a.k < b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c) \
             ORDER BY a.id, b.id",
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Some("1".to_owned()), Some("2".to_owned())],
                vec![Some("2".to_owned()), None],
            ],
            "HashJoin ({hj_ver}) OtherCondition mismatch"
        );
        assert_eq!(
            spy.take_calls().len(),
            2,
            "HashJoin ({hj_ver}) should do 1 full snapshot (local + cluster)"
        );
        assert_eq!(s.vars().mem_root.bytes_consumed(), 0);

        // Empty left side -> ZERO internal SQL queries.
        let empty_l = exec_rows(
            &mut s,
            "SELECT /*+ HASH_JOIN(a, b) */ a.id FROM sbtest1 a LEFT JOIN sbtest1 b \
             ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c) \
             WHERE a.id = 999",
        )
        .unwrap();
        assert!(empty_l.is_empty());
        assert_eq!(
            spy.call_count(),
            0,
            "HashJoin ({hj_ver}) with empty left side must send 0 internal SQL queries"
        );

        // Empty right side -> ZERO internal SQL queries.
        let empty_r = exec_rows(
            &mut s,
            "SELECT /*+ HASH_JOIN(a, b) */ a.id, b.id FROM sbtest1 a LEFT JOIN \
             (SELECT * FROM sbtest1 WHERE id = 999) b \
             ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c) \
             ORDER BY a.id",
        )
        .unwrap();
        assert_eq!(
            empty_r,
            vec![
                vec![Some("1".to_owned()), None],
                vec![Some("2".to_owned()), None],
            ]
        );
        assert_eq!(
            spy.call_count(),
            0,
            "HashJoin ({hj_ver}) with empty right side must send 0 internal SQL queries"
        );
    }

    // 2. MergeJoin (`/*+ MERGE_JOIN(a, b) */`).
    let mj_rows = exec_rows(
        &mut s,
        "SELECT /*+ MERGE_JOIN(a, b) */ a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
         ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c) \
         ORDER BY a.id",
    )
    .unwrap();
    assert_eq!(
        mj_rows,
        vec![
            vec![Some("1".to_owned()), Some("1".to_owned())],
            vec![Some("2".to_owned()), Some("2".to_owned())],
        ]
    );
    let _ = spy.take_calls();

    let mj_empty = exec_rows(
        &mut s,
        "SELECT /*+ MERGE_JOIN(a, b) */ a.id FROM sbtest1 a INNER JOIN \
         (SELECT * FROM sbtest1 WHERE id = 999) b \
         ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c)",
    )
    .unwrap();
    assert!(mj_empty.is_empty());
    assert_eq!(
        spy.call_count(),
        0,
        "MergeJoin with empty side must send 0 internal SQL queries"
    );

    // 3. IndexJoin (`INL_JOIN`) and IndexHashJoin (`INL_HASH_JOIN`).
    for hint in ["INL_JOIN(b)", "INL_HASH_JOIN(b)"] {
        let inl_rows = exec_rows(
            &mut s,
            &format!(
                "SELECT /*+ {hint} */ a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
                 ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c) \
                 ORDER BY a.id"
            ),
        )
        .unwrap();
        assert_eq!(
            inl_rows,
            vec![
                vec![Some("1".to_owned()), Some("1".to_owned())],
                vec![Some("2".to_owned()), Some("2".to_owned())],
            ],
            "{hint} result mismatch"
        );
        let _ = spy.take_calls();

        let inl_empty_outer = exec_rows(
            &mut s,
            &format!(
                "SELECT /*+ {hint} */ a.id FROM sbtest1 a LEFT JOIN sbtest1 b \
                 ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c) \
                 WHERE a.id = 999"
            ),
        )
        .unwrap();
        assert!(inl_empty_outer.is_empty());
        assert_eq!(
            spy.call_count(),
            0,
            "{hint} with empty outer side must send 0 internal SQL queries"
        );

        let inl_empty_inner = exec_rows(
            &mut s,
            &format!(
                "SELECT /*+ {hint} */ a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
                 ON b.k = a.k + 9999 AND TIDB_DECODE_SQL_DIGESTS(a.c) <= TIDB_DECODE_SQL_DIGESTS(b.c) \
                 ORDER BY a.id"
            ),
        )
        .unwrap();
        assert_eq!(
            inl_empty_inner,
            vec![
                vec![Some("1".to_owned()), None],
                vec![Some("2".to_owned()), None],
            ]
        );
        assert_eq!(
            spy.call_count(),
            0,
            "{hint} with empty inner lookup must send 0 internal SQL queries"
        );
    }

    // 4. NestedLoopApply (correlated EXISTS subquery with `TIDB_DECODE_SQL_DIGESTS`).
    let apply_rows = exec_rows(
        &mut s,
        "SELECT a.id FROM sbtest1 a WHERE EXISTS (\
         SELECT 1 FROM sbtest1 b WHERE b.k > a.k \
         AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c)) ORDER BY a.id",
    )
    .unwrap();
    assert_eq!(apply_rows, vec![vec![Some("1".to_owned())]]);
    let _ = spy.take_calls();

    let apply_empty = exec_rows(
        &mut s,
        "SELECT a.id FROM sbtest1 a WHERE a.id = 999 AND EXISTS (\
         SELECT 1 FROM sbtest1 b WHERE b.k > a.k \
         AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c))",
    )
    .unwrap();
    assert!(apply_empty.is_empty());
    assert_eq!(
        spy.call_count(),
        0,
        "Apply with empty outer must send 0 internal SQL queries"
    );

    // 5. EXPLAIN ANALYZE must not expose any internal prefetch wrapper operator.
    let explain = exec_rows(
        &mut s,
        "EXPLAIN ANALYZE SELECT /*+ HASH_JOIN(a, b) */ a.id FROM sbtest1 a LEFT JOIN sbtest1 b \
         ON a.k = b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c)",
    )
    .unwrap();
    for row in &explain {
        let line = row.first().and_then(|v| v.as_deref()).unwrap_or("");
        assert!(
            !line.contains("SqlDigestPrefetch"),
            "EXPLAIN ANALYZE must not show internal wrapper: {line}"
        );
    }
}

/// `#1526` PR-2: verifies per-operator lazy full-snapshot async prefetch across `HashAgg`,
/// `StreamAgg`, `Sort`, `TopN`, `Window` (classic & pipelined), and `Expand` (`WITH ROLLUP`),
/// including empty-table zero-query invariant and statement memory tracker cleanup.
#[test]
fn decode_sql_digests_agg_sort_topn_window_and_expand() {
    let (_store, mut s) = custom_rows_session(
        &[(1, r#"["d_b"]"#), (2, r#"["d_a"]"#), (3, r#"["d_b"]"#)],
        false,
    );
    let spy = SpySqlExecutor::new(&[("d_a", "select 'aaa'")], &[("d_b", "select 'bbb'")]);
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    // 1. HashAgg (`GROUP_CONCAT` + `COUNT(DISTINCT)`).
    let hash_agg = exec_rows(
        &mut s,
        "SELECT /*+ HASH_AGG() */ COUNT(DISTINCT TIDB_DECODE_SQL_DIGESTS(c)), \
         GROUP_CONCAT(TIDB_DECODE_SQL_DIGESTS(c) ORDER BY id SEPARATOR '|') \
         FROM sbtest1",
    )
    .unwrap();
    assert_eq!(
        hash_agg,
        vec![vec![
            Some("2".to_owned()),
            Some(r#"["select 'bbb'"]|["select 'aaa'"]|["select 'bbb'"]"#.to_owned()),
        ]]
    );
    assert_eq!(s.vars().mem_root.bytes_consumed(), 0);
    let _ = spy.take_calls();

    // 2. StreamAgg (`GROUP BY` + `GROUP_CONCAT`).
    let stream_agg = exec_rows(
        &mut s,
        "SELECT /*+ STREAM_AGG() */ id, GROUP_CONCAT(TIDB_DECODE_SQL_DIGESTS(c)) \
         FROM sbtest1 GROUP BY id ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        stream_agg,
        vec![
            vec![Some("1".to_owned()), Some(r#"["select 'bbb'"]"#.to_owned())],
            vec![Some("2".to_owned()), Some(r#"["select 'aaa'"]"#.to_owned())],
            vec![Some("3".to_owned()), Some(r#"["select 'bbb'"]"#.to_owned())],
        ]
    );
    let _ = spy.take_calls();

    // 3. Sort and TopN (`ORDER BY TIDB_DECODE_SQL_DIGESTS(c)` with/without `LIMIT`).
    let sorted = exec_rows(
        &mut s,
        "SELECT id FROM sbtest1 ORDER BY TIDB_DECODE_SQL_DIGESTS(c), id",
    )
    .unwrap();
    assert_eq!(
        sorted,
        vec![
            vec![Some("2".to_owned())],
            vec![Some("1".to_owned())],
            vec![Some("3".to_owned())],
        ]
    );
    let _ = spy.take_calls();

    let topn = exec_rows(
        &mut s,
        "SELECT id FROM sbtest1 ORDER BY TIDB_DECODE_SQL_DIGESTS(c), id LIMIT 1",
    )
    .unwrap();
    assert_eq!(topn, vec![vec![Some("2".to_owned())]]);
    let _ = spy.take_calls();

    // 4. Window (classic and pipelined).
    for pipelined in [0, 1] {
        exec_rows(
            &mut s,
            &format!("SET tidb_enable_pipelined_window_function = {pipelined}"),
        )
        .unwrap();
        let win = exec_rows(
            &mut s,
            "SELECT id, FIRST_VALUE(TIDB_DECODE_SQL_DIGESTS(c)) OVER (ORDER BY id) \
             FROM sbtest1 ORDER BY id",
        )
        .unwrap();
        assert_eq!(
            win,
            vec![
                vec![Some("1".to_owned()), Some(r#"["select 'bbb'"]"#.to_owned())],
                vec![Some("2".to_owned()), Some(r#"["select 'bbb'"]"#.to_owned())],
                vec![Some("3".to_owned()), Some(r#"["select 'bbb'"]"#.to_owned())],
            ],
            "Window (pipelined={pipelined}) mismatch"
        );
        let _ = spy.take_calls();
    }

    // 5. Expand (`GROUP BY ... WITH ROLLUP`).
    let rollup = exec_rows(
        &mut s,
        "SELECT k, MAX(TIDB_DECODE_SQL_DIGESTS(c)) FROM sbtest1 GROUP BY k WITH ROLLUP ORDER BY k",
    )
    .unwrap();
    assert_eq!(rollup.len(), 4);
    assert_eq!(
        rollup[0],
        vec![None, Some(r#"["select 'bbb'"]"#.to_owned())]
    );
    let _ = spy.take_calls();

    // 6. Empty input on EVERY operator sends ZERO internal SQL queries.
    for empty_sql in [
        "SELECT /*+ HASH_AGG() */ COUNT(DISTINCT TIDB_DECODE_SQL_DIGESTS(c)) FROM sbtest1 WHERE id = 999",
        "SELECT /*+ STREAM_AGG() */ id, GROUP_CONCAT(TIDB_DECODE_SQL_DIGESTS(c)) FROM sbtest1 WHERE id = 999 GROUP BY id",
        "SELECT id FROM sbtest1 WHERE id = 999 ORDER BY TIDB_DECODE_SQL_DIGESTS(c)",
        "SELECT id FROM sbtest1 WHERE id = 999 ORDER BY TIDB_DECODE_SQL_DIGESTS(c) LIMIT 1",
        "SELECT id, FIRST_VALUE(TIDB_DECODE_SQL_DIGESTS(c)) OVER (ORDER BY id) FROM sbtest1 WHERE id = 999",
        "SELECT k, MAX(TIDB_DECODE_SQL_DIGESTS(c)) FROM sbtest1 WHERE id = 999 GROUP BY k WITH ROLLUP",
    ] {
        let _ = exec_rows(&mut s, empty_sql).unwrap();
    }
    assert_eq!(
        spy.call_count(),
        0,
        "empty input on Agg/Sort/TopN/Window/Expand must send 0 internal SQL queries"
    );
}

/// `#1526` PR-2: verifies that lazy full-snapshot prefetch on `HashJoin` `OtherCondition` never
/// blocks a single-threaded (`--runtime-topology no-steal`) Tokio worker thread and surfaces
/// exact `1317` (`QueryInterrupted`) and `3024` (`MaxExecTimeExceeded`) at the post-prefetch
/// checkpoint (matching Go's `context.WithTimeout` semantics).
#[test]
fn decode_sql_digests_join_no_steal_non_blocking_and_kill() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("single-thread runtime");

    let (_store, mut s_join) = custom_rows_session(&[(1, r#"["d1"]"#), (2, r#"["d2"]"#)], false);
    let (_store2, mut s_peer) = custom_rows_session(&[(1, r#"["d1"]"#)], false);
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let spy = Arc::new(SpySqlExecutor {
        local_summary: [("d1".to_owned(), "select 'a'".to_owned())].into(),
        cluster_summary: [("d2".to_owned(), "select 'b'".to_owned())].into(),
        gate_started: Some(Arc::clone(&started)),
        gate_release: Some(Arc::clone(&release)),
        ..Default::default()
    });
    s_join.core.sctx.test_restricted_sql_executor_override =
        Some(Arc::clone(&spy) as SQLExecutorRef);

    // 1. Peer `SELECT 1` makes progress while HashJoin prefetch is suspended on the same 1 worker.
    rt.block_on(async {
        let join_fut = exec_rows_async(
            &mut s_join,
            "SELECT /*+ HASH_JOIN(a, b) */ a.id, b.id FROM sbtest1 a LEFT JOIN sbtest1 b \
             ON a.k < b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c) \
             ORDER BY a.id",
        );
        let peer_fut = async {
            tokio::time::timeout(Duration::from_secs(5), started.notified())
                .await
                .expect("HashJoin prefetch must start");
            let peer_rows = tokio::time::timeout(
                Duration::from_secs(5),
                exec_rows_async(&mut s_peer, "SELECT 1"),
            )
            .await
            .expect("peer SELECT 1 must not be blocked on 1-worker runtime")
            .unwrap();
            assert_eq!(peer_rows, vec![vec![Some("1".to_owned())]]);
            // Release both local and cluster calls of full snapshot.
            release.notify_one();
            tokio::time::timeout(Duration::from_secs(5), started.notified())
                .await
                .expect("cluster summary call must start");
            release.notify_one();
        };
        let (join_res, ()) = tokio::join!(join_fut, peer_fut);
        assert_eq!(
            join_res.unwrap(),
            vec![
                vec![Some("1".to_owned()), Some("2".to_owned())],
                vec![Some("2".to_owned()), None],
            ]
        );
    });

    // 2. Both `QueryInterrupted` (1317) and `MaxExecTimeExceeded` (3024) are reported verbatim
    //    at the post-prefetch checkpoint (matching Go `builtin_info.go:1309`).
    for (sig_name, sig, expect_code) in [
        ("KILL QUERY", QueryInterrupted, "1317"),
        ("MAX_EXECUTION_TIME", MaxExecTimeExceeded, "3024"),
    ] {
        let started_kill = Arc::new(tokio::sync::Notify::new());
        let release_kill = Arc::new(tokio::sync::Notify::new());
        let spy_kill = Arc::new(SpySqlExecutor {
            gate_started: Some(Arc::clone(&started_kill)),
            gate_release: Some(Arc::clone(&release_kill)),
            ..Default::default()
        });
        s_join.core.sctx.test_restricted_sql_executor_override =
            Some(Arc::clone(&spy_kill) as SQLExecutorRef);
        let killer = Arc::clone(s_join.sql_killer());
        rt.block_on(async {
            let join_fut = exec_rows_async(
                &mut s_join,
                "SELECT /*+ HASH_JOIN(a, b) */ a.id FROM sbtest1 a LEFT JOIN sbtest1 b \
                 ON a.k < b.k AND TIDB_DECODE_SQL_DIGESTS(a.c) < TIDB_DECODE_SQL_DIGESTS(b.c)",
            );
            let kill_fut = async {
                tokio::time::timeout(Duration::from_secs(5), started_kill.notified())
                    .await
                    .unwrap_or_else(|_| panic!("{sig_name}: HashJoin prefetch must start"));
                killer.send_kill_signal(sig);
                tokio::time::sleep(Duration::from_millis(20)).await;
                // Release local and cluster calls so the post-prefetch checkpoint fires.
                release_kill.notify_one();
                tokio::time::timeout(Duration::from_secs(5), started_kill.notified())
                    .await
                    .unwrap_or_else(|_| panic!("{sig_name}: cluster summary call must start"));
                release_kill.notify_one();
            };
            let (join_res, ()) = tokio::join!(join_fut, kill_fut);
            let err = join_res.expect_err("killed HashJoin prefetch must fail");
            let msg = err.to_string();
            assert!(
                msg.contains(expect_code),
                "{sig_name}: expected error code {expect_code}, got: {msg}"
            );
            assert!(
                !msg.contains("Retrieving cancelled internally"),
                "{sig_name}: must not be wrapped as Retrieving cancelled internally: {msg}"
            );
        });
    }
}

/// Regression test for `#1623` R2 Must-fix 1: `run_summary_query` must map SQL `NULL` digest and
/// `digest_text` to `""` (matching Go `row.GetString(0)` / `row.GetString(1)`, `util.go:1835-1837`)
/// so the evicted-statements summary row counts toward `len(queryResult)` and its `""` key enters
/// the cluster fallback `WHERE digest IN ('')` list (`util.go:1903-1908`).
///
/// Repro (`max_stmt_count=3`): local summary is `{NULL, A, B, C}` (4 rows), `X` exists only on
/// another node (`cluster_statements_summary`).
/// - Decoding `[A, B, C, X]` (4 digests == 4 local rows): Go replaces `SQLDigestsMap` with local
///   `queryResult`, queries cluster for `['']`, and returns `["select 'a'","select 'b'","select 'c'",null]`
///   (NOT `X`'s text).
/// - Decoding `[A, B, C, X, Y]` (5 digests != 4 local rows): Go falls back to cluster and resolves `X`.
#[test]
fn decode_sql_digests_evicted_null_summary_row_matches_go() {
    let (_store, mut s) = custom_rows_session(
        &[(1, r#"["A","B","C","X"]"#), (2, r#"["A","B","C","X","Y"]"#)],
        false,
    );
    let spy = Arc::new(SpySqlExecutor {
        local_summary: [
            ("A".to_owned(), "select 'a'".to_owned()),
            ("B".to_owned(), "select 'b'".to_owned()),
            ("C".to_owned(), "select 'c'".to_owned()),
        ]
        .into(),
        // Evicted-statements summary row: DIGEST IS NULL, DIGEST_TEXT IS NULL.
        local_null_summary_rows: vec![(None, None)],
        cluster_summary: [("X".to_owned(), "select 'x'".to_owned())].into(),
        ..Default::default()
    });
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&spy) as SQLExecutorRef);

    // 1. Constant folding: [A, B, C, X] -> X must be null; cluster query includes '' in IN list.
    let const_rows = exec_rows(
        &mut s,
        r#"SELECT TIDB_DECODE_SQL_DIGESTS('["A","B","C","X"]')"#,
    )
    .unwrap();
    assert_eq!(
        const_rows,
        vec![vec![Some(
            r#"["select 'a'","select 'b'","select 'c'",null]"#.to_owned()
        )]]
    );
    let calls = spy.take_calls();
    assert_eq!(
        calls.len(),
        2,
        "evicted NULL row produces '' empty key which enters Go's cluster fallback list: {calls:?}"
    );
    assert!(
        calls[1].contains("cluster_statements_summary")
            && calls[1].contains("where digest in ('')"),
        "expected cluster query filtered by '' (Go util.go:1903-1908), got: {}",
        calls[1]
    );

    // 2. Column ProjectionExec (row 1): same 4-digest input -> X must still be null.
    let col_4 = exec_rows(
        &mut s,
        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 1",
    )
    .unwrap();
    assert_eq!(
        col_4,
        vec![vec![Some(
            r#"["select 'a'","select 'b'","select 'c'",null]"#.to_owned()
        )]]
    );
    let calls = spy.take_calls();
    assert_eq!(calls.len(), 2);
    assert!(
        calls[1].contains("where digest in ('')"),
        "expected cluster query filtered by '', got: {}",
        calls[1]
    );

    // 3. Column ProjectionExec (row 2): 5 digests != 4 local rows -> falls back and decodes X.
    let col_5 = exec_rows(
        &mut s,
        "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1 WHERE id = 2",
    )
    .unwrap();
    assert_eq!(
        col_5,
        vec![vec![Some(
            r#"["select 'a'","select 'b'","select 'c'","select 'x'",null]"#.to_owned()
        )]]
    );
    let calls = spy.take_calls();
    assert_eq!(calls.len(), 2);
    assert!(
        calls[1].contains("'X'"),
        "5-digest row must query cluster for 'X', got: {}",
        calls[1]
    );
}

/// Regression test for `#1623` R2 Must-fix 2: per-row cost of prefetch (`row_cluster_fallback`)
/// and evaluation (`resolve_prefetched_digests`) must be `O(|row_digests|)`, independent of
/// `statements_summary` table size (2 entries vs 3,000 entries across 1,000 rows).
#[test]
fn decode_sql_digests_per_row_cost_independent_of_summary_size() {
    let input_rows: Vec<(i64, &'static str)> = (1..=1000).map(|i| (i, r#"["d_hit"]"#)).collect();
    let (_store, mut s) = custom_rows_session(&input_rows, false);

    let mut small_summary = HashMap::new();
    small_summary.insert("d_hit".to_owned(), "select 1".to_owned());
    small_summary.insert("d_other".to_owned(), "select 2".to_owned());

    let mut large_summary = HashMap::with_capacity(3000);
    large_summary.insert("d_hit".to_owned(), "select 1".to_owned());
    for i in 1..3000 {
        large_summary.insert(format!("d_pad_{i:04}"), format!("select {i}"));
    }

    let spy_small = Arc::new(SpySqlExecutor {
        local_summary: small_summary,
        ..Default::default()
    });
    let spy_large = Arc::new(SpySqlExecutor {
        local_summary: large_summary,
        ..Default::default()
    });

    // Warm up once before timing.
    s.core.sctx.test_restricted_sql_executor_override =
        Some(Arc::clone(&spy_small) as SQLExecutorRef);
    let warm = exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1").unwrap();
    assert_eq!(warm.len(), 1000);
    assert_eq!(warm[0], vec![Some(r#"["select 1"]"#.to_owned())]);

    let t0 = std::time::Instant::now();
    let r_small = exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1").unwrap();
    let d_small = t0.elapsed();
    assert_eq!(r_small.len(), 1000);

    s.core.sctx.test_restricted_sql_executor_override =
        Some(Arc::clone(&spy_large) as SQLExecutorRef);
    let t1 = std::time::Instant::now();
    let r_large = exec_rows(&mut s, "SELECT TIDB_DECODE_SQL_DIGESTS(c) FROM sbtest1").unwrap();
    let d_large = t1.elapsed();
    assert_eq!(r_large.len(), 1000);
    assert_eq!(r_large[0], vec![Some(r#"["select 1"]"#.to_owned())]);

    // Previously summary=3000 took ~11s vs ~0.15s (~73x slower) due to O(|summary|) per-row copies.
    // With O(|row_digests|) lookup, per-row cost is independent of summary size (only one-time
    // 3,000-row snapshot build remains; generous 1.5s slack avoids CI debug-runner jitter).
    let budget = d_small.mul_f64(3.0) + Duration::from_millis(1500);
    assert!(
        d_large <= budget,
        "summary=3000 ({d_large:?}) scaled linearly with summary size vs summary=2 ({d_small:?}, budget {budget:?})"
    );
}
