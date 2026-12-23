//! Tests of the slow log rules: Go `pkg/executor/adapter_test.go`
//! (`TestPrepareAndCompleteSlowLogItemsForRules`, `TestShouldWriteSlowLog`) and
//! `pkg/sessionctx/variable/slow_log_test.go` (`TestSlowLogFieldAccessor`, `TestMatch*`),
//! which call the executor's `Match`.

use tidb_execdetails::clientgo::{self, CommitDetails, ScanDetail, TimeDetail};
use tidb_execdetails::execdetails::{CopExecDetails, ExecDetails};
use tidb_sessionctx::variable::slow_log::{SlowLogCtx, SlowQueryLogItems};
use tidb_sessionctx::variable::slow_log_rules::{
    GlobalSlowLogRules, SlowLogCondition, SlowLogRule, SlowLogRules, Threshold,
    parse_global_slow_log_rules, parse_session_slow_log_rules, parse_slow_log_field_value,
};

use super::*;
use crate::adapter::tests::MockSession;

const SECOND: i64 = 1_000_000_000;
const MILLISECOND: i64 = 1_000_000;

fn session() -> MockSession {
    MockSession::new(1)
}

fn cond(field: &str, threshold: Threshold) -> SlowLogCondition {
    SlowLogCondition {
        field: field.to_owned(),
        threshold,
    }
}

fn rule_set(rules: Vec<Vec<SlowLogCondition>>) -> SlowLogRules {
    SlowLogRules {
        raw_rules: String::new(),
        fields: Default::default(),
        rules: rules
            .into_iter()
            .map(|conditions| SlowLogRule { conditions })
            .collect(),
    }
}

/// `executor.Match(seVars, items, seVars.SlowLogRules.SlowLogRules)` with one rule.
fn matches(s: &MockSession, items: &SlowQueryLogItems, conditions: Vec<SlowLogCondition>) -> bool {
    r#match(&s.vars, Some(items), Some(&rule_set(vec![conditions])))
}

/// The 31 accessors of `SlowLogRuleFieldAccessors` (`TestParseSingleSlowLogField`), each with
/// whether it has a `Setter`.
const ACCESSORS: [(&str, bool); 31] = [
    ("conn_id", false),
    ("session_alias", false),
    ("db", false),
    ("exec_retry_count", true),
    ("query_time", true),
    ("parse_time", false),
    ("compile_time", false),
    ("rewrite_time", true),
    ("optimize_time", false),
    ("wait_ts", false),
    ("is_internal", false),
    ("digest", true),
    ("num_cop_tasks", true),
    ("mem_max", true),
    ("disk_max", true),
    ("write_sql_response_total", true),
    ("succ", true),
    ("resource_group", true),
    ("kv_total", true),
    ("pd_total", true),
    ("process_time", true),
    ("backoff_time", true),
    ("total_keys", true),
    ("process_keys", true),
    ("cop_mvcc_read_amplification", true),
    ("prewrite_time", true),
    ("commit_time", true),
    ("write_keys", true),
    ("write_size", true),
    ("prewrite_region", true),
    ("plan_digest", true),
];

/// `TestSlowLogFieldAccessor`: every accessor parses and matches; only the fields read from
/// the session have no setter.
#[test]
fn slow_log_field_accessors_are_complete() {
    for (field, has_setter) in ACCESSORS {
        assert_eq!(field, field.to_lowercase());
        assert!(
            parse_slow_log_field_value(field, "1").is_ok(),
            "{field}: Parse"
        );
        assert!(rule_field_matcher(field).is_some(), "{field}: Match");
        let setter = field == PLAN_DIGEST_FIELD || slow_log_rule_field_setter(field).is_some();
        assert_eq!(setter, has_setter, "{field}: Setter");
    }
    assert!(rule_field_matcher("wait_time").is_none());
    assert!(parse_slow_log_field_value("Wait_time", "1").is_err());
}

/// `TestPrepareAndCompleteSlowLogItemsForRules`, without the memory and disk trackers (the
/// statement trackers are not on the new stack: their setters list the fields as blocked).
#[test]
fn prepare_and_complete_slow_log_items_for_rules() {
    let mut s = session();
    s.vars.connection_id = 123;
    s.vars.session_alias = "alias1".to_owned();
    s.vars.current_db = "testdb".to_owned();
    s.vars.duration_parse = SECOND;
    s.vars.duration_compile = 2 * SECOND;
    s.vars.duration_optimization = 3 * SECOND;
    s.vars.duration_wait_ts = 4 * SECOND;
    {
        let sc = s.vars.stmt_ctx_mut();
        sc.exec_retry_count = 2;
        sc.exec_success = true;
    }
    let cop_exec = CopExecDetails {
        backoff_time: MILLISECOND,
        scan_detail: ScanDetail {
            processed_keys: 20001,
            total_keys: 10000,
            ..Default::default()
        },
        time_detail: TimeDetail {
            process_time: 2 * SECOND,
            wait_time: 60 * SECOND,
            ..Default::default()
        },
        ..Default::default()
    };
    s.vars
        .stmt_ctx()
        .sync_exec_details
        .merge_cop_exec_details(Some(&cop_exec), 0);
    let ctx = SlowLogCtx {
        stmt_exec_details: None,
        kv_exec_details: Some(clientgo::ExecDetails {
            wait_kv_resp_duration: 10 * SECOND,
            wait_pd_resp_duration: 11 * SECOND,
            backoff_duration: 12 * SECOND,
            ..Default::default()
        }),
    };

    // only require a subset of fields
    s.vars.state.slow_log_rules.slow_log_rules = Some(SlowLogRules {
        fields: ["conn_id", "db", "succ", "process_time"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        ..Default::default()
    });
    let global = GlobalSlowLogRules::default();

    s.vars.state.slow_log_rules.need_update_effective_fields = false;
    let items = prepare_slow_log_items_for_rules(&ctx, &global, &mut s);
    assert!(items.is_none());
    s.vars.state.slow_log_rules.need_update_effective_fields = true;
    let mut items = prepare_slow_log_items_for_rules(&ctx, &global, &mut s).unwrap();
    fn m(s: &MockSession, field: &str, items: &SlowQueryLogItems, t: Threshold) -> bool {
        rule_field_matcher(field).unwrap()(&s.vars, items, &t)
    }
    assert!(m(&s, "conn_id", &items, Threshold::U64(123)));
    assert!(m(&s, "db", &items, Threshold::Str("testdb".to_owned())));
    assert!(m(&s, "succ", &items, Threshold::Bool(true)));
    assert!(m(&s, "process_time", &items, Threshold::F64(2.0)));
    assert!(m(&s, "backoff_time", &items, Threshold::F64(0.001)));
    assert!(m(&s, "process_keys", &items, Threshold::U64(20001)));
    assert!(m(&s, "total_keys", &items, Threshold::U64(10000)));
    assert!(m(
        &s,
        "cop_mvcc_read_amplification",
        &items,
        Threshold::F64(0.49)
    ));
    assert!(!m(
        &s,
        "cop_mvcc_read_amplification",
        &items,
        Threshold::F64(0.5)
    ));

    // fields not in Fields should be zero at this point
    assert_eq!(items.exec_retry_count, 0);
    assert_eq!(items.mem_max, 0);

    // fill the rest (seed mem_root / disk_root to verify both setters read MaxConsumed)
    let killer = s.sql_killer();
    s.vars.mem_root.set_killer(Some(Arc::clone(&killer)));
    s.vars.disk_root.set_killer(Some(killer));
    s.vars.mem_root.consume(4096).unwrap();
    s.vars.disk_root.consume(8192).unwrap();
    complete_slow_log_items_for_rules(&mut s, &ctx, &mut items);
    assert_eq!(items.exec_retry_count, 2);
    assert_eq!(items.succ, s.vars.stmt_ctx().exec_success);
    assert!(m(&s, "kv_total", &items, Threshold::F64(10.0)));
    assert!(m(&s, "pd_total", &items, Threshold::F64(11.0)));
    assert_eq!(items.mem_max, 4096);
    assert_eq!(items.disk_max, 8192);
    assert!(m(&s, "mem_max", &items, Threshold::I64(4096)));
    assert!(!m(&s, "mem_max", &items, Threshold::I64(4097)));
    assert!(m(&s, "disk_max", &items, Threshold::I64(8192)));
    assert!(!m(&s, "disk_max", &items, Threshold::I64(8193)));
    assert!(!items.blocked_fields.contains("Mem_max"));
    assert!(!items.blocked_fields.contains("Disk_max"));
}

/// `TestShouldWriteSlowLog`: session rules, the rules of the connection and the cluster
/// rules are or-ed. Go sets them through `SET`; here they are parsed as the hooks parse them.
#[test]
fn should_write_slow_log_checks_session_connection_and_cluster_rules() {
    let mut s = session();
    s.vars.connection_id = 7;
    let mut base_items = SlowQueryLogItems {
        succ: true,
        mem_max: 200,
        resource_group_name: "testRG".to_owned(),
        ..Default::default()
    };
    let session_rules = |raw: &str| parse_session_slow_log_rules(raw).unwrap();
    let global_rules = |raw: &str| parse_global_slow_log_rules(raw).unwrap();

    // no rules return false
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("");
    assert!(!should_write_slow_log(
        &global_rules(""),
        &s.vars,
        Some(&base_items)
    ));

    // session rules match
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("Resource_group:testRG");
    assert_eq!(
        s.vars
            .state
            .slow_log_rules
            .slow_log_rules
            .as_ref()
            .unwrap()
            .raw_rules,
        "resource_group:testRG"
    );
    assert!(should_write_slow_log(
        &global_rules(""),
        &s.vars,
        Some(&base_items)
    ));

    // session rules not match, global ConnID rules match
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("Resource_group:otherRG");
    let g = global_rules("Conn_id:7,Resource_group:testRG");
    assert!(should_write_slow_log(&g, &s.vars, Some(&base_items)));
    // ... of another connection
    let g = global_rules("Conn_id:8,Resource_group:testRG");
    assert!(!should_write_slow_log(&g, &s.vars, Some(&base_items)));

    // session not match, global ConnID not match, global unsetConnID match
    let g = global_rules("Resource_group:testRG");
    assert!(should_write_slow_log(&g, &s.vars, Some(&base_items)));

    // all rules not match return false
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("Resource_group:otherRG2");
    let g = global_rules("Resource_group:notmatch");
    assert!(!should_write_slow_log(&g, &s.vars, Some(&base_items)));

    // multiple rules one matches
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("Resource_group:otherRG");
    let g = global_rules("Conn_id:7,Resource_group:testRG;Succ:false");
    assert!(should_write_slow_log(&g, &s.vars, Some(&base_items)));

    // multiple rules with complex conditions, one matches
    s.vars.state.slow_log_rules.slow_log_rules = session_rules(
        "Succ:false, Query_Time:1.5276, Resource_group:rg1, Exec_retry_count:10, DB:db1",
    );
    let g = global_rules(
        "Conn_ID:7, Exec_retry_count:8, Session_alias:sessA, PD_total:5.123, Succ:false, KV_total:12.123;
            Exec_retry_count:8, Session_alias:sessA, PD_total:5.123, Succ:false, Resource_group:rg1;
            Total_keys:54321, DB:dbA, PD_total:5.123, Is_internal:false, Resource_group:rg2",
    );
    assert!(!should_write_slow_log(&g, &s.vars, Some(&base_items)));
    base_items = SlowQueryLogItems {
        succ: false,
        resource_group_name: "rg1".to_owned(),
        exec_retry_count: 8,
        kv_exec_detail: Some(clientgo::ExecDetails {
            wait_pd_resp_duration: 6 * SECOND,
            ..Default::default()
        }),
        ..Default::default()
    };
    s.vars.session_alias = "sessA".to_owned();
    assert!(should_write_slow_log(&g, &s.vars, Some(&base_items)));

    // session rules match by cop_mvcc_read_amplification
    let g = global_rules("");
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("cop_mvcc_read_amplification:10");
    let items = SlowQueryLogItems {
        exec_detail: Some(ExecDetails {
            scan_detail: Some(Box::new(ScanDetail {
                total_keys: 100,
                processed_keys: 10,
                ..Default::default()
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(should_write_slow_log(&g, &s.vars, Some(&items)));
    s.vars.state.slow_log_rules.slow_log_rules = session_rules("cop_mvcc_read_amplification:10.01");
    assert!(!should_write_slow_log(&g, &s.vars, Some(&items)));
}

/// Rules on fields read from the session only: no setter runs, the items are nil in Go.
#[test]
fn rules_on_session_fields_match_without_items() {
    let mut s = session();
    s.vars.current_db = "DB_x".to_owned();
    s.vars.state.slow_log_rules.slow_log_rules = parse_session_slow_log_rules("DB:db_X").unwrap();
    let ctx = SlowLogCtx::default();
    let global = GlobalSlowLogRules::default();
    let items = prepare_slow_log_items_for_rules(&ctx, &global, &mut s);
    assert!(items.is_none());
    assert_eq!(
        s.vars
            .state
            .slow_log_rules
            .effective_fields
            .iter()
            .collect::<Vec<_>>(),
        ["db"]
    );
    assert!(should_write_slow_log(&global, &s.vars, items.as_ref()));
    s.vars.current_db = "other".to_owned();
    assert!(!should_write_slow_log(&global, &s.vars, items.as_ref()));
}

/// `updateAllRuleFields`: the effective fields are recomputed when the session rules change
/// (`NeedUpdateEffectiveFields`) or the global rules do (`RawRulesHash`).
#[test]
fn effective_fields_follow_session_and_global_rules() {
    let mut s = session();
    s.vars.connection_id = 5;
    s.vars.state.slow_log_rules.slow_log_rules = parse_session_slow_log_rules("Succ:true").unwrap();
    let g1 =
        parse_global_slow_log_rules("Conn_ID:5,Digest:abc;Conn_ID:6,DB:x;Query_time:1").unwrap();
    update_all_rule_fields(&g1, &mut s.vars);
    let fields = |s: &MockSession| {
        s.vars
            .state
            .slow_log_rules
            .effective_fields
            .iter()
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(fields(&s), ["conn_id", "digest", "query_time", "succ"]);
    assert!(!s.vars.state.slow_log_rules.need_update_effective_fields);
    // Unchanged rules: nothing recomputed (a changed session value without the flag stays).
    s.vars.state.slow_log_rules.slow_log_rules = None;
    update_all_rule_fields(&g1, &mut s.vars);
    assert_eq!(fields(&s), ["conn_id", "digest", "query_time", "succ"]);
    // Changed global rules.
    let g2 = parse_global_slow_log_rules("").unwrap();
    update_all_rule_fields(&g2, &mut s.vars);
    assert!(fields(&s).is_empty());
}

/// `TestMatchSingleRuleSingleCondition`.
#[test]
fn match_single_rule_single_condition() {
    let s = session();
    let mut items = SlowQueryLogItems {
        mem_max: 200,
        ..Default::default()
    };
    let c = || vec![cond("Mem_max", Threshold::I64(100))];
    assert!(matches(&s, &items, c())); // 200 >= 100
    items.mem_max = 50;
    assert!(!matches(&s, &items, c())); // 50 < 100
}

/// `TestMatchSpecialTypeConditions`.
#[test]
fn match_special_type_conditions() {
    let mut s = session();
    let mut items = SlowQueryLogItems {
        succ: true,
        digest: "abc".to_owned(),
        resource_group_name: "rg_Test".to_owned(),
        ..Default::default()
    };

    // string type
    s.vars.current_db = "db_Test".to_owned();
    s.vars.session_alias = "seA".to_owned();
    let rule = || {
        vec![
            cond("Succ", Threshold::Bool(true)),
            cond("Digest", Threshold::Str("abc".to_owned())),
            cond("Resource_group", Threshold::Str("rg_test".to_owned())),
            cond("DB", Threshold::Str("db_test".to_owned())),
            cond("Session_alias", Threshold::Str("seA".to_owned())),
        ]
    };
    assert!(matches(&s, &items, rule()));
    // test SessionAlias
    s.vars.session_alias = "sea".to_owned();
    assert!(!matches(&s, &items, rule()));
    // test Digest
    s.vars.session_alias = "seA".to_owned();
    items.digest = "abC".to_owned();
    assert!(!matches(&s, &items, rule()));

    // test Rewrite_time field
    let rewrite = |t: f64| vec![cond("Rewrite_time", Threshold::F64(t))];
    assert!(matches(&s, &items, rewrite(0.0)));
    assert!(!matches(&s, &items, rewrite(0.00000001)));
    s.vars.duration_rewrite = 5 * MILLISECOND;
    slow_log_rule_field_setter("rewrite_time").unwrap()(
        &SlowLogCtx::default(),
        &s.vars,
        &mut items,
    );
    assert!(matches(&s, &items, rewrite(0.001)));
    assert!(matches(&s, &items, rewrite(0.0)));
    assert!(!matches(&s, &items, rewrite(0.01)));
    items.rewrite_info.duration_rewrite = 500 * 1000;
    assert!(!matches(&s, &items, rewrite(0.001)));
    assert!(matches(&s, &items, rewrite(0.0001)));

    // util.ExecDetails type
    let kv = |t: f64| vec![cond("KV_total", Threshold::F64(t))];
    assert!(!matches(&s, &items, kv(0.00000001)));
    assert!(matches(&s, &items, kv(0.0)));
    let ctx = SlowLogCtx {
        stmt_exec_details: None,
        kv_exec_details: Some(clientgo::ExecDetails {
            wait_kv_resp_duration: 10 * SECOND,
            ..Default::default()
        }),
    };
    slow_log_rule_field_setter("kv_total").unwrap()(&ctx, &s.vars, &mut items);
    assert!(matches(&s, &items, kv(0.00000001)));
    assert!(matches(&s, &items, kv(0.0)));

    // execdetails.ExecDetails type
    s.vars.stmt_ctx().sync_exec_details.reset();
    let check =
        |s: &MockSession, items: &SlowQueryLogItems, want: bool, field: &str, t: Threshold| {
            assert_eq!(
                matches(s, items, vec![cond(field, t.clone())]),
                want,
                "{field} {t:?}"
            );
        };
    check(&s, &items, false, "Process_time", Threshold::F64(1.0));
    check(&s, &items, false, "Total_keys", Threshold::U64(2));
    check(
        &s,
        &items,
        false,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.00000001),
    );
    check(&s, &items, false, "Prewrite_time", Threshold::F64(0.123));
    check(&s, &items, false, "Prewrite_region", Threshold::U64(4));
    // ExecDetail == nil
    check(&s, &items, true, "Process_time", Threshold::F64(0.0));
    check(&s, &items, true, "Total_keys", Threshold::U64(0));
    check(
        &s,
        &items,
        true,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.0),
    );
    check(&s, &items, true, "Prewrite_time", Threshold::F64(0.0));
    check(&s, &items, true, "Prewrite_region", Threshold::U64(0));
    // ExecDetail != nil && d.CommitDetail == nil && d.ScanDetail == nil
    let total_keys_setter = slow_log_rule_field_setter("total_keys").unwrap();
    total_keys_setter(&SlowLogCtx::default(), &s.vars, &mut items);
    let cop = CopExecDetails {
        backoff_time: MILLISECOND,
        ..Default::default()
    };
    s.vars
        .stmt_ctx()
        .sync_exec_details
        .merge_cop_exec_details(Some(&cop), 0);
    check(&s, &items, true, "Process_time", Threshold::F64(0.0));
    check(&s, &items, true, "Total_keys", Threshold::U64(0));
    check(
        &s,
        &items,
        true,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.0),
    );
    check(&s, &items, true, "Prewrite_time", Threshold::F64(0.0));
    check(&s, &items, true, "Prewrite_region", Threshold::U64(0));

    // ExecDetail != nil && d.ScanDetail != nil
    s.vars.stmt_ctx().sync_exec_details.reset();
    let cop = CopExecDetails {
        scan_detail: ScanDetail {
            processed_keys: 10,
            total_keys: 100,
            ..Default::default()
        },
        ..Default::default()
    };
    s.vars
        .stmt_ctx()
        .sync_exec_details
        .merge_cop_exec_details(Some(&cop), 0);
    items.exec_detail = None;
    total_keys_setter(&SlowLogCtx::default(), &s.vars, &mut items);
    check(
        &s,
        &items,
        true,
        "Cop_mvcc_read_amplification",
        Threshold::F64(9.99),
    );
    check(
        &s,
        &items,
        true,
        "Cop_mvcc_read_amplification",
        Threshold::F64(10.0),
    );
    check(
        &s,
        &items,
        false,
        "Cop_mvcc_read_amplification",
        Threshold::F64(10.01),
    );

    // ProcessedKeys == 0 follows scheme A: only threshold == 0 can match.
    let scan = items
        .exec_detail
        .as_mut()
        .unwrap()
        .scan_detail
        .as_mut()
        .unwrap();
    scan.processed_keys = 0;
    check(
        &s,
        &items,
        true,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.0),
    );
    check(
        &s,
        &items,
        false,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.01),
    );

    // TotalKeys == 0 and ProcessedKeys > 0: ratio is 0.
    let scan = items
        .exec_detail
        .as_mut()
        .unwrap()
        .scan_detail
        .as_mut()
        .unwrap();
    scan.total_keys = 0;
    scan.processed_keys = 10;
    check(
        &s,
        &items,
        true,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.0),
    );
    check(
        &s,
        &items,
        false,
        "Cop_mvcc_read_amplification",
        Threshold::F64(0.01),
    );
}

/// `TestMatchSingleRuleMultipleConditions`.
#[test]
fn match_single_rule_multiple_conditions() {
    let s = session();
    let mut items = SlowQueryLogItems {
        mem_max: 200,
        digest: "abc".to_owned(),
        succ: true,
        write_sql_resp_total: 1_500_000,
        ..Default::default()
    };
    let rule = || {
        vec![
            cond("Mem_max", Threshold::I64(100)),
            cond("Digest", Threshold::Str("abc".to_owned())),
            cond("Succ", Threshold::Bool(true)),
            cond("Write_sql_response_total", Threshold::F64(0.0015)),
        ]
    };
    assert!(matches(&s, &items, rule()));
    items.succ = false;
    assert!(!matches(&s, &items, rule()));
}

/// `TestMatchMultipleRulesOR`.
#[test]
fn match_multiple_rules_or() {
    let s = session();
    let mut items = SlowQueryLogItems {
        exec_retry_count: 5,
        digest: "abc".to_owned(),
        succ: true,
        mem_max: 200,
        ..Default::default()
    };
    // rule 1: requires ExecRetryCount >= 3 AND Succ == true
    // rule 2: requires MemMax >= 500 (not satisfied)
    let rules = rule_set(vec![
        vec![
            cond("Exec_retry_count", Threshold::U64(3)),
            cond("Succ", Threshold::Bool(true)),
        ],
        vec![cond("Mem_max", Threshold::I64(500))],
    ]);
    assert!(r#match(&s.vars, Some(&items), Some(&rules)));
    items.exec_retry_count = 1;
    assert!(!r#match(&s.vars, Some(&items), Some(&rules)));

    // test string matching
    items.digest = "plan_digest".to_owned();
    let rules = rule_set(vec![vec![cond(
        "Digest",
        Threshold::Str("plan_digest".to_owned()),
    )]]);
    assert!(r#match(&s.vars, Some(&items), Some(&rules)));
    // No rules (Go's nil *SlowLogRules).
    assert!(!r#match(&s.vars, Some(&items), None));
}

/// `TestMatchDifferentTypesAfterParse`.
#[test]
fn match_different_types_after_parse() {
    let s = session();
    let items = SlowQueryLogItems {
        mem_max: 123,
        disk_max: 456,
        exec_retry_count: 789,
        resource_group_name: "rg1".to_owned(),
        succ: true,
        time_total: 3140 * MILLISECOND,
        ..Default::default()
    };
    let rules = parse_session_slow_log_rules(
        "Mem_max: 100, Exec_retry_count: 300, Succ: true, Query_time: 2.52, Resource_group: rg1",
    )
    .unwrap();
    assert!(r#match(&s.vars, Some(&items), rules.as_ref()));
}

/// `TestMatchUintExecDetailFieldsAfterParse`.
#[test]
fn match_uint_exec_detail_fields_after_parse() {
    let s = session();
    // commit fields
    let rules =
        parse_session_slow_log_rules("Write_keys:1,Write_size:2,Prewrite_region:3").unwrap();
    let new_items =
        |write_keys: i64, write_size: i64, prewrite_region_num: i32| SlowQueryLogItems {
            exec_detail: Some(ExecDetails {
                commit_detail: Some(Box::new(CommitDetails {
                    write_keys,
                    write_size,
                    prewrite_region_num,
                    ..Default::default()
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
    assert!(r#match(&s.vars, Some(&new_items(2, 3, 4)), rules.as_ref()));
    assert!(!r#match(
        &s.vars,
        Some(&new_items(-1, 3, 4)),
        rules.as_ref()
    ));
    assert!(!r#match(
        &s.vars,
        Some(&new_items(2, -1, 4)),
        rules.as_ref()
    ));
    assert!(!r#match(
        &s.vars,
        Some(&new_items(2, 3, -1)),
        rules.as_ref()
    ));

    // scan fields
    let rules = parse_session_slow_log_rules("Total_keys:1,Process_keys:2").unwrap();
    let new_items = |total_keys: i64, processed_keys: i64| SlowQueryLogItems {
        exec_detail: Some(ExecDetails {
            scan_detail: Some(Box::new(ScanDetail {
                total_keys,
                processed_keys,
                ..Default::default()
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(r#match(&s.vars, Some(&new_items(2, 3)), rules.as_ref()));
    assert!(!r#match(&s.vars, Some(&new_items(-1, 3)), rules.as_ref()));
    assert!(!r#match(&s.vars, Some(&new_items(2, -1)), rules.as_ref()));
}

/// The executor's `Plan_digest` accessor: parsed as a string (Go's `init` registers it),
/// matched against the lower-cased plan digest of the items.
#[test]
fn match_plan_digest() {
    let s = session();
    let items = SlowQueryLogItems {
        plan_digest: "ABC".to_owned(),
        ..Default::default()
    };
    let rules = parse_session_slow_log_rules("Plan_digest:abc").unwrap();
    assert!(r#match(&s.vars, Some(&items), rules.as_ref()));
    let rules = parse_session_slow_log_rules("Plan_digest:ABC").unwrap();
    assert!(!r#match(&s.vars, Some(&items), rules.as_ref()));
}

#[test]
fn slow_log_ctx_prefers_statement_captured_exec_details() {
    let s = session();
    let stmt_details = Arc::new(AtomicExecDetails::default());
    stmt_details.add(clientgo::ExecDetails {
        backoff_count: 2,
        backoff_duration: 3 * MILLISECOND,
        wait_kv_resp_duration: 7 * MILLISECOND,
        wait_pd_resp_duration: 5 * MILLISECOND,
    });
    let mut stmt = crate::testutil::TestExecStmt::new_blocking("select 1".to_owned(), None, None);
    stmt.kv_exec_details = Some(Arc::clone(&stmt_details));

    let ctx = slow_log_ctx(&stmt, &s);
    let snap = ctx.kv_exec_details.expect("captured kv_exec_details");
    assert_eq!(snap.backoff_count, 2);
    assert_eq!(snap.backoff_duration, 3 * MILLISECOND);
    assert_eq!(snap.wait_kv_resp_duration, 7 * MILLISECOND);
    assert_eq!(snap.wait_pd_resp_duration, 5 * MILLISECOND);
}

#[test]
fn slow_log_records_captured_ru_without_n10_blocked_fields() {
    let mut s = session();
    {
        let sc = s.vars.stmt_ctx_mut();
        sc.is_tikv.store(true, std::sync::atomic::Ordering::SeqCst);
        sc.set_encoded_plan("plan".to_owned());
        sc.set_binary_plan("bin".to_owned());
    }
    let ru = Arc::new(clientgo::AtomicRUDetails::default());
    ru.add(clientgo::RUDetails::new_with(2.75, 0.0, 0));
    let mut stmt = crate::testutil::TestExecStmt::new_blocking("select 1".to_owned(), None, None);
    stmt.ru_details = Some(ru);

    let mut items = SlowQueryLogItems::default();
    set_slow_log_items(&stmt, &mut s, 0, false, &mut items);
    assert!(
        !items.blocked_fields.contains("Request_unit_read"),
        "Request_unit_read must no longer be N10-blocked"
    );
    assert!(
        !items.blocked_fields.contains("Time_queued_by_rc"),
        "Time_queued_by_rc must no longer be N10-blocked"
    );
    let ru_snap = items.ru_details.expect("ru_details populated");
    assert!((ru_snap.rru() - 2.75).abs() < 1e-9);
}
