//! Integration tests for plan-aware shadow comparison and diagnostics
//! (`crates/server/src/shadow_compare.rs`):
//! - Fault-injection matrix (`specs/tiproxy-shadow-reads/brief.md` §4.4 #4): every mismatch
//!   verdict (`mismatch_rows` incl. float agg & missing/dup row, `mismatch_order` incl. PK &
//!   row > 5 streaming violation, `mismatch_cols`, `mismatch_warnings`, `mismatch_err`,
//!   `mismatch_err_msg`, `mismatch_shape`, `tie_or_order_diff`, `both_error`).
//! - Classification matrix (§4.4 #5): `nondeterministic_func`, `nondeterministic_limit`,
//!   `unsupported` (`blocked-by:*`, `T1`, `N11 D11`), `ruled:R44` & `rulings.toml` approved vs
//!   pending-owner, `skipped_gc`, `skipped_schema_drift`, `skipped_schema_lag`,
//!   `mismatch_plan_kv_under_zero_ts`, `match_unpinned` / `mismatch_unpinned_maxts`.
//! - End-to-end streaming `RowOrderMonitor` inside `ClientConn::write_chunks_with_cancel` catching
//!   an `ORDER BY` violation at row #15 (beyond the `<= 5` sample cap).
//! - Redaction (`OFF` / `ON` / `MARKER`), JSONL file logging, bounded ring buffer eviction,
//!   `GET /shadow/mismatches` JSON formatting, and Prometheus `tidbrs_shadow_*` metrics.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::{Error, dbterror, errno, go_args, mysql};
use tidb_chunk::chunk::Chunk;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, BaseFuncDesc};
use tidb_expression::{Column, Expr, Schema};
use tidb_infoschema::infoschema_v2::new_data;
use tidb_infoschema::new_builder;
use tidb_kv::context::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot, Storage,
    Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_planner::PhysicalPlanRef;
use tidb_planner::core::physical_plans::{
    PhysicalHashAgg, PhysicalLimit, PhysicalProjection, PhysicalSort, PhysicalTableDual,
    PhysicalTableReader, PhysicalTopN,
};
use tidb_planner::util::ByItems;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::ClientConn;
use tidb_server::driver::{IDriver, QueryCtx, ResultSet};
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_server::http_status::shadow_mismatches_json;
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_server::shadow::{
    DigestPacketSink, RowOrderMonitor, SHADOW_ENVELOPE_VERSION, SHADOW_FLAG_TS_PINNED,
    SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH, SHADOW_PROTO_MODE_TEXT, SHADOW_RESULT_KIND_ERR,
    SHADOW_RESULT_KIND_OK, ShadowCompareHandler, ShadowEnvelopeHeader, ShadowExecConfig,
    ShadowExecInput, ShadowTsSource, SortKeyItem, WireDigest, digest_error_message,
};
use tidb_server::shadow_compare::{
    PlanAwareShadowComparator, PlanOrderMode, ShadowComparatorConfig, ShadowMismatchBuffer,
    ShadowRulingsMatcher, analyze_physical_plan, extract_streaming_sort_keys,
};
use tidb_session::{ExternalReadClassification, ExternalReadReport};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{ExternalReadTs, ReadTsSource};
use tidb_types::field_type::new_field_type;

fn make_col(unique_id: i64, index: isize, tp: u8) -> Column {
    Column {
        unique_id,
        index,
        ret_type: Arc::new(new_field_type(tp)),
        ..Column::default()
    }
}

fn make_table_reader_plan(with_pk: bool) -> PhysicalPlanRef {
    let mut tr = PhysicalTableReader::default();
    let id_col = Arc::new(make_col(1, 0, mysql::TypeLonglong));
    let val_col = Arc::new(make_col(2, 1, mysql::TypeLonglong));
    let keys = if with_pk {
        vec![vec![Arc::clone(&id_col)]]
    } else {
        Vec::new()
    };
    tr.sp.set_schema(Some(Schema {
        columns: vec![id_col, val_col].into(),
        keys: keys.into(),
        unique_keys: Default::default(),
    }));
    Arc::new(tr)
}

fn make_sort_plan(
    by_col_uid: i64,
    by_col_idx: isize,
    desc: bool,
    with_pk: bool,
) -> PhysicalPlanRef {
    let child = make_table_reader_plan(with_pk);
    let col = make_col(by_col_uid, by_col_idx, mysql::TypeLonglong);
    let mut sort = PhysicalSort::default();
    sort.base.children = vec![child];
    sort.by_items = vec![ByItems {
        expr: Arc::new(Expr::Column(col)),
        desc,
    }];
    Arc::new(sort)
}

fn make_topn_plan(by_col_uid: i64, by_col_idx: isize, with_pk: bool) -> PhysicalPlanRef {
    let child = make_table_reader_plan(with_pk);
    let col = make_col(by_col_uid, by_col_idx, mysql::TypeLonglong);
    let mut topn = PhysicalTopN::default();
    topn.base.children = vec![child];
    topn.count = 5;
    topn.by_items = vec![ByItems {
        expr: Arc::new(Expr::Column(col)),
        desc: false,
    }];
    Arc::new(topn)
}

fn make_limit_plan(child: PhysicalPlanRef) -> PhysicalPlanRef {
    let mut lim = PhysicalLimit::default();
    lim.sp.base.children = vec![child];
    lim.count = 5;
    Arc::new(lim)
}

fn make_float_hash_agg_plan(with_group_by: bool) -> PhysicalPlanRef {
    let child = make_table_reader_plan(false);
    let mut agg = PhysicalHashAgg::default();
    agg.base_agg.sp.base.children = vec![child];
    let float_col = Arc::new(Expr::Column(make_col(2, 1, mysql::TypeDouble)));
    let mut sum_desc = AggFuncDesc::from_base(
        BaseFuncDesc::from_parts(
            "sum".to_owned(),
            vec![float_col],
            Some(Arc::new(new_field_type(mysql::TypeDouble))),
        ),
        false,
    );
    sum_desc.mode = AggFunctionMode::CompleteMode;
    agg.base_agg.agg_funcs = vec![sum_desc];
    if with_group_by {
        agg.base_agg.group_by_items =
            vec![Arc::new(Expr::Column(make_col(1, 0, mysql::TypeLonglong)))];
    }
    Arc::new(agg)
}

fn digest_of_rows(col_def: &[u8], rows: &[&[u8]], warnings: u16) -> WireDigest {
    let mut sink = DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT);
    sink.begin_result_set(1);
    sink.push_column(col_def);
    for r in rows {
        sink.push_row(r);
    }
    sink.finish_result_set(warnings);
    sink.finalize().digest
}

fn base_input(
    sql: &str,
    expected: WireDigest,
    actual: WireDigest,
    plan: Option<PhysicalPlanRef>,
) -> ShadowExecInput {
    ShadowExecInput {
        conn_id: 7,
        header: ShadowEnvelopeHeader {
            spec_version: SHADOW_ENVELOPE_VERSION,
            flags: SHADOW_FLAG_TS_PINNED,
            read_ts: 450_000_000_000_000_123,
            external_read_ts: ExternalReadTs::Pinned(450_000_000_000_000_123),
            ts_source: ShadowTsSource::LastQueryInfo,
            expected,
            inner_cmd: mysql::ComQuery,
        },
        actual,
        sample_rows: vec![b"sample_row_0".to_vec()],
        sample_truncated: false,
        actual_err: None,
        actual_err_msg: None,
        external_report: Some(ExternalReadReport {
            mode: ExternalReadTs::Pinned(450_000_000_000_000_123),
            read_ts_source: Some(ReadTsSource::External(450_000_000_000_000_123)),
            used_cached_snapshot_schema: false,
            schema_reload_attempted: false,
            compiled_schema_version: Some(1),
            classification: ExternalReadClassification::Normal,
            tso_requests: 0,
        }),
        physical_plan: plan,
        raw_sql: sql.to_owned(),
        elapsed: Duration::from_micros(500),
        redact_mode: "OFF".to_owned(),
        order_checked: false,
        order_violated: false,
        first_order_violation_row: None,
        param_types: Vec::new(),
        bound_params_redacted: Vec::new(),
    }
}

#[test]
fn fault_injection_matrix_all_verdicts() {
    let buf = Arc::new(ShadowMismatchBuffer::new(100));
    let cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig {
        mismatch_buffer: Some(Arc::clone(&buf)),
        mismatch_log_path: None,
        ..Default::default()
    })
    .unwrap();

    // 1) Single cell value mismatch -> mismatch_rows
    let exp = digest_of_rows(b"col_a", &[b"1,alpha", b"2,beta"], 0);
    let act = digest_of_rows(b"col_a", &[b"1,alpha", b"2,BETA"], 0);
    let res = cmp.on_shadow_exec(base_input(
        "SELECT id, val FROM t",
        exp,
        act,
        Some(make_table_reader_plan(true)),
    ));
    assert_eq!(res.verdict_label, "mismatch_rows");

    // 2) Missing row & duplicate row on non-unique table -> mismatch_rows (4-lane multiset catches both)
    let exp = digest_of_rows(b"col_a", &[b"dup", b"dup"], 0);
    let act_missing = digest_of_rows(b"col_a", &[b"dup"], 0);
    let act_extra = digest_of_rows(b"col_a", &[b"dup", b"dup", b"dup"], 0);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT val FROM t",
            exp.clone(),
            act_missing,
            Some(make_table_reader_plan(false)),
        ))
        .verdict_label,
        "mismatch_rows"
    );
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT val FROM t",
            exp,
            act_extra,
            Some(make_table_reader_plan(false)),
        ))
        .verdict_label,
        "mismatch_rows"
    );

    // 3) Float SUM/AVG precision diff -> MUST stay mismatch_rows (never relaxed, per result-comparison.md §1 & §5)
    let exp_f = digest_of_rows(b"sum_f", &[b"0.30000000000000004"], 0);
    let act_f = digest_of_rows(b"sum_f", &[b"0.3"], 0);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT SUM(f) FROM t",
            exp_f.clone(),
            act_f.clone(),
            Some(make_float_hash_agg_plan(false)),
        ))
        .verdict_label,
        "mismatch_rows"
    );
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT id, SUM(f) FROM t GROUP BY id",
            exp_f,
            act_f,
            Some(make_float_hash_agg_plan(true)),
        ))
        .verdict_label,
        "mismatch_rows"
    );

    // 4) ORDER BY pk (StrictOrdered via Schema::keys) with swapped row order -> mismatch_order
    let exp_pk = digest_of_rows(b"col_pk", &[b"1,a", b"2,b"], 0);
    let act_pk_swapped = digest_of_rows(b"col_pk", &[b"2,b", b"1,a"], 0);
    let pk_sort = make_sort_plan(1, 0, false, true);
    assert_eq!(
        analyze_physical_plan(pk_sort.as_dyn(), "SELECT id, val FROM t ORDER BY id").order_mode,
        PlanOrderMode::StrictOrdered
    );
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT id, val FROM t ORDER BY id",
            exp_pk,
            act_pk_swapped,
            Some(pk_sort),
        ))
        .verdict_label,
        "mismatch_order"
    );

    // 5) Non-unique ORDER BY (TiedOrderBy):
    //    (a) Row > 5 local monotonicity violation (order_violated = true) -> mismatch_order
    //    (b) Valid monotonic order (order_violated = false) with matching multiset -> tie_or_order_diff
    let non_uniq_sort = make_sort_plan(2, 1, false, false);
    assert_eq!(
        analyze_physical_plan(non_uniq_sort.as_dyn(), "SELECT id, val FROM t ORDER BY val")
            .order_mode,
        PlanOrderMode::TiedOrderBy
    );
    let exp_tie = digest_of_rows(b"col_v", &[b"1,10", b"2,10"], 0);
    let act_tie = digest_of_rows(b"col_v", &[b"2,10", b"1,10"], 0);

    let mut violated_input = base_input(
        "SELECT id, val FROM t ORDER BY val",
        exp_tie.clone(),
        act_tie.clone(),
        Some(Arc::clone(&non_uniq_sort)),
    );
    violated_input.order_checked = true;
    violated_input.order_violated = true;
    violated_input.first_order_violation_row = Some(12);
    assert_eq!(
        cmp.on_shadow_exec(violated_input).verdict_label,
        "mismatch_order"
    );

    let mut monotonic_tie_input = base_input(
        "SELECT id, val FROM t ORDER BY val",
        exp_tie,
        act_tie,
        Some(non_uniq_sort),
    );
    monotonic_tie_input.order_checked = true;
    monotonic_tie_input.order_violated = false;
    assert_eq!(
        cmp.on_shadow_exec(monotonic_tie_input).verdict_label,
        "tie_or_order_diff"
    );

    // 6) Column alias / metadata diff -> mismatch_cols (even when SQL invokes NOW()!)
    let exp_col = digest_of_rows(b"col_alias_1", &[b"2026-01-01"], 0);
    let act_col = digest_of_rows(b"col_alias_2", &[b"2026-01-02"], 0);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT NOW() AS col_alias_1",
            exp_col,
            act_col,
            Some(Arc::new(PhysicalTableDual::default())),
        ))
        .verdict_label,
        "mismatch_cols"
    );

    // 7) Warning count diff -> mismatch_warnings
    let exp_w = digest_of_rows(b"c", &[b"0"], 1);
    let act_w = digest_of_rows(b"c", &[b"0"], 0);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT CAST('abc' AS SIGNED)",
            exp_w,
            act_w,
            Some(Arc::new(PhysicalTableDual::default())),
        ))
        .verdict_label,
        "mismatch_warnings"
    );

    // 8) Shape mismatch (OK vs ResultSet) -> mismatch_shape
    let ok_digest = WireDigest {
        proto_mode: SHADOW_PROTO_MODE_TEXT,
        result_kind: SHADOW_RESULT_KIND_OK,
        ..WireDigest::default()
    };
    let rs_digest = digest_of_rows(b"c", &[b"1"], 0);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT 1",
            ok_digest,
            rs_digest.clone(),
            Some(Arc::new(PhysicalTableDual::default())),
        ))
        .verdict_label,
        "mismatch_shape"
    );

    // 9) Go OK vs tidb-rs 1054 / 1146 non-stub error -> mismatch_err
    let err_1054 = WireDigest {
        proto_mode: SHADOW_PROTO_MODE_TEXT,
        result_kind: SHADOW_RESULT_KIND_ERR,
        err_code: 1054,
        sql_state: *b"42S22",
        err_msg_digest: digest_error_message(b"Unknown column 'x' in 'field list'"),
        ..WireDigest::default()
    };
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT x FROM t",
            rs_digest,
            err_1054.clone(),
            None,
        ))
        .verdict_label,
        "mismatch_err"
    );

    // 10) Same (err_code, sql_state) with different error message -> mismatch_err_msg (NOT both_error!)
    let err_1054_other_msg = WireDigest {
        err_msg_digest: digest_error_message(b"Unknown column 'y' in 'field list'"),
        ..err_1054.clone()
    };
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT x FROM t",
            err_1054.clone(),
            err_1054_other_msg,
            None,
        ))
        .verdict_label,
        "mismatch_err_msg"
    );

    // 11) Exact (err_code, sql_state, err_msg_digest) match -> both_error (not buffered as mismatch)
    let before_both_err = buf.len();
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT x FROM t",
            err_1054.clone(),
            err_1054,
            None
        ))
        .verdict_label,
        "both_error"
    );
    assert_eq!(
        buf.len(),
        before_both_err,
        "both_error must not pollute ShadowMismatchBuffer"
    );
}

#[test]
fn classification_matrix_nondeterministic_rulings_unsupported_skipped_and_unpinned() {
    let cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig::default()).unwrap();

    let exp_1 = digest_of_rows(b"c", &[b"row_a"], 0);
    let act_1 = digest_of_rows(b"c", &[b"row_b"], 0);
    let exp_2 = digest_of_rows(b"c", &[b"r1", b"r2"], 0);

    // 1) Non-deterministic functions (NOW(), RAND(), 0-arg UNIX_TIMESTAMP()) -> nondeterministic_func;
    //    deterministic 1-arg UNIX_TIMESTAMP('2026-01-01') -> mismatch_rows!
    for sql in [
        "SELECT NOW()",
        "SELECT RAND()",
        "SELECT UNIX_TIMESTAMP()",
        "SELECT UUID()",
    ] {
        assert_eq!(
            cmp.on_shadow_exec(base_input(
                sql,
                exp_1.clone(),
                act_1.clone(),
                Some(Arc::new(PhysicalTableDual::default())),
            ))
            .verdict_label,
            "nondeterministic_func",
            "sql={sql}"
        );
    }
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT UNIX_TIMESTAMP('2026-01-01 00:00:00')",
            exp_1.clone(),
            act_1.clone(),
            Some(Arc::new(PhysicalTableDual::default())),
        ))
        .verdict_label,
        "mismatch_rows"
    );

    // 2) Non-unique LIMIT / TopN: same row count -> nondeterministic_limit; different row count -> mismatch_rows;
    //    PK-ordered TopN -> StrictOrdered (mismatch_rows).
    let non_uniq_limit = make_limit_plan(make_table_reader_plan(false));
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT id, val FROM t LIMIT 5",
            exp_1.clone(),
            act_1.clone(),
            Some(Arc::clone(&non_uniq_limit)),
        ))
        .verdict_label,
        "nondeterministic_limit"
    );
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT id, val FROM t LIMIT 5",
            exp_2.clone(),
            act_1.clone(),
            Some(non_uniq_limit),
        ))
        .verdict_label,
        "mismatch_rows"
    );
    let non_uniq_topn = make_topn_plan(2, 1, false);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT id, val FROM t ORDER BY val LIMIT 5",
            exp_1.clone(),
            act_1.clone(),
            Some(non_uniq_topn),
        ))
        .verdict_label,
        "nondeterministic_limit"
    );
    let pk_topn = make_topn_plan(1, 0, true);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            "SELECT id, val FROM t ORDER BY id LIMIT 5",
            exp_1.clone(),
            act_1.clone(),
            Some(pk_topn),
        ))
        .verdict_label,
        "mismatch_rows"
    );

    // 3) 1235 unsupported: blocked-by:*, T1 (prototype-not-supported.txt), N11 D11 (tidb_rc_read_check_ts)
    let make_1235_input = |sql: &str, err: Error| {
        let msg = err.get_msg();
        let act_err = WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_ERR,
            err_code: errno::ErrNotSupportedYet,
            sql_state: *b"42000",
            err_msg_digest: digest_error_message(&msg),
            ..WireDigest::default()
        };
        let mut inp = base_input(sql, exp_1.clone(), act_err, None);
        inp.actual_err = Some(err);
        inp.actual_err_msg = Some(msg);
        inp
    };

    let blocked_err = tidb_base::blocked::blocked("D09.14", "locking read");
    let cls_blocked = cmp.classify(&make_1235_input("SELECT 1", blocked_err));
    assert_eq!(cls_blocked.verdict, "unsupported");
    assert_eq!(cls_blocked.blocked_by.as_deref(), Some("D09.14"));

    let t1_err = dbterror::ClassOptimizer
        .new_std(errno::ErrNotSupportedYet)
        .gen_with_stack_by_args(go_args!("WINDOW"));
    let cls_t1 = cmp.classify(&make_1235_input("SELECT ROW_NUMBER() OVER ()", t1_err));
    assert_eq!(cls_t1.verdict, "unsupported");

    let d11_err = tidb_sessiontxn::isolation::err_rc_read_check_ts_not_supported();
    let cls_d11 = cmp.classify(&make_1235_input("SELECT 1 FROM t", d11_err));
    assert_eq!(cls_d11.verdict, "unsupported");
    assert_eq!(cls_d11.blocked_by.as_deref(), Some("rc_read_check_ts"));

    // 4) R44 (`tidb_replica_read='learner'`) -> ruled:R44 (NOT swallowed by T1!)
    let r44_err = dbterror::ClassVariable
        .new_std(errno::ErrNotSupportedYet)
        .gen_with_stack_by_args(go_args!(
            "tidb_replica_read='learner' ('learner' is not supported)"
        ));
    let cls_r44 = cmp.classify(&make_1235_input("SELECT 1 FROM t", r44_err));
    assert_eq!(cls_r44.verdict, "ruled:R44");
    assert_eq!(cls_r44.ruling_id.as_deref(), Some("R44"));

    // 4b) Custom rulings.toml: approved ruling suppresses to `ruled:<id>`, pending-owner does NOT.
    let custom_toml = r#"
[[ruling]]
id = "R900"
plane = "rows"
layer = "workload"
stmt = '^SELECT 900'
approver = "zhigang-du"

[[ruling]]
id = "R901"
plane = "rows"
layer = "workload"
stmt = '^SELECT 901'
approver = "pending-owner"
"#;
    let custom_cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig {
        mismatch_buffer: None,
        mismatch_log_path: None,
        rulings: Some(Arc::new(ShadowRulingsMatcher::from_sources(
            custom_toml,
            "",
        ))),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        custom_cmp
            .on_shadow_exec(base_input(
                "SELECT 900",
                exp_1.clone(),
                act_1.clone(),
                Some(Arc::new(PhysicalTableDual::default())),
            ))
            .verdict_label,
        "ruled:R900"
    );
    assert_eq!(
        custom_cmp
            .on_shadow_exec(base_input(
                "SELECT 901",
                exp_1.clone(),
                act_1.clone(),
                Some(Arc::new(PhysicalTableDual::default())),
            ))
            .verdict_label,
        "mismatch_rows"
    );

    // 5) Skipped GC (9006), Schema drift, Schema lag, and ZeroNonKv KV plan divergence
    for (cls, want) in [
        (
            ExternalReadClassification::SkippedGc {
                external_ts: Some(100),
            },
            "skipped_gc",
        ),
        (
            ExternalReadClassification::SkippedSchemaDrift {
                external_ts: 100,
                latest_schema_ts: 200,
                latest_version: 5,
            },
            "skipped_schema_drift",
        ),
        (
            ExternalReadClassification::SkippedSchemaLag {
                external_ts: 500,
                synced_ts: 400,
                err_code: errno::ErrNoSuchTable,
            },
            "skipped_schema_lag",
        ),
        (
            ExternalReadClassification::MismatchPlanKvUnderZeroTs,
            "mismatch_plan_kv_under_zero_ts",
        ),
    ] {
        let mut inp = base_input("SELECT 1 FROM t", exp_1.clone(), act_1.clone(), None);
        inp.external_report.as_mut().unwrap().classification = cls;
        assert_eq!(cmp.on_shadow_exec(inp).verdict_label, want);
    }

    // 6) UnpinnedFresh (u64::MAX) -> match_unpinned / mismatch_unpinned_maxts
    let mut unpinned_match = base_input(
        "SELECT 1 FROM t",
        exp_1.clone(),
        exp_1.clone(),
        Some(make_table_reader_plan(true)),
    );
    unpinned_match.header.flags = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    unpinned_match.header.read_ts = u64::MAX;
    unpinned_match.header.external_read_ts = ExternalReadTs::UnpinnedFresh;
    unpinned_match.header.ts_source = ShadowTsSource::UnpinnedFresh;
    assert_eq!(
        cmp.on_shadow_exec(unpinned_match).verdict_label,
        "match_unpinned"
    );

    let mut unpinned_diff = base_input(
        "SELECT 1 FROM t",
        exp_1,
        act_1,
        Some(make_table_reader_plan(true)),
    );
    unpinned_diff.header.flags = SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;
    unpinned_diff.header.read_ts = u64::MAX;
    unpinned_diff.header.external_read_ts = ExternalReadTs::UnpinnedFresh;
    unpinned_diff.header.ts_source = ShadowTsSource::UnpinnedFresh;
    assert_eq!(
        cmp.on_shadow_exec(unpinned_diff).verdict_label,
        "mismatch_unpinned_maxts"
    );
}

#[test]
fn streaming_row_order_monitor_catches_violation_beyond_sample_cap() {
    // Build a PhysicalProjection(PhysicalSort(TableReader)) where sort column `val` is at index 1
    // (no PK, so TiedOrderBy), and verify `extract_streaming_sort_keys` + `RowOrderMonitor` check
    // ALL 20 rows (well past the 5-row sample cap) in O(1) memory!
    let sort = make_sort_plan(2, 1, false, false);
    let mut proj = PhysicalProjection::default();
    proj.sp.base.children = vec![sort];
    // Reorder columns in Projection: output col 0 = val (uid 2), output col 1 = id (uid 1).
    proj.exprs = vec![
        Arc::new(Expr::Column(make_col(2, 1, mysql::TypeLonglong))),
        Arc::new(Expr::Column(make_col(1, 0, mysql::TypeLonglong))),
    ]
    .into();
    let proj_ref: PhysicalPlanRef = Arc::new(proj);
    let keys = extract_streaming_sort_keys(proj_ref.as_dyn()).expect("sort keys projected");
    assert_eq!(keys.len(), 1);
    assert!(!keys[0].desc);

    let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(Vec::new());
    let type_ctx = tidb_expression::context::type_ctx(eval_ctx.as_ref());
    let fts = vec![
        new_field_type(mysql::TypeLonglong),
        new_field_type(mysql::TypeLonglong),
    ];

    // Case A: 20 strictly monotonic rows (with ties) -> order_checked = true, order_violated = false.
    let mut chk_ok = tidb_chunk::chunk::new_chunk_with_capacity(&fts, 20);
    for i in 0..20i64 {
        chk_ok.append_int64(0, i / 2); // val: 0,0,1,1,...,9,9
        chk_ok.append_int64(1, i); // id
    }
    let mut mon_ok = RowOrderMonitor::new(keys.clone());
    for i in 0..chk_ok.num_rows() {
        mon_ok.observe_row(chk_ok.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_ok.is_checked());
    assert!(!mon_ok.is_violated());
    assert_eq!(mon_ok.first_violation_row(), None);

    // Case B: 20 rows monotonic through row #14, then row #15 drops from 7 -> 3 (well past 5-row sample cap!).
    let mut chk_bad = tidb_chunk::chunk::new_chunk_with_capacity(&fts, 20);
    for i in 0..20i64 {
        let val = if i == 15 { 3 } else { i / 2 };
        chk_bad.append_int64(0, val);
        chk_bad.append_int64(1, i);
    }
    let mut mon_bad = RowOrderMonitor::new(keys);
    for i in 0..chk_bad.num_rows() {
        mon_bad.observe_row(chk_bad.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_bad.is_checked());
    assert!(mon_bad.is_violated());
    assert_eq!(mon_bad.first_violation_row(), Some(15));

    // Case C: DESC ordering with NULLs (NULL sorts last in DESC, i.e., `10, 5, NULL` is valid;
    // `NULL, 5` violates DESC!).
    let desc_keys = vec![SortKeyItem {
        expr: Arc::new(Expr::Column(make_col(2, 0, mysql::TypeLonglong))),
        desc: true,
    }];
    let mut chk_desc_ok = tidb_chunk::chunk::new_chunk_with_capacity(&fts, 3);
    chk_desc_ok.append_int64(0, 10);
    chk_desc_ok.append_int64(1, 1);
    chk_desc_ok.append_int64(0, 5);
    chk_desc_ok.append_int64(1, 2);
    chk_desc_ok.append_null(0);
    chk_desc_ok.append_int64(1, 3);
    let mut mon_desc = RowOrderMonitor::new(desc_keys.clone());
    for i in 0..chk_desc_ok.num_rows() {
        mon_desc.observe_row(chk_desc_ok.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(!mon_desc.is_violated());

    let mut chk_desc_bad = tidb_chunk::chunk::new_chunk_with_capacity(&fts, 2);
    chk_desc_bad.append_null(0);
    chk_desc_bad.append_int64(1, 1);
    chk_desc_bad.append_int64(0, 5);
    chk_desc_bad.append_int64(1, 2);
    let mut mon_desc_bad = RowOrderMonitor::new(desc_keys);
    for i in 0..chk_desc_bad.num_rows() {
        mon_desc_bad.observe_row(chk_desc_bad.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_desc_bad.is_violated());
    assert_eq!(mon_desc_bad.first_violation_row(), Some(1));
}

#[test]
fn jsonl_ring_buffer_redaction_http_and_prometheus_metrics() {
    let dir = std::env::temp_dir().join(format!(
        "tidb-rs-shadow-compare-test-{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let log_path = dir.join("mismatches.jsonl");
    let _ = std::fs::remove_file(&log_path);

    let buf = Arc::new(ShadowMismatchBuffer::new(3));
    let cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig {
        mismatch_buffer: Some(Arc::clone(&buf)),
        mismatch_log_path: Some(log_path.clone()),
        ..Default::default()
    })
    .unwrap();

    let exp = digest_of_rows(b"c", &[b"secret-val"], 0);
    let act = digest_of_rows(b"c", &[b"other-val"], 0);

    // 1) Redaction ON: SQL literals, bound params, and sample rows MUST be redacted.
    let mut inp_redacted = base_input(
        "SELECT val FROM t WHERE secret = 'super-secret-token'",
        exp.clone(),
        act.clone(),
        Some(make_table_reader_plan(true)),
    );
    inp_redacted.redact_mode = "ON".to_owned();
    inp_redacted.param_types = vec![mysql::TypeString, 0];
    inp_redacted.bound_params_redacted = vec!["my-secret-param".to_owned()];
    inp_redacted.sample_rows = vec![b"sensitive-customer-row".to_vec()];
    assert_eq!(
        cmp.on_shadow_exec(inp_redacted).verdict_label,
        "mismatch_rows"
    );

    // 2) Push 3 more distinct records so ring buffer (capacity=3) evicts the oldest entry.
    for i in 1..=3u64 {
        let mut inp = base_input(
            &format!("SELECT {i} FROM t"),
            exp.clone(),
            act.clone(),
            Some(make_table_reader_plan(true)),
        );
        inp.conn_id = 100 + i;
        inp.header.read_ts = 500 + i;
        assert_eq!(cmp.on_shadow_exec(inp).verdict_label, "mismatch_rows");
    }

    // 3) Check ring buffer eviction & GET /shadow/mismatches?limit=2 JSON helper.
    assert_eq!(buf.len(), 3);
    let body_lim2 = shadow_mismatches_json(Some(&buf), Some("limit=2"));
    let parsed: serde_json::Value = serde_json::from_str(&body_lim2).expect("valid JSON");
    assert_eq!(parsed["count"], 2);
    assert_eq!(parsed["capacity"], 3);
    assert_eq!(parsed["records"][0]["conn_id"], 102);
    assert_eq!(parsed["records"][1]["conn_id"], 103);
    assert_eq!(parsed["records"][1]["read_ts"], 503);
    assert_eq!(parsed["records"][1]["rs_explain_brief"], "TableReader");

    // Disabled buffer returns empty JSON cleanly.
    let body_none = shadow_mismatches_json(None, None);
    let parsed_none: serde_json::Value = serde_json::from_str(&body_none).unwrap();
    assert_eq!(parsed_none["count"], 0);
    assert_eq!(parsed_none["capacity"], 0);

    // 4) Check JSONL file contains all 4 lines, and line 0 is strictly redacted!
    let jsonl = std::fs::read_to_string(&log_path).expect("read jsonl");
    let lines: Vec<&str> = jsonl.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(
        !lines[0].contains("super-secret-token"),
        "redacted JSONL must not leak SQL literal: {}",
        lines[0]
    );
    assert!(
        !lines[0].contains("my-secret-param"),
        "redacted JSONL must not leak bound param: {}",
        lines[0]
    );
    assert!(
        !lines[0].contains("sensitive-customer-row"),
        "redacted JSONL must not leak sample row: {}",
        lines[0]
    );
    let rec0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(rec0["bound_params_redacted"][0], "?");
    assert!(
        rec0["rs_sample_rows"][0]
            .as_str()
            .unwrap()
            .starts_with("<redacted ")
    );

    // 5) Check Prometheus exposition exposes tidbrs_shadow_* metrics.
    let blocked_err = tidb_base::blocked::blocked("D09.1", "test");
    let mut unsup = base_input(
        "SELECT 1",
        exp,
        WireDigest {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_ERR,
            err_code: errno::ErrNotSupportedYet,
            sql_state: *b"42000",
            err_msg_digest: digest_error_message(&blocked_err.get_msg()),
            ..WireDigest::default()
        },
        None,
    );
    unsup.actual_err = Some(blocked_err);
    assert_eq!(cmp.on_shadow_exec(unsup).verdict_label, "unsupported");

    let metrics_text = tidb_metrics::gather_text();
    assert!(metrics_text.contains(r#"tidbrs_shadow_compare_total{verdict="mismatch_rows"}"#));
    assert!(metrics_text.contains(r#"tidbrs_shadow_unsupported_total{block="D09.1"}"#));
    assert!(metrics_text.contains("tidbrs_shadow_compare_duration_seconds_count"));

    let _ = std::fs::remove_file(&log_path);
    let _ = std::fs::remove_dir(&dir);
}

// ---------------------------------------------------------------------------
// End-to-end ClientConn test: streaming RowOrderMonitor inside write_chunks_with_cancel
// ---------------------------------------------------------------------------

struct DummyGlobalVars;
impl GlobalVarAccessor for DummyGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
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

struct DummyResponse;
impl Response for DummyResponse {
    fn next<'a>(
        &'a mut self,
        _: &'a Context,
    ) -> KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
        Box::pin(async { Ok(None) })
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

struct DummyClient;
impl Client for DummyClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<Box<dyn Any + Send + Sync>>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        Box::new(DummyResponse)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        true
    }
}

struct DummySnapshot;
impl Getter for DummySnapshot {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl Retriever for DummySnapshot {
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
impl BatchGetter for DummySnapshot {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Snapshot for DummySnapshot {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct DummyTxn(u64);
impl Getter for DummyTxn {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl Retriever for DummyTxn {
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
impl BatchGetter for DummyTxn {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Transaction for DummyTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        format!("txn {}", self.0)
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        self.0
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::new(DummySnapshot)
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct DummyStore;
impl tidb_sessiontxn::sctx::Oracle for DummyStore {
    fn get_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(1000) })
    }
    fn get_low_resolution_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(1000) })
    }
}
impl Storage for DummyStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Ok(Box::new(DummyTxn(1000)) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(DummySnapshot)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(DummyClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "dummy".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 1000 }) })
    }
    fn name(&self) -> String {
        "dummy".to_owned()
    }
    fn describe(&self) -> String {
        "dummy".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct ScriptedRowsResultSet {
    rows: Vec<(i64, i64)>,
    emitted: bool,
    cols: Vec<Info>,
    closed: bool,
}

#[async_trait]
impl ResultSet for ScriptedRowsResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(tidb_chunk::chunk::new_chunk_with_capacity(
            &[
                new_field_type(mysql::TypeLonglong),
                new_field_type(mysql::TypeLonglong),
            ],
            32,
        ))
    }
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.emitted {
            return Ok(());
        }
        self.emitted = true;
        for &(id, val) in &self.rows {
            req.append_int64(0, id);
            req.append_int64(1, val);
        }
        Ok(())
    }
    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }
    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        Ok(())
    }
    fn is_closed(&self) -> bool {
        self.closed
    }
    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.cols)
    }
    fn field_types(
        &mut self,
        _ctx: &dyn QueryCtx,
    ) -> Result<Vec<tidb_parser::types::FieldType>, Error> {
        Ok(vec![
            new_field_type(mysql::TypeLonglong),
            new_field_type(mysql::TypeLonglong),
        ])
    }
}

#[tokio::test]
async fn write_chunks_with_cancel_streams_order_monitor_across_twenty_rows() {
    // Directly exercise `ClientConn::write_result_set` with `DigestPacketSink` and a 20-row
    // `ScriptedRowsResultSet` under a non-unique `PhysicalSort` (ORDER BY col1 ASC) where row #15
    // breaks monotonicity — proving `write_chunks_with_cancel` wires `RowOrderMonitor` end-to-end!
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let store = Arc::new(DummyStore);
    let gvars: GlobalVarsFactory = Arc::new(|| Box::new(DummyGlobalVars));
    let driver = Arc::new(TiDBDriver::new(
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn tidb_sessiontxn::sctx::Oracle>,
        gvars,
    ));
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        ServerSessionManager::new_simple(),
        None,
    );
    server.set_shadow_exec_config(ShadowExecConfig {
        enabled: true,
        schema_wait_timeout: Duration::ZERO,
    });
    let mut ctx = driver
        .open_ctx(9, cap, mysql::DefaultCollationID as u8, "", None)
        .await
        .unwrap();

    // Seed `last_executed_plan` with a non-unique `PhysicalSort` on column 1 (`val ASC`).
    let sort_plan = make_sort_plan(2, 1, false, false);
    ctx.as_tidb_session_mut()
        .unwrap()
        .set_last_executed_plan_for_test(Some(Arc::clone(&sort_plan)));

    let (server_io, mut _client_io) = tokio::io::duplex(64 * 1024);
    let brc = BufferedReadConn::new(Box::new(server_io));
    let mut cc = ClientConn::with_server(9, Arc::clone(&server), brc);
    cc.set_capability(cap);
    cc.set_ctx(Some(ctx));

    let cols = vec![
        Info {
            name: "id".to_owned(),
            tp: mysql::TypeLonglong,
            ..Info::default()
        },
        Info {
            name: "val".to_owned(),
            tp: mysql::TypeLonglong,
            ..Info::default()
        },
    ];
    let mut bad_rows: Vec<(i64, i64)> = (0..20).map(|i| (i, i / 2)).collect();
    bad_rows[15].1 = 1; // Out-of-order jump at row 15 (> 5-row sample cap!).

    let mut rs = ScriptedRowsResultSet {
        rows: bad_rows,
        emitted: false,
        cols,
        closed: false,
    };
    cc.set_shadow_sink(Some(DigestPacketSink::new(SHADOW_PROTO_MODE_TEXT)));
    let (_retryable, res) = cc.write_result_set(&mut rs, false, 0, 1024, None).await;
    res.expect("write_result_set succeeds into DigestPacketSink");
    let out = cc.take_shadow_sink().unwrap().finalize();
    assert!(
        out.order_checked,
        "write_chunks_with_cancel must attach RowOrderMonitor"
    );
    assert!(
        out.order_violated,
        "row #15 violation must be caught past 5-row sample cap"
    );
    assert_eq!(out.first_order_violation_row, Some(15));
    assert_eq!(out.digest.row_count, 20);
    assert_eq!(out.sample_rows.len(), 5, "sample_rows stays bounded at 5");
}

// ---------------------------------------------------------------------------
// Real-planner end-to-end tests: keep-order readers, unique keys without BuildKeySolver,
// PK-ordered LIMIT, global tidb_redact_log hydration, both_error vs schema lag, and rotation.
// ---------------------------------------------------------------------------

async fn make_o1_infoschema() -> tidb_sessiontxn::sctx::InfoSchemaRef {
    // Table `o1(id INT PRIMARY KEY, k INT KEY, s VARCHAR(32), f DOUBLE, u INT UNIQUE NULL, nn INT NOT NULL UNIQUE)`
    let mut id_ft = new_field_type(mysql::TypeLong);
    id_ft.add_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let id_col = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        state: StatePublic,
        field_type: id_ft,
        ..Default::default()
    });
    let k_col = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("k"),
        offset: 1,
        state: StatePublic,
        field_type: new_field_type(mysql::TypeLong),
        ..Default::default()
    });
    let s_col = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("s"),
        offset: 2,
        state: StatePublic,
        field_type: new_field_type(mysql::TypeVarchar),
        ..Default::default()
    });
    let f_col = Arc::new(ColumnInfo {
        id: 4,
        name: CIStr::new("f"),
        offset: 3,
        state: StatePublic,
        field_type: new_field_type(mysql::TypeDouble),
        ..Default::default()
    });
    let u_col = Arc::new(ColumnInfo {
        id: 5,
        name: CIStr::new("u"),
        offset: 4,
        state: StatePublic,
        field_type: new_field_type(mysql::TypeLong), // nullable UNIQUE
        ..Default::default()
    });
    let mut nn_ft = new_field_type(mysql::TypeLong);
    nn_ft.add_flag(mysql::NotNullFlag | mysql::UniqueKeyFlag);
    let nn_col = Arc::new(ColumnInfo {
        id: 6,
        name: CIStr::new("nn"),
        offset: 5,
        state: StatePublic,
        field_type: nn_ft,
        ..Default::default()
    });

    let idx_k = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_k"),
        table: CIStr::new("o1"),
        state: StatePublic,
        unique: false,
        primary: false,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: -1,
            use_changing_type: false,
        }]),
        ..Default::default()
    });
    let idx_u = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("idx_u"),
        table: CIStr::new("o1"),
        state: StatePublic,
        unique: true,
        primary: false,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("u"),
            offset: 4,
            length: -1,
            use_changing_type: false,
        }]),
        ..Default::default()
    });
    let idx_nn = Arc::new(IndexInfo {
        id: 3,
        name: CIStr::new("idx_nn"),
        table: CIStr::new("o1"),
        state: StatePublic,
        unique: true,
        primary: false,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("nn"),
            offset: 5,
            length: -1,
            use_changing_type: false,
        }]),
        ..Default::default()
    });

    let tbl = TableInfo {
        id: 200,
        name: CIStr::new("o1"),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(vec![id_col, k_col, s_col, f_col, u_col, nn_col]),
        indices: Some(vec![idx_k, idx_u, idx_nn]),
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(tbl)]);

    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    Arc::new(builder.build(u64::MAX).await)
}

struct ConfigurableGlobalVars {
    redact_log: String,
}
impl GlobalVarAccessor for ConfigurableGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        if name.eq_ignore_ascii_case("tidb_redact_log") {
            return Ok(self.redact_log.clone());
        }
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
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

async fn compile_real_plan(ctx: &mut Box<dyn QueryCtx>, sql: &str) -> PhysicalPlanRef {
    let se = ctx.as_tidb_session_mut().expect("TiDB session");
    let stmt = tidb_parser::Parser::new()
        .parse(sql, &tidb_parser::ParseOptions::default())
        .expect("parse SQL")
        .stmts
        .pop()
        .expect("single stmt");
    let _ = se.execute_stmt(stmt, sql).await;
    se.take_last_executed_plan()
        .unwrap_or_else(|| panic!("expected compiled PhysicalPlan for `{sql}`"))
}

#[tokio::test]
async fn real_planner_keep_order_readers_unique_sort_keys_and_pk_limit() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let store = Arc::new(DummyStore);
    let gvars: GlobalVarsFactory = Arc::new(|| Box::new(DummyGlobalVars));
    let is = make_o1_infoschema().await;
    let driver = TiDBDriver::new(
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn tidb_sessiontxn::sctx::Oracle>,
        gvars,
    )
    .with_info_schema(is);
    let mut ctx = driver
        .open_ctx(11, cap, mysql::DefaultCollationID as u8, "test", None)
        .await
        .unwrap();
    ctx.as_tidb_session_mut().unwrap().vars_mut().current_db = "test".to_owned();

    let cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig::default()).unwrap();
    let exp_asc = digest_of_rows(b"c", &[b"1,a", b"2,b"], 0);
    let act_desc = digest_of_rows(b"c", &[b"2,b", b"1,a"], 0);
    let exp_disjoint = digest_of_rows(b"c", &[b"56", b"57", b"58", b"59", b"60"], 0);
    let act_disjoint = digest_of_rows(b"c", &[b"1", b"2", b"3", b"4", b"5"], 0);

    // 1) Keep-order TableReader / IndexReader on PK, NOT NULL unique, and (k, pk) -> StrictOrdered -> mismatch_order!
    for sql in [
        "SELECT id FROM o1 ORDER BY id",
        "SELECT id, k FROM o1 ORDER BY id",
        "SELECT nn FROM o1 ORDER BY nn",
        "SELECT id, k FROM o1 ORDER BY k, id",
        "SELECT id, s FROM o1 ORDER BY s, id",
    ] {
        let plan = compile_real_plan(&mut ctx, sql).await;
        let analysis = analyze_physical_plan(plan.as_dyn(), sql);
        assert_eq!(
            analysis.order_mode,
            PlanOrderMode::StrictOrdered,
            "sql=`{sql}` plan=`{}` must be StrictOrdered",
            analysis.explain_brief
        );
        let res = cmp.on_shadow_exec(base_input(
            sql,
            exp_asc.clone(),
            act_desc.clone(),
            Some(plan),
        ));
        assert_eq!(
            res.verdict_label, "mismatch_order",
            "reversed `{sql}` must classify as mismatch_order, not match or tie_or_order_diff"
        );
    }

    // 2) Keep-order IndexReader on nullable unique (`u`) and non-unique (`k`):
    //    TiedOrderBy + extract_streaming_sort_keys extracts the index key so reversed output -> mismatch_order!
    for sql in [
        "SELECT id, u FROM o1 ORDER BY u",
        "SELECT id, k FROM o1 ORDER BY k",
    ] {
        let plan = compile_real_plan(&mut ctx, sql).await;
        let analysis = analyze_physical_plan(plan.as_dyn(), sql);
        assert_eq!(
            analysis.order_mode,
            PlanOrderMode::TiedOrderBy,
            "sql=`{sql}` plan=`{}` must be TiedOrderBy",
            analysis.explain_brief
        );
        let sort_keys = extract_streaming_sort_keys(plan.as_dyn()).unwrap_or_else(|| {
            panic!(
                "expected streaming sort keys for `{sql}` ({})",
                analysis.explain_brief
            )
        });
        assert!(!sort_keys.is_empty());

        let mut reversed_violated = base_input(
            sql,
            exp_asc.clone(),
            act_desc.clone(),
            Some(Arc::clone(&plan)),
        );
        reversed_violated.order_checked = true;
        reversed_violated.order_violated = true;
        reversed_violated.first_order_violation_row = Some(1);
        assert_eq!(
            cmp.on_shadow_exec(reversed_violated).verdict_label,
            "mismatch_order",
            "reversed `{sql}` with RowOrderMonitor violation must classify as mismatch_order"
        );

        let mut tie_only = base_input(sql, exp_asc.clone(), act_desc.clone(), Some(plan));
        tie_only.order_checked = true;
        tie_only.order_violated = false;
        assert_eq!(
            cmp.on_shadow_exec(tie_only).verdict_label,
            "tie_or_order_diff",
            "monotonic ties on `{sql}` must classify as tie_or_order_diff"
        );
    }

    // 3) PK / NOT NULL unique ORDER BY + LIMIT -> StrictOrdered & deterministic limit -> mismatch_rows (NOT nondeterministic_limit)!
    for sql in [
        "SELECT id FROM o1 ORDER BY id LIMIT 5",
        "SELECT nn FROM o1 ORDER BY nn LIMIT 5",
    ] {
        let plan = compile_real_plan(&mut ctx, sql).await;
        let analysis = analyze_physical_plan(plan.as_dyn(), sql);
        assert_eq!(
            analysis.order_mode,
            PlanOrderMode::StrictOrdered,
            "sql=`{sql}` plan=`{}` must be StrictOrdered",
            analysis.explain_brief
        );
        assert!(
            !analysis.has_nondeterministic_limit,
            "sql=`{sql}` plan=`{}` must NOT be marked nondeterministic_limit",
            analysis.explain_brief
        );
        let res = cmp.on_shadow_exec(base_input(
            sql,
            exp_disjoint.clone(),
            act_disjoint.clone(),
            Some(plan),
        ));
        assert_eq!(
            res.verdict_label, "mismatch_rows",
            "disjoint rows on `{sql}` must classify as mismatch_rows"
        );
    }

    // 4) Non-unique ORDER BY + LIMIT -> nondeterministic_limit when row count matches.
    let sql_nd = "SELECT id, s FROM o1 ORDER BY s LIMIT 5";
    let plan_nd = compile_real_plan(&mut ctx, sql_nd).await;
    let analysis_nd = analyze_physical_plan(plan_nd.as_dyn(), sql_nd);
    assert!(analysis_nd.has_nondeterministic_limit);
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            sql_nd,
            exp_disjoint,
            act_disjoint,
            Some(plan_nd),
        ))
        .verdict_label,
        "nondeterministic_limit"
    );
}

#[tokio::test]
async fn real_session_honors_global_tidb_redact_log_in_shadow_records() {
    for mode in ["ON", "MARKER"] {
        let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
        let store = Arc::new(DummyStore);
        let mode_owned = mode.to_owned();
        let gvars: GlobalVarsFactory = Arc::new(move || {
            Box::new(ConfigurableGlobalVars {
                redact_log: mode_owned.clone(),
            })
        });
        let driver = Arc::new(TiDBDriver::new(
            Arc::clone(&store) as Arc<dyn Storage>,
            Arc::clone(&store) as Arc<dyn tidb_sessiontxn::sctx::Oracle>,
            gvars,
        ));
        let buf = Arc::new(ShadowMismatchBuffer::new(16));
        let cmp = Arc::new(
            PlanAwareShadowComparator::new(ShadowComparatorConfig {
                mismatch_buffer: Some(Arc::clone(&buf)),
                mismatch_log_path: None,
                ..Default::default()
            })
            .unwrap(),
        );
        let server = Server::new(
            Arc::clone(&driver) as Arc<dyn IDriver>,
            ServerSessionManager::new_simple(),
            None,
        );
        server.set_shadow_exec_config(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        });
        server.set_shadow_compare_handler(Some(cmp));

        let ctx = driver
            .open_ctx(12, cap, mysql::DefaultCollationID as u8, "", None)
            .await
            .unwrap();
        let (server_io, mut _client_io) = tokio::io::duplex(64 * 1024);
        let brc = BufferedReadConn::new(Box::new(server_io));
        let mut cc = ClientConn::with_server(12, Arc::clone(&server), brc);
        cc.set_capability(cap);
        cc.set_ctx(Some(ctx));

        // Send a real COM_SHADOW_EXEC whose expected digest intentionally mismatches SELECT 'top-secret-42'.
        let hdr = ShadowEnvelopeHeader {
            spec_version: SHADOW_ENVELOPE_VERSION,
            flags: 0,
            read_ts: 0,
            external_read_ts: ExternalReadTs::ZeroNonKv,
            ts_source: ShadowTsSource::LastQueryInfo,
            expected: digest_of_rows(b"wrong_col", &[b"different"], 0),
            inner_cmd: mysql::ComQuery,
        };
        let pkt = hdr.encode_packet(b"SELECT 'top-secret-42'");
        cc.dispatch(&pkt).await.expect("dispatch COM_SHADOW_EXEC");

        let recs = buf.snapshot(10);
        assert_eq!(recs.len(), 1, "mode={mode}: mismatch must be recorded");
        let rec = &recs[0];
        if mode == "ON" {
            assert!(
                !rec.raw_sql_redacted.contains("top-secret-42"),
                "ON mode must redact SQL literal: {}",
                rec.raw_sql_redacted
            );
        } else {
            assert!(
                rec.raw_sql_redacted.contains('‹') && rec.raw_sql_redacted.contains('›'),
                "MARKER mode must wrap SQL literal in redaction markers: {}",
                rec.raw_sql_redacted
            );
        }
        if mode == "ON" {
            assert!(
                rec.rs_sample_rows
                    .iter()
                    .all(|r| r.starts_with("<redacted ")),
                "mode={mode}: sample rows must be redacted, got {:?}",
                rec.rs_sample_rows
            );
        } else {
            assert!(
                rec.rs_sample_rows
                    .iter()
                    .all(|r| r.starts_with('‹') && r.ends_with('›')),
                "MARKER mode: sample rows must be marker-wrapped, got {:?}",
                rec.rs_sample_rows
            );
        }
    }

    // Also verify process-wide `redact_log_enabled_store("ON" / "MARKER")` (R1 global atomic)
    // redacts records on a fresh connection even when `GlobalVarAccessor` returns `"OFF"` and
    // `vars.enable_redact_log` was never mutated!
    struct ResetRedactGuard;
    impl Drop for ResetRedactGuard {
        fn drop(&mut self) {
            tidb_base::errors::redact_log_enabled_store("OFF");
        }
    }
    let _reset = ResetRedactGuard;
    for mode in ["ON", "MARKER"] {
        tidb_base::errors::redact_log_enabled_store(mode);
        let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
        let store = Arc::new(DummyStore);
        let gvars: GlobalVarsFactory = Arc::new(|| Box::new(DummyGlobalVars));
        let driver = Arc::new(TiDBDriver::new(
            Arc::clone(&store) as Arc<dyn Storage>,
            Arc::clone(&store) as Arc<dyn tidb_sessiontxn::sctx::Oracle>,
            gvars,
        ));
        let buf = Arc::new(ShadowMismatchBuffer::new(16));
        let cmp = Arc::new(
            PlanAwareShadowComparator::new(ShadowComparatorConfig {
                mismatch_buffer: Some(Arc::clone(&buf)),
                mismatch_log_path: None,
                ..Default::default()
            })
            .unwrap(),
        );
        let server = Server::new(
            Arc::clone(&driver) as Arc<dyn IDriver>,
            ServerSessionManager::new_simple(),
            None,
        );
        server.set_shadow_exec_config(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        });
        server.set_shadow_compare_handler(Some(cmp));

        let ctx = driver
            .open_ctx(13, cap, mysql::DefaultCollationID as u8, "", None)
            .await
            .unwrap();
        assert_eq!(ctx.enable_redact_log(), "OFF");
        let (server_io, mut _client_io) = tokio::io::duplex(64 * 1024);
        let brc = BufferedReadConn::new(Box::new(server_io));
        let mut cc = ClientConn::with_server(13, Arc::clone(&server), brc);
        cc.set_capability(cap);
        cc.set_ctx(Some(ctx));

        let hdr = ShadowEnvelopeHeader {
            spec_version: SHADOW_ENVELOPE_VERSION,
            flags: 0,
            read_ts: 0,
            external_read_ts: ExternalReadTs::ZeroNonKv,
            ts_source: ShadowTsSource::LastQueryInfo,
            expected: digest_of_rows(b"wrong_col", &[b"different"], 0),
            inner_cmd: mysql::ComQuery,
        };
        cc.dispatch(&hdr.encode_packet(b"SELECT 'atomic-secret-99'"))
            .await
            .expect("dispatch COM_SHADOW_EXEC");

        let recs = buf.snapshot(10);
        assert_eq!(recs.len(), 1);
        if mode == "ON" {
            assert!(!recs[0].raw_sql_redacted.contains("atomic-secret-99"));
        } else {
            assert!(
                recs[0].raw_sql_redacted.contains('‹')
                    && recs[0].raw_sql_redacted.contains('›')
                    && recs[0].raw_sql_redacted.contains("atomic-secret-99"),
                "expected MARKER-wrapped SQL, got {}",
                recs[0].raw_sql_redacted
            );
        }
    }
    tidb_base::errors::redact_log_enabled_store("OFF");

    // Verify `build_compare_record` honors MARKER on `bound_params_redacted` (`‹...›`).
    let mut marker_inp = base_input(
        "SELECT ?",
        digest_of_rows(b"c", &[b"a"], 0),
        digest_of_rows(b"c", &[b"b"], 0),
        None,
    );
    marker_inp.redact_mode = "MARKER".to_owned();
    marker_inp.bound_params_redacted = vec!["secret-param".to_owned()];
    marker_inp.sample_rows = vec![b"row-secret".to_vec()];
    let cmp_marker = PlanAwareShadowComparator::new(ShadowComparatorConfig {
        mismatch_buffer: Some(Arc::new(ShadowMismatchBuffer::new(4))),
        mismatch_log_path: None,
        ..Default::default()
    })
    .unwrap();
    cmp_marker.on_shadow_exec(marker_inp);
    let mrec = &cmp_marker.mismatch_buffer().unwrap().snapshot(1)[0];
    assert_eq!(
        mrec.bound_params_redacted,
        vec!["‹secret-param›".to_owned()]
    );
    assert_eq!(mrec.rs_sample_rows, vec!["‹row-secret›".to_owned()]);
}

#[test]
fn row_order_monitor_aligns_null_json_and_enum_set_ordinals_with_sort_exec() {
    let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(Vec::new());
    let type_ctx = tidb_expression::context::type_ctx(eval_ctx.as_ref());

    // 1) JSON + NULL: SortExec orders `NULL < JSON` (whereas Datum::compare returned +1).
    let json_ft = new_field_type(mysql::TypeJSON);
    let json_key = vec![SortKeyItem {
        expr: Arc::new(Expr::Column(make_col(1, 0, mysql::TypeJSON))),
        desc: false,
    }];
    let j1 = tidb_types::json::parse_binary_json_from_string(br#"{"a":1}"#).unwrap();
    let j2 = tidb_types::json::parse_binary_json_from_string(br#"{"a":2}"#).unwrap();
    let mut chk_json_ok =
        tidb_chunk::chunk::new_chunk_with_capacity(std::slice::from_ref(&json_ft), 3);
    chk_json_ok.append_null(0);
    chk_json_ok.append_json(0, &j1);
    chk_json_ok.append_json(0, &j2);
    let mut mon_json_ok = RowOrderMonitor::new(json_key.clone());
    for i in 0..chk_json_ok.num_rows() {
        mon_json_ok.observe_row(chk_json_ok.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_json_ok.is_checked());
    assert!(
        !mon_json_ok.is_violated(),
        "[NULL, {{\"a\":1}}, {{\"a\":2}}] is valid ASC under SortExec"
    );

    let mut chk_json_bad = tidb_chunk::chunk::new_chunk_with_capacity(&[json_ft], 2);
    chk_json_bad.append_json(0, &j1);
    chk_json_bad.append_null(0);
    let mut mon_json_bad = RowOrderMonitor::new(json_key);
    for i in 0..chk_json_bad.num_rows() {
        mon_json_bad.observe_row(chk_json_bad.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_json_bad.is_checked());
    assert!(
        mon_json_bad.is_violated(),
        "[{{\"a\":1}}, NULL] violates ASC under SortExec"
    );
    assert_eq!(mon_json_bad.first_violation_row(), Some(1));

    // 2) ENUM('z', 'a'): ordinal 1 ('z') < ordinal 2 ('a') in SortExec, opposite of lexicographic!
    let mut enum_ft = new_field_type(mysql::TypeEnum);
    enum_ft.set_elems(Some(vec![b"z".to_vec(), b"a".to_vec()]));
    let enum_key = vec![SortKeyItem {
        expr: Arc::new(Expr::Column(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(enum_ft.clone()),
            ..Column::default()
        })),
        desc: false,
    }];
    let e_z = tidb_types::enum_type::Enum {
        name: b"z".to_vec(),
        value: 1,
    };
    let e_a = tidb_types::enum_type::Enum {
        name: b"a".to_vec(),
        value: 2,
    };
    let mut chk_enum_ok =
        tidb_chunk::chunk::new_chunk_with_capacity(std::slice::from_ref(&enum_ft), 2);
    chk_enum_ok.append_enum(0, &e_z);
    chk_enum_ok.append_enum(0, &e_a);
    let mut mon_enum_ok = RowOrderMonitor::new(enum_key.clone());
    for i in 0..chk_enum_ok.num_rows() {
        mon_enum_ok.observe_row(chk_enum_ok.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_enum_ok.is_checked());
    assert!(
        !mon_enum_ok.is_violated(),
        "ENUM('z', 'a') ordinal order [1='z', 2='a'] is valid ASC"
    );

    let mut chk_enum_bad = tidb_chunk::chunk::new_chunk_with_capacity(&[enum_ft], 2);
    chk_enum_bad.append_enum(0, &e_a);
    chk_enum_bad.append_enum(0, &e_z);
    let mut mon_enum_bad = RowOrderMonitor::new(enum_key);
    for i in 0..chk_enum_bad.num_rows() {
        mon_enum_bad.observe_row(chk_enum_bad.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_enum_bad.is_checked());
    assert!(
        mon_enum_bad.is_violated(),
        "ENUM('z', 'a') [2='a', 1='z'] violates ASC ordinal order"
    );

    // 3) SET('z', 'a'): bitmask 1 ('z') < bitmask 2 ('a') in SortExec.
    let mut set_ft = new_field_type(mysql::TypeSet);
    set_ft.set_elems(Some(vec![b"z".to_vec(), b"a".to_vec()]));
    let set_key = vec![SortKeyItem {
        expr: Arc::new(Expr::Column(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(set_ft.clone()),
            ..Column::default()
        })),
        desc: false,
    }];
    let s_z = tidb_types::set_type::Set {
        name: b"z".to_vec(),
        value: 1,
    };
    let s_a = tidb_types::set_type::Set {
        name: b"a".to_vec(),
        value: 2,
    };
    let mut chk_set_ok = tidb_chunk::chunk::new_chunk_with_capacity(&[set_ft], 2);
    chk_set_ok.append_set(0, &s_z);
    chk_set_ok.append_set(0, &s_a);
    let mut mon_set_ok = RowOrderMonitor::new(set_key);
    for i in 0..chk_set_ok.num_rows() {
        mon_set_ok.observe_row(chk_set_ok.get_row(i), eval_ctx.as_ref(), &type_ctx);
    }
    assert!(mon_set_ok.is_checked());
    assert!(!mon_set_ok.is_violated());
}

#[test]
fn tied_order_unchecked_topn_order_violation_and_builtin_rulings_r29_r37() {
    let cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig::default()).unwrap();
    let exp_asc = digest_of_rows(b"c", &[b"1,a", b"2,b"], 0);
    let act_desc = digest_of_rows(b"c", &[b"2,b", b"1,a"], 0);

    // 1) B1.2: TiedOrderBy when `order_checked == false` (e.g., unprojected ORDER BY key or eval failure)
    //    MUST fail strictly to `mismatch_order`, NOT `tie_or_order_diff` (`result-comparison.md` §2.1/§2.3).
    let non_uniq_sort = make_sort_plan(2, 1, false, false);
    let mut unchecked_inp = base_input(
        "SELECT id FROM t ORDER BY val",
        exp_asc.clone(),
        act_desc.clone(),
        Some(non_uniq_sort),
    );
    unchecked_inp.order_checked = false;
    unchecked_inp.order_violated = false;
    assert_eq!(
        cmp.on_shadow_exec(unchecked_inp).verdict_label,
        "mismatch_order"
    );

    // 1b) Projection over multi-key Sort where a trailing sort key (`k2`, uid 3) is unprojected:
    //     `extract_streaming_sort_keys` MUST return `None` (never truncate to `[k1]`), so
    //     `classify` fails strictly to `mismatch_order` rather than `tie_or_order_diff`.
    let mut sort_multi = PhysicalSort::default();
    sort_multi.base.children = vec![make_table_reader_plan(false)];
    sort_multi.by_items = vec![
        ByItems {
            expr: Arc::new(Expr::Column(make_col(2, 1, mysql::TypeLonglong))),
            desc: false,
        },
        ByItems {
            expr: Arc::new(Expr::Column(make_col(3, 2, mysql::TypeLonglong))),
            desc: false,
        },
    ];
    let mut proj_partial = PhysicalProjection::default();
    proj_partial.sp.base.children = vec![Arc::new(sort_multi)];
    proj_partial.exprs = vec![
        Arc::new(Expr::Column(make_col(2, 1, mysql::TypeLonglong))),
        Arc::new(Expr::Column(make_col(1, 0, mysql::TypeLonglong))),
    ]
    .into();
    let proj_partial_ref: PhysicalPlanRef = Arc::new(proj_partial);
    assert!(
        extract_streaming_sort_keys(proj_partial_ref.as_dyn()).is_none(),
        "partial projection dropping trailing sort key must disable streaming order check"
    );
    let mut partial_inp = base_input(
        "SELECT k1, id FROM t ORDER BY k1, k2",
        exp_asc.clone(),
        act_desc.clone(),
        Some(proj_partial_ref),
    );
    partial_inp.order_checked = false;
    partial_inp.order_violated = false;
    assert_eq!(
        cmp.on_shadow_exec(partial_inp).verdict_label,
        "mismatch_order"
    );

    // 2) B1.3: Non-unique TopN returning same multiset in violated order -> `mismatch_order` (NOT `match`!).
    let non_uniq_topn = make_topn_plan(2, 1, false);
    assert!(
        extract_streaming_sort_keys(non_uniq_topn.as_dyn()).is_some(),
        "PhysicalTopN must expose streaming sort keys for RowOrderMonitor"
    );
    let mut topn_violated = base_input(
        "SELECT id, val FROM t ORDER BY val LIMIT 5",
        exp_asc.clone(),
        act_desc,
        Some(non_uniq_topn),
    );
    topn_violated.order_checked = true;
    topn_violated.order_violated = true;
    assert_eq!(
        cmp.on_shadow_exec(topn_violated).verdict_label,
        "mismatch_order"
    );

    // 3) Built-in rulings R29 (1142/1143 privilege denial) and R37 (1690 BIGINT overflow).
    let err_1142 = WireDigest {
        proto_mode: SHADOW_PROTO_MODE_TEXT,
        result_kind: SHADOW_RESULT_KIND_ERR,
        err_code: errno::ErrTableaccessDenied,
        sql_state: *b"42000",
        err_msg_digest: digest_error_message(
            b"SELECT command denied to user 'u'@'%' for table 't'",
        ),
        ..WireDigest::default()
    };
    let mut inp_r29 = base_input("SELECT 1 FROM t", exp_asc.clone(), err_1142, None);
    inp_r29.actual_err_msg = Some(b"SELECT command denied to user 'u'@'%' for table 't'".to_vec());
    assert_eq!(cmp.on_shadow_exec(inp_r29).verdict_label, "ruled:R29");

    let err_1690 = WireDigest {
        proto_mode: SHADOW_PROTO_MODE_TEXT,
        result_kind: SHADOW_RESULT_KIND_ERR,
        err_code: errno::ErrDataOutOfRange,
        sql_state: *b"22003",
        err_msg_digest: digest_error_message(
            b"BIGINT value is out of range in '(0 - -9223372036854775808)'",
        ),
        ..WireDigest::default()
    };
    let mut inp_r37 = base_input(
        "SELECT 0 - CAST(-9223372036854775808 AS SIGNED)",
        exp_asc,
        err_1690,
        None,
    );
    inp_r37.actual_err_msg =
        Some(b"BIGINT value is out of range in '(0 - -9223372036854775808)'".to_vec());
    assert_eq!(cmp.on_shadow_exec(inp_r37).verdict_label, "ruled:R37");

    // 3b) Binary `SELECT ?, id FROM o1 WHERE id = ?` MUST NOT suppress real row, row-count, or
    //     column mismatches under a wire-digest R19/R20 shortcut.
    let bin_sql = "SELECT ?, id FROM o1 WHERE id = ?";
    let bin_exp_row = WireDigest {
        proto_mode: tidb_server::shadow::SHADOW_PROTO_MODE_BINARY,
        ..digest_of_rows(b"col_pair", &[b"p,1"], 0)
    };
    let bin_act_wrong_row = WireDigest {
        proto_mode: tidb_server::shadow::SHADOW_PROTO_MODE_BINARY,
        ..digest_of_rows(b"col_pair", &[b"p,2"], 0)
    };
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            bin_sql,
            bin_exp_row.clone(),
            bin_act_wrong_row,
            None
        ))
        .verdict_label,
        "mismatch_rows"
    );

    let bin_act_wrong_count = WireDigest {
        proto_mode: tidb_server::shadow::SHADOW_PROTO_MODE_BINARY,
        ..digest_of_rows(b"col_pair", &[b"p,1", b"p,2"], 0)
    };
    assert_eq!(
        cmp.on_shadow_exec(base_input(
            bin_sql,
            bin_exp_row.clone(),
            bin_act_wrong_count,
            None
        ))
        .verdict_label,
        "mismatch_rows"
    );

    let bin_act_wrong_col = WireDigest {
        proto_mode: tidb_server::shadow::SHADOW_PROTO_MODE_BINARY,
        ..digest_of_rows(b"col_pair_extra", &[b"p,1"], 0)
    };
    assert_eq!(
        cmp.on_shadow_exec(base_input(bin_sql, bin_exp_row, bin_act_wrong_col, None))
            .verdict_label,
        "mismatch_cols"
    );

    // 4) M2: IS_FREE_LOCK / IS_USED_LOCK classified as nondeterministic_func.
    let exp_1 = digest_of_rows(b"c", &[b"1"], 0);
    let act_1 = digest_of_rows(b"c", &[b"0"], 0);
    for sql in ["SELECT IS_FREE_LOCK('k')", "SELECT IS_USED_LOCK('k')"] {
        assert_eq!(
            cmp.on_shadow_exec(base_input(
                sql,
                exp_1.clone(),
                act_1.clone(),
                Some(Arc::new(PhysicalTableDual::default())),
            ))
            .verdict_label,
            "nondeterministic_func",
            "sql={sql}"
        );
    }
}

#[test]
fn both_error_precedes_skipped_schema_lag_and_jsonl_rotates_with_match_sampling() {
    let dir =
        std::env::temp_dir().join(format!("tidb-rs-shadow-rotate-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let log_path = dir.join("mismatches.jsonl");

    // 1) Identical 1146 error on Go and tidb-rs MUST classify as `both_error`, even when
    //    `external_report` tagged `SkippedSchemaLag` (e.g. under `--shadow-schema-wait-timeout=0s`).
    let cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig {
        mismatch_buffer: Some(Arc::new(ShadowMismatchBuffer::new(16))),
        mismatch_log_path: Some(log_path.clone()),
        mismatch_log_max_bytes: 600,
        mismatch_log_max_backups: 2,
        match_sample_permille: 500, // sample 50% of matches into JSONL only
        rulings: None,
    })
    .unwrap();

    let err_1146 = WireDigest {
        proto_mode: SHADOW_PROTO_MODE_TEXT,
        result_kind: SHADOW_RESULT_KIND_ERR,
        err_code: errno::ErrNoSuchTable,
        sql_state: *b"42S02",
        err_msg_digest: digest_error_message(b"Table 'test.nosuch' doesn't exist"),
        ..WireDigest::default()
    };
    let mut both_err_lag = base_input("SELECT * FROM nosuch", err_1146.clone(), err_1146, None);
    both_err_lag
        .external_report
        .as_mut()
        .unwrap()
        .classification = ExternalReadClassification::SkippedSchemaLag {
        external_ts: 500,
        synced_ts: 400,
        err_code: errno::ErrNoSuchTable,
    };
    assert_eq!(cmp.on_shadow_exec(both_err_lag).verdict_label, "both_error");

    // 2) Write enough mismatch records to force multiple rotations (> 2 backups), verifying bounded
    //    backup count (`.1` and `.2` exist, `.3` never exists).
    let exp = digest_of_rows(b"c", &[b"a"], 0);
    let act = digest_of_rows(b"c", &[b"b"], 0);
    for i in 0..10u64 {
        let mut inp = base_input(
            &format!("SELECT {i} FROM t"),
            exp.clone(),
            act.clone(),
            Some(make_table_reader_plan(true)),
        );
        inp.conn_id = i;
        assert_eq!(cmp.on_shadow_exec(inp).verdict_label, "mismatch_rows");
    }
    assert!(log_path.exists(), "active JSONL file must exist");
    assert!(
        dir.join("mismatches.jsonl.1").exists(),
        "rotation must produce .1 backup"
    );
    assert!(
        dir.join("mismatches.jsonl.2").exists(),
        "rotation must produce .2 backup"
    );
    assert!(
        !dir.join("mismatches.jsonl.3").exists(),
        "max_backups=2 must prevent .3 from existing"
    );

    // 3) Verify match_sample_permille records sampled matches in JSONL without polluting ring buffer.
    let buf_before = cmp.mismatch_buffer().unwrap().len();
    let sample_dir = dir.join("sample");
    std::fs::create_dir_all(&sample_dir).unwrap();
    let sample_path = sample_dir.join("sample.jsonl");
    let sample_cmp = PlanAwareShadowComparator::new(ShadowComparatorConfig {
        mismatch_buffer: Some(Arc::new(ShadowMismatchBuffer::new(16))),
        mismatch_log_path: Some(sample_path.clone()),
        mismatch_log_max_bytes: 0,
        mismatch_log_max_backups: 0,
        match_sample_permille: 500,
        rulings: None,
    })
    .unwrap();
    for _ in 0..4 {
        assert_eq!(
            sample_cmp
                .on_shadow_exec(base_input(
                    "SELECT 1",
                    exp.clone(),
                    exp.clone(),
                    Some(make_table_reader_plan(true)),
                ))
                .verdict_label,
            "match"
        );
    }
    assert_eq!(
        sample_cmp.mismatch_buffer().unwrap().len(),
        0,
        "sampled matches must never pollute mismatch ring buffer"
    );
    let sampled_lines: Vec<String> = std::fs::read_to_string(&sample_path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        sampled_lines.len(),
        4,
        "500 permille samples seq 0..500 out of each 1000 (first 4 match seqs 0,1,2,3)"
    );
    assert_eq!(cmp.mismatch_buffer().unwrap().len(), buf_before);

    let _ = std::fs::remove_dir_all(&dir);
}
