//! Unit tests for the D00.1 part 1 functions the govec `stmtctx` domain exempts: process-wide
//! counters, opaque `any` values and the wall clock (see govec/domains/stmtctx_pending.go).

use std::any::Any;
use std::sync::Arc;

use tidb_base::contextutil::gen_context_id;
use tidb_sessionctx::stmtctx::{self, allocate_task_id};

#[test]
fn ids_are_unique_and_increasing() {
    let a = gen_context_id();
    let b = gen_context_id();
    assert!(b > a);
    let sc1 = stmtctx::new_stmt_ctx();
    let mut sc2 = stmtctx::new_stmt_ctx();
    assert!(sc2.ctx_id() > sc1.ctx_id());
    // Reset gives a new context ID (Go: `ctxID: contextutil.GenContextID()`).
    let before = sc2.ctx_id();
    assert!(sc2.reset());
    assert!(sc2.ctx_id() > before);
    let t1 = allocate_task_id();
    let t2 = allocate_task_id();
    assert_eq!(t2, t1 + 1);
}

#[test]
fn opaque_values() {
    let mut sc = stmtctx::new_stmt_ctx();
    assert!(sc.get_plan().is_none() && sc.get_flat_plan().is_none());
    sc.set_plan(Some(Arc::new(7i64)));
    sc.set_flat_plan(Some(Arc::new("flat")));
    assert_eq!(sc.get_plan().unwrap().downcast_ref::<i64>(), Some(&7));
    assert_eq!(
        sc.get_flat_plan().unwrap().downcast_ref::<&str>(),
        Some(&"flat")
    );
    // The cached contexts are created once (sync.Once).
    let mut calls = 0;
    let a = sc.get_or_init_ranger_ctx_from_cache(|| {
        calls += 1;
        Arc::new(1u8) as Arc<dyn Any + Send + Sync>
    });
    let b = sc.get_or_init_ranger_ctx_from_cache(|| {
        calls += 1;
        Arc::new(2u8) as Arc<dyn Any + Send + Sync>
    });
    assert_eq!(calls, 1);
    assert!(Arc::ptr_eq(&a, &b));
    let c = sc.get_or_init_build_pb_ctx_from_cache(|| Arc::new(3u8));
    assert_eq!(c.downcast_ref::<u8>(), Some(&3));
}

#[test]
fn lock_wait_start_time_is_set_once() {
    let sc = stmtctx::new_stmt_ctx();
    let t1 = sc.get_lock_wait_start_time();
    assert!(t1 > 0);
    assert_eq!(sc.get_lock_wait_start_time(), t1);
}

#[test]
fn statement_context_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<stmtctx::StatementContext>();
}

/// D00.1 part 1 review (tidb-rs #65): copies of the type context, the error context and the
/// warning appender taken before the handler is replaced and the context is reset still write
/// to the new handler (Go hands out the statement context itself as the appender).
#[test]
fn old_copies_write_to_the_new_handler_after_reset() {
    use tidb_base::contextutil::{WarnAppender, WarnHandlerExtRef, new_static_warn_handler};

    let mut sc = stmtctx::new_stmt_ctx();
    let (tc, ec, app) = (sc.type_ctx(), sc.err_ctx(), sc.warn_appender());
    let old: WarnHandlerExtRef = sc.warn_handler();

    let h2: WarnHandlerExtRef = Arc::new(new_static_warn_handler(0));
    sc.set_warn_handler(Arc::clone(&h2));
    assert!(sc.reset());

    tc.append_warning(tidb_base::errors::new("via type ctx"));
    ec.append_warning(tidb_base::errors::new("via err ctx"));
    app.append_warning(tidb_base::errors::new("via appender"));

    assert_eq!(h2.warning_count(), 3);
    assert_eq!(sc.warning_count(), 3);
    assert_eq!(old.warning_count(), 0);
    let msgs: Vec<_> = h2
        .copy_warnings(Vec::new())
        .iter()
        .map(|w| String::from_utf8(w.err.error()).unwrap())
        .collect();
    assert_eq!(msgs, ["via type ctx", "via err ctx", "via appender"]);
}

#[test]
fn used_stats_info_explain_slow_log_and_reset() {
    use std::collections::BTreeMap;
    use tidb_model::{ColumnInfo, IndexInfo, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::stmtctx::UsedStatsInfoForTable;

    let mut sc = stmtctx::new_stmt_ctx();
    assert!(sc.get_used_stats_info(false).is_none());
    assert_eq!(sc.recorded_stats_load_status_cnt(), 0);

    let used = sc.get_used_stats_info(true).unwrap();
    assert!(used.keys().is_empty());
    assert!(used.values().is_empty());

    // 1. Pseudo stats (version == 0)
    let pseudo = UsedStatsInfoForTable {
        name: "t_pseudo".to_string(),
        version: 0,
        realtime_count: 10000,
        modify_count: 0,
        ..Default::default()
    };
    assert_eq!(pseudo.format_for_explain(), "stats:pseudo");
    let mut slow = Vec::new();
    pseudo.write_to_slow_log(&mut slow);
    assert_eq!(String::from_utf8(slow).unwrap(), "t_pseudo:pseudo[10000;0]");

    // 2. Full-loaded stats (version > 0, no non-full-load items)
    let full = UsedStatsInfoForTable {
        name: "t_full".to_string(),
        version: 450000000,
        realtime_count: 500,
        modify_count: 12,
        ..Default::default()
    };
    assert_eq!(full.format_for_explain(), "");
    let mut slow = Vec::new();
    full.write_to_slow_log(&mut slow);
    assert_eq!(String::from_utf8(slow).unwrap(), "t_full:450000000[500;12]");

    // 3. Partial stats with > 3 items across indexes and columns (tests truncation & slow log)
    let tbl_info = TableInfo {
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("b"),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 3,
                name: CIStr::new("c"),
                ..Default::default()
            }),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 10,
                name: CIStr::new("idx_a"),
                ..Default::default()
            }),
            Arc::new(IndexInfo {
                id: 11,
                name: CIStr::new("idx_b"),
                ..Default::default()
            }),
        ]),
        ..Default::default()
    };
    let mut col_status = BTreeMap::new();
    col_status.insert(1, "unInitialized".to_string());
    col_status.insert(2, "allEvicted".to_string());
    col_status.insert(3, "allEvicted".to_string());
    let mut idx_status = BTreeMap::new();
    idx_status.insert(10, "allEvicted".to_string());
    idx_status.insert(11, "unInitialized".to_string());

    let partial = UsedStatsInfoForTable {
        name: "t_part".to_string(),
        tbl_info: Some(Arc::new(tbl_info)),
        version: 99,
        realtime_count: 1234,
        modify_count: 56,
        column_stats_load_status: col_status,
        index_stats_load_status: idx_status,
        col_and_idx_status: None,
    };
    // Indexes come first (idx_a, idx_b), then columns (a), leaving b and c in "(more: 2 allEvicted)".
    assert_eq!(
        partial.format_for_explain(),
        "stats:partial[idx_a:allEvicted, idx_b:unInitialized, a:unInitialized...(more: 2 allEvicted)]"
    );
    let mut slow = Vec::new();
    partial.write_to_slow_log(&mut slow);
    assert_eq!(
        String::from_utf8(slow).unwrap(),
        "t_part:99[1234;56][idx_a:allEvicted,idx_b:unInitialized][a:unInitialized,b:allEvicted,c:allEvicted]"
    );

    // 4. RecordUsedInfo / GetUsedInfo / Keys / Values / RecordedStatsLoadStatusCnt / Reset
    used.record_used_info(100, Arc::new(std::sync::Mutex::new(pseudo)));
    used.record_used_info(200, Arc::new(std::sync::Mutex::new(partial)));
    assert_eq!(used.keys(), vec![100, 200]);
    assert_eq!(used.values().len(), 2);
    assert!(used.get_used_info(100).is_some());
    assert!(used.get_used_info(999).is_none());
    assert_eq!(sc.recorded_stats_load_status_cnt(), 5);

    assert!(sc.reset());
    assert!(sc.get_used_stats_info(false).is_none());
    assert_eq!(sc.recorded_stats_load_status_cnt(), 0);
}

/// SQLDigest is computed once from OriginalSQL (sync.Once); InitSQLDigest only takes effect
/// before it; ResetSQLDigest always replaces it; SetPlanDigest ignores a nil digest; Reset
/// clears both.
#[test]
fn sql_and_plan_digests() {
    let mut sc = stmtctx::new_stmt_ctx();
    sc.original_sql = "SELECT * FROM t WHERE a = 1".to_owned();
    let (n, d) = sc.sql_digest();
    assert_eq!(n, "select * from `t` where `a` = ?");
    assert_eq!(*d, tidb_parser::digest_normalized(n));
    // Already computed: InitSQLDigest and a changed OriginalSQL do not change it.
    sc.init_sql_digest("x".to_owned(), tidb_parser::digest_normalized("x"));
    sc.original_sql = "SELECT 2".to_owned();
    assert_eq!(sc.sql_digest().0, "select * from `t` where `a` = ?");
    sc.reset_sql_digest("SELECT 2");
    assert_eq!(sc.sql_digest().0, "select ?");

    // InitSQLDigest before the first SQLDigest wins.
    let mut sc2 = stmtctx::new_stmt_ctx();
    sc2.original_sql = "SELECT 3".to_owned();
    sc2.init_sql_digest("init".to_owned(), tidb_parser::digest_normalized("init"));
    assert_eq!(sc2.sql_digest().0, "init");

    assert_eq!(sc.get_plan_digest(), ("", None));
    sc.set_plan_digest("ignored".to_owned(), None);
    assert_eq!(sc.get_plan_digest(), ("", None));
    let pd = tidb_parser::digest_normalized("0\t36\t0\t\n");
    sc.set_plan_digest("0\t36\t0\t\n".to_owned(), Some(pd.clone()));
    assert_eq!(sc.get_plan_digest(), ("0\t36\t0\t\n", Some(&pd)));

    sc.reset();
    assert_eq!(sc.get_plan_digest(), ("", None));
    assert_eq!(sc.sql_digest().0, "");
}

/// GetResourceGroupTagger: the plan digest (nil when not computed) and the SQL digest of a
/// statement with text; the encoded tag carries both, as Go's `EncodeTagWithKey`.
#[test]
fn resource_group_tagger_carries_the_digests() {
    // No text, no plan digest: neither digest is set.
    let sc = stmtctx::new_stmt_ctx();
    let tagger = sc.get_resource_group_tagger();
    assert_eq!(tagger.sql_digest(), None);
    assert_eq!(tagger.plan_digest(), None);

    let mut sc = stmtctx::new_stmt_ctx();
    sc.original_sql = "SELECT a FROM t WHERE b = 1".to_owned();
    let pd = tidb_parser::digest_normalized("0\t36\t0\t\n");
    sc.set_plan_digest("0\t36\t0\t\n".to_owned(), Some(pd.clone()));
    let sd = tidb_parser::digest_normalized("select `a` from `t` where `b` = ?");
    let tagger = sc.get_resource_group_tagger();
    assert_eq!(tagger.sql_digest(), Some(sd.bytes()));
    assert_eq!(tagger.plan_digest(), Some(pd.bytes()));

    // tipb.ResourceGroupTag: sql_digest (field 1), plan_digest (field 2), table_id (field 4,
    // always written).
    let mut want = vec![0x0a, 32];
    want.extend_from_slice(sd.bytes());
    want.extend_from_slice(&[0x12, 32]);
    want.extend_from_slice(pd.bytes());
    want.extend_from_slice(&[0x20, 0]);
    assert_eq!(
        tagger.encode_tag_with_key_parts(
            &[],
            0,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelUnknown
        ),
        want
    );
}

#[test]
fn shared_cells_do_not_leak_into_the_next_statement() {
    let mut sc = stmtctx::new_stmt_ctx();
    // Held by nobody: the same object, emptied.
    sc.set_last_insert_id(5);
    sc.append_table_id(8);
    assert!(sc.reset());
    assert_eq!(sc.last_insert_id(), 0);
    assert!(sc.table_ids().is_empty());
    // Held by an expression context of the last statement: its writes stay with it.
    let held = sc.cells();
    held.set_last_insert_id(6);
    sc.append_table_id(9);
    assert_eq!(sc.last_insert_id(), 6);
    assert!(!held.has_no_table_ids());
    assert!(sc.reset());
    assert!(!Arc::ptr_eq(&held, &sc.cells()));
    assert!(held.has_no_table_ids());
    held.set_last_insert_id(7);
    assert_eq!(sc.last_insert_id(), 0);
}
