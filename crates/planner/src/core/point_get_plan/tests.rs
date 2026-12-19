//! Unit tests of the point get plan: the methods no govec record observes (the fastplan
//! domain's exemptions), the boundary stubs, the row size of the replica read adjuster, and
//! the handle columns of the write path.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_kv::key::{Handle, IntHandle};
use tidb_model::{PartitionDefinition, PartitionInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::datum::Datum;

use super::*;
use crate::core::resolve::new_node_w;

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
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

/// t(a BIGINT PRIMARY KEY, b INT, UNIQUE KEY ub(b)).
const TABLE: &str = r#"{"id":100,"name":{"O":"t","L":"t"},"charset":"utf8mb4","collate":"utf8mb4_bin","pk_is_handle":true,"state":5,"version":5,
"cols":[
 {"id":1,"name":{"O":"a","L":"a"},"offset":0,"type":{"Tp":8,"Flag":3,"Flen":20,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2},
 {"id":2,"name":{"O":"b","L":"b"},"offset":1,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2}],
"index_info":[
 {"id":1,"idx_name":{"O":"ub","L":"ub"},"idx_cols":[{"name":{"O":"b","L":"b"},"offset":1,"length":-1}],"is_unique":true,"state":5}]}"#;

fn table() -> TableInfo {
    let mut t = TableInfo::default();
    t.unmarshal_json(TABLE.as_bytes()).unwrap();
    t
}

fn with_partitions(mut t: TableInfo) -> TableInfo {
    t.partition = Some(Box::new(PartitionInfo {
        type_: tidb_parser::model::PartitionTypeRange,
        expr: "`a`".to_owned(),
        enable: true,
        definitions: Some(vec![
            PartitionDefinition {
                id: 101,
                name: CIStr::new("p0"),
                less_than: Some(vec!["10".to_owned()]),
                ..Default::default()
            },
            PartitionDefinition {
                id: 102,
                name: CIStr::new("P1"),
                less_than: Some(vec!["20".to_owned()]),
                ..Default::default()
            },
        ]),
        ..Default::default()
    }));
    t
}

fn plan_of(t: TableInfo) -> PointGetPlan {
    let t = Arc::new(t);
    let (schema, names, _) =
        build_schema_from_fields(&CIStr::new("test"), &t, &t.name, &[]).unwrap();
    PointGetPlan {
        schema,
        output_names: names,
        tbl_info: t,
        ..PointGetPlan::default()
    }
}

#[test]
fn operator_info() {
    let mut p = plan_of(table());
    assert_eq!(p.operator_info(false, "OFF"), "");
    p.handle = Some(Handle::Int(IntHandle(-1)));
    assert_eq!(p.operator_info(false, "OFF"), "handle:-1");
    assert_eq!(p.operator_info(true, "OFF"), "handle:?");
    assert_eq!(p.operator_info(false, "ON"), "handle:?");
    assert_eq!(p.operator_info(false, "MARKER"), "handle:‹-1›");
    p.unsigned_handle = true;
    assert_eq!(p.operator_info(false, "OFF"), "handle:18446744073709551615");
    p.lock = true;
    assert_eq!(
        p.operator_info(false, "OFF"),
        "handle:18446744073709551615, lock"
    );
    p.handle = None;
    assert_eq!(p.operator_info(false, "OFF"), "lock");
}

#[test]
fn trivial_methods() {
    let mut p = plan_of(table());
    p.set_cost(2.5);
    assert_eq!(p.cost(), 2.5);
    assert!(p.attach2_task().is_none());
    assert!(p.to_pb().unwrap().is_none());
    assert!(p.children().is_empty());
    p.set_children(Vec::new());
    assert!(p.get_child_req_props(0).is_none());
    assert!(p.extract_correlated_cols().is_empty());
    assert_eq!(p.stats_count(), 1.0);
    assert_eq!(
        p.clone_plan().err().unwrap().to_string(),
        "*core.PointGetPlan doesn't support cloning"
    );
    let mut vars = SessionVars::new(Box::new(Acc));
    let ctx = crate::PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
    p.resolve_indices(&ctx).unwrap();
    p.load_table_stats(&ctx).unwrap();
    assert!(
        ctx.vars
            .stmt_ctx()
            .get_used_stats_info(false)
            .and_then(|u| u.get_used_info(p.tbl_info.id))
            .is_some()
    );
    // The fast plan sets no accessCols (Go's nil): the row size is 0.
    assert_eq!(p.get_avg_row_size(ctx.vars), 0.0);
    assert_eq!(p.explain_info(&ctx), "table:t");
    assert_eq!(p.explain_normalized_info(&ctx), "table:t");
}

#[test]
fn prune_partitions_and_explicit_partitions() {
    crate::core::expression_rewriter::register_expression_hooks();
    let mut vars = SessionVars::new(Box::new(Acc));
    let ctx = crate::PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));

    // No partitions: nothing to prune.
    let mut p = plan_of(table());
    assert!(!p.prune_partitions(&ctx, None).unwrap());

    // _tidb_rowid + one explicit partition (a table without a clustered index).
    let mut t = with_partitions(table());
    t.pk_is_handle = false;
    let mut p = plan_of(t);
    p.partition_names = vec![CIStr::new("p1")];
    assert!(!p.prune_partitions(&ctx, None).unwrap());
    assert_eq!(p.partition_idx, Some(1));

    // A global index reads the table ID.
    let t = with_partitions(table());
    let mut p = plan_of(t.clone());
    let mut idx = (*t.indices.as_ref().unwrap()[0]).clone();
    idx.global = true;
    p.index_info = Some(Arc::new(idx));
    assert!(!p.prune_partitions(&ctx, None).unwrap());

    // Pruning by value: handle=15 -> p1 (idx 1), handle=25 -> no match (dual, idx -1).
    let mut p = plan_of(t.clone());
    p.handle = Some(Handle::Int(IntHandle(15)));
    assert!(!p.prune_partitions(&ctx, None).unwrap());
    assert_eq!(p.partition_idx, Some(1));

    // With use_cache=false and partition_idx already set, PrunePartitions is a no-op.
    p.partition_idx = Some(0);
    assert!(!p.prune_partitions(&ctx, None).unwrap());
    assert_eq!(p.partition_idx, Some(0));

    // With use_cache=true, PrunePartitions recomputes partition_idx from the handle.
    let mut state = ctx.vars.stmt_ctx().plan_cache_tracker.save();
    state.use_cache = true;
    ctx.vars.stmt_ctx().plan_cache_tracker.restore(state);
    assert!(!p.prune_partitions(&ctx, None).unwrap());
    assert_eq!(p.partition_idx, Some(1));

    // Out-of-range handle -> TableDual (Ok(true), partition_idx = Some(-1)).
    p.handle = Some(Handle::Int(IntHandle(25)));
    assert!(p.prune_partitions(&ctx, None).unwrap());
    assert_eq!(p.partition_idx, Some(-1));

    // LoadTableStats of no matching partition loads nothing.
    p.load_table_stats(&ctx).unwrap();
    assert!(ctx.vars.stmt_ctx().get_used_stats_info(false).is_none());

    let pi = t.get_partition_info();
    assert!(is_in_explicit_partitions(pi, 1, &[]));
    assert!(is_in_explicit_partitions(pi, 1, &[CIStr::new("p1")]));
    assert!(!is_in_explicit_partitions(pi, 0, &[CIStr::new("p1")]));
    assert!(!is_in_explicit_partitions(pi, -1, &[CIStr::new("p0")]));
    assert!(!is_in_explicit_partitions(pi, 2, &[CIStr::new("p0")]));
    assert!(!is_in_explicit_partitions(None, 0, &[CIStr::new("p0")]));
    assert_eq!(
        get_hash_or_key_partition_column_name(&ctx, &t).unwrap(),
        None
    );
    struct SingleTableIS(Arc<TableInfo>);
    impl crate::core::plan_cache_utils::InfoSchemaLookup for SingleTableIS {
        fn table_by_name(&self, _: &CIStr, _: &CIStr) -> Result<Arc<TableInfo>, Error> {
            Ok(Arc::clone(&self.0))
        }
        fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            Ok((self.0.id == id).then(|| Arc::clone(&self.0)))
        }
        fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
            Some(CIStr::new("test"))
        }
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn snapshot(&self) -> Arc<dyn crate::core::plan_cache_utils::InfoSchemaLookup> {
            Arc::new(SingleTableIS(Arc::clone(&self.0)))
        }
    }
    let mut th = with_partitions(table());
    th.partition.as_mut().unwrap().type_ = tidb_parser::model::PartitionTypeHash;
    th.partition.as_mut().unwrap().num = 2;
    let th_arc = Arc::new(th.clone());
    let mut ctx_hash = crate::PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
    ctx_hash.domain_info_schema = Some(Arc::new(SingleTableIS(th_arc)));
    assert_eq!(
        get_hash_or_key_partition_column_name(&ctx_hash, &th).unwrap(),
        Some(CIStr::new("a"))
    );
    assert_eq!(
        get_hash_or_key_partition_column_name(&ctx_hash, &table()).unwrap(),
        None
    );
}

#[test]
fn handle_cols_of_the_write_path() {
    // Int handle: the schema's column.
    let t = Arc::new(table());
    let mut p = plan_of(table());
    assert!(matches!(
        build_handle_cols("test", &t, &mut p),
        HandleCols::Int(_)
    ));
    assert_eq!(p.schema.len(), 2);

    // _tidb_rowid: appended to the schema and the output names.
    let mut t2 = table();
    t2.pk_is_handle = false;
    let t2 = Arc::new(t2);
    let mut p = plan_of((*t2).clone());
    let HandleCols::Int(_) = build_handle_cols("db", &t2, &mut p) else {
        panic!("int handle cols");
    };
    assert_eq!(p.schema.columns[2].id, tidb_model::ExtraHandleID as i64);
    assert_eq!(p.schema.columns[2].index, 2);
    assert_eq!(p.schema.len(), 3);
    let last = p.output_names.last().unwrap();
    assert_eq!(last.col_name.l, "_tidb_rowid");
    assert_eq!(last.db_name.o, "db");
    assert_eq!(last.tbl_name.l, "t");
}

#[test]
fn point_get_value() {
    let t = table();
    let col = &t.columns.as_ref().unwrap()[1];
    let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    let mut d = Datum::default();
    d.set_string(b"12".to_vec(), "utf8mb4_bin");
    assert_eq!(
        get_point_get_value(&sc, col, &mut d).unwrap().get_int64(),
        12
    );
    d.set_string(b"1x".to_vec(), "utf8mb4_bin");
    assert!(get_point_get_value(&sc, col, &mut d).is_none());
    let mut d = Datum::default();
    d.set_float64(1.5);
    assert!(get_point_get_value(&sc, col, &mut d).is_none());
}

/// The statements that stop at a boundary stub before any vector could compare them.
#[test]
fn try_fast_plan_write_path_and_subqueries() {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    let expr_ctx: tidb_sessionctx::exprctx::ExprContextRef = es::new_expr_context(Vec::new());
    for (sql, block) in [
        ("update t set b = 1 where a = 1", Some("X")),
        ("delete from t where a = 1", Some("X")),
        ("select 1", None),
    ] {
        let mut stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap();
        let node = new_node_w(&mut stmt);
        let mut ctx = PlanCtx::new(&mut vars, Arc::clone(&expr_ctx));
        let res = try_fast_plan(&mut ctx, &node);
        match block {
            Some(b) => assert_eq!(blocked_by(&res.err().unwrap()), Some(b), "{sql}"),
            None => assert!(res.unwrap().is_none(), "{sql}"),
        }
    }
    let e = Expr::default();
    assert_eq!(
        blocked_by(&is_expr_has_sub_query(&e).unwrap_err()),
        Some("X")
    );
}

/// `IsPointGetWithPKOrUniqueKeyByAutoCommit` on a point get (the arm VS1-11 ports).
#[test]
fn point_get_by_auto_commit() {
    use crate::core::common_plans::is_point_get_with_pk_or_unique_key_by_auto_commit as f;
    let mut vars = SessionVars::new(Box::new(Acc));
    let t = table();
    let mut p = plan_of(t.clone());
    p.handle = Some(Handle::Int(IntHandle(1)));
    assert!(f(&vars, &p).unwrap());
    // A unique index needs a second read.
    p.index_info = Some(Arc::clone(&t.indices.as_ref().unwrap()[0]));
    assert!(!f(&vars, &p).unwrap());
    // The primary key of a clustered table does not.
    let mut idx = (*t.indices.as_ref().unwrap()[0]).clone();
    idx.primary = true;
    let mut ct = t.clone();
    ct.is_common_handle = true;
    let mut p = plan_of(ct.clone());
    p.index_info = Some(Arc::new(idx));
    assert!(f(&vars, &p).unwrap());
    // A cached table.
    ct.table_cache_status_type = tidb_model::TableCacheStatusEnable;
    let mut p2 = plan_of(ct);
    p2.index_info = p.index_info.clone();
    assert!(!f(&vars, &p2).unwrap());
    // Not autocommit.
    vars.set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false);
    assert!(!f(&vars, &p).unwrap());
}

/// `getNameValuePairs` on `col = ?` / `? = col`: the parameter's value (read through the
/// expression context, as `ParamMarkerExpression` + `Eval`) gives the same pair as a literal
/// would, and the pair keeps the constant; a NULL parameter gives no pair; a value beyond
/// the column's type is the TableDual shape (Go's `ErrOverflow` branch).
#[test]
fn name_value_pairs_of_a_parameter_marker() {
    let t = table();
    let tbl_name = CIStr::new("t");
    let pairs_of = |sql: &str, param: Datum| {
        let mut vars = SessionVars::new(Box::new(Acc));
        let eval = es::new_eval_context(vec![es::with_param_list(&[param])]);
        let expr_ctx: tidb_sessionctx::exprctx::ExprContextRef =
            es::new_expr_context(vec![es::with_eval_ctx(eval)]);
        let ctx = PlanCtx::new(&mut vars, expr_ctx);
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap();
        let Stmt::Select(sel) = &stmt else {
            panic!("{sql}")
        };
        get_name_value_pairs(&ctx, &t, &tbl_name, Vec::new(), sel.where_.as_ref()).unwrap()
    };
    let mut five = Datum::default();
    five.set_int64(5);
    for sql in [
        "select a from t where a = ?",
        "select a from t where ? = a",
        "select a from t where b = ?",
    ] {
        let (pairs, dual) = pairs_of(sql, five.clone());
        let pairs = pairs.expect(sql);
        assert!(!dual, "{sql}");
        assert_eq!(pairs.len(), 1, "{sql}");
        assert_eq!(pairs[0].value.get_int64(), 5, "{sql}");
        let con = pairs[0].con.as_ref().expect("the parameter's constant");
        assert_eq!(con.value.get_int64(), 5, "{sql}");
    }
    // A literal keeps no constant.
    let (pairs, _) = pairs_of("select a from t where a = 5", five.clone());
    assert!(pairs.unwrap()[0].con.is_none());
    // NULL: no point get.
    let (pairs, dual) = pairs_of("select a from t where a = ?", Datum::default());
    assert!(pairs.is_none() && !dual);
    // b is INT: 2^31 overflows it (Go's ErrOverflow branch, a TableDual).
    let mut big = Datum::default();
    big.set_int64(1 << 31);
    let (pairs, dual) = pairs_of("select a from t where b = ?", big);
    assert!(pairs.is_some() && dual);
}

fn batch_of(t: TableInfo) -> BatchPointGetPlan {
    let t = Arc::new(t);
    let (schema, names, _) =
        build_schema_from_fields(&CIStr::new("test"), &t, &t.name, &[]).unwrap();
    BatchPointGetPlan {
        schema,
        names,
        tbl_info: t,
        ..BatchPointGetPlan::default()
    }
}

fn prune(p: &BatchPointGetPlan) -> Result<(BatchPointGetValues, bool), Error> {
    crate::core::expression_rewriter::register_expression_hooks();
    let mut vars = SessionVars::new(Box::new(Acc));
    let ctx = crate::PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
    p.prune_partitions_and_values(&ctx, None)
}

#[test]
fn batch_trivial_methods() {
    let mut p = batch_of(table());
    p.set_cost(1.5);
    assert_eq!(p.cost(), 1.5);
    assert!(p.attach2_task().is_none());
    assert!(p.to_pb().unwrap().is_none());
    assert!(p.children().is_empty());
    assert!(p.get_child_req_props(0).is_none());
    assert!(p.extract_correlated_cols().is_empty());
    assert_eq!(
        p.clone_plan().err().unwrap().to_string(),
        "*core.BatchPointGetPlan doesn't support cloning"
    );
    let vars = SessionVars::new(Box::new(Acc));
    assert_eq!(p.get_avg_row_size(&vars), 0.0);
}

/// `GetAvgRowSize` of the point gets (plan_cost_ver1.go:1138-1147, 1186-1195), the row size of
/// the closest-adaptive replica read adjuster: an empty `accessCols` (the fast plan) is 0, a
/// table read is `GetTableAvgRowSize(TiKV, handle in cols)`, an index read
/// `GetIndexAvgRowSize(unique)`. With the pseudo statistics every column counts 8 bytes: the
/// table read adds the record key (19) less the row id (8), the index read the index key
/// prefix (19) and one byte more for a non-unique index.
#[test]
fn avg_row_size_of_the_point_gets() {
    let vars = SessionVars::new(Box::new(Acc));
    let tbl = table();
    let hist_coll = Arc::new(tidb_statistics::pseudo_table(&tbl, false, false).hist_coll);
    let stats = Some(Arc::new(crate::property::stats_info::StatsInfo {
        row_count: 1.0,
        hist_coll: Some(hist_coll),
        ..Default::default()
    }));

    let mut p = plan_of(tbl.clone());
    p.base.plan.set_stats(stats.clone());
    assert_eq!(p.get_avg_row_size(&vars), 0.0);
    p.access_cols = p.schema.columns.clone();
    assert_eq!(p.access_cols.len(), 2);
    // Pseudo stats: 8 bytes plus a 1-byte flag per column; the table path adds the record key
    // (19) minus the row id (8), the index path adds the index key prefix (19) and `_` (1) when
    // the index is not unique.
    assert_eq!(p.get_avg_row_size(&vars), 9.0 * 2.0 + 19.0 - 8.0);
    let mut idx = (**p.tbl_info.indices.as_ref().unwrap().first().unwrap()).clone();
    p.index_info = Some(Arc::new(idx.clone()));
    assert_eq!(p.get_avg_row_size(&vars), 9.0 * 2.0 + 19.0);
    idx.unique = false;
    p.index_info = Some(Arc::new(idx.clone()));
    assert_eq!(p.get_avg_row_size(&vars), 9.0 * 2.0 + 19.0 + 1.0);

    let mut b = batch_of(tbl);
    b.base.plan.set_stats(stats);
    assert_eq!(b.get_avg_row_size(&vars), 0.0);
    b.access_cols = b.schema.columns[..1].to_vec();
    assert_eq!(b.get_avg_row_size(&vars), 9.0 + 19.0 - 8.0);
    b.index_info = Some(Arc::new(idx));
    assert_eq!(b.get_avg_row_size(&vars), 9.0 + 19.0 + 1.0);
}

/// The operator info of a batch point get, Go's text: the handles (unless read through an
/// index), keep order, desc, and `lock` for `SELECT ... FOR UPDATE` in a transaction (Go
/// v8.5.8 explains `SELECT id FROM k WHERE id IN (3, 1, 9, 3) FOR UPDATE` in a pessimistic
/// transaction as `handle:[3 1 9], keep order:false, desc:false, lock`).
#[test]
fn batch_operator_info() {
    let t = table();
    let mut p = batch_of(t.clone());
    p.handles = [3, 1, 9]
        .into_iter()
        .map(|h| Handle::Int(IntHandle(h)))
        .collect();
    assert_eq!(
        p.operator_info(false, "OFF"),
        "handle:[3 1 9], keep order:false, desc:false"
    );
    assert_eq!(
        p.operator_info(true, "OFF"),
        "handle:?, keep order:false, desc:false"
    );
    p.lock = true;
    assert_eq!(
        p.operator_info(false, "OFF"),
        "handle:[3 1 9], keep order:false, desc:false, lock"
    );
    assert_eq!(
        p.operator_info(true, "OFF"),
        "handle:?, keep order:false, desc:false, lock"
    );
    p.keep_order = true;
    p.desc = true;
    p.index_info = Some(Arc::clone(&t.indices.as_ref().unwrap()[0]));
    assert_eq!(
        p.operator_info(false, "OFF"),
        "keep order:true, desc:true, lock"
    );
}

/// `tidb_redact_log` redacts the handles of a batch point get in its explain text (the plan
/// EXPLAIN, the slow log and the statement summary show), as it already does for a point get:
/// `ON` writes `?` per handle, `MARKER` wraps each handle in `‹›`, `OFF` keeps them. The
/// normalized text never shows handles. Go v8.5.8 writes the raw handles in every mode; the
/// redaction is the later upstream fix `61069`.
#[test]
fn batch_explain_info_redacts_handles() {
    let mut p = batch_of(table());
    p.handles = [1001, 1002]
        .into_iter()
        .map(|h| Handle::Int(IntHandle(h)))
        .collect();
    let mut vars = SessionVars::new(Box::new(Acc));
    for (mode, want) in [
        ("ON", "table:t, handle:[? ?], keep order:false, desc:false"),
        (
            "MARKER",
            "table:t, handle:[‹1001› ‹1002›], keep order:false, desc:false",
        ),
        (
            "OFF",
            "table:t, handle:[1001 1002], keep order:false, desc:false",
        ),
    ] {
        vars.enable_redact_log = mode.to_owned();
        let ctx = crate::PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
        assert_eq!(p.explain_info(&ctx), want, "tidb_redact_log={mode}");
        assert_eq!(
            p.explain_normalized_info(&ctx),
            "table:t, handle:?, keep order:false, desc:false",
            "tidb_redact_log={mode}"
        );
    }
}

/// EXPLAIN shows the handles the executor build leaves in the plan: Go v8.5.8 explains
/// `SELECT * FROM t WHERE a IN (3, 1, 9, 3)` as `handle:[3 1 9]` (its `buildExplain` builds
/// the target plan, and `PrunePartitionsAndValues` writes the de-duplicated handles). The
/// writes go into a copy: a plan shared with someone else (the plan cache) keeps its handles.
#[test]
fn explain_shows_the_deduplicated_handles_of_the_build() {
    let mut p = batch_of(table());
    p.handles = [3, 1, 9, 3]
        .into_iter()
        .map(|h| Handle::Int(IntHandle(h)))
        .collect();
    let shared: PhysicalPlanRef = Arc::new(p);
    let mut explain = crate::core::common_plans::Explain {
        target_plan: Some(Arc::clone(&shared)),
        ..Default::default()
    };
    let mut vars = SessionVars::new(Box::new(Acc));
    let ctx = crate::PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
    explain.apply_target_build_writes(&ctx).unwrap();
    let written = explain.target_plan.as_ref().unwrap();
    let bpg = written
        .as_any()
        .downcast_ref::<BatchPointGetPlan>()
        .unwrap();
    assert_eq!(
        bpg.operator_info(false, "OFF"),
        "handle:[3 1 9], keep order:false, desc:false"
    );
    assert!(!Arc::ptr_eq(written, &shared));
    let orig = shared.as_any().downcast_ref::<BatchPointGetPlan>().unwrap();
    assert_eq!(
        orig.operator_info(false, "OFF"),
        "handle:[3 1 9 3], keep order:false, desc:false"
    );
}

#[test]
fn batch_prune_deduplicates_handles() {
    let mut p = batch_of(table());
    p.handles = [3, 1, 3, 2, 1]
        .into_iter()
        .map(|h| Handle::Int(IntHandle(h)))
        .collect();
    let (out, dual) = prune(&p).unwrap();
    assert!(!dual);
    let got: Vec<i64> = out.handles.iter().map(|h| h.int_value()).collect();
    assert_eq!(got, vec![3, 1, 2]);
    // The shared plan keeps its handles (N1).
    assert_eq!(p.handles.len(), 5);

    // A partitioned table maps each handle to its partition and drops out-of-range handles.
    let mut p = batch_of(with_partitions(table()));
    p.handles = [1, 15, 25]
        .into_iter()
        .map(|h| Handle::Int(IntHandle(h)))
        .collect();
    let (out, dual) = prune(&p).unwrap();
    assert!(!dual);
    assert_eq!(
        out.handles
            .iter()
            .map(|h| h.int_value())
            .collect::<Vec<_>>(),
        vec![1, 15]
    );
    assert_eq!(out.partition_idxs, vec![0, 1]);

    // All handles out of range -> TableDual.
    p.handles = vec![Handle::Int(IntHandle(25))];
    let (out, dual) = prune(&p).unwrap();
    assert!(dual);
    assert!(out.partition_idxs.is_empty());
}

#[test]
fn batch_prune_drops_null_index_values() {
    let t = table();
    let mut p = batch_of(t.clone());
    p.index_info = Some(Arc::clone(&t.indices.as_ref().unwrap()[0]));
    p.index_values = vec![
        vec![tidb_types::datum::new_int_datum(1)],
        vec![Datum::default()],
        vec![tidb_types::datum::new_int_datum(2)],
    ];
    let (out, dual) = prune(&p).unwrap();
    assert!(!dual);
    // A unique index that is not the clustered primary key returns no handles.
    assert!(out.handles.is_empty());
    let got: Vec<i64> = out.index_values.iter().map(|v| v[0].get_int64()).collect();
    assert_eq!(got, vec![1, 2]);

    // The partitioned table (partitioned on `b`): values are mapped to partitions ...
    let mut t = with_partitions(table());
    t.partition.as_mut().unwrap().expr = "`b`".to_owned();
    let mut p = batch_of(t.clone());
    p.index_info = Some(Arc::clone(&t.indices.as_ref().unwrap()[0]));
    p.index_values = vec![
        vec![tidb_types::datum::new_int_datum(1)],
        vec![tidb_types::datum::new_int_datum(15)],
        vec![tidb_types::datum::new_int_datum(25)],
    ];
    let (out, dual) = prune(&p).unwrap();
    assert!(!dual);
    assert_eq!(
        out.index_values
            .iter()
            .map(|v| v[0].get_int64())
            .collect::<Vec<_>>(),
        vec![1, 15]
    );
    assert_eq!(out.partition_idxs, vec![0, 1]);
    // ... unless the index is global, which reads the table ID.
    let mut idx = (*t.indices.as_ref().unwrap()[0]).clone();
    idx.global = true;
    p.index_info = Some(Arc::new(idx));
    let (out, _) = prune(&p).unwrap();
    assert_eq!(out.index_values.len(), 3);
}

#[test]
fn comment_style_index_hints_filter_indexes() {
    let parse_hints = |body: &str| {
        let (hints, warns) = tidb_parser::parse_hint(
            &format!("/*+{body}*/"),
            tidb_base::mysql::SQLMode(0),
            tidb_parser::Pos {
                line: 1,
                col: 0,
                offset: 0,
            },
        );
        assert!(warns.is_empty(), "{body}: unexpected warns {warns:?}");
        hints
    };
    let t = table();
    let uk = Arc::clone(&t.indices.as_ref().unwrap()[0]);

    // USE_INDEX(t, PRIMARY): PK allowed, uk rejected.
    let h = parse_hints("USE_INDEX(t, PRIMARY)");
    assert!(index_is_available_by_hints("test", "test", "t", None, &h, &[]).unwrap());
    assert!(!index_is_available_by_hints("test", "test", "t", Some(&uk), &h, &[]).unwrap());

    // IGNORE_INDEX(t, PRIMARY): PK rejected, uk allowed.
    let h = parse_hints("IGNORE_INDEX(t, PRIMARY)");
    assert!(!index_is_available_by_hints("test", "test", "t", None, &h, &[]).unwrap());
    assert!(index_is_available_by_hints("test", "test", "t", Some(&uk), &h, &[]).unwrap());

    // FORCE_INDEX(test.t, <uk>): matches qualified DB, uk allowed, PK rejected.
    let h = parse_hints(&format!("FORCE_INDEX(test.t, {})", uk.name.o));
    assert!(!index_is_available_by_hints("other", "test", "t", None, &h, &[]).unwrap());
    assert!(index_is_available_by_hints("other", "test", "t", Some(&uk), &h, &[]).unwrap());

    // Non-matching DB or table alias: hint does not apply, all indexes remain available.
    let h = parse_hints(&format!("USE_INDEX(other.t, {})", uk.name.o));
    assert!(index_is_available_by_hints("test", "test", "t", None, &h, &[]).unwrap());

    // USE_INDEX(t) with no index names disables all indexes (forces table scan).
    let h = parse_hints("USE_INDEX(t)");
    assert!(!index_is_available_by_hints("test", "test", "t", None, &h, &[]).unwrap());
    assert!(!index_is_available_by_hints("test", "test", "t", Some(&uk), &h, &[]).unwrap());

    // Non-index optimizer hint does not filter indexes.
    let h = parse_hints("HASH_JOIN(t)");
    assert!(index_is_available_by_hints("test", "test", "t", None, &h, &[]).unwrap());
}

/// `TryFastPlan` returns `PhysicalTableDual` with the point-get schema and output names when
/// the PK/UK equality overflows the column's integer type, and drops it with a warning when
/// `sql_select_limit` is set.
#[test]
fn try_fast_plan_returns_table_dual_on_pk_overflow_and_suppresses_with_select_limit() {
    use tidb_model::DBInfo;

    let t = Arc::new(table());
    let run = |sql: &str, select_limit: u64| {
        let mut vars = SessionVars::new(Box::new(Acc));
        vars.current_db = "test".to_owned();
        vars.select_limit = select_limit;
        let mut stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap();
        let tn_key = match &stmt {
            Stmt::Select(sel) => {
                let (Some(tn), _) = get_single_table_name_and_alias(sel.from.as_deref()) else {
                    panic!("expected single table");
                };
                crate::core::resolve::table_name_key(tn)
            }
            _ => panic!("expected select"),
        };
        let node = new_node_w(&mut stmt);
        node.get_resolve_context()
            .lock()
            .add_table_name(TableNameW {
                table_name: tn_key,
                db_info: Some(Arc::new(DBInfo {
                    id: 1,
                    name: CIStr::new("test"),
                    ..DBInfo::default()
                })),
                table_info: Arc::clone(&t),
            });
        let expr_ctx: tidb_sessionctx::exprctx::ExprContextRef = es::new_expr_context(Vec::new());
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        let plan = try_fast_plan(&mut ctx, &node).unwrap();
        let warn_cnt = ctx.vars.stmt_ctx().warning_count();
        (plan, warn_cnt)
    };

    // PK BIGINT `a` and UK INT `b` overflow -> PhysicalTableDual with 0 rows.
    for sql in [
        "select a, b from test.t where a = 99999999999999999999",
        "select a, b from test.t where b = 99999999999",
    ] {
        let (plan, warn_cnt) = run(sql, u64::MAX);
        assert_eq!(warn_cnt, 0, "{sql}");
        let plan = plan.expect("expected PhysicalTableDual");
        let dual = plan
            .as_any()
            .downcast_ref::<PhysicalTableDual>()
            .expect("expected PhysicalTableDual");
        assert_eq!(dual.row_count, 0, "{sql}");
        assert_eq!(dual.schema().len(), 2, "{sql}");
        assert_eq!(dual.output_names().len(), 2, "{sql}");
        assert_eq!(dual.output_names()[0].col_name.l, "a", "{sql}");
        assert_eq!(dual.output_names()[1].col_name.l, "b", "{sql}");
        assert_eq!(dual.sp.base.plan.stats_info().unwrap().row_count, 0.0);
    }

    // With sql_select_limit set, TryFastPlan drops the fast plan and emits a warning.
    let (plan, warn_cnt) = run("select a, b from test.t where a = 99999999999999999999", 10);
    assert!(plan.is_none());
    assert_eq!(warn_cnt, 1);
}
