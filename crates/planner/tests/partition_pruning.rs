//! Deep Line A3 PART2 tests: dynamic partition pruning (`D09.12`), `PlanBuilder::build_data_source`
//! (`D09.1`), `get_dynamic_access_partition` / `EXPLAIN` / Plan Digest (`D10.9`), and pre-`open()`
//! static-mode (`EXC.B`) & fast-plan (`D09.12`) guards.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeDate, TypeLong, TypeVarchar};
use tidb_infoschema::table::{ErrUnknownPartition, mock_table_from_meta};
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, DBInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo};
use tidb_parser::model::{
    CIStr, PartitionTypeHash, PartitionTypeKey, PartitionTypeList, PartitionTypeRange,
};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::common_plans::Explain;
use tidb_planner::core::encode::normalize_plan;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::planctx::PlanCtx;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient.send")
    }
    fn is_request_type_supported(&self, _req_type: i64, _sub_type: i64) -> bool {
        true
    }
}

struct NoopGlobal;
impl GlobalVarAccessor for NoopGlobal {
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

#[derive(Clone)]
struct TestIS {
    db: Arc<DBInfo>,
    by_name: HashMap<String, Arc<TableInfo>>,
    by_id: HashMap<i64, Arc<TableInfo>>,
}

impl TestIS {
    fn new(tables: Vec<Arc<TableInfo>>) -> Arc<Self> {
        let db = Arc::new(DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        });
        let mut by_name = HashMap::new();
        let mut by_id = HashMap::new();
        for t in tables {
            by_name.insert(t.name.l.clone(), Arc::clone(&t));
            by_id.insert(t.id, t);
        }
        Arc::new(Self { db, by_name, by_id })
    }
}

impl InfoSchemaLookup for TestIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test"
            && let Some(t) = self.by_name.get(&table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(tidb_base::errors::new(format!(
            "table {}.{} not found",
            schema.o, table.o
        )))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.by_id.get(&id).cloned())
    }
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        let Some(t) = self.by_id.get(&id) else {
            return Ok(None);
        };
        tidb_infoschema::tables::table_from_meta(Default::default(), Arc::clone(t)).map(Some)
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| self.db.name.clone())
    }
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        (id == 1).then(|| Arc::clone(&self.db))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(self.clone())
    }
}

fn col(id: i64, name: &str, offset: isize, tp: u8, pk: bool) -> Arc<ColumnInfo> {
    let mut ft = new_field_type(tp);
    if pk {
        ft.add_flag(PriKeyFlag | NotNullFlag);
    }
    if tp == TypeVarchar {
        ft.set_flen(64);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn part_tbl(
    id: i64,
    name: &str,
    cols: Vec<Arc<ColumnInfo>>,
    pk_is_handle: bool,
    pi: Option<PartitionInfo>,
) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(cols),
        state: StatePublic,
        pk_is_handle,
        version: 5,
        max_column_id: 10,
        partition: pi.map(Box::new),
        ..Default::default()
    })
}

fn def_lt(id: i64, name: &str, lt: &[&str]) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CIStr::new(name),
        less_than: Some(lt.iter().map(|s| (*s).to_owned()).collect()),
        ..Default::default()
    }
}

fn def_plain(id: i64, name: &str) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CIStr::new(name),
        ..Default::default()
    }
}

fn def_in(id: i64, name: &str, groups: &[&[&str]]) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CIStr::new(name),
        in_values: Some(
            groups
                .iter()
                .map(|g| Some(g.iter().map(|s| (*s).to_owned()).collect()))
                .collect(),
        ),
        ..Default::default()
    }
}

fn build_fixture_is() -> Arc<TestIS> {
    let t_range = part_tbl(
        10,
        "t_range",
        vec![
            col(1, "a", 0, TypeLong, false),
            col(2, "b", 1, TypeLong, false),
        ],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`a`".to_owned(),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_lt(101, "p0", &["10"]),
                def_lt(102, "p1", &["20"]),
                def_lt(103, "p2", &["MAXVALUE"]),
            ]),
            ..Default::default()
        }),
    );
    let t_range_pk = part_tbl(
        11,
        "t_range_pk",
        vec![
            col(1, "id", 0, TypeLong, true),
            col(2, "v", 1, TypeLong, false),
        ],
        true,
        Some(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`id`".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![
                def_lt(111, "p0", &["10"]),
                def_lt(112, "p1", &["MAXVALUE"]),
            ]),
            ..Default::default()
        }),
    );
    let t_range_year = part_tbl(
        12,
        "t_year",
        vec![col(1, "d", 0, TypeDate, false)],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "extract(year from `d`)".to_owned(),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_lt(121, "p2023", &["2024"]),
                def_lt(122, "p2024", &["2025"]),
                def_lt(123, "pmax", &["MAXVALUE"]),
            ]),
            ..Default::default()
        }),
    );
    let t_rc = part_tbl(
        13,
        "t_rc",
        vec![
            col(1, "a", 0, TypeLong, false),
            col(2, "b", 1, TypeLong, false),
        ],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeRange,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_lt(131, "p0", &["10", "10"]),
                def_lt(132, "p1", &["20", "20"]),
                def_lt(133, "p2", &["MAXVALUE", "MAXVALUE"]),
            ]),
            ..Default::default()
        }),
    );
    let t_hash = part_tbl(
        20,
        "t_hash",
        vec![col(1, "a", 0, TypeLong, false)],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`a`".to_owned(),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_plain(201, "p0"),
                def_plain(202, "p1"),
                def_plain(203, "p2"),
                def_plain(204, "p3"),
            ]),
            ..Default::default()
        }),
    );
    let t_key = part_tbl(
        21,
        "t_key",
        vec![
            col(1, "a", 0, TypeLong, false),
            col(2, "b", 1, TypeVarchar, false),
        ],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeKey,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_plain(211, "p0"),
                def_plain(212, "p1"),
                def_plain(213, "p2"),
                def_plain(214, "p3"),
            ]),
            ..Default::default()
        }),
    );
    let t_list = part_tbl(
        30,
        "t_list",
        vec![col(1, "a", 0, TypeLong, false)],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeList,
            expr: "`a`".to_owned(),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_in(301, "p0", &[&["1"], &["5"], &["NULL"]]),
                def_in(302, "p1", &[&["10"], &["20"]]),
                def_in(303, "pdef", &[&["DEFAULT"]]),
            ]),
            ..Default::default()
        }),
    );
    let t_lc = part_tbl(
        31,
        "t_lc",
        vec![
            col(1, "a", 0, TypeLong, false),
            col(2, "b", 1, TypeVarchar, false),
        ],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeList,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_in(311, "p0", &[&["1", "'x'"], &["1", "'y'"]]),
                def_in(312, "p1", &[&["1", "'z'"], &["2", "'x'"]]),
                def_in(313, "pdef", &[&["DEFAULT"]]),
            ]),
            ..Default::default()
        }),
    );
    let t_hash_pk = part_tbl(
        22,
        "t_hash_pk",
        vec![
            col(1, "id", 0, TypeLong, true),
            col(2, "v", 1, TypeLong, false),
        ],
        true,
        Some(PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`id`".to_owned(),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_plain(221, "p0"),
                def_plain(222, "p1"),
                def_plain(223, "p2"),
                def_plain(224, "p3"),
            ]),
            ..Default::default()
        }),
    );
    let t_plain = part_tbl(
        40,
        "t_plain",
        vec![col(1, "a", 0, TypeLong, false)],
        false,
        None,
    );

    TestIS::new(vec![
        t_range,
        t_range_pk,
        t_range_year,
        t_rc,
        t_hash,
        t_hash_pk,
        t_key,
        t_list,
        t_lc,
        t_plain,
    ])
}

fn plan_and_explain(
    is: &Arc<TestIS>,
    sql: &str,
    prune_mode: &str,
    skip_missing_stats: bool,
) -> Result<(String, String), Error> {
    tidb_planner::register_expression_hooks();
    let mut vars = SessionVars::new(Box::new(NoopGlobal));
    vars.current_db = "test".to_owned();
    vars.state
        .isolation_read_engines
        .insert(tidb_base::kv::TiKV);
    vars.state
        .isolation_read_engines
        .insert(tidb_base::kv::TiDB);
    vars.state.partition_prune_mode = prune_mode.to_owned();
    vars.skip_missing_partition_stats = skip_missing_stats;
    vars.stmt_ctx_mut().use_dynamic_prune_mode = prune_mode == "dynamic";

    let mut stmts = parse(sql, &ParseOptions::default()).unwrap().stmts;
    let mut node = new_node_w(&mut stmts[0]);
    node.set_text(sql);
    let (_, pre_res) = preprocess(
        &mut vars,
        &mut node,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(Arc::clone(is) as Arc<dyn InfoSchemaLookup>)),
            ..Default::default()
        })],
    );
    pre_res?;

    let ev = es::new_eval_context(vec![]);
    let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.domain_info_schema = Some(Arc::clone(is) as Arc<dyn InfoSchemaLookup>);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));

    let (opt_plan, _) = optimize_stmt(&mut ctx, &mut node, is.as_ref(), Some(is.as_ref()))?;
    let OptimizedPlan::Physical(plan) = opt_plan else {
        panic!("expected Physical plan for {sql}");
    };
    let mut explain_plan = Explain {
        target_plan: Some(plan.clone()),
        format: "brief".to_owned(),
        ..Default::default()
    };
    explain_plan.apply_target_build_writes(&ctx)?;
    let rows = explain_plan.render_result(&ctx)?;
    let target = explain_plan.target_plan.unwrap_or(plan);
    let explain = rows
        .into_iter()
        .map(|r| r.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    let (norm, _) = normalize_plan(&ctx, &target);
    Ok((explain, norm))
}

#[test]
fn dynamic_pruning_explain_and_digest_across_all_6_types() {
    let is = build_fixture_is();

    // 1. RANGE: single partition, multi partition, all, dual, explicit PARTITION (p1)
    let (ex_p0, norm_p0) =
        plan_and_explain(&is, "SELECT * FROM t_range WHERE a = 5", "dynamic", true).unwrap();
    assert!(ex_p0.contains("partition:p0"), "got:\n{ex_p0}");
    let (ex_p1, norm_p1) =
        plan_and_explain(&is, "SELECT * FROM t_range WHERE a = 15", "dynamic", true).unwrap();
    assert!(ex_p1.contains("partition:p1"), "got:\n{ex_p1}");
    // In Go TiDB v8.5.8, PhysicalTableReader.ExplainNormalizedInfo() returns "" so dynamic
    // pruning keeps the same Plan Digest regardless of which partition the constant selects.
    assert_eq!(
        norm_p0, norm_p1,
        "dynamic pruning plan digest should match across partitions"
    );

    let (ex_p12, _) =
        plan_and_explain(&is, "SELECT * FROM t_range WHERE a >= 10", "dynamic", true).unwrap();
    assert!(ex_p12.contains("partition:p1,p2"), "got:\n{ex_p12}");

    let (ex_all, norm_all) =
        plan_and_explain(&is, "SELECT * FROM t_range", "dynamic", true).unwrap();
    assert!(ex_all.contains("partition:all"), "got:\n{ex_all}");
    assert_ne!(norm_all, norm_p0);

    let (ex_dual, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range PARTITION (p0) WHERE a = 15",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_dual.contains("partition:dual"), "got:\n{ex_dual}");

    // 2. RANGE with monotone YEAR(d)
    let (ex_yr, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_year WHERE d >= '2024-06-01' AND d < '2024-12-31'",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_yr.contains("partition:p2024"), "got:\n{ex_yr}");

    // 3. RANGE COLUMNS(a, b)
    let (ex_rc, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_rc WHERE a = 15 AND b = 5",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_rc.contains("partition:p1"), "got:\n{ex_rc}");

    // 4. HASH(a): point + small range
    let (ex_h1, _) =
        plan_and_explain(&is, "SELECT * FROM t_hash WHERE a = 6", "dynamic", true).unwrap();
    assert!(ex_h1.contains("partition:p2"), "got:\n{ex_h1}");
    let (ex_hr, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_hash WHERE a BETWEEN 5 AND 6",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_hr.contains("partition:p1,p2"), "got:\n{ex_hr}");

    // 5. KEY(a, b): point pruning
    let (ex_k, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_key WHERE a = 42 AND b = 'hello'",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_k.contains("partition:p"), "got:\n{ex_k}");
    assert!(
        !ex_k.contains("partition:all"),
        "expected single KEY partition, got:\n{ex_k}"
    );

    // 6. LIST(a) & LIST COLUMNS(a, b)
    let (ex_l, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_list WHERE a IN (1, 10)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_l.contains("partition:p0,p1"), "got:\n{ex_l}");
    let (ex_lc, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_lc WHERE a = 1 AND b = 'z'",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_lc.contains("partition:p1,pdef"), "got:\n{ex_lc}");

    // 7. Unknown partition name -> ErrUnknownPartition (1735), non-partitioned -> 1747
    let err_1735 = plan_and_explain(
        &is,
        "SELECT * FROM t_range PARTITION (no_such_p)",
        "dynamic",
        true,
    )
    .unwrap_err();
    assert_eq!(err_1735.code(), ErrUnknownPartition.code());
    assert!(blocked_by(&err_1735).is_none());

    let err_1747 =
        plan_and_explain(&is, "SELECT * FROM t_plain PARTITION (p0)", "dynamic", true).unwrap_err();
    assert_eq!(err_1747.code(), 1747);
    assert!(blocked_by(&err_1747).is_none());
}

#[test]
fn static_mode_missing_stats_and_fast_plan_guards_stop_before_open() {
    let is = build_fixture_is();

    // 1. Static mode via session var -> EXC.B
    let err_static =
        plan_and_explain(&is, "SELECT * FROM t_range WHERE a = 5", "static", true).unwrap_err();
    assert_eq!(blocked_by(&err_static), Some("EXC.B"), "got: {err_static}");

    // 2. Missing global stats with skip_missing_partition_stats = OFF -> degrades to static -> EXC.B
    let err_stats =
        plan_and_explain(&is, "SELECT * FROM t_range WHERE a = 5", "dynamic", false).unwrap_err();
    assert_eq!(blocked_by(&err_stats), Some("EXC.B"), "got: {err_stats}");

    // 3. Static mode via SET_VAR hint -> EXC.B
    let err_hint = plan_and_explain(
        &is,
        "SELECT /*+ SET_VAR(tidb_partition_prune_mode='static') */ * FROM t_range WHERE a = 5",
        "dynamic",
        true,
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err_hint), Some("EXC.B"), "got: {err_hint}");

    // 4. Partitioned PointGet fast plan: EXC.B in static, dynamic prunes to p0 / p1 / dual.
    let err_pg_static =
        plan_and_explain(&is, "SELECT * FROM t_range_pk WHERE id = 5", "static", true).unwrap_err();
    assert_eq!(
        blocked_by(&err_pg_static),
        Some("EXC.B"),
        "got: {err_pg_static}"
    );

    let (ex_pg_p0, norm_pg_p0) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk WHERE id = 5",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_pg_p0.contains("Point_Get"), "got:\n{ex_pg_p0}");
    assert!(ex_pg_p0.contains("partition:p0"), "got:\n{ex_pg_p0}");
    let (ex_pg_p1, norm_pg_p1) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk WHERE id = 15",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_pg_p1.contains("partition:p1"), "got:\n{ex_pg_p1}");
    assert_eq!(norm_pg_p0, norm_pg_p1);
    let (ex_pg_dual, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk PARTITION (p0) WHERE id = 15",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_pg_dual.contains("partition:dual"), "got:\n{ex_pg_dual}");

    // RANGE PK (`PARTITION BY RANGE (id)`) with IN (5, 15): `new_batch_point_get_plan` builds a
    // `BatchPointGetPlan` and `apply_target_build_writes` populates `partition:p0,p1`.
    let (ex_in, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk WHERE id IN (5, 15)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_in.contains("Batch_Point_Get"), "got:\n{ex_in}");
    assert!(ex_in.contains("partition:p0,p1"), "got:\n{ex_in}");
    let (ex_bpg_dual, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk PARTITION (p0) WHERE id IN (15, 25)",
        "dynamic",
        true,
    )
    .unwrap();
    // With explicit PARTITION (p0), tryWhereIn2BatchPointGet returns nil and CBO find_best_task
    // skips BatchPointGet under dynamic pruning (Go find_best_task.go:1946), producing TableReader
    // with partition:dual.
    assert!(ex_bpg_dual.contains("TableReader"), "got:\n{ex_bpg_dual}");
    assert!(
        ex_bpg_dual.contains("partition:dual"),
        "got:\n{ex_bpg_dual}"
    );

    // ORDER BY on partitioned IN (...) goes through CBO TableReader (not BatchPointGet) and sets
    // by_items for cross-partition merge-sort (Go find_best_task.go:1946, 3162).
    let (ex_ord, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk WHERE id IN (5, 15) ORDER BY id DESC LIMIT 1",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_ord.contains("TableReader"), "got:\n{ex_ord}");
    assert!(ex_ord.contains("partition:all"), "got:\n{ex_ord}");

    // Sanity: ensure mock_table_from_meta works with partitioned table
    let _ = mock_table_from_meta(is.by_name["t_range"].clone());
}

#[test]
fn range_columns_ci_collation_and_deferred_blocked_explain() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let mut a_col = col(1, "a", 0, TypeVarchar, false);
    Arc::make_mut(&mut a_col).field_type.set_charset("utf8mb4");
    Arc::make_mut(&mut a_col)
        .field_type
        .set_collate("utf8mb4_general_ci");
    let t_ci = part_tbl(
        50,
        "t_ci",
        vec![a_col],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeRange,
            columns: Some(vec![CIStr::new("a")]),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_lt(501, "pnull", &["''"]),
                def_lt(502, "paaa", &["'aaa'"]),
                def_lt(503, "pAAAA", &["'AAAA'"]),
                def_lt(504, "pmax", &["MAXVALUE"]),
            ]),
            ..Default::default()
        }),
    );
    let t_unported_fn = part_tbl(
        51,
        "t_ts",
        vec![col(1, "ts", 0, TypeLong, false)],
        false,
        Some(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "nextval(`ts`)".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![
                def_lt(511, "p0", &["100"]),
                def_lt(512, "p1", &["MAXVALUE"]),
            ]),
            ..Default::default()
        }),
    );
    let is = TestIS::new(vec![t_ci, t_unported_fn]);

    // utf8mb4_general_ci: 'AAA' == 'aaa' -> must land in pAAAA (not paaa via binary collation).
    let (ex_aaa, _) =
        plan_and_explain(&is, "SELECT * FROM t_ci WHERE a = 'AAA'", "dynamic", true).unwrap();
    assert!(ex_aaa.contains("partition:pAAAA"), "got:\n{ex_aaa}");

    let (ex_aaa_bin, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_ci WHERE a = 'AAA' COLLATE utf8mb4_bin",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_aaa_bin.contains("partition:pAAAA"), "got:\n{ex_aaa_bin}");

    // Deferred blocked-by:X (`nextval`, the only remaining unported builtin in `builtin_registry`)
    // in PARTITION BY must propagate out of get_dynamic_access_partition.
    let err =
        plan_and_explain(&is, "SELECT * FROM t_ts WHERE ts = 50", "dynamic", true).unwrap_err();
    assert_eq!(blocked_by(&err), Some("X"), "got: {err}");
    // Also propagates out of new_batch_point_get_plan when WHERE ... IN (...) hits try_fast_plan.
    let err = plan_and_explain(
        &is,
        "SELECT * FROM t_ts WHERE ts IN (50, 150)",
        "dynamic",
        true,
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err), Some("X"), "got: {err}");
}

#[test]
fn in_list_and_cbo_point_get_guards_match_go() {
    let is = build_fixture_is();

    // Non-PK WHERE col IN (...) enters try_fast_plan -> new_batch_point_get_plan, returns Ok(None),
    // and plans cleanly via PlanBuilder as TableReader with dynamic pruning.
    let (ex_range_in, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range WHERE a IN (5, 25)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_range_in.contains("TableReader"), "got:\n{ex_range_in}");
    assert!(
        ex_range_in.contains("partition:p0,p2"),
        "got:\n{ex_range_in}"
    );

    let (ex_list_in, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_list WHERE a IN (1, 10)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_list_in.contains("TableReader"), "got:\n{ex_list_in}");
    assert!(ex_list_in.contains("partition:p0,p1"), "got:\n{ex_list_in}");

    // RANGE PK (`PARTITION BY RANGE (id)`) and HASH PK (`PARTITION BY HASH (id)`) both build
    // `BatchPointGetPlan` in `try_fast_plan` and render pruned partitions via `apply_target_build_writes`.
    let (ex_range_bpg, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range_pk WHERE id IN (1, 5)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(
        ex_range_bpg.contains("Batch_Point_Get"),
        "got:\n{ex_range_bpg}"
    );
    assert!(
        ex_range_bpg.contains("partition:p0"),
        "got:\n{ex_range_bpg}"
    );

    let (ex_hash_bpg, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_hash_pk WHERE id IN (1, 2)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(
        ex_hash_bpg.contains("Batch_Point_Get"),
        "got:\n{ex_hash_bpg}"
    );
    assert!(
        ex_hash_bpg.contains("partition:p1,p2"),
        "got:\n{ex_hash_bpg}"
    );

    // CBO multi-point queries on partitioned PK under dynamic pruning (PARTITION (...) or ORDER BY)
    // must set can_convert_point_get = false (Go find_best_task.go:1946-1948) and plan TableReader.
    let (ex_part_in, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_hash_pk PARTITION (p0, p1) WHERE id IN (1, 2)",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_part_in.contains("TableReader"), "got:\n{ex_part_in}");
    assert!(ex_part_in.contains("partition:p1"), "got:\n{ex_part_in}");

    let (ex_ord_in, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_hash_pk WHERE id IN (1, 2) ORDER BY v",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_ord_in.contains("TableReader"), "got:\n{ex_ord_in}");
    assert!(ex_ord_in.contains("partition:p1,p2"), "got:\n{ex_ord_in}");

    // Non-PK _tidb_rowid = 1 without a single explicit PARTITION (...) must set
    // can_convert_point_get = false (Go find_best_task.go:1969-1971) and plan TableReader.
    let (ex_rowid, _) = plan_and_explain(
        &is,
        "SELECT * FROM t_range WHERE _tidb_rowid = 1",
        "dynamic",
        true,
    )
    .unwrap();
    assert!(ex_rowid.contains("TableReader"), "got:\n{ex_rowid}");
    assert!(ex_rowid.contains("partition:all"), "got:\n{ex_rowid}");
}
