//! Port of Go's `TestTiDBHotRegionsHistoryTableExtractor`
//! (`pkg/planner/core/operator/logicalop/logicalop_test/logical_mem_table_predicate_extractor_test.go:1052-1426`)
//! plus explicit non-UTC session time-zone and `ExplainInfo` assertions.

use std::collections::BTreeSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql::SQLMode;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PhysicalPlanRef;
use tidb_planner::core::memtable_predicate_extractor::{
    HOT_REGION_TYPE_READ, HOT_REGION_TYPE_WRITE, HotRegionsHistoryTableExtractor,
};
use tidb_planner::core::physical_plans::PhysicalMemTable;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_ast_node;
use tidb_planner::planctx::SessionPlanCtx;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::new_stmt_ctx_with_time_zone;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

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

struct MockClient;

impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

struct MemIs(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for MemIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "information_schema"
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        Some(CIStr::new("information_schema"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MemIs(self.0.clone()))
    }
}

fn mem_tables() -> Arc<MemIs> {
    let tables = tidb_infoschema::memtables::TABLE_NAME_TO_COLUMNS
        .iter()
        .enumerate()
        .map(|(i, (name, cols))| {
            let mut t = tidb_infoschema::memtables::build_table_meta(name, cols);
            t.id = 100 + i as i64;
            Arc::new(t)
        })
        .collect();
    Arc::new(MemIs(tables))
}

fn find_physical_mem_table(plan: &PhysicalPlanRef) -> Option<PhysicalMemTable> {
    if let Some(pm) = plan.as_any().downcast_ref::<PhysicalMemTable>() {
        return Some(pm.clone());
    }
    for c in plan.children() {
        if let Some(pm) = find_physical_mem_table(c) {
            return Some(pm);
        }
    }
    None
}

fn plan_hot_regions_history(
    tables: &Arc<MemIs>,
    sql: &str,
    tz: Arc<gotime::Location>,
) -> (HotRegionsHistoryTableExtractor, String) {
    let parsed =
        parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = parsed.stmts.into_iter().next().unwrap();

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.time_zone = Some(Arc::clone(&tz));
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(Arc::clone(&tz))));

    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(tables) as Arc<dyn InfoSchemaLookup>;
    let mut node_w = new_node_w(&mut stmt);
    node_w.set_text(sql);
    let (_, res) = preprocess(
        &mut vars,
        &mut node_w,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(Arc::clone(&is_dyn))),
            ..Default::default()
        })],
    );
    res.unwrap_or_else(|e| panic!("preprocess {sql}: {e}"));

    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(Arc::clone(&tz))),
        es::with_current_db("test".to_owned()),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let parts = SessionPlanCtx {
        expr_ctx,
        refresh_expr_ctx: None,
        client: Some(Arc::new(MockClient)),
        has_dirty_content: Some(Arc::new(|_| false)),
        advise_txn_warmup: None,
        domain_info_schema: Some(Arc::clone(&is_dyn)),
        instance_plan_cache: None,
        privilege_manager: None,
        session_manager: None,
        domain_accessor: None,
        stats_handle: None,
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    };

    let (phys, _names) = optimize_ast_node(&parts, &mut vars, &mut node_w, &*is_dyn)
        .unwrap_or_else(|e| panic!("optimize {sql}: {e}"));
    let pm = find_physical_mem_table(&phys)
        .unwrap_or_else(|| panic!("no PhysicalMemTable in plan for {sql}"));
    let ext = pm
        .extractor
        .as_deref()
        .unwrap_or_else(|| panic!("missing extractor on PhysicalMemTable for {sql}"));
    let explain = ext.explain_info(&pm);
    let hot = ext
        .as_any()
        .downcast_ref::<HotRegionsHistoryTableExtractor>()
        .unwrap_or_else(|| panic!("expected HotRegionsHistoryTableExtractor for {sql}"))
        .clone();
    (hot, explain)
}

fn ts_ms(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    min: i64,
    sec: i64,
    tz: &Arc<gotime::Location>,
) -> i64 {
    let t = gotime::date(year, month, day, hour, min, sec, 0, tz);
    t.unix() * 1000
}

fn type_set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

#[derive(Default)]
struct Case<'a> {
    sql: &'a str,
    skip_request: bool,
    start_time: i64,
    end_time: i64,
    region_ids: &'a [u64],
    store_ids: &'a [u64],
    peer_ids: &'a [u64],
    is_learners: &'a [bool],
    is_leaders: &'a [bool],
    hot_region_types: &'a [&'a str],
}

#[test]
fn test_tidb_hot_regions_history_table_extractor_go_cases() {
    let tables = mem_tables();
    let tz = gotime::local();

    let t10 = ts_ms(2019, 10, 10, 10, 10, 10, &tz);
    let t11 = ts_ms(2019, 10, 11, 10, 10, 10, &tz);
    let t12 = ts_ms(2019, 10, 12, 10, 10, 10, &tz);
    let t13 = ts_ms(2019, 10, 13, 10, 10, 10, &tz);

    const BOTH_BOOL: &[bool] = &[false, true];
    const BOTH_TYPES: &[&str] = &[HOT_REGION_TYPE_READ, HOT_REGION_TYPE_WRITE];

    let cases = [
        // Full data without WHERE: Extract() is not called.
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history",
            ..Default::default()
        },
        // Invalid update_time literal is ignored (not extracted).
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time='2019-10-10 10::10'",
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time='2019-10-10 10:10:10'",
            start_time: t10,
            end_time: t10,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and update_time<='2019-10-11 10:10:10'",
            start_time: t10,
            end_time: t11,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>'2019-10-10 10:10:10' and update_time<'2019-10-11 10:10:10'",
            start_time: t10 + 1,
            end_time: t11 - 1,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and update_time<'2019-10-11 10:10:10'",
            start_time: t10,
            end_time: t11 - 1,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-12 10:10:10' and update_time<'2019-10-11 10:10:10'",
            start_time: t12,
            end_time: t11 - 1,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10'",
            start_time: t10,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and update_time>='2019-10-11 10:10:10' and update_time>='2019-10-12 10:10:10'",
            start_time: t12,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and update_time>='2019-10-11 10:10:10' and update_time>='2019-10-12 10:10:10' and update_time='2019-10-13 10:10:10'",
            start_time: t13,
            end_time: t13,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time<='2019-10-10 10:10:10' and update_time='2019-10-13 10:10:10'",
            start_time: t13,
            end_time: t10,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where update_time='2019-10-10 10:10:10' and update_time<='2019-10-13 10:10:10'",
            start_time: t10,
            end_time: t10,
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        // region_id, store_id, peer_id
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100",
            region_ids: &[100],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where 100=region_id",
            region_ids: &[100],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where 100=region_id or region_id=101",
            region_ids: &[100, 101],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where 100=region_id or region_id=101 or region_id=102 or 103 = region_id",
            region_ids: &[100, 101, 102, 103],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where (region_id=100 or region_id=101) and (store_id=200 or store_id=201)",
            region_ids: &[100, 101],
            store_ids: &[200, 201],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100, 101)",
            region_ids: &[100, 101],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100, 101) and store_id=200",
            region_ids: &[100, 101],
            store_ids: &[200],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100, 101) and store_id in (200, 201)",
            region_ids: &[100, 101],
            store_ids: &[200, 201],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and store_id in (200, 201)",
            region_ids: &[100],
            store_ids: &[200, 201],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and store_id=200",
            region_ids: &[100],
            store_ids: &[200],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id=101",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (100,101)",
            region_ids: &[100],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (100,101) and store_id=200 and store_id in (200,201)",
            region_ids: &[100],
            store_ids: &[200],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (101,102)",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (101,102) and store_id=200 and store_id in (200,201)",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (100,101) and store_id=200 and store_id in (201,202)",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100,101) and region_id in (101,102)",
            region_ids: &[101],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100,101) and region_id in (101,102) and store_id in (200,201) and store_id in (201,202)",
            region_ids: &[101],
            store_ids: &[201],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100,101) and region_id in (101,102) and store_id in (200,201) and store_id in (201,202) and peer_id in (3000,3001) and peer_id in (3001,3002)",
            region_ids: &[101],
            store_ids: &[201],
            peer_ids: &[3001],
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where region_id in (100,101) and region_id in (100,102) and region_id in (102,103) and region_id in (103,104)",
            skip_request: true,
            ..Default::default()
        },
        // type column
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where type='read'",
            hot_region_types: &[HOT_REGION_TYPE_READ],
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where type in('read')",
            hot_region_types: &[HOT_REGION_TYPE_READ],
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where type='read' and type='write'",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where type in ('read', 'write')",
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where type='read' and type in ('read', 'write')",
            hot_region_types: &[HOT_REGION_TYPE_READ],
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where type in ('read') and type in ('write')",
            skip_request: true,
            ..Default::default()
        },
        // is_learner, is_leader columns
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner=1",
            is_learners: &[true],
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_leader=0",
            is_learners: BOTH_BOOL,
            is_leaders: &[false],
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner=true",
            is_learners: &[true],
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner in(0,1)",
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner in(true,false)",
            is_learners: BOTH_BOOL,
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner in(3,4)",
            is_learners: &[false],
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner in(3,4) and is_leader in(0,1,true,false,3,4)",
            is_learners: &[false],
            is_leaders: BOTH_BOOL,
            hot_region_types: BOTH_TYPES,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner=1 and is_learner=0",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner=3 and is_learner=false",
            skip_request: true,
            ..Default::default()
        },
        Case {
            sql: "select * from information_schema.tidb_hot_regions_history where is_learner=3 and is_learner=4",
            skip_request: true,
            ..Default::default()
        },
    ];

    for ca in &cases {
        let (hot, explain) = plan_hot_regions_history(&tables, ca.sql, Arc::clone(&tz));
        assert_eq!(hot.skip_request, ca.skip_request, "SQL: {}", ca.sql);
        if ca.start_time > 0 {
            assert_eq!(hot.start_time, ca.start_time, "SQL: {}", ca.sql);
        }
        if ca.end_time > 0 {
            assert_eq!(hot.end_time, ca.end_time, "SQL: {}", ca.sql);
        }
        if !ca.is_learners.is_empty() {
            assert_eq!(hot.is_learners, ca.is_learners, "SQL: {}", ca.sql);
        }
        if !ca.is_leaders.is_empty() {
            assert_eq!(hot.is_leaders, ca.is_leaders, "SQL: {}", ca.sql);
        }
        if !ca.hot_region_types.is_empty() {
            assert_eq!(
                hot.hot_region_types,
                type_set(ca.hot_region_types),
                "SQL: {}",
                ca.sql
            );
        }
        if !ca.region_ids.is_empty() {
            assert_eq!(hot.region_ids, ca.region_ids, "SQL: {}", ca.sql);
        }
        if !ca.store_ids.is_empty() {
            assert_eq!(hot.store_ids, ca.store_ids, "SQL: {}", ca.sql);
        }
        if !ca.peer_ids.is_empty() {
            assert_eq!(hot.peer_ids, ca.peer_ids, "SQL: {}", ca.sql);
        }
        if ca.skip_request {
            assert_eq!(explain, "skip_request: true", "SQL: {}", ca.sql);
        }
    }
}

#[test]
fn test_hot_regions_history_extractor_non_utc_timezone_and_explain_info() {
    let tables = mem_tables();

    // Non-UTC session time zone: UTC+09:00 (Asia/Tokyo fixed offset).
    // 2020-01-02 03:04:05 +09:00 == 2020-01-01 18:04:05 UTC == 1577901845000 ms
    // 2020-01-02 04:04:05 +09:00 == 2020-01-01 19:04:05 UTC == 1577905445000 ms
    let tz_plus9 = gotime::fixed_zone("UTC+09:00", 9 * 3600);
    let sql = "SELECT * FROM information_schema.tidb_hot_regions_history \
               WHERE update_time > '2020-01-02 03:04:05' \
                 AND update_time < '2020-01-02 04:04:05' \
                 AND region_id IN (2, 10) \
                 AND store_id = 3 \
                 AND peer_id IN (4, 5) \
                 AND is_learner = 0 \
                 AND is_leader = 1 \
                 AND type = 'read'";
    let (hot, explain) = plan_hot_regions_history(&tables, sql, Arc::clone(&tz_plus9));
    assert!(!hot.skip_request);
    assert_eq!(hot.start_time, 1_577_901_845_000 + 1);
    assert_eq!(hot.end_time, 1_577_905_445_000 - 1);
    assert_eq!(hot.region_ids, vec![2, 10]);
    assert_eq!(hot.store_ids, vec![3]);
    assert_eq!(hot.peer_ids, vec![4, 5]);
    assert_eq!(hot.is_learners, vec![false]);
    assert_eq!(hot.is_leaders, vec![true]);
    assert_eq!(hot.hot_region_types, type_set(&[HOT_REGION_TYPE_READ]));
    // ExplainInfo formats start_time/end_time in session TZ (DateTime truncates sub-second ms, so
    // end_time = 04:04:05 - 1ms displays as 04:04:04) and sorts uint64 slices lexicographically.
    assert_eq!(
        explain,
        r#"start_time:2020-01-02 03:04:05, end_time:2020-01-02 04:04:04, region_ids:[10,2], store_ids:[3], peer_ids:[4,5], learner_roles:[false], leader_roles:[true], hot_region_types:["read"]"#
    );

    // Non-UTC negative offset: UTC-05:00.
    // 2020-01-02 03:04:05 -05:00 == 2020-01-02 08:04:05 UTC == 1577952245000 ms
    let tz_minus5 = gotime::fixed_zone("UTC-05:00", -5 * 3600);
    let (hot_m5, explain_m5) = plan_hot_regions_history(
        &tables,
        "SELECT * FROM information_schema.tidb_hot_regions_history \
         WHERE update_time >= '2020-01-02 03:04:05' AND update_time <= '2020-01-02 03:04:05'",
        Arc::clone(&tz_minus5),
    );
    assert!(!hot_m5.skip_request);
    assert_eq!(hot_m5.start_time, 1_577_952_245_000);
    assert_eq!(hot_m5.end_time, 1_577_952_245_000);
    assert_eq!(
        explain_m5,
        r#"start_time:2020-01-02 03:04:05, end_time:2020-01-02 03:04:05, learner_roles:[false,true], leader_roles:[false,true], hot_region_types:["read","write"]"#
    );

    // Inverted range -> skip_request: true.
    let (hot_skip, explain_skip) = plan_hot_regions_history(
        &tables,
        "SELECT * FROM information_schema.tidb_hot_regions_history \
         WHERE update_time > '2020-01-02 03:04:05' AND update_time < '2020-01-02 03:04:05'",
        tz_plus9,
    );
    assert!(hot_skip.skip_request);
    assert_eq!(explain_skip, "skip_request: true");
}
