//! Directed tests for `PhysicalWindow`, `PhysicalShuffle`, `PhysicalShuffleReceiverStub`,
//! `LogicalWindow::exhaust_physical_plans`, `optimize_by_shuffle4_{window,stream_agg,merge_join}`,
//! `PhysicalWindow::{explain_info,resolve_indices,clone_plan,extract_correlated_cols,memory_usage,to_pb}`,
//! `FlatPhysicalPlan` for `PhysicalShuffleReceiverStub`, and `is_plan_cacheable` for Shuffle plans.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::{RedactLogDisable, RedactLogEnable, RedactLogMarker};
use tidb_base::kv;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeLong};
use tidb_expression::aggregation::{BaseFuncDesc, WindowFuncDesc};
use tidb_expression::column::{Column, CorrelatedColumn};
use tidb_expression::expression::Expr;
use tidb_expression::schema::new_schema;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo, TiFlashReplicaInfo};
use tidb_parser::ast::{BoundType, FrameType};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::exhaust_physical_plans::exhaust_physical_plans4_logical_window;
use tidb_planner::core::flat_plan::flatten_physical_plan;
use tidb_planner::core::optimizer::post_optimize;
use tidb_planner::core::physical_plans::{
    PartitionSplitterType, PhysicalShuffle, PhysicalShuffleReceiverStub, PhysicalSort,
    PhysicalTableDual, PhysicalWindow,
};
use tidb_planner::core::plan::optimize_by_shuffle4_window;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::plan_cacheable_checker::is_plan_cacheable;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::logicalop::{DataSource, FrameBound, LogicalWindow, WindowFrame};
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::physicalop::{PhysicalPlanRef, physical_plan_reads_kv};
use tidb_planner::property::{MppTaskType, PhysicalProperty, RootTaskType, SortItem, StatsInfo};
use tidb_planner::util::AccessPath;
use tidb_planner::{LogicalPlan, PhysicalKind, PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprctx::BuildContextRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;
use tidb_types::field_type::new_field_type;

struct DummyGlobals;
impl GlobalVarAccessor for DummyGlobals {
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

struct MockIS {
    tables: HashMap<(String, String), Arc<TableInfo>>,
}

impl InfoSchemaLookup for MockIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        self.tables
            .get(&(schema.l.clone(), table.l.clone()))
            .map(Arc::clone)
            .ok_or_else(|| {
                tidb_base::errors::new(format!("table {}.{} not found", schema.o, table.o))
            })
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.tables.values().find(|t| t.id == id).map(Arc::clone))
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.tables
            .iter()
            .find(|(_, t)| t.id == id)
            .map(|((db, _), _)| CIStr::new(db))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIS {
            tables: self.tables.clone(),
        })
    }
}

fn make_t2() -> Arc<TableInfo> {
    let mut ft_pk = new_field_type(TypeLong);
    ft_pk.set_flag(PriKeyFlag | NotNullFlag);
    let ft_int = new_field_type(TypeLong);

    let mk_col = |id: i64, offset: isize, name: &str, ft: FieldType| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };

    let t = TableInfo {
        id: 100,
        name: CIStr::new("t2"),
        columns: Some(vec![
            mk_col(1, 0, "id", ft_pk),
            mk_col(2, 1, "a", ft_int.clone()),
            mk_col(3, 2, "b", ft_int.clone()),
            mk_col(4, 3, "c", ft_int),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        ..Default::default()
    };
    Arc::new(t)
}

fn make_vars() -> SessionVars {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.enable_paging = true;
    vars.enable_chunk_rpc = true;
    vars.sql_mode = SQLMode(0).0;
    vars
}

fn make_ctx<'a>(vars: &'a mut SessionVars) -> PlanCtx<'a> {
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_current_db("test".to_owned()),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut ctx = PlanCtx::new(vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx
}

fn optimize_sql(sql: &str, window_concurrency: i64) -> (PhysicalPlanRef, String) {
    collate::set_new_collation_enabled_for_test(true);
    let mut is_tables = HashMap::new();
    is_tables.insert(("test".to_owned(), "t2".to_owned()), make_t2());
    let is = MockIS { tables: is_tables };
    let mut vars = make_vars();
    vars.set_window_concurrency(window_concurrency);

    let out = parse(sql, &ParseOptions::default()).expect("parse");
    let mut stmt = out.stmts.into_iter().next().expect("stmt");
    let mut node_w = new_node_w(&mut stmt);
    let mut ctx = make_ctx(&mut vars);
    let (opt_plan, _names) =
        optimize_stmt(&mut ctx, &mut node_w, &is, None).expect("optimize_stmt");
    let OptimizedPlan::Physical(plan) = opt_plan else {
        panic!("expected Physical plan");
    };
    let explain = plan.explain_info(&ctx);
    (plan, explain)
}

#[test]
fn window_end_to_end_plans_with_and_without_shuffle() {
    let sql = "SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t2";

    // Concurrency = 1 -> no Shuffle, top is Window -> Sort -> TableReader
    let (plan1, _) = optimize_sql(sql, 1);
    assert_eq!(plan1.kind(), PhysicalKind::Window);
    assert_eq!(plan1.children()[0].kind(), PhysicalKind::Sort);
    assert!(physical_plan_reads_kv(plan1.as_ref()));

    // Concurrency = 4 -> Shuffle -> Window -> Sort -> TableReader
    let (plan4, _) = optimize_sql(sql, 4);
    assert_eq!(plan4.kind(), PhysicalKind::Shuffle);
    assert!(physical_plan_reads_kv(plan4.as_ref()));
    let shuf_node = plan4.as_any().downcast_ref::<PhysicalShuffle>().unwrap();
    assert_eq!(shuf_node.concurrency, 4);
    assert_eq!(
        shuf_node.splitter_type,
        PartitionSplitterType::PartitionHashSplitterType
    );
    assert_eq!(shuf_node.tails.len(), 1);
    assert_eq!(shuf_node.data_sources.len(), 1);
    let win_under = &plan4.children()[0];
    assert_eq!(win_under.kind(), PhysicalKind::Window);
    // Tail and DataSource pointers stay synchronized with the post-optimized subtree.
    assert!(Arc::ptr_eq(&shuf_node.tails[0], &win_under.children()[0]));
    assert!(Arc::ptr_eq(
        &shuf_node.data_sources[0],
        &win_under.children()[0].children()[0]
    ));
}

#[test]
fn window_clone_correlated_memory_redact_and_to_pb() {
    let mut vars = make_vars();
    let ctx = make_ctx(&mut vars);

    let col_a = Arc::new(Column {
        unique_id: 1,
        orig_name: "test.t2.a".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let col_b = Arc::new(Column {
        unique_id: 2,
        orig_name: "test.t2.b".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let col_w = Arc::new(Column {
        unique_id: 3,
        orig_name: "Column#3".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });

    let mk_cor = |uid: i64| {
        Expr::CorrelatedColumn(CorrelatedColumn::new(Column {
            unique_id: uid,
            ret_type: Arc::new(new_field_type(TypeLong)),
            ..Default::default()
        }))
        .into_ref()
    };

    let desc = WindowFuncDesc {
        base: BaseFuncDesc::from_parts(
            "row_number".to_owned(),
            vec![mk_cor(10)],
            Some(Arc::new(new_field_type(TypeLong))),
        ),
    };
    let frame = WindowFrame {
        tp: FrameType::Rows,
        start: Some(FrameBound {
            tp: BoundType::Preceding,
            num: 3,
            calc_funcs: vec![],
            ..Default::default()
        }),
        end: Some(FrameBound {
            tp: BoundType::Following,
            num: 5,
            calc_funcs: vec![],
            ..Default::default()
        }),
    };

    let mut win = PhysicalWindow {
        window_func_descs: vec![desc],
        partition_by: vec![SortItem {
            col: Arc::clone(&col_a),
            desc: false,
        }],
        order_by: vec![SortItem {
            col: Arc::clone(&col_b),
            desc: true,
        }],
        frame: Some(frame),
        store_tp: kv::TiFlash,
        ..Default::default()
    }
    .init(
        &ctx,
        Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..Default::default()
        })),
        0,
        vec![],
    );
    win.set_schema(new_schema(vec![
        Arc::clone(&col_a),
        Arc::clone(&col_b),
        Arc::clone(&col_w),
    ]));

    // ExtractCorrelatedCols
    let cor = win.extract_correlated_cols();
    assert_eq!(cor.len(), 1);
    assert_eq!(cor[0].column.unique_id, 10);

    // Clone & MemoryUsage
    let cloned = win.clone_plan().expect("clone_plan");
    assert_eq!(cloned.kind(), PhysicalKind::Window);
    assert!(win.memory_usage() > 0);
    assert_eq!(cloned.memory_usage(), win.memory_usage());

    // ExplainInfo with RedactLogDisable / RedactLogMarker / RedactLogEnable
    let exp_off = win.explain_info(&ctx);
    assert!(
        exp_off.contains("rows between 3 preceding and 5 following"),
        "exp_off={exp_off}"
    );
    drop(ctx);

    vars.enable_redact_log = RedactLogMarker.to_owned();
    let ctx_marker = make_ctx(&mut vars);
    let exp_marker = win.explain_info(&ctx_marker);
    assert!(
        exp_marker.contains("rows between ‹3› preceding and ‹5› following"),
        "exp_marker={exp_marker}"
    );
    drop(ctx_marker);

    vars.enable_redact_log = RedactLogEnable.to_owned();
    let ctx_on = make_ctx(&mut vars);
    let exp_on = win.explain_info(&ctx_on);
    assert!(
        exp_on.contains("rows between ? preceding and ? following"),
        "exp_on={exp_on}"
    );
    drop(ctx_on);

    vars.enable_redact_log = RedactLogDisable.to_owned();
    let ctx2 = make_ctx(&mut vars);

    // ToPB with a partial PhysicalSort -> PhysicalTableDual? Use partial Sort -> TableScan-free child test via error path
    // Build a partial PhysicalSort over a TableDual (TableDual.to_pb returns error, proving PhysicalWindow.to_pb
    // builds Window PB and recurses to child.to_pb).
    let mut sort = PhysicalSort {
        is_partial_sort: true,
        ..Default::default()
    }
    .init(&ctx2, Some(Arc::new(StatsInfo::default())), 0, vec![]);
    let dual: PhysicalPlanRef =
        Arc::new(PhysicalTableDual::default().init(&ctx2, Some(Arc::new(StatsInfo::default())), 0));
    sort.set_children(vec![dual]);
    win.window_func_descs[0].base.args.clear();
    win.set_children(vec![Arc::new(sort)]);

    let expr_ctx: BuildContextRef = ctx2.expr_ctx.clone();
    let pb_ctx = BuildPBContext {
        expr_ctx,
        client: Arc::new(MockClient),
        tiflash_fast_scan: false,
        tiflash_fine_grained_shuffle_batch_size: 1024,
        group_concat_max_len: ctx2.vars.group_concat_max_len,
        in_explain_stmt: false,
        warn_handler: None,
        extra_warnghandler: None,
        corr_values: None,
    };
    let err = win.to_pb(&pb_ctx, kv::TiFlash).unwrap_err();
    assert!(
        String::from_utf8_lossy(&err.error()).contains("TableDual"),
        "expected recursion into child ToPB, got {err:?}"
    );
}

#[test]
fn shuffle_cacheability_flat_plan_and_ndv_clamping() {
    let mut vars = make_vars();
    vars.set_window_concurrency(8);
    let mut ctx = make_ctx(&mut vars);

    let col_a = Arc::new(Column {
        unique_id: 1,
        orig_name: "test.t2.a".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let mut ds_stats = StatsInfo {
        row_count: 100.0,
        ..Default::default()
    };
    ds_stats.col_ndvs.insert(1, 3.0); // NDV = 3 < concurrency 8 -> clamps to 3

    let mut ds = PhysicalTableDual::default().init(&ctx, Some(Arc::new(ds_stats)), 0);
    ds.set_schema(new_schema(vec![Arc::clone(&col_a)]));
    let ds_ref: PhysicalPlanRef = Arc::new(ds);

    let mut sort = PhysicalSort::default().init(
        &ctx,
        Some(Arc::new(StatsInfo {
            row_count: 100.0,
            ..Default::default()
        })),
        0,
        vec![],
    );
    sort.set_children(vec![Arc::clone(&ds_ref)]);
    let sort_ref: PhysicalPlanRef = Arc::new(sort);

    let mut win = PhysicalWindow {
        partition_by: vec![SortItem {
            col: Arc::clone(&col_a),
            desc: false,
        }],
        ..Default::default()
    }
    .init(
        &ctx,
        Some(Arc::new(StatsInfo {
            row_count: 100.0,
            ..Default::default()
        })),
        0,
        vec![],
    );
    win.set_schema(new_schema(vec![Arc::clone(&col_a)]));
    win.set_children(vec![Arc::clone(&sort_ref)]);

    // optimize_by_shuffle4_window clamps concurrency from 8 down to NDV=3
    let mut shuf = optimize_by_shuffle4_window(&win, &ctx).expect("should shuffle");
    assert_eq!(shuf.concurrency, 3);
    assert!(shuf.memory_usage() > 0);
    let win_ref: PhysicalPlanRef = Arc::new(win);
    shuf.set_children(vec![win_ref]);
    let shuf_ref: PhysicalPlanRef = Arc::new(shuf);

    // post_optimize keeps PhysicalShuffle intact
    let shuf_post = post_optimize(&mut ctx, shuf_ref).expect("post_optimize");
    assert_eq!(shuf_post.kind(), PhysicalKind::Shuffle);

    // PhysicalShuffle is un-cacheable ("get a Shuffle plan")
    let (cacheable, reason) = is_plan_cacheable(ctx.vars, &shuf_post, 0, 0, false).unwrap();
    assert!(!cacheable);
    assert_eq!(reason, "get a Shuffle plan");

    // PhysicalShuffleReceiverStub: Init, MemoryUsage, un-cacheable, and FlatPhysicalPlan flattening
    let mut stub = PhysicalShuffleReceiverStub {
        data_source: Some(Arc::clone(&ds_ref)),
        ..Default::default()
    }
    .init(
        &ctx,
        Some(Arc::new(StatsInfo {
            row_count: 100.0,
            ..Default::default()
        })),
        0,
        vec![],
    );
    stub.set_schema(new_schema(vec![Arc::clone(&col_a)]));
    assert!(stub.memory_usage() > 0);
    assert!(!physical_plan_reads_kv(&stub));

    let stub_ref: PhysicalPlanRef = Arc::new(stub);
    let (stub_cacheable, stub_reason) =
        is_plan_cacheable(ctx.vars, &stub_ref, 0, 0, false).unwrap();
    assert!(!stub_cacheable);
    assert_eq!(stub_reason, "get a Shuffle plan");

    let flat = flatten_physical_plan(Some(&stub_ref), false).expect("flat plan");
    assert_eq!(flat.main.0.len(), 2);
    assert_eq!(
        flat.main.0[0].origin.kind(),
        PhysicalKind::ShuffleReceiverStub
    );
    assert_eq!(flat.main.0[1].origin.kind(), PhysicalKind::TableDual);
}

#[test]
fn mpp_window_requires_sort_items_all_for_partition() {
    let mut vars = make_vars();
    vars.set_system_var("tidb_allow_mpp", "ON").unwrap();
    vars.set_system_var("tidb_isolation_read_engines", "tikv,tiflash")
        .unwrap();
    let mut ctx = make_ctx(&mut vars);

    let col_a = Arc::new(Column {
        unique_id: 1,
        orig_name: "test.t2.a".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let col_b = Arc::new(Column {
        unique_id: 2,
        orig_name: "test.t2.b".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let col_w = Arc::new(Column {
        unique_id: 3,
        orig_name: "Column#3".to_owned(),
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });

    let mut tbl = (*make_t2()).clone();
    tbl.tiflash_replica = Some(Box::new(TiFlashReplicaInfo {
        count: 1,
        available: true,
        ..Default::default()
    }));
    let cols_info = tbl.columns.clone().unwrap_or_default();
    let mut ds = DataSource::init(
        &ctx,
        Arc::new(tbl),
        CIStr::new("test"),
        cols_info,
        new_schema(vec![Arc::clone(&col_a), Arc::clone(&col_b)]),
        0,
    );
    ds.possible_access_paths = vec![AccessPath {
        store_type: kv::TiFlash,
        ..Default::default()
    }];
    ds.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..Default::default()
    })));
    let ds_id = ctx.arena.alloc(Box::new(ds));

    let desc = WindowFuncDesc {
        base: BaseFuncDesc::from_parts(
            "row_number".to_owned(),
            vec![],
            Some(Arc::new(new_field_type(TypeLong))),
        ),
    };
    let mut lw = LogicalWindow::init(
        vec![desc],
        vec![SortItem {
            col: Arc::clone(&col_a),
            desc: false,
        }],
        vec![SortItem {
            col: Arc::clone(&col_b),
            desc: false,
        }],
        None,
        &mut ctx,
        0,
    );
    lw.set_children(vec![ds_id]);
    lw.sp.set_schema(Some(new_schema(vec![
        Arc::clone(&col_a),
        Arc::clone(&col_b),
        Arc::clone(&col_w),
    ])));
    lw.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        ..Default::default()
    })));
    assert!(
        lw.can_push_to_cop(&ctx, kv::TiFlash),
        "test fixture must be TiFlash-pushable"
    );

    // 1. Global sort requirement (`sort_items` non-empty, `sort_items_for_partition` empty):
    //    `!prop.is_sort_item_all_for_partition()` MUST suppress TiFlash MPP candidates,
    //    returning only the TiDB RootTask PhysicalWindow (Go exhaust_physical_plans.go:2592).
    let prop_global_order = PhysicalProperty {
        task_tp: RootTaskType,
        expected_cnt: f64::MAX,
        sort_items: vec![SortItem {
            col: Arc::clone(&col_a),
            desc: false,
        }],
        sort_items_for_partition: vec![],
        ..Default::default()
    };
    assert!(!prop_global_order.is_sort_item_all_for_partition());
    let (plans, _) =
        exhaust_physical_plans4_logical_window(&lw, &ctx, &prop_global_order).expect("exhaust");
    let tiflash_cnt = plans
        .iter()
        .filter(|p| {
            p.as_any()
                .downcast_ref::<PhysicalWindow>()
                .is_some_and(|w| w.store_tp == kv::TiFlash)
        })
        .count();
    assert_eq!(
        tiflash_cnt, 0,
        "MPP PhysicalWindow must not be generated when !prop.is_sort_item_all_for_partition()"
    );
    assert_eq!(
        plans.len(),
        1,
        "TiDB RootTask PhysicalWindow still generated"
    );

    // 2. Partition-local sort requirement (`sort_items_for_partition` matches `sort_items`):
    //    `prop.is_sort_item_all_for_partition()` is true, so the TiFlash MPP candidate IS emitted.
    let prop_partition_order = PhysicalProperty {
        task_tp: MppTaskType,
        expected_cnt: f64::MAX,
        sort_items: vec![SortItem {
            col: Arc::clone(&col_a),
            desc: false,
        }],
        sort_items_for_partition: vec![SortItem {
            col: Arc::clone(&col_a),
            desc: false,
        }],
        ..Default::default()
    };
    assert!(prop_partition_order.is_sort_item_all_for_partition());
    let (mpp_plans, _) =
        exhaust_physical_plans4_logical_window(&lw, &ctx, &prop_partition_order).expect("exhaust");
    assert_eq!(mpp_plans.len(), 1);
    let mpp_win = mpp_plans[0]
        .as_any()
        .downcast_ref::<PhysicalWindow>()
        .expect("PhysicalWindow");
    assert_eq!(mpp_win.store_tp, kv::TiFlash);
}
