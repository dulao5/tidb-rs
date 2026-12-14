//! Regression tests for output column metadata flags after aggregation elimination.

#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    BinaryFlag, NotNullFlag, PriKeyFlag, SQLMode, TypeLong, UnsignedFlag, has_not_null_flag,
};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::optimizer::{adjust_optimization_flags, do_optimize_plan};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::physicalop::PhysicalPlanRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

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

struct MockIs(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for MockIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if let Some(t) = self.0.iter().find(|t| t.name.l == table.l) {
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
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs(self.0.clone()))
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

fn int_col(id: i64, offset: isize, name: &str, not_null: bool, pk: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
    if not_null {
        ft.add_flag(NotNullFlag);
    }
    if pk {
        ft.add_flag(PriKeyFlag);
    }
    Arc::new(ColumnInfo {
        id,
        offset,
        name: CIStr::new(name),
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn test_schema() -> Arc<MockIs> {
    // CREATE TABLE t (a INT PRIMARY KEY, b INT);
    // CREATE TABLE t2 (a INT PRIMARY KEY, b INT NOT NULL);
    let t = Arc::new(TableInfo {
        id: 1,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![
            int_col(1, 0, "a", true, true),
            int_col(2, 1, "b", false, false),
        ]),
        state: StatePublic,
        pk_is_handle: true,
        ..Default::default()
    });
    let t2 = Arc::new(TableInfo {
        id: 2,
        dbid: 1,
        name: CIStr::new("t2"),
        columns: Some(vec![
            int_col(1, 0, "a", true, true),
            int_col(2, 1, "b", true, false),
        ]),
        state: StatePublic,
        pk_is_handle: true,
        ..Default::default()
    });
    Arc::new(MockIs(vec![t, t2]))
}

fn optimize_sql(sql: &str) -> Result<PhysicalPlanRef, Error> {
    collate::set_new_collation_enabled_for_test(true);
    let parsed = parse(sql, &ParseOptions::default()).map_err(|e| Error::plain(e.to_string()))?;
    let mut stmt = parsed.stmts.into_iter().next().expect("one stmt");
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.sql_mode = 0;
    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);

    let is = InfoSchemaHandle(test_schema() as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is.clone()),
                ..Default::default()
            })],
        );
        res?;
        node.get_resolve_context()
    };

    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), Some(Arc::new(new_qb_hint_handler())));
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);

    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(vars.sql_mode)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));

    let lp = builder.build(&mut ctx, &stmt)?;
    let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag())
        & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
    let (phys, _) = do_optimize_plan(&mut ctx, flag, lp)?;
    Ok(phys)
}

#[test]
fn bit_agg_group_by_pk_having_clears_not_null_flag() {
    // Matches `planner/cascades/integration:117`: `GROUP BY a` on PK triggers
    // `AggregationEliminator`, and `HAVING` introduces a top trim `LogicalProjection`
    // that reassigns `UniqueID`s while sharing `*FieldType` pointers in Go.
    let sql = "SELECT count(b), sum(b), avg(b), b, max(b), min(b), \
               bit_and(b), bit_or(b), bit_xor(b) \
               FROM t GROUP BY a HAVING sum(b) >= 0 AND count(b) >= 0 ORDER BY b";
    let p = optimize_sql(sql).unwrap();
    let cols = &p.schema().columns;
    assert_eq!(cols.len(), 9);
    for (idx, name) in [(6, "bit_and(b)"), (7, "bit_or(b)"), (8, "bit_xor(b)")] {
        let flag = cols[idx].ret_type.get_flag();
        assert_eq!(
            flag,
            UnsignedFlag | BinaryFlag,
            "{name}: expected UNSIGNED|BINARY without NOT_NULL, got flag={flag:#x}"
        );
    }

    // Derived table above the eliminated GROUP BY ... HAVING must also see cleared NOT_NULL.
    let nested = "SELECT x, y, z FROM (\
                  SELECT bit_and(b) AS x, bit_or(b) AS y, bit_xor(b) AS z \
                  FROM t GROUP BY a HAVING sum(b) >= 0 AND count(b) >= 0 ORDER BY b\
                  ) sub";
    let p_nested = optimize_sql(nested).unwrap();
    for (idx, name) in [(0, "x"), (1, "y"), (2, "z")] {
        let flag = p_nested.schema().columns[idx].ret_type.get_flag();
        assert_eq!(
            flag,
            UnsignedFlag | BinaryFlag,
            "nested {name}: expected UNSIGNED|BINARY without NOT_NULL, got flag={flag:#x}"
        );
    }

    // Control: non-eliminated aggregation (no GROUP BY on PK) keeps NOT_NULL|UNSIGNED|BINARY.
    let p_no_elim = optimize_sql("SELECT bit_and(b), bit_or(b), bit_xor(b) FROM t").unwrap();
    for (idx, name) in [(0, "bit_and(b)"), (1, "bit_or(b)"), (2, "bit_xor(b)")] {
        let flag = p_no_elim.schema().columns[idx].ret_type.get_flag();
        assert!(
            has_not_null_flag(flag),
            "non-eliminated {name}: expected NOT_NULL preserved, got flag={flag:#x}"
        );
        assert_eq!(flag, NotNullFlag | UnsignedFlag | BinaryFlag);
    }
}

#[test]
fn union_over_eliminated_bit_agg_preserves_not_null_flag() {
    // In Go `buildProjection4Union`, each non-NULL-only union output column gets a fresh
    // `*types.FieldType` from `types.AggFieldType` (`logical_plan_builder.go:2002`), separate
    // from the child projection's `RetType` (`:2093-2095`). Eliminating `bit_and`/`bit_xor`
    // in a union branch must therefore NOT clear `NOT_NULL` on `LogicalUnionAll.schema()` or
    // any ancestor above the union.
    let cases: &[(&str, usize)] = &[
        (
            "SELECT a, bit_and(b) x FROM t GROUP BY a UNION ALL SELECT a, bit_and(b) FROM t GROUP BY a",
            1,
        ),
        (
            "SELECT a, bit_and(b) x FROM t GROUP BY a UNION SELECT a, bit_and(b) FROM t GROUP BY a",
            1,
        ),
        (
            "SELECT bit_and(b) x FROM t GROUP BY a UNION ALL SELECT bit_and(b) FROM t2 GROUP BY a",
            0,
        ),
        (
            "SELECT bit_xor(b) x FROM t2 GROUP BY a UNION ALL SELECT bit_xor(b) FROM t GROUP BY a",
            0,
        ),
        (
            "SELECT * FROM (SELECT a, bit_and(b) x FROM t GROUP BY a UNION ALL SELECT a, bit_and(b) FROM t GROUP BY a) u",
            1,
        ),
        (
            "SELECT x FROM (SELECT bit_and(b) x FROM t GROUP BY a UNION ALL SELECT bit_and(b) FROM t GROUP BY a) u WHERE x IS NOT NULL",
            0,
        ),
        (
            "SELECT * FROM (SELECT bit_and(b) x FROM t GROUP BY a HAVING count(b) >= 0) s UNION ALL SELECT bit_and(b) FROM t GROUP BY a",
            0,
        ),
    ];
    for &(sql, col_idx) in cases {
        let p = optimize_sql(sql).unwrap();
        let flag = p.schema().columns[col_idx].ret_type.get_flag();
        assert_eq!(
            flag,
            NotNullFlag | UnsignedFlag | BinaryFlag,
            "{sql}: union over eliminated bit-agg must keep NOT_NULL|UNSIGNED|BINARY (0xa1), got {flag:#x}"
        );
    }

    // Control: when the other union branch is literal NULL, buildProjection4Union itself
    // clears NOT_NULL on the union schema (0xa0).
    let p_null =
        optimize_sql("SELECT bit_and(b) x FROM t GROUP BY a UNION ALL SELECT NULL").unwrap();
    let flag_null = p_null.schema().columns[0].ret_type.get_flag();
    assert_eq!(
        flag_null,
        UnsignedFlag | BinaryFlag,
        "UNION ALL with literal NULL must still clear NOT_NULL (0xa0), got {flag_null:#x}"
    );
}
