//! `buildDataSource` on a table whose clustered primary key covers a column that is not public.
//!
//! Go v8.5.8 (`pkg/planner/core/logical_plan_builder.go`, `buildDataSource`) would keep the nil
//! entry that `indexInfo2ColsImpl` puts for the missing column in `CommonHandleCols`. No DDL of
//! v8.5.8 leaves a clustered primary key column in a non-public state (see the D09.1 spec,
//! section 7a), so tidb-rs reports an internal invariant error instead of planning with a hole
//! in the handle columns. The same table with the column public plans normally.

mod govec_plan;

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{PriKeyFlag, SQLMode, TypeLonglong, TypeVarchar};
use tidb_model::{
    ColumnInfo, IndexColumn, IndexInfo, SchemaState, StatePublic, StateWriteOnly, TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_stmt;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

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

struct MockIS {
    table: Arc<TableInfo>,
}

impl InfoSchemaLookup for MockIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test" && table.l == self.table.name.l {
            Ok(Arc::clone(&self.table))
        } else {
            Err(tidb_base::errors::new(format!(
                "table {}.{} not found",
                schema.o, table.o
            )))
        }
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok((self.table.id == id).then(|| Arc::clone(&self.table)))
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (self.table.id == id).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Self {
            table: Arc::clone(&self.table),
        })
    }
}

fn col(
    id: i64,
    offset: isize,
    name: &str,
    tp: u8,
    pk: bool,
    state: SchemaState,
) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(tp);
    if tp == TypeVarchar {
        ft.set_flen(32);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    } else {
        ft.set_flen(20);
        ft.set_charset("binary");
        ft.set_collate("binary");
    }
    ft.set_decimal(0);
    if pk {
        ft.add_flag(PriKeyFlag);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state,
        ..Default::default()
    })
}

/// `CREATE TABLE t (a VARCHAR(32), b BIGINT, c BIGINT, PRIMARY KEY (a, b) CLUSTERED)`, with the
/// state of `b` (a column of the clustered primary key) and of the primary key given.
///
/// With a public primary key over a non-public column, Go (and tidb-rs, which follows it) stops
/// earlier: the generated-column check of `buildDataSource` (logical_plan_builder.go:5237-5248)
/// reads `tbl.Cols()[indexCol.Offset]`, a nil column, and dereferences it. Only metadata whose
/// primary key is not public either reaches the `CommonHandleCols` step.
fn clustered_table(b_state: SchemaState, pk_state: SchemaState) -> Arc<TableInfo> {
    let pk = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("PRIMARY"),
        table: CIStr::new("t"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("a"),
                offset: 0,
                length: UnspecifiedLength,
                ..Default::default()
            },
            IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: UnspecifiedLength,
                ..Default::default()
            },
        ]),
        primary: true,
        unique: true,
        state: pk_state,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: 100,
        name: CIStr::new("t"),
        is_common_handle: true,
        common_handle_version: 1,
        state: StatePublic,
        columns: Some(vec![
            col(1, 0, "a", TypeVarchar, true, StatePublic),
            col(2, 1, "b", TypeLonglong, true, b_state),
            col(3, 2, "c", TypeLonglong, false, StatePublic),
        ]),
        indices: Some(vec![pk]),
        ..Default::default()
    })
}

fn plan(table: Arc<TableInfo>, sql: &str) -> Result<(), Error> {
    collate::set_new_collation_enabled_for_test(true);
    let is = MockIS { table };
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode(0).0;
    let eval_ctx = es::new_eval_context(vec![]);
    let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(eval_ctx)]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(govec_plan::MockClient));
    let mut stmts = parse(sql, &ParseOptions::default()).expect("parse");
    let mut stmt = stmts.stmts.remove(0);
    let mut node_w = new_node_w(&mut stmt);
    optimize_stmt(&mut ctx, &mut node_w, &is, None).map(|_| ())
}

#[test]
fn clustered_primary_key_over_a_non_public_column_is_an_internal_error() {
    plan(clustered_table(StatePublic, StatePublic), "SELECT c FROM t")
        .expect("public primary key columns");

    let err = plan(
        clustered_table(StateWriteOnly, StateWriteOnly),
        "SELECT c FROM t",
    )
    .expect_err("a clustered primary key column that is not public");
    assert_eq!(err.code(), 1815, "{err}");
    assert_eq!(
        err.to_string(),
        "[planner:1815]a column of the clustered primary key is not public"
    );
}
