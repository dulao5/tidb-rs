//! WEIGHT_STRING with a FieldLen that wraps to a negative length (ruling R71, #996): the
//! rewriter builds it as Go does, and evaluation returns ERROR 3064 where Go panics.
//!
//! Kept apart from `govec_rewrite.rs`, whose replay switches the process-global new-collation
//! mode per record while this test reads it: Cargo runs each integration-test file as its own
//! process (#1049).

use std::sync::Arc;

use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::utc;
use tidb_expression::expression::table_info_to_schema_and_names;
use tidb_model::TableInfo;
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::expression_rewriter::rewrite_ast_expr_with_full_plan_ctx;
use tidb_sessionctx::exprctx::BuildContextRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::error::ErrUnknownSystemVar;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_base::Error> {
        tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .ok_or_else(|| {
                ErrUnknownSystemVar.fast_gen_by_args(tidb_base::go_args![name.to_owned()])
            })
    }
    fn set_global_sys_var_only(
        &mut self,
        _: &str,
        _: &str,
        _: bool,
    ) -> Result<(), tidb_base::Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), tidb_base::Error> {
        Ok(())
    }
}

#[test]
fn weight_string_negative_field_len_eval_time_r71() {
    use tidb_base::mysql::{self, TypeVarchar};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, eval_expr};
    use tidb_model::{ColumnInfo, StatePublic};
    use tidb_parser::types::ETString;
    use tidb_types::field_type_builder::new_field_type_builder;

    let ft_s = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(32)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_bin")
        .build_p();
    let col = ColumnInfo {
        id: 1,
        name: CIStr::new("s"),
        offset: 0,
        field_type: ft_s.clone(),
        state: StatePublic,
        ..ColumnInfo::default()
    };
    let ti = TableInfo {
        id: 1,
        name: CIStr::new("t"),
        state: StatePublic,
        columns: Some(vec![Arc::new(col)]),
        ..TableInfo::default()
    };

    let rewrite_sql = |sql: &str| {
        let out = parse(sql, &ParseOptions::default()).unwrap();
        let Stmt::Select(sel) = out.stmts.into_iter().next().unwrap() else {
            panic!("expected SELECT");
        };
        let field = sel.fields.fields[0].expr.as_ref().unwrap();
        let wh = Arc::new(new_static_warn_handler(0));
        let uv = tidb_sessionctx::variable::uservars::new_user_vars();
        let ev = es::new_eval_context(vec![
            es::with_warn_handler(Some(Arc::clone(&wh) as _)),
            es::with_location(Some(utc())),
            es::with_current_db("test".to_owned()),
            es::with_user_vars_reader(Arc::clone(&uv) as _),
        ]);
        let ctx = es::new_expr_context(vec![
            es::with_eval_ctx(ev),
            es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
            es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
        ]);
        let ctx_ref: BuildContextRef = Arc::clone(&ctx) as _;
        let (schema, names) =
            table_info_to_schema_and_names(&ctx_ref, &CIStr::new("test"), &ti).unwrap();
        let names: Vec<Arc<_>> = names.into_iter().map(Arc::new).collect();
        let mut vars = SessionVars::new(Box::new(Acc));
        vars.stmt_ctx().set_warn_handler(Arc::clone(&wh) as _);
        for _ in 0..schema.len() {
            vars.alloc_plan_column_id();
        }
        let mut pctx = PlanCtx::new(&mut vars, Arc::clone(&ctx) as _);
        let res =
            rewrite_ast_expr_with_full_plan_ctx(&mut pctx, field, Some(&schema), &names, false);
        (res, ctx_ref)
    };

    // 1. Column inputs with negative wrapped FieldLen build cleanly at plan/rewrite time,
    //    succeed on empty tables and all-NULL chunks, and return 3064 on non-NULL rows (R71 / #996).
    for (sql, expected_len) in [
        (
            "SELECT WEIGHT_STRING(s AS CHAR(18446744073709551615)) FROM t",
            "-1",
        ),
        (
            "SELECT WEIGHT_STRING(s AS BINARY(18446744073709551615)) FROM t",
            "-1",
        ),
        (
            "SELECT WEIGHT_STRING(s AS CHAR(9223372036854775808)) FROM t",
            "-9223372036854775808",
        ),
    ] {
        let (res, ctx_ref) = rewrite_sql(sql);
        let (expr, _) = res.unwrap_or_else(|e| panic!("{sql}: unexpected build error: {e}"));
        let ectx = ctx_ref.get_eval_ctx();
        let st = EvalState::new();

        // Empty table (0 rows): returns empty result with no error, matching Go v8.5.8.
        let empty_chk = new_chunk_with_capacity(std::slice::from_ref(&ft_s), 0);
        let mut rpn = RpnState::default();
        let mut out_col = rt::empty_column();
        eval_expr(
            &*ectx,
            &st,
            &mut rpn,
            true,
            &expr,
            ETString,
            &empty_chk,
            &mut out_col,
        )
        .unwrap();
        assert_eq!(out_col.rows(), 0, "{sql}: empty table should yield 0 rows");

        // All-NULL rows: returns NULL with no error, matching Go v8.5.8.
        let mut null_chk = new_chunk_with_capacity(std::slice::from_ref(&ft_s), 2);
        null_chk.append_null(0);
        null_chk.append_null(0);
        let mut out_col = rt::empty_column();
        eval_expr(
            &*ectx,
            &st,
            &mut rpn,
            true,
            &expr,
            ETString,
            &null_chk,
            &mut out_col,
        )
        .unwrap();
        assert_eq!(out_col.rows(), 2);
        assert!(out_col.is_null(0) && out_col.is_null(1));

        // Non-empty non-NULL row: returns ERROR 3064 instead of Go's slice-bounds panic.
        let mut non_empty = new_chunk_with_capacity(std::slice::from_ref(&ft_s), 1);
        non_empty.append_string(0, b"a");
        let mut out_col = rt::empty_column();
        let err = eval_expr(
            &*ectx,
            &st,
            &mut rpn,
            true,
            &expr,
            ETString,
            &non_empty,
            &mut out_col,
        )
        .unwrap_err();
        assert_eq!(
            err.code(),
            mysql::ErrIncorrectType as isize,
            "{sql}: got {err}"
        );
        let err_bytes = err.error();
        let msg = String::from_utf8_lossy(&err_bytes);
        assert!(
            msg.contains(expected_len) && msg.contains("weight_string"),
            "{sql}: unexpected error message: {msg}"
        );
    }

    // 2. NULL constant input builds & folds/evaluates to NULL without error, matching Go.
    let (res, ctx_ref) =
        rewrite_sql("SELECT WEIGHT_STRING(NULL AS CHAR(18446744073709551615)) FROM t");
    let (expr, _) = res.unwrap();
    let ectx = ctx_ref.get_eval_ctx();
    let st = EvalState::new();
    assert!(
        expr.eval_string(&*ectx, &st, tidb_chunk::Row::default())
            .unwrap()
            .is_none()
    );

    // 3. Non-NULL constant input returns 3064 when evaluated (either during constant folding or eval).
    let (res, ctx_ref) =
        rewrite_sql("SELECT WEIGHT_STRING('a' AS CHAR(18446744073709551615)) FROM t");
    let err = match res {
        Err(e) => e,
        Ok((expr, _)) => expr
            .eval_string(
                &*ctx_ref.get_eval_ctx(),
                &EvalState::new(),
                tidb_chunk::Row::default(),
            )
            .unwrap_err(),
    };
    assert_eq!(err.code(), mysql::ErrIncorrectType as isize, "got {err}");
}
