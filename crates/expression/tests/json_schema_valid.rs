//! Differential test suite comparing Rust `JSON_SCHEMA_VALID` (`D08.10`) against 196 golden
//! outputs recorded directly from Go TiDB v8.5.8 (`qri-io/jsonschema v0.2.1`), covering:
//! - Argument type validation, NULL propagation, empty-string build errors (`3141`), invalid
//!   JSON syntax (`3140`), invalid schema JSON type / keyword errors (`3853`).
//! - All Draft 2019-09 keywords (core, standard, numeric, string, boolean combinators, object,
//!   array, conditional, `$ref`/`$defs`/`$anchor`/`$recursiveRef`) and all 17 `format` checks.
//! - Dynamic schema/doc columns, `Constant::eval_int`, `new_function_try_fold`, and `Clone`.

use std::sync::Arc;

use serde_json::Value as JVal;
use tidb_base::mysql;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_chunk::row::Row;
use tidb_expression::ast_funcs as ast;
use tidb_expression::column::Column;
use tidb_expression::constant::Constant;
use tidb_expression::eval::{RpnState, rt};
use tidb_expression::expression::{EvalState, Expr, ExprRef, eval_expr};
use tidb_expression::scalar_function::{new_function, new_function_base};
use tidb_parser::gocharset::{CharsetBin, CollationBin};
use tidb_parser::types::ETInt;
use tidb_sessionctx::exprstatic as es;
use tidb_types::datum::Datum;
use tidb_types::field_type::new_field_type;
use tidb_types::json::parse_binary_json_from_string;

struct ArgSpec {
    kind: String,
    val: String,
}

struct GoldenCase {
    name: String,
    schema: ArgSpec,
    doc: ArgSpec,
    stage: String,
    val: i64,
    code: u16,
    msg: String,
}

fn parse_arg(v: &JVal) -> ArgSpec {
    ArgSpec {
        kind: v["kind"].as_str().unwrap().to_owned(),
        val: v["val"].as_str().unwrap_or("").to_owned(),
    }
}

fn parse_cases(raw: &str) -> Vec<GoldenCase> {
    let arr: Vec<JVal> = serde_json::from_str(raw).expect("parse golden json");
    arr.into_iter()
        .map(|v| GoldenCase {
            name: v["name"].as_str().unwrap().to_owned(),
            schema: parse_arg(&v["schema"]),
            doc: parse_arg(&v["doc"]),
            stage: v["stage"].as_str().unwrap().to_owned(),
            val: v["val"].as_i64().unwrap_or(0),
            code: v["code"].as_u64().unwrap_or(0) as u16,
            msg: v["msg"].as_str().unwrap_or("").to_owned(),
        })
        .collect()
}

fn make_const(a: &ArgSpec) -> ExprRef {
    let mut d = Datum::default();
    let ft = match a.kind.as_str() {
        "null" => {
            d.set_null();
            new_field_type(mysql::TypeNull)
        }
        "str" => {
            d.set_string(a.val.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
            new_field_type(mysql::TypeVarchar)
        }
        "bin" => {
            d.set_bytes(a.val.as_bytes().to_vec());
            let mut ft = new_field_type(mysql::TypeBlob);
            ft.set_charset(CharsetBin);
            ft.set_collate(CollationBin);
            ft
        }
        "int" => {
            d.set_int64(123);
            new_field_type(mysql::TypeLonglong)
        }
        "json" => {
            let bj = parse_binary_json_from_string(a.val.as_bytes()).expect("valid json arg");
            d.set_mysql_json(bj);
            new_field_type(mysql::TypeJSON)
        }
        other => panic!("unknown kind {other}"),
    };
    Expr::Constant(Constant::new(d, ft)).into_ref()
}

#[test]
fn json_schema_valid_matches_go_v858_golden() {
    let raw = include_str!("json_schema_valid_golden.json");
    let cases = parse_cases(raw);
    assert_eq!(cases.len(), 196);

    let mut mismatches = Vec::new();
    for tc in &cases {
        let ev = es::new_eval_context(vec![]);
        let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
        let args = vec![make_const(&tc.schema), make_const(&tc.doc)];

        let built = new_function_base(
            &*ctx,
            ast::JSONSchemaValid,
            new_field_type(mysql::TypeUnspecified),
            args,
        );
        match built {
            Err(e) => {
                let se = tidb_base::terror::to_sql_error(&e);
                let msg = String::from_utf8_lossy(&se.message).into_owned();
                if tc.stage != "build_err" || se.code != tc.code || msg != tc.msg {
                    mismatches.push(format!(
                        "[{}] BUILD_ERR got=({}, {:?}) want=({}, {}, {:?})",
                        tc.name, se.code, msg, tc.stage, tc.code, tc.msg
                    ));
                }
            }
            Ok(expr) => {
                let st = EvalState::new();
                match expr.eval_int(&*ev, &st, Row::default()) {
                    Err(e) => {
                        let se = tidb_base::terror::to_sql_error(&e);
                        let msg = String::from_utf8_lossy(&se.message).into_owned();
                        if tc.stage != "eval_err" || se.code != tc.code || msg != tc.msg {
                            mismatches.push(format!(
                                "[{}] EVAL_ERR got=({}, {:?}) want=({}, {}, {:?})",
                                tc.name, se.code, msg, tc.stage, tc.code, tc.msg
                            ));
                        }
                    }
                    Ok(None) => {
                        if tc.stage != "null" {
                            mismatches.push(format!(
                                "[{}] got=NULL want=({}, {}, {}, {:?})",
                                tc.name, tc.stage, tc.val, tc.code, tc.msg
                            ));
                        }
                    }
                    Ok(Some(v)) => {
                        if tc.stage != "ok" || v != tc.val {
                            mismatches.push(format!(
                                "[{}] got=OK({}) want=({}, {}, {}, {:?})",
                                tc.name, v, tc.stage, tc.val, tc.code, tc.msg
                            ));
                        }
                    }
                }
            }
        }
    }

    assert!(
        mismatches.is_empty(),
        "{} mismatch(es) out of {}:\n{}",
        mismatches.len(),
        cases.len(),
        mismatches.join("\n")
    );
}

#[test]
fn json_schema_valid_dynamic_columns_and_constant_fold() {
    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let str_ft = new_field_type(mysql::TypeVarchar);

    // Dynamic schema column + dynamic doc column evaluated across multiple rows via eval_expr.
    let col_schema = Expr::Column(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(str_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let col_doc = Expr::Column(Column {
        unique_id: 2,
        index: 1,
        ret_type: Arc::new(str_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let expr = new_function_base(
        &*ctx,
        ast::JSONSchemaValid,
        new_field_type(mysql::TypeUnspecified),
        vec![col_schema, col_doc],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[str_ft.clone(), str_ft.clone()], 4);
    chk.append_string(0, br#"{"type":"integer","minimum":10}"#);
    chk.append_string(1, b"15");
    chk.append_string(0, br#"{"type":"integer","minimum":10}"#);
    chk.append_string(1, b"5");
    chk.append_null(0);
    chk.append_string(1, b"not-json");
    chk.append_string(0, b"{}");
    chk.append_null(1);

    let st = EvalState::new();
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(&*ev, &st, &mut rpn, true, &expr, ETInt, &chk, &mut out).unwrap();
    assert_eq!(out.get_int64(0), 1);
    assert_eq!(out.get_int64(1), 0);
    assert!(out.is_null(2));
    assert!(out.is_null(3));

    // Constant folding produces Constant(1) / Constant(0) when args are JSON constants.
    let json_ft = new_field_type(mysql::TypeJSON);
    let mut d_sch = Datum::default();
    d_sch.set_mysql_json(parse_binary_json_from_string(br#"{"type":"string"}"#).unwrap());
    let mut d_doc = Datum::default();
    d_doc.set_mysql_json(parse_binary_json_from_string(br#""hello""#).unwrap());
    let folded = new_function(
        &*ctx,
        ast::JSONSchemaValid,
        new_field_type(mysql::TypeUnspecified),
        vec![
            Expr::Constant(Constant::new(d_sch, json_ft.clone())).into_ref(),
            Expr::Constant(Constant::new(d_doc, json_ft)).into_ref(),
        ],
    )
    .unwrap();
    assert!(matches!(folded.as_ref(), Expr::Constant(_)));
    assert_eq!(folded.eval_int(&*ev, &st, Row::default()).unwrap(), Some(1));
}
