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

fn eval_schema_doc(schema: &str, doc: &str) -> Result<Option<i64>, (u16, String, String)> {
    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let args = vec![
        make_const(&ArgSpec {
            kind: "str".to_owned(),
            val: schema.to_owned(),
        }),
        make_const(&ArgSpec {
            kind: "str".to_owned(),
            val: doc.to_owned(),
        }),
    ];
    let expr = new_function_base(
        &*ctx,
        ast::JSONSchemaValid,
        new_field_type(mysql::TypeUnspecified),
        args,
    )
    .map_err(|e| {
        let se = tidb_base::terror::to_sql_error(&e);
        (
            se.code,
            se.state.clone(),
            String::from_utf8_lossy(&se.message).into_owned(),
        )
    })?;
    let st = EvalState::new();
    expr.eval_int(&*ev, &st, Row::default()).map_err(|e| {
        let se = tidb_base::terror::to_sql_error(&e);
        (
            se.code,
            se.state.clone(),
            String::from_utf8_lossy(&se.message).into_owned(),
        )
    })
}

/// Builds a deep acyclic `allOf` + `$ref` chain of `n` `$defs` stages (exceeding the old
/// 512-frame recursion cap when `n >= 260`, or nested 60–90+ levels deep) validating an integer
/// leaf (valid for `42`, invalid for `"nope"`).
fn build_allof_ref_chain_schema(n: usize) -> String {
    let mut defs = String::new();
    for i in 0..n {
        if i > 0 {
            defs.push(',');
        }
        if i + 1 < n {
            defs.push_str(&format!(
                r##""d{i}":{{"allOf":[{{"$ref":"#/$defs/d{}"}}]}}"##,
                i + 1
            ));
        } else {
            defs.push_str(&format!(r#""d{i}":{{"type":"integer","minimum":10}}"#));
        }
    }
    format!(r##"{{"$defs":{{{defs}}},"$ref":"#/$defs/d0"}}"##)
}

/// Builds a nested object `{"a":{"a":...{"a":leaf}...}}` with `depth` wrapper objects.
fn build_nested_object(depth: usize, leaf: &str) -> String {
    let mut s = String::new();
    for _ in 0..depth {
        s.push_str(r#"{"a":"#);
    }
    s.push_str(leaf);
    for _ in 0..depth {
        s.push('}');
    }
    s
}

#[test]
fn json_schema_valid_cyclic_ref_returns_3853_and_deep_nesting_succeeds() {
    // 1. Cyclic `$ref` / `$recursiveRef` schemas MUST fail with ErrInvalidJSONType (3853 / 22032)
    // instead of crashing or silently returning 1.
    let cyclic_cases = [
        (r##"{"$ref":"#"}"##, "123"),
        (r##"{"$ref":"#"}"##, "{}"),
        (r##"{"anyOf":[{"$ref":"#"},{"type":"string"}]}"##, "123"),
        (
            r##"{"anyOf":[{"$ref":"#"},{"type":"string"}]}"##,
            r#""hello""#,
        ),
        (r##"{"anyOf":[{"type":"string"},{"$ref":"#"}]}"##, "123"),
        (
            r##"{"anyOf":[{"type":"string"},{"$ref":"#"}]}"##,
            r#""hello""#,
        ),
        (r##"{"oneOf":[{"$ref":"#"},{"type":"integer"}]}"##, "1"),
        (r##"{"not":{"$ref":"#"}}"##, "1"),
        (r##"{"if":{"$ref":"#"},"then":true}"##, "1"),
        (
            r##"{"$defs":{"a":{"$ref":"#/$defs/b"},"b":{"$ref":"#/$defs/a"}},"$ref":"#/$defs/a"}"##,
            "1",
        ),
        (
            r##"{"$defs":{"a":{"allOf":[{"$ref":"#/$defs/a"}]}},"$ref":"#/$defs/a"}"##,
            "1",
        ),
        (
            r##"{"$id":"https://example.com/root","$recursiveAnchor":true,"$recursiveRef":"#"}"##,
            "1",
        ),
    ];
    for (schema, doc) in cyclic_cases {
        let err = eval_schema_doc(schema, doc).expect_err(&format!(
            "expected 3853 cyclic error for schema={schema} doc={doc}"
        ));
        assert_eq!(
            err.0,
            mysql::ErrInvalidJSONType,
            "schema={schema} doc={doc} err={err:?}"
        );
        assert_eq!(err.1, "22032", "schema={schema} doc={doc} err={err:?}");
        assert!(
            err.2.contains("cyclic $ref"),
            "schema={schema} doc={doc} unexpected msg: {}",
            err.2
        );
    }

    // 2. Deep finite `allOf` + `$ref` chains (60, 90, 400 stages -> >800 validation frames)
    // must evaluate accurately (1 for valid, 0 for invalid) with no 512-depth truncation.
    for stages in [60usize, 90, 400] {
        let schema = build_allof_ref_chain_schema(stages);
        assert_eq!(
            eval_schema_doc(&schema, "42"),
            Ok(Some(1)),
            "stages={stages} valid doc"
        );
        assert_eq!(
            eval_schema_doc(&schema, "5"),
            Ok(Some(0)),
            "stages={stages} invalid minimum"
        );
        assert_eq!(
            eval_schema_doc(&schema, r#""str""#),
            Ok(Some(0)),
            "stages={stages} invalid type"
        );
    }

    // 3. Legitimate deep recursive schema (`allOf` + `$ref` + `properties`) across 90 nested
    // document levels (each level enters node -> allOf -> properties -> $ref -> 360+ frames;
    // combined with a 10-stage allOf+$ref chain per level -> >1,800 frames).
    let rec_schema = r##"{
        "$defs": {
            "leaf": {"type": "integer"},
            "hop1": {"allOf": [{"$ref": "#/$defs/hop2"}]},
            "hop2": {"allOf": [{"$ref": "#/$defs/hop3"}]},
            "hop3": {"allOf": [{"$ref": "#/$defs/node"}]},
            "node": {
                "anyOf": [
                    {"$ref": "#/$defs/leaf"},
                    {
                        "type": "object",
                        "properties": {
                            "a": {"allOf": [{"$ref": "#/$defs/hop1"}]}
                        },
                        "required": ["a"],
                        "additionalProperties": false
                    }
                ]
            }
        },
        "$ref": "#/$defs/hop1"
    }"##;
    let doc90_ok = build_nested_object(90, "7");
    let doc90_bad = build_nested_object(90, r#""bad""#);
    assert_eq!(eval_schema_doc(rec_schema, &doc90_ok), Ok(Some(1)));
    assert_eq!(eval_schema_doc(rec_schema, &doc90_bad), Ok(Some(0)));

    // 4. Remote HTTP `$ref` fails cleanly (0) without network I/O, and `$id` does not leak
    // across calls.
    assert_eq!(
        eval_schema_doc(r##"{"$ref":"http://127.0.0.1:1/remote.json"}"##, "{}"),
        Ok(Some(0))
    );
    assert_eq!(
        eval_schema_doc(
            r##"{"$id":"https://example.com/only-this-call","type":"integer"}"##,
            "1"
        ),
        Ok(Some(1))
    );
    assert_eq!(
        eval_schema_doc(r##"{"$ref":"https://example.com/only-this-call"}"##, "1"),
        Ok(Some(0))
    );
}

#[test]
fn json_schema_valid_worst_case_json_depth_no_stack_overflow_on_small_stack() {
    // Run on a tiny 512 KiB thread stack (far smaller than default 8 MiB worker stacks) at
    // maximum BinaryJSON nesting depth (99 nested objects) combined with a 500-stage acyclic
    // allOf+$ref chain (>1,000 logical validation frames) to prove the explicit heap stack
    // prevents OS stack overflow under worst-case JSON depth limits.
    let handle = std::thread::Builder::new()
        .name("jschema-small-stack".to_owned())
        .stack_size(512 * 1024)
        .spawn(|| {
            let chain = build_allof_ref_chain_schema(500);
            assert_eq!(eval_schema_doc(&chain, "99"), Ok(Some(1)));
            assert_eq!(eval_schema_doc(&chain, "1"), Ok(Some(0)));

            // 98-level nested JSON document (at BinaryJSON's MAX_DEPTH=100 limit) validated by a
            // recursive allOf+$ref schema with 8 hops per level (~1,500+ logical validation frames).
            let mut hops = String::new();
            for i in 0..8 {
                let next = if i + 1 < 8 {
                    format!("#/$defs/h{}", i + 1)
                } else {
                    "#/$defs/node".to_owned()
                };
                hops.push_str(&format!(r#""h{i}":{{"allOf":[{{"$ref":"{next}"}}]}},"#));
            }
            let schema = format!(
                r##"{{"$defs":{{{hops}"node":{{"anyOf":[{{"type":"integer"}},{{"type":"object","properties":{{"a":{{"$ref":"#/$defs/h0"}}}}}}]}}}},"$ref":"#/$defs/h0"}}"##
            );
            let deep_ok = build_nested_object(98, "42");
            let deep_bad = build_nested_object(98, "true");
            assert_eq!(eval_schema_doc(&schema, &deep_ok), Ok(Some(1)));
            assert_eq!(eval_schema_doc(&schema, &deep_bad), Ok(Some(0)));

            // Directly nested 48-level `{"allOf":[{"allOf":[...]}]}` schema (JSON depth 98, near
            // BinaryJSON's MAX_DEPTH=100) also compiles, registers, and validates on 512 KiB stack.
            let mut nested_allof = String::new();
            for _ in 0..48 {
                nested_allof.push_str(r#"{"allOf":["#);
            }
            nested_allof.push_str(r#"{"type":"integer"}"#);
            for _ in 0..48 {
                nested_allof.push_str("]}");
            }
            assert_eq!(eval_schema_doc(&nested_allof, "7"), Ok(Some(1)));
            assert_eq!(eval_schema_doc(&nested_allof, r#""x""#), Ok(Some(0)));
        })
        .expect("spawn small-stack thread");
    handle.join().expect("small-stack validation panicked");
}
