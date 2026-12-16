//! Unit tests of the pb codes the push-down code reads (spec `specs/D08.3-pushdown` §5).

use protobuf::ProtobufEnum;
use tidb_base::mysql;
use tidb_expr_pushdown::tipb_sig::{self, scalar_func_sig_string};
use tidb_expression::ast_funcs as ast;
use tidb_expression::scalar_function::new_function;
use tidb_expression::{Column, Expr, ExprRef};
use tidb_sessionctx::exprstatic as es;
use tidb_types::field_type::new_field_type;

/// Every value of Go's `tipb.ScalarFuncSig` (the revision of TiDB v8.5.8) is a value of the
/// Rust `tipb` enum, so `pb_expr` can always put a signature's pb code into a `tipb::Expr`.
#[test]
fn pb_codes() {
    let mut n = 0;
    for code in 0..10_000 {
        let name = scalar_func_sig_string(code);
        if name == code.to_string() {
            continue;
        }
        n += 1;
        assert!(
            tipb::ScalarFuncSig::from_i32(code).is_some(),
            "{name} = {code} is not a value of the Rust tipb ScalarFuncSig"
        );
    }
    assert_eq!(n, 631);
    assert_eq!(scalar_func_sig_string(tipb_sig::LTJson), "LTJson");
    assert_eq!(scalar_func_sig_string(-1), "-1");
    assert_eq!(scalar_func_sig_string(4574), "4574"); // UUIDv4: newer tipb only
}

fn col(tp: u8) -> ExprRef {
    Expr::Column(Column {
        unique_id: 1,
        ret_type: std::sync::Arc::new(new_field_type(tp)),
        ..Column::default()
    })
    .into_ref()
}

/// P1-1 (D08.1, Lucky's review of #102): the IS TRUE / IS FALSE signatures with `keepNull`
/// get their pb code as the plain signature's `+ 20` (`builtin_op.rs`); check the six codes
/// against tipb.
#[test]
fn is_true_or_false_with_null_pb_codes() {
    let ctx = es::new_expr_context(vec![]);
    let cases = [
        (
            ast::IsTruthWithNull,
            mysql::TypeLonglong,
            tipb_sig::IntIsTrueWithNull,
        ),
        (
            ast::IsTruthWithNull,
            mysql::TypeDouble,
            tipb_sig::RealIsTrueWithNull,
        ),
        (
            ast::IsTruthWithNull,
            mysql::TypeNewDecimal,
            tipb_sig::DecimalIsTrueWithNull,
        ),
        (ast::IsFalsity, mysql::TypeLonglong, tipb_sig::IntIsFalse),
        (
            ast::IsTruthWithoutNull,
            mysql::TypeLonglong,
            tipb_sig::IntIsTrue,
        ),
    ];
    for (name, tp, want) in cases {
        let e = new_function(
            &*ctx,
            name,
            new_field_type(mysql::TypeLonglong),
            vec![col(tp)],
        )
        .unwrap();
        let Expr::ScalarFunction(sf) = &*e else {
            panic!("{name}: not a scalar function")
        };
        assert_eq!(
            sf.function.pb_code(),
            want,
            "{name}({tp}): {}",
            scalar_func_sig_string(sf.function.pb_code())
        );
    }
    // The `+ 20` of `builtin_op.rs` for all six signatures (IS FALSE with keepNull has no
    // function class in v8.5.8: only PBToExpr builds it).
    use tidb_expression::builtin_op as op;
    for (plain, want) in [
        (&op::builtinIntIsTrueSig, tipb_sig::IntIsTrueWithNull),
        (&op::builtinRealIsTrueSig, tipb_sig::RealIsTrueWithNull),
        (
            &op::builtinDecimalIsTrueSig,
            tipb_sig::DecimalIsTrueWithNull,
        ),
        (&op::builtinIntIsFalseSig, tipb_sig::IntIsFalseWithNull),
        (&op::builtinRealIsFalseSig, tipb_sig::RealIsFalseWithNull),
        (
            &op::builtinDecimalIsFalseSig,
            tipb_sig::DecimalIsFalseWithNull,
        ),
    ] {
        assert_eq!(plain.pb_code + 20, want, "{}", plain.name);
    }
}

/// MISC4: `BuiltinGroupingImplSig` pushdown metadata (`tipb::GroupingFunctionMetadata`) and
/// `infer_pushdown` rejection when metadata is uninitialized.
#[test]
fn grouping_metadata_pushdown_and_pb_conversion() {
    use protobuf::Message;
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use tidb_base::kv::TiFlash;
    use tidb_expr_pushdown::expr_to_pb::{empty_eval_state, new_pb_converter};
    use tidb_expr_pushdown::infer_pushdown::{can_exprs_push_down, new_push_down_context};
    use tidb_expression::builtin_grouping::GROUPING_MODE_NUMERIC_SET;
    use tidb_expression::scalar_function::new_function_with_init;
    use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
    use tidb_sessionctx::exprctx::EvalContextRef;

    struct AllClient;
    impl Client for AllClient {
        fn send(
            &self,
            _: &tidb_kv::Context,
            _: &Request,
            _: Option<tidb_kv::kv::OptionValue>,
            _: &ClientSendOption,
        ) -> Box<dyn Response> {
            unreachable!("AllClient.send")
        }

        fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
            let _ = (req_type, sub_type);
            true
        }
    }

    let ctx = es::new_expr_context(vec![]);
    let ev: EvalContextRef = ctx.get_static_eval_ctx();
    let st = empty_eval_state();
    let client: Arc<dyn Client> = Arc::new(AllClient);

    let base_expr = new_function_with_init(
        &*ctx,
        ast::Grouping,
        new_field_type(mysql::TypeUnspecified),
        None,
        vec![col(mysql::TypeLonglong)],
    )
    .unwrap();

    // Uninitialized metadata: checkMetadata fails -> GroupingFunctionMetadata has no required
    // `mode` -> proto marshal fails -> cannot push down & ExprToPB returns None.
    let pc = new_pb_converter(&*client, &*ev, st);
    assert!(pc.expr_to_pb(&base_expr).is_none());
    let pd_ctx = new_push_down_context(Arc::clone(&ev), Arc::clone(&client), false, None, None, 0)
        .with_eval_state(st);
    assert!(!can_exprs_push_down(
        &pd_ctx,
        std::slice::from_ref(&base_expr),
        TiFlash
    ));

    // Initialized metadata: pushes down to TiFlash and marshals tipb::GroupingFunctionMetadata.
    let Expr::ScalarFunction(mut sf) = (*base_expr).clone() else {
        panic!("expected ScalarFunction");
    };
    sf.function
        .set_grouping_metadata(
            GROUPING_MODE_NUMERIC_SET,
            vec![BTreeSet::from([1u64, 3]), BTreeSet::from([2u64])],
        )
        .unwrap();
    let init_expr = Expr::ScalarFunction(sf).into_ref();
    assert!(can_exprs_push_down(
        &pd_ctx,
        std::slice::from_ref(&init_expr),
        TiFlash
    ));
    let pb = pc.expr_to_pb(&init_expr).expect("expected tipb::Expr");
    assert_eq!(pb.get_sig(), tipb::ScalarFuncSig::GroupingSig);
    let mut gm = tipb::GroupingFunctionMetadata::new();
    gm.merge_from_bytes(pb.get_val())
        .expect("valid GroupingFunctionMetadata");
    assert_eq!(gm.get_mode(), tipb::GroupingMode::ModeNumericSet);
    assert_eq!(gm.get_grouping_marks().len(), 2);
    assert_eq!(gm.get_grouping_marks()[0].get_grouping_nums(), &[1, 3]);
    assert_eq!(gm.get_grouping_marks()[1].get_grouping_nums(), &[2]);
}

/// MISC4: `ScalarFuncSig::InJson` decoded from `tipb::Expr` with `ExprType::ValueList` (whose
/// decoded constants have zero `FieldType`, `ETString`) must still evaluate all arguments as JSON
/// in both row and vectorized (`RpnProgram`) modes (`args(Json)` on `in_json`).
#[test]
fn in_json_pb_value_list_row_and_vec_eval() {
    use protobuf::RepeatedField;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_codec::codec::encode_value;
    use tidb_codec::number::encode_int;
    use tidb_expr_pushdown::distsql_builtin::pb_to_expr;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::{EvalState, eval_expr};
    use tidb_parser::types::ETInt;
    use tidb_types::datum::Datum;
    use tidb_types::json::parse_binary_json_from_string;

    let ctx = es::new_expr_context(vec![]);
    let ev = ctx.get_static_eval_ctx();
    let st = EvalState::new();

    let json_ft = new_field_type(mysql::TypeJSON);
    let mut pb_col = tipb::Expr::default();
    pb_col.set_tp(tipb::ExprType::ColumnRef);
    let mut col_val = Vec::new();
    encode_int(&mut col_val, 0);
    pb_col.set_val(col_val);
    let mut pb_col_ft = tipb::FieldType::default();
    pb_col_ft.set_tp(mysql::TypeJSON as i32);
    pb_col.set_field_type(pb_col_ft);

    let mut d1 = Datum::default();
    d1.set_mysql_json(parse_binary_json_from_string(b"1").unwrap());
    let mut d2 = Datum::default();
    d2.set_mysql_json(parse_binary_json_from_string(b"{\"a\":1,\"b\":2}").unwrap());
    let mut vl_bytes = Vec::new();
    encode_value(&tidb_base::gostd::time::utc(), &mut vl_bytes, &[d1, d2]).unwrap();
    let mut pb_vl = tipb::Expr::default();
    pb_vl.set_tp(tipb::ExprType::ValueList);
    pb_vl.set_val(vl_bytes);

    let mut pb_in = tipb::Expr::default();
    pb_in.set_tp(tipb::ExprType::ScalarFunc);
    pb_in.set_sig(tipb::ScalarFuncSig::InJson);
    let mut ret_ft = tipb::FieldType::default();
    ret_ft.set_tp(mysql::TypeLonglong as i32);
    pb_in.set_field_type(ret_ft);
    pb_in.set_children(RepeatedField::from_vec(vec![pb_col, pb_vl]));

    let expr = pb_to_expr(&*ctx, &pb_in, std::slice::from_ref(&json_ft)).unwrap();
    assert!(expr.vectorized());

    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&json_ft), 4);
    chk.append_json(0, &parse_binary_json_from_string(b"1.0").unwrap());
    chk.append_json(
        0,
        &parse_binary_json_from_string(b"{\"b\":2,\"a\":1}").unwrap(),
    );
    chk.append_json(0, &parse_binary_json_from_string(b"\"miss\"").unwrap());
    chk.append_null(0);

    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &expr, ETInt, &chk, &mut out).unwrap();
        assert_eq!((out.is_null(0), out.get_int64(0)), (false, 1));
        assert_eq!((out.is_null(1), out.get_int64(1)), (false, 1));
        assert_eq!((out.is_null(2), out.get_int64(2)), (false, 0));
        assert!(out.is_null(3));
    }
}
