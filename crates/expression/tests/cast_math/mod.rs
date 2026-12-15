//! The math ops of the govec `cast` domain (tidb-rs-tracker `govec/domains/cast_d085d.go`,
//! D08.5 batch 4): "mathbuild" is batch 1's "arbuild" under its own op name (its platform
//! differences are registered apart); "mathclone" builds a function, clones it and evaluates
//! the original and the clone one after the other (RAND's MysqlRng is shared by the clone,
//! D08.1 T6c (b)); "gomath" calls `tidb_base::gostd::math` on float64 bit patterns.

use std::sync::Arc;

use serde_json::{Map, Value, json};
use tidb_base::contextutil::WarnHandler;
use tidb_base::gostd::math as gm;
use tidb_expression::eval::{RpnState, rt};
use tidb_expression::expression::eval_expr;
use tidb_expression::scalar_function::{new_function, new_function_base};
use tidb_expression::*;
use tidb_types::field_type::new_field_type;

use super::cast_eval::{column, err_or_null, expr_of, input_of};
use super::{ctx_of, dump, ex_err, ex_try, warns};

pub(super) fn exec(op: &str, p: &[Value]) -> Option<Value> {
    match op {
        "mathbuild" => super::cast_arith::exec("arbuild", p),
        // D08.5 batch 5 (CONV, CRC32, `govec/domains/cast_d085e.go`): batch 1's "arbuild".
        "convbuild" => super::cast_arith::exec("arbuild", p),
        // LIKE (the string functions, D08.6) and IN (the miscellaneous functions, D08.9),
        // `govec/domains/cast_likein.go`: batch 1's "arbuild" under their own op names; their
        // clones are "mathclone" records.
        "likebuild" | "inbuild" => super::cast_arith::exec("arbuild", p),
        // CASE WHEN (the control functions, D08.9), `govec/domains/cast_zcasewhen.go`: batch
        // 1's "arbuild" under its own op name; its clones are "mathclone" records.
        "casebuild" => super::cast_arith::exec("arbuild", p),
        // IF / IFNULL (the control functions, D08.9), `govec/domains/cast_zif.go`: batch 1's
        // "arbuild" under its own op name; their clones are "mathclone" records.
        "ifbuild" => super::cast_arith::exec("arbuild", p),
        // ROW (the miscellaneous functions, D08.9), `govec/domains/cast_zrow.go`: batch 1's
        // "arbuild" under its own op name; its clones are "mathclone" records.
        "rowbuild" => super::cast_arith::exec("arbuild", p),
        // SUBSTRING / SUBSTR / MID (the string functions, D08.6),
        // `govec/domains/cast_zsubstring.go`: batch 1's "arbuild" under its own op name;
        // their clones are "mathclone" records.
        "substringbuild" => super::cast_arith::exec("arbuild", p),
        // CONCAT / CONCAT_WS (the string functions, D08.6 STR1),
        // `govec/domains/cast_zconcat.go`: batch 1's "arbuild" under its own op name;
        // their clones are "mathclone" records.
        "concatbuild" => super::cast_arith::exec("arbuild", p),
        // CHARSET / COLLATION / COERCIBILITY (the info functions, D08.9 MISC1a),
        // `govec/domains/cast_zcharsetinfo.go`: batch 1's "arbuild" under its own op name;
        // their clones are "mathclone" records.
        "charsetinfobuild" => super::cast_arith::exec("arbuild", p),
        // LENGTH / OCTET_LENGTH / CHAR_LENGTH / CHARACTER_LENGTH / BIT_LENGTH / HEX / UNHEX
        // (the string functions, D08.6 STR2), `govec/domains/cast_zlenhex.go`: batch 1's
        // "arbuild" under its own op name; their clones are "mathclone" records.
        "lenhexbuild" => super::cast_arith::exec("arbuild", p),
        // UPPER / UCASE / LOWER / LCASE (the string functions, D08.6 STR3a),
        // `govec/domains/cast_zcasefold.go`: batch 1's "arbuild" under its own op name;
        // their clones are "mathclone" records.
        "casefoldbuild" => super::cast_arith::exec("arbuild", p),
        // LOCATE / POSITION / INSTR (the string functions, D08.6 STR3b),
        // `govec/domains/cast_zlocate.go`: batch 1's "arbuild" under its own op name;
        // their clones are "mathclone" records.
        "locatebuild" => super::cast_arith::exec("arbuild", p),
        // FROM_BASE64 / TO_BASE64 / QUOTE / REVERSE / LEFT / RIGHT / TRIM / LTRIM / RTRIM
        // (the string functions, D08.6 STR4a), `govec/domains/cast_zstr4a.go`: batch 1's
        // "arbuild" under its own op name; their clones are "mathclone" records.
        "strutilbuild" => super::cast_arith::exec("arbuild", p),
        // WEIGHT_STRING / ELT / FIELD / FIND_IN_SET / FORMAT (the string functions, D08.6 STR4b),
        // `govec/domains/cast_zstr4b.go`: batch 1's "arbuild" under its own op name;
        // their clones are "mathclone" records.
        "strlookupbuild" => super::cast_arith::exec("arbuild", p),
        // LPAD / RPAD (the string functions, D08.6, #1021), `govec/domains/cast_zlpad.go`:
        // batch 1's "arbuild" under its own op name; their clones are "mathclone" records.
        "lpadbuild" => super::cast_arith::exec("arbuild", p),
        // STR5a (ASCII, ORD, BIN, OCT, CHAR, SPACE, REPEAT, REPLACE, SUBSTRING_INDEX; D08.6),
        // `govec/domains/cast_zstr5a.go`: pin new-collations off to match Go `castExecStr5a`.
        "str5abuild" => {
            let prev = tidb_types::collate::new_collation_enabled();
            tidb_types::collate::set_new_collation_enabled_for_test(false);
            let res = super::cast_arith::exec("arbuild", p);
            tidb_types::collate::set_new_collation_enabled_for_test(prev);
            res
        }
        // STR5b (INSERT, EXPORT_SET, MAKE_SET, STRCMP, TRANSLATE, CONVERT, LOAD_FILE; D08.6),
        // `govec/domains/cast_zstr5b.go`: pin new-collations on to match Go `castExecStr5b`.
        "str5bbuild" => {
            let prev = tidb_types::collate::new_collation_enabled();
            tidb_types::collate::set_new_collation_enabled_for_test(true);
            let res = super::cast_arith::exec("arbuild", p);
            tidb_types::collate::set_new_collation_enabled_for_test(prev);
            res
        }
        // STR6a (ILIKE, REGEXP / REGEXP_LIKE, REGEXP_SUBSTR, REGEXP_INSTR; D08.6),
        // `govec/domains/cast_zstr6a.go`: pin new-collations on to match Go `castExecStr6a`.
        "str6abuild" => {
            let prev = tidb_types::collate::new_collation_enabled();
            tidb_types::collate::set_new_collation_enabled_for_test(true);
            let res = super::cast_arith::exec("arbuild", p);
            tidb_types::collate::set_new_collation_enabled_for_test(prev);
            res
        }
        // STR6b (REGEXP_REPLACE; D08.6 close-out), `govec/domains/cast_zstr6b.go`: pin
        // new-collations on to match Go `castExecStr6b`.
        "str6bbuild" => {
            let prev = tidb_types::collate::new_collation_enabled();
            tidb_types::collate::set_new_collation_enabled_for_test(true);
            let res = super::cast_arith::exec("arbuild", p);
            tidb_types::collate::set_new_collation_enabled_for_test(prev);
            res
        }
        // MISC2a (ANY_VALUE + INET*/IS_IPV*; D08.9), `govec/domains/cast_zmisc2a.go`: batch 1's
        // "arbuild" under its own op name; their clones are "mathclone" records.
        "misc2abuild" => super::cast_arith::exec("arbuild", p),
        // EXTRACT (the time functions, D08.7), `govec/domains/cast_zextract.go`: batch 1's
        // "arbuild" under its own op name; its clones are "mathclone" records.
        "extractbuild" => super::cast_arith::exec("arbuild", p),
        // DATE_ADD / DATE_SUB (the time functions, D08.7), `govec/domains/cast_zdateadd.go`:
        // batch 1's "arbuild" with the values of a TIME date with a DATETIME result masked
        // (they take today's date) and the vector version's "Truncated incorrect DECIMAL
        // value" argument as '<pooled>'; its clones are "mathclone" records.
        "dateaddbuild" => Some(super::cast_arith::arbuild(p, date_add_reads_clock, true)),
        "mathclone" => Some(clone(p)),
        "gomath" => Some(go_math(p)),
        _ => None,
    }
}

/// The DATE_ADD / DATE_SUB of a TIME date with a DATETIME result
/// (`builtinAddSubDateDurationAnySig.evalTime`): its values take today's date
/// (`Duration::convert_to_time`), so "dateaddbuild" records them masked.
fn date_add_reads_clock(e: &ExprRef, ctx: &dyn EvalContext) -> bool {
    let Expr::ScalarFunction(sf) = &**e else {
        return false;
    };
    let args = sf.get_args();
    args.len() == 3
        && args[0].get_type(ctx).eval_type() == tidb_parser::types::ETDuration
        && sf.ret_type().get_type() == tidb_base::mysql::TypeDatetime
}

fn clone(p: &[Value]) -> Value {
    let st = EvalState::new();
    let ctx = ctx_of(&p[3]);
    let ev = &ctx.1;
    let (fts, input) = input_of(&p[4], &p[5], &p[6]);
    let mut m = Map::new();
    let mut built: Option<(ExprRef, ExprRef)> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let args: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx, r, &fts))
                .collect();
            ev.truncate_warnings(0);
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let name = p[1].as_str().unwrap();
            let res = if p[0].as_i64().unwrap() == 0 {
                new_function_base(&*ctx.0, name, tp, args)
            } else {
                new_function(&*ctx.0, name, tp, args)
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    // go: Expression.Clone
                    let c: ExprRef = Arc::new((*e).clone());
                    let d = dump(&c);
                    built = Some((e, c));
                    d
                }
            }
        }),
    );
    ev.truncate_warnings(0);
    let Some((e, c)) = built else {
        return Value::Object(m);
    };
    let tp = e.get_type(&**ev).into_owned();
    let et = tp.eval_type();
    let mut out = vec![];
    for s in p[7].as_array().unwrap() {
        let s = s.as_i64().unwrap();
        let x = if s & 1 != 0 { &c } else { &e };
        out.push(ex_try(|| {
            let mut rpn = RpnState::default();
            let mut col = rt::empty_column();
            let r = eval_expr(&**ev, &st, &mut rpn, s & 2 != 0, x, et, &input, &mut col);
            let mut o = Map::new();
            o.insert("err".into(), err_or_null(&r));
            o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
            if r.is_ok() {
                o.insert("v".into(), column(&col, &tp, col.rows()));
            }
            Value::Object(o)
        }));
    }
    m.insert("steps".into(), Value::Array(out));
    Value::Object(m)
}

fn go_math(p: &[Value]) -> Value {
    let x = f64::from_bits(p[1].as_u64().unwrap());
    let yb = p[2].as_u64().unwrap();
    let y = f64::from_bits(yb);
    let bits = |f: f64| json!(f.to_bits().to_string());
    match p[0].as_str().unwrap() {
        "exp" => bits(gm::exp(x)),
        "log" => bits(gm::log(x)),
        "log2" => bits(gm::log2(x)),
        "log10" => bits(gm::log10(x)),
        "pow" => bits(gm::pow(x, y)),
        "sin" => bits(gm::sin(x)),
        "cos" => bits(gm::cos(x)),
        "tan" => bits(gm::tan(x)),
        "asin" => bits(gm::asin(x)),
        "acos" => bits(gm::acos(x)),
        "atan" => bits(gm::atan(x)),
        "atan2" => bits(gm::atan2(x, y)),
        // go: math.Sqrt is an intrinsic (FSQRTD / SQRTSD), correctly rounded like f64::sqrt.
        "sqrt" => bits(x.sqrt()),
        "frexp" => {
            let (f, e) = gm::frexp(x);
            json!([f.to_bits().to_string(), e])
        }
        "ldexp" => bits(gm::ldexp(x, yb as i64)),
        f => panic!("gomath {f}"),
    }
}
