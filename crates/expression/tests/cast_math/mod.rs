//! The math ops of the govec `cast` domain (tidb-rs-tracker `govec/domains/cast_d085d.go`,
//! D08.5 batch 4): "mathbuild" is batch 1's "arbuild" under its own op name (its platform
//! differences are registered apart); "mathclone" builds a function, clones it and evaluates
//! the original and the clone one after the other (RAND's MysqlRng is shared by the clone,
//! D08.1 T6c (b)); "gomath" calls `tidb_base::gostd::math` on float64 bit patterns.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};

use serde_json::{Map, Value, json};
use tidb_base::contextutil::WarnHandler;
use tidb_base::dbterror::ClassExecutor;
use tidb_base::errno;
use tidb_base::gostd::math as gm;
use tidb_expression::eval::{RpnState, rt};
use tidb_expression::expression::eval_expr;
use tidb_expression::scalar_function::{new_function, new_function_base, new_function_try_fold};
use tidb_expression::*;
use tidb_parser::auth::UserIdentity;
use tidb_sessionctx::expropt::{
    AdvisoryLockContext, CurrentUserPropProvider, StaticExprSessionVars,
    new_advisory_lock_prop_provider, new_session_vars_provider,
};
use tidb_sessionctx::exprstatic as es;
use tidb_types::field_type::new_field_type;

use super::cast_eval::{column, err_or_null, expr_of, input_of};
use super::{ctx_of, ctx_of_with, dump, ex_err, ex_try, gs, warns};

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
        // MISC2b (remaining builtin_miscellaneous; D08.9), `govec/domains/cast_zmisc2b.go`.
        "misc2bbuild" => super::cast_arith::exec("arbuild", p),
        "misc2bprop" => Some(misc2b_prop(p)),
        // MISC3a (encryption/hash/password/random_bytes/validate_password_strength; D08.9),
        // `govec/domains/cast_zmisc3a.go`.
        "misc3abuild" => super::cast_arith::exec("arbuild", p),
        "misc3aprop" => Some(misc3a_prop(p)),
        // MISC3b (AES_ENCRYPT/AES_DECRYPT, ENCODE/DECODE, COMPRESS/UNCOMPRESS/UNCOMPRESSED_LENGTH; D08.9),
        // `govec/domains/cast_zmisc3b.go`.
        "misc3bbuild" => super::cast_arith::exec("arbuild", p),
        "misc3bprop" => Some(misc3b_prop(p)),
        // MISC4 (IN(JSON)/IN(VECTOR), BIT_COUNT, GETPARAM, VALUES, GROUPING; D08.9),
        // `govec/domains/cast_zmisc4.go`.
        "misc4build" => super::cast_arith::exec("arbuild", p),
        "misc4prop" => Some(misc4_prop(p)),
        // MISC5a (session/env info, FORMAT_BYTES/NANO_TIME, BENCHMARK, SQL digest & P1-1; D08.9),
        // `govec/domains/cast_zmisc5a.go`.
        "misc5abuild" => super::cast_arith::exec("arbuild", p),
        "misc5aprop" => Some(misc5a_prop(p)),
        // MISC5b-1 (Key Codec, LASTVAL & P1-2 PopRowFirstArg; D08.9 + D08.12),
        // `govec/domains/cast_zmisc5b1.go`.
        "misc5b1prop" => Some(misc5b1_prop(p)),
        // MISC5b-2 (Plan Decode & TIDB_MVCC_INFO; D08.9 close-out),
        // `govec/domains/cast_zmisc5b2.go`.
        "misc5b2prop" => Some(misc5b2_prop(p)),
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

// ---------------------------------------------------------------- MISC2b optional-prop & UUID replay

const MISC2B_SELF_CONN_ID: u64 = 42;

static MISC2B_ERR_LOCK_WAIT_TIMEOUT: LazyLock<tidb_base::Error> = LazyLock::new(|| {
    ClassExecutor
        .0
        .synthesize(errno::ErrLockWaitTimeout, "Lock wait timeout exceeded")
});
static MISC2B_ERR_LOCK_DEADLOCK: LazyLock<tidb_base::Error> = LazyLock::new(|| {
    ClassExecutor
        .0
        .synthesize(errno::ErrLockDeadlock, "Deadlock found")
});

struct Misc2bMockLockCtx {
    held: Mutex<BTreeMap<String, u64>>,
}

impl Misc2bMockLockCtx {
    fn from_seed(seed_raw: &Value) -> Self {
        let mut held = BTreeMap::new();
        if let Some(entries) = seed_raw.as_array() {
            for e in entries {
                let a = e.as_array().unwrap();
                held.insert(a[0].as_str().unwrap().to_owned(), a[1].as_u64().unwrap());
            }
        }
        Self {
            held: Mutex::new(held),
        }
    }

    fn snapshot(&self) -> Value {
        let guard = self.held.lock().unwrap();
        Value::Array(guard.iter().map(|(k, v)| json!([k, v])).collect())
    }
}

impl AdvisoryLockContext for Misc2bMockLockCtx {
    fn get_advisory_lock(&self, name: &str, _timeout: i64) -> Result<(), tidb_base::Error> {
        if name == "__timeout__" {
            return Err(MISC2B_ERR_LOCK_WAIT_TIMEOUT.clone());
        }
        if name == "__deadlock__" {
            return Err(MISC2B_ERR_LOCK_DEADLOCK.clone());
        }
        let mut guard = self.held.lock().unwrap();
        if let Some(&owner) = guard.get(name)
            && owner != MISC2B_SELF_CONN_ID
        {
            return Err(MISC2B_ERR_LOCK_WAIT_TIMEOUT.clone());
        }
        guard.insert(name.to_owned(), MISC2B_SELF_CONN_ID);
        Ok(())
    }

    fn is_used_advisory_lock(&self, name: &str) -> Result<u64, tidb_base::Error> {
        Ok(self.held.lock().unwrap().get(name).copied().unwrap_or(0))
    }

    fn release_advisory_lock(&self, name: &str) -> bool {
        let mut guard = self.held.lock().unwrap();
        if guard.get(name).copied() == Some(MISC2B_SELF_CONN_ID) {
            guard.remove(name);
            return true;
        }
        false
    }

    fn release_all_advisory_locks(&self) -> i64 {
        let mut guard = self.held.lock().unwrap();
        let before = guard.len();
        guard.retain(|_, owner| *owner != MISC2B_SELF_CONN_ID);
        (before - guard.len()) as i64
    }
}

fn misc2b_prop_ctx(
    ctx_raw: &Value,
    seed_raw: &Value,
    with_props: bool,
) -> (super::Ctxs, Option<Arc<Misc2bMockLockCtx>>) {
    if !with_props {
        return (ctx_of(ctx_raw), None);
    }
    let sv = Arc::new(StaticExprSessionVars::with_defaults());
    let locks = Arc::new(Misc2bMockLockCtx::from_seed(seed_raw));
    let extra = vec![es::with_optional_property(vec![
        Arc::new(new_session_vars_provider(sv)),
        Arc::new(new_advisory_lock_prop_provider(
            Arc::clone(&locks) as Arc<dyn AdvisoryLockContext>
        )),
    ])];
    (ctx_of_with(ctx_raw, extra, None), Some(locks))
}

fn misc2b_uuid_shape(bytes: &[u8]) -> Value {
    let valid_chars = bytes.len() == 36
        && bytes.iter().enumerate().all(|(i, &c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                c == b'-'
            } else {
                c.is_ascii_digit() || (b'a'..=b'f').contains(&c)
            }
        });
    let v1 = bytes.len() == 36 && bytes[14] == b'1';
    let rfc_variant = bytes.len() == 36 && matches!(bytes[19], b'8' | b'9' | b'a' | b'b');
    json!([bytes.len(), valid_chars, v1, rfc_variant])
}

fn misc2b_prop(p: &[Value]) -> Value {
    let st = EvalState::new();
    let variant = p[0].as_i64().unwrap();
    let func_name = p[1].as_str().unwrap();
    let with_props = p[7].as_bool().unwrap();

    let (ctx_row, locks_row) = misc2b_prop_ctx(&p[3], &p[6], with_props);
    let ev_row = &ctx_row.1;
    let (fts, input) = input_of(&p[4], &p[5], &Value::Null);
    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };
    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let res = match variant {
                0 => new_function_base(&*ctx_row.0, func_name, tp, args.clone()),
                1 => new_function(&*ctx_row.0, func_name, tp, args.clone()),
                _ => new_function_try_fold(&*ctx_row.0, func_name, tp, args.clone()),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let cloned: ExprRef = Arc::new((*e).clone());
    m.insert("clone".into(), dump(&cloned));

    let tp = e.get_type(&**ev_row).into_owned();
    let et = tp.eval_type();
    let (ctx_vec, locks_vec) = misc2b_prop_ctx(&p[3], &p[6], with_props);
    let ev_vec = &ctx_vec.1;

    if func_name == tidb_expression::ast_funcs::UUID {
        for (key, on, ev, expr) in [("row", false, ev_row, &e), ("vec", true, ev_vec, &cloned)] {
            m.insert(
                key.into(),
                ex_try(|| {
                    let mut rpn = RpnState::default();
                    let mut col = rt::empty_column();
                    let r = eval_expr(&**ev, &st, &mut rpn, on, expr, et, &input, &mut col);
                    let mut o = Map::new();
                    o.insert("err".into(), err_or_null(&r));
                    o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                    if r.is_ok() {
                        let mut shapes = Vec::with_capacity(col.rows());
                        let mut seen = HashSet::new();
                        let mut all_distinct = true;
                        for i in 0..col.rows() {
                            if col.is_null(i) {
                                shapes.push(Value::Null);
                                continue;
                            }
                            let b = col.get_bytes(i).to_vec();
                            if !seen.insert(b.clone()) {
                                all_distinct = false;
                            }
                            shapes.push(misc2b_uuid_shape(&b));
                        }
                        o.insert("shapes".into(), Value::Array(shapes));
                        o.insert("distinct".into(), Value::Bool(all_distinct));
                    }
                    Value::Object(o)
                }),
            );
        }
        return Value::Object(m);
    }

    for (key, on, ev, expr, locks) in [
        ("row", false, ev_row, &e, locks_row),
        ("vec", true, ev_vec, &cloned, locks_vec),
    ] {
        m.insert(
            key.into(),
            ex_try(|| {
                let mut rpn = RpnState::default();
                let mut col = rt::empty_column();
                let r = eval_expr(&**ev, &st, &mut rpn, on, expr, et, &input, &mut col);
                let mut o = Map::new();
                o.insert("err".into(), err_or_null(&r));
                o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                if r.is_ok() {
                    o.insert("v".into(), column(&col, &tp, col.rows()));
                }
                if let Some(lk) = locks {
                    o.insert("locks".into(), lk.snapshot());
                }
                Value::Object(o)
            }),
        );
    }
    Value::Object(m)
}

fn misc3a_prop_ctx(
    ctx_raw: &Value,
    globals_raw: &Value,
    user_raw: &Value,
    with_props: bool,
) -> super::Ctxs {
    if !with_props {
        return ctx_of(ctx_raw);
    }
    let mut sv = StaticExprSessionVars::with_defaults();
    if let Some(entries) = globals_raw.as_array() {
        for e in entries {
            let a = e.as_array().unwrap();
            sv = sv.with_global_sys_var(a[0].as_str().unwrap(), a[1].as_str().unwrap());
        }
    }
    let user: Option<UserIdentity> = user_raw.as_array().map(|a| UserIdentity {
        username: a[0].as_str().unwrap().to_owned(),
        hostname: a[1].as_str().unwrap().to_owned(),
        auth_username: a[2].as_str().unwrap().to_owned(),
        auth_hostname: a[3].as_str().unwrap().to_owned(),
        current_user: false,
        ..Default::default()
    });
    let extra = vec![es::with_optional_property(vec![
        Arc::new(new_session_vars_provider(Arc::new(sv))),
        Arc::new(CurrentUserPropProvider(Arc::new(move || {
            (user.clone(), Vec::new())
        }))),
    ])];
    ctx_of_with(ctx_raw, extra, None)
}

fn misc3a_prop(p: &[Value]) -> Value {
    let st = EvalState::new();
    let variant = p[0].as_i64().unwrap();
    let func_name = p[1].as_str().unwrap();
    let with_props = p[8].as_bool().unwrap();

    let ctx_row = misc3a_prop_ctx(&p[3], &p[6], &p[7], with_props);
    let ev_row = &ctx_row.1;
    let (fts, input) = input_of(&p[4], &p[5], &Value::Null);
    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };
    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let res = match variant {
                0 => new_function_base(&*ctx_row.0, func_name, tp, args.clone()),
                1 => new_function(&*ctx_row.0, func_name, tp, args.clone()),
                _ => new_function_try_fold(&*ctx_row.0, func_name, tp, args.clone()),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let cloned: ExprRef = Arc::new((*e).clone());
    m.insert("clone".into(), dump(&cloned));

    let tp = e.get_type(&**ev_row).into_owned();
    let et = tp.eval_type();
    let ctx_vec = misc3a_prop_ctx(&p[3], &p[6], &p[7], with_props);
    let ev_vec = &ctx_vec.1;

    if func_name == tidb_expression::ast_funcs::RandomBytes {
        for (key, on, ev, expr) in [("row", false, ev_row, &e), ("vec", true, ev_vec, &cloned)] {
            m.insert(
                key.into(),
                ex_try(|| {
                    let mut rpn = RpnState::default();
                    let mut col = rt::empty_column();
                    let r = eval_expr(&**ev, &st, &mut rpn, on, expr, et, &input, &mut col);
                    let mut o = Map::new();
                    o.insert("err".into(), err_or_null(&r));
                    o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                    if r.is_ok() {
                        let mut lens = Vec::with_capacity(col.rows());
                        let mut seen = HashSet::new();
                        let mut all_distinct = true;
                        for i in 0..col.rows() {
                            if col.is_null(i) {
                                lens.push(Value::Null);
                                continue;
                            }
                            let b = col.get_bytes(i).to_vec();
                            lens.push(json!(b.len()));
                            if b.len() >= 16 && !seen.insert(b) {
                                all_distinct = false;
                            }
                        }
                        o.insert("lens".into(), Value::Array(lens));
                        o.insert("distinct".into(), Value::Bool(all_distinct));
                    }
                    Value::Object(o)
                }),
            );
        }
        return Value::Object(m);
    }

    for (key, on, ev, expr) in [("row", false, ev_row, &e), ("vec", true, ev_vec, &cloned)] {
        m.insert(
            key.into(),
            ex_try(|| {
                let mut rpn = RpnState::default();
                let mut col = rt::empty_column();
                let r = eval_expr(&**ev, &st, &mut rpn, on, expr, et, &input, &mut col);
                let mut o = Map::new();
                o.insert("err".into(), err_or_null(&r));
                o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                if r.is_ok() {
                    o.insert("v".into(), column(&col, &tp, col.rows()));
                }
                Value::Object(o)
            }),
        );
    }
    Value::Object(m)
}

fn misc3b_prop_ctx(
    ctx_raw: &Value,
    block_mode: &str,
    with_props: bool,
    mem_limit: i64,
) -> (super::Ctxs, Option<Arc<tidb_memory::Tracker>>) {
    let mut extra = Vec::new();
    let mut tracker = None;
    if with_props {
        let mut sv = StaticExprSessionVars::with_defaults();
        if mem_limit != 0 {
            let t = tidb_memory::tracker::new_tracker(100, mem_limit);
            sv = sv.with_mem_tracker(Arc::clone(&t));
            tracker = Some(t);
        }
        extra.push(es::with_optional_property(vec![Arc::new(
            new_session_vars_provider(Arc::new(sv)),
        )]));
    }
    let (_, ev) = ctx_of_with(ctx_raw, extra, None);
    let mut expr_opts = vec![
        es::with_eval_ctx(Arc::clone(&ev)),
        es::with_charset(
            tidb_base::mysql::DefaultCharset.to_owned(),
            tidb_base::mysql::DefaultCollationName.to_owned(),
        ),
        es::with_default_collation_for_utf8mb4(tidb_base::mysql::DefaultCollationName.to_owned()),
    ];
    if !block_mode.is_empty() {
        expr_opts.push(es::with_block_encryption_mode(block_mode.to_owned()));
    }
    let expr_ctx = es::new_expr_context(expr_opts);
    ((expr_ctx, ev), tracker)
}

fn misc3b_compress_invariant(b: &[u8]) -> Value {
    use std::io::Read as _;
    if b.is_empty() {
        return json!("");
    }
    if b.len() <= 4 {
        return json!({"short": b.len()});
    }
    let hdr_len = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    let ends_dot = b.last() == Some(&b'.');
    let mut dec = flate2::read::ZlibDecoder::new(&b[4..]);
    let mut raw = Vec::new();
    match dec.read_to_end(&mut raw) {
        Ok(_) => json!({
            "hdr_len": hdr_len,
            "ends_dot": ends_dot,
            "roundtrip": gs(&raw),
        }),
        Err(e) => json!({
            "hdr_len": hdr_len,
            "ends_dot": ends_dot,
            "inflate_err": e.to_string(),
        }),
    }
}

fn misc3b_prop(p: &[Value]) -> Value {
    let st = EvalState::new();
    let variant = p[0].as_i64().unwrap();
    let func_name = p[1].as_str().unwrap();
    let block_mode = p[6].as_str().unwrap();
    let with_props = p[7].as_bool().unwrap();
    let mem_limit = p[8].as_i64().unwrap();

    let (ctx_row, tracker_row) = misc3b_prop_ctx(&p[3], block_mode, with_props, mem_limit);
    let ev_row = &ctx_row.1;
    let (fts, input) = input_of(&p[4], &p[5], &Value::Null);
    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };
    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let res = match variant {
                0 => new_function_base(&*ctx_row.0, func_name, tp, args.clone()),
                1 => new_function(&*ctx_row.0, func_name, tp, args.clone()),
                _ => new_function_try_fold(&*ctx_row.0, func_name, tp, args.clone()),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let cloned: ExprRef = Arc::new((*e).clone());
    m.insert("clone".into(), dump(&cloned));

    let tp = e.get_type(&**ev_row).into_owned();
    let et = tp.eval_type();
    let (ctx_vec, tracker_vec) = misc3b_prop_ctx(&p[3], block_mode, with_props, mem_limit);
    let ev_vec = &ctx_vec.1;

    for (key, on, ev, expr, tracker) in [
        ("row", false, ev_row, &e, tracker_row),
        ("vec", true, ev_vec, &cloned, tracker_vec),
    ] {
        m.insert(
            key.into(),
            ex_try(|| {
                let mut rpn = RpnState::default();
                let mut col = rt::empty_column();
                let r = eval_expr(&**ev, &st, &mut rpn, on, expr, et, &input, &mut col);
                let mut o = Map::new();
                o.insert("err".into(), err_or_null(&r));
                o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                if r.is_ok() {
                    if func_name == tidb_expression::ast_funcs::Compress {
                        let mut vals = Vec::with_capacity(col.rows());
                        for i in 0..col.rows() {
                            if col.is_null(i) {
                                vals.push(Value::Null);
                                continue;
                            }
                            vals.push(misc3b_compress_invariant(col.get_bytes(i)));
                        }
                        o.insert("v".into(), Value::Array(vals));
                    } else {
                        o.insert("v".into(), column(&col, &tp, col.rows()));
                    }
                }
                if let Some(t) = tracker {
                    o.insert("mem_after".into(), json!(t.bytes_consumed()));
                }
                Value::Object(o)
            }),
        );
    }
    Value::Object(m)
}

fn misc4_eval_both(
    ev_row: &Arc<es::EvalContext>,
    ev_vec: &Arc<es::EvalContext>,
    expr_row: &ExprRef,
    expr_vec: &ExprRef,
    input: &tidb_chunk::Chunk,
) -> (Value, Value) {
    let st = EvalState::new();
    let tp = expr_row.get_type(&**ev_row).into_owned();
    let et = tp.eval_type();
    let run = |ev: &Arc<es::EvalContext>, expr: &ExprRef, on: bool| -> Value {
        ex_try(|| {
            let mut rpn = RpnState::default();
            let mut col = rt::empty_column();
            let r = eval_expr(&**ev, &st, &mut rpn, on, expr, et, input, &mut col);
            let mut o = Map::new();
            o.insert("err".into(), err_or_null(&r));
            o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
            if r.is_ok() {
                o.insert("v".into(), column(&col, &tp, col.rows()));
            }
            Value::Object(o)
        })
    };
    (run(ev_row, expr_row, false), run(ev_vec, expr_vec, true))
}

fn misc4_prop(p: &[Value]) -> Value {
    match p[0].as_str().unwrap() {
        "getparam" => misc4_prop_getparam(p),
        "values" => misc4_prop_values(p),
        "grouping" => misc4_prop_grouping(p),
        other => panic!("misc4prop: unknown kind {other}"),
    }
}

fn misc4_prop_getparam(p: &[Value]) -> Value {
    let variant = p[1].as_i64().unwrap();
    let params: Vec<tidb_types::datum::Datum> = p[2]
        .as_array()
        .unwrap()
        .iter()
        .map(super::datum_in)
        .collect();
    let ctx_row = ctx_of_with(&p[5], vec![es::with_param_list(&params)], None);
    let ctx_vec = ctx_of_with(&p[5], vec![es::with_param_list(&params)], None);
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[3], &p[6], &Value::Null);
    let do_clone = p[7].as_bool().unwrap();

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[4]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };
    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let res = match variant {
                0 => new_function_base(
                    &*ctx_row.0,
                    tidb_expression::ast_funcs::GetParam,
                    tp,
                    args.clone(),
                ),
                1 => new_function(
                    &*ctx_row.0,
                    tidb_expression::ast_funcs::GetParam,
                    tp,
                    args.clone(),
                ),
                _ => new_function_try_fold(
                    &*ctx_row.0,
                    tidb_expression::ast_funcs::GetParam,
                    tp,
                    args.clone(),
                ),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };
    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

fn misc4_prop_values(p: &[Value]) -> Value {
    let offset = p[1].as_u64().unwrap() as usize;
    let ret_ft = super::ft_in(&p[2]);
    let with_props = p[3].as_bool().unwrap();
    let do_clone = p[7].as_bool().unwrap();

    let make_ctx = || -> super::Ctxs {
        let mut extra = Vec::new();
        if with_props {
            let mut sv = StaticExprSessionVars::with_defaults();
            if !p[4].is_null() {
                let curr_fts: Vec<tidb_types::etc::FieldType> =
                    p[4].as_array().unwrap().iter().map(super::ft_in).collect();
                let curr_row = p[5].as_array().unwrap();
                let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(&curr_fts, 1);
                for (ci, d_val) in curr_row.iter().enumerate() {
                    let d = super::datum_in(d_val);
                    chk.append_datum(ci, &d);
                }
                sv = sv.with_curr_insert_values(tidb_chunk::RowHandle::new(Arc::new(chk), 0));
            }
            extra.push(es::with_optional_property(vec![Arc::new(
                new_session_vars_provider(Arc::new(sv)),
            )]));
        }
        ctx_of_with(&p[6], extra, None)
    };
    let ctx_row = make_ctx();
    let ctx_vec = make_ctx();
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;

    let mut m = Map::new();
    let sf = tidb_expression::builtin_other::new_values_func(&*ctx_row.0, offset, ret_ft).unwrap();
    let props = sf.function.required_optional_eval_props().0;
    let expr_row: ExprRef = Expr::ScalarFunction(sf).into_ref();
    m.insert("res".into(), dump(&expr_row));
    m.insert("props".into(), json!(props));
    m.insert("vec_flag".into(), json!(expr_row.vectorized()));
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*expr_row).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&expr_row)
    };
    let mut input =
        tidb_chunk::chunk::new_chunk_with_capacity::<tidb_types::etc::FieldType>(&[], 2);
    input.set_num_virtual_rows(2);
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &expr_row, &expr_vec, &input);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

fn misc4_prop_grouping(p: &[Value]) -> Value {
    let variant = p[1].as_i64().unwrap();
    let set_meta = p[2].as_bool().unwrap();
    let grp_mode = p[3].as_i64().unwrap() as i32;
    let marks_in: Vec<Vec<u64>> = if p[4].is_null() {
        Vec::new()
    } else {
        p[4].as_array()
            .unwrap()
            .iter()
            .map(|a| {
                a.as_array()
                    .unwrap()
                    .iter()
                    .map(|n| n.as_u64().unwrap())
                    .collect()
            })
            .collect()
    };
    let ctx_row = ctx_of(&p[7]);
    let ctx_vec = ctx_of(&p[7]);
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[5], &p[8], &Value::Null);
    let do_clone = p[9].as_bool().unwrap();

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[6]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };
    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let res = match variant {
                0 => tidb_expression::scalar_function::new_function_with_init(
                    &*ctx_row.0,
                    tidb_expression::ast_funcs::Grouping,
                    tp,
                    None,
                    args.clone(),
                ),
                1 => new_function(
                    &*ctx_row.0,
                    tidb_expression::ast_funcs::Grouping,
                    tp,
                    args.clone(),
                ),
                _ => new_function_base(
                    &*ctx_row.0,
                    tidb_expression::ast_funcs::Grouping,
                    tp,
                    args.clone(),
                ),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    let Expr::ScalarFunction(mut sf) = (*e).clone() else {
        return Value::Object(m);
    };
    if set_meta {
        let marks: Vec<std::collections::BTreeSet<u64>> = marks_in
            .iter()
            .map(|nums| nums.iter().copied().collect())
            .collect();
        match sf.function.set_grouping_metadata(grp_mode, marks) {
            Ok(()) => {
                m.insert("set_meta_err".into(), Value::Null);
            }
            Err(err) => {
                m.insert("set_meta_err".into(), ex_err(&err));
            }
        }
    }
    m.insert("get_mode".into(), json!(sf.function.get_grouping_mode()));
    let got_marks: Vec<Vec<u64>> = sf
        .function
        .get_meta_grouping_marks()
        .iter()
        .map(|s| s.iter().copied().collect())
        .collect();
    m.insert("get_marks".into(), json!(got_marks));

    let hash_hex: String = sf.hash_code().iter().map(|b| format!("{b:02x}")).collect();
    m.insert("hash_hex".into(), json!(hash_hex));

    let meta_pb = match sf.function.metadata() {
        Some(tidb_expression::builtin::BuiltinMetadata::Grouping(gm)) => {
            if let Some(mode) = gm.mode
                && (1..=3).contains(&mode)
            {
                json!([mode, gm.grouping_marks])
            } else {
                Value::Null
            }
        }
        _ => Value::Null,
    };
    m.insert("meta_pb".into(), meta_pb);

    let expr_row: ExprRef = Expr::ScalarFunction(sf).into_ref();
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*expr_row).clone());
        let ch: String = c.hash_code().iter().map(|b| format!("{b:02x}")).collect();
        m.insert("clone_hash_hex".into(), json!(ch));
        c
    } else {
        Arc::clone(&expr_row)
    };
    m.insert("vec_flag".into(), json!(expr_row.vectorized()));
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &expr_row, &expr_vec, &input);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

// ---------------------------------------------------------------- MISC5a (D08.9 + P1-1)

fn misc5a_prop(p: &[Value]) -> Value {
    match p[0].as_str().unwrap() {
        "info" => misc5a_prop_info(p),
        "digest_decode" => misc5a_prop_digest_decode(p),
        "digest_retriever" => misc5a_prop_digest_retriever(p),
        other => panic!("misc5aprop: unknown kind {other}"),
    }
}

fn misc5a_parse_str_map(v: &Value) -> std::collections::HashMap<String, String> {
    v.as_object()
        .map(|obj| {
            obj.iter()
                .map(|(k, val)| (k.clone(), val.as_str().unwrap().to_owned()))
                .collect()
        })
        .unwrap_or_default()
}

struct Misc5aPrivChecker(Arc<std::sync::atomic::AtomicBool>);

impl tidb_sessionctx::expropt::PrivilegeChecker for Misc5aPrivChecker {
    fn request_verification(
        &self,
        _db: &str,
        _table: &str,
        _column: &str,
        priv_: tidb_base::mysql::PrivilegeType,
    ) -> bool {
        if priv_ == tidb_base::mysql::ProcessPriv {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        } else {
            true
        }
    }

    fn request_dynamic_verification(&self, _priv_name: &str, _grantable: bool) -> bool {
        true
    }
}

struct Misc5aSqlExec {
    local: std::collections::HashMap<String, String>,
    global: std::collections::HashMap<String, String>,
    err_msg: String,
}

impl tidb_sessionctx::expropt::SQLExecutor for Misc5aSqlExec {
    fn exec_restricted_sql(
        &self,
        sql: &str,
        args: &[String],
    ) -> Result<Vec<Vec<String>>, tidb_base::Error> {
        if !self.err_msg.is_empty() {
            return Err(match self.err_msg.as_str() {
                "deadline" => tidb_base::Error::plain("context deadline exceeded"),
                "canceled" => tidb_base::Error::plain("context canceled"),
                other => tidb_base::Error::plain(other.to_owned()),
            });
        }
        let src = if sql.contains("cluster_statements_summary") {
            &self.global
        } else {
            &self.local
        };
        let mut rows = Vec::new();
        if !args.is_empty() {
            for k in args {
                if let Some(v) = src.get(k) {
                    rows.push(vec![k.clone(), v.clone()]);
                }
            }
        } else {
            let mut keys: Vec<&String> = src.keys().collect();
            keys.sort();
            for k in keys {
                rows.push(vec![k.clone(), src[k].clone()]);
            }
        }
        Ok(rows)
    }
}

// "info": ["info", variant, fn, argsIn, ctxIn, colsIn, rowsIn, envSpec, withProps, doClone]
fn misc5a_prop_info(p: &[Value]) -> Value {
    let variant = p[1].as_i64().unwrap();
    let fn_name = p[2].as_str().unwrap();
    let env = p[7].as_array().unwrap();
    let with_props = p[8].as_bool().unwrap();
    let do_clone = p[9].as_bool().unwrap();

    let current_db = env[0].as_str().unwrap().to_owned();
    let last_found_rows = env[1].as_u64().unwrap();
    let connection_id = env[2].as_u64().unwrap();
    let prev_last_insert_id = env[3].as_u64().unwrap();
    let prev_affected_rows = env[4].as_i64().unwrap();
    let res_group_name = env[5].as_str().unwrap();
    let has_hint_rg = env[6].as_bool().unwrap();
    let hint_rg = env[7].as_str().unwrap();
    let effective_rg = if has_hint_rg {
        hint_rg.to_owned()
    } else {
        res_group_name.to_owned()
    };
    let is_ddl_owner = env[8].as_bool().unwrap();

    let user = env[9].as_array().map(|ua| UserIdentity {
        username: ua[0].as_str().unwrap().to_owned(),
        hostname: ua[1].as_str().unwrap().to_owned(),
        auth_username: ua[2].as_str().unwrap().to_owned(),
        auth_hostname: ua[3].as_str().unwrap().to_owned(),
        ..Default::default()
    });
    let roles: Vec<tidb_parser::auth::RoleIdentity> = env[10]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|r| {
                    let ra = r.as_array().unwrap();
                    tidb_parser::auth::RoleIdentity {
                        username: ra[0].as_str().unwrap().to_owned(),
                        hostname: ra[1].as_str().unwrap().to_owned(),
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let make_ctx = || {
        let sv = Arc::new(
            StaticExprSessionVars::with_defaults()
                .with_last_found_rows(last_found_rows)
                .with_connection_id(connection_id)
                .with_prev_last_insert_id(prev_last_insert_id)
                .with_prev_affected_rows(prev_affected_rows)
                .with_hint_resource_group_name(effective_rg.clone()),
        );
        let mut opts = vec![es::with_current_db(current_db.clone())];
        if with_props {
            let u = user.clone();
            let r = roles.clone();
            opts.push(es::with_optional_property(vec![
                Arc::new(new_session_vars_provider(Arc::clone(&sv) as _)),
                Arc::new(CurrentUserPropProvider(Arc::new(move || {
                    (u.clone(), r.clone())
                }))),
                Arc::new(tidb_sessionctx::expropt::DDLOwnerInfoProvider(Arc::new(
                    move || is_ddl_owner,
                ))),
            ]));
        }
        let ctx = ctx_of_with(&p[4], opts, None);
        (ctx, sv)
    };

    let (ctx_row, sv_row) = make_ctx();
    let (ctx_vec, sv_vec) = make_ctx();
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[5], &p[6], &Value::Null);

    let mut m = Map::new();
    let mut built_args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[3]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            built_args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = built_args else {
        return Value::Object(m);
    };

    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let res = match variant {
                0 => new_function_base(&*ctx_row.0, fn_name, tp, args.clone()),
                1 => new_function(&*ctx_row.0, fn_name, tp, args.clone()),
                _ => new_function_try_fold(&*ctx_row.0, fn_name, tp, args.clone()),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };
    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    m.insert("lid_row".into(), json!(sv_row.last_insert_id()));
    m.insert("lid_vec".into(), json!(sv_vec.last_insert_id()));
    Value::Object(m)
}

// "digest_decode": ["digest_decode", variant, argsIn, ctxIn, colsIn, rowsIn, allowBuild, allowEval,
//                   maxExecMs, localMap, globalMap, execErrMode, withProps, doClone]
fn misc5a_prop_digest_decode(p: &[Value]) -> Value {
    let variant = p[1].as_i64().unwrap();
    let allow_build = p[6].as_bool().unwrap();
    let allow_eval = p[7].as_bool().unwrap();
    let max_exec_ms = p[8].as_u64().unwrap();
    let local_map = misc5a_parse_str_map(&p[9]);
    let global_map = misc5a_parse_str_map(&p[10]);
    let exec_err_mode = p[11].as_str().unwrap().to_owned();
    let with_props = p[12].as_bool().unwrap();
    let do_clone = p[13].as_bool().unwrap();

    let make_ctx = |allow: bool| {
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(allow));
        let mut opts = Vec::new();
        if with_props {
            let sv = Arc::new(
                StaticExprSessionVars::with_defaults().with_max_execution_time(max_exec_ms),
            );
            let pc: Arc<dyn tidb_sessionctx::expropt::PrivilegeChecker> =
                Arc::new(Misc5aPrivChecker(Arc::clone(&flag)));
            let ex: Arc<dyn tidb_sessionctx::expropt::SQLExecutor> = Arc::new(Misc5aSqlExec {
                local: local_map.clone(),
                global: global_map.clone(),
                err_msg: exec_err_mode.clone(),
            });
            opts.push(es::with_optional_property(vec![
                Arc::new(new_session_vars_provider(sv)),
                Arc::new(tidb_sessionctx::expropt::PrivilegeCheckerProvider(
                    Arc::new(move || Arc::clone(&pc)),
                )),
                Arc::new(tidb_sessionctx::expropt::SQLExecutorPropProvider(Arc::new(
                    move || Ok(Arc::clone(&ex)),
                ))),
            ]));
        }
        (ctx_of_with(&p[3], opts, None), flag)
    };

    let (ctx_row, flag_row) = make_ctx(allow_build);
    let (ctx_vec, flag_vec) = make_ctx(allow_eval);
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[4], &p[5], &Value::Null);

    let mut m = Map::new();
    let mut built_args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            built_args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = built_args else {
        return Value::Object(m);
    };

    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            let name = tidb_expression::ast_funcs::TiDBDecodeSQLDigests;
            let res = match variant {
                0 => new_function_base(&*ctx_row.0, name, tp, args.clone()),
                1 => new_function(&*ctx_row.0, name, tp, args.clone()),
                _ => new_function_try_fold(&*ctx_row.0, name, tp, args.clone()),
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };
    flag_row.store(allow_eval, std::sync::atomic::Ordering::SeqCst);
    flag_vec.store(allow_eval, std::sync::atomic::Ordering::SeqCst);
    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

// "digest_retriever": ["digest_retriever", mode, digests, localMap, globalMap, execErrMode]
fn misc5a_prop_digest_retriever(p: &[Value]) -> Value {
    let mode = p[1].as_str().unwrap();
    let digests: Vec<String> = p[2]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    let exec = Misc5aSqlExec {
        local: misc5a_parse_str_map(&p[3]),
        global: misc5a_parse_str_map(&p[4]),
        err_msg: p[5].as_str().unwrap().to_owned(),
    };
    let mut r = tidb_expression::util::SQLDigestTextRetriever::new();
    for d in digests {
        r.sql_digests_map.insert(d, String::new());
    }
    let res = if mode == "local" {
        r.retrieve_local(Some(&exec))
    } else {
        r.retrieve_global(Some(&exec))
    };
    let sorted_map: BTreeMap<String, String> = r.sql_digests_map.into_iter().collect();
    json!({
        "err": err_or_null(&res),
        "map": sorted_map,
    })
}

// ============================================================================
// MISC5b-1: Key Codec + LASTVAL + P1-2 PopRowFirstArg
// ============================================================================

fn misc5b1_prop(p: &[Value]) -> Value {
    match p[0].as_str().unwrap() {
        "decode_key" => misc5b1_prop_decode_key(p),
        "encode_key" => misc5b1_prop_encode_key(p),
        "lastval" => misc5b1_prop_lastval(p),
        "pop_row" => misc5b1_prop_pop_row(p),
        other => panic!("misc5b1prop: unknown kind {other}"),
    }
}

struct Misc5b1MetaIS {
    ver: i64,
}

impl tidb_sessionctx::expropt::MetaOnlyInfoSchema for Misc5b1MetaIS {
    fn schema_meta_version(&self) -> i64 {
        self.ver
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

struct Misc5b1PrivChecker {
    allow_select: bool,
}

impl tidb_sessionctx::expropt::PrivilegeChecker for Misc5b1PrivChecker {
    fn request_verification(
        &self,
        _db: &str,
        _table: &str,
        _column: &str,
        priv_: tidb_base::mysql::PrivilegeType,
    ) -> bool {
        if priv_ == tidb_base::mysql::SelectPriv {
            self.allow_select
        } else {
            true
        }
    }

    fn request_dynamic_verification(&self, _priv_name: &str, _grantable: bool) -> bool {
        true
    }
}

struct Misc5b1SeqOp {
    id: i64,
}

impl tidb_sessionctx::expropt::SequenceOperator for Misc5b1SeqOp {
    fn get_sequence_id(&self) -> i64 {
        self.id
    }

    fn get_sequence_next_val(&self) -> Result<i64, tidb_base::Error> {
        Err(tidb_base::Error::plain("not supported"))
    }

    fn set_sequence_val(&self, _new_val: i64) -> Result<(i64, bool), tidb_base::Error> {
        Err(tidb_base::Error::plain("not supported"))
    }
}

// p: ["decode_key", argsIn, ctxIn, colsIn, rowsIn, hookMode, hasInfoSchema, schemaVer, doClone]
fn misc5b1_prop_decode_key(p: &[Value]) -> Value {
    use tidb_expression::builtin_info::swap_decode_key_from_string;
    use tidb_sessionctx::expropt::{InfoSchemaPropProvider, MetaOnlyInfoSchemaRef};

    let hook_mode = p[5].as_str().unwrap();
    let has_is = p[6].as_bool().unwrap();
    let schema_ver = p[7].as_i64().unwrap();
    let do_clone = p[8].as_bool().unwrap();

    let make_ctx = || {
        let mut opts = Vec::new();
        if has_is {
            let meta_is: MetaOnlyInfoSchemaRef = Arc::new(Misc5b1MetaIS { ver: schema_ver });
            opts.push(es::with_optional_property(vec![Arc::new(
                InfoSchemaPropProvider(Arc::new(move |_| Some(Arc::clone(&meta_is)))),
            )]));
        }
        ctx_of_with(&p[2], opts, None)
    };

    let ctx_row = make_ctx();
    let ctx_vec = make_ctx();
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[3], &p[4], &Value::Null);

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };

    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = tidb_types::field_type::new_field_type(tidb_base::mysql::TypeUnspecified);
            match new_function(
                &*ctx_row.0,
                tidb_expression::ast_funcs::TiDBDecodeKey,
                tp,
                args,
            ) {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };

    let hook: Option<Arc<tidb_expression::builtin_info::DecodeKeyFromStringFn>> = match hook_mode {
        "nil" => None,
        "prefix" => Some(Arc::new(|_tc, is, s| {
            let mut out = if let Some(is) = is {
                format!("v{}:", is.schema_meta_version()).into_bytes()
            } else {
                b"nil:".to_vec()
            };
            out.extend_from_slice(s);
            out
        })),
        "warn" => Some(Arc::new(|tc, _is, s| {
            let mut msg = b"bad key: ".to_vec();
            msg.extend_from_slice(s);
            tc.append_warning(tidb_base::Error::plain(msg));
            s.to_vec()
        })),
        other => panic!("misc5b1 decode_key: unknown hookMode {other}"),
    };
    let prev = swap_decode_key_from_string(hook);
    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    let _ = swap_decode_key_from_string(prev);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

// p: ["encode_key", fnName, argsIn, ctxIn, colsIn, rowsIn, hookMode, hasProps, authUser, authHost, doClone]
fn misc5b1_prop_encode_key(p: &[Value]) -> Value {
    use tidb_expression::builtin_info::{
        swap_encode_index_key_from_row, swap_encode_record_key_from_row,
    };
    use tidb_sessionctx::expropt::{
        InfoSchemaPropProvider, MetaOnlyInfoSchemaRef, PrivilegeChecker, PrivilegeCheckerProvider,
        StaticExprSessionVars, new_session_vars_provider,
    };

    let fn_name = p[1].as_str().unwrap();
    let hook_mode = p[6].as_str().unwrap();
    let has_props = p[7].as_str().unwrap();
    let auth_user = p[8].as_str().unwrap().to_owned();
    let auth_host = p[9].as_str().unwrap().to_owned();
    let do_clone = p[10].as_bool().unwrap();

    let make_ctx = || {
        let vars = Arc::new(
            StaticExprSessionVars::with_defaults().with_user(Some(UserIdentity {
                username: auth_user.clone(),
                hostname: auth_host.clone(),
                auth_username: auth_user.clone(),
                auth_hostname: auth_host.clone(),
                ..Default::default()
            })),
        );
        let meta_is: MetaOnlyInfoSchemaRef = Arc::new(Misc5b1MetaIS { ver: 7 });
        let pc: Arc<dyn PrivilegeChecker> = Arc::new(Misc5b1PrivChecker { allow_select: true });
        let mut props: Vec<tidb_sessionctx::exprctx::OptionalEvalPropProviderRef> = Vec::new();
        if has_props != "no_is" && has_props != "none" {
            props.push(Arc::new(InfoSchemaPropProvider(Arc::new(move |_| {
                Some(Arc::clone(&meta_is))
            }))));
        }
        if has_props != "no_priv" && has_props != "none" {
            props.push(Arc::new(PrivilegeCheckerProvider(Arc::new(move || {
                Arc::clone(&pc)
            }))));
        }
        if has_props != "no_vars" && has_props != "none" {
            props.push(Arc::new(new_session_vars_provider(vars)));
        }
        let mut opts = Vec::new();
        if !props.is_empty() {
            opts.push(es::with_optional_property(props));
        }
        ctx_of_with(&p[3], opts, None)
    };

    let ctx_row = make_ctx();
    let ctx_vec = make_ctx();
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[4], &p[5], &Value::Null);

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };

    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = tidb_types::field_type::new_field_type(tidb_base::mysql::TypeUnspecified);
            match new_function(&*ctx_row.0, fn_name, tp, args) {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };

    let mock: Option<Arc<tidb_expression::builtin_info::EncodeRecordKeyFromRowFn>> = match hook_mode
    {
        "nil" => None,
        "ok" => Some(Arc::new(|ctx, st, _pc, _is, args, row| {
            let Some(s0) = args[0].eval_string(ctx, st, row)? else {
                return Ok(None);
            };
            let Some(s1) = args[1].eval_string(ctx, st, row)? else {
                return Ok(None);
            };
            let mut out = s0;
            out.push(b'/');
            out.extend_from_slice(&s1);
            Ok(Some(out))
        })),
        "null" => Some(Arc::new(|_, _, _, _, _, _| Ok(None))),
        "access_denied" => Some(Arc::new(|_, _, _, _, _, _| {
            Err(tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied.clone())
        })),
        "other_err" => Some(Arc::new(|_, _, _, _, _, _| {
            Err(tidb_base::Error::plain("mock encode fail"))
        })),
        other => panic!("misc5b1 encode_key: unknown hookMode {other}"),
    };

    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row, vec) = if fn_name == tidb_expression::ast_funcs::TiDBEncodeRecordKey {
        let prev = swap_encode_record_key_from_row(mock);
        let res = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
        let _ = swap_encode_record_key_from_row(prev);
        res
    } else {
        let prev = swap_encode_index_key_from_row(mock);
        let res = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
        let _ = swap_encode_index_key_from_row(prev);
        res
    };
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

// p: ["lastval", argsIn, ctxIn, colsIn, rowsIn, currentDB, seqMap, lastVals, allowSelect, hasProps, authUser, authHost, doClone]
fn misc5b1_prop_lastval(p: &[Value]) -> Value {
    use tidb_sessionctx::expropt::{
        PrivilegeChecker, PrivilegeCheckerProvider, SequenceOperatorProvider, SequenceOperatorRef,
        StaticExprSessionVars, new_session_vars_provider,
    };
    use tidb_sessionctx::variable::sequence_state::SequenceState;

    let current_db = p[5].as_str().unwrap().to_owned();
    let seq_map: std::collections::HashMap<String, i64> = p[6]
        .as_object()
        .map(|obj| {
            obj.iter()
                .map(|(k, v)| (k.clone(), v.as_i64().unwrap()))
                .collect()
        })
        .unwrap_or_default();
    let last_vals: std::collections::HashMap<i64, i64> = p[7]
        .as_object()
        .map(|obj| {
            obj.iter()
                .map(|(k, v)| (k.parse::<i64>().unwrap(), v.as_i64().unwrap()))
                .collect()
        })
        .unwrap_or_default();
    let allow_select = p[8].as_bool().unwrap();
    let has_props = p[9].as_str().unwrap();
    let auth_user = p[10].as_str().unwrap().to_owned();
    let auth_host = p[11].as_str().unwrap().to_owned();
    let do_clone = p[12].as_bool().unwrap();

    let make_ctx = || {
        let seq_state = Arc::new(SequenceState::new());
        for (&id, &val) in &last_vals {
            seq_state.update_state(id, val);
        }
        let vars = Arc::new(
            StaticExprSessionVars::with_defaults()
                .with_user(Some(UserIdentity {
                    username: auth_user.clone(),
                    hostname: auth_host.clone(),
                    auth_username: auth_user.clone(),
                    auth_hostname: auth_host.clone(),
                    ..Default::default()
                }))
                .with_sequence_state(seq_state),
        );
        let pc: Arc<dyn PrivilegeChecker> = Arc::new(Misc5b1PrivChecker { allow_select });
        let sm = seq_map.clone();
        let mut props: Vec<tidb_sessionctx::exprctx::OptionalEvalPropProviderRef> = Vec::new();
        if has_props != "no_seq" && has_props != "none" {
            props.push(Arc::new(SequenceOperatorProvider(Arc::new(
                move |db: &str, name: &str| -> Result<SequenceOperatorRef, tidb_base::Error> {
                    let key = format!("{}.{}", db.to_lowercase(), name.to_lowercase());
                    if let Some(&id) = sm.get(&key) {
                        Ok(Arc::new(Misc5b1SeqOp { id }))
                    } else {
                        Err(tidb_base::Error::plain(format!(
                            "sequence {db}.{name} not found"
                        )))
                    }
                },
            ))));
        }
        if has_props != "no_vars" && has_props != "none" {
            props.push(Arc::new(new_session_vars_provider(vars)));
        }
        if has_props != "no_priv" && has_props != "none" {
            props.push(Arc::new(PrivilegeCheckerProvider(Arc::new(move || {
                Arc::clone(&pc)
            }))));
        }
        let mut opts = vec![es::with_current_db(current_db.clone())];
        if !props.is_empty() {
            opts.push(es::with_optional_property(props));
        }
        ctx_of_with(&p[2], opts, None)
    };

    let ctx_row = make_ctx();
    let ctx_vec = make_ctx();
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[3], &p[4], &Value::Null);

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };

    let mut built: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = tidb_types::field_type::new_field_type(tidb_base::mysql::TypeUnspecified);
            match new_function(&*ctx_row.0, tidb_expression::ast_funcs::LastVal, tp, args) {
                Err(e) => ex_err(&e),
                Ok(e) => {
                    let d = dump(&e);
                    built = Some(e);
                    d
                }
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = built else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = &*e {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec: ExprRef = if do_clone {
        let c: ExprRef = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };

    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row, vec) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    m.insert("row".into(), row);
    m.insert("vec".into(), vec);
    Value::Object(m)
}

// p: ["pop_row", kind]
fn misc5b1_prop_pop_row(p: &[Value]) -> Value {
    use tidb_base::mysql;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::util::pop_row_first_arg;
    use tidb_parser::gocharset::{CharsetUTF8MB4, CollationUTF8MB4};
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let kind = p[1].as_str().unwrap();
    let bctx = es::new_expr_context(vec![]);
    let c_int = |v: i64| -> ExprRef {
        Arc::new(Expr::Constant(Constant::new(
            new_int_datum(v),
            new_field_type(mysql::TypeLonglong),
        )))
    };
    let c_str = |v: &str| -> ExprRef {
        let mut ft = new_field_type(mysql::TypeVarchar);
        ft.set_charset(CharsetUTF8MB4);
        ft.set_collate(CollationUTF8MB4);
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(v.as_bytes().to_vec()),
            ft,
        )))
    };

    let in_expr = match kind {
        "const" => Ok(c_int(42)),
        "add" => new_function(
            bctx.as_ref(),
            ast::Plus,
            new_field_type(mysql::TypeLonglong),
            vec![c_int(1), c_int(2)],
        ),
        "row2" => new_function(
            bctx.as_ref(),
            ast::RowFunc,
            new_field_type(mysql::TypeUnspecified),
            vec![c_int(1), c_int(2)],
        ),
        "row3" => new_function(
            bctx.as_ref(),
            ast::RowFunc,
            new_field_type(mysql::TypeUnspecified),
            vec![c_int(1), c_int(2), c_int(3)],
        ),
        "row4" => new_function(
            bctx.as_ref(),
            ast::RowFunc,
            new_field_type(mysql::TypeUnspecified),
            vec![c_int(1), c_str("a"), c_int(3), c_int(4)],
        ),
        other => panic!("misc5b1 pop_row: unknown kind {other}"),
    };
    let in_expr = match in_expr {
        Ok(e) => e,
        Err(e) => return json!({"build_err": ex_err(&e)}),
    };
    match pop_row_first_arg(bctx.as_ref(), &in_expr) {
        Err(e) => json!({"err": ex_err(&e)}),
        Ok(None) => json!({"is_nil": true}),
        Ok(Some(ret)) => json!({"is_nil": false, "dump": dump(&ret)}),
    }
}

// ============================================================================
// MISC5b-2: Plan Decode (`TIDB_DECODE_PLAN`, `TIDB_DECODE_BINARY_PLAN`) & `TIDB_MVCC_INFO`
// ============================================================================

fn misc5b2_prop(p: &[Value]) -> Value {
    match p[0].as_str().unwrap() {
        "decode_plan" => misc5b2_prop_decode_plan(p),
        "mvcc_info" => misc5b2_prop_mvcc_info(p),
        other => panic!("misc5b2prop: unknown kind {other}"),
    }
}

struct Misc5b2SuperPrivChecker {
    allow_super: bool,
}

impl tidb_sessionctx::expropt::PrivilegeChecker for Misc5b2SuperPrivChecker {
    fn request_verification(
        &self,
        _db: &str,
        _table: &str,
        _column: &str,
        priv_: tidb_base::mysql::PrivilegeType,
    ) -> bool {
        if priv_ == tidb_base::mysql::SuperPriv {
            self.allow_super
        } else {
            true
        }
    }

    fn request_dynamic_verification(&self, _priv_name: &str, _grantable: bool) -> bool {
        true
    }
}

struct Misc5b2DummyKVStore;

impl tidb_kv::kv::Storage for Misc5b2DummyKVStore {
    fn begin<'a>(
        &'a self,
        _opts: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        unimplemented!()
    }
    fn get_snapshot(&self, _ver: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
        unimplemented!()
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), tidb_base::Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "dummy".to_owned()
    }
    fn current_version<'a>(
        &'a self,
        _txn_scope: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        unimplemented!()
    }
    fn name(&self) -> String {
        "dummy".to_owned()
    }
    fn describe(&self) -> String {
        "dummy".to_owned()
    }
    fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }
}

// p: ["decode_plan", funcName, argsIn, ctxIn, colsIn, rowsIn, doClone]
fn misc5b2_prop_decode_plan(p: &[Value]) -> Value {
    use tidb_base::errors;
    use tidb_base::gostd::json::base64_std_decode;
    use tidb_expression::builtin_info::swap_decode_binary_plan_hook;

    let func_name = p[1].as_str().unwrap();
    let do_clone = p[6].as_bool().unwrap();

    let ctx_row = ctx_of_with(&p[3], Vec::new(), None);
    let ctx_vec = ctx_of_with(&p[3], Vec::new(), None);
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[4], &p[5], &Value::Null);

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };

    let mut e: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            match new_function(ctx_row.0.as_ref(), func_name, tp, args) {
                Ok(ex) => {
                    let d = dump(&ex);
                    e = Some(ex);
                    d
                }
                Err(err) => ex_err(&err),
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = e else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = e.as_ref() {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec = if do_clone {
        let c = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };

    // tidb-expression (rank 8) cannot depend on tidb-observe (rank 10); install a minimal
    // test hook matching BinaryPlanDiscardedEncoded + Go base64/snappy error strings for the
    // cast domain (full DecodePlan/DecodeBinaryPlan parity is verified in tidb-observe,
    // tidb-planner, and live strict E2E).
    let prev = swap_decode_binary_plan_hook(Some(Arc::new(|s: &str| {
        let bytes = base64_std_decode(s.as_bytes())
            .map_err(|pos| errors::new(format!("illegal base64 data at input byte {pos}")))?;
        // Snappy-encoded `ExplainData { discarded_due_to_too_long: true }` (field 4 = varint 1: [0x20, 0x01],
        // snappy literal of len 2: [0x02, 0x04, 0x20, 0x01]).
        if bytes == [0x02, 0x04, 0x20, 0x01] {
            return Ok("(plan discarded because too long)".to_owned());
        }
        Err(errors::new("snappy: corrupt input"))
    })));
    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row_v, vec_v) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    swap_decode_binary_plan_hook(prev);
    m.insert("row".into(), row_v);
    m.insert("vec".into(), vec_v);
    Value::Object(m)
}

// p: ["mvcc_info", argsIn, ctxIn, colsIn, rowsIn, hasPriv, allowSuper, hasKVStore, doClone]
fn misc5b2_prop_mvcc_info(p: &[Value]) -> Value {
    use tidb_sessionctx::expropt::{
        KVStorePropProvider, PrivilegeChecker, PrivilegeCheckerProvider,
    };

    let has_priv = p[5].as_bool().unwrap();
    let allow_super = p[6].as_bool().unwrap();
    let has_kv = p[7].as_bool().unwrap();
    let do_clone = p[8].as_bool().unwrap();

    let make_ctx = || {
        let mut opts = Vec::new();
        if has_priv {
            let pc: Arc<dyn PrivilegeChecker> = Arc::new(Misc5b2SuperPrivChecker { allow_super });
            opts.push(es::with_optional_property(vec![Arc::new(
                PrivilegeCheckerProvider(Arc::new(move || Arc::clone(&pc))),
            )]));
        }
        if has_kv {
            let st: Arc<dyn tidb_kv::kv::Storage> = Arc::new(Misc5b2DummyKVStore);
            opts.push(es::with_optional_property(vec![Arc::new(
                KVStorePropProvider(Arc::new(move || Arc::clone(&st))),
            )]));
        }
        ctx_of_with(&p[2], opts, None)
    };

    let ctx_row = make_ctx();
    let ctx_vec = make_ctx();
    let ev_row = &ctx_row.1;
    let ev_vec = &ctx_vec.1;
    let (fts, input) = input_of(&p[3], &p[4], &Value::Null);

    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx_row, r, &fts))
                .collect();
            ev_row.truncate_warnings(0);
            args = Some(a);
            Value::Null
        }),
    );
    let Some(args) = args else {
        return Value::Object(m);
    };

    let mut e: Option<ExprRef> = None;
    m.insert(
        "res".into(),
        ex_try(|| {
            let tp = new_field_type(tidb_base::mysql::TypeUnspecified);
            match new_function(
                ctx_row.0.as_ref(),
                tidb_expression::ast_funcs::TiDBMVCCInfo,
                tp,
                args,
            ) {
                Ok(ex) => {
                    let d = dump(&ex);
                    e = Some(ex);
                    d
                }
                Err(err) => ex_err(&err),
            }
        }),
    );
    m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
    let Some(e) = e else {
        return Value::Object(m);
    };
    if let Expr::ScalarFunction(sf) = e.as_ref() {
        m.insert(
            "props".into(),
            json!(sf.function.required_optional_eval_props().0),
        );
    }
    let expr_vec = if do_clone {
        let c = Arc::new((*e).clone());
        m.insert("clone".into(), dump(&c));
        c
    } else {
        Arc::clone(&e)
    };
    m.insert("vec_flag".into(), json!(e.vectorized()));
    let (row_v, vec_v) = misc4_eval_both(ev_row, ev_vec, &e, &expr_vec, &input);
    m.insert("row".into(), row_v);
    m.insert("vec".into(), vec_v);
    Value::Object(m)
}
