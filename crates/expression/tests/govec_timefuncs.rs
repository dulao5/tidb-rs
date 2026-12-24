//! Replays the govec `timefuncs` vectors (tidb-rs-tracker `govec/domains/timefuncs.go`):
//! block D08.7 (Time Functions & Temporal Literals, `specs/D08.7-time-funcs`) against Go TiDB v8.5.8.
//!
//! `GOVEC_TIMEFUNCS_FILES` (comma-separated paths) replays extra-seed artifacts as well.

use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde_json::{Map, Value, json};
use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnHandler, new_static_warn_handler};
use tidb_base::mysql::{self, SQLMode};
use tidb_chunk::Chunk;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_expression::builtin_cast::build_cast_function_with_check;
use tidb_expression::eval::{RpnState, rt};
use tidb_expression::expression::eval_expr;
use tidb_expression::scalar_function::{new_function, new_function_base, new_function_try_fold};
use tidb_expression::*;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, FieldType,
};
use tidb_sessionctx::errctx::{Level, LevelMap};
use tidb_sessionctx::exprstatic as es;
use tidb_types::MyDecimal;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::context::Flags;
use tidb_types::datum::{self as dm, Datum};
use tidb_types::enum_type::Enum;
use tidb_types::field_type::new_field_type;
use tidb_types::field_type_builder::new_field_type_builder;
use tidb_types::set_type::Set;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/timefuncs.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn gs(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex(b) }),
    }
}

fn ungs(v: &Value) -> Vec<u8> {
    match v {
        Value::String(s) => s.as_bytes().to_vec(),
        Value::Object(m) => unhex(m["hex"].as_str().unwrap()),
        _ => panic!("not a GoString: {v}"),
    }
}

fn datum_in(v: &Value) -> Datum {
    let p = v.as_array().unwrap();
    let k = p[0].as_u64().unwrap() as u8;
    let mut d = Datum::default();
    match k {
        dm::KindNull => d.set_null(),
        dm::KindInt64 => d.set_int64(p[1].as_i64().unwrap()),
        dm::KindUint64 => d.set_uint64(p[1].as_u64().unwrap()),
        dm::KindFloat64 => d.set_float64(f64::from_bits(p[1].as_u64().unwrap())),
        dm::KindString => d.set_string(ungs(&p[1]), p[2].as_str().unwrap().to_owned()),
        dm::KindMysqlDecimal => {
            let mut x = MyDecimal::default();
            let _ = x.from_string(p[1].as_str().unwrap().as_bytes());
            d.set_mysql_decimal(x)
        }
        dm::KindBytes => d.set_bytes(Some(unhex(p[1].as_str().unwrap()))),
        dm::KindFloat32 => d.set_float32(f64::from_bits(p[1].as_u64().unwrap()) as f32),
        dm::KindMysqlBit => d.set_mysql_bit(BinaryLiteral(unhex(p[1].as_str().unwrap()))),
        dm::KindBinaryLiteral => d.set_binary_literal(BinaryLiteral(unhex(p[1].as_str().unwrap()))),
        dm::KindMysqlEnum => d.set_mysql_enum(
            Enum {
                value: p[1].as_u64().unwrap(),
                name: ungs(&p[2]),
            },
            p[3].as_str().unwrap().to_owned(),
        ),
        dm::KindMysqlSet => d.set_mysql_set(
            Set {
                value: p[1].as_u64().unwrap(),
                name: ungs(&p[2]),
            },
            p[3].as_str().unwrap().to_owned(),
        ),
        dm::KindMysqlTime => d.set_mysql_time(tidb_types::time::Time::from_raw(
            tidb_types::core_time::CoreTime(p[1].as_u64().unwrap()),
        )),
        dm::KindMysqlDuration => d.set_mysql_duration(tidb_types::time::Duration {
            duration: p[1].as_i64().unwrap(),
            fsp: p[2].as_i64().unwrap() as isize,
        }),
        dm::KindMysqlJSON => d.set_mysql_json(tidb_types::json::BinaryJSON {
            type_code: p[1].as_u64().unwrap() as u8,
            value: std::borrow::Cow::Owned(unhex(p[2].as_str().unwrap())),
        }),
        dm::KindVectorFloat32 => d.set_vector_float32(
            tidb_types::vector::parse_vector_float32(p[1].as_str().unwrap().as_bytes()).unwrap(),
        ),
        _ => panic!("datum_in: kind {k}"),
    }
    d
}

fn datum_out(d: &Datum) -> Value {
    match d.kind() {
        dm::KindNull => json!([d.kind()]),
        dm::KindInt64 => json!([d.kind(), d.get_int64()]),
        dm::KindUint64 => json!([d.kind(), d.get_uint64()]),
        dm::KindFloat64 => json!([d.kind(), d.get_float64().to_bits()]),
        dm::KindString => json!([d.kind(), gs(d.get_string()), d.collation()]),
        dm::KindMysqlDecimal => json!([d.kind(), d.get_mysql_decimal().string()]),
        dm::KindBytes => json!([d.kind(), hex(d.get_bytes())]),
        dm::KindMysqlTime => json!([d.kind(), d.get_mysql_time().raw().0]),
        dm::KindMysqlDuration => {
            let x = d.get_mysql_duration();
            json!([d.kind(), x.duration, x.fsp])
        }
        dm::KindMysqlJSON => {
            let j = d.get_mysql_json();
            json!([d.kind(), j.type_code, hex(&j.value)])
        }
        dm::KindVectorFloat32 => json!([d.kind(), d.get_vector_float32().string()]),
        dm::KindFloat32 => json!([d.kind(), f64::from(d.get_float32()).to_bits()]),
        dm::KindBinaryLiteral | dm::KindMysqlBit => json!([d.kind(), hex(d.get_bytes())]),
        dm::KindMysqlEnum => {
            let e = d.get_mysql_enum();
            json!([d.kind(), e.value, gs(&e.name), d.collation()])
        }
        dm::KindMysqlSet => {
            let st = d.get_mysql_set();
            json!([d.kind(), st.value, gs(&st.name), d.collation()])
        }
        k => panic!("datum_out: kind {k}"),
    }
}

fn ft_in(v: &Value) -> FieldType {
    let p = v.as_array().unwrap();
    let mut ft = new_field_type_builder()
        .set_type(p[0].as_u64().unwrap() as u8)
        .set_flag(p[1].as_u64().unwrap() as usize)
        .set_flen(p[2].as_i64().unwrap() as isize)
        .set_decimal(p[3].as_i64().unwrap() as isize)
        .set_charset(p[4].as_str().unwrap())
        .set_collate(p[5].as_str().unwrap())
        .build_p();
    if !p[6].is_null() {
        ft.set_elems(Some(p[6].as_array().unwrap().iter().map(ungs).collect()));
    }
    ft
}

fn ft_out(ft: &FieldType) -> Value {
    let elems = ft
        .get_elems()
        .map(|es| Value::Array(es.iter().map(|e| gs(e)).collect()))
        .unwrap_or(Value::Null);
    json!([
        ft.get_type(),
        ft.get_flag(),
        ft.get_flen(),
        ft.get_decimal(),
        ft.get_charset(),
        ft.get_collate(),
        elems
    ])
}

fn dump(e: &Expr) -> Value {
    match e {
        Expr::Column(c) => {
            let ve = c.virtual_expr.as_ref().map_or(Value::Null, |v| dump(v));
            json!({ "col": [c.unique_id, c.index, ft_out(&c.ret_type), gs(c.orig_name.as_bytes()), ve] })
        }
        Expr::CorrelatedColumn(c) => {
            json!({ "corr": [c.column.unique_id, ft_out(&c.column.ret_type)] })
        }
        Expr::Constant(c)
        | Expr::ScalarSubQuery(tidb_expression::ScalarSubQuery { constant: c, .. }) => {
            json!({ "const": [datum_out(&c.value), ft_out(&c.ret_type)] })
        }
        Expr::ScalarFunction(x) => {
            let args: Vec<Value> = x.get_args().iter().map(|a| dump(a)).collect();
            let all_vec = x.get_args().iter().all(|a| a.vectorized());
            let sig_vec = if all_vec { x.vectorized() } else { true };
            let (chs, coll) = x.charset_and_collation();
            let ci = &x.function.collation_info;
            json!({ "f": [
                x.func_name.l, x.func_name.o, x.function.sig.name, ft_out(x.ret_type()), args,
                sig_vec, chs, coll, x.function.pb_code(), ci.has_coercibility(),
                x.coercibility().0, x.repertoire().0, ci.is_explicit_charset()
            ] })
        }
    }
}

fn dec_out(d: &MyDecimal) -> Value {
    let j: Value = serde_json::from_slice(&d.marshal_json().unwrap()).unwrap();
    let mut st = vec![
        j["DigitsInt"].clone(),
        j["DigitsFrac"].clone(),
        j["ResultFrac"].clone(),
        json!(i64::from(j["Negative"].as_bool().unwrap())),
    ];
    st.extend(j["WordBuf"].as_array().unwrap().iter().cloned());
    json!({ "s": String::from_utf8(d.to_string()).unwrap(), "str": d.string(), "st": st })
}

fn time_out(t: &tidb_types::time::Time) -> Value {
    json!([t.raw().0.to_string(), gs(&t.string())])
}

fn json_out(j: &tidb_types::json::BinaryJSON<'_>) -> Value {
    json!([j.type_code, hex(&j.value)])
}

fn warns(ws: &[SQLWarn]) -> Value {
    Value::Array(
        ws.iter()
            .map(|w| json!([&*w.level, gs(&w.err.error())]))
            .collect(),
    )
}

fn ex_try(f: impl FnOnce() -> Value) -> Value {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| json!({ "panic": true }))
}

fn ex_err(e: &Error) -> Value {
    json!({ "err": gs(&e.error()) })
}

fn err_or_null(r: &Result<(), Error>) -> Value {
    match r {
        Ok(()) => Value::Null,
        Err(e) => gs(&e.error()),
    }
}

type Ctxs = (Arc<es::ExprContext>, Arc<es::EvalContext>);

fn parse_tz(s: &str) -> Arc<tidb_base::gostd::time::Location> {
    if let Ok(loc) = tidb_base::gostd::time::load_location(s) {
        return loc;
    }
    if let Some(rest) = s.strip_prefix('+').or_else(|| s.strip_prefix('-')) {
        let sign = if s.starts_with('-') { -1 } else { 1 };
        let (h, m) = rest.split_once(':').expect("invalid tz offset");
        let secs = h.parse::<i32>().unwrap() * 3600 + m.parse::<i32>().unwrap() * 60;
        return tidb_base::gostd::time::fixed_zone("", sign * secs);
    }
    panic!("unknown tz: {s}");
}

struct MockSafeTsStore(u64);

impl tidb_kv::kv::Oracle for MockSafeTsStore {
    fn get_timestamp_async(&self, _: &str) -> tidb_kv::kv::TsFuture {
        Box::pin(async { Ok(1) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> tidb_kv::kv::TsFuture {
        Box::pin(async { Ok(1) })
    }
}

impl tidb_kv::kv::Storage for MockSafeTsStore {
    fn begin<'a>(
        &'a self,
        _: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unused")) })
    }
    fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
        unreachable!()
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        unreachable!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock".to_owned()
    }
    fn current_version<'a>(
        &'a self,
        _: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
    }
    fn name(&self) -> String {
        "mock".to_owned()
    }
    fn describe(&self) -> String {
        "mock".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        self.0
    }
}

fn mask_clock_vals(v: Value) -> Value {
    match v {
        Value::Array(arr) => Value::Array(
            arr.into_iter()
                .map(|x| {
                    if x.is_null() {
                        Value::Null
                    } else {
                        json!("<clock>")
                    }
                })
                .collect(),
        ),
        other => other,
    }
}

fn ctx_of(v: &Value) -> Ctxs {
    let a = v.as_array().unwrap();
    let mut lm: LevelMap = Default::default();
    for (i, l) in a[1].as_array().unwrap().iter().enumerate() {
        lm[i] = Level(l.as_u64().unwrap() as _);
    }
    let mut opts = vec![
        es::with_type_flags(Flags(a[0].as_u64().unwrap() as u16)),
        es::with_err_level_map(lm),
        es::with_warn_handler(Some(Arc::new(new_static_warn_handler(0)))),
    ];
    if a.len() > 2 {
        opts.push(es::with_max_allowed_packet(a[2].as_u64().unwrap()));
        opts.push(es::with_sql_mode(SQLMode(a[3].as_u64().unwrap() as i64)));
    }
    if a.len() > 4 {
        let ns = a[4].as_i64().unwrap();
        opts.push(es::with_current_time(Arc::new(move || {
            Ok(tidb_base::gostd::time::unix(0, ns).in_loc(&tidb_base::gostd::time::utc()))
        })));
    }
    if a.len() > 5 {
        opts.push(es::with_div_precision_increment(a[5].as_i64().unwrap()));
    }
    if a.len() > 7 {
        let tz = a[7].as_str().unwrap();
        if !tz.is_empty() {
            opts.push(es::with_location(Some(parse_tz(tz))));
        }
    }
    if a.len() > 8 {
        let dwf = a[8].as_str().unwrap();
        if !dwf.is_empty() {
            opts.push(es::with_default_week_format_mode(dwf.to_owned()));
        }
    }
    if a.len() > 10 {
        let mut props: Vec<tidb_sessionctx::exprctx::OptionalEvalPropProviderRef> = Vec::new();
        if let Some(tso) = a[10].as_str() {
            let vars = tidb_sessionctx::expropt::StaticExprSessionVars::with_defaults()
                .with_tidb_current_ts(tso.to_owned());
            props.push(Arc::new(
                tidb_sessionctx::expropt::new_session_vars_provider(Arc::new(vars)),
            ));
        }
        if a.len() > 11
            && let Some(safe_ts) = a[11].as_u64()
        {
            let store: Arc<dyn tidb_kv::kv::Storage> = Arc::new(MockSafeTsStore(safe_ts));
            props.push(Arc::new(tidb_sessionctx::expropt::KVStorePropProvider(
                Arc::new(move || Arc::clone(&store)),
            )));
        }
        if !props.is_empty() {
            opts.push(es::with_optional_property(props));
        }
    }
    let ev = es::new_eval_context(opts);
    let mut copts = vec![es::with_eval_ctx(Arc::clone(&ev))];
    if a.len() > 6 {
        copts.push(es::with_rng(Arc::new(parking_lot::Mutex::new(
            tidb_sessionctx::variable::session_state::MysqlRng::new_with_seed(
                a[6].as_i64().unwrap(),
            ),
        ))));
    }
    if a.len() > 9 {
        copts.push(es::with_sys_date_is_now(a[9].as_bool().unwrap()));
    }
    let ctx = es::new_expr_context(copts);
    (ctx, ev)
}

fn input_of(cols: &Value, rows: &Value, sel: &Value) -> (Vec<FieldType>, Chunk) {
    let fts: Vec<FieldType> = cols.as_array().unwrap().iter().map(ft_in).collect();
    let rows = rows.as_array().unwrap();
    let mut chk = new_chunk_with_capacity(&fts, rows.len());
    for r in rows {
        for (c, d) in r.as_array().unwrap().iter().enumerate() {
            chk.append_datum(c, &datum_in(d));
        }
    }
    if let Some(s) = sel.as_array() {
        chk.set_sel(Some(
            s.iter().map(|v| v.as_u64().unwrap() as usize).collect(),
        ));
    }
    (fts, chk)
}

fn expr_of(ctx: &Ctxs, v: &Value, fts: &[FieldType]) -> ExprRef {
    let a = v.as_array().unwrap();
    match a[0].as_str().unwrap() {
        "col" => {
            let i = a[1].as_u64().unwrap() as usize;
            Expr::Column(Column {
                unique_id: i as i64 + 1,
                index: i as isize,
                ret_type: Arc::new(fts[i].clone()),
                orig_name: "c".into(),
                ..Column::default()
            })
            .into_ref()
        }
        "const" => Expr::Constant(Constant::new(datum_in(&a[1]), ft_in(&a[2]))).into_ref(),
        "cast" => build_cast_function_with_check(
            &*ctx.0,
            expr_of(ctx, &a[2], fts),
            ft_in(&a[1]),
            false,
            false,
        )
        .unwrap(),
        "fn" => {
            let args: Vec<ExprRef> = a[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(ctx, r, fts))
                .collect();
            new_function_base(
                &*ctx.0,
                a[1].as_str().unwrap(),
                new_field_type(mysql::TypeUnspecified),
                args,
            )
            .unwrap()
        }
        k => panic!("expr_of: {k}"),
    }
}

fn cell(col: &tidb_chunk::Column, ft: &FieldType, i: usize) -> Value {
    if col.is_null(i) {
        return Value::Null;
    }
    match ft.get_type() {
        mysql::TypeBit => return json!(hex(col.get_bytes(i))),
        mysql::TypeEnum => {
            let e = col.get_enum(i);
            return json!([e.value, gs(&e.name)]);
        }
        mysql::TypeSet => {
            let s = col.get_set(i);
            return json!([s.value, gs(&s.name)]);
        }
        mysql::TypeFloat => return json!(col.get_float32(i).to_bits().to_string()),
        _ => {}
    }
    let et = ft.eval_type();
    if et == ETInt {
        if mysql::has_unsigned_flag(ft.get_flag()) {
            json!(col.get_uint64(i).to_string())
        } else {
            json!(col.get_int64(i).to_string())
        }
    } else if et == ETReal {
        json!(col.get_float64(i).to_bits().to_string())
    } else if et == ETDecimal {
        dec_out(&col.get_decimal(i))
    } else if et == ETString {
        gs(col.get_string(i))
    } else if et == ETDatetime || et == ETTimestamp {
        time_out(&col.get_time(i))
    } else if et == ETDuration {
        json!(col.get_duration(i, 0).duration)
    } else if et == ETJson {
        json_out(&col.get_json(i))
    } else if et == ETVectorFloat32 {
        json!(hex(col.get_vector_float32(i).zero_copy_serialize()))
    } else {
        panic!("cell")
    }
}

fn column(col: &tidb_chunk::Column, ft: &FieldType, n: usize) -> Value {
    Value::Array((0..n).map(|i| cell(col, ft, i)).collect())
}

fn exec_build(p: &[Value]) -> Value {
    let st = EvalState::new();
    let ctx = ctx_of(&p[3]);
    let ev = &ctx.1;
    let (fts, input) = input_of(&p[4], &p[5], &p[6]);
    let mut m = Map::new();
    let mut args: Option<Vec<ExprRef>> = None;
    m.insert(
        "args".into(),
        ex_try(|| {
            let a: Vec<ExprRef> = p[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| expr_of(&ctx, r, &fts))
                .collect();
            ev.truncate_warnings(0);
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
            let tp = new_field_type(mysql::TypeUnspecified);
            let name = p[1].as_str().unwrap();
            let res = match p[0].as_i64().unwrap() {
                0 => new_function_base(&*ctx.0, name, tp, args.clone()),
                1 => new_function(&*ctx.0, name, tp, args.clone()),
                _ => new_function_try_fold(&*ctx.0, name, tp, args.clone()),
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
    m.insert("bwarns".into(), warns(&ev.truncate_warnings(0)));
    if let Some(e) = built {
        let mask_clock = p[1]
            .as_str()
            .is_some_and(|n| n.eq_ignore_ascii_case("sysdate"))
            && !ctx.0.get_sysdate_is_now();
        let tp = e.get_type(&**ev).into_owned();
        let et = tp.eval_type();
        for (key, on) in [("row", false), ("vec", true)] {
            m.insert(
                key.into(),
                ex_try(|| {
                    let mut rpn = RpnState::default();
                    let mut col = rt::empty_column();
                    let r = eval_expr(&**ev, &st, &mut rpn, on, &e, et, &input, &mut col);
                    let mut o = Map::new();
                    o.insert("err".into(), err_or_null(&r));
                    o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                    if r.is_ok() {
                        let v = column(&col, &tp, col.rows());
                        o.insert("v".into(), if mask_clock { mask_clock_vals(v) } else { v });
                    }
                    Value::Object(o)
                }),
            );
        }
    }
    Value::Object(m)
}

fn exec_clone(p: &[Value]) -> Value {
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
            let tp = new_field_type(mysql::TypeUnspecified);
            let name = p[1].as_str().unwrap();
            let res = if p[0].as_i64().unwrap() == 0 {
                new_function_base(&*ctx.0, name, tp, args)
            } else {
                new_function(&*ctx.0, name, tp, args)
            };
            match res {
                Err(e) => ex_err(&e),
                Ok(e) => {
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
    let mask_clock = p[1]
        .as_str()
        .is_some_and(|n| n.eq_ignore_ascii_case("sysdate"))
        && !ctx.0.get_sysdate_is_now();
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
                let v = column(&col, &tp, col.rows());
                o.insert("v".into(), if mask_clock { mask_clock_vals(v) } else { v });
            }
            Value::Object(o)
        }));
    }
    m.insert("steps".into(), Value::Array(out));
    Value::Object(m)
}

fn exec_part_imp(p: &[Value]) -> Value {
    let st = EvalState::new();
    let mode = p[0].as_i64().unwrap();
    let ctx = ctx_of(&p[2]);
    let ev = &ctx.1;
    let (fts, mut input) = input_of(&p[3], &p[4], &p[5]);
    let mut m = Map::new();
    let args: Vec<ExprRef> = p[1]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| expr_of(&ctx, r, &fts))
        .collect();
    ev.truncate_warnings(0);
    let dn = new_function_base(
        &*ctx.0,
        ast_funcs::DayName,
        new_field_type(mysql::TypeUnspecified),
        args,
    )
    .unwrap();
    if mode == 3 {
        m.insert("expr".into(), dump(&dn));
        for (key, on) in [("row", false), ("vec", true)] {
            m.insert(
                key.into(),
                ex_try(|| {
                    let mut rpn = RpnState::default();
                    let r = expression::vec_eval_bool(
                        &**ev,
                        &st,
                        &mut rpn,
                        on,
                        std::slice::from_ref(&dn),
                        &mut input,
                        Vec::new(),
                        Vec::new(),
                    );
                    let mut o = Map::new();
                    let err_v = match &r {
                        Ok(_) => Value::Null,
                        Err(e) => gs(&e.error()),
                    };
                    o.insert("err".into(), err_v);
                    o.insert("warns".into(), warns(&ev.truncate_warnings(0)));
                    if let Ok((sel, nulls)) = r {
                        o.insert("sel".into(), json!(sel));
                        o.insert("nulls".into(), json!(nulls));
                    }
                    Value::Object(o)
                }),
            );
        }
        return Value::Object(m);
    }
    let target = match mode {
        0 => new_field_type(mysql::TypeLonglong),
        1 => {
            let mut ft = new_field_type(mysql::TypeLonglong);
            ft.add_flag(mysql::UnsignedFlag);
            ft
        }
        _ => new_field_type(mysql::TypeDouble),
    };
    let e = build_cast_function_with_check(&*ctx.0, dn, target, false, false).unwrap();
    m.insert("expr".into(), dump(&e));
    m.insert("bwarns".into(), warns(&ev.truncate_warnings(0)));
    let tp = e.get_type(&**ev).into_owned();
    let et = tp.eval_type();
    for (key, on) in [("row", false), ("vec", true)] {
        m.insert(
            key.into(),
            ex_try(|| {
                let mut rpn = RpnState::default();
                let mut col = rt::empty_column();
                let r = eval_expr(&**ev, &st, &mut rpn, on, &e, et, &input, &mut col);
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

fn exec(op: &str, p: &[Value]) -> Value {
    match op {
        "litbuild" | "fmtbuild" | "partbuild" | "tzbuild" | "arithbuild" | "addsubbuild"
        | "weekbuild" | "clockbuild" => exec_build(p),
        "partimp" => exec_part_imp(p),
        "timeclone" => exec_clone(p),
        _ => panic!("timefuncs: unknown op {op}"),
    }
}

fn read_file(path: &str) -> String {
    let f = std::fs::File::open(path).unwrap_or_else(|e| panic!("open {path}: {e}"));
    let mut s = String::new();
    if path.ends_with(".gz") {
        flate2::read::GzDecoder::new(f)
            .read_to_string(&mut s)
            .unwrap();
    } else {
        std::io::BufReader::new(f).read_to_string(&mut s).unwrap();
    }
    s
}

fn replay(path: &str) {
    let text = read_file(path);
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "timefuncs");
    assert_eq!(header["goarch"], GO_TARGET);

    let mut fails = vec![];
    let mut n = 0usize;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let got = exec(op, rec["args"].as_array().unwrap());
        let want = &rec["out"];
        if &got != want {
            fails.push(format!(
                "#{n} ({} / {op}) args={}:\n  got:  {got}\n  want: {want}",
                rec["src"].as_str().unwrap_or(""),
                rec["args"]
            ));
        }
        n += 1;
    }
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
    let shown: Vec<_> = fails.iter().take(12).map(|s| s.as_str()).collect();
    assert!(
        fails.is_empty(),
        "{path}: {} of {n} records differ:\n{}",
        fails.len(),
        shown.join("\n")
    );
    eprintln!("{path}: {n}/{n} records match");
}

#[test]
fn govec_timefuncs() {
    if std::env::var("GOVEC_TIMEFUNCS_SKIP_MAIN").is_err() {
        replay(&vectors());
    }
    if let Ok(files) = std::env::var("GOVEC_TIMEFUNCS_FILES") {
        for f in files.split(',').filter(|f| !f.is_empty()) {
            replay(f);
        }
    }
}
