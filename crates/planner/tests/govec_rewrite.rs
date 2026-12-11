//! Replays the govec `rewrite` vectors (tidb-rs-tracker `govec/domains/rewrite.go`): the
//! planner's expression rewriter outside subqueries (D09.2 part 1) against Go TiDB v8.5.8.
//!
//! Each record is one expression, parsed as the only field of `select <expr> from <table>`,
//! rewritten with the table's columns as the schema (`rewriteAstExprWithPlanCtx`): the
//! resulting tree (every node's type, collation, coercibility; constants with their
//! parameter-marker order and deferred function), its string, the visit infos and the
//! warnings must equal Go's, and so must the error when Go fails.
//!
//! Records whose Rust result is a boundary stub (`blocked-by:<block>`, D09.2 spec §4) are
//! counted per block and the counts are pinned (constitution §7.3). Records Go cannot parse
//! are skipped; a statement Go parses must parse in Rust.
//!
//! The new-collation switch is process-wide: this file holds one test.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use serde_json::{Value, json};
use tidb_base::blocked::blocked_by;
use tidb_base::contextutil::{
    StaticWarnHandler, WarnHandler, new_plan_cache_tracker, new_static_warn_handler,
};
use tidb_base::gostd::time::utc;
use tidb_base::mysql::SQLMode;
use tidb_expression::expression::{Expr, table_info_to_schema_and_names};
use tidb_model::TableInfo;
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::expression_rewriter::rewrite_ast_expr_with_full_plan_ctx;
use tidb_sessionctx::errctx::{self, Level, LevelMap};
use tidb_sessionctx::exprctx::BuildContextRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::error::ErrUnknownSystemVar;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::MyDecimal;
use tidb_types::collate;
use tidb_types::context::Flags;
use tidb_types::datum::{self as dm, Datum};

/// The records answered by each boundary stub (D09.2 spec §4).
///
/// - D02.2: AST nodes the Rust parser does not model;
/// - D09.4: GROUPING(); D09.6: subqueries; D09.15: DEFAULT() and VALUES().
/// - D08.6 / D08.7 / D08.9: built-in function families whose classes are not ported yet
///   (string functions; time functions; IF / IFNULL / NULLIF, ...): the rewriter
///   builds the call, the registry stops it. LIKE, SUBSTRING/SUBSTR/MID, CONCAT/CONCAT_WS,
///   IN, CASE, ROW, EXTRACT, DATE_ADD / DATE_SUB, and user variables (`@a`, `@a := ...`)
///   compare against Go since their function classes are ported (a CONCAT record that also
///   calls IF/IFNULL/NULLIF is now stopped at that function, D08.9).
const EXPECTED_BLOCKED: &[(&str, usize)] = &[
    ("D08.6", 10),
    ("D08.7", 6),
    ("D08.9", 6),
    ("D09.15", 4),
    ("D09.4", 2),
    ("D09.6", 4),
];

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

/// Records that differ from Go only by a Go aliasing effect that is not emulated.
///
/// - D09.2 spec §5 item 3: Go pushes the schema's `*Column` itself for every reference to a
///   column, so the coercibility one reference derives lazily is cached for all of them; an
///   ENUM column first compared as a string (implicit coercibility) and then cast to INT keeps
///   "implicit" on the cast's clone, where tidb-rs derives "numeric" from the INT-flagged type.
///   The value only matters for string collation derivation, which an INT context never does.
/// - Go changes shared constants and types in place where tidb-rs changes a copy (the
///   comparison functions, D08.4 spec §4 item 1; `PropagateType`, D08.8 spec §4.6). The
///   rewriter shares one node between several functions (`a IN (x, y)` with non-constant
///   items is `a = x OR a = y`, `a BETWEEN l AND r` is `a >= l AND a <= r`), so a later
///   comparison's refining (a YEAR constant 1 becomes 2001, `RemoveMutableConst` drops the
///   parameter marker) or a later `CAST(.. AS DOUBLE)` of a DECIMAL division (its flen and
///   decimal) also shows in the earlier function in Go. These records were blocked at `IN` /
///   `LIKE` / `CASE` before the IN, LIKE and CASE WHEN function classes (D08.9, D08.6) were
///   ported; the differences are in the comparison, cast and constant-folding functions, not
///   in IN, LIKE or CASE (D08.9 spec §5, §7).
///
/// Each entry is the expression and the JSON pointers of the values that differ; the record
/// must match Go with those values blanked out on both sides (review of the expression
/// rewriter, point 3).
const KNOWN_ALIASING_DIFFS: &[(&str, &[&str])] = &[
    (
        "((('10' = j) >= f) <= ((cast(h as signed)) div (j << true)))",
        &["/e/f/4/1/f/4/1/f/4/0/col/5"],
    ),
    // YEAR refining of `true <= n` changes the shared `true` of `true >= q` to 2001.
    (
        "((true between q and n) <= ((b is null) like 'abc'))",
        &["/e/f/4/0/f/4/0/f/4/0/const/0/1", "/s"],
    ),
    // `RemoveMutableConst` of `? = q` drops the parameter marker of the shared `?` of `? = j`.
    (
        "(((? in (j, q)) or (1 in (1, '10'))) in (null, n))",
        &["/e/f/4/0/f/4/0/f/4/0/f/4/0/const/2"],
    ),
    // YEAR refining and `RemoveMutableConst` of `x <= n` change the shared deferred constant
    // `x` of `x >= abs(-3)`.
    (
        "(q in (n, ((2.5 or ?) between (abs(-3)) and n)))",
        &[
            "/e/f/4/2/f/4/0/const/3/f/4/0/const/0/1",
            "/e/f/4/2/f/4/0/const/3/f/4/0/const/3",
            "/s",
        ],
    ),
    // `PropagateType` of `CAST(div AS DOUBLE)` in `div = j` changes the flen / decimal of the
    // shared DECIMAL division of `div = (-b) / ..`.
    (
        "(((c in ('10', 0)) / (n like 'a%')) in (((-b) / (i like '_')), j))",
        &["/e/f/4/0/f/4/0/f/3/2", "/e/f/4/0/f/4/0/f/3/3"],
    ),
    // `RemoveMutableConst` of the second comparison drops the parameter marker of the shared `?`.
    (
        "(? in (h, ((0 like '_') is null)))",
        &["/e/f/4/0/f/4/0/const/3/f/4/0/const/2"],
    ),
    // `FoldConstant` of `case when true then j else -3 end` gives the column it returns the
    // CASE's repertoire (UNICODE) in place: in Go that is the schema's `*Column` j, which every
    // reference shares (D09.2 spec §5 item 3), so the j of the comparison keeps UNICODE; in
    // tidb-rs the folded copy has it and the comparison's j derives ASCII from its ENUM type.
    // Blocked at CASE before the CASE WHEN function class (D08.9) was ported.
    (
        "(0 between ((e in (2.5, ?)) in ((case when true then j else -3 end), (cast(a as decimal(8,3))))) and (~(2.5 like '_')))",
        &["/e/f/4/0/f/4/1/f/4/0/f/4/1/col/6"],
    ),
    // `PropagateType` of the `CAST(.. AS DOUBLE)` in the comparison with `i` changes the flen /
    // decimal of the shared DECIMAL cast of the folded CASE (`-h`) in the comparison with the
    // inner IN. Blocked at CASE before the CASE WHEN function class (D08.9) was ported.
    (
        "((case when (cast(-3 as signed)) then (-h) else (q * 1) end) in (((cast(j as decimal(8,3))) in ((c between null and -3), 0)), i))",
        &["/e/f/4/0/f/4/0/f/3/2", "/e/f/4/0/f/4/0/f/3/3", "/s"],
    ),
    // Same D09.2 spec §5 item 3 ENUM coercibility aliasing as entry 1: `cast(j as signed)`
    // derives implicit coercibility (2) on the shared `*Column` j in Go before `bitand` adds
    // `EnumSetAsIntFlag`, whereas tidb-rs derives numeric (5) on the INT-flagged copy in both
    // branches of `between`. Blocked at `length(n)` before D08.6 STR2 was ported.
    (
        "((j & (cast(j as signed))) between (i > (2.5 like '_')) and ((length(n)) is false))",
        &["/e/f/4/0/f/4/0/f/4/0/col/5", "/e/f/4/1/f/4/0/f/4/0/col/5"],
    ),
    // `PropagateType` of `CAST(.. AS DOUBLE)` in the second OR branch of IN changes the flen /
    // decimal of the shared DECIMAL `plus` node in the first branch. Blocked at IF (D08.9).
    (
        "((h + (if(g, 2.5, true))) in (b, (case when (i | b) then (d = ?) else ? end)))",
        &["/e/f/4/0/f/4/0/f/3/2", "/e/f/4/0/f/4/0/f/3/3"],
    ),
    // `NULLIF(2.5, cast(abs(b) as double))` rewrites to `IF(2.5 = ..., NULL, 2.5)` sharing `2.5`:
    // `PropagateType` of `2.5` to DOUBLE in the EQ mutates the shared `2.5` flen/decimal in place.
    // Blocked at IF (D08.9).
    (
        "(nullif(2.5, (cast((abs(b)) as double))))",
        &[
            "/e/f/3/2",
            "/e/f/3/3",
            "/e/f/4/1/const/1/2",
            "/e/f/4/1/const/1/3",
            "/e/f/4/2/const/1/2",
            "/e/f/4/2/const/1/3",
        ],
    ),
    // `NULLIF(?, -3)` rewrites to `IF(? = -3, NULL, ?)` sharing `?`: `RemoveMutableConst` in the
    // EQ clears the parameter marker index on the shared `?` in place. Blocked at IF (D08.9).
    (
        "(2.5 << (cast((nullif(?, -3)) as date)))",
        &["/e/f/4/1/f/4/0/f/4/0/const/2"],
    ),
    // Shared schema `*Column` `j` (D09.2 spec §5 item 3): `j <=> x'41'` inside `ifnull(null, ...)`
    // caches implicit coercibility on `j` in place, which the sibling `j` in `IN` also sees in Go.
    // Blocked at IFNULL (D08.9).
    (
        "(((true and -3) is not null) in (j, (ifnull(null, (j <=> x'41')))))",
        &["/e/f/4/1/col/5"],
    ),
];

/// `got` and `want` with the known aliasing difference of `expr` blanked out, when `expr` has
/// one.
fn without_known_aliasing(expr: &str, got: &Value, want: &Value) -> Option<(Value, Value)> {
    let (_, ptrs) = KNOWN_ALIASING_DIFFS.iter().find(|(e, _)| *e == expr)?;
    let (mut g, mut w) = (got.clone(), want.clone());
    for ptr in *ptrs {
        for v in [&mut g, &mut w] {
            *v.pointer_mut(ptr)
                .unwrap_or_else(|| panic!("{expr}: no value at {ptr}")) = Value::Null;
        }
    }
    Some((g, w))
}

/// The JSON pointers where two values differ (to locate a known difference).
fn diff_paths(a: &Value, b: &Value, path: String, out: &mut Vec<String>) {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            for (k, v) in x {
                match y.get(k) {
                    Some(w) => diff_paths(v, w, format!("{path}/{k}"), out),
                    None => out.push(format!("{path}/{k}")),
                }
            }
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            for (i, (v, w)) in x.iter().zip(y).enumerate() {
                diff_paths(v, w, format!("{path}/{i}"), out);
            }
        }
        _ if a == b => {}
        _ => out.push(path),
    }
}

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// vec.GoString's JSON form.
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

fn dec_of(s: &str) -> MyDecimal {
    let mut d = MyDecimal::default();
    let _ = d.from_string(s.as_bytes());
    d
}

/// d2DatumIn (the kinds the generator binds to parameters).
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
        dm::KindMysqlDecimal => d.set_mysql_decimal(dec_of(p[1].as_str().unwrap())),
        _ => panic!("datum_in: kind {k}"),
    }
    d
}

/// d2DatumInOf.
fn datum_dump(d: &Datum) -> Value {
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
        k => panic!("datum_dump: kind {k}"),
    }
}

/// sfFtIn.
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

/// rwDump.
fn dump(e: &Expr) -> Value {
    match e {
        Expr::Column(c) => json!({ "col": [
            c.unique_id, c.id, c.index, ft_out(&c.ret_type), gs(c.orig_name.as_bytes()),
            e.coercibility().0, e.repertoire().0
        ] }),
        Expr::CorrelatedColumn(_) => json!({ "corr": "unexpected" }),
        Expr::Constant(c) => {
            let pm = c.param_marker.map_or(-1, |p| p.order);
            let def = c.deferred_expr.as_ref().map_or(Value::Null, |d| dump(d));
            json!({ "const": [
                datum_dump(&c.value), ft_out(&c.ret_type), pm, def, e.coercibility().0, e.repertoire().0
            ] })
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

enum Outcome {
    Unparsed,
    Blocked(String),
    Value(Value),
}

fn warns(h: &StaticWarnHandler) -> Value {
    Value::Array(
        h.copy_warnings(Vec::new())
            .iter()
            .map(|w| gs(&w.err.error()))
            .collect(),
    )
}

fn run(rec: &Value) -> Outcome {
    let args = rec["args"].as_array().unwrap();
    let mut ti = TableInfo::default();
    ti.unmarshal_json(args[0].as_str().unwrap().as_bytes())
        .unwrap();
    let expr_sql = args[1].as_str().unwrap();
    let params: Vec<Datum> = args[2].as_array().unwrap().iter().map(datum_in).collect();
    let o = &args[3];
    collate::set_new_collation_enabled_for_test(o["nc"].as_bool().unwrap());

    let sql = format!("select {expr_sql} from {}", ti.name.o);
    let Ok(out) = parse(&sql, &ParseOptions::default()) else {
        return Outcome::Unparsed;
    };
    let Some(Stmt::Select(sel)) = out.stmts.into_iter().next() else {
        return Outcome::Unparsed;
    };
    let Some(field) = sel.fields.fields.first().and_then(|f| f.expr.as_ref()) else {
        return Outcome::Unparsed;
    };

    let mut lm: LevelMap = Default::default();
    for (i, l) in o["levels"].as_array().unwrap().iter().enumerate() {
        lm[i] = Level(l.as_u64().unwrap() as _);
    }
    // StatementContext.SetTypeFlags / SetErrLevels (newErrCtx): the truncate group's level
    // follows the type flags.
    let flags = Flags(o["flags"].as_u64().unwrap() as u16);
    lm[errctx::ErrGroupTruncate.0 as usize] = if flags.ignore_truncate_err() {
        errctx::LevelIgnore
    } else if flags.truncate_as_warning() {
        errctx::LevelWarn
    } else {
        errctx::LevelError
    };
    let wh = Arc::new(new_static_warn_handler(0));
    let uv = tidb_sessionctx::variable::uservars::new_user_vars();
    let ev = es::new_eval_context(vec![
        es::with_type_flags(Flags(o["flags"].as_u64().unwrap() as u16)),
        es::with_err_level_map(lm),
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_sql_mode(SQLMode(o["mode"].as_i64().unwrap())),
        es::with_location(Some(utc())),
        // Fixed statement time matching tracker `govec/domains/rewrite.go:176` so `UNIX_TIMESTAMP()`
        // and `NOW()`-family constant folding are deterministic.
        es::with_current_time(Arc::new(|| {
            Ok(tidb_base::gostd::time::unix(1_700_000_000, 0).in_loc(&utc()))
        })),
        es::with_param_list(&params),
        es::with_current_db("test".to_owned()),
        es::with_user_vars_reader(Arc::clone(&uv) as _),
        es::with_optional_property(vec![Arc::new(
            tidb_sessionctx::expropt::new_session_vars_provider(Arc::new(
                tidb_sessionctx::expropt::StaticExprSessionVars::new(uv, "utf8mb4", "utf8mb4_bin"),
            )),
        )]),
    ]);
    let tracker = Arc::new(new_plan_cache_tracker(Some(Arc::clone(&wh) as _)));
    if o["cache"].as_bool().unwrap() {
        tracker.enable_plan_cache();
    }
    let ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_plan_cache_tracker(tracker),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let ctx_ref: BuildContextRef = Arc::clone(&ctx) as _;
    let (schema, names) =
        table_info_to_schema_and_names(&ctx_ref, &CIStr::new("test"), &ti).unwrap();
    let names: Vec<Arc<_>> = names.into_iter().map(Arc::new).collect();
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.stmt_ctx().set_warn_handler(Arc::clone(&wh) as _);
    // Align PlanColumnID with Go's TableInfo2SchemaAndNames, which allocates column UniqueIDs
    // on the same SessionVars before calling rewriteAstExprWithPlanCtx.
    for _ in 0..schema.len() {
        vars.alloc_plan_column_id();
    }

    let mut pctx = PlanCtx::new(&mut vars, Arc::clone(&ctx) as _);

    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rewrite_ast_expr_with_full_plan_ctx(&mut pctx, field, Some(&schema), &names, false)
    }));
    match res {
        Err(_) => Outcome::Value(json!({"panic": true})),
        Ok(Err(e)) => {
            if let Some(b) = blocked_by(&e) {
                return Outcome::Blocked(b.to_string());
            }
            Outcome::Value(json!({"err": gs(&e.error()), "w": warns(&wh)}))
        }
        Ok(Ok((e, vis))) => {
            let ectx = ctx_ref.get_eval_ctx();
            let s = e.string_with_ctx(&*ectx, tidb_base::errors::RedactLogDisable);
            let vi: Vec<Value> = vis
                .iter()
                .map(|v| {
                    json!([
                        v.privilege,
                        v.db,
                        v.table,
                        v.column,
                        gs(&v.err.as_ref().map(|e| e.error()).unwrap_or_default())
                    ])
                })
                .collect();
            Outcome::Value(json!({"e": dump(&e), "s": gs(&s), "vi": vi, "w": warns(&wh)}))
        }
    }
}

#[test]
fn govec_rewrite() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/rewrite.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "rewrite");
    let (mut matched, mut skipped, mut aliasing) = (0, 0, 0);
    let (mut unparsed, mut fails) = (Vec::new(), Vec::new());
    let mut blocked: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut n = 0;
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let out = &rec["out"];
        if out.get("pre").is_some() {
            skipped += 1;
            continue;
        }
        let e = rec["args"][1].as_str().unwrap().to_owned();
        match run(&rec) {
            Outcome::Unparsed => unparsed.push(e),
            Outcome::Blocked(b) => blocked.entry(b).or_default().push(e),
            Outcome::Value(got) if got == *out => matched += 1,
            Outcome::Value(got)
                if without_known_aliasing(&e, &got, out).is_some_and(|(g, w)| g == w) =>
            {
                aliasing += 1
            }
            Outcome::Value(got) => {
                let mut paths = Vec::new();
                diff_paths(out, &got, String::new(), &mut paths);
                if let Ok(dump) = std::env::var("GOVEC_REWRITE_DUMP") {
                    use std::io::Write;
                    let mut f = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(dump)
                        .unwrap();
                    writeln!(
                        f,
                        "{}",
                        json!({"e": e, "o": rec["args"][3], "want": out, "got": got})
                    )
                    .unwrap();
                }
                fails.push(format!(
                    "{e} {} (differs at {paths:?})\n    want {out}\n    got  {got}",
                    rec["args"][3]
                ))
            }
        }
    }
    collate::set_new_collation_enabled_for_test(true);
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
    eprintln!(
        "rewrite: {matched} matched, {aliasing} known aliasing differences, {skipped} skipped (Go parse), blocked {:?}, {} not parsed, {} differ",
        blocked
            .iter()
            .map(|(k, v)| (k.clone(), v.len()))
            .collect::<Vec<_>>(),
        unparsed.len(),
        fails.len()
    );
    assert!(
        fails.is_empty(),
        "{} records differ:\n{}",
        fails.len(),
        fails
            .iter()
            .take(25)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(
        unparsed.is_empty(),
        "Go parses, Rust does not: {unparsed:?}"
    );
    let counts: Vec<(&str, usize)> = blocked.iter().map(|(b, v)| (b.as_str(), v.len())).collect();
    assert_eq!(counts, EXPECTED_BLOCKED, "blocked records: {blocked:#?}");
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
