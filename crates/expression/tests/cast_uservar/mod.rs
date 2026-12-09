//! Replay of `uvset` and `uvget` ops in govec `cast` (tidb-rs-tracker `govec/domains/cast_zuservar.go`,
//! PREPARE1: D08.9 49 user-variable functions + D00.1 4 `expropt/sessionvars.go` functions).

use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::{Value, json};
use tidb_base::contextutil::WarnHandler;
use tidb_base::mysql::TypeUnspecified;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_expression::ast_funcs as ast_func;
use tidb_expression::builtin_other::build_get_var_function;
use tidb_expression::scalar_function::{new_function, new_function_base, new_function_try_fold};
use tidb_expression::{Column, Constant, Expr, ExprRef};
use tidb_parser::types::FieldType;
use tidb_sessionctx::exprctx::{BuildContext, EvalContextRef, MysqlRngRef, UserVarsReader as _};
use tidb_sessionctx::expropt::{StaticExprSessionVars, new_session_vars_provider};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::uservars::{UserVars, new_user_vars};
use tidb_types::datum::new_collation_string_datum;

use super::{
    ctx_of_with, datum_in, datum_out, dump, ex_err, ex_try, ft_in, gs, row_val, vec_val, warns,
};

const PROBE_KEYS: &[&str] = &[
    "a", "b", "d", "dt", "dur", "e", "i", "myvar", "r", "s", "t", "t2", "ts", "tz", "u", "var1",
    "var2", "x",
];

struct ReadonlyBuildCtx {
    inner: Arc<es::ExprContext>,
    ro: bool,
}

impl BuildContext for ReadonlyBuildCtx {
    fn get_eval_ctx(&self) -> EvalContextRef {
        self.inner.get_eval_ctx()
    }
    fn get_charset_info(&self) -> (String, String) {
        self.inner.get_charset_info()
    }
    fn get_default_collation_for_utf8mb4(&self) -> String {
        self.inner.get_default_collation_for_utf8mb4()
    }
    fn get_block_encryption_mode(&self) -> String {
        self.inner.get_block_encryption_mode()
    }
    fn get_sysdate_is_now(&self) -> bool {
        self.inner.get_sysdate_is_now()
    }
    fn get_noop_funcs_mode(&self) -> i64 {
        self.inner.get_noop_funcs_mode()
    }
    fn rng(&self) -> MysqlRngRef {
        self.inner.rng()
    }
    fn is_use_cache(&self) -> bool {
        self.inner.is_use_cache()
    }
    fn set_skip_plan_cache(&self, reason: &str) {
        self.inner.set_skip_plan_cache(reason)
    }
    fn alloc_plan_column_id(&self) -> i64 {
        self.inner.alloc_plan_column_id()
    }
    fn is_in_null_reject_check(&self) -> bool {
        self.inner.is_in_null_reject_check()
    }
    fn is_constant_propagate_check(&self) -> bool {
        self.inner.is_constant_propagate_check()
    }
    fn connection_id(&self) -> u64 {
        self.inner.connection_id()
    }
    fn is_readonly_user_var(&self, _name: &str) -> bool {
        self.ro
    }
}

fn new_uv_ctx(
    ctx_raw: &Value,
    seed_raw: &Value,
) -> (
    Arc<UserVars>,
    Arc<es::ExprContext>,
    Arc<es::EvalContext>,
    Vec<String>,
) {
    let uv = new_user_vars();
    let mut keys: BTreeSet<String> = PROBE_KEYS.iter().map(|s| (*s).to_owned()).collect();
    for entry in seed_raw.as_array().unwrap() {
        let a = entry.as_array().unwrap();
        let name = tidb_base::gostd::to_lower(a[0].as_str().unwrap());
        keys.insert(name.clone());
        let d = datum_in(&a[1]);
        uv.set_user_var_val(&name, d);
        if a.len() > 2 && !a[2].is_null() {
            uv.set_user_var_type(&name, ft_in(&a[2]));
        }
    }
    let prov = Arc::new(new_session_vars_provider(Arc::new(
        StaticExprSessionVars::new(
            Arc::clone(&uv),
            tidb_base::mysql::DefaultCharset,
            tidb_base::mysql::DefaultCollationName,
        ),
    )));
    let (ctx, ev) = ctx_of_with(
        ctx_raw,
        vec![
            es::with_user_vars_reader(Arc::clone(&uv) as _),
            es::with_optional_property(vec![prov]),
        ],
        None,
    );
    (uv, ctx, ev, keys.into_iter().collect())
}

fn uv_snapshot(uv: &UserVars, keys: &[String]) -> Value {
    let mut out = Vec::new();
    for k in keys {
        if let Some(d) = uv.get_user_var_val(k) {
            out.push(json!([gs(k.as_bytes()), datum_out(&d)]));
        }
    }
    Value::Array(out)
}

fn uv_build_arg(raw: &Value, col_idx: usize) -> (ExprRef, Option<FieldType>) {
    let a = raw.as_array().unwrap();
    match a[0].as_str().unwrap() {
        "col" => {
            let ft = ft_in(&a[1]);
            let col = Column {
                unique_id: (col_idx + 1) as i64,
                index: col_idx as isize,
                ret_type: Arc::new(ft.clone()),
                orig_name: "c".into(),
                ..Column::default()
            };
            (Expr::Column(col).into_ref(), Some(ft))
        }
        "const" => (
            Expr::Constant(Constant::new(datum_in(&a[1]), ft_in(&a[2]))).into_ref(),
            None,
        ),
        other => panic!("uv_build_arg: {other}"),
    }
}

pub fn exec(op: &str, p: &[Value]) -> Option<Value> {
    match op {
        "uvset" => {
            let variant = p[0].as_i64().unwrap();
            let (uv_row, ctx, ev_row, keys) = new_uv_ctx(&p[3], &p[5]);

            let mut col_fts = Vec::new();
            let mut col_idx = 0usize;
            let (name_arg, nft) = uv_build_arg(&p[1], col_idx);
            if let Some(ft) = nft {
                col_fts.push(ft);
                col_idx += 1;
            }
            let (val_arg, vft) = uv_build_arg(&p[2], col_idx);
            if let Some(ft) = vft {
                col_fts.push(ft);
            }

            let row_data = p[4].as_array().unwrap();
            let mut chk = if !col_fts.is_empty() {
                let mut c = new_chunk_with_capacity(&col_fts, row_data.len());
                for r in row_data {
                    for (ci, cell) in r.as_array().unwrap().iter().enumerate() {
                        c.append_datum(ci, &datum_in(cell));
                    }
                }
                c
            } else {
                let mut c = new_chunk_with_capacity::<FieldType>(&[], row_data.len());
                c.set_num_virtual_rows(row_data.len());
                c
            };
            let _ = &mut chk;

            let mut res: Option<ExprRef> = None;
            let build = ex_try(|| {
                let args = vec![name_arg.clone(), val_arg.clone()];
                let r = match variant {
                    0 => new_function_base(
                        &*ctx,
                        ast_func::SetVar,
                        FieldType::new(TypeUnspecified),
                        args,
                    ),
                    1 => new_function(
                        &*ctx,
                        ast_func::SetVar,
                        FieldType::new(TypeUnspecified),
                        args,
                    ),
                    2 => new_function_try_fold(
                        &*ctx,
                        ast_func::SetVar,
                        FieldType::new(TypeUnspecified),
                        args,
                    ),
                    _ => panic!("uvset variant {variant}"),
                };
                match r {
                    Ok(e) => {
                        let d = dump(&e);
                        res = Some(e);
                        d
                    }
                    Err(e) => ex_err(&e),
                }
            });

            let mut m = serde_json::Map::new();
            m.insert("build".into(), build);
            m.insert("bwarns".into(), warns(&ev_row.truncate_warnings(0)));
            let Some(res) = res else {
                return Some(Value::Object(m));
            };
            if let Expr::ScalarFunction(sf) = &*res {
                m.insert(
                    "props".into(),
                    json!(sf.function.required_optional_eval_props().0),
                );
            }
            let cloned: ExprRef = Arc::new((*res).clone());
            m.insert("clone".into(), dump(&cloned));

            let mut rows = Vec::with_capacity(chk.num_rows());
            for i in 0..chk.num_rows() {
                let v = ex_try(|| row_val(&*ev_row, &res, chk.get_row(i)));
                rows.push(json!([v, warns(&ev_row.truncate_warnings(0))]));
            }
            m.insert("rows".into(), Value::Array(rows));
            m.insert("vars_row".into(), uv_snapshot(&uv_row, &keys));

            let (uv_vec, _ctx_vec, ev_vec, _) = new_uv_ctx(&p[3], &p[5]);
            m.insert("vec".into(), ex_try(|| vec_val(&ev_vec, &cloned, &chk)));
            m.insert("vars_vec".into(), uv_snapshot(&uv_vec, &keys));
            ev_vec.truncate_warnings(0);
            Some(Value::Object(m))
        }
        "uvget" => {
            let name = p[0].as_str().unwrap();
            let var_type = ft_in(&p[1]);
            let is_read_only = p[2].as_bool().unwrap();
            let num_rows = p[4].as_u64().unwrap() as usize;

            let (_uv, ctx, ev, _keys) = new_uv_ctx(&p[3], &p[5]);
            let bctx = ReadonlyBuildCtx {
                inner: ctx,
                ro: is_read_only,
            };

            let mut name_ft = FieldType::new(tidb_base::mysql::TypeVarString);
            name_ft.set_charset(tidb_base::mysql::DefaultCharset);
            name_ft.set_collate(tidb_base::mysql::DefaultCollationName);
            name_ft.set_flen(name.len() as isize);
            let name_expr = Expr::Constant(Constant::new(
                new_collation_string_datum(
                    name.as_bytes().to_vec(),
                    tidb_base::mysql::DefaultCollationName.to_owned(),
                ),
                name_ft,
            ))
            .into_ref();

            let mut res: Option<ExprRef> = None;
            let build = ex_try(|| {
                match build_get_var_function(&bctx, name_expr.clone(), var_type.clone()) {
                    Ok(e) => {
                        let d = dump(&e);
                        res = Some(e);
                        d
                    }
                    Err(e) => ex_err(&e),
                }
            });

            let mut m = serde_json::Map::new();
            m.insert("build".into(), build);
            m.insert("bwarns".into(), warns(&ev.truncate_warnings(0)));
            let Some(res) = res else {
                return Some(Value::Object(m));
            };
            let cloned: ExprRef = Arc::new((*res).clone());
            m.insert("clone".into(), dump(&cloned));

            let mut chk = new_chunk_with_capacity::<FieldType>(&[], num_rows);
            chk.set_num_virtual_rows(num_rows);
            let mut rows = Vec::with_capacity(num_rows);
            for i in 0..num_rows {
                let v = ex_try(|| row_val(&*ev, &res, chk.get_row(i)));
                rows.push(json!([v, warns(&ev.truncate_warnings(0))]));
            }
            m.insert("rows".into(), Value::Array(rows));
            m.insert("vec".into(), ex_try(|| vec_val(&ev, &cloned, &chk)));
            ev.truncate_warnings(0);
            Some(Value::Object(m))
        }
        _ => None,
    }
}
