//! The plan input / output of the govec rule domains `aggrules` and `joinreorder` (tracker
//! `govec/domains/aggrules.go` `arDump`, `govec/domains/joinreorder.go` `jrDump`): rebuilding
//! a logical plan from Go's full dump, the light dump of a plan to compare with Go's, and the
//! JSON helpers they share.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors::RedactLogDisable;
use tidb_base::kv::StoreType;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, BaseFuncDesc};
use tidb_expression::eval::{self, BuiltinFunc};
use tidb_expression::{
    Column, Constant, CorrelatedColumn, Expr, ExprRef, KeyInfo, ScalarFunction, Schema, new_schema,
};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{
    ColumnInfo, IndexColumn, IndexInfo, SchemaState, StatePublic, TableInfo,
    new_extra_handle_col_info,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_planner::hint::hint::{HintTable, LeadingItem, LeadingList, PlanHints};
use tidb_planner::logicalop::{
    DataSource, JoinType, LogicalAggregation, LogicalJoin, LogicalLimit, LogicalProjection,
    LogicalSelection, LogicalSort, LogicalTableDual, LogicalTopN,
};
use tidb_planner::util::handle_cols::{new_common_handle_cols, new_int_handle_cols};
use tidb_planner::util::{AccessPath, ByItems, HandleCols};
use tidb_planner::{LogicalKind, LogicalPlan, PlanCtx, PlanId};
use tidb_sessionctx::exprctx::EvalContext;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::MyDecimal;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::core_time::CoreTime;
use tidb_types::datum::{self as dm, Datum};
use tidb_types::enum_type::Enum;
use tidb_types::field_name::{FieldName, NameSlice};
use tidb_types::field_type_builder::new_field_type_builder;
use tidb_types::json::BinaryJSON;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, Time};
use tidb_types::vector::parse_vector_float32;

// ---------------------------------------------------------------- values

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

pub fn gs(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex(b) }),
    }
}

pub fn ungs(v: &Value) -> Vec<u8> {
    match v {
        Value::String(s) => s.as_bytes().to_vec(),
        Value::Object(m) => unhex(m["hex"].as_str().unwrap()),
        _ => panic!("not a GoString: {v}"),
    }
}

pub fn hex_opt(v: &Value) -> Option<Vec<u8>> {
    if v.is_null() {
        None
    } else {
        Some(unhex(v.as_str().unwrap()))
    }
}

pub fn dec_of(s: &str) -> MyDecimal {
    let mut d = MyDecimal::default();
    let _ = d.from_string(s.as_bytes());
    d
}

pub fn bits_f(v: &Value) -> f64 {
    f64::from_bits(v.as_u64().unwrap())
}

pub fn datum_in(v: &Value) -> Datum {
    let p = v.as_array().unwrap();
    let k = p[0].as_u64().unwrap() as u8;
    let u = |i: usize| p[i].as_u64().unwrap();
    let i = |i: usize| p[i].as_i64().unwrap();
    let st = |i: usize| p[i].as_str().unwrap().to_owned();
    let mut d = Datum::default();
    match k {
        dm::KindNull => d.set_null(),
        dm::KindMinNotNull => d.set_min_not_null(),
        dm::KindMaxValue => d = dm::max_value_datum(),
        dm::KindInt64 => d.set_int64(i(1)),
        dm::KindUint64 => d.set_uint64(u(1)),
        dm::KindFloat32 => d.set_float32(bits_f(&p[1]) as f32),
        dm::KindFloat64 => d.set_float64(bits_f(&p[1])),
        dm::KindString => d.set_string(ungs(&p[1]), st(2)),
        dm::KindBytes => d.set_bytes(hex_opt(&p[1])),
        dm::KindBinaryLiteral => {
            d.set_binary_literal(BinaryLiteral(hex_opt(&p[1]).unwrap_or_default()))
        }
        dm::KindMysqlBit => d.set_mysql_bit(BinaryLiteral(hex_opt(&p[1]).unwrap_or_default())),
        dm::KindMysqlDecimal => {
            let mut dec = dec_of(p[1].as_str().unwrap());
            if let Some(st) = p.get(2) {
                dec.unmarshal_json(st.as_str().unwrap().as_bytes()).unwrap();
            }
            d.set_mysql_decimal(dec)
        }
        dm::KindMysqlDuration => d.set_mysql_duration(Duration {
            duration: i(1),
            fsp: i(2) as isize,
        }),
        dm::KindMysqlEnum => d.set_mysql_enum(
            Enum {
                value: u(1),
                name: ungs(&p[2]),
            },
            st(3),
        ),
        dm::KindMysqlSet => d.set_mysql_set(
            Set {
                value: u(1),
                name: ungs(&p[2]),
            },
            st(3),
        ),
        dm::KindMysqlTime => d.set_mysql_time(Time::from_raw(CoreTime(u(1)))),
        dm::KindRaw => d.set_raw(hex_opt(&p[1])),
        dm::KindMysqlJSON => d.set_mysql_json(BinaryJSON::owned(
            u(1) as u8,
            hex_opt(&p[2]).unwrap_or_default(),
        )),
        dm::KindVectorFloat32 => {
            d.set_vector_float32(parse_vector_float32(p[1].as_str().unwrap().as_bytes()).unwrap())
        }
        _ => panic!("datum_in: kind {k}"),
    }
    d
}

pub fn ft_in(v: &Value) -> FieldType {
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

// ---------------------------------------------------------------- expressions

pub fn sig_unsupported(f: &BuiltinFunc, _: &dyn EvalContext) -> Error {
    let block = match f.sig.name {
        "builtinTidbShardSig" => "D08.9",
        _ => "D08.x",
    };
    blocked(block, f.sig.name)
}

pub fn sig_of(name: &str, pb_code: i32) -> &'static eval::SigDesc {
    static SIGS: OnceLock<Mutex<HashMap<(String, i32), &'static eval::SigDesc>>> = OnceLock::new();
    let mut m = SIGS.get_or_init(Default::default).lock().unwrap();
    m.entry((name.to_owned(), pb_code)).or_insert_with(|| {
        Box::leak(Box::new(eval::SigDesc {
            name: Box::leak(name.to_owned().into_boxed_str()),
            pb_code,
            vectorized: false,
            drivers: eval::SigDrivers::Unsupported {
                err: sig_unsupported,
            },
            args_fallback: eval::ArgsFallback::None,
        }))
    })
}

pub fn col_of(a: &[Value]) -> Column {
    Column {
        id: a[0].as_i64().unwrap(),
        unique_id: a[1].as_i64().unwrap(),
        index: a[2].as_i64().unwrap() as isize,
        ret_type: Arc::new(ft_in(&a[3])),
        orig_name: String::from_utf8(ungs(&a[4])).unwrap(),
        is_hidden: a[5].as_bool().unwrap(),
        virtual_expr: a.get(6).filter(|x| !x.is_null()).map(tree),
        ..Column::default()
    }
}

pub fn tree(v: &Value) -> ExprRef {
    let o = v.as_object().unwrap();
    if let Some(a) = o.get("col") {
        let mut c = col_of(a.as_array().unwrap());
        // Column.InOperand (a `[not] in (subq)` condition), written by the logicalrules join
        // records only.
        c.in_operand = o.get("in_operand").is_some_and(|b| b.as_bool().unwrap());
        return Expr::Column(c).into_ref();
    }
    if let Some(a) = o.get("corr") {
        let a = a.as_array().unwrap();
        return Expr::CorrelatedColumn(CorrelatedColumn::new(Column {
            id: a[0].as_i64().unwrap(),
            unique_id: a[1].as_i64().unwrap(),
            ret_type: Arc::new(ft_in(&a[2])),
            orig_name: String::from_utf8(ungs(&a[3])).unwrap(),
            ..Column::default()
        }))
        .into_ref();
    }
    if let Some(a) = o.get("const") {
        let a = a.as_array().unwrap();
        return Expr::Constant(Constant::new(datum_in(&a[0]), ft_in(&a[1]))).into_ref();
    }
    let a = o["f"].as_array().unwrap();
    let args: Vec<ExprRef> = a[4].as_array().unwrap().iter().map(tree).collect();
    let ret = ft_in(&a[3]);
    let f = BuiltinFunc::new(
        sig_of(a[2].as_str().unwrap(), a[7].as_i64().unwrap() as i32),
        args,
        ret.clone(),
        a[5].as_str().unwrap(),
        a[6].as_str().unwrap(),
    );
    let mut sf = ScalarFunction::new(a[1].as_str().unwrap(), ret, f);
    sf.set_coercibility(tidb_expression::collation::Coercibility(
        a[8].as_i64().unwrap() as i32,
    ));
    sf.function
        .collation_info
        .set_repertoire(tidb_expression::collation::Repertoire(
            a[9].as_i64().unwrap() as i32,
        ));
    sf.func_name = CIStr::new(a[1].as_str().unwrap());
    Expr::ScalarFunction(sf).into_ref()
}

pub fn trees(v: &Value) -> Vec<ExprRef> {
    v.as_array().unwrap().iter().map(tree).collect()
}

// ---------------------------------------------------------------- session

pub struct Acc;

impl GlobalVarAccessor for Acc {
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

pub struct MockClient;

impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient.send")
    }

    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

// ---------------------------------------------------------------- plan input

pub fn by_items(v: &Value) -> Vec<ByItems> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|b| ByItems {
            expr: tree(&b[0]),
            desc: b[1].as_bool().unwrap(),
        })
        .collect()
}

pub fn keys_in(v: &Value, cols: &[Arc<Column>]) -> Vec<KeyInfo> {
    let by_uid: HashMap<i64, &Arc<Column>> = cols.iter().map(|c| (c.unique_id, c)).collect();
    v.as_array()
        .unwrap()
        .iter()
        .map(|k| {
            k.as_array()
                .unwrap()
                .iter()
                .map(|uid| Arc::clone(by_uid[&uid.as_i64().unwrap()]))
                .collect()
        })
        .collect()
}

pub fn schema_of(v: &Value, keys: &Value, unique_keys: &Value) -> Schema {
    let cols: Vec<Arc<Column>> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|c| Arc::new(col_of(c["col"].as_array().unwrap())))
        .collect();
    let mut s = new_schema(cols);
    let ks = keys_in(keys, &s.columns);
    let uks = keys_in(unique_keys, &s.columns);
    s.set_keys(ks);
    s.set_unique_keys(uks);
    s
}

pub fn handle_of(v: &Value, tbl: &Arc<TableInfo>, tbl_cols: &[Arc<Column>]) -> Option<HandleCols> {
    if v.is_null() {
        return None;
    }
    if let Some(c) = v.get("int") {
        return Some(new_int_handle_cols(Arc::new(col_of(
            c["col"].as_array().unwrap(),
        ))));
    }
    if v.get("common").is_some() {
        let primary_idx = tbl
            .indices
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|i| i.primary)
            .expect("common handle requires primary index");
        return Some(HandleCols::Common(new_common_handle_cols(
            Arc::clone(tbl),
            Arc::clone(primary_idx),
            tbl_cols,
        )));
    }
    panic!("unknown handle: {v}");
}

pub fn table_of(v: &Value) -> Arc<TableInfo> {
    let cols = v["cols"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            Arc::new(ColumnInfo {
                id: c[0].as_i64().unwrap(),
                name: CIStr::new(c[1].as_str().unwrap()),
                offset: c[2].as_i64().unwrap() as isize,
                field_type: ft_in(&c[3]),
                state: StatePublic,
                ..ColumnInfo::default()
            })
        })
        .collect();
    let indices: Vec<Arc<IndexInfo>> = v["indices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|idx| {
            let icols: Vec<IndexColumn> = idx["cols"]
                .as_array()
                .unwrap()
                .iter()
                .map(|ic| IndexColumn {
                    name: CIStr::new(ic[0].as_str().unwrap()),
                    offset: ic[1].as_i64().unwrap() as isize,
                    length: ic[2].as_i64().unwrap() as isize,
                    use_changing_type: false,
                })
                .collect();
            Arc::new(IndexInfo {
                id: idx["id"].as_i64().unwrap(),
                name: CIStr::new(idx["name"].as_str().unwrap()),
                columns: Some(icols),
                unique: idx["unique"].as_bool().unwrap(),
                primary: idx["primary"].as_bool().unwrap(),
                state: SchemaState(idx["state"].as_i64().unwrap() as u8),
                mv_index: idx["mv"].as_bool().unwrap(),
                invisible: idx["invisible"].as_bool().unwrap(),
                condition_expr_string: idx["cond"].as_str().unwrap().to_owned(),
                ..IndexInfo::default()
            })
        })
        .collect();
    Arc::new(TableInfo {
        id: v["id"].as_i64().unwrap(),
        name: CIStr::new(v["name"].as_str().unwrap()),
        pk_is_handle: v["pk_handle"].as_bool().unwrap(),
        is_common_handle: v["common_handle"].as_bool().unwrap(),
        columns: Some(cols),
        indices: Some(indices),
        state: StatePublic,
        ..TableInfo::default()
    })
}

pub fn agg_mode_of(m: i64) -> AggFunctionMode {
    match m {
        0 => AggFunctionMode::CompleteMode,
        1 => AggFunctionMode::FinalMode,
        2 => AggFunctionMode::Partial1Mode,
        3 => AggFunctionMode::Partial2Mode,
        4 => AggFunctionMode::DedupMode,
        _ => panic!("unknown agg mode {m}"),
    }
}

/// Rebuilds a plan from its full dump (`arDump` of the aggrules domain, `jrDump` of the
/// joinreorder domain).
pub fn build(ctx: &mut PlanCtx<'_>, v: &Value) -> PlanId {
    build_with(ctx, v, &mut HashMap::new())
}

/// `hints`: the `PlanHints` rebuilt so far, by the dump's reference number (the joins that
/// share a hint structure in Go share it here).
fn build_with(
    ctx: &mut PlanCtx<'_>,
    v: &Value,
    hints: &mut HashMap<i64, Arc<PlanHints>>,
) -> PlanId {
    let mut children: Vec<PlanId> = Vec::new();
    for c in v["children"].as_array().unwrap() {
        children.push(build_with(ctx, c, hints));
    }
    let qb = v["qb"].as_i64().unwrap() as isize;
    let id = v["id"].as_i64().unwrap() as i32;
    let max_one_row = v["max_one_row"].as_bool().unwrap();
    let mut node: Box<dyn LogicalPlan> = match v["tp"].as_str().unwrap() {
        "DataSource" => {
            let tbl = table_of(&v["tbl"]);
            let cols: Vec<Arc<ColumnInfo>> = v["cols"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| {
                    let cid = c.as_i64().unwrap();
                    tbl.columns
                        .as_ref()
                        .unwrap()
                        .iter()
                        .find(|ci| ci.id == cid)
                        .cloned()
                        .unwrap_or_else(|| Arc::new(new_extra_handle_col_info()))
                })
                .collect();
            let db = CIStr::new(v["tbl"]["db"].as_str().unwrap());
            let schema = schema_of(&v["schema"], &v["keys"], &v["unique_keys"]);
            let mut ds = DataSource::init(ctx, Arc::clone(&tbl), db, cols, schema, qb);
            for c in v["tbl_cols"].as_array().unwrap() {
                ds.append_table_col(Arc::new(col_of(c["col"].as_array().unwrap())));
            }
            let by_uid: HashMap<i64, Arc<Column>> = ds
                .tbl_cols
                .iter()
                .chain(ds.schema(&ctx.arena).columns.iter())
                .map(|c| (c.unique_id, Arc::clone(c)))
                .collect();
            ds.handle_cols = handle_of(&v["handle"], &tbl, &ds.tbl_cols);
            ds.un_mutable_handle_cols = handle_of(&v["unmut"], &tbl, &ds.tbl_cols);
            ds.pushed_down_conds = trees(&v["pushed"]);
            ds.all_conds = trees(&v["all"]);
            ds.common_handle_cols = v["common_cols"]
                .as_array()
                .unwrap()
                .iter()
                .map(|uid| Arc::clone(&by_uid[&uid.as_i64().unwrap()]))
                .collect();
            ds.common_handle_lens = v["common_lens"]
                .as_array()
                .unwrap()
                .iter()
                .map(|l| l.as_i64().unwrap() as isize)
                .collect();
            let mut all_paths = Vec::new();
            for pv in v["all_paths"].as_array().unwrap() {
                let idx_name = pv["index"].as_str().unwrap();
                let index = if idx_name.is_empty() {
                    None
                } else {
                    tbl.indices
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .find(|i| i.name.o == idx_name)
                        .cloned()
                };
                let full_idx_cols: Vec<Option<Arc<Column>>> = pv["full_cols"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|uid| {
                        if uid.is_null() {
                            None
                        } else {
                            Some(Arc::clone(&by_uid[&uid.as_i64().unwrap()]))
                        }
                    })
                    .collect();
                let full_idx_col_lens: Vec<isize> = pv["full_lens"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|l| l.as_i64().unwrap() as isize)
                    .collect();
                all_paths.push(AccessPath {
                    index,
                    full_idx_cols,
                    full_idx_col_lens,
                    is_int_handle_path: pv["int_handle"].as_bool().unwrap(),
                    is_common_handle_path: pv["common_handle"].as_bool().unwrap(),
                    store_type: StoreType(pv["store"].as_i64().unwrap() as u8),
                    ..AccessPath::default()
                });
            }
            ds.possible_access_paths = all_paths.clone();
            ds.all_possible_access_paths = all_paths;
            Box::new(ds)
        }
        "Selection" => Box::new(LogicalSelection::init(trees(&v["conds"]), ctx, qb)),
        "Projection" => {
            let mut p = LogicalProjection::init(trees(&v["exprs"]), ctx, qb);
            p.calculate_no_delay = v["nodelay"].as_bool().unwrap();
            p.sp.set_schema(Some(schema_of(&v["schema"], &v["keys"], &v["unique_keys"])));
            Box::new(p)
        }
        "Limit" => {
            let mut l = LogicalLimit::init(
                v["offset"].as_u64().unwrap(),
                v["count"].as_u64().unwrap(),
                ctx,
                qb,
            );
            l.sp.set_schema(Some(schema_of(&v["schema"], &v["keys"], &v["unique_keys"])));
            Box::new(l)
        }
        "Sort" => Box::new(LogicalSort::init(by_items(&v["by"]), ctx, qb)),
        "TopN" => Box::new(LogicalTopN::init(
            by_items(&v["by"]),
            v["offset"].as_u64().unwrap(),
            v["count"].as_u64().unwrap(),
            ctx,
            qb,
        )),
        "TableDual" => {
            let mut d = LogicalTableDual::init(ctx, qb);
            d.row_count = v["rows"].as_i64().unwrap() as isize;
            d.sp.set_schema(Some(schema_of(&v["schema"], &v["keys"], &v["unique_keys"])));
            Box::new(d)
        }
        "Aggregation" => {
            let aggs: Vec<AggFuncDesc> = v["aggs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| {
                    let a = a.as_array().unwrap();
                    let base = BaseFuncDesc::from_parts(
                        a[0].as_str().unwrap().to_owned(),
                        trees(&a[1]),
                        Some(Arc::new(ft_in(&a[5]))),
                    );
                    let mut desc = AggFuncDesc::from_base(base, a[2].as_bool().unwrap());
                    desc.mode = agg_mode_of(a[3].as_i64().unwrap());
                    desc.order_by_items = by_items(&a[4]);
                    desc
                })
                .collect();
            let mut agg = LogicalAggregation::init(aggs, trees(&v["gby"]), ctx, qb);
            agg.prefer_agg_type = v["prefer_agg_type"].as_u64().unwrap();
            agg.prefer_agg_to_cop = v["prefer_agg_to_cop"].as_bool().unwrap();
            agg.sp
                .set_schema(Some(schema_of(&v["schema"], &v["keys"], &v["unique_keys"])));
            Box::new(agg)
        }
        "Join" => {
            let mut j = LogicalJoin::init(ctx, qb);
            j.join_type = join_type_of(v["join_type"].as_i64().unwrap());
            j.reordered = v["reordered"].as_bool().unwrap();
            j.cartesian_join = v["cartesian"].as_bool().unwrap();
            j.straight_join = v["straight"].as_bool().unwrap();
            let prefer = v["prefer"].as_array().unwrap();
            j.prefer_join_type = prefer[0].as_u64().unwrap();
            j.prefer_join_order = prefer[1].as_bool().unwrap();
            j.left_prefer_join_type = prefer[2].as_u64().unwrap();
            j.right_prefer_join_type = prefer[3].as_u64().unwrap();
            j.equal_conditions = trees(&v["eq"]);
            j.na_eq_conditions = trees(&v["na_eq"]);
            j.left_conditions = trees(&v["left_conds"]);
            j.right_conditions = trees(&v["right_conds"]);
            j.other_conditions = trees(&v["other_conds"]);
            j.hint_info = hint_in(&v["hint"], hints);
            if let Some(dv) = v["default_values"].as_array() {
                j.default_values = dv.iter().map(datum_in).collect();
            }
            j.sp.set_schema(Some(schema_of(&v["schema"], &v["keys"], &v["unique_keys"])));
            Box::new(j)
        }
        tp => panic!("operator {tp}"),
    };
    node.base_mut().plan.set_id(id);
    node.base_mut().set_max_one_row(max_one_row);
    node.set_children(children);
    if let (Some(names), Some(sp)) = (v.get("names"), node.schema_producer_mut()) {
        sp.set_output_names(names_in(names));
    }
    ctx.arena.alloc(node)
}

fn join_type_of(t: i64) -> JoinType {
    match t {
        0 => JoinType::InnerJoin,
        1 => JoinType::LeftOuterJoin,
        2 => JoinType::RightOuterJoin,
        3 => JoinType::SemiJoin,
        4 => JoinType::AntiSemiJoin,
        5 => JoinType::LeftOuterSemiJoin,
        6 => JoinType::AntiLeftOuterSemiJoin,
        _ => panic!("join type {t}"),
    }
}

fn names_in(v: &Value) -> NameSlice {
    v.as_array()
        .unwrap()
        .iter()
        .map(|n| {
            let s = |i: usize| CIStr::new(n[i].as_str().unwrap());
            Arc::new(FieldName {
                db_name: s(0),
                orig_tbl_name: s(1),
                tbl_name: s(2),
                orig_col_name: s(3),
                col_name: s(4),
                hidden: n[5].as_bool().unwrap(),
                not_explicit_usable: n[6].as_bool().unwrap(),
                redundant: n[7].as_bool().unwrap(),
                ..FieldName::default()
            })
        })
        .collect()
}

fn leading_in(v: &Value) -> LeadingList {
    LeadingList {
        items: v
            .as_array()
            .unwrap()
            .iter()
            .map(|it| match it.get("list") {
                Some(l) => LeadingItem::List(leading_in(l)),
                None => LeadingItem::Table(HintTable {
                    db_name: CIStr::new(it["db"].as_str().unwrap()),
                    table_name: CIStr::new(it["tbl"].as_str().unwrap()),
                    qb_name: CIStr::new(it["qb"].as_str().unwrap()),
                    partition_list: it["parts"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| CIStr::new(p.as_str().unwrap()))
                        .collect(),
                }),
            })
            .collect(),
    }
}

/// A join's hint structure: only the LEADING list is read by the rules replayed here (the
/// join method preferences are the join's own fields).
fn hint_in(v: &Value, hints: &mut HashMap<i64, Arc<PlanHints>>) -> Option<Arc<PlanHints>> {
    if v.is_null() {
        return None;
    }
    let r = v["ref"].as_i64().unwrap();
    let h = hints.entry(r).or_insert_with(|| {
        Arc::new(PlanHints {
            leading_list: if v["leading"].is_null() {
                None
            } else {
                Some(Box::new(leading_in(&v["leading"])))
            },
            ..PlanHints::default()
        })
    });
    Some(Arc::clone(h))
}

// ---------------------------------------------------------------- plan output (light form)

pub fn ft_out(ft: &FieldType) -> Value {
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

pub fn light(ctx: &PlanCtx<'_>, e: &Expr) -> Value {
    match e {
        Expr::Column(c) => json!([
            "c",
            c.unique_id,
            c.id,
            c.index,
            ft_out(&c.ret_type),
            gs(c.orig_name.as_bytes())
        ]),
        Expr::CorrelatedColumn(c) => json!(["r", c.column.unique_id, ft_out(&c.column.ret_type)]),
        Expr::ScalarSubQuery(s) => {
            json!(["sq", s.scalar_subquery_col_id, ft_out(&s.constant.ret_type)])
        }
        Expr::Constant(k) => {
            let ectx = ctx.eval_ctx();
            json!([
                "k",
                gs(&k.string_with_ctx(&*ectx, RedactLogDisable)),
                ft_out(&k.ret_type)
            ])
        }
        Expr::ScalarFunction(f) => {
            let args: Vec<Value> = f.get_args().iter().map(|a| light(ctx, a)).collect();
            json!([
                "f",
                f.func_name.l,
                f.function.sig.name,
                ft_out(f.ret_type()),
                args
            ])
        }
    }
}

pub fn lights(ctx: &PlanCtx<'_>, es: &[ExprRef]) -> Value {
    Value::Array(es.iter().map(|e| light(ctx, e)).collect())
}

pub fn col_lights(ctx: &PlanCtx<'_>, cs: &[Arc<Column>]) -> Value {
    Value::Array(
        cs.iter()
            .map(|c| light(ctx, &Expr::Column(Column::clone(c))))
            .collect(),
    )
}

pub fn by_out(ctx: &PlanCtx<'_>, by: &[ByItems]) -> Value {
    Value::Array(
        by.iter()
            .map(|b| json!([light(ctx, &b.expr), b.desc]))
            .collect(),
    )
}

pub fn handle_out(ctx: &PlanCtx<'_>, h: &Option<HandleCols>) -> Value {
    match h {
        None => Value::Null,
        Some(h) if h.is_int() => {
            json!({"int": light(ctx, &Expr::Column(Column::clone(h.get_col(0).unwrap())))})
        }
        Some(h) => {
            let cols: Vec<Value> = (0..h.num_cols())
                .map(|i| light(ctx, &Expr::Column(Column::clone(h.get_col(i).unwrap()))))
                .collect();
            json!({ "common": cols })
        }
    }
}

pub fn keys_out(keys: &[KeyInfo]) -> Value {
    Value::Array(
        keys.iter()
            .map(|k| Value::Array(k.iter().map(|c| json!(c.unique_id)).collect()))
            .collect(),
    )
}

/// The light dump of a plan (`arDump(.., false)` of the aggrules domain).
pub fn dump(ctx: &PlanCtx<'_>, p: PlanId) -> Value {
    dump_with(ctx, p, &mut DumpState::default())
}

/// The light dump of the joinreorder domain (`jrDump(.., false)`): also the row count of
/// every operator ("rows": float64 bits, null when its statistics are not derived).
pub fn dump_rows(ctx: &PlanCtx<'_>, p: PlanId) -> Value {
    dump_with(
        ctx,
        p,
        &mut DumpState {
            rows: true,
            hints: Vec::new(),
        },
    )
}

#[derive(Default)]
struct DumpState {
    rows: bool,
    /// The hint structures met so far: a hint's reference number is its index.
    hints: Vec<*const PlanHints>,
}

fn leading_out(l: &LeadingList) -> Value {
    Value::Array(
        l.items
            .iter()
            .map(|it| match it {
                LeadingItem::List(l) => json!({ "list": leading_out(l) }),
                LeadingItem::Table(t) => json!({
                    "db": t.db_name.o,
                    "tbl": t.table_name.o,
                    "qb": t.qb_name.o,
                    "parts": t.partition_list.iter().map(|p| p.o.clone()).collect::<Vec<_>>(),
                }),
            })
            .collect(),
    )
}

fn hint_out(h: &Option<Arc<PlanHints>>, st: &mut DumpState) -> Value {
    let Some(h) = h else {
        return Value::Null;
    };
    let ptr = Arc::as_ptr(h);
    let r = match st.hints.iter().position(|&p| p == ptr) {
        Some(r) => r,
        None => {
            st.hints.push(ptr);
            st.hints.len() - 1
        }
    };
    json!({
        "ref": r,
        "leading": h.leading_list.as_deref().map(leading_out).unwrap_or(Value::Null),
    })
}

/// A datum in the Go domains' `d2DatumInOf` format (the kinds of join default values).
fn datum_out(d: &Datum) -> Value {
    match d.kind() {
        dm::KindNull => json!([d.kind()]),
        dm::KindInt64 => json!([d.kind(), d.get_int64()]),
        dm::KindUint64 => json!([d.kind(), d.get_uint64()]),
        dm::KindFloat64 => json!([d.kind(), d.get_float64().to_bits()]),
        dm::KindString => json!([d.kind(), gs(d.get_string()), d.collation()]),
        dm::KindMysqlDecimal => json!([d.kind(), d.get_mysql_decimal().string()]),
        k => panic!("datum_out: kind {k}"),
    }
}

fn dump_with(ctx: &PlanCtx<'_>, p: PlanId, st: &mut DumpState) -> Value {
    let node = ctx.arena.get(p);
    let schema = node.schema(&ctx.arena);
    let mut o = serde_json::Map::new();
    o.insert("tp".into(), json!(node.tp()));
    o.insert("id".into(), json!(node.id()));
    o.insert("schema".into(), col_lights(ctx, &schema.columns));
    o.insert("keys".into(), keys_out(&schema.keys));
    o.insert("unique_keys".into(), keys_out(&schema.unique_keys));
    o.insert("max_one_row".into(), json!(node.max_one_row()));
    match node.kind() {
        LogicalKind::DataSource => {
            let x = node.as_any().downcast_ref::<DataSource>().unwrap();
            o.insert(
                "cols".into(),
                Value::Array(x.columns.iter().map(|c| json!(c.id)).collect()),
            );
            o.insert("handle".into(), handle_out(ctx, &x.handle_cols));
            o.insert("unmut".into(), handle_out(ctx, &x.un_mutable_handle_cols));
            o.insert("pushed".into(), lights(ctx, &x.pushed_down_conds));
            o.insert("all".into(), lights(ctx, &x.all_conds));
            o.insert(
                "all_paths_len".into(),
                json!(x.all_possible_access_paths.len()),
            );
            o.insert("paths_len".into(), json!(x.possible_access_paths.len()));
        }
        LogicalKind::Selection => {
            let x = node.as_any().downcast_ref::<LogicalSelection>().unwrap();
            o.insert("conds".into(), lights(ctx, &x.conditions));
        }
        LogicalKind::Projection => {
            let x = node.as_any().downcast_ref::<LogicalProjection>().unwrap();
            o.insert("exprs".into(), lights(ctx, &x.exprs));
            o.insert("nodelay".into(), json!(x.calculate_no_delay));
        }
        LogicalKind::Limit => {
            let x = node.as_any().downcast_ref::<LogicalLimit>().unwrap();
            o.insert("offset".into(), json!(x.offset));
            o.insert("count".into(), json!(x.count));
        }
        LogicalKind::Sort => {
            let x = node.as_any().downcast_ref::<LogicalSort>().unwrap();
            o.insert("by".into(), by_out(ctx, &x.by_items));
        }
        LogicalKind::TopN => {
            let x = node.as_any().downcast_ref::<LogicalTopN>().unwrap();
            o.insert("by".into(), by_out(ctx, &x.by_items));
            o.insert("offset".into(), json!(x.offset));
            o.insert("count".into(), json!(x.count));
        }
        LogicalKind::TableDual => {
            let x = node.as_any().downcast_ref::<LogicalTableDual>().unwrap();
            o.insert("rows".into(), json!(x.row_count));
        }
        LogicalKind::Aggregation => {
            let x = node.as_any().downcast_ref::<LogicalAggregation>().unwrap();
            let aggs: Vec<Value> = x
                .agg_funcs
                .iter()
                .map(|a| {
                    json!([
                        a.base.name,
                        lights(ctx, &a.base.args),
                        a.has_distinct,
                        a.mode as i32,
                        by_out(ctx, &a.order_by_items),
                        ft_out(&a.base.ret_tp),
                    ])
                })
                .collect();
            o.insert("aggs".into(), Value::Array(aggs));
            o.insert("gby".into(), lights(ctx, &x.group_by_items));
            o.insert("prefer_agg_type".into(), json!(x.prefer_agg_type));
            o.insert("prefer_agg_to_cop".into(), json!(x.prefer_agg_to_cop));
        }
        LogicalKind::Join => {
            let x = node.as_any().downcast_ref::<LogicalJoin>().unwrap();
            o.insert("join_type".into(), json!(x.join_type as i32));
            o.insert("reordered".into(), json!(x.reordered));
            o.insert("cartesian".into(), json!(x.cartesian_join));
            o.insert("straight".into(), json!(x.straight_join));
            o.insert(
                "prefer".into(),
                json!([
                    x.prefer_join_type,
                    x.prefer_join_order,
                    x.left_prefer_join_type,
                    x.right_prefer_join_type
                ]),
            );
            o.insert("eq".into(), lights(ctx, &x.equal_conditions));
            o.insert("na_eq".into(), lights(ctx, &x.na_eq_conditions));
            o.insert("left_conds".into(), lights(ctx, &x.left_conditions));
            o.insert("right_conds".into(), lights(ctx, &x.right_conditions));
            o.insert("other_conds".into(), lights(ctx, &x.other_conditions));
            o.insert("hint".into(), hint_out(&x.hint_info, st));
            // Go's nil and empty DefaultValues are one empty Vec in Rust; aggregation push
            // down (the only writer) sets one value per aggregate function.
            let dv = if x.default_values.is_empty() {
                Value::Null
            } else {
                Value::Array(x.default_values.iter().map(datum_out).collect())
            };
            o.insert("default_values".into(), dv);
        }
        k => panic!("dump {k:?}"),
    }
    if st.rows {
        let rows = node
            .base()
            .plan
            .stats_info()
            .map(|s| json!(s.row_count.to_bits()))
            .unwrap_or(Value::Null);
        o.insert("rows".into(), rows);
    }
    let mut children = Vec::new();
    for &c in node.children() {
        children.push(dump_with(ctx, c, st));
    }
    o.insert("children".into(), Value::Array(children));
    Value::Object(o)
}

pub fn first_diff(a: &Value, b: &Value, path: String) -> Option<String> {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            for (k, v) in x {
                match y.get(k) {
                    Some(w) => {
                        if let Some(d) = first_diff(v, w, format!("{path}.{k}")) {
                            return Some(d);
                        }
                    }
                    None => return Some(format!("{path}.{k}: missing in rust")),
                }
            }
            y.keys()
                .find(|k| !x.contains_key(*k))
                .map(|k| format!("{path}.{k}: extra in rust"))
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => x
            .iter()
            .zip(y)
            .enumerate()
            .find_map(|(i, (v, w))| first_diff(v, w, format!("{path}[{i}]"))),
        _ if a == b => None,
        _ => Some(format!("{path}:\n    go:   {a}\n    rust: {b}")),
    }
}
