//! Integration tests for #582 Slice 1 planner & plan-cache invariants:
//! - `SelectFieldW::of_ast` slicing raw SQL bytes with parse/prepare-time `Encoding` (no GBK/latin1
//!   byte-offset drift or panics, including `SELECT ... FROM t`)
//! - `Datum::RawBytes` projection headers (`projection_offset` applied BEFORE `RangeGraph` trim)
//! - `FieldName.raw_col_name` + `FieldName::memory_usage` accounting
//! - `PlanCacheKey` hashing `stmt_raw_bytes` + prepare-time `(charset_client, charset_connection,
//!   collation_connection)` to prevent `InstancePlanCache` collisions (`\xff\xfe` vs `??`, and
//!   identical raw bytes across `gbk/utf8mb4` vs `utf8mb4/utf8mb4`)
//! - `EXECUTE` cache miss after `SET NAMES` preserving prepare-time `client_enc` column headers.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::mysql::{PriKeyFlag, SQLMode, TypeLong};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse_bytes, resolve_parse_encoding};
use tidb_planner::core::plan_cache::generate_new_plan;
use tidb_planner::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheKeyEnv, PlanCacheStmt, generate_plan_cache_stmt_with_ast_bytes,
    new_plan_cache_key,
};
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::point_get_plan::try_fast_plan;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize;
use tidb_planner::planctx::{PlanCtx, SessionPlanCtx};
use tidb_sessionctx::exprctx::ExprContext;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_name::FieldName;

struct NoGlobals;

impl GlobalVarAccessor for NoGlobals {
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

struct SingleTableIS {
    db: CIStr,
    tbl: Arc<TableInfo>,
}

impl SingleTableIS {
    fn new() -> Arc<Self> {
        Self::build(false)
    }

    fn with_pk_handle() -> Arc<Self> {
        Self::build(true)
    }

    fn build(pk_is_handle: bool) -> Arc<Self> {
        let mut id_ft = FieldType::default();
        id_ft.set_type(TypeLong);
        if pk_is_handle {
            id_ft.add_flag(PriKeyFlag);
        }
        let mut a_ft = FieldType::default();
        a_ft.set_type(TypeLong);

        let col_id = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        });
        let col_a = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("a"),
            offset: 1,
            field_type: a_ft,
            state: StatePublic,
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 100,
            dbid: 1,
            name: CIStr::new("t"),
            columns: Some(vec![col_id, col_a]),
            state: StatePublic,
            pk_is_handle,
            ..Default::default()
        });
        Arc::new(SingleTableIS {
            db: CIStr::new("test"),
            tbl,
        })
    }
}

impl InfoSchemaLookup for SingleTableIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if (schema.l.is_empty() || schema.l == self.db.l) && table.l == self.tbl.name.l {
            Ok(Arc::clone(&self.tbl))
        } else {
            Err(tidb_base::errors::new("table not found"))
        }
    }

    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if id == self.tbl.id {
            Ok(Some(Arc::clone(&self.tbl)))
        } else {
            Ok(None)
        }
    }

    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        if id == self.tbl.dbid {
            Some(self.db.clone())
        } else {
            None
        }
    }

    fn schema_meta_version(&self) -> i64 {
        1
    }

    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(SingleTableIS {
            db: self.db.clone(),
            tbl: Arc::clone(&self.tbl),
        })
    }
}

fn make_vars() -> SessionVars {
    let mut vars = SessionVars::new(Box::new(NoGlobals));
    vars.current_db = "test".to_owned();
    vars
}

fn make_expr_ctx(
    vars: &SessionVars,
    params: Vec<tidb_types::datum::Datum>,
) -> Arc<dyn ExprContext> {
    let mut eval_opts = vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(vars.sql_mode)),
        es::with_current_db(vars.current_db.clone()),
    ];
    if !params.is_empty() {
        eval_opts.push(es::with_param_list(&params));
    }
    let ev = es::new_eval_context(eval_opts);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

fn build_output_names(sql: &[u8], opts: &ParseOptions) -> Vec<Arc<FieldName>> {
    let is = SingleTableIS::new();
    let mut vars = make_vars();
    let out = parse_bytes(sql, opts).expect("parse_bytes");
    let mut stmt = out.stmts.into_iter().next().unwrap();
    let client_enc = resolve_parse_encoding(opts.charset_client);

    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        node.set_raw_sql(sql, client_enc);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(InfoSchemaHandle(is.snapshot())),
                ..Default::default()
            })],
        );
        res.expect("preprocess");
        node.get_resolve_context()
    };

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(InfoSchemaHandle(is.snapshot())), None);
    builder.raw_sql = sql;
    builder.client_enc = Some(client_enc);
    builder.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = make_expr_ctx(&vars, Vec::new());
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let p = builder.build(&mut ctx, &stmt).expect("build");
    ctx.arena.get(p).output_names(&ctx.arena).to_vec()
}

#[test]
fn projection_headers_raw_bytes_gbk_latin1_and_projection_offset() {
    let utf8_opts = ParseOptions::default();
    let gbk_opts = ParseOptions {
        charset_client: "gbk",
        charset_connection: "gbk",
        collation_connection: "gbk_chinese_ci",
        ..ParseOptions::default()
    };
    let latin1_opts = ParseOptions {
        charset_client: "latin1",
        charset_connection: "latin1",
        collation_connection: "latin1_bin",
        ..ParseOptions::default()
    };

    // Bare raw literal: preserves exact bytes in raw_col_name.
    let names = build_output_names(b"SELECT '\xff\xfe'", &utf8_opts);
    assert_eq!(
        names[0].raw_col_name.as_deref(),
        Some(b"\xff\xfe".as_slice())
    );

    // Leading spaces trimmed, stops at \xff (Go U+FFFD is in RangeGraph).
    let names = build_output_names(b"SELECT '  \xff\xfe'", &utf8_opts);
    assert_eq!(
        names[0].raw_col_name.as_deref(),
        Some(b"\xff\xfe".as_slice())
    );

    // Adjacent concatenation: projection_offset applied BEFORE RangeGraph trimming.
    let names = build_output_names(b"SELECT '\xff' 'a'", &utf8_opts);
    assert_eq!(names[0].raw_col_name.as_deref(), Some(b"\xff".as_slice()));

    // Non-literal expression with FROM t under utf8mb4 -> OpDecodeReplace produces `'??' = ''`.
    let names = build_output_names(b"SELECT '\xff\xfe' = '' FROM t", &utf8_opts);
    assert_eq!(names[0].col_name.o, "'??' = ''");
    assert_eq!(names[0].raw_col_name, None);

    // Non-literal expression with FROM t under GBK -> decoded from raw bytes (no offset drift).
    let names = build_output_names(b"SELECT '\x81\\' = '' FROM t", &gbk_opts);
    assert_eq!(names[0].col_name.o, "'乗' = ''");
    assert_eq!(names[0].raw_col_name, None);

    // Backtick alias under latin1 preserves exact raw bytes in raw_col_name.
    let names = build_output_names(b"SELECT 1 AS `a\xe9\x80b`", &latin1_opts);
    assert_eq!(names[0].col_name.o, "a\u{FFFD}\u{FFFD}b");
    assert_eq!(
        names[0].raw_col_name.as_deref(),
        Some(b"a\xe9\x80b".as_slice())
    );

    // Non-literal expression under latin1 preserves raw bytes in raw_col_name.
    let names = build_output_names(b"SELECT '\xe9\xff' = '' FROM t", &latin1_opts);
    assert_eq!(
        names[0].raw_col_name.as_deref(),
        Some(b"'\xe9\xff' = ''".as_slice())
    );

    // FieldName::memory_usage accounts for raw_col_name length.
    let base = FieldName::default();
    let with_raw = FieldName {
        raw_col_name: Some(vec![0xff, 0xfe, 0xfd]),
        ..Default::default()
    };
    assert_eq!(with_raw.memory_usage(), base.memory_usage() + 3);
}

#[test]
fn plan_cache_key_prevents_raw_bytes_and_charset_collisions() {
    let is = SingleTableIS::new();

    // Case 1 (Lydia B1): under utf8mb4, `'\xff\xfe'` and `'??'` decode via OpDecodeReplace to the
    // exact same `stmt_text`, but MUST produce distinct PlanCacheKeys because stmt_raw_bytes differ.
    let utf8_opts = ParseOptions::default();
    let sql_raw = b"SELECT '\xff\xfe', a FROM t WHERE id = ?";
    let sql_q = b"SELECT '??', a FROM t WHERE id = ?";

    let mut vars = make_vars();
    let out1 = parse_bytes(sql_raw, &utf8_opts).unwrap();
    let text1 = out1.stmt_text_decoded(sql_raw, utf8_opts.charset_client, 0);
    let out2 = parse_bytes(sql_q, &utf8_opts).unwrap();
    let text2 = out2.stmt_text_decoded(sql_q, utf8_opts.charset_client, 0);
    // Confirm the OpDecodeReplace decoded texts are indeed identical!
    assert_eq!(text1, text2);

    let null_params = || vec![tidb_types::datum::Datum::default()];
    let expr_ctx1 = make_expr_ctx(&vars, null_params());
    let mut pctx1 = PlanCtx::new(&mut vars, expr_ctx1);
    pctx1.has_dirty_content = Some(Arc::new(|_| false));
    let (mut pc1, _, _) = generate_plan_cache_stmt_with_ast_bytes(
        &mut pctx1,
        true,
        sql_raw,
        &text1,
        &utf8_opts,
        out1.stmts.into_iter().next().unwrap(),
        out1.param_markers,
        is.as_ref(),
        None,
        Default::default(),
    )
    .unwrap();

    let expr_ctx2 = make_expr_ctx(&vars, null_params());
    let mut pctx2 = PlanCtx::new(&mut vars, expr_ctx2);
    pctx2.has_dirty_content = Some(Arc::new(|_| false));
    let (mut pc2, _, _) = generate_plan_cache_stmt_with_ast_bytes(
        &mut pctx2,
        true,
        sql_q,
        &text2,
        &utf8_opts,
        out2.stmts.into_iter().next().unwrap(),
        out2.param_markers,
        is.as_ref(),
        None,
        Default::default(),
    )
    .unwrap();

    let env = PlanCacheKeyEnv {
        domain_is: None,
        stats_handle: None,
        domain_accessor: None,
    };
    new_plan_cache_key(&mut vars, &mut pc1, &env).unwrap();
    new_plan_cache_key(&mut vars, &mut pc2, &env).unwrap();
    assert_ne!(
        pc1.cache_key, pc2.cache_key,
        "PlanCacheKey must distinguish raw \\xff\\xfe from literal ??"
    );

    // Case 2 (Lydia B1): identical raw bytes prepared under (gbk, utf8mb4) vs (utf8mb4, utf8mb4)
    // MUST produce distinct PlanCacheKeys so sessions cannot share plans across client charsets.
    let same_raw = b"SELECT '\xd6\xd0\xce\xc4', a FROM t WHERE id = ?";
    let gbk_conn_utf8 = ParseOptions {
        charset_client: "gbk",
        charset_connection: "utf8mb4",
        collation_connection: "utf8mb4_bin",
        ..ParseOptions::default()
    };
    let out_gbk = parse_bytes(same_raw, &gbk_conn_utf8).unwrap();
    let text_gbk = out_gbk.stmt_text_decoded(same_raw, gbk_conn_utf8.charset_client, 0);
    let expr_ctx3 = make_expr_ctx(&vars, null_params());
    let mut pctx3 = PlanCtx::new(&mut vars, expr_ctx3);
    pctx3.has_dirty_content = Some(Arc::new(|_| false));
    let (mut pc_gbk, _, _) = generate_plan_cache_stmt_with_ast_bytes(
        &mut pctx3,
        true,
        same_raw,
        &text_gbk,
        &gbk_conn_utf8,
        out_gbk.stmts.into_iter().next().unwrap(),
        out_gbk.param_markers,
        is.as_ref(),
        None,
        Default::default(),
    )
    .unwrap();

    let out_u8 = parse_bytes(same_raw, &utf8_opts).unwrap();
    let text_u8 = out_u8.stmt_text_decoded(same_raw, utf8_opts.charset_client, 0);
    let expr_ctx4 = make_expr_ctx(&vars, null_params());
    let mut pctx4 = PlanCtx::new(&mut vars, expr_ctx4);
    pctx4.has_dirty_content = Some(Arc::new(|_| false));
    let (mut pc_u8, _, _) = generate_plan_cache_stmt_with_ast_bytes(
        &mut pctx4,
        true,
        same_raw,
        &text_u8,
        &utf8_opts,
        out_u8.stmts.into_iter().next().unwrap(),
        out_u8.param_markers,
        is.as_ref(),
        None,
        Default::default(),
    )
    .unwrap();

    new_plan_cache_key(&mut vars, &mut pc_gbk, &env).unwrap();
    new_plan_cache_key(&mut vars, &mut pc_u8, &env).unwrap();
    assert_ne!(
        pc_gbk.cache_key, pc_u8.cache_key,
        "PlanCacheKey must include prepare-time charset_client"
    );
}

#[test]
fn execute_cache_miss_after_set_names_keeps_prepare_time_client_encoding() {
    let is = SingleTableIS::new();
    let mut vars = make_vars();
    let gbk_opts = ParseOptions {
        charset_client: "gbk",
        charset_connection: "gbk",
        collation_connection: "gbk_chinese_ci",
        ..ParseOptions::default()
    };
    let sql = b"SELECT '\x81\\' = '', ?";
    let out = parse_bytes(sql, &gbk_opts).unwrap();
    let decoded = out.stmt_text_decoded(sql, gbk_opts.charset_client, 0);

    let expr_ctx = make_expr_ctx(&vars, vec![tidb_types::datum::Datum::default()]);
    let mut pctx = PlanCtx::new(&mut vars, expr_ctx);
    pctx.has_dirty_content = Some(Arc::new(|_| false));
    let (mut pc_stmt, _, _) = generate_plan_cache_stmt_with_ast_bytes(
        &mut pctx,
        true,
        sql,
        &decoded,
        &gbk_opts,
        out.stmts.into_iter().next().unwrap(),
        out.param_markers,
        is.as_ref(),
        None,
        Default::default(),
    )
    .unwrap();

    let parts = SessionPlanCtx::of(&pctx);
    drop(pctx);

    // Simulate SET NAMES utf8mb4 between PREPARE and EXECUTE, then rebuild on cache miss via
    // `generate_new_plan`: SelectField header must still decode with prepare-time GBK ("'乗' = ''").
    let _ = vars.set_system_var("character_set_client", "utf8mb4");
    let _ = vars.set_system_var("character_set_connection", "utf8mb4");
    let mut param_ft = FieldType::default();
    param_ft.set_type(TypeLong);
    let (_, names) = generate_new_plan(
        &parts,
        &mut vars,
        false,
        is.as_ref(),
        &mut pc_stmt,
        &[param_ft],
        &mut |v, node_w, is_lkp| {
            let ectx = make_expr_ctx(v, vec![tidb_types::datum::new_int_datum(1)]);
            let mut pc = PlanCtx::new(v, ectx);
            pc.has_dirty_content = Some(Arc::new(|_| false));
            let (p, ns, _) = optimize(&mut pc, node_w, is_lkp)?;
            Ok((p, ns))
        },
    )
    .expect("generate_new_plan");
    assert_eq!(names[0].col_name.o, "'乗' = ''");
}

#[test]
fn point_get_fast_plan_and_fallback_literal_preserve_raw_col_name() {
    // B2: PointGetPlan fast path must preserve `SelectField.as_name_raw` in `FieldName.raw_col_name`.
    let pk_is = SingleTableIS::with_pk_handle();
    let utf8_opts = ParseOptions::default();
    let sql = b"SELECT a AS 'x\xffy' FROM t WHERE id = 1";
    let mut out = parse_bytes(sql, &utf8_opts).unwrap();
    let mut stmt = out.stmts.remove(0);

    let mut vars = make_vars();
    let mut node_w = new_node_w(&mut stmt);
    node_w.set_raw_sql(sql, resolve_parse_encoding(utf8_opts.charset_client));
    let ret = PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(pk_is.snapshot())),
        ..Default::default()
    };
    let (_, res) = preprocess(&mut vars, &mut node_w, vec![with_preprocessor_return(ret)]);
    res.unwrap();

    let expr_ctx = make_expr_ctx(&vars, Vec::new());
    let mut pctx = PlanCtx::new(&mut vars, expr_ctx);
    let fast = try_fast_plan(&mut pctx, &node_w)
        .unwrap()
        .expect("PK query must hit PointGetPlan");
    assert_eq!(fast.output_names()[0].col_name.o, "x\u{FFFD}y");
    assert_eq!(
        fast.output_names()[0].raw_col_name.as_deref(),
        Some(b"x\xffy".as_slice())
    );

    // M2: fallback literal arm trims leading "\t\n +(" and trailing "\t\n )" while keeping raw bytes.
    let latin1_opts = ParseOptions {
        charset_client: "latin1",
        charset_connection: "latin1",
        collation_connection: "latin1_bin",
        ..ParseOptions::default()
    };
    let names = build_output_names(b"SELECT (/* \xe9\xff */ 1)", &latin1_opts);
    assert_eq!(
        names[0].raw_col_name.as_deref(),
        Some(b"/* \xe9\xff */ 1".as_slice())
    );
}

#[test]
fn plan_cache_key_guards_raw_bytes_canonicalizes_charsets_and_distinguishes_conn_and_collation() {
    let is = SingleTableIS::new();
    let env = PlanCacheKeyEnv {
        domain_is: None,
        stats_handle: None,
        domain_accessor: None,
    };

    // B4 (1): empty `stmt_raw_bytes` must be rejected even when `stmt_text` is populated.
    let mut vars = make_vars();
    let mut empty_raw = PlanCacheStmt {
        stmt_text: "SELECT 1".to_owned(),
        schema_version: 1,
        ..Default::default()
    };
    assert!(
        new_plan_cache_key(&mut vars, &mut empty_raw, &env).is_err(),
        "new_plan_cache_key must reject empty stmt_raw_bytes"
    );

    let prep_key = |sql: &[u8], opts: &ParseOptions| {
        let mut v = make_vars();
        let out = parse_bytes(sql, opts).unwrap();
        let text = out.stmt_text_decoded(sql, opts.charset_client, 0);
        let ectx = make_expr_ctx(&v, vec![tidb_types::datum::Datum::default()]);
        let mut pctx = PlanCtx::new(&mut v, ectx);
        pctx.has_dirty_content = Some(Arc::new(|_| false));
        let (mut pc, _, _) = generate_plan_cache_stmt_with_ast_bytes(
            &mut pctx,
            true,
            sql,
            &text,
            opts,
            out.stmts.into_iter().next().unwrap(),
            out.param_markers,
            is.as_ref(),
            None,
            Default::default(),
        )
        .unwrap();
        // Force identical execution-time connection charset/collation so only prepare-time fields vary.
        let _ = v.set_system_var("character_set_connection", "utf8mb4");
        let _ = v.set_system_var("collation_connection", "utf8mb4_bin");
        new_plan_cache_key(&mut v, &mut pc, &env).unwrap();
        pc.cache_key
    };

    // S2 (1): differing ONLY in `parse_charset_connection` (gbk vs utf8mb4, same client=gbk,
    // same raw bytes, same parse_collation_connection and execution-time session vars).
    let sql = b"SELECT '\xd6\xd0\xce\xc4', a FROM t WHERE id = ?";
    let k_conn_gbk = prep_key(
        sql,
        &ParseOptions {
            charset_client: "gbk",
            charset_connection: "gbk",
            collation_connection: "utf8mb4_bin",
            ..ParseOptions::default()
        },
    );
    let k_conn_utf8 = prep_key(
        sql,
        &ParseOptions {
            charset_client: "gbk",
            charset_connection: "utf8mb4",
            collation_connection: "utf8mb4_bin",
            ..ParseOptions::default()
        },
    );
    assert_ne!(
        k_conn_gbk, k_conn_utf8,
        "PlanCacheKey must distinguish parse_charset_connection"
    );

    // S2 (2): differing ONLY in `parse_collation_connection` (utf8mb4_bin vs utf8mb4_general_ci).
    let k_coll_bin = prep_key(
        sql,
        &ParseOptions {
            charset_client: "utf8mb4",
            charset_connection: "utf8mb4",
            collation_connection: "utf8mb4_bin",
            ..ParseOptions::default()
        },
    );
    let k_coll_ci = prep_key(
        sql,
        &ParseOptions {
            charset_client: "utf8mb4",
            charset_connection: "utf8mb4",
            collation_connection: "utf8mb4_general_ci",
            ..ParseOptions::default()
        },
    );
    assert_ne!(
        k_coll_bin, k_coll_ci,
        "PlanCacheKey must distinguish parse_collation_connection"
    );

    // B4 (2): case and utf8mb3 alias canonicalization produce identical PlanCacheKeys.
    let k_lower = prep_key(
        sql,
        &ParseOptions {
            charset_client: "utf8",
            charset_connection: "utf8",
            collation_connection: "utf8_bin",
            ..ParseOptions::default()
        },
    );
    let k_upper_mb3 = prep_key(
        sql,
        &ParseOptions {
            charset_client: "UTF8MB3",
            charset_connection: "UTF8MB3",
            collation_connection: "UTF8MB3_BIN",
            ..ParseOptions::default()
        },
    );
    assert_eq!(
        k_lower, k_upper_mb3,
        "PlanCacheKey must canonicalize charset/collation case and utf8mb3 aliases"
    );
}
