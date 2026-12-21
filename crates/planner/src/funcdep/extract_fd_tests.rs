//! Targeted unit tests for FD2 (`ExtractFD`, `FDToString`,
//! `SessionState::map_hash_code_to_unique_id_4_extended_col`, and `DataSource::extract_fd`
//! online-DDL / `N0` cache-miss paths that mock govec cannot reach).
//!
//! Primary differential and branch/mutation coverage of `ExtractFD` / `FDToString` against
//! Go TiDB v8.5.8 lives in `crates/planner/tests/govec_funcdep.rs`.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::intset::new_fast_int_set;
use tidb_base::mysql::{self, NotNullFlag, PriKeyFlag};
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{Column, Expr, new_schema};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StateDeleteOnly, StatePublic, TableInfo};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};
use tidb_sessionctx::exprstatic::new_expr_context;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use crate::base as pbase;
use crate::core::stringer::fd_to_string;
use crate::logicalop::{DataSource, JoinType, LogicalAggregation, LogicalJoin, LogicalLimit};
use crate::planctx::PlanCtx;
use crate::util::domainmisc::is_latest_table_not_resident;

struct DummyGlobals;
impl GlobalVarAccessor for DummyGlobals {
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

struct NotResidentDomain {
    ver: i64,
    table_id: i64,
}

impl DomainAccessor for NotResidentDomain {
    fn latest_schema_version(&self) -> Option<i64> {
        Some(self.ver)
    }
    fn latest_table_by_id_resident(&self, table_id: i64) -> LatestTableLookup {
        LatestTableLookup::NotResident {
            table_id: if table_id == self.table_id {
                self.table_id
            } else {
                table_id
            },
            schema_version: self.ver,
        }
    }
    fn latest_table_by_name_resident(&self, _: &CIStr, _: &CIStr) -> LatestTableByNameLookup {
        LatestTableByNameLookup::NotFound
    }
}

struct LatestTableDomain {
    ver: i64,
    table: Arc<TableInfo>,
}

impl DomainAccessor for LatestTableDomain {
    fn latest_schema_version(&self) -> Option<i64> {
        Some(self.ver)
    }
    fn latest_table_by_id_resident(&self, table_id: i64) -> LatestTableLookup {
        if table_id == self.table.id {
            LatestTableLookup::Found(Arc::clone(&self.table))
        } else {
            LatestTableLookup::NotFound
        }
    }
    fn latest_table_by_name_resident(&self, _: &CIStr, _: &CIStr) -> LatestTableByNameLookup {
        LatestTableByNameLookup::NotFound
    }
}

fn make_col(unique_id: i64, id: i64, not_null: bool, pri_key: bool) -> Arc<Column> {
    let mut ft = FieldType::new(mysql::TypeLong);
    if not_null {
        ft.add_flag(NotNullFlag);
    }
    if pri_key {
        ft.add_flag(PriKeyFlag);
    }
    Arc::new(Column {
        unique_id,
        id,
        ret_type: Arc::new(ft),
        ..Column::default()
    })
}

fn make_ds_with_unique(ctx: &PlanCtx<'_>, include_nonpublic_col0: bool) -> DataSource {
    let mut ft_pk = FieldType::new(mysql::TypeLong);
    ft_pk.add_flag(PriKeyFlag);
    ft_pk.add_flag(NotNullFlag);

    let mut ft_nn = FieldType::new(mysql::TypeLong);
    ft_nn.add_flag(NotNullFlag);

    let mut ti_cols = Vec::new();
    let offset_shift = if include_nonpublic_col0 {
        ti_cols.push(Arc::new(ColumnInfo {
            id: 99,
            name: CIStr::new("adding_col"),
            offset: 0,
            field_type: FieldType::new(mysql::TypeLong),
            state: StateDeleteOnly,
            ..ColumnInfo::default()
        }));
        1
    } else {
        0
    };
    let c_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: offset_shift,
        field_type: ft_pk,
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let c_u = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("u"),
        offset: offset_shift + 1,
        field_type: ft_nn,
        state: StatePublic,
        ..ColumnInfo::default()
    });
    ti_cols.push(Arc::clone(&c_id));
    ti_cols.push(Arc::clone(&c_u));

    let idx_u = Arc::new(IndexInfo {
        id: 10,
        name: CIStr::new("idx_u"),
        unique: true,
        primary: false,
        state: StatePublic,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("u"),
            offset: offset_shift + 1,
            length: -1,
            use_changing_type: false,
        }]),
        ..IndexInfo::default()
    });

    let ti = Arc::new(TableInfo {
        id: 77,
        name: CIStr::new("t"),
        pk_is_handle: true,
        columns: Some(ti_cols),
        indices: Some(vec![idx_u]),
        ..TableInfo::default()
    });

    let col_id = make_col(1, 1, true, true);
    let col_u = make_col(2, 2, true, false);
    let mut ds = DataSource::init(
        ctx,
        ti,
        CIStr::new("test"),
        vec![c_id, c_u],
        new_schema(vec![Arc::clone(&col_id), Arc::clone(&col_u)]),
        0,
    );
    ds.tbl_cols = vec![Arc::clone(&col_id), Arc::clone(&col_u)].into();
    ds.tbl_cols_by_id.insert(1, col_id);
    ds.tbl_cols_by_id.insert(2, col_u);
    ds
}

#[test]
fn datasource_extract_fd_propagates_latest_table_not_resident_under_rc() {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.connection_id = 42;
    vars.set_system_var("tx_isolation", "READ-COMMITTED")
        .expect("set tx_isolation");
    let expr_ctx = new_expr_context(vec![]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.domain_accessor = Some(Arc::new(NotResidentDomain {
        ver: 9,
        table_id: 77,
    }));

    let ds = make_ds_with_unique(&ctx, false);
    let ds_id = ctx.arena.alloc(Box::new(ds));
    let err = pbase::extract_fd(&mut ctx, ds_id).expect_err("expected cache miss error");
    assert_eq!(is_latest_table_not_resident(&err), Some(77));
}

#[test]
fn datasource_extract_fd_falls_back_when_domain_missing_and_skips_nonpublic_latest_index() {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.connection_id = 42;
    vars.set_system_var("tx_isolation", "READ-COMMITTED")
        .expect("set tx_isolation");
    let expr_ctx = new_expr_context(vec![]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);

    // 1. Without a DomainAccessor ("domain not found for ctx"), falls back to Ok(fds) with PK FD cached.
    let mut ds = make_ds_with_unique(&ctx, false);
    ds.is_for_update_read = true;
    let ds_id = ctx.arena.alloc(Box::new(ds));
    let fds = pbase::extract_fd(&mut ctx, ds_id).expect("fallback to Ok");
    assert_eq!(fds.string(), "(1)-->(2)");
    assert!(ctx.arena.get(ds_id).fds().is_some());

    // 2. With a latest table where idx_u is non-public (StateDeleteOnly), for-update read skips idx_u.
    let mut ds2 = make_ds_with_unique(&ctx, false);
    ds2.is_for_update_read = true;
    let mut latest_ti = (*ds2.table_info).clone();
    if let Some(ref mut idxs) = latest_ti.indices {
        let mut idx = (*idxs[0]).clone();
        idx.state = StateDeleteOnly;
        idxs[0] = Arc::new(idx);
    }
    ctx.domain_accessor = Some(Arc::new(LatestTableDomain {
        ver: 10,
        table: Arc::new(latest_ti),
    }));
    let ds2_id = ctx.arena.alloc(Box::new(ds2));
    let fds2 = pbase::extract_fd(&mut ctx, ds2_id).expect("latest table check");
    assert_eq!(fds2.string(), "(1)-->(2)");
}

#[test]
fn datasource_extract_fd_resolves_index_cols_via_tbl_cols_by_id_under_online_ddl() {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    let expr_ctx = new_expr_context(vec![]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);

    // table_info.columns has a non-public column at offset 0, shifting `u` to offset 2,
    // while ds.tbl_cols only holds the 2 public columns (`id`, `u`).
    let ds = make_ds_with_unique(&ctx, true);
    let ds_id = ctx.arena.alloc(Box::new(ds));
    let fds = pbase::extract_fd(&mut ctx, ds_id).expect("online ddl offset safe");
    assert_eq!(fds.string(), "(1)-->(2), (2)-->(1)");
}

#[test]
fn aggregation_extract_fd_reuses_extended_col_map_uid() {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    let expr_ctx = new_expr_context(vec![]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);

    let ds = make_ds_with_unique(&ctx, false);
    let col_id = Arc::clone(&ds.tbl_cols[0]);
    let col_u = Arc::clone(&ds.tbl_cols[1]);
    let ds_id = ctx.arena.alloc(Box::new(ds));

    let plus = new_function_internal(
        &*ctx.expr_ctx,
        ast_funcs::Plus,
        new_field_type(mysql::TypeLonglong),
        vec![
            Arc::new(Expr::Column((*col_id).clone())),
            Arc::new(Expr::Column((*col_u).clone())),
        ],
    )
    .expect("plus expr");

    // Pre-register the extended column hash -> 777 on SessionState (what buildProjectionField writes in FD3).
    ctx.vars
        .state
        .map_hash_code_to_unique_id_4_extended_col
        .insert(plus.hash_code().to_vec(), 777);

    let mut agg = LogicalAggregation::init(Vec::new(), vec![Arc::clone(&plus)], &mut ctx, 0);
    agg.sp.set_schema(Some(new_schema(vec![col_id, col_u])));
    agg.base.children = vec![ds_id];
    let agg_id = ctx.arena.alloc(Box::new(agg));

    let fds = pbase::extract_fd(&mut ctx, agg_id).expect("agg extract_fd");
    assert_eq!(fds.is_hash_code_registered(plus.hash_code()), (777, true));
    assert!(fds.group_by_cols.has(777));
    assert!(fds.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[777])));
}

#[test]
fn base_logical_plan_extract_fd_cache_hit_and_fd_to_string_none_safe() {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    let expr_ctx = new_expr_context(vec![]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);

    let ds = make_ds_with_unique(&ctx, false);
    let ds_id = ctx.arena.alloc(Box::new(ds));

    let mut lim = LogicalLimit::init(0, 5, &ctx, 0);
    lim.base.children = vec![ds_id];
    let lim_id = ctx.arena.alloc(Box::new(lim));

    let fds1 = pbase::extract_fd(&mut ctx, lim_id).expect("first extract_fd");
    // Cache FDSet on Limit and verify BaseLogicalPlan::extract_fd hits cache directly.
    ctx.arena.get_mut(lim_id).set_fds(fds1.clone());
    let fds2 = pbase::extract_fd(&mut ctx, lim_id).expect("cached extract_fd");
    assert_eq!(fds1.string(), fds2.string());

    // AntiSemiJoin leaves Join.fds() as None; fd_to_string must not panic.
    let mut anti = LogicalJoin::init(&mut ctx, 0);
    anti.join_type = JoinType::AntiSemiJoin;
    let anti_id = ctx.arena.alloc(Box::new(anti));
    let empty = pbase::extract_fd(&mut ctx, anti_id).expect("anti semi join extract_fd");
    assert_eq!(empty.string(), "");
    assert_eq!(fd_to_string(&ctx.arena, anti_id), "{}");
}
