//! go-file: pkg/planner/core/pb_to_plan.go
//!
//! Deserializes a TiDB cluster-table `tipb.DAGRequest` executor pipeline into a physical plan
//! tree (`D10.9` / `D12.13` `CSD8b`, `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md`
//! §5.2).
//!
//! Supports the cluster memory-table DAG subset:
//! - `TypeTableScan` -> `PhysicalMemTable` (with `StatementsSummaryExtractor` for
//!   `CLUSTER_STATEMENTS_SUMMARY*`)
//! - `TypeSelection` -> `PhysicalSelection`
//! - `TypeTopN` -> `PhysicalTopN`
//! - `TypeLimit` -> `PhysicalLimit`
//! - `TypeAggregation` / `TypeStreamAgg` -> `PhysicalHashAgg` / `PhysicalStreamAgg`
//! - `predicatePushDown` for `PhysicalMemTable` extractors

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_expr_pushdown::aggregation::agg_to_pb::pb_expr_to_agg_func_desc;
use tidb_expr_pushdown::distsql_builtin::{pb_to_expr, pb_to_exprs};
use tidb_expression::aggregation::AggFuncDesc;
use tidb_expression::byitem::ByItems;
use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
use tidb_infoschema::cluster::{
    ClusterTableStatementsSummary, ClusterTableStatementsSummaryHistory,
};
use tidb_infoschema::error::{ErrDatabaseNotExists, ErrTableNotExists};
use tidb_infoschema::infoschema_v2::InfoSchemaV2;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::types::FieldType;
use tidb_types::field_name::FieldName;
use tipb::ExecType;

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::memtable_predicate_extractor::{SlowQueryExtractor, StatementsSummaryExtractor};
use crate::core::physical_plans::{
    BasePhysicalAgg, PhysicalLimit, PhysicalMemTable, PhysicalSelection, PhysicalTopN,
};
use crate::physicalop::{PhysicalPlanRef, map_children};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};

/// PBPlanBuilder uses to build physical plan from dag protocol buffers.
pub struct PBPlanBuilder<'a> {
    sctx: &'a PlanCtx<'a>,
    tps: Vec<FieldType>,
    is: &'a InfoSchemaV2,
    /// Optional KV key ranges from the `coprocessor.Request` (decoded by `SlowQueryExtractor`
    /// for `CLUSTER_SLOW_QUERY`).
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
}

/// NewPBPlanBuilder creates a new pb plan builder.
// go: NewPBPlanBuilder L1
pub fn new_pb_plan_builder<'a>(
    sctx: &'a PlanCtx<'a>,
    is: &'a InfoSchemaV2,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
) -> PBPlanBuilder<'a> {
    PBPlanBuilder {
        sctx,
        tps: Vec::new(),
        is,
        ranges,
    }
}

impl<'a> PBPlanBuilder<'a> {
    /// Build builds physical plan from dag protocol buffers.
    // go: PBPlanBuilder.Build L1
    pub fn build(&mut self, executors: &[tipb::Executor]) -> Result<PhysicalPlanRef, Error> {
        if executors.is_empty() {
            return Err(Error::plain("empty executors in DAG request"));
        }
        let mut src: Option<PhysicalPlanRef> = None;
        for exec in executors {
            let curr = self.pb_to_physical_plan(exec, src)?;
            src = Some(curr);
        }
        let root = src.expect("executors is non-empty");
        let (_, root) = self.predicate_push_down(root, Vec::new())?;
        Ok(root)
    }

    // go: PBPlanBuilder.pbToPhysicalPlan L2 (TypeKill and TypeBroadcastQuery remain on the rpc.rs status-port path)
    fn pb_to_physical_plan(
        &mut self,
        e: &tipb::Executor,
        sub_plan: Option<PhysicalPlanRef>,
    ) -> Result<PhysicalPlanRef, Error> {
        let mut p = match e.get_tp() {
            ExecType::TypeTableScan => self.pb_to_table_scan(e)?,
            ExecType::TypeSelection => self.pb_to_selection(e)?,
            ExecType::TypeTopN => self.pb_to_top_n(e)?,
            ExecType::TypeLimit => self.pb_to_limit(e)?,
            ExecType::TypeAggregation => self.pb_to_agg(e, false)?,
            ExecType::TypeStreamAgg => self.pb_to_agg(e, true)?,
            other => {
                return Err(errors::errorf(
                    "this exec type %v doesn't support yet",
                    &[Arg::from(format!("{other:?}"))],
                ));
            }
        };
        if let Some(child) = sub_plan {
            let child_schema = if p.kind() == PhysicalKind::Limit {
                let mut cloned = child.schema().clone();
                for (i, col_arc) in cloned.columns.iter_mut().enumerate() {
                    let mut col = (**col_arc).clone();
                    col.index = i as isize;
                    *col_arc = Arc::new(col);
                }
                Some(cloned)
            } else {
                None
            };
            if let Some(plan_mut) = Arc::get_mut(&mut p) {
                plan_mut.set_children(vec![child]);
                if let Some(schema) = child_schema {
                    plan_mut.set_schema(schema);
                }
            }
        }
        Ok(p)
    }

    // go: PBPlanBuilder.pbToTableScan L2 (TiDBIndexUsageExtractor not wired here; CLUSTER_TIDB_INDEX_USAGE remains permanently X)
    fn pb_to_table_scan(&mut self, e: &tipb::Executor) -> Result<PhysicalPlanRef, Error> {
        let tbl_scan = e.get_tbl_scan();
        let table_id = tbl_scan.get_table_id();
        let tbl = match self.is.table_by_id_resident_checked(table_id) {
            Ok(Some(tbl)) => tbl,
            Ok(None) | Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::NotResident) => {
                return Err(ErrTableNotExists.gen_with_stack(
                    "Table which ID = %d does not exist.",
                    vec![Arg::from(table_id)],
                ));
            }
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::Incompatible(err)) => {
                return Err(err);
            }
        };
        let db_info = self.is.schema_by_id(tbl.meta().dbid).ok_or_else(|| {
            ErrDatabaseNotExists.gen_with_stack(
                "Database of table ID = %d does not exist.",
                vec![Arg::from(table_id)],
            )
        })?;
        // Currently only support cluster table.
        if !tbl.type_().is_cluster_table() {
            return Err(errors::errorf(
                "table %s is not a cluster table",
                &[Arg::from(tbl.meta().name.l.clone())],
            ));
        }
        let columns = self.convert_column_info(tbl.meta(), tbl_scan.get_columns())?;
        let schema = self.build_table_scan_schema(tbl.meta(), &columns);
        let extractor: Option<
            Arc<dyn crate::core::memtable_predicate_extractor::MemTablePredicateExtractor>,
        > = match tbl.meta().name.o.to_ascii_uppercase().as_str() {
            tidb_infoschema::cluster::ClusterTableSlowLog => {
                let mut ex = SlowQueryExtractor::with_explain_ctx(
                    self.sctx.vars.stmt_ctx().time_zone(),
                    self.sctx.vars.fields.slow_query_file.clone(),
                );
                ex.desc = tbl_scan.get_desc();
                if !self.ranges.is_empty() {
                    ex.build_time_range_from_key_range(&self.ranges)?;
                }
                Some(Arc::new(ex))
            }
            ClusterTableStatementsSummary | ClusterTableStatementsSummaryHistory => {
                Some(Arc::new(StatementsSummaryExtractor::default()))
            }
            _ => None,
        };
        let mut p = PhysicalMemTable {
            db_name: db_info.name.clone(),
            table: Arc::clone(tbl.meta()),
            columns,
            extractor,
            ..PhysicalMemTable::default()
        }
        .init(self.sctx, Some(Arc::new(StatsInfo::default())), 0);
        p.set_schema(schema);
        Ok(Arc::new(p))
    }

    // go: PBPlanBuilder.buildTableScanSchema L1
    fn build_table_scan_schema(&self, tbl_info: &TableInfo, columns: &[Arc<ColumnInfo>]) -> Schema {
        let mut schema = new_schema(Vec::with_capacity(columns.len()));
        for col in tbl_info.columns.iter().flatten() {
            for col_info in columns {
                if col.id != col_info.id {
                    continue;
                }
                let new_col = Arc::new(Column {
                    unique_id: self.sctx.vars.alloc_plan_column_id(),
                    id: col.id,
                    ret_type: Arc::new(col.field_type.clone()),
                    ..Column::default()
                });
                schema.append([new_col]);
            }
        }
        schema
    }

    // go: PBPlanBuilder.pbToSelection L1
    fn pb_to_selection(&self, e: &tipb::Executor) -> Result<PhysicalPlanRef, Error> {
        let conds = pb_to_exprs(
            &*self.sctx.expr_ctx,
            e.get_selection().get_conditions(),
            &self.tps,
        )?;
        let p = PhysicalSelection {
            conditions: conds.into(),
            ..PhysicalSelection::default()
        }
        .init(
            self.sctx,
            Some(Arc::new(StatsInfo::default())),
            0,
            vec![Some(Arc::new(PhysicalProperty::default()))],
        );
        Ok(Arc::new(p))
    }

    // go: PBPlanBuilder.pbToTopN L1
    fn pb_to_top_n(&self, e: &tipb::Executor) -> Result<PhysicalPlanRef, Error> {
        let top_n = e.get_top_n();
        let mut by_items = Vec::with_capacity(top_n.get_order_by().len());
        for item in top_n.get_order_by() {
            let expr = pb_to_expr(&*self.sctx.expr_ctx, item.get_expr(), &self.tps)?;
            by_items.push(ByItems {
                expr,
                desc: item.get_desc(),
            });
        }
        let p = PhysicalTopN {
            by_items,
            count: top_n.get_limit(),
            ..PhysicalTopN::default()
        }
        .init(
            self.sctx,
            Some(Arc::new(StatsInfo::default())),
            0,
            vec![Some(Arc::new(PhysicalProperty::default()))],
        );
        Ok(Arc::new(p))
    }

    // go: PBPlanBuilder.pbToLimit L1
    fn pb_to_limit(&self, e: &tipb::Executor) -> Result<PhysicalPlanRef, Error> {
        let p = PhysicalLimit {
            count: e.get_limit().get_limit(),
            ..PhysicalLimit::default()
        }
        .init(
            self.sctx,
            Some(Arc::new(StatsInfo::default())),
            0,
            vec![Some(Arc::new(PhysicalProperty::default()))],
        );
        Ok(Arc::new(p))
    }

    // go: PBPlanBuilder.pbToAgg L1
    fn pb_to_agg(&self, e: &tipb::Executor, is_stream_agg: bool) -> Result<PhysicalPlanRef, Error> {
        let (agg_funcs, group_bys) = self.get_agg_info(e)?;
        let schema = self.build_agg_schema(&agg_funcs, &group_bys);
        let mut base_agg = BasePhysicalAgg {
            agg_funcs,
            group_by_items: group_bys,
            ..BasePhysicalAgg::default()
        };
        base_agg.sp.set_schema(Some(schema));
        let stats = Some(Arc::new(StatsInfo::default()));
        let props = vec![Some(Arc::new(PhysicalProperty::default()))];
        let partial_agg: PhysicalPlanRef = if is_stream_agg {
            Arc::new(base_agg.init_for_stream(self.sctx, stats, 0, props))
        } else {
            Arc::new(base_agg.init_for_hash(self.sctx, stats, 0, props))
        };
        Ok(partial_agg)
    }

    // go: PBPlanBuilder.buildAggSchema L1
    fn build_agg_schema(&self, agg_funcs: &[AggFuncDesc], group_bys: &[ExprRef]) -> Schema {
        let mut schema = new_schema(Vec::with_capacity(agg_funcs.len() + group_bys.len()));
        for agg in agg_funcs {
            let new_col = Arc::new(Column {
                unique_id: self.sctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&agg.base.ret_tp),
                ..Column::default()
            });
            schema.append([new_col]);
        }
        schema
    }

    // go: PBPlanBuilder.getAggInfo L1
    fn get_agg_info(
        &self,
        executor: &tipb::Executor,
    ) -> Result<(Vec<AggFuncDesc>, Vec<ExprRef>), Error> {
        let agg_pb = executor.get_aggregation();
        let mut agg_funcs = Vec::with_capacity(agg_pb.get_agg_func().len());
        for expr in agg_pb.get_agg_func() {
            let agg_func = pb_expr_to_agg_func_desc(&*self.sctx.expr_ctx, expr, &self.tps)?;
            agg_funcs.push(agg_func);
        }
        let group_bys = pb_to_exprs(&*self.sctx.expr_ctx, agg_pb.get_group_by(), &self.tps)?;
        Ok((agg_funcs, group_bys))
    }

    // go: PBPlanBuilder.convertColumnInfo L1
    fn convert_column_info(
        &mut self,
        tbl_info: &TableInfo,
        pb_columns: &[tipb::ColumnInfo],
    ) -> Result<Vec<Arc<ColumnInfo>>, Error> {
        let mut columns = Vec::with_capacity(pb_columns.len());
        let mut tps = Vec::with_capacity(pb_columns.len());
        for col in pb_columns {
            let mut found = false;
            for col_info in tbl_info.columns.iter().flatten() {
                if col.get_column_id() == col_info.id {
                    columns.push(Arc::clone(col_info));
                    tps.push(col_info.field_type.clone());
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(errors::errorf(
                    "Column ID %v of table %v not found",
                    &[
                        Arg::from(col.get_column_id()),
                        Arg::from(tbl_info.name.l.clone()),
                    ],
                ));
            }
        }
        self.tps = tps;
        Ok(columns)
    }

    // go: PBPlanBuilder.predicatePushDown L1
    fn predicate_push_down(
        &self,
        mut physical_plan: PhysicalPlanRef,
        predicates: Vec<ExprRef>,
    ) -> Result<(Vec<ExprRef>, PhysicalPlanRef), Error> {
        match physical_plan.kind() {
            PhysicalKind::MemTable => {
                let mem_table = physical_plan
                    .as_any()
                    .downcast_ref::<PhysicalMemTable>()
                    .expect("PhysicalMemTable");
                let Some(extractor_arc) = &mem_table.extractor else {
                    return Ok((predicates, physical_plan));
                };
                let mut names = Vec::with_capacity(mem_table.columns.len());
                for col in &mem_table.columns {
                    names.push(Arc::new(FieldName {
                        tbl_name: mem_table.table.name.clone(),
                        col_name: col.name.clone(),
                        orig_tbl_name: mem_table.table.name.clone(),
                        orig_col_name: col.name.clone(),
                        ..FieldName::default()
                    }));
                }
                let schema = mem_table.schema();
                let rebound: Vec<ExprRef> = predicates
                    .iter()
                    .map(|p| assign_unique_ids_from_schema(p, &schema.columns))
                    .collect();
                let mut extractor = extractor_arc.clone_box();
                let remained = extractor.extract(self.sctx, schema, &names, rebound)?;
                let mut cloned_mt = mem_table.clone();
                cloned_mt.extractor = Some(Arc::from(extractor));
                Ok((remained, Arc::new(cloned_mt)))
            }
            PhysicalKind::Selection => {
                let sel = physical_plan
                    .as_any()
                    .downcast_ref::<PhysicalSelection>()
                    .expect("PhysicalSelection");
                let child = Arc::clone(&sel.children()[0]);
                let (conditions, new_child) =
                    self.predicate_push_down(child, sel.conditions.to_vec())?;
                if !conditions.is_empty() {
                    let mut cloned_sel = sel.clone();
                    cloned_sel.conditions = conditions.into();
                    cloned_sel.set_children(vec![new_child]);
                    Ok((predicates, Arc::new(cloned_sel)))
                } else {
                    Ok((predicates, new_child))
                }
            }
            _ => {
                let mut child_err: Option<Error> = None;
                map_children(&mut physical_plan, |child| {
                    if child_err.is_some() {
                        return child;
                    }
                    match self.predicate_push_down(child, Vec::new()) {
                        Ok((_, c)) => c,
                        Err(e) => {
                            child_err = Some(e);
                            Arc::new(crate::core::physical_plans::PhysicalTableDual::default())
                        }
                    }
                });
                if let Some(e) = child_err {
                    return Err(e);
                }
                Ok((predicates, physical_plan))
            }
        }
    }
}

/// Sets `Column::unique_id` from `schema_cols[col.index]` on every `Expr::Column` leaf inside
/// `expr` (immutable Rust equivalent of Go `pb_to_plan.go:319-323`).
// glue: immutable unique_id rebinding for PBPlanBuilder.predicatePushDown
fn assign_unique_ids_from_schema(expr: &ExprRef, schema_cols: &[Arc<Column>]) -> ExprRef {
    match expr.as_ref() {
        Expr::Column(c) => {
            if let Ok(idx) = usize::try_from(c.index)
                && let Some(sc) = schema_cols.get(idx)
            {
                let mut cloned = c.clone();
                cloned.unique_id = sc.unique_id;
                return Expr::Column(cloned).into_ref();
            }
            Arc::clone(expr)
        }
        Expr::ScalarFunction(sf) => {
            let new_args: Vec<ExprRef> = sf
                .get_args()
                .iter()
                .map(|a| assign_unique_ids_from_schema(a, schema_cols))
                .collect();
            Expr::ScalarFunction(sf.with_args(new_args)).into_ref()
        }
        _ => Arc::clone(expr),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql;
    use tidb_infoschema::autoid::InformationSchemaDBID;
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tipb::{Aggregation, ColumnInfo as PbColInfo, Limit, Selection, TableScan, TopN};

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
        fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _name: &str,
            _val: &str,
            _check_read_only: bool,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _name: &str,
            _val: &str,
            _comment: &str,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    async fn test_infoschema() -> InfoSchemaV2 {
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        builder.build(u64::MAX).await
    }

    #[tokio::test]
    async fn csd8b_pb_plan_builder_table_scan_selection_limit_topn_agg() {
        let is = test_infoschema().await;
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );

        // 1. CLUSTER_PROCESSLIST TableScan + Limit.
        let mut ts_pb = TableScan::default();
        ts_pb.set_table_id(InformationSchemaDBID + 47); // CLUSTER_PROCESSLIST
        let mut c0 = PbColInfo::default();
        c0.set_column_id(1); // INSTANCE
        let mut c1 = PbColInfo::default();
        c1.set_column_id(2); // ID
        ts_pb.set_columns(vec![c0, c1].into());
        let mut e_scan = tipb::Executor::default();
        e_scan.set_tp(ExecType::TypeTableScan);
        e_scan.set_tbl_scan(ts_pb);

        let mut lim_pb = Limit::default();
        lim_pb.set_limit(5);
        let mut e_lim = tipb::Executor::default();
        e_lim.set_tp(ExecType::TypeLimit);
        e_lim.set_limit(lim_pb);

        let mut bp = new_pb_plan_builder(&ctx, &is, Vec::new());
        let plan = bp.build(&[e_scan.clone(), e_lim]).unwrap();
        assert_eq!(plan.kind(), PhysicalKind::Limit);
        assert_eq!(plan.schema().columns.len(), 2);
        assert_eq!(plan.schema().columns[0].index, 0);
        assert_eq!(plan.schema().columns[1].index, 1);
        assert_eq!(plan.children()[0].kind(), PhysicalKind::MemTable);

        // 2. Non-cluster virtual table (PROCESSLIST) is rejected.
        let mut bad_scan = TableScan::default();
        bad_scan.set_table_id(InformationSchemaDBID + 33); // PROCESSLIST (virtual, not cluster)
        let mut e_bad = tipb::Executor::default();
        e_bad.set_tp(ExecType::TypeTableScan);
        e_bad.set_tbl_scan(bad_scan);
        let mut bp2 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let err = bp2.build(&[e_bad]).unwrap_err();
        assert!(err.to_string().contains("is not a cluster table"), "{err}");

        // 3. Unknown table ID returns ErrTableNotExists.
        let mut miss_scan = TableScan::default();
        miss_scan.set_table_id(999_999);
        let mut e_miss = tipb::Executor::default();
        e_miss.set_tp(ExecType::TypeTableScan);
        e_miss.set_tbl_scan(miss_scan);
        let mut bp3 = new_pb_plan_builder(&ctx, &is, Vec::new());
        assert!(bp3.build(&[e_miss]).is_err());

        // 4. CLUSTER_STATEMENTS_SUMMARY with Selection on `digest = 'abc'` pushes into
        //    StatementsSummaryExtractor and eliminates the Selection wrapper!
        let mut ss_scan = TableScan::default();
        ss_scan.set_table_id(InformationSchemaDBID + 61); // CLUSTER_STATEMENTS_SUMMARY
        let mut col_inst = PbColInfo::default();
        col_inst.set_column_id(1); // INSTANCE
        let mut col_digest = PbColInfo::default();
        col_digest.set_column_id(6); // DIGEST (offset 5 -> col_id 6)
        ss_scan.set_columns(vec![col_inst, col_digest].into());
        let mut e_ss = tipb::Executor::default();
        e_ss.set_tp(ExecType::TypeTableScan);
        e_ss.set_tbl_scan(ss_scan);

        // Build `col_1 = 'abc'` PB expression.
        let mut col_ref = tipb::Expr::default();
        col_ref.set_tp(tipb::ExprType::ColumnRef);
        let mut col_val = Vec::new();
        tidb_codec::encode_int(&mut col_val, 1);
        col_ref.set_val(col_val);

        let mut str_lit = tipb::Expr::default();
        str_lit.set_tp(tipb::ExprType::String);
        str_lit.set_val(b"abc".to_vec());
        let mut str_ft = tipb::FieldType::default();
        str_ft.set_tp(i32::from(mysql::TypeVarchar));
        str_ft.set_flen(3);
        str_lit.set_field_type(str_ft);

        let mut eq_expr = tipb::Expr::default();
        eq_expr.set_tp(tipb::ExprType::ScalarFunc);
        eq_expr.set_sig(tipb::ScalarFuncSig::EqString);
        let mut eq_ft = tipb::FieldType::default();
        eq_ft.set_tp(i32::from(mysql::TypeLonglong));
        eq_expr.set_field_type(eq_ft);
        eq_expr.set_children(vec![col_ref, str_lit].into());

        let mut sel_pb = Selection::default();
        sel_pb.set_conditions(vec![eq_expr].into());
        let mut e_sel = tipb::Executor::default();
        e_sel.set_tp(ExecType::TypeSelection);
        e_sel.set_selection(sel_pb);

        let mut bp4 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let ss_plan = bp4.build(&[e_ss, e_sel]).unwrap();
        assert_eq!(ss_plan.kind(), PhysicalKind::MemTable);
        let mt = ss_plan.as_any().downcast_ref::<PhysicalMemTable>().unwrap();
        let ext = mt
            .extractor
            .as_ref()
            .unwrap()
            .as_any()
            .downcast_ref::<StatementsSummaryExtractor>()
            .unwrap();
        assert!(
            ext.digests
                .as_ref()
                .is_some_and(|s| s.contains(b"abc".as_slice())),
            "digests={:?}",
            ext.digests
        );

        // 5. TopN and StreamAgg build cleanly.
        let mut col0_ref = tipb::Expr::default();
        col0_ref.set_tp(tipb::ExprType::ColumnRef);
        let mut col0_val = Vec::new();
        tidb_codec::encode_int(&mut col0_val, 0);
        col0_ref.set_val(col0_val);

        let mut by_item = tipb::ByItem::default();
        by_item.set_expr(col0_ref.clone());
        by_item.set_desc(true);
        let mut topn_pb = TopN::default();
        topn_pb.set_order_by(vec![by_item].into());
        topn_pb.set_limit(3);
        let mut e_topn = tipb::Executor::default();
        e_topn.set_tp(ExecType::TypeTopN);
        e_topn.set_top_n(topn_pb);

        let mut bp5 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let topn_plan = bp5.build(&[e_scan.clone(), e_topn]).unwrap();
        assert_eq!(topn_plan.kind(), PhysicalKind::TopN);

        let mut cnt_expr = tipb::Expr::default();
        cnt_expr.set_tp(tipb::ExprType::Count);
        let mut cnt_ft = tipb::FieldType::default();
        cnt_ft.set_tp(i32::from(mysql::TypeLonglong));
        cnt_expr.set_field_type(cnt_ft);
        cnt_expr.set_children(vec![col0_ref].into());
        let mut agg_pb = Aggregation::default();
        agg_pb.set_agg_func(vec![cnt_expr].into());
        let mut e_agg = tipb::Executor::default();
        e_agg.set_tp(ExecType::TypeStreamAgg);
        e_agg.set_aggregation(agg_pb);

        let mut bp6 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let agg_plan = bp6.build(&[e_scan, e_agg]).unwrap();
        assert_eq!(agg_plan.kind(), PhysicalKind::StreamAgg);
        assert_eq!(agg_plan.schema().columns.len(), 1);
    }

    fn assert_tree_has_stats(plan: &PhysicalPlanRef) -> bool {
        assert!(
            plan.stats_info().is_some(),
            "plan node {:?} missing stats_info",
            plan.kind()
        );
        let _ = plan.stats_count();
        let mut saw_projection = plan.kind() == PhysicalKind::Projection;
        for child in plan.children() {
            saw_projection |= assert_tree_has_stats(child);
        }
        saw_projection
    }

    #[tokio::test]
    async fn csd8b_pb_plan_builder_stats_populated_after_inject_extra_projection() {
        use crate::core::rule_inject_extra_projection::inject_extra_projection;

        let is = test_infoschema().await;
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );

        let mut ts_pb = TableScan::default();
        ts_pb.set_table_id(InformationSchemaDBID + 47); // CLUSTER_PROCESSLIST
        let mut c0 = PbColInfo::default();
        c0.set_column_id(1); // INSTANCE
        let mut c1 = PbColInfo::default();
        c1.set_column_id(2); // ID (bigint unsigned)
        ts_pb.set_columns(vec![c0, c1].into());
        let mut e_scan = tipb::Executor::default();
        e_scan.set_tp(ExecType::TypeTableScan);
        e_scan.set_tbl_scan(ts_pb);

        // Non-column expression `ID + 1` (col_1 + 1) triggers inject_extra_projection for TopN and Agg.
        let mut col1_ref = tipb::Expr::default();
        col1_ref.set_tp(tipb::ExprType::ColumnRef);
        let mut col1_val = Vec::new();
        tidb_codec::encode_int(&mut col1_val, 1);
        col1_ref.set_val(col1_val);

        let mut int_lit = tipb::Expr::default();
        int_lit.set_tp(tipb::ExprType::Int64);
        let mut one_val = Vec::new();
        tidb_codec::encode_int(&mut one_val, 1);
        int_lit.set_val(one_val);
        let mut int_ft = tipb::FieldType::default();
        int_ft.set_tp(i32::from(mysql::TypeLonglong));
        int_lit.set_field_type(int_ft.clone());

        let mut plus_expr = tipb::Expr::default();
        plus_expr.set_tp(tipb::ExprType::ScalarFunc);
        plus_expr.set_sig(tipb::ScalarFuncSig::PlusInt);
        plus_expr.set_field_type(int_ft.clone());
        plus_expr.set_children(vec![col1_ref.clone(), int_lit].into());

        // 1. TableScan -> Selection -> TopN(ID + 1) -> Limit
        let mut sel_pb = Selection::default();
        sel_pb.set_conditions(vec![plus_expr.clone()].into());
        let mut e_sel = tipb::Executor::default();
        e_sel.set_tp(ExecType::TypeSelection);
        e_sel.set_selection(sel_pb);

        let mut by_item = tipb::ByItem::default();
        by_item.set_expr(plus_expr.clone());
        by_item.set_desc(true);
        let mut topn_pb = TopN::default();
        topn_pb.set_order_by(vec![by_item].into());
        topn_pb.set_limit(3);
        let mut e_topn = tipb::Executor::default();
        e_topn.set_tp(ExecType::TypeTopN);
        e_topn.set_top_n(topn_pb);

        let mut lim_pb = Limit::default();
        lim_pb.set_limit(2);
        let mut e_lim = tipb::Executor::default();
        e_lim.set_tp(ExecType::TypeLimit);
        e_lim.set_limit(lim_pb);

        let mut bp1 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let topn_plan = bp1.build(&[e_scan.clone(), e_sel, e_topn, e_lim]).unwrap();
        let topn_plan = inject_extra_projection(&ctx, topn_plan).unwrap();
        assert!(
            assert_tree_has_stats(&topn_plan),
            "expected inject_extra_projection to insert a PhysicalProjection for TopN(ID + 1)"
        );

        // 2. TableScan -> HashAgg(COUNT(ID + 1)) and StreamAgg(COUNT(ID + 1))
        let mut cnt_expr = tipb::Expr::default();
        cnt_expr.set_tp(tipb::ExprType::Count);
        cnt_expr.set_field_type(int_ft);
        cnt_expr.set_children(vec![plus_expr].into());

        let mut agg_pb = Aggregation::default();
        agg_pb.set_agg_func(vec![cnt_expr].into());
        let mut e_hash_agg = tipb::Executor::default();
        e_hash_agg.set_tp(ExecType::TypeAggregation);
        e_hash_agg.set_aggregation(agg_pb.clone());

        let mut bp2 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let hash_agg = bp2.build(&[e_scan.clone(), e_hash_agg]).unwrap();
        let hash_agg = inject_extra_projection(&ctx, hash_agg).unwrap();
        assert!(
            assert_tree_has_stats(&hash_agg),
            "expected inject_extra_projection to insert a PhysicalProjection for HashAgg(COUNT(ID + 1))"
        );

        let mut e_stream_agg = tipb::Executor::default();
        e_stream_agg.set_tp(ExecType::TypeStreamAgg);
        e_stream_agg.set_aggregation(agg_pb);

        let mut bp3 = new_pb_plan_builder(&ctx, &is, Vec::new());
        let stream_agg = bp3.build(&[e_scan, e_stream_agg]).unwrap();
        let stream_agg = inject_extra_projection(&ctx, stream_agg).unwrap();
        assert!(
            assert_tree_has_stats(&stream_agg),
            "expected inject_extra_projection to insert a PhysicalProjection for StreamAgg(COUNT(ID + 1))"
        );
    }

    #[tokio::test]
    async fn pb_to_table_scan_attaches_slow_query_extractor_with_desc_and_ranges() {
        let is = test_infoschema().await;
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let tbl = is
            .table_by_name_resident(
                &tidb_parser::model::CIStr::new("information_schema"),
                &tidb_parser::model::CIStr::new("CLUSTER_SLOW_QUERY"),
            )
            .expect("CLUSTER_SLOW_QUERY lookup")
            .expect("CLUSTER_SLOW_QUERY exists");
        let tid = tbl.meta().id;

        let mut ts_pb = TableScan::default();
        ts_pb.set_table_id(tid);
        ts_pb.set_desc(true);
        let mut c0 = PbColInfo::default();
        c0.set_column_id(1); // INSTANCE
        let mut c1 = PbColInfo::default();
        c1.set_column_id(2); // Time
        ts_pb.set_columns(vec![c0, c1].into());
        let mut e_scan = tipb::Executor::default();
        e_scan.set_tp(ExecType::TypeTableScan);
        e_scan.set_tbl_scan(ts_pb);

        let encode_dt_key = |y: isize, m: isize, d: isize, hh: isize| -> Vec<u8> {
            let t = tidb_types::time::new_time(
                tidb_types::time::from_date(y, m, d, hh, 0, 0, 0),
                tidb_base::mysql::TypeDatetime,
                tidb_types::fsp::MaxFsp,
            );
            let mut enc = Vec::new();
            tidb_codec::codec::encode_key(
                &tidb_base::gostd::time::utc(),
                &mut enc,
                &[tidb_types::datum::new_time_datum(t)],
            )
            .unwrap();
            let h = tidb_kv::key::new_common_handle(enc).unwrap();
            tidb_tablecodec::encode_record_key(
                &tidb_tablecodec::gen_table_record_prefix(tid),
                &tidb_kv::key::Handle::Common(Arc::new(h)),
            )
            .0
        };
        let ranges = vec![(encode_dt_key(2024, 6, 1, 1), encode_dt_key(2024, 6, 1, 2))];

        let mut bp = new_pb_plan_builder(&ctx, &is, ranges);
        let plan = bp.build(&[e_scan]).unwrap();
        let mem = plan
            .as_any()
            .downcast_ref::<PhysicalMemTable>()
            .expect("PhysicalMemTable");
        let ex = mem
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<SlowQueryExtractor>())
            .expect("SlowQueryExtractor attached");
        assert!(ex.desc);
        assert!(ex.enable);
        assert_eq!(ex.time_ranges.len(), 1);
    }
}
