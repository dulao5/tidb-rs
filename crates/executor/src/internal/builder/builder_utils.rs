//! go-file: pkg/executor/internal/builder/builder_utils.go
//!
//! The DAG request of a reader executor from its pushed-down physical plans (block D12.0).

use std::collections::HashMap;

use tidb_base::Error;
use tidb_base::kv::{StoreType, TiFlash, TiKV};
use tidb_base::timeutil;
use tidb_planner::core::physical_plans::PhysicalIndexScan;
use tidb_planner::core::plan_to_pb::check_cover_index;
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::tidb_defs::DefDivPrecisionIncrement;
use tidb_store::distsql;
use tidb_store::distsql::shared_dag::{DagSlot, SharedDag};
use tipb::{ExecType, ExprType};

use crate::glue::{Plan, SessionContext};

/// ConstructTreeBasedDistExec constructs tree based DAGRequest
// go: ConstructTreeBasedDistExec L1
pub fn construct_tree_based_dist_exec(
    pctx: &BuildPBContext,
    p: &Plan,
) -> Result<Vec<tipb::Executor>, Error> {
    let exec_pb = p.to_pb(pctx, TiFlash)?;
    Ok(vec![exec_pb])
}

/// ConstructListBasedDistExec constructs list based DAGRequest
// go: ConstructListBasedDistExec L1
pub fn construct_list_based_dist_exec(
    pctx: &BuildPBContext,
    plans: &[Plan],
) -> Result<Vec<tipb::Executor>, Error> {
    let mut executors = Vec::with_capacity(plans.len());
    for p in plans {
        let exec_pb = p.to_pb(pctx, TiKV)?;
        executors.push(exec_pb);
    }
    Ok(executors)
}

/// ConstructListBasedDistExecForUnNatureOrderPlans constructs list based executors and sets
/// ParentIdx for those executors whose parent is not the next one in the list.
// go: ConstructListBasedDistExecForUnNatureOrderPlans L1 [M-MAPORDER]
pub fn construct_list_based_dist_exec_for_un_nature_order_plans(
    pctx: &BuildPBContext,
    plans: &[Plan],
    un_nature_orders: &HashMap<isize, isize>,
) -> Result<Vec<tipb::Executor>, Error> {
    let mut executors = construct_list_based_dist_exec(pctx, plans)?;
    for (&i, &j) in un_nature_orders {
        let parent_idx = j as u32;
        executors[i as usize].set_parent_idx(parent_idx);
    }
    Ok(executors)
}

/// The part of a DAG request that comes from the session and not from the plans.
// glue: the settings of Go's ConstructDAGReq, split off so that they can be compared with a stored request
fn dag_settings(ctx: &dyn SessionContext) -> tipb::DagRequest {
    let mut dag_req = tipb::DagRequest::default();
    let vars = ctx.get_session_vars();
    let (tz_name, tz_offset) = timeutil::zone(&vars.location());
    dag_req.set_time_zone_name(tz_name);
    dag_req.set_time_zone_offset(tz_offset);
    let sc = vars.stmt_ctx();
    if sc.runtime_stats_coll.is_some() {
        dag_req.set_collect_execution_summaries(true);
    }
    dag_req.set_flags(sc.push_down_flags());
    let div_prec_incr = vars.get_div_precision_increment();
    if div_prec_incr != DefDivPrecisionIncrement {
        dag_req.set_div_precision_increment(div_prec_incr as u32);
    }
    distsql::set_encode_type(&ctx.get_dist_sql_ctx(), &mut dag_req);
    dag_req
}

/// ConstructDAGReq constructs DAGRequest for physical plans
// go: ConstructDAGReq L2 (the session's settings are in dag_settings; nothing sees the request when building the executors fails, so their order does not matter)
pub fn construct_dag_req(
    ctx: &dyn SessionContext,
    plans: &[Plan],
    store_type: StoreType,
) -> Result<tipb::DagRequest, Error> {
    add_executors(ctx, dag_settings(ctx), plans, store_type)
}

// glue: the executors of Go's ConstructDAGReq
fn add_executors(
    ctx: &dyn SessionContext,
    mut dag_req: tipb::DagRequest,
    plans: &[Plan],
    store_type: StoreType,
) -> Result<tipb::DagRequest, Error> {
    let build_pb_ctx = ctx.get_build_pb_ctx()?;
    if store_type == TiFlash {
        let mut executors = construct_tree_based_dist_exec(&build_pb_ctx, &plans[0])?;
        dag_req.set_root_executor(executors.remove(0));
    } else {
        let executors = construct_list_based_dist_exec(&build_pb_ctx, plans)?;
        dag_req.set_executors(executors.into());
    }
    Ok(dag_req)
}

/// The DAG request of `plans` for TiKV with these output offsets: the one an earlier execution
/// of the same cached plan left in `slot` if it would be built the same way now, else a new one.
///
/// Go builds and marshals the request again for every execution. The plans in the slot's reader
/// differ between executions only in the scan ranges, so a request that carries no value (see
/// [`depends_on_columns_only`]) can differ only in what [`matches_session`] compares.
// glue: ConstructDAGReq plus the output offsets its callers add, with reuse for cached plans (not in Go)
pub fn construct_dag_req_for_reader(
    ctx: &dyn SessionContext,
    slot: &DagSlot,
    plans: &[Plan],
    output_offsets: Vec<u32>,
) -> Result<SharedDag, Error> {
    let mut settings = dag_settings(ctx);
    settings.set_output_offsets(output_offsets);
    if let Some(stored) = slot.get()
        && matches_session(stored, &settings, ctx.get_session_vars(), plans)
    {
        debug_assert_eq!(
            stored.encoded().ok(),
            SharedDag::from(add_executors(ctx, settings, plans, TiKV)?)
                .encoded()
                .ok(),
            "a stored DAG request differs from the one of this execution"
        );
        return Ok(stored.clone());
    }
    let dag = SharedDag::from(add_executors(ctx, settings, plans, TiKV)?);
    if depends_on_columns_only(&dag) {
        slot.fill(&dag);
    }
    Ok(dag)
}

/// Whether `stored` is the request for the session's present settings and scan ranges.
// glue: part of construct_dag_req_for_reader
fn matches_session(
    stored: &tipb::DagRequest,
    settings: &tipb::DagRequest,
    vars: &SessionVars,
    plans: &[Plan],
) -> bool {
    stored.get_time_zone_name() == settings.get_time_zone_name()
        && stored.get_time_zone_offset() == settings.get_time_zone_offset()
        && stored.get_collect_execution_summaries() == settings.get_collect_execution_summaries()
        && stored.get_flags() == settings.get_flags()
        && stored.has_div_precision_increment() == settings.has_div_precision_increment()
        && stored.get_div_precision_increment() == settings.get_div_precision_increment()
        && stored.get_encode_type() == settings.get_encode_type()
        && stored.get_output_offsets() == settings.get_output_offsets()
        && stored.get_executors().iter().all(|e| match e.get_tp() {
            ExecType::TypeTableScan => {
                e.get_tbl_scan().get_is_fast_scan() == vars.tiflash_fast_scan
            }
            // Whether every range is one unique key.
            ExecType::TypeIndexScan => plans
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
                .is_some_and(|is| {
                    e.get_idx_scan().get_unique() == check_cover_index(&is.index, &is.ranges)
                }),
            ExecType::TypeAggregation => {
                e.get_fine_grained_shuffle_batch_size()
                    == vars.tiflash_fine_grained_shuffle_batch_size
            }
            _ => true,
        })
}

/// Whether the executors of `dag` only name columns. A constant may be a parameter of the
/// statement or depend on the session, and whether a function may be pushed down can change
/// while the plan is cached; both are then built (and checked) for every execution, as in Go.
// glue: part of construct_dag_req_for_reader
fn depends_on_columns_only(dag: &tipb::DagRequest) -> bool {
    fn columns(exprs: &[tipb::Expr]) -> bool {
        exprs.iter().all(|e| e.get_tp() == ExprType::ColumnRef)
    }
    fn sort_columns(items: &[tipb::ByItem]) -> bool {
        items
            .iter()
            .all(|i| i.get_expr().get_tp() == ExprType::ColumnRef)
    }
    dag.get_executors().iter().enumerate().all(|(i, e)| {
        match e.get_tp() {
            // The default value of a column added later is converted with the session's settings.
            ExecType::TypeTableScan if i == 0 => {
                let scan = e.get_tbl_scan();
                scan.get_pushed_down_filter_conditions().is_empty()
                    && scan.get_columns().iter().all(|c| !c.has_default_val())
            }
            ExecType::TypeIndexScan => i == 0,
            ExecType::TypeLimit => {
                let limit = e.get_limit();
                sort_columns(limit.get_partition_by()) && columns(limit.get_truncate_key_expr())
            }
            ExecType::TypeTopN => {
                let top_n = e.get_top_n();
                sort_columns(top_n.get_order_by()) && sort_columns(top_n.get_partition_by())
            }
            ExecType::TypeProjection => columns(e.get_projection().get_exprs()),
            ExecType::TypeAggregation | ExecType::TypeStreamAgg => {
                let agg = e.get_aggregation();
                columns(agg.get_group_by())
                    && agg
                        .get_agg_func()
                        .iter()
                        .all(|f| !f.has_val() && columns(f.get_children()))
            }
            _ => false,
        }
    })
}

/// ConstructDAGReqForUnNatureOrderPlans constructs DAGRequest for physical plans.
/// The unNatureOrders map is used to set the ParentIdx of executors in DAGRequest.
/// `unNatureOrders` is a map with layout {childIndex => parentIndex} and contains the children
/// indexes whose parent is not the next one.
// go: ConstructDAGReqForUnNatureOrderPlans L1 [M-MAPORDER]
pub fn construct_dag_req_for_un_nature_order_plans(
    ctx: &dyn SessionContext,
    plans: &[Plan],
    un_nature_orders: &HashMap<isize, isize>,
    store_type: StoreType,
) -> Result<tipb::DagRequest, Error> {
    let mut dag_req = construct_dag_req(ctx, plans, store_type)?;

    for (&i, &j) in un_nature_orders {
        let parent_idx = j as u32;
        dag_req.mut_executors()[i as usize].set_parent_idx(parent_idx);
    }

    Ok(dag_req)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::constant::new_one;
    use tidb_expression::{Column, Expr, new_schema};
    use tidb_model::{AnyValue, ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::UnspecifiedLength;
    use tidb_planner::PhysicalPlan;
    use tidb_planner::core::physical_plans::{PhysicalLimit, PhysicalSelection, PhysicalTableScan};
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::adapter::tests::MockSession;

    fn column() -> Column {
        Column {
            id: 1,
            unique_id: 1,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        }
    }

    fn table(info: ColumnInfo) -> (Arc<TableInfo>, Arc<ColumnInfo>) {
        let info = Arc::new(info);
        let table = TableInfo {
            id: 42,
            columns: Some(vec![Arc::clone(&info)]),
            state: StatePublic,
            ..Default::default()
        };
        (Arc::new(table), info)
    }

    fn column_info() -> ColumnInfo {
        ColumnInfo {
            id: 1,
            name: CIStr::new("k"),
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..Default::default()
        }
    }

    fn table_scan(info: ColumnInfo) -> Plan {
        let (table, info) = table(info);
        let mut scan = PhysicalTableScan {
            table,
            columns: vec![info].into(),
            store_type: TiKV,
            ..Default::default()
        };
        scan.set_schema(new_schema(vec![Arc::new(column())]));
        Arc::new(scan)
    }

    fn unique_index_scan(ranges: Vec<Range>) -> Plan {
        let (table, info) = table(column_info());
        let index = IndexInfo {
            id: 1,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                length: UnspecifiedLength,
                ..Default::default()
            }]),
            unique: true,
            state: StatePublic,
            ..Default::default()
        };
        let mut scan = PhysicalIndexScan {
            table,
            index: Arc::new(index),
            columns: vec![info].into(),
            ranges,
            ..Default::default()
        };
        scan.set_schema(new_schema(vec![Arc::new(column())]));
        Arc::new(scan)
    }

    fn limit(count: u64) -> Plan {
        Arc::new(PhysicalLimit {
            count,
            ..Default::default()
        })
    }

    fn build(s: &MockSession, slot: &DagSlot, plans: &[Plan], offsets: &[u32]) -> SharedDag {
        construct_dag_req_for_reader(s, slot, plans, offsets.to_vec()).unwrap()
    }

    /// The stored request is used as long as a new one would have the same bytes, and only then.
    #[test]
    fn a_stored_request_follows_the_session_settings() {
        let plans = [table_scan(column_info()), limit(7)];
        let slot = DagSlot::default();
        let first = build(&MockSession::new(1), &slot, &plans, &[0]);
        assert!(slot.get().unwrap().ptr_eq(&first));
        assert!(build(&MockSession::new(2), &slot, &plans, &[0]).ptr_eq(&first));

        type Change = fn(&mut MockSession);
        let changes: [(&str, Change); 5] = [
            ("time zone", |s| {
                s.vars
                    .set_system_var("time_zone", "+05:30")
                    .expect("time_zone");
            }),
            ("division precision", |s| {
                s.vars
                    .set_system_var("div_precision_increment", "9")
                    .expect("div_precision_increment");
            }),
            ("push-down flags", |s| {
                s.vars.stmt_ctx_mut().in_select_stmt = true;
            }),
            ("execution summaries", |s| {
                s.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::new(
                    tidb_execdetails::execdetails::RuntimeStatsColl::default(),
                ));
            }),
            ("fast scan", |s| s.vars.tiflash_fast_scan = true),
        ];
        for (what, change) in changes {
            let mut s = MockSession::new(1);
            change(&mut s);
            let got = build(&s, &slot, &plans, &[0]);
            let fresh = build(&s, &DagSlot::default(), &plans, &[0]);
            assert_ne!(fresh.encoded().unwrap(), first.encoded().unwrap(), "{what}");
            assert_eq!(got.encoded().unwrap(), fresh.encoded().unwrap(), "{what}");
        }
        let other_offsets = build(&MockSession::new(1), &slot, &plans, &[0, 1]);
        assert_eq!(other_offsets.get_output_offsets(), &[0, 1]);
    }

    /// The unique flag of an index scan comes from the scan ranges, which differ between the
    /// executions of a cached plan.
    #[test]
    fn a_stored_index_request_follows_the_ranges() {
        let range = |v: Datum| Range {
            low_val: vec![v.clone()],
            high_val: vec![v],
            ..Default::default()
        };
        let s = MockSession::new(1);
        let slot = DagSlot::default();
        let unique = [unique_index_scan(vec![range(new_int_datum(1))])];
        let first = build(&s, &slot, &unique, &[0]);
        assert!(first.get_executors()[0].get_idx_scan().get_unique());
        let other_key = [unique_index_scan(vec![range(new_int_datum(2))])];
        assert!(build(&s, &slot, &other_key, &[0]).ptr_eq(&first));
        let null = [unique_index_scan(vec![range(Datum::default())])];
        let got = build(&s, &slot, &null, &[0]);
        assert!(!got.get_executors()[0].get_idx_scan().get_unique());
    }

    /// A request that carries a value is built for every execution.
    #[test]
    fn a_request_with_a_value_is_not_stored() {
        let s = MockSession::new(1);
        let filter: Plan = Arc::new(PhysicalSelection {
            conditions: vec![Arc::new(Expr::Constant(new_one()))].into(),
            ..Default::default()
        });
        let mut added_later = column_info();
        added_later.origin_default_value = AnyValue::GoString(b"5".to_vec());
        for plans in [
            vec![table_scan(column_info()), filter],
            vec![table_scan(added_later)],
        ] {
            let slot = DagSlot::default();
            let dag = build(&s, &slot, &plans, &[0]);
            assert_eq!(dag.get_executors().len(), plans.len());
            assert!(slot.get().is_none(), "{dag:?}");
        }
    }
}
