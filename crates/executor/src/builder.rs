//! go-file: pkg/executor/builder.go
//!
//! The executor builder: a physical plan to an executor tree. Part VS1-13 has the builder
//! itself and its dispatch (`build`); each `buildXxx` comes with its executor (VS1-12 point
//! get, VS1-34 table reader, VS1-35 selection / projection / limit / table dual, VS1-36 sort
//! / top-n) and is a boundary stub until then. VS1-36 adds `buildSort` / `buildTopN`.
//!
//! VS1-12 adds the point get (`buildPointGet` is in [`crate::point_get`], as in Go) and the
//! helpers of this file it uses: `NewRowDecoder`, the snapshot (`getSnapshot`,
//! `getSnapshotTS`), the temporary / cached table checks, the index usage reporter, the
//! replica read adjusters, `buildHandleColsForExec`.
//!
//! `build` is async: building a reader takes the statement's snapshot, and the transaction
//! provider may have to wait for the TSO to give it (`GetSnapshotWithStmtReadTS`); Go blocks
//! the goroutine there, here the session's task awaits (N3).

// Go identifiers for package constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::config;
use tidb_base::gostd::conv::f64_to_i64;
use tidb_base::kv::{TiFlash, TiKV};
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_util::new_column_swap_helper;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, is_all_first_row};
use tidb_expression::eval::RpnState;
use tidb_expression::evaluator::new_evaluator_suite;
use tidb_expression::expression::EvalState;
use tidb_expression::util::extract_cor_columns;
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_infoschema::table::column::{
    get_col_origin_default_value, get_col_origin_default_value_without_strict_sql_mode,
};
use tidb_infoschema::table::{
    ErrNoPartitionForGivenValue, PartitionedTable, PhysicalTable, TableRef,
};
use tidb_infoschema::tables::find_primary_index;
use tidb_kv::copr::StoreLabel;
use tidb_kv::key::{Handle, IntHandle, KeyRange};
use tidb_kv::kv::{CoprRequestAdjuster, Request, Snapshot};
use tidb_kv::option::{
    self as kvopt, ReplicaReadClosestAdaptive, ReplicaReadLeader, ReplicaReadMixed, ReplicaReadType,
};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{
    ColumnInfo, IndexColumn, TableCacheStatusDisable, TableInfo, TempTableLocal, TempTableNone,
};
use tidb_planner::PhysicalKind;
use tidb_planner::base::PhysicalPlan;
use tidb_planner::core::physical_plans::{
    BatchCop, Cop, PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader,
    PhysicalIndexScan, PhysicalLimit, PhysicalProjection, PhysicalSelection, PhysicalTableDual,
    PhysicalTableReader, PhysicalTableScan,
};
use tidb_planner::util::handle_cols::{HandleCols, new_common_handle_cols, new_int_handle_cols};
use tidb_sessionctx::distsql_ctx::DistSQLContext;
use tidb_sessionctx::exprctx::{ExprContext, ExprContextRef};
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::ranger::context::RangerContext;
use tidb_store::distsql::shared_dag::{DagSlot, SharedDag};
use tidb_store::distsql::{
    RequestBuilder, common_handle_ranges_to_kv_ranges,
    index_ranges_to_kv_ranges_with_interrupt_signal, table_handle_ranges_to_kv_ranges,
    table_handles_to_kv_ranges,
};
use tidb_tablecodec::rowcodec::decoder::{
    ChunkDecoder, ChunkDecoderMeta, DefDatumFn, new_chunk_decoder_with_meta,
};
use tidb_types::datum::Datum;
use tidb_types::field_type::new_field_type;
use tikv_client::proto::metapb;

use crate::adapter::TelemetryInfo;
use crate::distsql::{
    IndexLookUpExecutor, IndexReaderExecutor, get_physical_plan_ids,
    new_index_look_up_executor_context, new_index_reader_executor_context,
};
use crate::exec::ExecCtx;
use crate::explain::ExplainExec;
use crate::glue::{InfoSchemaRef, Plan, SessionContext};
use crate::index_merge::{IndexMergeReaderExecutor, new_index_merge_executor_context};
use crate::internal::builder::builder_utils::{
    construct_dag_req, construct_dag_req_for_reader, construct_dag_req_for_un_nature_order_plans,
};
use crate::internal::exec::executor::{
    self as exec, Executor, RetFieldTypes, new_base_executor, new_base_executor_v2,
    new_base_executor_v2_with_ret_types, new_base_executor_with_ret_types,
};
use crate::internal::exec::indexusage::IndexUsageReporter;
use crate::join::hash_join_v1::{HashJoinV1Exec, new_hash_join_v1_exec};
use crate::join::hash_join_v1_core::{BuildWorkerV1, HashJoinCtxV1, ProbeWorkerV1};
use crate::join::index_lookup_hash_join::{
    IndexNestedLoopHashJoin, new_index_nested_loop_hash_join,
};
use crate::join::index_lookup_join::{
    IndexJoinExecutorBuilder, IndexLookUpJoin, IndexLookUpJoinParts, new_index_look_up_join,
    yield_between_phases,
};
use crate::join::index_lookup_join_core::{
    IndexJoinLookUpContent, InnerCtx, OuterCtx, OuterFilterCtx,
};
use crate::join::index_lookup_merge_join::{
    IndexLookUpMergeJoin, IndexLookUpMergeJoinParts, InnerMergeCtx, OuterMergeCtx,
    new_index_look_up_merge_join,
};
use crate::join::joiner::{JoinerCtx, new_joiner};
use crate::join::merge_join::{MergeJoinExec, new_merge_join_exec};
use crate::join::merge_join_core::{MergeJoinCtx, new_merge_join_core, new_merge_join_table};
use crate::projection::{ProjectionExec, new_projection_executor_context};
use crate::select::{LimitExec, SelectionExec, TableDualExec, new_selection_executor_context};
use crate::simple::SimpleExec;
use crate::table_reader::{
    KvRangeBuilder, SelectResultHook, TableReaderExecutor, TableResultHandler,
    new_table_reader_executor_context, table_reader_schema_and_ret_types,
};
use tidb_base::terror;
use tidb_memory::tracker::Tracker;
use tidb_planner::core::common_plans::{Explain, Simple, replace_shuffle_tails_with_stubs};
use tidb_planner::core::index_join_path::ColWithCmpFuncManager;
use tidb_planner::core::physical_plans::{
    PartitionSplitterType, PhysicalHashAgg, PhysicalShuffle, PhysicalShuffleReceiverStub,
    PhysicalSort, PhysicalStreamAgg, PhysicalTopN, PhysicalWindow,
};
use tidb_planner::core::physical_plans::{
    PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin, PhysicalIndexMergeJoin,
    PhysicalMergeJoin,
};
use tidb_planner::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_planner::ranger::ranger::union_ranges;
use tidb_planner::util::byitem::ByItems;

use crate::aggfuncs;
use crate::aggregate::agg_hash_executor::new_hash_agg_exec;
use crate::aggregate::agg_stream_executor::new_stream_agg_exec;
use crate::aggregate::{HashAggExec, StreamAggExec};
use crate::internal::vecgroupchecker::vec_group_checker::new_vec_group_checker;
use crate::sortexec::SortExec;
use crate::sortexec::sort::new_sort_exec;
use crate::sortexec::topn::new_top_n_exec;

/// `placement.DCLabelKey` (`pkg/ddl/placement/common.go`): the store label of a zone.
const DCLabelKey: &str = "zone";

/// `CTEStorages` stores `resTbl`, `iterInTbl` (via [`crate::cteutil::CteStorageLease`]),
/// and the shared [`crate::cte::CteProducer`] for all `CTEExec` / `CTETableReaderExec`
/// referencing the same materialized CTE within one statement.
// Go type CTEStorages (a struct, so no `go:` marker): RAII CteStorageLease +
// Arc<AsyncMutex<CteProducer>> instead of the shared ResTbl / IterInTbl pointers.
struct CteStorages {
    lease: Arc<crate::cteutil::CteStorageLease>,
    producer: Option<Arc<tokio::sync::Mutex<crate::cte::CteProducer>>>,
}

/// executorBuilder builds an Executor from a Plan.
/// The InfoSchema must not change during execution.
///
/// Go keeps the session (`sctx`) in the builder; here the build functions take it (the
/// builder lives for one `build` call on the session's task).
pub struct ExecutorBuilder {
    pub is: Option<InfoSchemaRef>,
    /// err is set when there is error happened during Executor building process.
    pub err: Option<Error>,
    pub has_lock: bool,
    pub ti: Arc<TelemetryInfo>,
    /// isStaleness means whether this statement use stale read.
    pub is_staleness: bool,
    pub txn_scope: String,
    pub read_replica_scope: String,
    pub in_update_stmt: bool,
    pub in_delete_stmt: bool,
    pub in_insert_stmt: bool,
    pub in_select_lock_stmt: bool,
    /// forDataReaderBuilder indicates whether the builder is used by a dataReaderBuilder.
    pub for_data_reader_builder: bool,
    pub data_reader_ts: u64,
    /// Used when building MPPGather.
    pub encounter_union_scan: bool,
    /// Shared CTE storages indexed by `CTEClass.id_for_storage` during one build pass.
    cte_storage_map: HashMap<isize, CteStorages>,
    /// `PhysicalShuffleReceiverStub`s created by `build_shuffle` (keyed by `PhysicalShuffle.id()`),
    /// reused by `build_explain` (`EXPLAIN ANALYZE`) so rendered stub IDs match `RuntimeStatsColl`.
    shuffle_receiver_stubs: HashMap<i32, Vec<tidb_planner::PhysicalPlanRef>>,
}

// go: newExecutorBuilder L1 [M-GOCTX]
pub fn new_executor_builder(
    sctx: &dyn SessionContext,
    is: Option<InfoSchemaRef>,
    ti: Arc<TelemetryInfo>,
) -> ExecutorBuilder {
    ExecutorBuilder {
        is,
        ti,
        is_staleness: sctx.is_stmt_staleness(),
        txn_scope: sctx.get_txn_scope(),
        read_replica_scope: sctx.get_read_replica_scope(),
        err: None,
        has_lock: false,
        in_update_stmt: false,
        in_delete_stmt: false,
        in_insert_stmt: false,
        in_select_lock_stmt: false,
        for_data_reader_builder: false,
        data_reader_ts: 0,
        encounter_union_scan: false,
        cte_storage_map: HashMap::new(),
        shuffle_receiver_stubs: HashMap::new(),
    }
}

impl ExecutorBuilder {
    /// The executor of `p`; on failure `b.err` is set and `None` returned, as Go.
    ///
    /// Any `PhysicalKind` without an executor case (e.g., `PhysicalTableScan`, `PhysicalIndexScan`,
    /// `PhysicalLocalIndexLookUp`, `NominalSort`, `CTEDefinition`, `ScalarSubQuery`) falls into
    /// Go's `default` branch returning `ErrUnknownPlan("Unknown Plan %T", ...)`.
    ///
    /// The executors with children (VS1-34…VS1-36) build them recursively: such a call is
    /// boxed (`Box::pin(self.build(..))`), an async fn cannot recurse unboxed.
    // go: executorBuilder.build L2 (default branch formats Go type name `*core.<Type>` from PhysicalKind via go_unknown_plan_type_name instead of Go reflect %T; out-of-scope SHOW statements return blocked-by:X)
    pub async fn build(
        &mut self,
        sctx: &mut dyn SessionContext,
        p: Option<&Plan>,
    ) -> Option<Box<dyn Executor>> {
        // case nil: return nil
        let v = p?;
        // Go's `default` branch first returns a test mock's executor
        // (`testutil.MockPhysicalPlan`), whatever kind the mock reports.
        #[cfg(test)]
        if let Some(mp) = v
            .as_any()
            .downcast_ref::<crate::adapter::tests::MockPhysicalPlan>()
        {
            return Some(mp.get_executor());
        }
        #[cfg(any(test, feature = "test-util"))]
        if let Some(mp) = v
            .as_any()
            .downcast_ref::<crate::testutil::MockPhysicalPlan>()
            && mp.kind == PhysicalKind::TableReader
        {
            return Some(mp.get_executor());
        }
        if v.kind() == PhysicalKind::PointGet {
            // b.buildPointGet(v): `case *plannercore.PointGetPlan`.
            let Some(pg) = v.as_any().downcast_ref::<PointGetPlan>() else {
                // A plan whose kind is PointGet is a PointGetPlan (only a test mock is not).
                self.err = Some(Error::plain(
                    "a PointGet plan that is not a *core.PointGetPlan".to_owned(),
                ));
                return None;
            };
            return self.build_point_get(sctx, pg).await;
        }
        if v.kind() == PhysicalKind::BatchPointGet {
            // b.buildBatchPointGet(v): `case *plannercore.BatchPointGetPlan`.
            let Some(bpg) = v.as_any().downcast_ref::<BatchPointGetPlan>() else {
                // A plan whose kind is BatchPointGet is a BatchPointGetPlan (only a test mock
                // is not).
                self.err = Some(Error::plain(
                    "a BatchPointGet plan that is not a *core.BatchPointGetPlan".to_owned(),
                ));
                return None;
            };
            return self.build_batch_point_get(sctx, bpg).await;
        }
        if v.kind() == PhysicalKind::TableReader {
            // b.buildTableReader(v): `case *plannercore.PhysicalTableReader`.
            let Some(tr) = v.as_any().downcast_ref::<PhysicalTableReader>() else {
                self.err = Some(Error::plain(
                    "a TableReader plan that is not a *core.PhysicalTableReader".to_owned(),
                ));
                return None;
            };
            return self.build_table_reader(sctx, tr).await;
        }
        if v.kind() == PhysicalKind::IndexReader {
            // b.buildIndexReader(v): `case *plannercore.PhysicalIndexReader`.
            let Some(ir) = v.as_any().downcast_ref::<PhysicalIndexReader>() else {
                self.err = Some(Error::plain(
                    "an IndexReader plan that is not a *core.PhysicalIndexReader".to_owned(),
                ));
                return None;
            };
            return self
                .build_index_reader(sctx, ir)
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        if v.kind() == PhysicalKind::IndexLookUpReader {
            // b.buildIndexLookUpReader(v): `case *plannercore.PhysicalIndexLookUpReader`.
            let Some(ilu) = v.as_any().downcast_ref::<PhysicalIndexLookUpReader>() else {
                self.err = Some(Error::plain(
                    "an IndexLookUpReader plan that is not a *core.PhysicalIndexLookUpReader"
                        .to_owned(),
                ));
                return None;
            };
            return self
                .build_index_look_up_reader(sctx, ilu)
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        if v.kind() == PhysicalKind::IndexMergeReader {
            // b.buildIndexMergeReader(v): `case *plannercore.PhysicalIndexMergeReader`.
            let Some(im) = v.as_any().downcast_ref::<PhysicalIndexMergeReader>() else {
                self.err = Some(Error::plain(
                    "an IndexMergeReader plan that is not a *core.PhysicalIndexMergeReader"
                        .to_owned(),
                ));
                return None;
            };
            return self
                .build_index_merge_reader(sctx, im)
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        if v.kind() == PhysicalKind::Sort {
            // b.buildSort(v): `case *plannercore.PhysicalSort`.
            let Some(sort) = v.as_any().downcast_ref::<PhysicalSort>() else {
                self.err = Some(Error::plain(
                    "a Sort plan that is not a *core.PhysicalSort".to_owned(),
                ));
                return None;
            };
            return self.build_sort(sctx, sort).await;
        }
        if v.kind() == PhysicalKind::TopN {
            // b.buildTopN(v): `case *plannercore.PhysicalTopN`.
            let Some(top_n) = v.as_any().downcast_ref::<PhysicalTopN>() else {
                self.err = Some(Error::plain(
                    "a TopN plan that is not a *core.PhysicalTopN".to_owned(),
                ));
                return None;
            };
            return self.build_top_n(sctx, top_n).await;
        }
        if v.kind() == PhysicalKind::UnionAll {
            // b.buildUnionAll(v): `case *plannercore.PhysicalUnionAll`.
            let Some(union_all) = v
                .as_any()
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalUnionAll>()
            else {
                self.err = Some(Error::plain(
                    "a UnionAll plan that is not a *core.PhysicalUnionAll".to_owned(),
                ));
                return None;
            };
            return self.build_union_all(sctx, union_all).await;
        }
        if v.kind() == PhysicalKind::CTE {
            // b.buildCTE(v): `case *plannercore.PhysicalCTE`.
            let Some(cte) = v
                .as_any()
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalCTE>()
            else {
                self.err = Some(Error::plain(
                    "a CTE plan that is not a *core.PhysicalCTE".to_owned(),
                ));
                return None;
            };
            return self.build_cte(sctx, cte).await;
        }
        if v.kind() == PhysicalKind::CTETable {
            // b.buildCTETableReader(v): `case *plannercore.PhysicalCTETable`.
            let Some(cte_tbl) = v
                .as_any()
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalCTETable>()
            else {
                self.err = Some(Error::plain(
                    "a CTETable plan that is not a *core.PhysicalCTETable".to_owned(),
                ));
                return None;
            };
            return self.build_cte_table_reader(sctx, cte_tbl);
        }
        if v.kind() == PhysicalKind::HashAgg {
            // b.buildHashAgg(v): `case *plannercore.PhysicalHashAgg`.
            let Some(hash_agg) = v.as_any().downcast_ref::<PhysicalHashAgg>() else {
                self.err = Some(Error::plain(
                    "a HashAgg plan that is not a *core.PhysicalHashAgg".to_owned(),
                ));
                return None;
            };
            return self.build_hash_agg(sctx, hash_agg).await;
        }
        if v.kind() == PhysicalKind::StreamAgg {
            // b.buildStreamAgg(v): `case *plannercore.PhysicalStreamAgg`.
            let Some(stream_agg) = v.as_any().downcast_ref::<PhysicalStreamAgg>() else {
                self.err = Some(Error::plain(
                    "a StreamAgg plan that is not a *core.PhysicalStreamAgg".to_owned(),
                ));
                return None;
            };
            return self.build_stream_agg(sctx, stream_agg).await;
        }
        if v.kind() == PhysicalKind::HashJoin {
            // b.buildHashJoin(v): `case *plannercore.PhysicalHashJoin`.
            let Some(hj) = v.as_any().downcast_ref::<PhysicalHashJoin>() else {
                self.err = Some(Error::plain(
                    "a HashJoin plan that is not a *core.PhysicalHashJoin".to_owned(),
                ));
                return None;
            };
            return Box::pin(self.build_hash_join(sctx, hj)).await;
        }
        if v.kind() == PhysicalKind::MergeJoin {
            // b.buildMergeJoin(v): `case *plannercore.PhysicalMergeJoin`.
            let Some(mj) = v.as_any().downcast_ref::<PhysicalMergeJoin>() else {
                self.err = Some(Error::plain(
                    "a MergeJoin plan that is not a *core.PhysicalMergeJoin".to_owned(),
                ));
                return None;
            };
            return Box::pin(self.build_merge_join(sctx, mj))
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        if v.kind() == PhysicalKind::IndexJoin {
            // b.buildIndexLookUpJoin(v): `case *plannercore.PhysicalIndexJoin`.
            let Some(ij) = v.as_any().downcast_ref::<PhysicalIndexJoin>() else {
                self.err = Some(Error::plain(
                    "an IndexJoin plan that is not a *core.PhysicalIndexJoin".to_owned(),
                ));
                return None;
            };
            return Box::pin(self.build_index_look_up_join(sctx, ij))
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        if v.kind() == PhysicalKind::IndexHashJoin {
            // b.buildIndexNestedLoopHashJoin(v): `case *plannercore.PhysicalIndexHashJoin`.
            let Some(ij) = v.as_any().downcast_ref::<PhysicalIndexHashJoin>() else {
                self.err = Some(Error::plain(
                    "an IndexHashJoin plan that is not a *core.PhysicalIndexHashJoin".to_owned(),
                ));
                return None;
            };
            return Box::pin(self.build_index_nested_loop_hash_join(sctx, ij))
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        if v.kind() == PhysicalKind::IndexMergeJoin {
            // b.buildIndexLookUpMergeJoin(v): `case *plannercore.PhysicalIndexMergeJoin`.
            let Some(ij) = v.as_any().downcast_ref::<PhysicalIndexMergeJoin>() else {
                self.err = Some(Error::plain(
                    "an IndexMergeJoin plan that is not a *core.PhysicalIndexMergeJoin".to_owned(),
                ));
                return None;
            };
            return Box::pin(self.build_index_look_up_merge_join(sctx, ij))
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }
        match v.kind() {
            PhysicalKind::Limit => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalLimit>() {
                    return self.build_limit(sctx, v).await;
                }
            }
            PhysicalKind::Selection => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalSelection>() {
                    return self.build_selection(sctx, v).await;
                }
            }
            PhysicalKind::Projection => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalProjection>() {
                    return self.build_projection(sctx, v).await;
                }
            }
            PhysicalKind::TableDual => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalTableDual>() {
                    return self.build_table_dual(sctx, v);
                }
            }
            PhysicalKind::Simple => {
                if let Some(v) = v.as_any().downcast_ref::<Simple>() {
                    return self.build_simple(sctx, v);
                }
            }
            PhysicalKind::Set => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::Set>()
                {
                    return self.build_set(sctx, v);
                }
            }
            PhysicalKind::Prepare => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::Prepare>()
                {
                    return self.build_prepare(sctx, v);
                }
            }
            PhysicalKind::Deallocate => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::Deallocate>()
                {
                    return self.build_deallocate(sctx, v);
                }
            }
            PhysicalKind::DDL => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::DDL>()
                {
                    return self.build_ddl(sctx, v);
                }
            }
            PhysicalKind::Explain => {
                if let Some(v) = v.as_any().downcast_ref::<Explain>() {
                    return self.build_explain(sctx, v).await;
                }
            }
            PhysicalKind::MemTable => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalMemTable>()
                {
                    return match crate::memtable_reader::build_mem_table(sctx, v).await {
                        Ok(e) => Some(e),
                        Err(err) => {
                            self.err = Some(err);
                            None
                        }
                    };
                }
            }
            PhysicalKind::Show => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalShow>()
                {
                    if let Some(exec) = self.build_show(sctx, v).await {
                        return Some(exec);
                    }
                    if self.err.is_some() {
                        return None;
                    }
                }
            }
            PhysicalKind::ShowNextRowID => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::ShowNextRowID>()
                {
                    return self.build_show_next_row_id(sctx, v).await;
                }
            }
            PhysicalKind::Trace => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::Trace>()
                {
                    return self.build_trace(sctx, v);
                }
            }
            PhysicalKind::ShowDDL => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::ShowDDL>()
                {
                    return self.build_show_ddl(sctx, v).await;
                }
            }
            PhysicalKind::ShowDDLJobs => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalShowDDLJobs>()
                {
                    return self.build_show_ddl_jobs(sctx, v);
                }
            }
            PhysicalKind::ShowDDLJobQueries => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::ShowDDLJobQueries>()
                {
                    return self.build_show_ddl_job_queries(sctx, v);
                }
            }
            PhysicalKind::ShowDDLJobQueriesWithRange => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::ShowDDLJobQueriesWithRange>(
                ) {
                    return self.build_show_ddl_job_queries_with_range(sctx, v);
                }
            }
            PhysicalKind::AdminShowBDRRole => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::AdminShowBDRRole>()
                {
                    return self.build_admin_show_bdr_role(sctx, v);
                }
            }
            PhysicalKind::ShowSlow => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::ShowSlow>()
                {
                    return self.build_show_slow(sctx, v);
                }
            }
            PhysicalKind::ReloadExprPushdownBlacklist => {
                return Some(self.build_reload_expr_pushdown_blacklist(sctx, v.as_ref()));
            }
            PhysicalKind::ReloadOptRuleBlacklist => {
                return Some(self.build_reload_opt_rule_blacklist(sctx, v.as_ref()));
            }
            PhysicalKind::SQLBindPlan => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::SQLBindPlan>()
                {
                    return self.build_sql_bind_exec(sctx, v);
                }
            }
            PhysicalKind::Apply => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalApply>()
                {
                    return self.build_apply(sctx, v).await;
                }
            }
            PhysicalKind::MaxOneRow => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalMaxOneRow>()
                {
                    return self.build_max_one_row(sctx, v).await;
                }
            }
            PhysicalKind::UnionScan => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalUnionScan>()
                {
                    return Box::pin(self.build_union_scan_exec(sctx, v)).await;
                }
            }
            PhysicalKind::Window => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalWindow>() {
                    return self.build_window(sctx, v).await;
                }
            }
            PhysicalKind::Expand => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalExpand>()
                {
                    return self.build_expand(sctx, v).await;
                }
            }
            PhysicalKind::Shuffle => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalShuffle>() {
                    return Box::pin(self.build_shuffle(sctx, v))
                        .await
                        .map(|e| Box::new(e) as Box<dyn Executor>);
                }
            }
            PhysicalKind::ShuffleReceiverStub => {
                if let Some(v) = v.as_any().downcast_ref::<PhysicalShuffleReceiverStub>() {
                    return self
                        .build_shuffle_receiver_stub(v)
                        .map(|e| Box::new(e) as Box<dyn Executor>);
                }
            }
            PhysicalKind::TableSample => {
                if let Some(v) = v
                    .as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalTableSample>()
                {
                    return self
                        .build_table_sample(sctx, v)
                        .await
                        .map(|e| Box::new(e) as Box<dyn Executor>);
                }
            }
            _ => {}
        }
        match v.kind() {
            PhysicalKind::PointGet | PhysicalKind::BatchPointGet => unreachable!("built above"),
            PhysicalKind::Show
                if v.as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalShow>()
                    .is_some() =>
            {
                // glue: stub, blocked-by:X (out-of-scope SHOW statements: BRIE backups/restores, CREATE PROCEDURE)
                self.err = Some(blocked(
                    "X",
                    "out-of-scope SHOW statement (BRIE backups/restores, CREATE PROCEDURE)",
                ));
                None
            }
            // A plan of these kinds that is not their physical plan type (only a test mock):
            // Go's type switch takes the `default` branch.
            PhysicalKind::Limit
            | PhysicalKind::Selection
            | PhysicalKind::Projection
            | PhysicalKind::TableDual
            | PhysicalKind::Simple
            | PhysicalKind::Set
            | PhysicalKind::Prepare
            | PhysicalKind::Deallocate
            | PhysicalKind::DDL
            | PhysicalKind::ShowNextRowID
            | PhysicalKind::Trace
            | PhysicalKind::ShowDDL
            | PhysicalKind::ShowDDLJobs
            | PhysicalKind::ShowDDLJobQueries
            | PhysicalKind::ShowDDLJobQueriesWithRange
            | PhysicalKind::AdminShowBDRRole
            | PhysicalKind::ShowSlow
            | PhysicalKind::SQLBindPlan
            | PhysicalKind::Explain
            | PhysicalKind::MemTable
            | PhysicalKind::Show
            | PhysicalKind::Apply
            | PhysicalKind::TableSample
            | PhysicalKind::MaxOneRow => {
                self.err = Some(Error::plain(format!(
                    "a {:?} plan of another plan type",
                    v.kind()
                )));
                None
            }
            PhysicalKind::Sort
            | PhysicalKind::TopN
            | PhysicalKind::UnionAll
            | PhysicalKind::CTE
            | PhysicalKind::CTETable
            | PhysicalKind::HashAgg
            | PhysicalKind::StreamAgg
            | PhysicalKind::TableReader
            | PhysicalKind::IndexReader
            | PhysicalKind::IndexLookUpReader
            | PhysicalKind::IndexMergeReader
            | PhysicalKind::HashJoin
            | PhysicalKind::MergeJoin
            | PhysicalKind::IndexJoin
            | PhysicalKind::IndexHashJoin
            | PhysicalKind::IndexMergeJoin => {
                unreachable!("built above")
            }
            // Go `builder.go:335` default branch: plans never built directly as an executor
            // (`PhysicalTableScan`, `PhysicalIndexScan`, `PhysicalLocalIndexLookUp`,
            // `NominalSort`, `CTEDefinition`, `ScalarSubqueryEvalCtx`) return `ErrUnknownPlan`.
            other @ (PhysicalKind::TableScan
            | PhysicalKind::IndexScan
            | PhysicalKind::LocalIndexLookUp
            | PhysicalKind::NominalSort
            | PhysicalKind::CTEDefinition
            | PhysicalKind::ScalarSubQuery) => {
                self.err = Some(
                    tidb_base::dbterror::exeerrors::ErrUnknownPlan.gen_with_stack(
                        "Unknown Plan %T",
                        vec![tidb_base::gofmt::Arg::Stringer(
                            Vec::new(),
                            go_unknown_plan_type_name(other),
                        )],
                    ),
                );
                None
            }
            // `PhysicalKind` is `#[non_exhaustive]`: any future variant added without a
            // builder arm falls into Go `builder.go:335`'s default `ErrUnknownPlan` branch.
            other => {
                self.err = Some(
                    tidb_base::dbterror::exeerrors::ErrUnknownPlan.gen_with_stack(
                        "Unknown Plan %T",
                        vec![tidb_base::gofmt::Arg::go_string(
                            format!("*core.{other:?}").into_bytes(),
                        )],
                    ),
                );
                None
            }
        }
    }
}

/// Maps non-executable `PhysicalKind` variants to Go's `*core.<Type>` `%T` type name for
/// `ErrUnknownPlan` (`pkg/executor/builder.go:335`).
// glue: Go reflect %T type-name mapping for executorBuilder.build default ErrUnknownPlan
fn go_unknown_plan_type_name(kind: PhysicalKind) -> &'static str {
    match kind {
        PhysicalKind::TableScan => "*core.PhysicalTableScan",
        PhysicalKind::IndexScan => "*core.PhysicalIndexScan",
        PhysicalKind::LocalIndexLookUp => "*core.PhysicalLocalIndexLookUp",
        PhysicalKind::NominalSort => "*core.NominalSort",
        PhysicalKind::CTEDefinition => "*core.CTEDefinition",
        PhysicalKind::ScalarSubQuery => "*core.ScalarSubqueryEvalCtx",
        other => unreachable!("executable PhysicalKind reached unknown-plan helper: {other:?}"),
    }
}

impl ExecutorBuilder {
    /// The child's executor of a plan with one child (Go `b.build(v.Children()[0])`).
    // glue: the recursive build of an executor's child (boxed: an async fn cannot recurse)
    async fn build_child(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &dyn PhysicalPlan,
    ) -> Option<Box<dyn Executor>> {
        let child = v.children().first().cloned();
        Box::pin(self.build(sctx, child.as_ref())).await
    }

    /// `buildMaxOneRow` (`pkg/executor/builder.go:2701-2711`).
    // go: executorBuilder.buildMaxOneRow L1 [M-CTX]
    async fn build_max_one_row(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalMaxOneRow,
    ) -> Option<Box<dyn Executor>> {
        let child_exec = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        let child_exec = child_exec?;
        let vars = sctx.get_session_vars();
        let mut base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            vec![child_exec],
        );
        base.alloc.set_init_cap(2);
        base.alloc.set_max_chunk_size(2);
        Some(Box::new(crate::select::new_max_one_row_exec(base)))
    }

    // go: executorBuilder.buildWindow L1 [M-CTX]
    async fn build_window(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalWindow,
    ) -> Option<Box<dyn Executor>> {
        let child_exec = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        let child_exec = child_exec?;
        let window_has_decode = v
            .window_func_descs
            .iter()
            .any(|desc| crate::decode_sql_digests::exprs_have_decode_sql_digests(&desc.base.args));
        let (child_exec, window_prefetch) = crate::decode_sql_digests::maybe_wrap_single_child(
            &*sctx,
            child_exec,
            window_has_decode,
        );
        let killer = sctx.sql_killer();
        let vars = sctx.get_session_vars();
        let enable_vec = vars.enable_vectorized_expression;
        let enable_pipelined = vars.enable_pipelined_window_exec;
        let base = new_base_executor(
            vars,
            &killer,
            Some(v.schema().clone()),
            v.id() as isize,
            vec![child_exec],
        );

        let group_by_items: Vec<ExprRef> = v
            .partition_by
            .iter()
            .map(|item| Expr::Column(tidb_expression::Column::clone(&item.col)).into_ref())
            .collect();
        let order_by_cols: Vec<Arc<tidb_expression::Column>> = v
            .order_by
            .iter()
            .map(|item| Arc::clone(&item.col))
            .collect();
        let order_by_col_vals: Vec<tidb_expression::Column> =
            order_by_cols.iter().map(|c| (**c).clone()).collect();

        let mut expr_ctx = sctx.get_expr_ctx();
        if let Some(ref prefetch) = window_prefetch {
            expr_ctx = prefetch.armed_expr_ctx(expr_ctx);
        }
        let eval_ctx = expr_ctx.get_eval_ctx();
        let mut window_funcs = Vec::with_capacity(v.window_func_descs.len());
        let mut partial_results = Vec::with_capacity(v.window_func_descs.len());
        let base_result_col_idx = v.schema().len() - v.window_func_descs.len();
        for (i, desc) in v.window_func_descs.iter().enumerate() {
            let result_col_idx = base_result_col_idx + i;
            let agg_desc = match tidb_expression::aggregation::new_agg_func_desc_for_window_func(
                &*expr_ctx, desc, false,
            ) {
                Ok(d) => d,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };
            let agg = match aggfuncs::build_window_functions(
                &*expr_ctx,
                &agg_desc,
                result_col_idx as isize,
                &order_by_col_vals,
            ) {
                Ok(Some(f)) => f,
                Ok(None) => {
                    self.err = Some(Error::plain(format!(
                        "unsupported window function: {}",
                        desc.base.name
                    )));
                    return None;
                }
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };
            let pr = agg.alloc_partial_result();
            window_funcs.push(agg);
            partial_results.push(pr);
        }

        let group_checker =
            new_vec_group_checker(Arc::clone(&eval_ctx), enable_vec, group_by_items);

        if enable_pipelined {
            let (mut start, mut end, is_range_frame, expected_cmp_result, ob_cols) = match &v.frame
            {
                None => (
                    tidb_planner::logicalop::FrameBound {
                        tp: tidb_parser::ast::BoundType::Preceding,
                        unbounded: true,
                        ..tidb_planner::logicalop::FrameBound::default()
                    },
                    tidb_planner::logicalop::FrameBound {
                        tp: tidb_parser::ast::BoundType::Following,
                        unbounded: true,
                        ..tidb_planner::logicalop::FrameBound::default()
                    },
                    false,
                    0,
                    Vec::new(),
                ),
                Some(frame) => {
                    let start = frame
                        .start
                        .as_ref()
                        .map(tidb_planner::logicalop::FrameBound::clone_bound)
                        .unwrap_or_default();
                    let end = frame
                        .end
                        .as_ref()
                        .map(tidb_planner::logicalop::FrameBound::clone_bound)
                        .unwrap_or_default();
                    if frame.tp == tidb_parser::ast::FrameType::Ranges {
                        let cmp_result = if !v.order_by.is_empty() && v.order_by[0].desc {
                            1
                        } else {
                            -1
                        };
                        (start, end, true, cmp_result, order_by_cols)
                    } else {
                        (start, end, false, 0, Vec::new())
                    }
                }
            };
            if is_range_frame {
                if let Err(err) = start.update_compare_cols(&*expr_ctx, &ob_cols) {
                    self.err = Some(err);
                    return None;
                }
                if let Err(err) = end.update_compare_cols(&*expr_ctx, &ob_cols) {
                    self.err = Some(err);
                    return None;
                }
            }
            return Some(Box::new(crate::pipelined_window::PipelinedWindowExec::new(
                base,
                group_checker,
                v.window_func_descs.len(),
                window_funcs,
                partial_results,
                start,
                end,
                ob_cols,
                expected_cmp_result,
                is_range_frame,
                eval_ctx,
            )));
        }

        let processor = match &v.frame {
            None => crate::window::WindowProcessor::Agg(crate::window::AggWindowProcessor {
                window_funcs,
                partial_results,
            }),
            Some(frame) if frame.tp == tidb_parser::ast::FrameType::Rows => {
                crate::window::WindowProcessor::RowFrame(crate::window::RowFrameWindowProcessor {
                    window_funcs,
                    partial_results,
                    start: frame
                        .start
                        .as_ref()
                        .map(tidb_planner::logicalop::FrameBound::clone_bound)
                        .unwrap_or_default(),
                    end: frame
                        .end
                        .as_ref()
                        .map(tidb_planner::logicalop::FrameBound::clone_bound)
                        .unwrap_or_default(),
                    cur_row_idx: 0,
                })
            }
            Some(frame) => {
                let cmp_result = if !v.order_by.is_empty() && v.order_by[0].desc {
                    1
                } else {
                    -1
                };
                let mut start = frame
                    .start
                    .as_ref()
                    .map(tidb_planner::logicalop::FrameBound::clone_bound)
                    .unwrap_or_default();
                let mut end = frame
                    .end
                    .as_ref()
                    .map(tidb_planner::logicalop::FrameBound::clone_bound)
                    .unwrap_or_default();
                if let Err(err) = start.update_compare_cols(&*expr_ctx, &order_by_cols) {
                    self.err = Some(err);
                    return None;
                }
                if let Err(err) = end.update_compare_cols(&*expr_ctx, &order_by_cols) {
                    self.err = Some(err);
                    return None;
                }
                crate::window::WindowProcessor::RangeFrame(
                    crate::window::RangeFrameWindowProcessor {
                        window_funcs,
                        partial_results,
                        start,
                        end,
                        cur_row_idx: 0,
                        last_start_offset: 0,
                        last_end_offset: 0,
                        order_by_cols,
                        expected_cmp_result: cmp_result,
                    },
                )
            }
        };

        Some(Box::new(crate::window::WindowExec::new(
            base,
            group_checker,
            v.window_func_descs.len(),
            processor,
            eval_ctx,
        )))
    }

    // go: executorBuilder.buildShuffle L1 [M-CTX, M-PLAN]
    async fn build_shuffle(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalShuffle,
    ) -> Option<crate::shuffle::ShuffleExec> {
        let killer = sctx.sql_killer();
        let vars = sctx.get_session_vars();
        let stmt_runtime_stats_coll = vars.stmt_ctx().runtime_stats_coll.as_ref().map(Arc::clone);
        let enable_vec = vars.enable_vectorized_expression;
        let err_ctx = vars.stmt_ctx().err_ctx();
        let loc = vars.stmt_ctx().time_zone();
        let base = new_base_executor(
            vars,
            &killer,
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        let concurrency = v.concurrency.max(1);
        let shuffle_has_decode = v
            .by_item_arrays
            .iter()
            .any(|items| crate::decode_sql_digests::exprs_have_decode_sql_digests(items));
        let shuffle_prefetch = if shuffle_has_decode {
            crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_session(
                &*sctx,
                crate::decode_sql_digests::TriggerCondition::Any,
            )
        } else {
            None
        };
        let mut eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref prefetch) = shuffle_prefetch {
            eval_ctx = prefetch.armed_eval_ctx(eval_ctx);
        }

        // 1. Initialize the splitters.
        let mut splitters = Vec::with_capacity(v.by_item_arrays.len());
        match v.splitter_type {
            PartitionSplitterType::PartitionHashSplitterType => {
                for by_items in &v.by_item_arrays {
                    splitters.push(crate::shuffle::PartitionSplitter::Hash(
                        crate::shuffle::build_partition_hash_splitter(
                            concurrency,
                            by_items.clone(),
                            Arc::clone(&eval_ctx),
                            err_ctx.clone(),
                            Arc::clone(&loc),
                            enable_vec,
                        ),
                    ));
                }
            }
            PartitionSplitterType::PartitionRangeSplitterType => {
                for by_items in &v.by_item_arrays {
                    splitters.push(crate::shuffle::PartitionSplitter::Range(
                        crate::shuffle::build_partition_range_splitter(
                            Arc::clone(&eval_ctx),
                            enable_vec,
                            concurrency,
                            by_items.clone(),
                        ),
                    ));
                }
            }
        }

        // 2. Initialize the data sources (build the data sources from physical plan to executors).
        let mut data_sources = Vec::with_capacity(v.data_sources.len());
        for ds in &v.data_sources {
            let exec = Box::pin(self.build(sctx, Some(ds))).await;
            if self.err.is_some() {
                return None;
            }
            let mut exec = exec?;
            if let Some(ref prefetch) = shuffle_prefetch {
                exec = crate::decode_sql_digests::wrap_child_with_prefetch(
                    exec,
                    Arc::clone(prefetch),
                    0,
                    sctx.get_session_vars(),
                    &killer,
                );
            }
            data_sources.push(exec);
        }

        // 3. Initialize the workers.
        let head = Arc::clone(&v.children()[0]);
        let stubs: Vec<PhysicalShuffleReceiverStub> = {
            let parts = sctx.get_plan_ctx();
            let plan_ctx = parts.into_plan_ctx(sctx.get_session_vars_mut());
            v.data_sources
                .iter()
                .map(|ds| {
                    let mut stub = PhysicalShuffleReceiverStub {
                        data_source: Some(Arc::clone(ds)),
                        ..PhysicalShuffleReceiverStub::default()
                    }
                    .init(
                        &plan_ctx,
                        ds.stats_info().map(Arc::clone),
                        ds.query_block_offset(),
                        Vec::new(),
                    );
                    stub.set_schema(ds.schema().clone());
                    stub
                })
                .collect()
        };
        // Save stubs (without receiver handles) for `build_explain` (`EXPLAIN ANALYZE`) so the
        // rendered `ShuffleReceiver_<id>` row uses the exact stub IDs recorded in RuntimeStatsColl.
        self.shuffle_receiver_stubs.insert(
            v.id(),
            stubs
                .iter()
                .map(|s| Arc::new(s.clone()) as tidb_planner::PhysicalPlanRef)
                .collect(),
        );

        let mut workers = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let mut receiver_slots = Vec::with_capacity(v.data_sources.len());
            let mut tail_to_stub: HashMap<i32, tidb_planner::PhysicalPlanRef> =
                HashMap::with_capacity(v.data_sources.len());
            let vars = sctx.get_session_vars();
            for (j, ds) in v.data_sources.iter().enumerate() {
                let slot: crate::shuffle::ReceiverChannelSlot =
                    Arc::new(parking_lot::Mutex::new(None));
                let recv_base = new_base_executor(
                    vars,
                    &killer,
                    Some(ds.schema().clone()),
                    stubs[j].id() as isize,
                    Vec::new(),
                );
                let recv_exec =
                    crate::shuffle::ShuffleReceiverExec::new(recv_base, Arc::clone(&slot));
                let mut worker_stub = stubs[j].clone();
                worker_stub.receiver = Some(Arc::new(parking_lot::Mutex::new(Some(recv_exec))));
                tail_to_stub.insert(
                    v.tails[j].id(),
                    Arc::new(worker_stub) as tidb_planner::PhysicalPlanRef,
                );
                receiver_slots.push(slot);
            }
            let mut worker_head = Arc::clone(&head);
            replace_shuffle_tails_with_stubs(&mut worker_head, &tail_to_stub);
            let child_exec = Box::pin(self.build(sctx, Some(&worker_head))).await;
            if self.err.is_some() {
                return None;
            }
            workers.push(crate::shuffle::ShuffleWorker::new(
                child_exec?,
                receiver_slots,
            ));
        }

        Some(crate::shuffle::ShuffleExec::new(
            base,
            concurrency,
            splitters,
            data_sources,
            workers,
            stmt_runtime_stats_coll,
        ))
    }

    // go: executorBuilder.buildShuffleReceiverStub L1 [M-PLAN]
    fn build_shuffle_receiver_stub(
        &mut self,
        v: &PhysicalShuffleReceiverStub,
    ) -> Option<crate::shuffle::ShuffleReceiverExec> {
        let Some(handle) = v.receiver.as_ref() else {
            self.err = Some(Error::plain(
                "PhysicalShuffleReceiverStub missing receiver handle".to_owned(),
            ));
            return None;
        };
        let Some(slot) = handle
            .downcast_ref::<parking_lot::Mutex<Option<crate::shuffle::ShuffleReceiverExec>>>()
        else {
            self.err = Some(Error::plain(
                "PhysicalShuffleReceiverStub receiver has unexpected type".to_owned(),
            ));
            return None;
        };
        let Some(exec) = slot.lock().take() else {
            self.err = Some(Error::plain(
                "PhysicalShuffleReceiverStub receiver already consumed".to_owned(),
            ));
            return None;
        };
        Some(exec)
    }

    /// `buildApply` (`pkg/executor/builder.go:2607-2699`).
    // go: executorBuilder.buildApply L2 (immutable PhysicalApply per Rule 9: computes outer_schema locally instead of mutating v.OuterSchema)
    async fn build_apply(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalApply,
    ) -> Option<Box<dyn Executor>> {
        let inner_idx = v.inner_child_idx as usize;
        let (inner_plan, outer_plan) = if inner_idx == 0 {
            (&v.children()[0], &v.children()[1])
        } else {
            (&v.children()[1], &v.children()[0])
        };
        let outer_schema =
            tidb_planner::util::coreusage::extract_cor_columns_by_schema4_physical_plan(
                inner_plan.as_ref(),
                outer_plan.schema(),
            );
        let left_child = Box::pin(self.build(sctx, v.children().first())).await;
        if self.err.is_some() {
            return None;
        }
        let left_child = left_child?;
        let right_child = Box::pin(self.build(sctx, v.children().get(1))).await;
        if self.err.is_some() {
            return None;
        }
        let right_child = right_child?;

        let mut other_conditions = Vec::with_capacity(
            v.equal_conditions.len() + v.na_equal_conditions.len() + v.other_conditions.len(),
        );
        other_conditions.extend(v.equal_conditions.iter().cloned());
        other_conditions.extend(v.na_equal_conditions.iter().cloned());
        other_conditions.extend(v.other_conditions.iter().cloned());

        let default_values = if v.default_values.is_empty() {
            vec![tidb_types::datum::Datum::default(); v.children()[inner_idx].schema().len()]
        } else {
            v.default_values.clone()
        };

        let left_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(left_child.as_ref())
            .iter()
            .map(|ft| (**ft).clone())
            .collect();
        let right_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(right_child.as_ref())
            .iter()
            .map(|ft| (**ft).clone())
            .collect();
        let (mut outer_exec, mut inner_exec, outer_filter, inner_filter) = if inner_idx == 0 {
            (
                right_child,
                left_child,
                v.right_conditions.clone(),
                v.left_conditions.clone(),
            )
        } else {
            (
                left_child,
                right_child,
                v.left_conditions.clone(),
                v.right_conditions.clone(),
            )
        };
        let outer_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&outer_filter);
        let inner_or_other_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&inner_filter)
                || crate::decode_sql_digests::exprs_have_decode_sql_digests(&other_conditions);
        let (apply_prefetch, apply_inner_prefetch) = if outer_has_decode {
            let (wrapped_outer, prefetch) =
                crate::decode_sql_digests::maybe_wrap_single_child(&*sctx, outer_exec, true);
            outer_exec = wrapped_outer;
            (prefetch, None)
        } else if inner_or_other_has_decode {
            let prefetch = crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_session(
                &*sctx,
                crate::decode_sql_digests::TriggerCondition::Both,
            );
            if let Some(ref p) = prefetch {
                let killer = sctx.sql_killer();
                let vars = sctx.get_session_vars();
                outer_exec = crate::decode_sql_digests::wrap_child_with_prefetch(
                    outer_exec,
                    Arc::clone(p),
                    0,
                    vars,
                    &killer,
                );
                inner_exec = crate::decode_sql_digests::wrap_child_with_prefetch(
                    inner_exec,
                    Arc::clone(p),
                    1,
                    vars,
                    &killer,
                );
            }
            (prefetch.clone(), prefetch)
        } else {
            (None, None)
        };

        let vars = sctx.get_session_vars();
        let sc = vars.stmt_ctx();
        let mut apply_eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref p) = apply_prefetch {
            apply_eval_ctx = p.armed_eval_ctx(apply_eval_ctx);
        }
        let joiner_ctx = JoinerCtx {
            eval_ctx: Arc::clone(&apply_eval_ctx),
            enable_vectorized_expression: vars.enable_vectorized_expression,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
        };
        let apply_ctx = crate::join::apply_join_core::ApplyExecCtx {
            eval_ctx: apply_eval_ctx,
            enable_vectorized_expression: vars.enable_vectorized_expression,
            mem_quota_apply_cache: vars.mem_quota_apply_cache,
            stmt_mem_tracker: sc.mem_tracker.clone(),
            stmt_runtime_stats_coll: sc.runtime_stats_coll.clone(),
        };
        let tuple_joiner = match new_joiner(
            &joiner_ctx,
            v.join_type,
            inner_idx == 0,
            &default_values,
            other_conditions.clone(),
            &left_types,
            &right_types,
            None,
            false,
        ) {
            Ok(j) => j,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };

        let is_outer = v.join_type != JoinType::InnerJoin;
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::NestedLoopApply);

        // Try parallel mode when concurrency > 1; fall back to serial on any clone/build failure.
        if v.concurrency > 1 {
            let mut workers = Vec::with_capacity(v.concurrency);
            let mut parallel_ok = true;
            for _ in 0..v.concurrency {
                let Ok(cloned_inner_plan) =
                    tidb_planner::core::physical_plans::safe_clone(inner_plan.as_ref())
                else {
                    self.err = None;
                    parallel_ok = false;
                    break;
                };
                let cor_col =
                    tidb_planner::util::coreusage::extract_cor_columns_by_schema4_physical_plan(
                        cloned_inner_plan.as_ref(),
                        outer_plan.schema(),
                    );
                let cloned_inner_exec = Box::pin(self.build(sctx, Some(&cloned_inner_plan))).await;
                if self.err.is_some() || cloned_inner_exec.is_none() {
                    self.err = None;
                    parallel_ok = false;
                    break;
                }
                let Ok(worker_joiner) = new_joiner(
                    &joiner_ctx,
                    v.join_type,
                    inner_idx == 0,
                    &default_values,
                    other_conditions.clone(),
                    &left_types,
                    &right_types,
                    None,
                    false,
                ) else {
                    self.err = None;
                    parallel_ok = false;
                    break;
                };
                let mut worker_inner_exec = cloned_inner_exec.expect("checked Some");
                if let Some(ref p) = apply_inner_prefetch {
                    let killer = sctx.sql_killer();
                    worker_inner_exec = crate::decode_sql_digests::wrap_child_with_prefetch(
                        worker_inner_exec,
                        Arc::clone(p),
                        1,
                        sctx.get_session_vars(),
                        &killer,
                    );
                }
                workers.push(crate::join::parallel_apply::ParallelApplyInnerWorker::new(
                    worker_inner_exec,
                    worker_joiner,
                    inner_filter.clone(),
                    cor_col,
                ));
            }
            if parallel_ok {
                let vars = sctx.get_session_vars();
                let base = new_base_executor_v2(
                    vars,
                    &sctx.sql_killer(),
                    Some(v.schema().clone()),
                    v.id() as isize,
                    vec![outer_exec],
                );
                return Some(Box::new(
                    crate::join::parallel_apply::new_parallel_nested_loop_apply_exec(
                        crate::join::parallel_apply::ParallelNestedLoopApplyParts {
                            base,
                            ctx: apply_ctx,
                            outer_filter,
                            outer: is_outer,
                            inner_workers: workers,
                            use_cache: v.can_use_cache,
                        },
                    ),
                ));
            }
        }

        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            vec![outer_exec, inner_exec],
        );
        Some(Box::new(
            crate::join::apply_join::new_nested_loop_apply_exec(
                crate::join::apply_join::NestedLoopApplyParts {
                    base,
                    ctx: apply_ctx,
                    inner_filter,
                    outer_filter,
                    joiner: tuple_joiner,
                    can_use_cache: v.can_use_cache,
                    outer_schema,
                    outer: is_outer,
                },
            ),
        ))
    }

    // go: executorBuilder.buildSet L1
    fn build_set(
        &mut self,
        sctx: &dyn SessionContext,
        v: &tidb_planner::core::common_plans::Set,
    ) -> Option<Box<dyn Executor>> {
        let vars = sctx.get_session_vars();
        let base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::set::SetExecutor::new(
            base,
            v.var_assigns.clone(),
        )))
    }

    // go: executorBuilder.buildPrepare L1
    fn build_prepare(
        &mut self,
        sctx: &dyn SessionContext,
        v: &tidb_planner::core::common_plans::Prepare,
    ) -> Option<Box<dyn Executor>> {
        let vars = sctx.get_session_vars();
        let mut base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        base.base
            .alloc
            .set_init_cap(tidb_chunk::chunk::ZeroCapacity as isize);
        Some(Box::new(
            crate::prepared::new_prepare_exec_bytes(v.sql_text.as_bytes().to_vec(), false)
                .with_base(base)
                .with_name(&v.name),
        ))
    }

    // go: executorBuilder.buildDeallocate L1
    fn build_deallocate(
        &mut self,
        sctx: &dyn SessionContext,
        v: &tidb_planner::core::common_plans::Deallocate,
    ) -> Option<Box<dyn Executor>> {
        let vars = sctx.get_session_vars();
        let mut base =
            new_base_executor(vars, &sctx.sql_killer(), None, v.id() as isize, Vec::new());
        base.base
            .alloc
            .set_init_cap(tidb_chunk::chunk::ZeroCapacity as isize);
        Some(Box::new(crate::prepared::DeallocateExec::new(
            base,
            v.name.clone(),
        )))
    }

    // go: executorBuilder.buildDDL L2 (constructs DDLExec for session-only hypothetical index DDL)
    fn build_ddl(
        &mut self,
        sctx: &dyn SessionContext,
        v: &tidb_planner::core::common_plans::DDL,
    ) -> Option<Box<dyn Executor>> {
        let vars = sctx.get_session_vars();
        let base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::ddl::DDLExec::new(
            base,
            v.stmt.clone(),
            self.is.clone(),
        )))
    }

    // go: executorBuilder.buildSimple L2 (constructs SimpleExec for KILL, BEGIN, COMMIT, ROLLBACK, USE; ACL/BRIE/Flush remain on their paths)
    fn build_simple(&mut self, sctx: &dyn SessionContext, v: &Simple) -> Option<Box<dyn Executor>> {
        let vars = sctx.get_session_vars();
        let base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        let source_addr = String::new();
        Some(Box::new(SimpleExec::new(
            base,
            v.stmt.clone(),
            self.is.clone(),
            v.stale_txn_start_ts,
            v.is_from_remote,
            sctx.session_manager(),
            vars.connection_id,
            source_addr,
        )))
    }

    // go: executorBuilder.buildShowNextRowID L2 (preflights allocator read support before Executor::open)
    async fn build_show_next_row_id(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::ShowNextRowID,
    ) -> Option<Box<dyn Executor>> {
        let is = sctx
            .get_domain_info_schema()
            .or_else(|| self.is.as_ref().map(Arc::clone));
        if let Some(ref is) = is {
            match is
                .table_by_name(
                    tidb_infoschema::infoschema_v2::Ctx::background(),
                    &v.table_schema,
                    &v.table_name,
                )
                .await
            {
                Ok(tbl) => {
                    if let Err(err) =
                        crate::show_next_row_id::check_show_next_row_id_supported(tbl.as_ref())
                    {
                        self.err = Some(err);
                        return None;
                    }
                }
                Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                    self.err = Some(err);
                    return None;
                }
                Err(_) => {}
            }
        }
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::show_next_row_id::ShowNextRowIDExec::new(
            base,
            v.table_schema.clone(),
            v.table_name.clone(),
            is,
        )))
    }

    // go: executorBuilder.buildShowDDL L2 (uses Domain::fetch_ddl_owner_info + fresh-TSO KV snapshot instead of GetSysSession, N2)
    async fn build_show_ddl(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::ShowDDL,
    ) -> Option<Box<dyn Executor>> {
        let (ddl_owner_id, owner_address, self_id) = match sctx.fetch_ddl_owner_info().await {
            Ok(info) => info,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        let is = sctx
            .get_domain_info_schema()
            .or_else(|| self.is.as_ref().map(Arc::clone));
        let store = sctx.get_store();
        let (schema_ver, jobs) = if let Some(store) = store {
            let ver = match store
                .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
                .await
            {
                Ok(v) => v,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };
            let snap: Arc<dyn tidb_kv::kv::Snapshot> = store.get_snapshot(ver);
            snap.set_option(tidb_kv::option::RequestSourceInternal, Box::new(true));
            snap.set_option(
                tidb_kv::option::RequestSourceType,
                Box::new(tidb_kv::option::InternalTxnDDL.to_owned()),
            );
            let jobs = if let Some(ref is) = is {
                match crate::show_ddl_jobs::load_ddl_info_jobs(snap.as_ref(), is.as_ref()).await {
                    Ok(j) => j,
                    Err(err) => {
                        self.err = Some(err);
                        return None;
                    }
                }
            } else {
                Vec::new()
            };
            let schema_ver = match tidb_infoschema::meta::new_reader(snap)
                .get_schema_version_with_non_empty_diff()
                .await
            {
                Ok(sv) => sv,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };
            (schema_ver, jobs)
        } else {
            let sv = is.as_ref().map_or(0, |is| is.schema_meta_version());
            (sv, Vec::new())
        };
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::show_ddl::ShowDDLExec::new(
            base,
            schema_ver,
            ddl_owner_id,
            owner_address,
            jobs,
            self_id,
        )))
    }

    // go: executorBuilder.buildShowDDLJobs L2 (passes store + InfoSchema directly for fresh-TSO snapshot, N2)
    fn build_show_ddl_jobs(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalShowDDLJobs,
    ) -> Option<Box<dyn Executor>> {
        let is = sctx
            .get_domain_info_schema()
            .or_else(|| self.is.as_ref().map(Arc::clone));
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let loc = vars.location();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::show_ddl_jobs::ShowDDLJobsExec::new(
            base,
            v.job_number,
            is,
            store,
            loc,
        )))
    }

    // go: executorBuilder.buildShowDDLJobQueries L2 (passes store + InfoSchema directly for fresh-TSO snapshot, N2)
    fn build_show_ddl_job_queries(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::ShowDDLJobQueries,
    ) -> Option<Box<dyn Executor>> {
        let is = sctx
            .get_domain_info_schema()
            .or_else(|| self.is.as_ref().map(Arc::clone));
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(
            crate::show_ddl_job_queries::ShowDDLJobQueriesExec::new(
                base,
                store,
                is,
                v.job_ids.clone(),
            ),
        ))
    }

    // go: executorBuilder.buildShowDDLJobQueriesWithRange L2 (passes store + InfoSchema directly for fresh-TSO snapshot, N2)
    fn build_show_ddl_job_queries_with_range(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::ShowDDLJobQueriesWithRange,
    ) -> Option<Box<dyn Executor>> {
        let is = sctx
            .get_domain_info_schema()
            .or_else(|| self.is.as_ref().map(Arc::clone));
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(
            crate::show_ddl_job_queries::ShowDDLJobQueriesWithRangeExec::new(
                base, store, is, v.offset, v.limit,
            ),
        ))
    }

    // go: executorBuilder.buildAdminShowBDRRole L2 (passes store directly for fresh-TSO snapshot, N2)
    fn build_admin_show_bdr_role(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::AdminShowBDRRole,
    ) -> Option<Box<dyn Executor>> {
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::show_bdr_role::AdminShowBDRRoleExec::new(
            base, store,
        )))
    }

    // go: executorBuilder.buildReloadExprPushdownBlacklist L1
    fn build_reload_expr_pushdown_blacklist(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &dyn PhysicalPlan,
    ) -> Box<dyn Executor> {
        let exec = sctx.get_restricted_sql_executor();
        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            None,
            v.id() as isize,
            Vec::new(),
        );
        Box::new(
            crate::reload_expr_pushdown_blacklist::ReloadExprPushdownBlacklistExec::new(base, exec),
        )
    }

    // go: executorBuilder.buildReloadOptRuleBlacklist L1
    fn build_reload_opt_rule_blacklist(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &dyn PhysicalPlan,
    ) -> Box<dyn Executor> {
        let exec = sctx.get_restricted_sql_executor();
        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            None,
            v.id() as isize,
            Vec::new(),
        );
        Box::new(crate::opt_rule_blacklist::ReloadOptRuleBlacklistExec::new(
            base, exec,
        ))
    }

    // go: executorBuilder.buildSQLBindExec L1
    fn build_sql_bind_exec(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::SQLBindPlan,
    ) -> Option<Box<dyn Executor>> {
        let domain = sctx.get_domain();
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::bind::SQLBindExec::new(
            base,
            v.is_global,
            v.sql_bind_op,
            v.details.clone(),
            domain,
        )))
    }

    // go: executorBuilder.buildShowSlow L1
    fn build_show_slow(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::ShowSlow,
    ) -> Option<Box<dyn Executor>> {
        let domain_accessor = sctx.domain_accessor();
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::show_slow_queries::ShowSlowExec::new(
            base,
            v.show_slow,
            domain_accessor,
        )))
    }

    // go: executorBuilder.buildShow L2 (unported ShowStmtType variants and unported table dependencies stop here before Executor::open)
    async fn build_show(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalShow,
    ) -> Option<Box<dyn Executor>> {
        use tidb_parser::ast::ShowStmtType as T;
        if !matches!(
            v.contents.tp,
            T::CreateTable
                | T::CreateView
                | T::CreateSequence
                | T::CreateDatabase
                | T::CreatePlacementPolicy
                | T::CreateResourceGroup
                | T::CreateUser
                | T::Databases
                | T::Engines
                | T::Config
                | T::OpenTables
                | T::Tables
                | T::TableStatus
                | T::Columns
                | T::Index
                | T::Charset
                | T::MasterStatus
                | T::BinlogStatus
                | T::Collation
                | T::Privileges
                | T::Grants
                | T::Builtins
                | T::Bindings
                | T::BindingCacheStatus
                | T::StatsMeta
                | T::StatsHealthy
                | T::StatsExtended
                | T::StatsLocked
                | T::StatsHistograms
                | T::StatsBuckets
                | T::StatsTopN
                | T::Variables
                | T::Status
                | T::Warnings
                | T::Errors
                | T::ProcessList
                | T::SessionStates
                | T::Triggers
                | T::ProcedureStatus
                | T::FunctionStatus
                | T::Events
                | T::Profiles
                | T::Profile
                | T::Plugins
                | T::HistogramsInFlight
                | T::AnalyzeStatus
                | T::ColumnStatsUsage
                | T::Regions
                | T::Distributions
                | T::DistributionJobs
                | T::Placement
                | T::PlacementLabels
                | T::PlacementForDatabase
                | T::PlacementForTable
                | T::PlacementForPartition
                | T::Affinity
                | T::ImportJobs
        ) {
            return None;
        }
        let expr_ctx = sctx.get_expr_ctx();
        if v.contents.tp == T::CreateTable
            && let (Some(is), Some(tbl_w)) = (&self.is, &v.contents.table)
        {
            match is
                .table_by_id_checked(
                    tidb_infoschema::infoschema_v2::Ctx::background(),
                    tbl_w.table_info.id,
                )
                .await
            {
                Ok(Some(tb)) => {
                    if let Err(err) =
                        crate::show::check_show_create_table_supported(&*expr_ctx, tb.as_ref())
                    {
                        self.err = Some(err);
                        return None;
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            }
        }
        let mut expanded_view_table: Option<Result<Arc<tidb_model::TableInfo>, Error>> = None;
        if v.contents.tp == T::Columns
            && let (Some(is), Some(tbl_w)) = (&self.is, &v.contents.table)
        {
            let tb = match is
                .table_by_id_checked(
                    tidb_infoschema::infoschema_v2::Ctx::background(),
                    tbl_w.table_info.id,
                )
                .await
            {
                Ok(tb) => tb,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };
            if let Some(tb) = tb {
                if tb.meta().is_view() {
                    // Uses the current session's time zone and SQL mode (matching the existing
                    // `INFORMATION_SCHEMA.COLUMNS` view-expansion path in `infoschema_reader.rs`).
                    let view_is = sctx.get_domain_info_schema();
                    let view_is_ref = view_is.as_ref().unwrap_or(is);
                    let tz = expr_ctx.get_eval_ctx().location();
                    let parse_opts = tidb_parser::ParseOptions {
                        sql_mode: tidb_base::mysql::SQLMode(sctx.get_session_vars().sql_mode),
                        ..tidb_parser::ParseOptions::default()
                    };
                    match crate::show::try_fill_view_column_type(
                        view_is_ref,
                        &tidb_parser::model::CIStr::new(&v.contents.db_name),
                        tb.meta(),
                        &expr_ctx,
                        &tz,
                        &parse_opts,
                    )
                    .await
                    {
                        Ok(Some(meta)) => expanded_view_table = Some(Ok(meta)),
                        Ok(None) => {}
                        Err(err) => {
                            if tidb_base::blocked::blocked_by(&err).is_some()
                                || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                                || tidb_planner::core::plan_cache_utils::is_table_not_resident(&err)
                                    .is_some()
                            {
                                self.err = Some(err);
                                return None;
                            }
                            expanded_view_table = Some(Err(err));
                        }
                    }
                } else if let Err(err) = crate::show::check_show_columns_supported(
                    &*expr_ctx,
                    tb.as_ref(),
                    v.contents.extended,
                    v.extractor.as_deref(),
                ) {
                    self.err = Some(err);
                    return None;
                }
            }
        }
        if matches!(v.contents.tp, T::MasterStatus | T::BinlogStatus)
            && let Err(err) = sctx.activate_txn().await
        {
            self.err = Some(err);
            return None;
        }
        let mut prechecked_bindings = Vec::new();
        if v.contents.tp == T::Bindings {
            let entries = if v.contents.global_scope {
                match sctx.get_all_global_bindings().await {
                    Ok(entries) => entries,
                    Err(err) => {
                        self.err = Some(err);
                        return None;
                    }
                }
            } else {
                sctx.get_session_vars()
                    .state
                    .session_binding_handle
                    .as_ref()
                    .map(|h| h.get_all_session_bindings())
                    .unwrap_or_default()
            };
            prechecked_bindings.reserve(entries.len());
            for hint in entries {
                let opts = tidb_parser::ParseOptions::default().with_charsets(
                    "utf8mb4",
                    &hint.charset,
                    &hint.collation,
                );
                const ERR_PARSE_PREFIX: &str = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use ";
                let parsed = match tidb_parser::parse(&hint.bind_sql, &opts) {
                    Ok(p) => p,
                    Err(tidb_parser::ParseError::Semantic(ref d)) if d.code != 0 => {
                        self.err = Some(d.class.synthesize(d.code, d.msg.clone()));
                        return None;
                    }
                    Err(pe) => {
                        // Go `ShowExec.fetchShowBind` calls `parser.New().ParseOneStmt` directly
                        // (without `session.Parse`'s `ErrParse` wrapper), returning `Scanner.Errorf`'s
                        // raw `fmt.Errorf("line %d column %d near ...")`.
                        let full = tidb_parser::format_parse_error(&hint.bind_sql, &pe);
                        let err_bytes = full.error();
                        let msg = String::from_utf8_lossy(&err_bytes);
                        let raw = msg.strip_prefix("[parser:1064]").unwrap_or(&msg);
                        let raw = raw.strip_prefix(ERR_PARSE_PREFIX).unwrap_or(raw);
                        self.err = Some(tidb_base::errors::new(raw.to_owned()));
                        return None;
                    }
                };
                if parsed.stmts.len() != 1 {
                    self.err =
                        Some(tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax));
                    return None;
                }
                let Some(tables) = tidb_parser::collect_table_names_checked(&parsed.stmts[0])
                else {
                    // A placeholder node whose table names are unknown (not one of a plain DML
                    // binding, see `collect_table_names_checked`): the visibility check cannot be
                    // made. Record the real owning block explicitly rather than returning `None`
                    // with `self.err == None` (which previously fell through to
                    // `blocked("D12.15", ...)` in `build_show`).
                    self.err = Some(tidb_planner::bindinfo::unported_binding_ast_error(
                        &hint.bind_sql,
                        "SHOW GLOBAL BINDINGS: binding uses an unported AST",
                    ));
                    return None;
                };
                prechecked_bindings.push((hint, tables));
            }
        }
        let kv_rows = match v.contents.tp {
            T::Variables => {
                let res = crate::show::collect_show_variables(
                    sctx,
                    v.contents.global_scope,
                    v.extractor.as_deref(),
                );
                if let Err(ref err) = res
                    && tidb_base::blocked::blocked_by(err).is_some()
                {
                    self.err = res.err();
                    return None;
                }
                Some(res)
            }
            T::Status => {
                let res = crate::show::collect_show_status(sctx, v.contents.global_scope);
                if let Err(ref err) = res
                    && tidb_base::blocked::blocked_by(err).is_some()
                {
                    self.err = res.err();
                    return None;
                }
                Some(res)
            }
            _ => None,
        };
        let session_states_res = if v.contents.tp == T::SessionStates {
            let res = crate::show::collect_show_session_states(sctx);
            if let Err(ref err) = res
                && tidb_base::blocked::blocked_by(err).is_some()
            {
                self.err = res.err();
                return None;
            }
            Some(res)
        } else {
            None
        };
        let session_manager = if v.contents.tp == T::ProcessList {
            sctx.session_manager()
        } else {
            None
        };
        let vars = sctx.get_session_vars();
        let txn_start_ts = vars.state.txn_ctx.start_ts;
        let dynamic_partition_prune = vars.is_dynamic_partition_prune_enabled();
        let sql_mode = tidb_base::mysql::SQLMode(vars.sql_mode);
        let session_user = vars.user.clone();
        let active_roles = vars.active_roles.clone();
        let hypo_indexes = if v.contents.tp == T::CreateTable {
            vars.hypo_indexes.clone()
        } else {
            None
        };
        let base = new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        let plan_ctx = sctx.get_plan_ctx();
        let pm = plan_ctx.privilege_manager;
        let stats_handle = plan_ctx.stats_handle;
        let domain_is = sctx.get_domain_info_schema();
        let store = sctx.get_store();
        let table_status_is = if v.contents.tp == T::TableStatus {
            let mut snapshot_ts = 0u64;
            if sctx.txn_valid_and_internal().0 {
                match sctx.txn_start_ts() {
                    Ok(Some(ts)) => snapshot_ts = ts,
                    Ok(None) => {}
                    Err(err) => {
                        self.err = Some(err);
                        return None;
                    }
                }
            }
            let sess_snap = sctx.get_session_vars().snapshot_ts;
            if sess_snap != 0 {
                snapshot_ts = sess_snap;
            }
            if snapshot_ts != 0 {
                match sctx.get_snapshot_info_schema(snapshot_ts).await {
                    Ok(is_opt) => is_opt,
                    Err(err) => {
                        self.err = Some(err);
                        return None;
                    }
                }
            } else {
                None
            }
        } else {
            None
        };
        let cluster_config_ctx = if v.contents.tp == T::Config {
            let has_config_priv = tidb_planner::core::logical_plan_builder::has_priv(
                pm.as_deref(),
                &active_roles,
                tidb_base::mysql::ConfigPriv,
            );
            let topo = if has_config_priv {
                match crate::memtable_reader::fetch_cluster_topology(sctx).await {
                    Ok(t) => t,
                    Err(err) => {
                        self.err = Some(err);
                        return None;
                    }
                }
            } else {
                crate::cluster_info::ClusterTopologyInput::default()
            };
            Some((has_config_priv, topo))
        } else {
            None
        };
        let analyze_jobs = if v.contents.tp == T::AnalyzeStatus {
            match sctx.fetch_analyze_jobs().await {
                Ok(jobs) => Some(jobs),
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            }
        } else {
            None
        };
        let column_stats_usage = if v.contents.tp == T::ColumnStatsUsage {
            match sctx.fetch_column_stats_usage().await {
                Ok(rows) => Some(rows),
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            }
        } else {
            None
        };
        let binding_cache_status = if v.contents.tp == T::BindingCacheStatus {
            match sctx.fetch_binding_cache_status().await {
                Ok((in_cache, in_table, mem_usage, mem_capacity)) => {
                    Some((in_cache, in_table, mem_usage, mem_capacity))
                }
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            }
        } else {
            None
        };
        let show_create_user = if v.contents.tp == T::CreateUser
            && let (Some(checker), Some(u)) = (&pm, &v.contents.user)
            && (u.current_user
                || checker.request_verification(
                    &active_roles,
                    tidb_base::mysql::SystemDB,
                    tidb_base::mysql::UserTable,
                    "",
                    tidb_base::mysql::SelectPriv,
                )) {
            let (lookup_user, lookup_host) = if u.current_user {
                match &session_user {
                    Some(su) => (su.auth_username.clone(), su.auth_hostname.clone()),
                    None => (u.username.clone(), u.hostname.clone()),
                }
            } else {
                (u.username.clone(), u.hostname.clone())
            };
            match sctx
                .fetch_show_create_user(&lookup_user, &lookup_host)
                .await
            {
                Ok(entry) => entry,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            }
        } else {
            None
        };
        if matches!(
            v.contents.tp,
            T::StatsMeta
                | T::StatsHealthy
                | T::StatsExtended
                | T::StatsHistograms
                | T::StatsBuckets
                | T::StatsTopN
        ) && let (Some(h), Some(is)) = (&stats_handle, domain_is.as_ref().or(self.is.as_ref()))
        {
            let _ = h.update(is).await;
        }
        Some(Box::new(
            crate::show::ShowExec::new(
                base,
                v.contents.tp,
                v.contents.count_warnings_or_errors,
                tidb_parser::model::CIStr::new(&v.contents.db_name),
                v.contents.table.clone(),
                v.contents.partition.clone(),
                v.contents.column.clone(),
                v.contents.index_name.clone(),
                tidb_parser::model::CIStr::new(&v.contents.resource_group_name),
                v.contents.flag,
                v.contents.roles.clone(),
                v.contents.user.clone(),
                self.is.as_ref().map(Arc::clone),
                expr_ctx,
                sql_mode,
                session_user,
                active_roles,
                pm,
                stats_handle,
                txn_start_ts,
                v.contents.full,
                v.contents.if_not_exists,
                v.contents.global_scope,
                v.contents.extended,
                v.extractor.clone(),
                v.contents.import_job_id,
                v.contents.distribution_job_id,
            )
            .with_global_bindings(prechecked_bindings)
            .with_dynamic_partition_prune(dynamic_partition_prune)
            .with_domain_info_schema(domain_is)
            .with_hypo_indexes(hypo_indexes)
            .with_session_manager(session_manager)
            .with_kv_rows(kv_rows)
            .with_session_states_res(session_states_res)
            .with_store(store)
            .with_table_status_is(table_status_is)
            .with_cluster_config_ctx(cluster_config_ctx)
            .with_analyze_jobs(analyze_jobs)
            .with_column_stats_usage(column_stats_usage)
            .with_show_create_user(show_create_user)
            .with_binding_cache_status(binding_cache_status)
            .with_expanded_view_table(expanded_view_table)
            .with_partition_names(v.contents.partition_names.clone())
            .with_restricted_sql_executor(sctx.get_restricted_sql_executor()),
        ))
    }

    /// Builds a [`TraceExec`](crate::trace::TraceExec) for `TRACE` and `TRACE PLAN`
    /// (`pkg/executor/builder.go:1315`).
    ///
    /// Runtime `TRACE [FORMAT='row'|'json'|'log']` consumes spans collected by `Session::run_stmt`
    /// (wrapping `FORMAT='log'` in a `SortExec` on column 0). For `TRACE PLAN` (default,
    /// `TARGET='estimation'`, and `TARGET='debug'`), inner `OptimizeAstNode` runs here while
    /// `SessionContext` is available so any inner `Blocked` or SQL error surfaces before `Open`
    /// without leaving an orphan zip file.
    // go: executorBuilder.buildTrace L2 (runtime TRACE consumes spans collected in Session::run_stmt; TRACE PLAN inner OptimizeAstNode runs here under N2)
    fn build_trace(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::common_plans::Trace,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::core::planbuilder::{
            TRACE_FORMAT_JSON, TRACE_FORMAT_LOG, TRACE_PLAN_TARGET_DEBUG,
            TRACE_PLAN_TARGET_ESTIMATION,
        };
        use tidb_planner::core::resolve::{new_node_w, new_node_w_with_ctx};

        if !v.optimizer_trace {
            let Some(spans) = v.runtime_trace.lock().take() else {
                self.err = Some(tidb_base::errors::new("runtime trace spans not collected"));
                return None;
            };
            let payload = match v.format.as_str() {
                TRACE_FORMAT_JSON => crate::trace::TracePayload::RuntimeJson(spans),
                TRACE_FORMAT_LOG => crate::trace::TracePayload::RuntimeLog(spans),
                _ => crate::trace::TracePayload::RuntimeRow(spans),
            };
            let killer = sctx.sql_killer();
            let base = new_base_executor_v2(
                sctx.get_session_vars(),
                &killer,
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            );
            let trace_exec: Box<dyn Executor> =
                Box::new(crate::trace::TraceExec::new(base, payload));
            if v.format == TRACE_FORMAT_LOG {
                let by_items = [ByItems {
                    expr: Arc::new(tidb_expression::Expr::Column(tidb_expression::Column {
                        index: 0,
                        ret_type: Arc::new(tidb_types::field_type::new_field_type(
                            tidb_base::mysql::TypeTimestamp,
                        )),
                        ..tidb_expression::Column::default()
                    })),
                    desc: false,
                }];
                let sort_exec =
                    new_sort_exec_of(sctx, v.schema(), None, v.id(), Some(trace_exec), &by_items);
                return Some(Box::new(sort_exec));
            }
            return Some(trace_exec);
        }
        let Some(mut inner_stmt) = v.stmt_node.lock().take() else {
            self.err = Some(tidb_base::errors::new("Trace plan missing inner stmtNode"));
            return None;
        };
        let Some(is) = sctx
            .get_info_schema()
            .or_else(|| self.is.as_ref().map(Arc::clone))
        else {
            *v.stmt_node.lock() = Some(inner_stmt);
            self.err = Some(tidb_base::errors::new(
                "the session has no InfoSchema for TRACE PLAN",
            ));
            return None;
        };

        let mut node_w = match &v.resolve_ctx {
            Some(rc) => new_node_w_with_ctx(&mut inner_stmt, Arc::clone(rc)),
            None => new_node_w(&mut inner_stmt),
        };
        let mut parts = sctx.get_plan_ctx();
        if crate::compiler::stmt_may_eval_subquery(&node_w) {
            let side_effect = crate::retry_guard::subquery_side_effect(node_w.node);
            parts.eval_subquery_first_row = sctx.build_eval_subquery_first_row(&parts, side_effect);
        }

        if v.optimizer_trace_target == TRACE_PLAN_TARGET_DEBUG {
            let (prev_enable, prev_slot) = tidb_sessionctx::debugtrace::enable_debug_trace(
                sctx.get_session_vars_mut().stmt_ctx_mut(),
            );
            let opt_res = tidb_planner::optimize::optimize_ast_node(
                &parts,
                sctx.get_session_vars_mut(),
                &mut node_w,
                is.as_ref(),
            );
            let collected_debug = tidb_sessionctx::debugtrace::restore_debug_trace(
                sctx.get_session_vars_mut().stmt_ctx_mut(),
                prev_enable,
                prev_slot,
            );
            drop(node_w);
            *v.stmt_node.lock() = Some(inner_stmt);
            if let Err(err) = opt_res {
                self.err = Some(err);
                return None;
            }
            let json_str =
                tidb_sessionctx::debugtrace::marshal_debug_trace_slot(collected_debug.as_ref());
            let killer = sctx.sql_killer();
            let base = new_base_executor_v2(
                sctx.get_session_vars(),
                &killer,
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            );
            return Some(Box::new(crate::trace::TraceExec::new(
                base,
                crate::trace::TracePayload::Debug(json_str.into_bytes()),
            )));
        }

        if v.optimizer_trace_target == TRACE_PLAN_TARGET_ESTIMATION {
            let origin = sctx.get_session_vars().stmt_ctx().enable_optimizer_ce_trace;
            let prev_ce = sctx
                .get_session_vars_mut()
                .stmt_ctx_mut()
                .optimizer_ce_trace
                .replace(Arc::new(parking_lot::Mutex::new(None)));
            sctx.get_session_vars_mut()
                .stmt_ctx_mut()
                .enable_optimizer_ce_trace = true;
            let opt_res = tidb_planner::optimize::optimize_ast_node(
                &parts,
                sctx.get_session_vars_mut(),
                &mut node_w,
                is.as_ref(),
            );
            let collected_ce = {
                let sc = sctx.get_session_vars_mut().stmt_ctx_mut();
                sc.enable_optimizer_ce_trace = origin;
                std::mem::replace(&mut sc.optimizer_ce_trace, prev_ce)
            };
            drop(node_w);
            *v.stmt_node.lock() = Some(inner_stmt);
            if let Err(err) = opt_res {
                self.err = Some(err);
                return None;
            }
            let json_str = match collected_ce {
                Some(slot) => {
                    let guard = slot.lock();
                    tidb_execdetails::tracing::opt_trace::encode_ce_trace_no_escape_html(
                        guard.as_deref(),
                    )
                }
                None => "null\n".to_owned(),
            };
            let killer = sctx.sql_killer();
            let base = new_base_executor_v2(
                sctx.get_session_vars(),
                &killer,
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            );
            return Some(Box::new(crate::trace::TraceExec::new(
                base,
                crate::trace::TracePayload::Ce(json_str.into_bytes()),
            )));
        }

        let origin = sctx.get_session_vars().stmt_ctx().enable_optimize_trace;
        let prev_tracer = sctx
            .get_session_vars_mut()
            .stmt_ctx_mut()
            .optimize_tracer
            .take();
        sctx.get_session_vars_mut()
            .stmt_ctx_mut()
            .enable_optimize_trace = true;
        let opt_res = tidb_planner::optimize::optimize_ast_node(
            &parts,
            sctx.get_session_vars_mut(),
            &mut node_w,
            is.as_ref(),
        );
        let collected_tracer = sctx
            .get_session_vars_mut()
            .stmt_ctx_mut()
            .optimize_tracer
            .take();
        {
            let sc = sctx.get_session_vars_mut().stmt_ctx_mut();
            sc.enable_optimize_trace = origin;
            sc.optimize_tracer = prev_tracer;
        }
        drop(node_w);
        *v.stmt_node.lock() = Some(inner_stmt);

        if let Err(err) = opt_res {
            self.err = Some(err);
            return None;
        }

        let json_str = match collected_tracer {
            Some(tracer) => match tracer.lock().encode_json_no_escape_html() {
                Ok(s) => s,
                Err(err) => {
                    self.err = Some(tidb_base::errors::new(format!(
                        "encode optimizer trace json failed: {err:?}"
                    )));
                    return None;
                }
            },
            None => "null\n".to_owned(),
        };

        let killer = sctx.sql_killer();
        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &killer,
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::trace::TraceExec::new(
            base,
            crate::trace::TracePayload::Plan(json_str.into_bytes()),
        )))
    }

    /// buildExplain builds an explain executor.
    // go: executorBuilder.buildExplain L2 (without ANALYZE the target plan is not built: of building it only its plan writes are made, on a private copy; the static columns are rendered here because ExplainExec does not hold the session, a rendering boundary stub is returned before execution; the memory debug mode is a boundary stub)
    async fn build_explain(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &Explain,
    ) -> Option<Box<dyn Executor>> {
        // The collection is created before anything takes a handle of the statement context
        // (the base executor's stats keep one): it is written in place, unshared (N2). Go
        // creates the EXPLAIN executor first; its id is 0, so it takes no runtime stats.
        if v.analyze {
            let vars = sctx.get_session_vars_mut();
            if vars.memory_debug_mode_min_heap_in_use != 0
                && vars.memory_debug_mode_alarm_ratio != 0
            {
                // executeAnalyzeExec runs the memory debug mode handler (heap profiles, GC).
                self.err = Some(tidb_planner::core::common_plans::memory_debug_mode_blocked());
                return None;
            }
            if vars.stmt_ctx().runtime_stats_coll.is_none() {
                vars.stmt_ctx_mut().runtime_stats_coll =
                    Some(tidb_execdetails::execdetails::RuntimeStatsColl::new(None));
            }
        }
        let killer = sctx.sql_killer();
        let base = new_base_executor(
            sctx.get_session_vars(),
            &killer,
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        );
        // Needs to build the target plan, even if not executing it to get partition pruning.
        // Without ANALYZE only the plan writes of that building are made, on a private copy of
        // the target plan (the executor never writes a plan); the rendered rows show them.
        let mut analyze_exec = None;
        if v.analyze
            && let Some(target_plan) = &v.target_plan
        {
            analyze_exec = Box::pin(self.build(sctx, Some(target_plan))).await;
            if self.err.is_some() {
                return None;
            }
        }
        let parts = sctx.get_plan_ctx();
        let vars = sctx.get_session_vars_mut();
        // `EXPLAIN FOR CONNECTION` of an EXECUTE: Go reads the parameters through the plan's own
        // session, as they are now. The rows are rendered below without waiting, so the values
        // stand in this session's list for that time.
        let own_params = v.execute_params.as_ref().map(|params| {
            let params = params.lock().clone();
            std::mem::replace(&mut *vars.state.plan_cache_params.lock(), params)
        });
        let plan_ctx = parts.into_plan_ctx(vars);
        let mut v = v.clone();
        let built =
            v.apply_target_build_writes_with_shuffle_stubs(&plan_ctx, &self.shuffle_receiver_stubs);
        let rendered = built.map(|()| v.render_result_deferred(&plan_ctx));
        if let Some(own) = own_params {
            *plan_ctx.vars.state.plan_cache_params.lock() = own;
        }
        let rendered = match rendered {
            Ok(rendered) => rendered,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        // Go returns a rendering error from Next, after the target plan ran. A boundary stub
        // (`blocked`) is returned here instead, before any executor opens, so the statement
        // can still fall back (a `Blocked` after an executor opened is a bug, adapter).
        if let Err(err) = &rendered
            && tidb_base::blocked::blocked_by(err).is_some()
        {
            self.err = rendered.err();
            return None;
        }
        Some(Box::new(ExplainExec::new(base, v, analyze_exec, rendered)))
    }

    // go: executorBuilder.buildLimit L1 [M-INT]
    pub async fn build_limit(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalLimit,
    ) -> Option<Box<dyn Executor>> {
        let child_exec = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        let vars = sctx.get_session_vars();
        let n = v.count.min(vars.max_chunk_size as u64) as isize;
        let mut base = new_base_executor_with_ret_types(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.sealed_ret_field_types().cloned(),
            v.id() as isize,
            child_exec.into_iter().collect(),
        );
        base.base.alloc.set_init_cap(n);
        let mut e = LimitExec {
            base,
            begin: v.offset,
            end: v.offset.wrapping_add(v.count),
            cursor: 0,
            meet_first_batch: false,
            child_result: None,
            column_idxs_used_by_child: None,
            column_swap_helper: None,
            trace_span: None,
        };

        let child_schema = v.children()[0].schema();
        let child_schema_len = child_schema.len();
        let child_used_schema =
            mark_children_used_cols(&v.schema().columns, &[child_schema]).swap_remove(0);
        if child_used_schema.len() == child_schema_len {
            // indicates that all columns are used. LimitExec will improve performance for this condition.
            e.column_idxs_used_by_child = None;
        } else {
            // construct a project evaluator to do the inline projection
            e.column_swap_helper = Some(new_column_swap_helper(&child_used_schema));
            e.column_idxs_used_by_child = Some(child_used_schema);
        }
        Some(Box::new(e))
    }

    // go: executorBuilder.buildSelection L1
    pub async fn build_selection(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalSelection,
    ) -> Option<Box<dyn Executor>> {
        let child_exec = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        let e = SelectionExec {
            ctx: new_selection_executor_context(&*sctx),
            base: new_base_executor_v2_with_ret_types(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.sealed_ret_field_types().cloned(),
                v.id() as isize,
                child_exec.into_iter().collect(),
            ),
            batched: false,
            has_sleep: false,
            has_decode_sql_digests: false,
            filters: v.conditions.clone(),
            selected: Vec::new(),
            input_row: None,
            child_result: None,
            mem_tracker: None,
            eval_state: EvalState::new(),
            rpn: RpnState::default(),
        };
        Some(Box::new(e))
    }

    // go: executorBuilder.buildExpand L1
    pub async fn build_expand(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalExpand,
    ) -> Option<Box<dyn Executor>> {
        let child_exec = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        let expand_has_decode = v
            .level_exprs
            .iter()
            .any(|exprs| crate::decode_sql_digests::exprs_have_decode_sql_digests(exprs));
        let (child_exec, expand_prefetch) = match child_exec {
            Some(c) => {
                let (wrapped, p) = crate::decode_sql_digests::maybe_wrap_single_child(
                    &*sctx,
                    c,
                    expand_has_decode,
                );
                (Some(wrapped), p)
            }
            None => (None, None),
        };
        let mut level_es = Vec::with_capacity(v.level_exprs.len());
        for exprs in &v.level_exprs {
            // column evaluator can always refer others inside expand.
            // grouping column's nullability change should be seen as a new column projecting.
            // since input inside expand logic should be targeted and reused for N times.
            // column evaluator's swapping columns logic will pollute the input data.
            let level_e = new_evaluator_suite(exprs, true);
            level_es.push(level_e);
        }
        let mut proj_ctx = new_projection_executor_context(&*sctx);
        if let Some(ref p) = expand_prefetch {
            proj_ctx.eval_ctx = p.armed_eval_ctx(proj_ctx.eval_ctx);
        }
        let vars = sctx.get_session_vars();
        let mut e = crate::expand::ExpandExec::new(
            proj_ctx,
            new_base_executor_v2_with_ret_types(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.sealed_ret_field_types().cloned(),
                v.id() as isize,
                child_exec.into_iter().collect(),
            ),
            vars.projection_concurrency(),
            level_es,
        );

        // If the calculation row count for this Projection operator is smaller
        // than a Chunk size, we turn back to the un-parallel Projection
        // implementation to reduce the goroutine overhead.
        if (v.stats_count() as i64) < vars.max_chunk_size {
            e.num_workers = 0;
        }

        // Use un-parallel projection for query that write on memdb to avoid data race.
        // See also `26832` (upstream issue).
        if self.in_update_stmt || self.in_delete_stmt || self.in_insert_stmt || self.has_lock {
            e.num_workers = 0;
        }
        Some(Box::new(e))
    }

    // go: executorBuilder.buildProjection L1
    pub async fn build_projection(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalProjection,
    ) -> Option<Box<dyn Executor>> {
        let child_exec = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        let vars = sctx.get_session_vars();
        let mut e = ProjectionExec::new(
            new_projection_executor_context(&*sctx),
            new_base_executor_v2_with_ret_types(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.sealed_ret_field_types().cloned(),
                v.id() as isize,
                child_exec.into_iter().collect(),
            ),
            vars.projection_concurrency(),
            new_evaluator_suite(&v.exprs, v.avoid_column_evaluator),
            v.calculate_no_delay,
        );

        // If the calculation row count for this Projection operator is smaller
        // than a Chunk size, we turn back to the un-parallel Projection
        // implementation to reduce the goroutine overhead.
        if (v.stats_count() as i64) < vars.max_chunk_size {
            e.num_workers = 0;
        }

        // Use un-parallel projection for query that write on memdb to avoid data race.
        // See also `26832` (upstream issue).
        if self.in_update_stmt || self.in_delete_stmt || self.in_insert_stmt || self.has_lock {
            e.num_workers = 0;
        }
        Some(Box::new(e))
    }

    // go: executorBuilder.buildTableDual L1
    pub fn build_table_dual(
        &mut self,
        sctx: &dyn SessionContext,
        v: &PhysicalTableDual,
    ) -> Option<Box<dyn Executor>> {
        if v.row_count != 0 && v.row_count != 1 {
            self.err = Some(Error::plain(format!(
                "buildTableDual failed, invalid row count for dual table: {}",
                v.row_count
            )));
            return None;
        }
        let mut base = new_base_executor_v2_with_ret_types(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.sealed_ret_field_types().cloned(),
            v.id() as isize,
            Vec::new(),
        );
        base.alloc.set_init_cap(v.row_count);
        let e = TableDualExec {
            base,
            num_dual_rows: v.row_count,
            num_returned: 0,
        };
        Some(Box::new(e))
    }
}

/// markChildrenUsedCols compares each child with the output schema, and mark
/// each column of the child is used by output or not.
///
/// Listed with the table reader (D12.1); ported here with its first caller, the limit
/// executor's builder.
// go: markChildrenUsedCols L1
pub fn mark_children_used_cols(
    output_cols: &[Arc<Column>],
    child_schemas: &[&Schema],
) -> Vec<Vec<usize>> {
    let mut children_used = Vec::with_capacity(child_schemas.len());
    let mut marked_offsets: HashMap<isize, usize> = HashMap::new();
    // keep the original maybe reversed order.
    for (original_idx, col) in output_cols.iter().enumerate() {
        marked_offsets.insert(col.index, original_idx);
    }
    let mut prefix_len: isize = 0;
    // for example here.
    // left child schema: [col11]
    // right child schema: [col21, col22]
    // output schema is [col11, col22, col21], if not records the original derived order after physical resolve index.
    // the lused will be [0], the rused will be [0,1], while the actual order is dismissed, [1,0] is correct for rused.
    for child_schema in child_schemas {
        // intPair{first, second}
        let mut used_idx_pair: Vec<(usize, usize)> = Vec::with_capacity(child_schema.columns.len());
        for i in 0..child_schema.columns.len() {
            if let Some(&original_idx) = marked_offsets.get(&(prefix_len + i as isize)) {
                used_idx_pair.push((original_idx, i));
            }
        }
        // sort the used idxes according their original indexes derived after resolveIndex.
        used_idx_pair.sort_by_key(|a| a.0);
        let mut used_idx = Vec::with_capacity(child_schema.columns.len());
        for one in &used_idx_pair {
            used_idx.push(one.1);
        }
        children_used.push(used_idx);
        prefix_len += child_schema.len() as isize;
    }
    children_used
}

impl ExecutorBuilder {
    /// buildSort: a sort executor over the executor of the plan's child.
    ///
    /// Go keeps the session in the executor; here the executor gets the session values it
    /// reads (the expression context, the memory limit).
    // go: executorBuilder.buildSort L2 (the executor gets the session values it reads)
    async fn build_sort(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalSort,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        let child_exec = Box::pin(self.build(sctx, Some(&v.children()[0]))).await;
        if self.err.is_some() {
            return None;
        }
        let sort_exec = new_sort_exec_of(
            sctx,
            v.schema(),
            v.sealed_ret_field_types().cloned(),
            v.id(),
            child_exec,
            &v.by_items,
        );
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::Sort);
        Some(Box::new(sort_exec))
    }

    /// buildUnionAll builds a `UnionExec` over all children of a `PhysicalUnionAll`.
    // go: executorBuilder.buildUnionAll L1
    async fn build_union_all(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalUnionAll,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        let mut child_execs = Vec::with_capacity(v.children().len());
        for child in v.children() {
            let child_exec = Box::pin(self.build(sctx, Some(child))).await;
            if self.err.is_some() {
                return None;
            }
            let child_exec = child_exec?;
            child_execs.push(child_exec);
        }
        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            child_execs,
        );
        let concurrency = sctx.get_session_vars().union_concurrency().max(1) as usize;
        Some(Box::new(crate::unionexec::UnionExec::new(
            base,
            concurrency,
        )))
    }

    /// `buildCTE` builds a [`crate::cte::CTEExec`] for a `PhysicalCTE`, sharing storage and
    /// producer state across all consumers referencing the same `id_for_storage`.
    // go: executorBuilder.buildCTE L1 [M-LOCK]
    async fn build_cte(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalCTE,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        self.ti.use_non_recursive.store(true, Ordering::Relaxed);
        if v.recur_plan.is_some() {
            self.ti.use_recursive.store(true, Ordering::Relaxed);
        }

        let (id_for_storage, is_distinct, has_limit, limit_beg, limit_end) = {
            let cls = v.cte.lock();
            (
                cls.id_for_storage,
                cls.is_distinct,
                cls.has_limit,
                cls.limit_beg,
                cls.limit_end,
            )
        };

        let producer = if let Some(existing) = self.cte_storage_map.get(&id_for_storage) {
            match &existing.producer {
                Some(p) => Arc::clone(p),
                None => {
                    self.err = Some(Error::plain(format!(
                        "CTE producer for id {id_for_storage} is not initialized"
                    )));
                    return None;
                }
            }
        } else {
            let Some(seed_plan) = &v.seed_plan else {
                self.err = Some(Error::plain("cte.seedPlan cannot be nil".to_owned()));
                return None;
            };

            let mut cor_cols =
                tidb_planner::core::rule_decorrelate::extract_outer_apply_correlated_cols(
                    seed_plan,
                );
            let seed_exec = Box::pin(self.build(sctx, Some(seed_plan))).await;
            if self.err.is_some() {
                return None;
            }
            let seed_exec = seed_exec?;

            let chk_size = sctx.get_session_vars().max_chunk_size.max(1) as usize;
            let tps: Vec<tidb_parser::types::FieldType> = seed_exec
                .ret_field_types()
                .iter()
                .map(|ft| (**ft).clone())
                .collect();
            let lease = match crate::cteutil::CteStorageLease::open(tps, chk_size) {
                Ok(l) => l,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };

            // Register weak lease on StatementContext for `reset_cte_storage_map` at finish.
            let weak_lease = Arc::downgrade(&lease);
            sctx.get_session_vars()
                .stmt_ctx()
                .with_cte_storage_map(|slot| {
                    let list = slot
                        .get_or_insert_with(|| {
                            Box::new(Vec::<std::sync::Weak<crate::cteutil::CteStorageLease>>::new())
                        })
                        .downcast_mut::<Vec<std::sync::Weak<crate::cteutil::CteStorageLease>>>()
                        .expect("CTEStorageMap holds Vec<Weak<CteStorageLease>>");
                    list.push(weak_lease);
                });

            self.cte_storage_map.insert(
                id_for_storage,
                CteStorages {
                    lease: Arc::clone(&lease),
                    producer: None,
                },
            );

            // Build recursive part (may call `build_cte_table_reader` referencing `cte_storage_map`).
            let recursive_exec = if let Some(recur_plan) = &v.recur_plan {
                let rec = Box::pin(self.build(sctx, Some(recur_plan))).await;
                if self.err.is_some() {
                    return None;
                }
                cor_cols.extend(
                    tidb_planner::core::rule_decorrelate::extract_outer_apply_correlated_cols(
                        recur_plan,
                    ),
                );
                rec
            } else {
                None
            };

            let sel = if is_distinct {
                (0..chk_size).collect()
            } else {
                Vec::new()
            };

            let empty_eval_state = EvalState::new();
            let cor_col_hash_codes: Vec<Vec<u8>> = cor_cols
                .iter()
                .map(|c| crate::cte::get_cor_col_hash_code(c, &empty_eval_state))
                .collect();

            let vars = sctx.get_session_vars();
            let stmt_ctx = vars.stmt_ctx();
            let stmt_mem_tracker = stmt_ctx.mem_tracker.clone().unwrap_or_else(|| {
                tidb_memory::tracker::new_tracker(tidb_memory::tracker::LabelForCTEStorage, -1)
            });
            let stmt_disk_tracker = stmt_ctx.disk_tracker.clone().unwrap_or_else(|| {
                tidb_memory::tracker::new_tracker(tidb_memory::tracker::LabelForCTEStorage, -1)
            });
            let producer = Arc::new(tokio::sync::Mutex::new(crate::cte::CteProducer::new(
                crate::cte::CteProducerInit {
                    seed_exec: Some(seed_exec),
                    recursive_exec,
                    lease,
                    is_distinct,
                    sel,
                    has_limit,
                    limit_beg,
                    limit_end,
                    type_ctx: stmt_ctx.type_ctx(),
                    cte_max_recursion_depth: vars.cte_max_recursion_depth,
                    stmt_mem_tracker,
                    stmt_disk_tracker,
                    cor_cols,
                    cor_col_hash_codes,
                },
            )));
            if let Some(entry) = self.cte_storage_map.get_mut(&id_for_storage) {
                entry.producer = Some(Arc::clone(&producer));
            }
            producer
        };

        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::cte::CTEExec::new(base, producer)))
    }

    /// `buildCTETableReader` builds a [`crate::cte_table_reader::CTETableReaderExec`] reading
    /// the `iter_in_tbl` storage registered by the enclosing `build_cte`.
    // go: executorBuilder.buildCTETableReader L1
    fn build_cte_table_reader(
        &mut self,
        sctx: &dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalCTETable,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        let Some(storages) = self.cte_storage_map.get(&v.id_for_storage) else {
            self.err = Some(tidb_base::errors::errorf(
                "iterInTbl should already be set up by CTEExec(id: %d)",
                &[tidb_base::gofmt::Arg::from(v.id_for_storage)],
            ));
            return None;
        };
        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(v.schema().clone_schema()),
            v.id() as isize,
            Vec::new(),
        );
        Some(Box::new(crate::cte_table_reader::CTETableReaderExec::new(
            base,
            Arc::clone(storages.lease.iter_in_tbl()),
        )))
    }

    /// buildTopN: a top-n executor over the executor of the plan's child. See `build_sort` for
    /// the session values.
    // go: executorBuilder.buildTopN L2 (the executor gets the session values it reads)
    async fn build_top_n(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalTopN,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        let child_exec = Box::pin(self.build(sctx, Some(&v.children()[0]))).await;
        if self.err.is_some() {
            return None;
        }
        let sort_exec = new_sort_exec_of(
            sctx,
            v.schema(),
            v.sealed_ret_field_types().cloned(),
            v.id(),
            child_exec,
            &v.by_items,
        );
        let mut t = new_top_n_exec(
            sort_exec,
            PhysicalLimit {
                count: v.count,
                offset: v.offset,
                ..PhysicalLimit::default()
            },
            sctx.get_session_vars().executor_concurrency as isize,
        );
        if let Some(prefix_col) = &v.prefix_col {
            t.rank_info.truncate_key_exprs = vec![Expr::Column((**prefix_col).clone()).into_ref()];
            t.rank_info.truncate_key_prefix_char_counts = vec![v.prefix_len];
        }
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::TopN);
        Some(Box::new(t))
    }

    /// buildStreamAgg builds a `StreamAggExec` from a `PhysicalStreamAgg` plan.
    // go: executorBuilder.buildStreamAgg L1
    pub async fn build_stream_agg(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalStreamAgg,
    ) -> Option<Box<dyn Executor>> {
        let src = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        self.build_stream_agg_from_child_exec(
            sctx,
            src,
            v.schema(),
            v.id(),
            &v.group_by_items,
            &v.agg_funcs,
        )
        .map(|e| Box::new(e) as Box<dyn Executor>)
    }

    /// The stream aggregation executor over `child_exec` with the session's values
    /// ([`AggBuildEnv::from_session`]); an error sets `b.err` (Go's `Build` has none).
    // glue: buildStreamAggFromChildExec with the session's values, the error set in b.err (spec D12.7 §4.3)
    pub fn build_stream_agg_from_child_exec(
        &mut self,
        sctx: &dyn SessionContext,
        child_exec: Option<Box<dyn Executor>>,
        schema: &Schema,
        id: i32,
        group_by_items: &[ExprRef],
        agg_funcs: &[AggFuncDesc],
    ) -> Option<StreamAggExec> {
        let env = AggBuildEnv::from_session(sctx);
        match build_stream_agg_from_child_exec_with_env(
            &env,
            child_exec,
            schema,
            id,
            group_by_items,
            agg_funcs,
        ) {
            Ok(e) => Some(e),
            Err(err) => {
                self.err = Some(err);
                None
            }
        }
    }

    /// buildHashAgg builds a `HashAggExec` from a `PhysicalHashAgg` plan.
    // go: executorBuilder.buildHashAgg L1
    pub async fn build_hash_agg(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalHashAgg,
    ) -> Option<Box<dyn Executor>> {
        let src = self.build_child(sctx, v).await;
        if self.err.is_some() {
            return None;
        }
        self.build_hash_agg_from_child_exec(
            sctx,
            src,
            v.schema(),
            v.id(),
            &v.group_by_items,
            &v.agg_funcs,
        )
        .map(|e| Box::new(e) as Box<dyn Executor>)
    }

    /// The hash aggregation executor over `child_exec` with the session's values
    /// ([`AggBuildEnv::from_session`]); an error sets `b.err` (Go's `Build` has none).
    // glue: buildHashAggFromChildExec with the session's values, the error set in b.err (spec D12.7 §4.3)
    pub fn build_hash_agg_from_child_exec(
        &mut self,
        sctx: &dyn SessionContext,
        child_exec: Option<Box<dyn Executor>>,
        schema: &Schema,
        id: i32,
        group_by_items: &[ExprRef],
        agg_funcs: &[AggFuncDesc],
    ) -> Option<HashAggExec> {
        let env = AggBuildEnv::from_session(sctx);
        match build_hash_agg_from_child_exec_with_env(
            &env,
            child_exec,
            schema,
            id,
            group_by_items,
            agg_funcs,
        ) {
            Ok(e) => Some(e),
            Err(err) => {
                self.err = Some(err);
                None
            }
        }
    }
}

/// The session values the two aggregation builders read (N2): taken once, so that an index
/// join's inner worker can build an aggregation per task without the session (spec D12.7
/// §4.3). `base` is a prototype base executor of the session; the executors' bases are made
/// from it with `BuildNewBaseExecutorV2`, which gives what `NewBaseExecutor` gives.
pub struct AggBuildEnv {
    pub expr_ctx: ExprContextRef,
    pub base: exec::BaseExecutorV2,
    pub stats_coll: Option<Arc<tidb_execdetails::execdetails::RuntimeStatsColl>>,
    pub enable_vectorized_expression: bool,
    pub track_aggregate_memory_usage: bool,
    pub enable_parallel_hashagg_spill: bool,
    pub hash_agg_final_concurrency: i64,
    pub hash_agg_partial_concurrency: i64,
    pub prefetched_sql_digests: Option<Arc<tidb_sessionctx::expropt::PrefetchedSqlDigests>>,
    pub restricted_sql_executor: Option<tidb_sessionctx::expropt::SQLExecutorRef>,
    pub stmt_mem_tracker: Option<Arc<Tracker>>,
}

impl AggBuildEnv {
    /// The values of the session.
    // glue: the session values buildHashAggFromChildExec / buildStreamAggFromChildExec read (N2)
    pub fn from_session(sctx: &dyn SessionContext) -> AggBuildEnv {
        let vars = sctx.get_session_vars();
        AggBuildEnv {
            expr_ctx: sctx.get_expr_ctx(),
            base: new_base_executor_v2(vars, &sctx.sql_killer(), None, 0, Vec::new()),
            stats_coll: vars.stmt_ctx().runtime_stats_coll.clone(),
            enable_vectorized_expression: vars.enable_vectorized_expression,
            track_aggregate_memory_usage: vars.track_aggregate_memory_usage,
            enable_parallel_hashagg_spill: vars.enable_parallel_hashagg_spill,
            hash_agg_final_concurrency: vars.hash_agg_final_concurrency(),
            hash_agg_partial_concurrency: vars.hash_agg_partial_concurrency(),
            prefetched_sql_digests: sctx.prefetched_sql_digests(),
            restricted_sql_executor: sctx.get_restricted_sql_executor(),
            stmt_mem_tracker: vars.stmt_ctx().mem_tracker.clone(),
        }
    }

    /// A copy (the prototype base without children).
    // glue: copy of the captured session values
    pub fn copy(&self) -> AggBuildEnv {
        AggBuildEnv {
            expr_ctx: Arc::clone(&self.expr_ctx),
            base: self.base.clone_without_children(),
            stats_coll: self.stats_coll.clone(),
            enable_vectorized_expression: self.enable_vectorized_expression,
            track_aggregate_memory_usage: self.track_aggregate_memory_usage,
            enable_parallel_hashagg_spill: self.enable_parallel_hashagg_spill,
            hash_agg_final_concurrency: self.hash_agg_final_concurrency,
            hash_agg_partial_concurrency: self.hash_agg_partial_concurrency,
            prefetched_sql_digests: self.prefetched_sql_digests.clone(),
            restricted_sql_executor: self.restricted_sql_executor.clone(),
            stmt_mem_tracker: self.stmt_mem_tracker.clone(),
        }
    }

    /// Wraps `child_exec` with per-operator lazy full-snapshot async prefetch and returns an
    /// armed `ExprContextRef` when `group_by_items` or `agg_funcs` evaluate
    /// `TIDB_DECODE_SQL_DIGESTS` (`#1526` PR-2).
    // glue: per-operator lazy TIDB_DECODE_SQL_DIGESTS child wrapper for HashAgg / StreamAgg (#1526)
    fn maybe_wrap_agg_child(
        &self,
        child_exec: Box<dyn Executor>,
        group_by_items: &[ExprRef],
        agg_funcs: &[AggFuncDesc],
    ) -> (Box<dyn Executor>, ExprContextRef) {
        if !crate::decode_sql_digests::agg_has_decode_sql_digests(group_by_items, agg_funcs) {
            return (child_exec, Arc::clone(&self.expr_ctx));
        }
        let Some(prefetch) = crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_parts(
            self.expr_ctx.get_eval_ctx(),
            self.prefetched_sql_digests.clone(),
            self.restricted_sql_executor.clone(),
            self.stmt_mem_tracker.clone(),
            crate::decode_sql_digests::TriggerCondition::Side(0),
        ) else {
            return (child_exec, Arc::clone(&self.expr_ctx));
        };
        let armed_expr_ctx = prefetch.armed_expr_ctx(Arc::clone(&self.expr_ctx));
        let wrapped = crate::decode_sql_digests::wrap_child_with_prefetch_from_proto(
            child_exec, prefetch, 0, &self.base,
        );
        (wrapped, armed_expr_ctx)
    }

    /// `exec.NewBaseExecutor(b.sctx, schema, id, children...)` from the prototype.
    // glue: NewBaseExecutor through BaseExecutorV2.BuildNewBaseExecutorV2 of the captured base
    pub fn new_base_executor(
        &self,
        schema: &Schema,
        id: i32,
        children: Vec<Box<dyn Executor>>,
    ) -> exec::BaseExecutor {
        exec::BaseExecutor {
            base: self.base.build_new_base_executor_v2(
                self.stats_coll.as_ref(),
                Some(schema.clone()),
                id as isize,
                children,
            ),
        }
    }
}

/// buildStreamAggFromChildExec: the stream aggregation executor over `child_exec`.
///
/// Takes the plan's schema, id, group-by items, and aggregate functions (also called directly
/// by unit/govec tests with synthetic plans). `v.IsFinalAgg()` is computed on the aggregate
/// functions as Go does. The executor gets the session values it reads (N2) from `env`. An
/// aggregate function that `aggfuncs.Build` cannot build yet is an error; Go's `Build` has no
/// error.
// go: executorBuilder.buildStreamAggFromChildExec L2 (plan fields passed in; the session values from AggBuildEnv; Build's temporary blocked error is returned)
pub fn build_stream_agg_from_child_exec_with_env(
    env: &AggBuildEnv,
    child_exec: Option<Box<dyn Executor>>,
    schema: &Schema,
    id: i32,
    group_by_items: &[ExprRef],
    agg_funcs: &[AggFuncDesc],
) -> Result<StreamAggExec, Error> {
    let (child_exec, expr_ctx) = env.maybe_wrap_agg_child(
        child_exec.expect("invalid memory address or nil pointer dereference"),
        group_by_items,
        agg_funcs,
    );
    let expr_ctx = &expr_ctx;
    let mut e = new_stream_agg_exec(
        env.new_base_executor(schema, id, vec![child_exec]),
        new_vec_group_checker(
            expr_ctx.get_eval_ctx(),
            env.enable_vectorized_expression,
            group_by_items.to_vec(),
        ),
        expr_ctx.get_eval_ctx(),
        env.track_aggregate_memory_usage,
    );
    e.agg_funcs = Vec::with_capacity(agg_funcs.len());

    if !group_by_items.is_empty() || is_all_first_row(agg_funcs) {
        e.default_val = None;
    } else {
        // Only do this for final agg, see issue `#35295`, `#30923`
        if is_final_agg(agg_funcs) {
            let default_val = e
                .base
                .base
                .alloc
                .new_chunk_with_capacity(exec::ret_types(&e), 1, 1);
            e.default_val = Some(default_val);
        }
    }
    for (i, agg_desc) in agg_funcs.iter().enumerate() {
        let agg_func = aggfuncs::build(&**expr_ctx, agg_desc, i as isize)?;
        e.agg_funcs.push(agg_func);
        if let Some(default_val) = &mut e.default_val {
            let value = agg_desc.get_default_value();
            default_val.append_datum(i, &value);
        }
    }

    tidb_metrics::expensive(tidb_metrics::ExpensiveExec::StreamAgg);
    Ok(e)
}

/// buildHashAggFromChildExec: the hash aggregation executor over `child_exec`.
///
/// Takes the plan's schema, id, group-by items, and aggregate functions (also called directly
/// by unit/govec tests with synthetic plans); the session values from `env`.
// go: executorBuilder.buildHashAggFromChildExec L2 (plan fields passed in; the session values from AggBuildEnv; Build's temporary blocked error is returned)
pub fn build_hash_agg_from_child_exec_with_env(
    env: &AggBuildEnv,
    child_exec: Option<Box<dyn Executor>>,
    schema: &Schema,
    id: i32,
    group_by_items: &[ExprRef],
    agg_funcs: &[AggFuncDesc],
) -> Result<HashAggExec, Error> {
    let (child_exec, expr_ctx) = env.maybe_wrap_agg_child(
        child_exec.expect("invalid memory address or nil pointer dereference"),
        group_by_items,
        agg_funcs,
    );
    let expr_ctx = &expr_ctx;
    let final_con = env.hash_agg_final_concurrency;
    let partial_con = env.hash_agg_partial_concurrency;

    let mut e = new_hash_agg_exec(
        env.new_base_executor(schema, id, vec![child_exec]),
        group_by_items.to_vec(),
        expr_ctx.get_eval_ctx(),
        env.enable_vectorized_expression,
        env.track_aggregate_memory_usage,
        env.enable_parallel_hashagg_spill,
        partial_con.max(0) as usize,
        final_con.max(0) as usize,
    );
    e.partial_agg_funcs = Vec::with_capacity(agg_funcs.len());

    if !group_by_items.is_empty() || is_all_first_row(agg_funcs) {
        e.default_val = None;
    } else if is_final_agg(agg_funcs) {
        let default_val = e
            .base
            .base
            .alloc
            .new_chunk_with_capacity(exec::ret_types(&e), 1, 1);
        e.default_val = Some(default_val);
    }

    for agg_desc in agg_funcs {
        if agg_desc.has_distinct || !agg_desc.order_by_items.is_empty() {
            e.is_unparallel_exec = true;
        }
    }
    // When both tidb_hashagg_final_concurrency and tidb_hashagg_partial_concurrency are
    // 1 (or either is <= 0), execute single-threaded.
    if final_con <= 0 || partial_con <= 0 || (final_con == 1 && partial_con == 1) {
        e.is_unparallel_exec = true;
    }

    let mut partial_ordinal: isize = 0;
    for (i, agg_desc) in agg_funcs.iter().enumerate() {
        if e.is_unparallel_exec {
            let agg_func = aggfuncs::build(&**expr_ctx, agg_desc, i as isize)?;
            e.push_partial_agg_func(agg_func);
        } else {
            let mut ordinal = vec![partial_ordinal];
            partial_ordinal += 1;
            if agg_desc.base.name == tidb_expression::ast_funcs::AggFuncAvg {
                ordinal.push(partial_ordinal + 1);
                partial_ordinal += 1;
            }
            let (partial_agg_desc, final_desc) = agg_desc.split(&ordinal);
            let partial_agg_func = aggfuncs::build(&**expr_ctx, &partial_agg_desc, i as isize)?;
            let mut final_agg_func = aggfuncs::build(&**expr_ctx, &final_desc, i as isize)?;
            if let (Some(partial_fn), Some(final_fn)) =
                (partial_agg_func.as_ref(), final_agg_func.as_mut())
                && let Some(truncated) = partial_fn.get_truncated()
            {
                final_fn.set_truncated(truncated);
            }
            e.push_partial_agg_func(partial_agg_func);
            e.push_final_agg_func(final_agg_func);
        }
        if let Some(default_val) = &mut e.default_val {
            let value = agg_desc.get_default_value();
            default_val.append_datum(i, &value);
        }
    }

    tidb_metrics::expensive(tidb_metrics::ExpensiveExec::HashAgg);
    Ok(e)
}

/// `v.IsFinalAgg()` of the stream aggregation plan: the plan (D10.1) is not ported, so it is
/// computed on the plan's aggregate functions, as Go's `basePhysicalAgg.IsFinalAgg` does.
// glue: basePhysicalAgg.IsFinalAgg on the plan's aggregate functions (the plan is D10.1)
fn is_final_agg(agg_funcs: &[AggFuncDesc]) -> bool {
    if let Some(first) = agg_funcs.first() {
        return first.mode == AggFunctionMode::FinalMode
            || first.mode == AggFunctionMode::CompleteMode;
    }
    false
}

/// `sortexec.SortExec{BaseExecutor: exec.NewBaseExecutor(b.sctx, v.Schema(), v.ID(),
/// childExec), ByItems: v.ByItems, ExecSchema: v.Schema()}`, shared by `buildSort` and
/// `buildTopN`.
// glue: the SortExec composite literal of buildSort / buildTopN
fn new_sort_exec_of(
    sctx: &dyn SessionContext,
    schema: &Schema,
    ret_field_types: Option<RetFieldTypes>,
    id: i32,
    child_exec: Option<Box<dyn Executor>>,
    by_items: &[ByItems],
) -> SortExec {
    let killer = sctx.sql_killer();
    let vars = sctx.get_session_vars();
    let (child_exec, sort_prefetch) = crate::decode_sql_digests::maybe_wrap_single_child(
        sctx,
        child_exec.expect("invalid memory address or nil pointer dereference"),
        crate::decode_sql_digests::by_items_have_decode_sql_digests(by_items),
    );
    let mut expr_ctx = sctx.get_expr_ctx();
    if let Some(ref p) = sort_prefetch {
        expr_ctx = p.armed_expr_ctx(expr_ctx);
    }
    new_sort_exec(
        new_base_executor_with_ret_types(
            vars,
            &killer,
            Some(schema.clone()),
            ret_field_types,
            id as isize,
            vec![child_exec],
        ),
        by_items.to_vec(),
        schema.clone(),
        expr_ctx,
        vars.mem_root.get_bytes_limit(),
        vars.executor_concurrency,
    )
}

/// buildHandleColsForExec: the handle columns of an executor reading `allColInfo` of
/// `tblInfo` (the extra handle column last for an int handle).
///
/// Go points `RetType` at the table's `c.FieldType`; the model keeps a column's field type
/// by value, so the expression columns get a shared copy each (built once per executor, not
/// per row).
// go: buildHandleColsForExec L1 [M-SHARE]
pub fn build_handle_cols_for_exec(
    tbl_info: &Arc<TableInfo>,
    all_col_info: &[Arc<ColumnInfo>],
) -> HandleCols {
    if !tbl_info.is_common_handle {
        let extra_col_pos = all_col_info.len() as isize - 1;
        let int_col = Column {
            index: extra_col_pos,
            ret_type: Arc::new(new_field_type(tidb_base::mysql::TypeLonglong)),
            ..Column::default()
        };
        return new_int_handle_cols(Arc::new(int_col));
    }
    let tbl_columns = tbl_info.columns.as_deref().unwrap_or(&[]);
    let mut tbl_cols: Vec<Column> = tbl_columns
        .iter()
        .map(|c| Column {
            ret_type: Arc::new(c.field_type.clone()),
            id: c.id,
            ..Column::default()
        })
        .collect();
    let pk_idx = find_primary_index(tbl_info).expect("a clustered table has a primary index");
    for c in pk_idx.columns.as_deref().unwrap_or(&[]) {
        for (j, col_info) in all_col_info.iter().enumerate() {
            if col_info.name.l == c.name.l {
                tbl_cols[c.offset as usize].index = j as isize;
            }
        }
    }
    let tbl_cols: Vec<Arc<Column>> = tbl_cols.into_iter().map(Arc::new).collect();
    HandleCols::Common(new_common_handle_cols(
        Arc::clone(tbl_info),
        Arc::clone(pk_idx),
        &tbl_cols,
    ))
}

impl ExecutorBuilder {
    /// `getSnapshotTS` returns for-update-ts if in insert/update/delete/lock statement
    /// otherwise the isolation read ts. Please notice that in RC isolation, the above two ts
    /// are the same.
    ///
    /// The for-update TS is the write path's (DML and locking reads, block X): tidb-rs never
    /// builds those executors.
    // go: executorBuilder.getSnapshotTS L2 (the for-update TS of DML / locking reads is blocked-by:X)
    pub async fn get_snapshot_ts(&mut self, sctx: &mut dyn SessionContext) -> Result<u64, Error> {
        if self.for_data_reader_builder {
            return Ok(self.data_reader_ts);
        }

        if self.in_insert_stmt
            || self.in_update_stmt
            || self.in_delete_stmt
            || self.in_select_lock_stmt
        {
            // txnManager.GetStmtForUpdateTS()
            return Err(blocked("X", "the for-update TS of a locking read or DML"));
        }
        sctx.get_stmt_read_ts().await
    }

    /// getSnapshot get the appropriate snapshot from txnManager and set the relevant
    /// snapshot options before return.
    // go: executorBuilder.getSnapshot L2 (the for-update snapshot of DML / locking reads is blocked-by:X)
    pub async fn get_snapshot(
        &mut self,
        sctx: &mut dyn SessionContext,
    ) -> Result<Arc<dyn Snapshot>, Error> {
        let snapshot = if self.in_insert_stmt
            || self.in_update_stmt
            || self.in_delete_stmt
            || self.in_select_lock_stmt
        {
            // txnManager.GetSnapshotWithStmtForUpdateTS()
            return Err(blocked("X", "a for-update snapshot (DML, locking read)"));
        } else {
            sctx.get_snapshot_with_stmt_read_ts().await?
        };

        let sess_vars = sctx.get_session_vars();
        // glue: Go sets kv.ReplicaRead on the snapshot in pkg/sessiontxn/isolation/base.go:439/449
        // rather than in executorBuilder.getSnapshot; forwarding it here ensures PointGet and
        // other snapshot reads receive ReplicaRead + MatchStoreLabels cleanly.
        let replica_read_type = sess_vars.get_replica_read();
        snapshot.set_option(kvopt::ReplicaRead, Box::new(replica_read_type));
        snapshot.set_option(
            kvopt::ReadReplicaScope,
            Box::new(self.read_replica_scope.clone()),
        );
        snapshot.set_option(kvopt::TaskID, Box::new(sess_vars.stmt_ctx().task_id));
        snapshot.set_option(
            kvopt::TiKVClientReadTimeout,
            Box::new(sess_vars.get_tikv_client_read_timeout()),
        );
        snapshot.set_option(
            kvopt::ResourceGroupName,
            Box::new(sess_vars.stmt_ctx().resource_group_name.clone()),
        );
        snapshot.set_option(
            kvopt::ExplicitRequestSourceType,
            Box::new(sess_vars.explicit_request_source_type.clone()),
        );

        if replica_read_type.is_closest_read()
            && self.read_replica_scope != GlobalTxnScope
            && !self.read_replica_scope.is_empty()
        {
            snapshot.set_option(
                kvopt::MatchStoreLabels,
                Box::new(vec![metapb::StoreLabel {
                    key: DCLabelKey.to_owned(),
                    value: self.read_replica_scope.clone(),
                }]),
            );
        }

        Ok(snapshot)
    }

    // go: executorBuilder.buildIndexUsageReporter L1
    pub fn build_index_usage_reporter(
        &self,
        sctx: &dyn SessionContext,
        plan: &dyn PhysicalPlan,
    ) -> Option<IndexUsageReporter> {
        build_index_usage_reporter(sctx, plan)
    }

    // go: executorBuilder.validCanReadTemporaryOrCacheTable L1
    pub fn valid_can_read_temporary_or_cache_table(
        &self,
        sctx: &dyn SessionContext,
        tbl: &TableInfo,
    ) -> Result<(), Error> {
        self.valid_can_read_temporary_table(sctx, tbl)?;
        self.valid_can_read_cache_table(sctx, tbl)
    }

    // go: executorBuilder.validCanReadCacheTable L1
    pub fn valid_can_read_cache_table(
        &self,
        sctx: &dyn SessionContext,
        tbl: &TableInfo,
    ) -> Result<(), Error> {
        if tbl.table_cache_status_type == TableCacheStatusDisable {
            return Ok(());
        }

        let session_vars = sctx.get_session_vars();

        // Temporary table can't switch into cache table. so the following code will not cause confusion
        if session_vars.state.txn_ctx.is_staleness || self.is_staleness {
            return Err(Error::plain("can not stale read cache table"));
        }

        Ok(())
    }

    // go: executorBuilder.validCanReadTemporaryTable L1
    pub fn valid_can_read_temporary_table(
        &self,
        sctx: &dyn SessionContext,
        tbl: &TableInfo,
    ) -> Result<(), Error> {
        if tbl.temp_table_type == TempTableNone {
            return Ok(());
        }

        // Some tools like dumpling use history read to dump all table's records and will be fail if we return an error.
        // So we do not check SnapshotTS here

        let session_vars = sctx.get_session_vars();

        if tbl.temp_table_type == TempTableLocal && session_vars.snapshot_ts != 0 {
            return Err(Error::plain(
                "can not read local temporary table when 'tidb_snapshot' is set",
            ));
        }

        if session_vars.state.txn_ctx.is_staleness || self.is_staleness {
            return Err(Error::plain("can not stale read temporary table"));
        }

        Ok(())
    }

    /// Looks up a cached table's snapshot at `start_ts` (`pkg/executor/builder.go:5955`
    /// `getCacheTable`, D12.1 / D06.4 part 2 C2).
    ///
    /// - Cache hit: marks `StmtCtx.read_from_table_cache = true` and returns `Some(cache_data)`.
    /// - Loading in progress: returns `None` without re-triggering `update_lock_for_read`.
    /// - Cache miss: triggers async `update_lock_for_read` on `ControlRuntime` unless in
    ///   `EXPLAIN` / `DELETE` / `UPDATE`, and returns `None` (caller falls back to TiKV).
    /// - Missing table in InfoSchema: records `ErrTableNotExists` in `self.err` and returns `None`.
    // go: executorBuilder.getCacheTable L1
    pub async fn get_cache_table(
        &mut self,
        sctx: &mut dyn SessionContext,
        tbl_info: &TableInfo,
        start_ts: u64,
    ) -> Option<Arc<tidb_infoschema::table::ImmutableKvCache>> {
        let tbl = match self.is.as_ref() {
            Some(is) => match is
                .table_by_id_checked(tidb_infoschema::infoschema_v2::Ctx::default(), tbl_info.id)
                .await
            {
                Ok(t) => t,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            },
            None => None,
        };
        let Some(tbl) = tbl else {
            let current_db = sctx.get_session_vars().current_db.clone();
            self.err = Some(
                tidb_infoschema::error::ErrTableNotExists.gen_with_stack_by_args(vec![
                    tidb_base::gofmt::Arg::from(current_db),
                    tidb_base::gofmt::Arg::from(tbl_info.name.o.clone()),
                ]),
            );
            return None;
        };
        let cached_tbl = tbl.as_cached_table()?;
        let lease_secs = tidb_sessionctx::variable::tidb_vars::TableCacheLease
            .load(std::sync::atomic::Ordering::SeqCst)
            .max(0) as u64;
        let lease_duration = std::time::Duration::from_secs(lease_secs);
        let (cache_data, loading) = cached_tbl.try_read_from_cache(start_ts, lease_duration);
        if let Some(cache_data) = cache_data {
            sctx.get_session_vars()
                .stmt_ctx()
                .read_from_table_cache
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return Some(cache_data);
        }
        if loading {
            return None;
        }
        if !sctx.get_session_vars().stmt_ctx().in_explain_stmt
            && !self.in_delete_stmt
            && !self.in_update_stmt
        {
            cached_tbl.update_lock_for_read(start_ts, lease_duration);
        }
        None
    }

    /// `buildUnionScanExec` builds a [`crate::union_scan::UnionScanExec`] (`builder.go:1370`).
    // go: executorBuilder.buildUnionScanExec L1 [M-CTX]
    pub async fn build_union_scan_exec(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &tidb_planner::core::physical_plans::PhysicalUnionScan,
    ) -> Option<Box<dyn Executor>> {
        let ori_encounter = self.encounter_union_scan;
        self.encounter_union_scan = true;
        let child_plan = v.children().first().cloned();
        let reader = self.build(sctx, child_plan.as_ref()).await;
        self.encounter_union_scan = ori_encounter;
        if self.err.is_some() {
            return None;
        }
        let reader = reader?;
        self.build_union_scan_from_reader(sctx, reader, v).await
    }

    /// `buildUnionScanFromReader` builds a [`crate::union_scan::UnionScanExec`] around `reader`
    /// (`builder.go:1404`).
    // go: executorBuilder.buildUnionScanFromReader L1 [M-CTX]
    pub async fn build_union_scan_from_reader(
        &mut self,
        sctx: &mut dyn SessionContext,
        reader: Box<dyn Executor>,
        v: &tidb_planner::core::physical_plans::PhysicalUnionScan,
    ) -> Option<Box<dyn Executor>> {
        let start_ts = match self.get_snapshot_ts(sctx).await {
            Ok(ts) => ts,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        let vars = sctx.get_session_vars();
        let base = new_base_executor_v2_with_ret_types(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.sealed_ret_field_types().cloned(),
            v.id() as isize,
            Vec::new(),
        );
        let mut expr_ctx = sctx.get_expr_ctx();
        let stmt_ctx = vars.stmt_ctx_arc();
        let loc = vars.location();
        let sql_mode = tidb_base::mysql::SQLMode(vars.sql_mode);
        let connection_id = vars.connection_id;
        let enable_vectorized_expression = vars.enable_vectorized_expression;
        let in_dml = self.in_update_stmt || self.in_delete_stmt || self.in_insert_stmt;
        let sql_digest_prefetch =
            if crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.conditions) {
                crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_session(
                    &*sctx,
                    crate::decode_sql_digests::TriggerCondition::Side(0),
                )
            } else {
                None
            };
        if let Some(ref p) = sql_digest_prefetch {
            expr_ctx = p.armed_expr_ctx(expr_ctx);
        }
        match build_union_scan_from_reader_inner(
            reader,
            v,
            base,
            expr_ctx,
            stmt_ctx,
            loc,
            sql_mode,
            connection_id,
            start_ts,
            in_dml,
            enable_vectorized_expression,
            None,
            sql_digest_prefetch,
        ) {
            Ok(exec) => Some(exec),
            Err(err) => {
                self.err = Some(err);
                None
            }
        }
    }
}

// go: collectColIdxFromByItems L1
fn collect_col_idx_from_by_items(
    by_items: &[tidb_planner::util::ByItems],
    cols: &[Arc<ColumnInfo>],
) -> Result<Vec<usize>, Error> {
    let mut col_idxs = Vec::new();
    for item in by_items {
        let tidb_expression::Expr::Column(col) = &*item.expr else {
            return Err(Error::plain(
                "Not support non-column in orderBy pushed down",
            ));
        };
        for (i, c) in cols.iter().enumerate() {
            if c.id == col.id {
                col_idxs.push(i);
                break;
            }
        }
    }
    Ok(col_idxs)
}

/// Shared implementation of `buildUnionScanFromReader` used by both `ExecutorBuilder` and
/// `DataReaderBuilder::build_union_scan_for_index_join` (which runs without `&mut SessionContext`
/// under N2).
#[allow(clippy::too_many_arguments)]
// glue: shared helper for executorBuilder.buildUnionScanFromReader & dataReaderBuilder.buildUnionScanForIndexJoin (N2)
fn build_union_scan_from_reader_inner(
    mut reader: Box<dyn Executor>,
    v: &tidb_planner::core::physical_plans::PhysicalUnionScan,
    base: exec::BaseExecutorV2,
    expr_ctx: ExprContextRef,
    stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>,
    loc: Arc<tidb_base::gostd::time::Location>,
    sql_mode: tidb_base::mysql::SQLMode,
    connection_id: u64,
    start_ts: u64,
    in_dml: bool,
    enable_vectorized_expression: bool,
    pre_resolved_cache: Option<Option<Arc<tidb_infoschema::table::ImmutableKvCache>>>,
    sql_digest_prefetch: Option<Arc<crate::decode_sql_digests::LazyFullSnapshotPrefetch>>,
) -> Result<Box<dyn Executor>, Error> {
    // If reader is UnionExec (partition table), wrap each child recursively.
    if reader
        .as_any()
        .and_then(|a| a.downcast_ref::<crate::unionexec::UnionExec>())
        .is_some()
    {
        let children = reader.base_mut().meta.replace_children(Vec::new());
        let mut wrapped = Vec::with_capacity(children.len());
        for child in children {
            let child_base = base.clone_without_children();
            wrapped.push(build_union_scan_from_reader_inner(
                child,
                v,
                child_base,
                Arc::clone(&expr_ctx),
                Arc::clone(&stmt_ctx),
                Arc::clone(&loc),
                sql_mode,
                connection_id,
                start_ts,
                in_dml,
                enable_vectorized_expression,
                pre_resolved_cache
                    .as_ref()
                    .map(|o| o.as_ref().map(Arc::clone)),
                sql_digest_prefetch.clone(),
            )?);
        }
        let _ = reader.base_mut().meta.replace_children(wrapped);
        return Ok(reader);
    }

    // Check skip cases first (Go `builder.go:1534-1537`): PointGet, BatchPointGet, TableDual,
    // TableSample are returned unchanged without wrapping in UnionScanExec.
    let skip_union_scan = {
        let target: &dyn Executor = if let Some(sel) = reader
            .as_any()
            .and_then(|a| a.downcast_ref::<crate::select::SelectionExec>())
        {
            sel.base().meta.child_ref(0).unwrap_or(reader.as_ref())
        } else {
            reader.as_ref()
        };
        target.as_any().is_some_and(|a| {
            a.downcast_ref::<crate::point_get::PointGetExecutor>()
                .is_some()
                || a.downcast_ref::<crate::batch_point_get::BatchPointGetExec>()
                    .is_some()
                || a.downcast_ref::<crate::select::TableDualExec>().is_some()
                || a.downcast_ref::<crate::sample::TableSampleExecutor>()
                    .is_some()
        })
    };
    if skip_union_scan {
        return Ok(reader);
    }

    let collators: Vec<&'static dyn tidb_types::collate::Collator> = base
        .meta
        .ret_field_types()
        .iter()
        .map(|tp| tidb_types::collate::get_collator(tp.get_collate()))
        .collect();
    let (conditions, conditions_with_vir_col) =
        tidb_planner::core::find_best_task::split_sel_conds_with_virtual_column(&v.conditions);

    let mut us = crate::union_scan::UnionScanExec {
        base: exec::BaseExecutor { base },
        expr_ctx,
        stmt_ctx: Arc::clone(&stmt_ctx),
        loc,
        sql_mode,
        connection_id,
        conditions,
        conditions_with_vir_col,
        columns: tidb_model::ColInfos::new(),
        table: None,
        added_rows_iter: None,
        cursor4_add_rows: None,
        virtual_column_index: Vec::new(),
        cache_table: None,
        phys_tbl_id_idx: -1,
        partition_id_map: HashSet::new(),
        keep_order: false,
        compare_exec: crate::union_scan::CompareExec {
            collators,
            used_index: Vec::new(),
            desc: false,
            need_extra_sorting: false,
            handle_cols: v.handle_cols.clone(),
        },
        enable_vectorized_expression,
        row_decoder_meta: v.sealed_row_decoder_meta().cloned(),
        sql_digest_prefetch,
    };

    // Unwrap optional SelectionExec to inspect/mutate the underlying data source reader.
    let inner_reader: &mut dyn Executor = if reader
        .as_any()
        .and_then(|a| a.downcast_ref::<crate::select::SelectionExec>())
        .is_some()
    {
        if reader.base().meta.children_len() == 0 {
            return Err(Error::plain("SelectionExec under UnionScan missing child"));
        }
        reader.base_mut().meta.children(0).as_mut()
    } else {
        reader.as_mut()
    };

    let any = inner_reader.as_any_mut().ok_or_else(|| {
        tidb_base::errors::new_no_stack_error("unexpected operator under UnionScan")
    })?;

    if let Some(x) = any.downcast_mut::<TableReaderExecutor>() {
        us.compare_exec.desc = x.desc;
        us.keep_order = x.keep_order;
        let col_idxes = collect_col_idx_from_by_items(&x.by_items, &x.columns)?;
        if !col_idxes.is_empty() {
            us.compare_exec.need_extra_sorting = true;
        }
        us.compare_exec.used_index = col_idxes;
        us.columns = x.columns.clone();
        us.table = x.table.as_ref().map(Arc::clone);
        us.virtual_column_index = x.virtual_column_index.clone();
        if let Some(pre) = pre_resolved_cache {
            us.cache_table = pre;
        } else if let Some(tbl) = x.table.as_ref().map(Arc::clone) {
            handle_cached_table(&mut us, &tbl, &stmt_ctx, start_ts, in_dml, || {
                x.set_dummy();
            });
        }
    } else if let Some(x) = any.downcast_mut::<IndexReaderExecutor>() {
        us.compare_exec.desc = x.desc;
        us.keep_order = x.keep_order;
        let col_idxes = collect_col_idx_from_by_items(&x.by_items, &x.columns)?;
        if !col_idxes.is_empty() {
            us.compare_exec.used_index = col_idxes;
            us.compare_exec.need_extra_sorting = true;
        } else {
            for ic in x.index.columns.as_deref().unwrap_or(&[]) {
                for (i, col) in x.columns.iter().enumerate() {
                    if col.name.l == ic.name.l {
                        us.compare_exec.used_index.push(i);
                        break;
                    }
                }
            }
        }
        us.columns = x.columns.clone();
        us.partition_id_map = x.partition_id_map.clone();
        us.table = x.table.as_ref().map(Arc::clone);
        if let Some(pre) = pre_resolved_cache {
            us.cache_table = pre;
        } else if let Some(tbl) = x.table.as_ref().map(Arc::clone) {
            handle_cached_table(&mut us, &tbl, &stmt_ctx, start_ts, in_dml, || {
                x.set_dummy();
            });
        }
    } else if let Some(x) = any.downcast_mut::<IndexLookUpExecutor>() {
        us.compare_exec.desc = x.desc;
        us.keep_order = x.keep_order;
        let col_idxes = collect_col_idx_from_by_items(&x.by_items, &x.columns)?;
        if !col_idxes.is_empty() {
            us.compare_exec.used_index = col_idxes;
            us.compare_exec.need_extra_sorting = true;
        } else {
            for ic in x.index.columns.as_deref().unwrap_or(&[]) {
                for (i, col) in x.columns.iter().enumerate() {
                    if col.name.l == ic.name.l {
                        us.compare_exec.used_index.push(i);
                        break;
                    }
                }
            }
        }
        us.columns = x.columns.clone();
        us.table = x.table.as_ref().map(Arc::clone);
        us.partition_id_map = x.partition_id_map.clone();
        us.virtual_column_index = if let Some(us_schema) = us.base.base.meta.get_schema() {
            crate::table_reader::build_virtual_column_index(us_schema, &us.columns)
        } else {
            Vec::new()
        };
        if let Some(pre) = pre_resolved_cache {
            us.cache_table = pre;
        } else if let Some(tbl) = x.table.as_ref().map(Arc::clone) {
            handle_cached_table(&mut us, &tbl, &stmt_ctx, start_ts, in_dml, || {
                x.set_dummy();
            });
        }
    } else if let Some(x) = any.downcast_mut::<IndexMergeReaderExecutor>() {
        if !x.by_items.is_empty() {
            us.keep_order = x.keep_order;
            us.compare_exec.desc = x.by_items[0].desc;
            us.compare_exec.used_index = collect_col_idx_from_by_items(&x.by_items, &x.columns)?;
            us.compare_exec.need_extra_sorting = true;
        }
        us.partition_id_map = x.partition_id_map.clone();
        us.columns = x.columns.clone();
        us.table = Some(Arc::clone(&x.table));
        us.virtual_column_index = if let Some(us_schema) = us.base.base.meta.get_schema() {
            crate::table_reader::build_virtual_column_index(us_schema, &us.columns)
        } else {
            Vec::new()
        };
        // Go `builder.go:1517`: IndexMerge does NOT call handleCachedTable; reads TiKV directly.
    } else {
        return Err(tidb_base::errors::new_no_stack_error(
            "unexpected operator under UnionScan",
        ));
    }

    let _ = us.base.base.meta.replace_children(vec![reader]);
    Ok(Box::new(us))
}

/// Checks cached-table state for a `UnionScanExec` child reader (`builder.go:1551`).
// go: UnionScanExec.handleCachedTable L1 [M-CTX]
fn handle_cached_table(
    us: &mut crate::union_scan::UnionScanExec,
    tbl: &TableRef,
    stmt_ctx: &tidb_sessionctx::stmtctx::StatementContext,
    start_ts: u64,
    in_dml: bool,
    set_dummy: impl FnOnce(),
) {
    if tbl.meta().table_cache_status_type == tidb_model::TableCacheStatusEnable
        && let Some(cached_tbl) = tbl.as_cached_table()
    {
        let lease_secs = tidb_sessionctx::variable::tidb_vars::TableCacheLease
            .load(Ordering::SeqCst)
            .max(0) as u64;
        let lease_duration = std::time::Duration::from_secs(lease_secs);
        let (cache_data, loading) = cached_tbl.try_read_from_cache(start_ts, lease_duration);
        if let Some(cache_data) = cache_data {
            stmt_ctx
                .read_from_table_cache
                .store(true, Ordering::Relaxed);
            set_dummy();
            us.cache_table = Some(cache_data);
        } else if !loading && !in_dml && !stmt_ctx.in_explain_stmt {
            cached_tbl.update_lock_for_read(start_ts, lease_duration);
        }
    }
}

/// buildIndexUsageReporter: the index usage reporter of a reader, when the statement
/// collects index usage.
///
/// The statement's index usage collector (`StmtCtx.IndexUsageCollector`,
/// `indexusage.StmtIndexUsageCollector`) is statistics (D11.2): no statement has one, so
/// there is no reporter (Go's nil), and the table statistics are not preloaded for it
/// (`plan.LoadTableStats`).
// go: buildIndexUsageReporter L2 (no statement has an index usage collector: D11.2)
pub fn build_index_usage_reporter(
    sctx: &dyn SessionContext,
    plan: &dyn PhysicalPlan,
) -> Option<IndexUsageReporter> {
    let _ = (sctx, plan);
    // sc.IndexUsageCollector != nil && sc.RuntimeStatsColl != nil: never (D11.2).
    None
}

impl ExecutorBuilder {
    /// corColInDistPlan checks whether there is a correlated column in any pushed-down plan's
    /// filter or projection expressions (block D12.10, carried with D12.1 Part 2A).
    // go: executorBuilder.corColInDistPlan L1
    pub fn cor_col_in_dist_plan(&self, plans: &[Plan]) -> bool {
        for p in plans {
            if let Some(x) = p.as_any().downcast_ref::<PhysicalSelection>() {
                for cond in &x.conditions {
                    if !extract_cor_columns(cond).is_empty() {
                        return true;
                    }
                }
            } else if let Some(x) = p.as_any().downcast_ref::<PhysicalProjection>() {
                for expr in &x.exprs {
                    if !extract_cor_columns(expr).is_empty() {
                        return true;
                    }
                }
            } else if let Some(x) = p.as_any().downcast_ref::<PhysicalTopN>() {
                for by_item in &x.by_items {
                    if !extract_cor_columns(&by_item.expr).is_empty() {
                        return true;
                    }
                }
            } else if let Some(x) = p.as_any().downcast_ref::<PhysicalTableScan>() {
                for cond in &x.late_materialization_filter_condition {
                    if !extract_cor_columns(cond).is_empty() {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// corColInAccess checks whether there is a correlated column in access conditions
    /// (block D12.10, carried with D12.1 Part 2A/2B).
    // go: executorBuilder.corColInAccess L1
    pub fn cor_col_in_access(&self, p: &dyn PhysicalPlan) -> bool {
        let access: &[ExprRef] = if let Some(x) = p.as_any().downcast_ref::<PhysicalTableScan>() {
            &x.access_condition
        } else if let Some(x) = p.as_any().downcast_ref::<PhysicalIndexScan>() {
            &x.access_condition
        } else {
            &[]
        };
        for cond in access {
            if !extract_cor_columns(cond).is_empty() {
                return true;
            }
        }
        false
    }
}

/// buildNoRangeTableReader constructs a [`TableReaderExecutor`] without setting its ranges.
///
/// Uses [`table_reader_schema`] instead of mutating `v`'s schema (exception A3: shared plans
/// are immutable). Static partitioned tables stop at `blocked("EXC.B", ...)` (B1).
// go: buildNoRangeTableReader L2 (read-only table_reader_schema per A3; static partition blocked-by:EXC.B (B1))
pub async fn build_no_range_table_reader(
    b: &mut ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    v: &PhysicalTableReader,
) -> Result<TableReaderExecutor, Error> {
    let schema_len = v.schema().columns.len();
    let output_offsets = (0..schema_len).map(|i| i as u32).collect();
    let dag_req = if v.store_type == TiKV {
        construct_dag_req_for_reader(sctx, &v.dag, &v.table_plans, output_offsets)?
    } else {
        let plans = if v.store_type == TiFlash {
            v.get_table_plan().map_or(&[][..], std::slice::from_ref)
        } else {
            &v.table_plans
        };
        let mut dag_req = construct_dag_req(sctx, plans, v.store_type)?;
        dag_req.set_output_offsets(output_offsets);
        SharedDag::from(dag_req)
    };
    let ts = v.get_table_scan()?;
    b.valid_can_read_temporary_or_cache_table(sctx, &ts.table)?;

    let tbl = match &b.is {
        Some(is) => {
            is.table_by_id_checked(IsCtx::background(), ts.table.id)
                .await?
        }
        None => None,
    };
    let Some(tbl) = tbl else {
        return Err(Error::plain(format!(
            "table id {} not found in infoschema",
            ts.table.id
        )));
    };
    let (is_partition, _physical_table_id) = ts.is_partition();
    check_no_static_partition(is_partition)?;

    let start_ts = b.get_snapshot_ts(sctx).await?;
    let (schema, ret_field_types) = table_reader_schema_and_ret_types(v);
    let vars = sctx.get_session_vars();
    let paging = vars.enable_paging;
    let net_data_size = v.get_net_data_size(vars);
    let base = new_base_executor_v2_with_ret_types(
        vars,
        &sctx.sql_killer(),
        Some(schema.clone()),
        ret_field_types,
        v.id() as isize,
        Vec::new(),
    );
    let tre_ctx = new_table_reader_executor_context(sctx)?;
    let index_usage_reporter = b.build_index_usage_reporter(sctx, v);

    let cor_col_in_filter = b.cor_col_in_dist_plan(&v.table_plans);
    let cor_col_in_access = v
        .table_plans
        .first()
        .is_some_and(|p| b.cor_col_in_access(p.as_ref()));

    let mut e = TableReaderExecutor {
        ctx: tre_ctx,
        base,
        index_usage_reporter,
        dag_pb: dag_req,
        start_ts,
        txn_scope: b.txn_scope.clone(),
        read_replica_scope: b.read_replica_scope.clone(),
        is_staleness: b.is_staleness,
        net_data_size,
        table: Some(tbl),
        kv_range_builder: None,
        ranges: Vec::new(),
        grouped_ranges: Vec::new(),
        group_by_col_idxs: Vec::new(),
        kv_ranges: Vec::new(),
        keep_order: ts.keep_order,
        desc: ts.desc,
        by_items: ts.by_items.clone(),
        columns: ts.columns.clone(),
        result_handler: None,
        paging,
        cor_col_in_filter,
        cor_col_in_access,
        plans: v.table_plans.clone(),
        table_plan: v.get_table_plan().cloned(),
        mem_tracker: None,
        select_result_hook: SelectResultHook::default(),
        store_type: v.store_type,
        virtual_column_index: Vec::new(),
        virtual_column_ret_field_types: Vec::new(),
        batch_cop: v.read_req_type == BatchCop,
        dummy: false,
    };
    e.build_virtual_column_info();

    if v.store_type == tidb_base::kv::TiDB
        && let Some(u) = sctx.get_session_vars().user.as_ref()
    {
        // User info is used to do privilege check. It is only used in TiDB cluster memory table.
        let mut user = tipb::UserIdentity::default();
        user.set_user_name(u.username.clone());
        user.set_user_host(u.hostname.clone());
        e.dag_pb.update(|dag| dag.set_user(user));
    }

    if let Some(tbl) = &e.table
        && tbl.meta().temp_table_type != TempTableNone
    {
        e.dummy = true;
    }

    Ok(e)
}

/// Pre-open whitelist guard for `kv.TiDB` `ClusterTable` execution (`D12.13` `CSD8a`/`CSD8c`,
/// `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §4.3).
///
/// Allows `TIFLASH_REPLICA` (`DDLOwner` forwarding) and all ported `AllTiDB` `CLUSTER_*`
/// memory tables (`CLUSTER_PROCESSLIST`, `CLUSTER_TRX_SUMMARY`, `CLUSTER_MEMORY_USAGE`,
/// `CLUSTER_MEMORY_USAGE_OPS_HISTORY`, `CLUSTER_STATEMENTS_SUMMARY*`, `CLUSTER_TIDB_TRX`,
/// Pre-open whitelist for `ClusterTable` execution (`TIFLASH_REPLICA`, `CLUSTER_SLOW_QUERY`,
/// and the 10 ported `AllTiDB` tables). Only `CLUSTER_TIDB_INDEX_USAGE` remains permanently `X`
/// (spec §6.2).
// glue: pre-open ClusterTable execution guard (CLUSTER_TIDB_INDEX_USAGE permanently X)
fn check_cluster_table_execution_supported(table_name: &str) -> Result<(), Error> {
    use tidb_infoschema::cluster as cl;
    const SUPPORTED: &[&str] = &[
        cl::TABLE_TI_FLASH_REPLICA,
        cl::ClusterTableSlowLog,
        cl::ClusterTableProcesslist,
        cl::ClusterTableTrxSummary,
        cl::ClusterTableMemoryUsage,
        cl::ClusterTableMemoryUsageOpsHistory,
        cl::ClusterTableStatementsSummary,
        cl::ClusterTableStatementsSummaryHistory,
        cl::ClusterTableStatementsSummaryEvicted,
        cl::ClusterTableTiDBTrx,
        cl::ClusterTableDeadlocks,
    ];
    if SUPPORTED
        .iter()
        .any(|name| table_name.eq_ignore_ascii_case(name))
    {
        return Ok(());
    }
    if table_name.eq_ignore_ascii_case(cl::ClusterTableTiDBIndexUsage) {
        return Err(blocked(
            "X",
            "cluster table `CLUSTER_TIDB_INDEX_USAGE` (pkg/statistics/handle/usage/indexusage is permanently X)",
        ));
    }
    Err(tidb_base::errors::errorf(
        "unsupported cluster table `%v`",
        &[tidb_base::gofmt::Arg::from(table_name.to_owned())],
    ))
}

/// assertByItemsAreColumns asserts that all expressions in `by_items` are `Column` types.
/// This function is used to validate `PhysicalIndexScan` and `PhysicalTableScan` `ByItems`
/// (block D12.0, carried with D12.1 Part 2A).
// go: assertByItemsAreColumns L1
pub fn assert_by_items_are_columns(by_items: &[ByItems]) {
    debug_assert!(
        by_items
            .iter()
            .all(|by_item| matches!(by_item.expr.as_ref(), Expr::Column(_))),
        "The executor only supports Column type in ByItems"
    );
}

/// Pre-`open()` guard for static partition pruning mode (architecture exception B1, `EXC.B`)
/// in `build_no_range_table_reader`, `build_table_reader_inner`, `build_no_range_index_reader`,
/// `build_index_reader`, `build_index_look_up_reader`, `build_index_merge_reader`, and
/// `build_table_req`.
// glue: pre-open B1 static-partition guard for reader builders (EXC.B)
pub(crate) fn check_no_static_partition(is_partition: bool) -> Result<(), Error> {
    if is_partition {
        return Err(blocked("EXC.B", "static partition pruning mode (B1)"));
    }
    Ok(())
}

/// Result of [`ExecutorBuilder::build_table_reader_inner`]: either a `TableReaderExecutor`
/// or a zero-row `TableDualExec` when dynamic partition pruning eliminates every partition.
// glue: typed variant of Go's buildTableReader return (TableReaderExecutor vs TableDualExec)
pub enum TableReaderBuild {
    Reader(Box<TableReaderExecutor>),
    Dual(Box<TableDualExec>),
}

// go: fullRangePartition L1
pub(crate) fn full_range_partition(idx_arr: &[isize]) -> bool {
    idx_arr.len() == 1 && idx_arr[0] == tidb_planner::core::rule_partition_processor::FullRange
}

// go: partitionPruning L1
pub(crate) fn partition_pruning_exec(
    sctx: &mut dyn SessionContext,
    tbl: &dyn PartitionedTable,
    plan_part_info: Option<&tidb_planner::core::physical_plans::PhysPlanPartInfo>,
) -> Result<Vec<Arc<dyn PhysicalTable>>, Error> {
    let (pruning_conds, partition_names, columns, column_names) = match plan_part_info {
        Some(info) => (
            info.pruning_conds.as_slice(),
            info.partition_names.as_slice(),
            info.columns.as_slice(),
            info.column_names.as_slice(),
        ),
        None => (&[][..], &[][..], &[][..], &[][..]),
    };
    let idx_arr = {
        let parts = sctx.get_plan_ctx();
        let vars = sctx.get_session_vars_mut();
        let plan_ctx = parts.into_plan_ctx(vars);
        tidb_planner::core::partition_prune::partition_pruning(
            &plan_ctx,
            tbl,
            pruning_conds,
            partition_names,
            columns,
            column_names,
        )?
    };
    let pi = tbl
        .meta()
        .get_partition_info()
        .ok_or_else(|| Error::plain(format!("table {} is not partitioned", tbl.meta().id)))?;
    let defs = pi.definitions.as_deref().unwrap_or(&[]);
    if full_range_partition(&idx_arr) {
        let mut ret = Vec::with_capacity(defs.len());
        for def in defs {
            let p = tbl.get_partition(def.id).ok_or_else(|| {
                Error::plain(format!(
                    "partition {} not found on table {}",
                    def.id,
                    tbl.meta().id
                ))
            })?;
            ret.push(p);
        }
        Ok(ret)
    } else {
        let mut ret = Vec::with_capacity(idx_arr.len());
        for &idx in &idx_arr {
            let pid = defs[idx as usize].id;
            let p = tbl.get_partition(pid).ok_or_else(|| {
                Error::plain(format!(
                    "partition {} not found on table {}",
                    pid,
                    tbl.meta().id
                ))
            })?;
            ret.push(p);
        }
        Ok(ret)
    }
}

// go: getPartitionIDsAfterPruning L1
pub(crate) fn get_partition_ids_after_pruning(
    sctx: &mut dyn SessionContext,
    tbl: &dyn PartitionedTable,
    phys_plan_part_info: Option<&tidb_planner::core::physical_plans::PhysPlanPartInfo>,
) -> Result<HashSet<i64>, Error> {
    let Some(info) = phys_plan_part_info else {
        return Err(Error::plain(
            "physPlanPartInfo in getPartitionIDsAfterPruning must not be nil",
        ));
    };
    let idx_arr = {
        let parts = sctx.get_plan_ctx();
        let vars = sctx.get_session_vars_mut();
        let plan_ctx = parts.into_plan_ctx(vars);
        tidb_planner::core::partition_prune::partition_pruning(
            &plan_ctx,
            tbl,
            &info.pruning_conds,
            &info.partition_names,
            &info.columns,
            &info.column_names,
        )?
    };
    let pi = tbl
        .meta()
        .get_partition_info()
        .ok_or_else(|| Error::plain(format!("table {} is not partitioned", tbl.meta().id)))?;
    let defs = pi.definitions.as_deref().unwrap_or(&[]);
    if full_range_partition(&idx_arr) {
        let mut ret = HashSet::with_capacity(defs.len());
        for def in defs {
            ret.insert(def.id);
        }
        Ok(ret)
    } else {
        let mut ret = HashSet::with_capacity(idx_arr.len());
        for &idx in &idx_arr {
            ret.insert(defs[idx as usize].id);
        }
        Ok(ret)
    }
}

impl ExecutorBuilder {
    /// buildTableReader builds a table reader executor (or a zero-row [`TableDualExec`] when
    /// dynamic partition pruning eliminates every partition).
    // go: executorBuilder.buildTableReader L2 (A3 read-only table_reader_schema; TiFlash/MPP blocked-by:DEF.MPP; static partition blocked-by:EXC.B (B1); pre-Open fallback guards)
    pub async fn build_table_reader(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalTableReader,
    ) -> Option<Box<dyn Executor>> {
        match self.build_table_reader_inner(sctx, v).await? {
            TableReaderBuild::Reader(e) => Some(e),
            TableReaderBuild::Dual(d) => Some(d),
        }
    }

    /// Typed inner helper for [`ExecutorBuilder::build_table_reader`] (used by tests that attach
    /// a [`SelectResultHook`] directly to [`TableReaderExecutor`]).
    // glue: typed inner helper for buildTableReader
    pub async fn build_table_reader_inner(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalTableReader,
    ) -> Option<TableReaderBuild> {
        // Check TiFlash / MPP before mutating statement state so fallback leaves SessionVars clean.
        if v.store_type == TiFlash || v.read_req_type != Cop {
            // TiFlash / MPP / BatchCop TableReader is not ported (DEF.MPP).
            self.err = Some(blocked("DEF.MPP", "TiFlash / MPP / BatchCop TableReader"));
            return None;
        }

        let ts = match v.get_table_scan() {
            Ok(ts) => ts,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        if v.store_type == tidb_base::kv::TiDB
            && let Err(err) = check_cluster_table_execution_supported(&ts.table.name.o)
        {
            self.err = Some(err);
            return None;
        }
        assert_by_items_are_columns(&ts.by_items);

        // Pre-Open fallback guards (spec §11.1, §11.2): detect unsupported branches before
        // sharing StatementContext or opening any executor.
        if let Err(err) = check_no_static_partition(ts.is_partition().0) {
            self.err = Some(err);
            return None;
        }

        // Write StatementContext.TableIDs before build_no_range_table_reader shares
        // StatementContext with BaseExecutorV2 (same N2 pattern as buildPointGet, spec §4).
        // `valid_can_read_temporary_or_cache_table` runs inside `build_no_range_table_reader`
        // after `construct_dag_req` to preserve Go's error precedence; on any error we restore
        // `is_tikv` and `table_ids` below before returning.
        let prev_is_tikv = sctx
            .get_session_vars()
            .stmt_ctx()
            .is_tikv
            .load(Ordering::SeqCst);
        if v.store_type == TiKV {
            sctx.get_session_vars()
                .stmt_ctx()
                .is_tikv
                .store(true, Ordering::SeqCst);
        }
        let prev_table_ids_len = sctx.get_session_vars().stmt_ctx().table_ids_len();
        sctx.get_session_vars()
            .stmt_ctx()
            .append_table_id(ts.table.id);

        let mut ret = match build_no_range_table_reader(self, sctx, v).await {
            Ok(e) => e,
            Err(err) => {
                // Restore StatementContext on error/fallback (spec §11.2).
                sctx.get_session_vars()
                    .stmt_ctx()
                    .is_tikv
                    .store(prev_is_tikv, Ordering::SeqCst);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .truncate_table_ids(prev_table_ids_len);
                self.err = Some(err);
                return None;
            }
        };

        ret.ranges = ts.ranges.clone();
        ret.grouped_ranges = ts.grouped_ranges.clone();
        ret.group_by_col_idxs = ts.group_by_col_idxs.clone();

        if sctx
            .get_session_vars()
            .stmt_ctx()
            .use_dynamic_partition_prune()
            && !ts.is_partition().0
            && ts.table.get_partition_info().is_some()
        {
            let tbl_ref = ret.table.as_ref().map(Arc::clone);
            let pt_res: Result<Vec<Arc<dyn PhysicalTable>>, Error> =
                match tbl_ref.as_deref().and_then(|t| t.get_partitioned_table()) {
                    Some(pt) => partition_pruning_exec(sctx, pt, v.plan_part_info.as_deref()),
                    None => Err(Error::plain(format!(
                        "table {} is not partitioned",
                        ts.table.id
                    ))),
                };
            let mut partitions = match pt_res {
                Ok(p) => p,
                Err(err) => {
                    sctx.get_session_vars()
                        .stmt_ctx()
                        .is_tikv
                        .store(prev_is_tikv, Ordering::SeqCst);
                    sctx.get_session_vars()
                        .stmt_ctx()
                        .truncate_table_ids(prev_table_ids_len);
                    self.err = Some(err);
                    return None;
                }
            };
            if partitions.is_empty() {
                return Some(TableReaderBuild::Dual(Box::new(TableDualExec {
                    base: ret.base,
                    num_dual_rows: 0,
                    num_returned: 0,
                })));
            }
            // Sort the partition is necessary to make the final multiple partition key ranges ordered.
            partitions.sort_by_key(|p| p.get_physical_id());
            ret.kv_range_builder =
                Some(Arc::new(KvRangeBuilderFromRangeAndPartition { partitions }));
        }

        Some(TableReaderBuild::Reader(Box::new(ret)))
    }
}

/// buildNoRangeIndexReader constructs an [`IndexReaderExecutor`] without setting its ranges.
///
/// Static partitioned tables stop at `blocked("EXC.B", ...)` (B1) before any
/// `StatementContext` mutation (spec §11.1–§11.2).
// go: buildNoRangeIndexReader L2 (static partition blocked-by:EXC.B (B1) before mutating StatementContext)
pub async fn build_no_range_index_reader(
    b: &mut ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    v: &PhysicalIndexReader,
) -> Result<IndexReaderExecutor, Error> {
    let output_offsets = v.output_columns.iter().map(|c| c.index as u32).collect();
    let dag_req = construct_dag_req_for_reader(sctx, &v.dag, &v.index_plans, output_offsets)?;
    let Some(is) = v
        .index_plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
    else {
        return Err(Error::plain(
            "buildNoRangeIndexReader: IndexPlans[0] is not *core.PhysicalIndexScan",
        ));
    };
    let tbl = match &b.is {
        Some(is_schema) => {
            is_schema
                .table_by_id_checked(IsCtx::background(), is.table.id)
                .await?
        }
        None => None,
    };
    let Some(tbl) = tbl else {
        return Err(Error::plain(format!(
            "table id {} not found in infoschema",
            is.table.id
        )));
    };
    let (is_partition, _physical_table_id) = is.is_partition();
    check_no_static_partition(is_partition)?;
    let physical_table_id = is.table.id;

    let start_ts = b.get_snapshot_ts(sctx).await?;
    let vars = sctx.get_session_vars();
    let paging = vars.enable_paging;
    let net_data_size = v.get_net_data_size(vars);
    let ire_ctx = new_index_reader_executor_context(sctx)?;
    let base = new_base_executor_v2_with_ret_types(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(v.schema().clone()),
        v.sealed_ret_field_types().cloned(),
        v.id() as isize,
        Vec::new(),
    );
    let index_usage_reporter = b.build_index_usage_reporter(sctx, v);
    let cor_col_in_filter = b.cor_col_in_dist_plan(&v.index_plans);
    let cor_col_in_access = v
        .index_plans
        .first()
        .is_some_and(|p| b.cor_col_in_access(p.as_ref()));

    sctx.get_session_vars()
        .stmt_ctx()
        .is_tikv
        .store(true, Ordering::SeqCst);

    let mut e = IndexReaderExecutor {
        ctx: ire_ctx,
        base,
        index_usage_reporter,
        dag_pb: dag_req,
        start_ts,
        txn_scope: b.txn_scope.clone(),
        read_replica_scope: b.read_replica_scope.clone(),
        is_staleness: b.is_staleness,
        net_data_size,
        physical_table_id,
        table: Some(tbl),
        index: Arc::clone(&is.index),
        ranges: Vec::new(),
        grouped_ranges: is.grouped_ranges.clone(),
        partitions: Vec::new(),
        part_range_map: HashMap::new(),
        kv_ranges: Vec::new(),
        result: None,
        columns: is.columns.clone(),
        output_columns: v.output_columns.clone(),
        partition_id_map: HashSet::new(),
        paging,
        keep_order: is.keep_order,
        desc: is.desc,
        by_items: is.by_items.clone(),
        cor_col_in_filter,
        cor_col_in_access,
        idx_cols: is.idx_cols.clone(),
        col_lens: is.idx_col_lens.clone(),
        plans: v.index_plans.clone(),
        mem_tracker: None,
        select_result_hook: SelectResultHook::default(),
        dummy: false,
    };

    if let Some(tbl) = &e.table
        && tbl.meta().temp_table_type != TempTableNone
    {
        e.dummy = true;
    }

    Ok(e)
}

impl ExecutorBuilder {
    /// buildIndexReader builds an index reader executor. It first validates pre-Open
    /// boundaries, builds a no-range index reader, and then populates its ranges and
    /// `StatementContext.IndexNames`.
    ///
    /// Unsupported branches (static/dynamic partitioned tables, cached tables, correlated
    /// columns in access conditions) stop here before any `StatementContext` mutation or
    /// executor open, so that the refusal has no effect (spec §11.1, §11.2).
    // go: executorBuilder.buildIndexReader L2 (static/dynamic partition pruning, cached tables, and corColInAccess stop at pre-Open boundary guards before mutating StatementContext)
    pub async fn build_index_reader(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalIndexReader,
    ) -> Option<IndexReaderExecutor> {
        let Some(is) = v
            .index_plans
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
        else {
            self.err = Some(Error::plain(
                "buildIndexReader: IndexPlans[0] is not *core.PhysicalIndexScan",
            ));
            return None;
        };
        assert_by_items_are_columns(&is.by_items);
        if let Err(err) = self.valid_can_read_temporary_or_cache_table(sctx, &is.table) {
            self.err = Some(err);
            return None;
        }

        // Pre-Open fallback guards (spec §11.1, §11.2): detect unsupported branches before
        // mutating StatementContext or opening any executor.
        if let Err(err) = check_no_static_partition(is.is_partition().0) {
            self.err = Some(err);
            return None;
        }

        // Write StatementContext.IndexNames before build_no_range_index_reader shares
        // StatementContext with BaseExecutorV2 (same N2 pattern as buildPointGet /
        // buildTableReader); restore on error so fallback leaves StatementContext clean.
        let prev_is_tikv = sctx
            .get_session_vars()
            .stmt_ctx()
            .is_tikv
            .load(Ordering::SeqCst);
        let prev_index_names_len = sctx.get_session_vars().stmt_ctx().index_names_len();
        sctx.get_session_vars()
            .stmt_ctx()
            .append_index_name(format!("{}:{}", is.table.name.o, is.index.name.o));

        let mut ret = match build_no_range_index_reader(self, sctx, v).await {
            Ok(e) => e,
            Err(err) => {
                sctx.get_session_vars()
                    .stmt_ctx()
                    .is_tikv
                    .store(prev_is_tikv, Ordering::SeqCst);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .truncate_index_names(prev_index_names_len);
                self.err = Some(err);
                return None;
            }
        };

        ret.ranges = is.ranges.clone();

        if sctx
            .get_session_vars()
            .stmt_ctx()
            .use_dynamic_partition_prune()
            && !is.is_partition().0
            && is.table.get_partition_info().is_some()
        {
            let tbl_ref = ret.table.as_ref().map(Arc::clone);
            if is.index.global {
                let id_res = match tbl_ref.as_deref().and_then(|t| t.get_partitioned_table()) {
                    Some(pt) => {
                        get_partition_ids_after_pruning(sctx, pt, v.plan_part_info.as_deref())
                    }
                    None => Err(Error::plain(format!(
                        "table {} is not partitioned",
                        is.table.id
                    ))),
                };
                match id_res {
                    Ok(ids) => ret.partition_id_map = ids,
                    Err(err) => {
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .is_tikv
                            .store(prev_is_tikv, Ordering::SeqCst);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .truncate_index_names(prev_index_names_len);
                        self.err = Some(err);
                        return None;
                    }
                }
            } else {
                let pt_res: Result<Vec<Arc<dyn PhysicalTable>>, Error> =
                    match tbl_ref.as_deref().and_then(|t| t.get_partitioned_table()) {
                        Some(pt) => partition_pruning_exec(sctx, pt, v.plan_part_info.as_deref()),
                        None => Err(Error::plain(format!(
                            "table {} is not partitioned",
                            is.table.id
                        ))),
                    };
                match pt_res {
                    Ok(partitions) => ret.partitions = partitions,
                    Err(err) => {
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .is_tikv
                            .store(prev_is_tikv, Ordering::SeqCst);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .truncate_index_names(prev_index_names_len);
                        self.err = Some(err);
                        return None;
                    }
                }
            }
        }

        Some(ret)
    }

    /// Clones this builder's frozen configuration (without `err`) for a [`DataReaderBuilder`].
    // glue: shallow copy `*b` in newDataReaderBuilder
    fn clone_for_data_reader(&self, ts: u64) -> ExecutorBuilder {
        ExecutorBuilder {
            is: self.is.as_ref().map(Arc::clone),
            err: None,
            has_lock: self.has_lock,
            ti: Arc::clone(&self.ti),
            is_staleness: self.is_staleness,
            txn_scope: self.txn_scope.clone(),
            read_replica_scope: self.read_replica_scope.clone(),
            in_update_stmt: self.in_update_stmt,
            in_delete_stmt: self.in_delete_stmt,
            in_insert_stmt: self.in_insert_stmt,
            in_select_lock_stmt: self.in_select_lock_stmt,
            for_data_reader_builder: true,
            data_reader_ts: ts,
            encounter_union_scan: self.encounter_union_scan,
            cte_storage_map: HashMap::new(),
            shuffle_receiver_stubs: HashMap::new(),
        }
    }

    /// newDataReaderBuilder creates a [`DataReaderBuilder`] holding a frozen snapshot TS and
    /// `DistSQLContext` for background table lookup tasks (block D12.7, carried with D12.1 Part 2C).
    // go: executorBuilder.newDataReaderBuilder L2 (clones frozen builder fields + DistSQLContext, N2)
    pub async fn new_data_reader_builder(
        &mut self,
        sctx: &mut dyn SessionContext,
        p: Option<Plan>,
    ) -> Result<DataReaderBuilder, Error> {
        let ts = self.get_snapshot_ts(sctx).await?;
        let builder_for_data_reader = self.clone_for_data_reader(ts);
        let dctx = sctx.get_dist_sql_ctx();
        Ok(DataReaderBuilder {
            plan: p,
            builder: builder_for_data_reader,
            dctx,
            select_result_hook: SelectResultHook::default(),
            index_join_inner: None,
            sql_digest_prefetch: None,
        })
    }

    /// buildIndexLookUpReader builds an [`IndexLookUpExecutor`].
    ///
    /// Unsupported branches (static/dynamic partitioned tables, cached tables, correlated
    /// columns in access conditions) stop here before any `StatementContext` or `TelemetryInfo`
    /// mutation, so that the refusal has no effect (spec §11.1, §11.2).
    // go: executorBuilder.buildIndexLookUpReader L2 (pre-Open boundary guards for static/dynamic partition, cached table, corColInAccess before mutating StatementContext/TelemetryInfo)
    pub async fn build_index_look_up_reader(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalIndexLookUpReader,
    ) -> Option<IndexLookUpExecutor> {
        let Some(is) = v
            .index_plans
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
        else {
            self.err = Some(Error::plain(
                "buildIndexLookUpReader: IndexPlans[0] is not *core.PhysicalIndexScan",
            ));
            return None;
        };
        let Some(ts) = v
            .table_plans
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
        else {
            self.err = Some(Error::plain(
                "buildIndexLookUpReader: TablePlans[0] is not *core.PhysicalTableScan",
            ));
            return None;
        };
        assert_by_items_are_columns(&is.by_items);
        if let Err(err) = self.valid_can_read_temporary_or_cache_table(sctx, &is.table) {
            self.err = Some(err);
            return None;
        }

        // Pre-Open fallback guards (spec §11.1, §11.2): detect unsupported branches before
        // mutating StatementContext, TelemetryInfo, or opening any executor.
        if let Err(err) = check_no_static_partition(is.is_partition().0 || ts.is_partition().0) {
            self.err = Some(err);
            return None;
        }

        // Write TelemetryInfo / StatementContext metadata before build_no_range_index_look_up_reader
        // shares StatementContext with BaseExecutorV2; restore all fields on error so fallback
        // leaves session/statement state untouched. (Go sets UseTableLookUp earlier and does not
        // restore it on error; telemetry-only difference on failing/fallback statements.)
        let prev_use_table_look_up = self.ti.use_table_look_up.swap(true, Ordering::SeqCst);
        let prev_is_tikv = sctx
            .get_session_vars()
            .stmt_ctx()
            .is_tikv
            .load(Ordering::SeqCst);
        let prev_index_names_len = sctx.get_session_vars().stmt_ctx().index_names_len();
        let prev_table_ids_len = sctx.get_session_vars().stmt_ctx().table_ids_len();
        sctx.get_session_vars()
            .stmt_ctx()
            .append_index_name(format!("{}:{}", is.table.name.o, is.index.name.o));
        sctx.get_session_vars()
            .stmt_ctx()
            .append_table_id(ts.table.id);

        let mut ret = match build_no_range_index_look_up_reader(self, sctx, v).await {
            Ok(e) => e,
            Err(err) => {
                self.ti
                    .use_table_look_up
                    .store(prev_use_table_look_up, Ordering::SeqCst);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .is_tikv
                    .store(prev_is_tikv, Ordering::SeqCst);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .truncate_index_names(prev_index_names_len);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .truncate_table_ids(prev_table_ids_len);
                self.err = Some(err);
                return None;
            }
        };

        assert_by_items_are_columns(&ts.by_items);
        ret.ranges = is.ranges.clone();

        if sctx
            .get_session_vars()
            .stmt_ctx()
            .use_dynamic_partition_prune()
            && !is.is_partition().0
            && is.table.get_partition_info().is_some()
        {
            let tbl_ref = ret.table.as_ref().map(Arc::clone);
            if is.index.global {
                let id_res = match tbl_ref.as_deref().and_then(|t| t.get_partitioned_table()) {
                    Some(pt) => {
                        get_partition_ids_after_pruning(sctx, pt, v.plan_part_info.as_deref())
                    }
                    None => Err(Error::plain(format!(
                        "table {} is not partitioned",
                        is.table.id
                    ))),
                };
                match id_res {
                    Ok(ids) => ret.partition_id_map = ids,
                    Err(err) => {
                        self.ti
                            .use_table_look_up
                            .store(prev_use_table_look_up, Ordering::SeqCst);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .is_tikv
                            .store(prev_is_tikv, Ordering::SeqCst);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .truncate_index_names(prev_index_names_len);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .truncate_table_ids(prev_table_ids_len);
                        self.err = Some(err);
                        return None;
                    }
                }
            } else {
                let pt_res: Result<Vec<Arc<dyn PhysicalTable>>, Error> =
                    match tbl_ref.as_deref().and_then(|t| t.get_partitioned_table()) {
                        Some(pt) => partition_pruning_exec(sctx, pt, v.plan_part_info.as_deref()),
                        None => Err(Error::plain(format!(
                            "table {} is not partitioned",
                            is.table.id
                        ))),
                    };
                match pt_res {
                    Ok(partitions) => {
                        ret.partition_table_mode = true;
                        ret.pruned_partitions = partitions;
                    }
                    Err(err) => {
                        self.ti
                            .use_table_look_up
                            .store(prev_use_table_look_up, Ordering::SeqCst);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .is_tikv
                            .store(prev_is_tikv, Ordering::SeqCst);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .truncate_index_names(prev_index_names_len);
                        sctx.get_session_vars()
                            .stmt_ctx()
                            .truncate_table_ids(prev_table_ids_len);
                        self.err = Some(err);
                        return None;
                    }
                }
            }
        }

        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::IndexLookUpExecutor);
        Some(ret)
    }

    /// buildIndexMergeReader builds an [`IndexMergeReaderExecutor`].
    ///
    /// Unsupported branches (static partitioned tables, cached tables) stop here
    /// before mutating `StatementContext` or `TelemetryInfo` (and roll back on later error) so
    /// that the refusal has no effect.
    // go: executorBuilder.buildIndexMergeReader L2 (pre-Open boundary guard for static partition blocked-by:EXC.B (B1) before mutating StatementContext/TelemetryInfo)
    pub async fn build_index_merge_reader(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalIndexMergeReader,
    ) -> Option<IndexMergeReaderExecutor> {
        let Some(ts) = v
            .table_plans
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
        else {
            self.err = Some(Error::plain(
                "buildIndexMergeReader: TablePlans[0] is not *core.PhysicalTableScan",
            ));
            return None;
        };
        assert_by_items_are_columns(&ts.by_items);
        if let Err(err) = self.valid_can_read_temporary_or_cache_table(sctx, &ts.table) {
            self.err = Some(err);
            return None;
        }

        // Pre-Open boundary guards before mutating StatementContext / TelemetryInfo.
        if let Err(err) = check_no_static_partition(ts.is_partition().0) {
            self.err = Some(err);
            return None;
        }
        for partial_plan in &v.partial_plans_flat {
            if let Some(is) = partial_plan
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            {
                assert_by_items_are_columns(&is.by_items);
                if let Err(err) = check_no_static_partition(is.is_partition().0) {
                    self.err = Some(err);
                    return None;
                }
            } else if let Some(partial_ts) = partial_plan
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
            {
                assert_by_items_are_columns(&partial_ts.by_items);
                if let Err(err) = check_no_static_partition(partial_ts.is_partition().0) {
                    self.err = Some(err);
                    return None;
                }
            } else {
                self.err = Some(Error::plain(
                    "buildIndexMergeReader: partial plan[0] is neither PhysicalIndexScan nor PhysicalTableScan",
                ));
                return None;
            }
        }

        let prev_use_index_merge = self.ti.use_index_merge.swap(true, Ordering::SeqCst);
        let prev_use_table_look_up = self.ti.use_table_look_up.swap(true, Ordering::SeqCst);
        let prev_is_tikv = sctx
            .get_session_vars()
            .stmt_ctx()
            .is_tikv
            .load(Ordering::SeqCst);
        let prev_index_names_len = sctx.get_session_vars().stmt_ctx().index_names_len();
        let prev_table_ids_len = sctx.get_session_vars().stmt_ctx().table_ids_len();

        let rollback =
            |builder: &mut ExecutorBuilder, sctx: &mut dyn SessionContext, err: Error| {
                builder
                    .ti
                    .use_index_merge
                    .store(prev_use_index_merge, Ordering::SeqCst);
                builder
                    .ti
                    .use_table_look_up
                    .store(prev_use_table_look_up, Ordering::SeqCst);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .is_tikv
                    .store(prev_is_tikv, Ordering::SeqCst);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .truncate_index_names(prev_index_names_len);
                sctx.get_session_vars()
                    .stmt_ctx()
                    .truncate_table_ids(prev_table_ids_len);
                builder.err = Some(err);
            };

        let mut ret = match build_no_range_index_merge_reader(self, sctx, v).await {
            Ok(e) => e,
            Err(err) => {
                rollback(self, sctx, err);
                return None;
            }
        };

        ret.ranges = Vec::with_capacity(v.partial_plans_flat.len());
        let tbl_meta = ret.table.meta();
        let pk_name = if tbl_meta.is_common_handle {
            find_primary_index(tbl_meta).map(|idx| format!("{}:{}", tbl_meta.name.o, idx.name.o))
        } else {
            None
        };
        for partial_plan in &v.partial_plans_flat {
            if let Some(is) = partial_plan
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            {
                ret.ranges.push(is.ranges.clone());
                sctx.get_session_vars()
                    .stmt_ctx()
                    .append_index_name(format!("{}:{}", is.table.name.o, is.index.name.o));
            } else if let Some(partial_ts) = partial_plan
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
            {
                ret.ranges.push(partial_ts.ranges.clone());
                if let Some(name) = &pk_name {
                    sctx.get_session_vars()
                        .stmt_ctx()
                        .append_index_name(name.clone());
                }
            }
        }
        sctx.get_session_vars()
            .stmt_ctx()
            .append_table_id(ts.table.id);
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::IndexMergeReaderExecutor);

        if !sctx
            .get_session_vars()
            .stmt_ctx()
            .use_dynamic_partition_prune()
        {
            return Some(ret);
        }
        if ts.table.get_partition_info().is_none() {
            return Some(ret);
        }

        let tbl_ref = Arc::clone(&ret.table);
        let pt_res: Result<Vec<Arc<dyn PhysicalTable>>, Error> =
            match tbl_ref.get_partitioned_table() {
                Some(pt) => partition_pruning_exec(sctx, pt, v.plan_part_info.as_deref()),
                None => Err(Error::plain(format!(
                    "table {} is not partitioned",
                    ts.table.id
                ))),
            };
        match pt_res {
            Ok(partitions) => {
                if ret.has_global_index {
                    let mut id_map = HashSet::with_capacity(partitions.len());
                    for p in &partitions {
                        id_map.insert(p.get_physical_id());
                    }
                    ret.partition_id_map = id_map;
                }
                ret.partition_table_mode = true;
                ret.pruned_partitions = partitions;
            }
            Err(err) => {
                rollback(self, sctx, err);
                return None;
            }
        }
        Some(ret)
    }
}

/// buildNoRangeIndexMergeReader builds an [`IndexMergeReaderExecutor`] without attaching ranges
/// or running dynamic partition pruning.
// go: buildNoRangeIndexMergeReader L1
pub async fn build_no_range_index_merge_reader(
    b: &mut ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    v: &PhysicalIndexMergeReader,
) -> Result<IndexMergeReaderExecutor, Error> {
    let partial_plan_count = v.partial_plans_flat.len();
    let Some(ts) = v
        .table_plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
    else {
        return Err(Error::plain(
            "buildNoRangeIndexMergeReader: TablePlans[0] is not *core.PhysicalTableScan",
        ));
    };
    let handle_cols = v
        .handle_cols
        .clone()
        .or_else(|| ts.handle_cols.clone())
        .ok_or_else(|| {
            Error::plain("buildNoRangeIndexMergeReader: missing HandleCols on IndexMergeReader")
        })?;
    let handle_num_cols =
        ts.handle_cols
            .as_ref()
            .map_or_else(|| handle_cols.num_cols(), |hc| hc.num_cols()) as usize;

    let mut partial_reqs = Vec::with_capacity(partial_plan_count);
    let mut partial_data_sizes = Vec::with_capacity(partial_plan_count);
    let mut indexes = Vec::with_capacity(partial_plan_count);
    let mut descs = Vec::with_capacity(partial_plan_count);
    let mut is_cor_col_in_partial_filters = Vec::with_capacity(partial_plan_count);
    let mut is_cor_col_in_partial_access = Vec::with_capacity(partial_plan_count);
    let mut has_global_index = false;

    for partial_plan in &v.partial_plans_flat {
        let mut temp_req = if let Some(is) = partial_plan
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
        {
            let idx_cols_slice = is.index.columns.as_deref().unwrap_or(&[]);
            descs.push(is.desc);
            indexes.push(Some(Arc::clone(&is.index)));
            if is.index.global {
                has_global_index = true;
            }
            build_index_req(
                sctx,
                idx_cols_slice,
                handle_num_cols,
                partial_plan,
                &DagSlot::default(),
            )?
        } else if let Some(partial_ts) = partial_plan
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
        {
            descs.push(partial_ts.desc);
            indexes.push(None);
            let (req, _) = build_table_req(
                b,
                sctx,
                partial_ts.columns.len(),
                partial_plan,
                &DagSlot::default(),
            )
            .await?;
            req
        } else {
            return Err(Error::plain(
                "buildNoRangeIndexMergeReader: partial plan[0] is neither PhysicalIndexScan nor PhysicalTableScan",
            ));
        };
        temp_req.update(|dag| dag.set_collect_range_counts(false));
        partial_reqs.push(temp_req);
        is_cor_col_in_partial_filters.push(b.cor_col_in_dist_plan(partial_plan));
        is_cor_col_in_partial_access.push(
            partial_plan
                .first()
                .is_some_and(|p| b.cor_col_in_access(p.as_ref())),
        );
        partial_data_sizes.push(partial_plan.first().map_or(0.0, |p| {
            v.get_partial_reader_net_data_size(sctx.get_session_vars(), p.as_ref())
        }));
    }

    let (mut table_req, tbl) = build_table_req(
        b,
        sctx,
        v.schema().columns.len(),
        &v.table_plans,
        &DagSlot::default(),
    )
    .await?;
    table_req.update(|dag| dag.set_collect_range_counts(false));
    let is_cor_col_in_table_filter = b.cor_col_in_dist_plan(&v.table_plans);
    let start_ts = b.get_snapshot_ts(sctx).await?;
    let reader_builder = b.new_data_reader_builder(sctx, None).await?;

    sctx.get_session_vars()
        .stmt_ctx()
        .is_tikv
        .store(true, Ordering::SeqCst);

    let im_ctx = new_index_merge_executor_context(sctx)?;
    let base = new_base_executor_v2_with_ret_types(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(v.schema().clone()),
        v.sealed_ret_field_types().cloned(),
        v.id() as isize,
        Vec::new(),
    );
    let index_usage_reporter = b.build_index_usage_reporter(sctx, v);
    let data_avg_row_size = v.get_avg_table_row_size_with_vars(sctx.get_session_vars());

    Ok(IndexMergeReaderExecutor::new(
        im_ctx,
        base,
        index_usage_reporter,
        tbl,
        indexes,
        descs,
        partial_reqs,
        start_ts,
        b.txn_scope.clone(),
        b.read_replica_scope.clone(),
        b.is_staleness,
        table_req,
        ts.columns.clone(),
        v.partial_plans_flat.clone(),
        v.table_plans.clone(),
        partial_data_sizes,
        data_avg_row_size,
        reader_builder,
        handle_cols,
        is_cor_col_in_partial_filters,
        is_cor_col_in_table_filter,
        is_cor_col_in_partial_access,
        v.is_intersection_type,
        v.by_items.clone(),
        v.pushed_limit,
        v.keep_order,
        has_global_index,
    ))
}

/// dataReaderBuilder builds table/index readers for `IndexLookUpExecutor` and index joins
/// (block D12.7, carried with D12.1 Part 2C).
pub struct DataReaderBuilder {
    pub plan: Option<Plan>,
    pub builder: ExecutorBuilder,
    pub dctx: Arc<DistSQLContext>,
    pub select_result_hook: SelectResultHook,
    /// The inner side of an index join prepared when the join is built (spec D12.7 §4.3):
    /// the part of each task's inner executor that needs the session. `None` for the table
    /// lookups of `IndexLookUpExecutor`.
    pub index_join_inner: Option<Arc<parking_lot::Mutex<IndexJoinInner>>>,
    /// Optional per-operator lazy full-snapshot async prefetch for `TIDB_DECODE_SQL_DIGESTS` in an
    /// enclosing `IndexJoin` / `IndexMergeJoin` `other_conditions` (side 1; `#1526` PR-2).
    pub sql_digest_prefetch: Option<Arc<crate::decode_sql_digests::LazyFullSnapshotPrefetch>>,
}

impl Clone for DataReaderBuilder {
    fn clone(&self) -> Self {
        Self {
            plan: self.plan.as_ref().map(Arc::clone),
            builder: self
                .builder
                .clone_for_data_reader(self.builder.data_reader_ts),
            dctx: Arc::clone(&self.dctx),
            select_result_hook: self.select_result_hook.clone(),
            index_join_inner: self.index_join_inner.clone(),
            sql_digest_prefetch: self.sql_digest_prefetch.clone(),
        }
    }
}

impl DataReaderBuilder {
    /// buildTableReaderBase constructs the table-side KV request (without attaching a memory
    /// tracker, matching Go `builder.go:4911` and spec §10.6) and opens the `TableResultHandler`.
    // go: dataReaderBuilder.buildTableReaderBase L2 (AppendSelfTo keeps the request's shared kv range partitions, copying no key; M-GOCTX)
    pub async fn build_table_reader_base(
        &self,
        kv_ctx: &tidb_kv::Context,
        mut e: TableReaderExecutor,
        mut req_builder_with_range: RequestBuilder,
    ) -> Result<TableReaderExecutor, Error> {
        let start_ts = self.builder.data_reader_ts;
        req_builder_with_range
            .set_dag_request(e.dag_pb.clone())
            .set_start_ts(start_ts)
            .set_desc(e.desc)
            .set_keep_order(e.keep_order)
            .set_txn_scope(e.txn_scope.clone())
            .set_read_replica_scope(e.read_replica_scope.clone())
            .set_is_staleness(e.is_staleness)
            .set_from_session_vars(&e.ctx.dctx);
        if let Some(is) = e.ctx.get_info_schema() {
            req_builder_with_range.set_from_info_schema(is);
        }
        let adjuster = new_closest_read_adjuster(
            &e.ctx.dctx,
            &req_builder_with_range.request,
            e.net_data_size,
        );
        let kv_req = req_builder_with_range
            .set_closest_replica_read_adjuster(adjuster)
            .set_paging(e.paging)
            .set_conn_id_and_conn_alias(e.ctx.dctx.connection_id, e.ctx.dctx.session_alias.clone())
            .build()?;

        if e.dummy {
            if let Some(krs) = &kv_req.key_ranges {
                e.kv_ranges.extend(krs.ranges().iter().cloned());
            }
            return Ok(e);
        }
        let result = self
            .select_result_hook
            .select_result(
                kv_ctx,
                Arc::clone(&self.dctx),
                &kv_req,
                exec::ret_types(&e).to_vec(),
                get_physical_plan_ids(&e.plans),
                e.base.meta.id(),
            )
            .await?;
        let mut handler = TableResultHandler::default();
        handler.open(None, Some(result));
        e.result_handler = Some(handler);
        Ok(e)
    }

    /// buildTableReaderFromHandles sorts handles (when `can_reorder_handles`), encodes them as
    /// KV ranges, and sends the table-side DAG request.
    // go: dataReaderBuilder.buildTableReaderFromHandles L1 [M-GOCTX]
    pub async fn build_table_reader_from_handles(
        &self,
        kv_ctx: &tidb_kv::Context,
        e: TableReaderExecutor,
        mut handles: Vec<Handle>,
        can_reorder_handles: bool,
    ) -> Result<TableReaderExecutor, Error> {
        if can_reorder_handles {
            handles.sort_by(|i, j| i.compare(j).cmp(&0));
        }
        let mut b = RequestBuilder::default();
        if let Some(first) = handles.first() {
            if matches!(first, Handle::Partition(_)) {
                b.set_partitions_and_handles(&handles);
            } else {
                let tid = e
                    .table
                    .as_deref()
                    .map(get_physical_table_id)
                    .ok_or_else(|| Error::plain("buildTableReaderFromHandles: table is None"))?;
                b.set_table_handles(tid, &handles);
            }
        } else {
            b.set_key_ranges(Vec::new());
        }
        self.build_table_reader_base(kv_ctx, e, b).await
    }
}

/// buildTableReq builds the table-side DAG request and looks up the target table.
// go: buildTableReq L2 (static partition blocked-by:EXC.B (B1))
pub async fn build_table_req(
    b: &ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    schema_len: usize,
    plans: &[Plan],
    slot: &DagSlot,
) -> Result<(SharedDag, TableRef), Error> {
    let output_offsets = (0..schema_len).map(|i| i as u32).collect();
    let table_req = construct_dag_req_for_reader(sctx, slot, plans, output_offsets)?;
    let Some(ts) = plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
    else {
        return Err(Error::plain(
            "buildTableReq: plans[0] is not *core.PhysicalTableScan",
        ));
    };
    let tbl = match &b.is {
        Some(is_schema) => {
            is_schema
                .table_by_id_checked(IsCtx::background(), ts.table.id)
                .await?
        }
        None => None,
    };
    let Some(tbl) = tbl else {
        return Err(Error::plain(format!(
            "table id {} not found in infoschema",
            ts.table.id
        )));
    };
    let (is_partition, _physical_table_id) = ts.is_partition();
    check_no_static_partition(is_partition)?;
    Ok((table_req, tbl))
}

/// buildIndexLookUpPushDownDAGReq builds the index-side DAG request for pushed-down index lookup.
// go: buildIndexLookUpPushDownDAGReq L1 [M-INT]
pub fn build_index_look_up_push_down_dag_req(
    sctx: &dyn SessionContext,
    columns: &[IndexColumn],
    handle_len: usize,
    plans: &[Plan],
    plan_un_nature_orders: &HashMap<isize, isize>,
) -> Result<tipb::DagRequest, Error> {
    let mut index_req =
        construct_dag_req_for_un_nature_order_plans(sctx, plans, plan_un_nature_orders, TiKV)?;
    let Some(idx_scan) = plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
    else {
        return Err(Error::plain(
            "buildIndexLookUpPushDownDAGReq: plans[0] is not *core.PhysicalIndexScan",
        ));
    };
    let intermediate_output_offsets =
        build_index_scan_output_offsets(idx_scan, sctx.get_session_vars(), columns, handle_len)?;

    let mut intermediate_output_index = 0u32;
    let mut found = false;
    for (i, e) in index_req.get_executors().iter().enumerate() {
        if e.get_tp() == tipb::ExecType::TypeIndexLookUp {
            intermediate_output_index = i as u32;
            found = true;
            break;
        }
    }
    if !found {
        return Err(Error::plain("IndexLookUp executor not found"));
    }

    let mut ch = tipb::IntermediateOutputChannel::default();
    ch.set_executor_idx(intermediate_output_index);
    ch.set_output_offsets(intermediate_output_offsets);
    index_req.set_intermediate_output_channels(vec![ch].into());

    let output_offsets_len = plans.last().map_or(0, |p| p.schema().columns.len());
    let output_offsets: Vec<u32> = (0..output_offsets_len).map(|i| i as u32).collect();
    index_req.set_output_offsets(output_offsets);
    Ok(index_req)
}

/// buildIndexReq creates a DAG request for the index side of `IndexLookUpExecutor`.
// go: buildIndexReq L1
pub fn build_index_req(
    sctx: &dyn SessionContext,
    columns: &[IndexColumn],
    handle_len: usize,
    plans: &[Plan],
    slot: &DagSlot,
) -> Result<SharedDag, Error> {
    let Some(idx_scan) = plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
    else {
        return Err(Error::plain(
            "buildIndexReq: plans[0] is not *core.PhysicalIndexScan",
        ));
    };
    let output_offsets =
        build_index_scan_output_offsets(idx_scan, sctx.get_session_vars(), columns, handle_len)?;
    construct_dag_req_for_reader(sctx, slot, plans, output_offsets)
}

/// buildIndexScanOutputOffsets builds the output offsets for indexScan rows.
/// If `by_items` is non-empty, the index request also returns those columns so TiDB can merge-sort.
// go: buildIndexScanOutputOffsets L1 [M-INT]
pub fn build_index_scan_output_offsets(
    p: &PhysicalIndexScan,
    vars: &tidb_sessionctx::variable::session::SessionVars,
    columns: &[IndexColumn],
    handle_len: usize,
) -> Result<Vec<u32>, Error> {
    let need_extra_output_col = p.need_extra_output_col_with_vars(vars);
    let est_cap = p.by_items.len() + handle_len + usize::from(need_extra_output_col);
    let mut output_offsets = Vec::with_capacity(est_cap);

    if !p.by_items.is_empty() {
        let schema = p.schema();
        for item in &p.by_items {
            let Expr::Column(c) = item.expr.as_ref() else {
                return Err(Error::plain(
                    "Not support non-column in orderBy pushed down",
                ));
            };
            let mut found = false;
            for (i, schema_col) in schema.columns.iter().enumerate() {
                if schema_col.id == c.id {
                    output_offsets.push(i as u32);
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(Error::plain(
                    "Not found order by related columns in indexScan.schema",
                ));
            }
        }
    }

    for i in 0..handle_len {
        output_offsets.push((columns.len() + i) as u32);
    }

    if need_extra_output_col {
        output_offsets.push((columns.len() + handle_len) as u32);
    }
    Ok(output_offsets)
}

/// buildNoRangeIndexLookUpReader builds an [`IndexLookUpExecutor`] without ranges populated.
// go: buildNoRangeIndexLookUpReader L2 (A3 read-only plan; keeps Go idxNetDataSize = avg_row_size bug per spec §14.4)
pub async fn build_no_range_index_look_up_reader(
    b: &mut ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    v: &PhysicalIndexLookUpReader,
) -> Result<IndexLookUpExecutor, Error> {
    let Some(is) = v
        .index_plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
    else {
        return Err(Error::plain(
            "buildNoRangeIndexLookUpReader: IndexPlans[0] is not *core.PhysicalIndexScan",
        ));
    };
    let handle_len = if !v.common_handle_cols.is_empty() {
        v.common_handle_cols.len()
    } else {
        1
    };
    let idx_cols_slice = is.index.columns.as_deref().unwrap_or(&[]);
    let index_req = if v.index_look_up_push_down {
        build_index_look_up_push_down_dag_req(
            sctx,
            idx_cols_slice,
            handle_len,
            &v.index_plans,
            &v.index_plans_un_nature_orders,
        )?
        .into()
    } else {
        build_index_req(
            sctx,
            idx_cols_slice,
            handle_len,
            &v.index_plans,
            &v.index_dag,
        )?
    };
    let index_paging = v.paging.load(Ordering::Relaxed);
    let (table_req, tbl) = build_table_req(
        b,
        sctx,
        v.schema().columns.len(),
        &v.table_plans,
        &v.table_dag,
    )
    .await?;
    let Some(ts) = v
        .table_plans
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
    else {
        return Err(Error::plain(
            "buildNoRangeIndexLookUpReader: TablePlans[0] is not *core.PhysicalTableScan",
        ));
    };
    let start_ts = b.get_snapshot_ts(sctx).await?;
    let reader_builder = b.new_data_reader_builder(sctx, None).await?;

    sctx.get_session_vars()
        .stmt_ctx()
        .is_tikv
        .store(true, Ordering::SeqCst);

    let ilu_ctx = new_index_look_up_executor_context(sctx)?;
    let base = new_base_executor_v2_with_ret_types(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(v.schema().clone()),
        v.sealed_ret_field_types().cloned(),
        v.id() as isize,
        Vec::new(),
    );
    let index_usage_reporter = b.build_index_usage_reporter(sctx, v);
    let cor_col_in_idx_side = b.cor_col_in_dist_plan(&v.index_plans);
    let cor_col_in_tbl_side = b.cor_col_in_dist_plan(&v.table_plans);
    let cor_col_in_access = v
        .index_plans
        .first()
        .is_some_and(|p| b.cor_col_in_access(p.as_ref()));
    // Matches Go builder.go:4335 (tracked as upstream-pitfall #463, go-bug-kept, spec §14.4).
    let avg_row_size = v.get_avg_table_row_size_with_vars(sctx.get_session_vars());

    let mut handle_idx = Vec::new();
    let mut handle_cols = Vec::new();
    let mut primary_key_index = None;
    if let Some(extra) = &v.extra_handle_col {
        handle_idx.push(extra.index as usize);
        handle_cols.push(Arc::clone(extra));
    } else {
        for hc in &v.common_handle_cols {
            handle_idx.push(hc.index as usize);
        }
        handle_cols.clone_from(&v.common_handle_cols);
        primary_key_index = find_primary_index(tbl.meta()).cloned();
    }

    let dummy = tbl.meta().temp_table_type != TempTableNone;

    Ok(IndexLookUpExecutor {
        ctx: ilu_ctx,
        base,
        index_usage_reporter,
        table: Some(tbl),
        index: Arc::clone(&is.index),
        ranges: Vec::new(),
        grouped_ranges: is.grouped_ranges.clone(),
        dag_pb: index_req,
        start_ts,
        txn_scope: b.txn_scope.clone(),
        read_replica_scope: b.read_replica_scope.clone(),
        is_staleness: b.is_staleness,
        handle_idx,
        handle_cols,
        primary_key_index,
        table_request: table_req,
        columns: ts.columns.clone(),
        partition_id_map: HashSet::new(),
        data_reader_builder: reader_builder,
        idx_net_data_size: avg_row_size,
        avg_row_size,
        partition_table_mode: false,
        pruned_partitions: Vec::new(),
        partition_range_map: HashMap::new(),
        finished_tx: None,
        result_rx: None,
        result_curr: None,
        workers: Default::default(),
        mem_tracker: None,
        check_index_value: None,
        grouped_kv_ranges: Vec::new(),
        worker_started: false,
        by_items: is.by_items.clone(),
        keep_order: is.keep_order,
        desc: is.desc,
        index_paging,
        cor_col_in_idx_side,
        cor_col_in_tbl_side,
        cor_col_in_access,
        idx_plans: v.index_plans.clone(),
        idx_plan_un_nature_orders: v.index_plans_un_nature_orders.clone(),
        tbl_plans: v.table_plans.to_vec(),
        idx_cols: is.idx_cols.clone(),
        col_lens: is.idx_col_lens.clone(),
        pushed_limit: v.pushed_limit,
        stats: None,
        select_result_hook: SelectResultHook::default(),
        dummy,
        index_look_up_push_down: v.index_look_up_push_down,
    })
}

/// Go `kvRangeBuilderFromRangeAndPartition`: builds per-partition KV key ranges from logical
/// ranges (used when dynamic partition pruning selects partitions).
pub struct KvRangeBuilderFromRangeAndPartition {
    pub partitions: Vec<Arc<dyn PhysicalTable>>,
}

impl KvRangeBuilder for KvRangeBuilderFromRangeAndPartition {
    // go: kvRangeBuilderFromRangeAndPartition.buildKeyRangeSeparately L1
    fn build_key_range_separately(
        &self,
        dctx: &DistSQLContext,
        ranges: &[Range],
    ) -> Result<(Vec<i64>, Vec<Vec<KeyRange>>), Error> {
        let mut ret: Vec<Vec<KeyRange>> = vec![Vec::new(); self.partitions.len()];
        let mut pids: Vec<i64> = Vec::with_capacity(self.partitions.len());
        for (i, p) in self.partitions.iter().enumerate() {
            let pid = p.get_physical_id();
            pids.push(pid);
            let meta = p.meta();
            if ranges.is_empty() {
                continue;
            }
            let kv_range = table_handle_ranges_to_kv_ranges(
                Some(dctx),
                &[pid],
                meta.is_common_handle,
                ranges,
            )?;
            let existing = std::mem::take(&mut ret[i]);
            ret[i] = kv_range.append_self_to(existing);
        }
        Ok((pids, ret))
    }

    // go: kvRangeBuilderFromRangeAndPartition.buildKeyRange L1
    fn build_key_range(
        &self,
        dctx: &DistSQLContext,
        ranges: &[Range],
    ) -> Result<Vec<Vec<KeyRange>>, Error> {
        let mut ret: Vec<Vec<KeyRange>> = vec![Vec::new(); self.partitions.len()];
        if ranges.is_empty() {
            return Ok(ret);
        }
        for (i, p) in self.partitions.iter().enumerate() {
            let pid = p.get_physical_id();
            let meta = p.meta();
            let kv_range = table_handle_ranges_to_kv_ranges(
                Some(dctx),
                &[pid],
                meta.is_common_handle,
                ranges,
            )?;
            let existing = std::mem::take(&mut ret[i]);
            ret[i] = kv_range.append_self_to(existing);
        }
        Ok(ret)
    }
}

/// newClosestReadAdjuster lets the request be sent to the closest replica (within the same
/// zone) if the estimated response size per coprocessor task reaches the configured threshold.
// go: newClosestReadAdjuster L1 [M-F2I]
pub fn new_closest_read_adjuster(
    dctx: &Arc<DistSQLContext>,
    req: &Request,
    net_data_size: f64,
) -> Option<CoprRequestAdjuster> {
    if req.replica_read != ReplicaReadClosestAdaptive {
        return None;
    }
    let dctx = Arc::clone(dctx);
    Some(Arc::new(move |req: &mut Request, cop_task_count: isize| {
        // copTaskCount is the number of coprocessor requests
        if f64_to_i64(net_data_size / cop_task_count as f64) >= dctx.replica_closest_read_threshold
        {
            req.match_store_labels.push(StoreLabel {
                key: DCLabelKey.to_owned(),
                value: config::get_txn_scope_from_config(),
            });
            return true;
        }
        // reset to read from leader when the data size is small.
        req.replica_read = ReplicaReadLeader;
        false
    }))
}

/// NewRowDecoder creates a chunk decoder for new row format row value decode.
///
/// `ctx` is what Go reads from the session: its expression context (the default values of
/// the columns missing from a row) and its time zone. The column infos share the schema
/// columns' field types (`Ft: col.RetType`, N13): built once per executor, never per row.
// go: NewRowDecoder L1 [M-CTX, M-SHARE]
pub fn new_row_decoder(
    expr_ctx: &ExprContextRef,
    loc: Arc<tidb_base::gostd::time::Location>,
    schema: &Schema,
    tbl: &Arc<TableInfo>,
) -> ChunkDecoder {
    new_row_decoder_with_meta(expr_ctx, loc, schema, tbl, None)
}

/// Like [`new_row_decoder`], reusing a pre-built immutable [`ChunkDecoderMeta`] from a finalized
/// `PointGetPlan` / `BatchPointGetPlan` when provided (`rs-native-opt`), eliminating per-column
/// `Arc<FieldType>` cloning and per-call `req_col_ids: Vec<i64>` allocation.
// glue: zero-clone ChunkDecoderMeta path for new_row_decoder (rs-native-opt)
pub fn new_row_decoder_with_meta(
    expr_ctx: &ExprContextRef,
    loc: Arc<tidb_base::gostd::time::Location>,
    schema: &Schema,
    tbl: &Arc<TableInfo>,
    sealed_meta: Option<Arc<ChunkDecoderMeta>>,
) -> ChunkDecoder {
    let get_col_info_by_id = |tbl: &TableInfo, col_id: i64| -> Option<Arc<ColumnInfo>> {
        for col in tbl.columns.iter().flatten() {
            if col.id == col_id {
                return Some(Arc::clone(col));
            }
        }
        None
    };
    let meta = match sealed_meta {
        Some(meta)
            if meta.columns.len() == schema.columns.len()
                && meta.table_id == tbl.id
                && meta.table_revision == tbl.revision
                && meta.table_update_ts == tbl.update_ts =>
        {
            meta
        }
        _ => Arc::new(tidb_planner::core::point_get_plan::build_chunk_decoder_meta(schema, tbl)),
    };
    // The closure captures the shared immutable `ChunkDecoderMeta` (no `Vec<i64>` allocation),
    // the table, and the expression context.
    let def_meta = Arc::clone(&meta);
    let tbl = Arc::clone(tbl);
    let expr_ctx = Arc::clone(expr_ctx);
    let def_val: DefDatumFn = Box::new(move |i: usize, chk: &mut Chunk| -> Result<(), Error> {
        let col_id = def_meta.columns[i].id;
        if col_id < 0 {
            // model.ExtraHandleID, ExtraPhysTblID... etc
            // Don't set the default value for that column.
            chk.append_null(i);
            return Ok(());
        }

        let ci = get_col_info_by_id(&tbl, col_id);
        // Go dereferences the nil column info of an ID the table does not have (a panic).
        let ci = ci.expect("NewRowDecoder: column info of a schema column");
        let d = get_col_origin_default_value(&*expr_ctx, &ci)?;
        chk.append_datum(i, &d);
        Ok(())
    });
    new_chunk_decoder_with_meta(meta, Some(def_val), Some(loc))
}

/// Checks whether a pre-sealed [`ChunkDecoderMeta`] matches `tbl` (logical table ID, revision,
/// `update_ts`) and `cols_len` (`#658` Item 3, `rs-native-opt`).
// glue: schema identity check for cached ChunkDecoderMeta reuse (#658 Item 3, rs-native-opt)
#[inline]
pub(crate) fn chunk_decoder_meta_matches(
    meta: &ChunkDecoderMeta,
    tbl: &TableInfo,
    cols_len: usize,
) -> bool {
    meta.columns.len() == cols_len
        && meta.table_id == tbl.id
        && meta.table_revision == tbl.revision
        && meta.table_update_ts == tbl.update_ts
}

/// Like [`new_row_decoder_with_meta`] for `MemTableReader` / `MemIndexLookUpReader`
/// (`#658` Item 3, `rs-native-opt`):
/// - Reuses `sealed_meta` without calling `schema_fn` (zero `Schema` clone) when logical
///   `table_id`, `table_revision`, `table_update_ts`, and column count match `tbl`.
/// - Always binds the per-query `loc` and `expr_ctx` (so `SET time_zone` switches take effect
///   immediately).
/// - Uses `get_col_origin_default_value_without_strict_sql_mode`, matching Go's sorted
///   `mem_reader.go:285,1171` (`buildColIDAndByteDecoder`) path. Note: Go's unsorted
///   `MemRowsIterForTable` path uses `NewRowDecoder` -> `GetColOriginDefaultValue`
///   (`builder.go:5531`), which only differs for a `NOT NULL` column with a `nil` origin default.
// glue: zero-clone ChunkDecoderMeta builder for MemTableReader / MemIndexLookUpReader (#658 Item 3, rs-native-opt)
pub fn new_mem_row_decoder_with_meta<'a>(
    expr_ctx: &ExprContextRef,
    loc: Arc<tidb_base::gostd::time::Location>,
    schema_fn: impl FnOnce() -> std::borrow::Cow<'a, Schema>,
    tbl: &Arc<TableInfo>,
    cols_len: usize,
    sealed_meta: Option<Arc<ChunkDecoderMeta>>,
) -> ChunkDecoder {
    let get_col_info_by_id = |tbl: &TableInfo, col_id: i64| -> Option<Arc<ColumnInfo>> {
        for col in tbl.columns.iter().flatten() {
            if col.id == col_id {
                return Some(Arc::clone(col));
            }
        }
        None
    };
    let meta = match sealed_meta {
        Some(meta) if chunk_decoder_meta_matches(&meta, tbl, cols_len) => meta,
        _ => {
            let schema = schema_fn();
            Arc::new(tidb_planner::core::point_get_plan::build_chunk_decoder_meta(&schema, tbl))
        }
    };
    let def_meta = Arc::clone(&meta);
    let tbl = Arc::clone(tbl);
    let expr_ctx = Arc::clone(expr_ctx);
    let def_val: DefDatumFn = Box::new(move |i: usize, chk: &mut Chunk| -> Result<(), Error> {
        let col_id = def_meta.columns[i].id;
        if col_id < 0 {
            chk.append_null(i);
            return Ok(());
        }
        let ci = get_col_info_by_id(&tbl, col_id)
            .expect("new_mem_row_decoder_with_meta: column info of a schema column");
        let d = get_col_origin_default_value_without_strict_sql_mode(&*expr_ctx, &ci)?;
        chk.append_datum(i, &d);
        Ok(())
    });
    new_chunk_decoder_with_meta(meta, Some(def_val), Some(loc))
}

/// The function `newReplicaReadAdjuster` returns: the store labels to match (client-go's
/// `tikv.WithMatchLabels`, `None`: no option) and the replica read type of a batch of
/// `count` keys.
pub type ReplicaReadAdjuster =
    Arc<dyn Fn(isize) -> (Option<Vec<metapb::StoreLabel>>, ReplicaReadType) + Send + Sync>;

/// newReplicaReadAdjuster: read from the closest replica when the estimated response size
/// reaches `tidb_adaptive_closest_read_threshold`, else from the leader.
///
/// client-go's `tikv.StoreSelectorOption` is the label list it selects with; the threshold
/// is read from the session when the adjuster is built (Go reads it when it runs: same
/// value, the statement does not change it).
// go: newReplicaReadAdjuster L2 (the store selector option is its label list; the threshold is read when built)
pub fn new_replica_read_adjuster(
    sctx: &dyn SessionContext,
    avg_row_size: f64,
) -> ReplicaReadAdjuster {
    let threshold = sctx.get_session_vars().replica_closest_read_threshold;
    Arc::new(move |count: isize| {
        if (avg_row_size * count as f64) as i64 >= threshold {
            return (
                Some(vec![metapb::StoreLabel {
                    key: DCLabelKey.to_owned(),
                    value: config::get_txn_scope_from_config(),
                }]),
                ReplicaReadMixed,
            );
        }
        // fallback to read from leader if the request is small
        (None, ReplicaReadLeader)
    })
}

// go: isCommonHandleRead L1
pub fn is_common_handle_read(tbl: &TableInfo, idx: &tidb_model::IndexInfo) -> bool {
    tbl.is_common_handle && idx.primary
}

/// getPhysicalTableID: a physical table's (partition's) ID, else the table's.
// go: getPhysicalTableID L1 [M-IFACE]
pub fn get_physical_table_id(t: &dyn tidb_infoschema::table::Table) -> i64 {
    if let Some(p) = t.as_physical_table() {
        return p.get_physical_id();
    }
    t.meta().id
}

impl ExecutorBuilder {
    /// Builds a hash join executor, routing eligible plans to `HashJoinV2Exec` when
    /// `tidb_hash_join_version = optimized` (`use_hash_join_v2`) and falling back to
    /// `HashJoinV1Exec` otherwise (Go `executorBuilder.buildHashJoin`).
    // go: executorBuilder.buildHashJoin L2 (session values taken here [M-CTX]; NewJoiner returns an error where Go panics)
    pub async fn build_hash_join(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalHashJoin,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        if sctx.get_session_vars().use_hash_join_v2
            && crate::join::hash_join_v2_core::is_hash_join_v2_supported()
            && v.can_use_hash_join_v2()
        {
            return Box::pin(self.build_hash_join_v2(sctx, v)).await;
        }
        let left_exec = Box::pin(self.build(sctx, Some(&v.children()[0]))).await;
        if self.err.is_some() {
            return None;
        }
        let left_exec = left_exec?;

        let right_exec = Box::pin(self.build(sctx, Some(&v.children()[1]))).await;
        if self.err.is_some() {
            return None;
        }
        let right_exec = right_exec?;
        self.build_hash_join_from_child_execs(sctx, v, left_exec, right_exec)
            .map(|e| Box::new(e) as Box<dyn Executor>)
    }

    /// The part of `buildHashJoin` after the children are built: tests pass child executors
    /// (Go's tests give the builder mock plans that return them).
    // go-part: executorBuilder.buildHashJoin L1 (after the children are built)
    pub fn build_hash_join_from_child_execs(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalHashJoin,
        left_exec: Box<dyn Executor>,
        right_exec: Box<dyn Executor>,
    ) -> Option<HashJoinV1Exec> {
        use tidb_planner::PhysicalPlan as _;
        let concurrency = v.concurrency;
        let lhs_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(left_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let rhs_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(right_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let mut default_values = v.default_values.clone();
        if v.inner_child_idx == 1 {
            if !v.right_conditions.is_empty() {
                self.err = Some(tidb_base::errors::annotate(
                    tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                    "join's inner condition should be empty",
                ));
                return None;
            }
        } else if !v.left_conditions.is_empty() {
            self.err = Some(tidb_base::errors::annotate(
                tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                "join's inner condition should be empty",
            ));
            return None;
        }

        let mut left_is_build_side = true;

        // The build side child (0 = left, 1 = right) and its keys; the other child is the
        // probe side (`e.ProbeSideTupleFetcher.ProbeSideExec`).
        let build_side_child: usize;
        let (probe_keys, probe_na_keys, build_keys, build_na_keys);
        let outer_filter;
        if v.use_outer_to_build {
            // update the buildSideEstCount due to changing the build side
            if v.inner_child_idx == 1 {
                build_side_child = 0;
                (build_keys, build_na_keys) = (&v.left_join_keys, &v.left_na_join_keys);
                (probe_keys, probe_na_keys) = (&v.right_join_keys, &v.right_na_join_keys);
                outer_filter = v.left_conditions.clone();
            } else {
                build_side_child = 1;
                (build_keys, build_na_keys) = (&v.right_join_keys, &v.right_na_join_keys);
                (probe_keys, probe_na_keys) = (&v.left_join_keys, &v.left_na_join_keys);
                outer_filter = v.right_conditions.clone();
                left_is_build_side = false;
            }
            if default_values.is_empty() {
                let probe_len = if build_side_child == 0 {
                    right_exec.schema().len()
                } else {
                    left_exec.schema().len()
                };
                default_values = vec![tidb_types::datum::Datum::default(); probe_len];
            }
        } else {
            if v.inner_child_idx == 0 {
                build_side_child = 0;
                (build_keys, build_na_keys) = (&v.left_join_keys, &v.left_na_join_keys);
                (probe_keys, probe_na_keys) = (&v.right_join_keys, &v.right_na_join_keys);
                outer_filter = v.right_conditions.clone();
            } else {
                build_side_child = 1;
                (build_keys, build_na_keys) = (&v.right_join_keys, &v.right_na_join_keys);
                (probe_keys, probe_na_keys) = (&v.left_join_keys, &v.left_na_join_keys);
                outer_filter = v.left_conditions.clone();
                left_is_build_side = false;
            }
            if default_values.is_empty() {
                let build_len = if build_side_child == 0 {
                    left_exec.schema().len()
                } else {
                    right_exec.schema().len()
                };
                default_values = vec![tidb_types::datum::Datum::default(); build_len];
            }
        }
        let probe_key_col_idx: Vec<usize> = probe_keys.iter().map(|c| c.index as usize).collect();
        let probe_na_ke_col_idx: Vec<usize> =
            probe_na_keys.iter().map(|c| c.index as usize).collect();
        let build_key_col_idx: Vec<usize> = build_keys.iter().map(|c| c.index as usize).collect();
        let build_na_key_col_idx: Vec<usize> =
            build_na_keys.iter().map(|c| c.index as usize).collect();
        let is_na_join = !v.left_na_join_keys.is_empty();
        let mut cols_from_children: &[Arc<Column>] = &v.schema().columns;
        if v.join_type == JoinType::LeftOuterSemiJoin
            || v.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_from_children = &cols_from_children[..cols_from_children.len() - 1];
        }
        let children_used = mark_children_used_cols(
            cols_from_children,
            &[v.children()[0].schema(), v.children()[1].schema()],
        );
        let children_used: [Vec<usize>; 2] = [children_used[0].clone(), children_used[1].clone()];
        let eq_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.equal_conditions)
                || crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.na_equal_conditions);
        let (left_exec, right_exec, hj_prefetch) =
            crate::decode_sql_digests::maybe_wrap_join_children(
                &*sctx,
                left_exec,
                right_exec,
                eq_has_decode
                    || crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.left_conditions),
                eq_has_decode
                    || crate::decode_sql_digests::exprs_have_decode_sql_digests(
                        &v.right_conditions,
                    ),
                crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.other_conditions),
            );
        let vars = sctx.get_session_vars();
        let mut hj_eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref p) = hj_prefetch {
            hj_eval_ctx = p.armed_eval_ctx(hj_eval_ctx);
        }
        let joiner_ctx = JoinerCtx {
            eval_ctx: hj_eval_ctx,
            enable_vectorized_expression: vars.enable_vectorized_expression,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
        };
        let mut probe_workers = Vec::with_capacity(concurrency);
        for i in 0..concurrency {
            let joiner = match new_joiner(
                &joiner_ctx,
                v.join_type,
                v.inner_child_idx == 0,
                &default_values,
                v.other_conditions.clone(),
                &lhs_types,
                &rhs_types,
                Some(&children_used),
                is_na_join,
            ) {
                Ok(j) => j,
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            };
            probe_workers.push(ProbeWorkerV1::new(
                i,
                probe_key_col_idx.clone(),
                probe_na_ke_col_idx.clone(),
                joiner,
            ));
        }
        let build_worker = BuildWorkerV1::new(build_key_col_idx, build_na_key_col_idx);

        // We should use JoinKey to construct the type information using by hashing, instead of using the child's schema directly.
        // When a hybrid type column is hashed multiple times, we need to distinguish what field types are used.
        // For example, the condition `enum = int and enum = string`, we should use ETInt to hash the first column,
        // and use ETString to hash the second column, although they may be the same column.
        let (left_exec_types, right_exec_types) = (&lhs_types, &rhs_types);
        let mut left_types: Vec<tidb_parser::types::FieldType> =
            Vec::with_capacity(v.left_join_keys.len() + v.left_na_join_keys.len());
        let mut right_types: Vec<tidb_parser::types::FieldType> =
            Vec::with_capacity(v.right_join_keys.len() + v.right_na_join_keys.len());
        // set left types and right types for joiner.
        for (i, col) in v.left_join_keys.iter().enumerate() {
            left_types.push(left_exec_types[col.index as usize].clone());
            left_types[i].set_flag(col.ret_type.get_flag());
        }
        let mut offset = v.left_join_keys.len();
        for (i, col) in v.left_na_join_keys.iter().enumerate() {
            left_types.push(left_exec_types[col.index as usize].clone());
            left_types[i + offset].set_flag(col.ret_type.get_flag());
        }
        for (i, col) in v.right_join_keys.iter().enumerate() {
            right_types.push(right_exec_types[col.index as usize].clone());
            right_types[i].set_flag(col.ret_type.get_flag());
        }
        offset = v.right_join_keys.len();
        for (i, col) in v.right_na_join_keys.iter().enumerate() {
            right_types.push(right_exec_types[col.index as usize].clone());
            right_types[i + offset].set_flag(col.ret_type.get_flag());
        }

        // consider collations
        for (i, cond) in v.equal_conditions.iter().enumerate() {
            let sf = cond.as_scalar_function().expect("equal condition");
            let (chs, coll) = sf.charset_and_collation();
            left_types[i].set_charset(chs);
            left_types[i].set_collate(coll);
            right_types[i].set_charset(chs);
            right_types[i].set_collate(coll);
        }
        offset = v.equal_conditions.len();
        for (i, cond) in v.na_equal_conditions.iter().enumerate() {
            let sf = cond
                .as_scalar_function()
                .expect("null aware equal condition");
            let (chs, coll) = sf.charset_and_collation();
            left_types[i + offset].set_charset(chs);
            left_types[i + offset].set_collate(coll);
            right_types[i + offset].set_charset(chs);
            right_types[i + offset].set_collate(coll);
        }
        let (build_types, probe_types) = if left_is_build_side {
            (left_types, right_types)
        } else {
            (right_types, left_types)
        };
        let ctx_v1 = HashJoinCtxV1 {
            sess_ctx: joiner_ctx,
            concurrency,
            is_null_eq: v.is_null_eq.clone(),
            join_type: v.join_type,
            is_null_aware: is_na_join,
            use_outer_to_build: v.use_outer_to_build,
            is_outer_join: v.join_type.is_outer_join(),
            probe_types,
            build_types,
            outer_filter,
        };
        let base = new_base_executor_with_ret_types(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.sealed_ret_field_types().cloned(),
            v.id() as isize,
            vec![left_exec, right_exec],
        );
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::HashJoin);
        Some(new_hash_join_v1_exec(
            base,
            ctx_v1,
            build_side_child,
            build_worker,
            probe_workers,
        ))
    }
}

/// Recursively collects left-side and right-side column indices referenced by `expr`.
// go: collectColumnIndexFromExpr L1
pub fn collect_column_index_from_expr(
    expr: &ExprRef,
    left_column_size: usize,
    left_column_index: &mut Vec<usize>,
    right_column_index: &mut Vec<usize>,
) {
    match expr.as_ref() {
        Expr::Column(c) => {
            let col_index = c.index as usize;
            if col_index >= left_column_size {
                right_column_index.push(col_index - left_column_size);
            } else {
                left_column_index.push(col_index);
            }
        }
        Expr::Constant(_) | Expr::CorrelatedColumn(_) => {
            // CorrelatedColumn is treated as constant during runtime.
        }
        Expr::ScalarFunction(sf) => {
            for arg in sf.get_args() {
                collect_column_index_from_expr(
                    arg,
                    left_column_size,
                    left_column_index,
                    right_column_index,
                );
            }
        }
        Expr::ScalarSubQuery(_) => {
            // Go `switch x := expr.(type)` falls into `default: panic("unsupported expression")`
            // for `*core.ScalarSubQueryExpr` (`pkg/executor/builder.go:1666-1668`).
            panic!("unsupported expression");
        }
    }
}

/// Extracts left and right column indices referenced in `other_conditions` for Hash Join v2.
// go: extractUsedColumnsInJoinOtherCondition L1
pub fn extract_used_columns_in_join_other_condition(
    expr: &[ExprRef],
    left_column_size: usize,
) -> (Vec<usize>, Vec<usize>) {
    let mut left_column_index = Vec::with_capacity(1);
    let mut right_column_index = Vec::with_capacity(1);
    for sub_expr in expr {
        collect_column_index_from_expr(
            sub_expr,
            left_column_size,
            &mut left_column_index,
            &mut right_column_index,
        );
    }
    (left_column_index, right_column_index)
}

impl ExecutorBuilder {
    /// buildIndexLookUpJoin: the index lookup join over the outer child's executor; the inner
    /// side is built per task by the data reader builder.
    ///
    /// After `newDataReaderBuilder` the inner side's session part is prepared once
    /// (`prepare_index_join_inner`, spec D12.7 §4.3): an error there (a `blocked` reader) is
    /// returned now, before any executor is opened. The session values the workers read are
    /// taken here (N2).
    // go: executorBuilder.buildIndexLookUpJoin L2 (the inner side's session part is prepared at build time; the workers' session values are taken here [M-CTX])
    pub async fn build_index_look_up_join(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalIndexJoin,
    ) -> Option<IndexLookUpJoin> {
        use tidb_planner::PhysicalPlan as _;
        let inner_child_idx = v.inner_child_idx as usize;
        let outer_exec = Box::pin(self.build(sctx, Some(&v.children()[1 - inner_child_idx]))).await;
        if self.err.is_some() {
            return None;
        }
        let outer_exec = outer_exec?;
        let mut outer_types: Vec<tidb_parser::types::FieldType> =
            exec::ret_types(outer_exec.as_ref())
                .iter()
                .map(|f| (**f).clone())
                .collect();
        let inner_plan = Arc::clone(&v.children()[inner_child_idx]);
        let mut inner_types = Vec::with_capacity(inner_plan.schema().len());
        for col in &inner_plan.schema().columns {
            let mut t = (*col.ret_type).clone();
            // The `innerTypes` would be called for `Datum.ConvertTo` when converting the columns from outer table
            // to build hash map or construct lookup keys. So we need to modify its flen otherwise there would be
            // truncate error. See issue https://github.com/pingcap/tidb/issues/21232 for example.
            if t.eval_type() == tidb_parser::types::ETString {
                t.set_flen(tidb_parser::types::UnspecifiedLength);
            }
            inner_types.push(t);
        }

        // Use the probe table's collation.
        for (i, col) in v.outer_hash_keys.iter().enumerate() {
            let collate = inner_types[v.inner_hash_keys[i].index as usize].get_collate();
            let t = &mut outer_types[col.index as usize];
            t.set_collate(collate);
            t.set_flag(col.ret_type.get_flag());
        }

        // We should use JoinKey to construct the type information using by hashing, instead of using the child's schema directly.
        // When a hybrid type column is hashed multiple times, we need to distinguish what field types are used.
        // For example, the condition `enum = int and enum = string`, we should use ETInt to hash the first column,
        // and use ETString to hash the second column, although they may be the same column.
        let mut inner_hash_types = Vec::with_capacity(v.inner_hash_keys.len());
        let mut outer_hash_types = Vec::with_capacity(v.outer_hash_keys.len());
        for col in &v.inner_hash_keys {
            let mut t = inner_types[col.index as usize].clone();
            t.set_flag(col.ret_type.get_flag());
            inner_hash_types.push(t);
        }
        for col in &v.outer_hash_keys {
            let mut t = outer_types[col.index as usize].clone();
            t.set_flag(col.ret_type.get_flag());
            outer_hash_types.push(t);
        }

        let (outer_filter, left_types, right_types) = if inner_child_idx == 0 {
            if !v.left_conditions.is_empty() {
                self.err = Some(tidb_base::errors::annotate(
                    tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                    "join's inner condition should be empty",
                ));
                return None;
            }
            (
                v.right_conditions.clone(),
                inner_types.clone(),
                outer_types.clone(),
            )
        } else {
            if !v.right_conditions.is_empty() {
                self.err = Some(tidb_base::errors::annotate(
                    tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                    "join's inner condition should be empty",
                ));
                return None;
            }
            (
                v.left_conditions.clone(),
                outer_types.clone(),
                inner_types.clone(),
            )
        };
        let default_values = if v.default_values.is_empty() {
            vec![tidb_types::datum::Datum::default(); inner_types.len()]
        } else {
            v.default_values.clone()
        };
        let has_prefix_col = v
            .idx_col_lens
            .iter()
            .any(|&l| l != tidb_parser::types::UnspecifiedLength);

        let mut reader_builder = match self
            .new_data_reader_builder(sctx, Some(Arc::clone(&inner_plan)))
            .await
        {
            Ok(rb) => rb,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        match Box::pin(prepare_index_join_inner(
            &mut reader_builder.builder,
            sctx,
            &inner_plan,
        ))
        .await
        {
            Ok(inner) => {
                reader_builder.index_join_inner = Some(Arc::new(parking_lot::Mutex::new(inner)));
            }
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        }

        let outer_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&outer_filter);
        let other_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.other_conditions);
        let (outer_exec, inl_prefetch) = if outer_has_decode {
            crate::decode_sql_digests::maybe_wrap_single_child(&*sctx, outer_exec, true)
        } else if other_has_decode {
            if let Some(prefetch) =
                crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_session(
                    &*sctx,
                    crate::decode_sql_digests::TriggerCondition::Both,
                )
            {
                let killer = sctx.sql_killer();
                let vars = sctx.get_session_vars();
                reader_builder.sql_digest_prefetch = Some(Arc::clone(&prefetch));
                let wrapped = crate::decode_sql_digests::wrap_child_with_prefetch(
                    outer_exec,
                    Arc::clone(&prefetch),
                    0,
                    vars,
                    &killer,
                );
                (wrapped, Some(prefetch))
            } else {
                (outer_exec, None)
            }
        } else {
            (outer_exec, None)
        };

        let vars = sctx.get_session_vars();
        let base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            vec![outer_exec],
        );
        let mut cols_from_children: &[Arc<Column>] = &v.schema().columns;
        if v.join_type == JoinType::LeftOuterSemiJoin
            || v.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_from_children = &cols_from_children[..cols_from_children.len() - 1];
        }
        let children_used = mark_children_used_cols(
            cols_from_children,
            &[v.children()[0].schema(), v.children()[1].schema()],
        );
        let children_used: [Vec<usize>; 2] = [children_used[0].clone(), children_used[1].clone()];
        let mut inl_eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref p) = inl_prefetch {
            inl_eval_ctx = p.armed_eval_ctx(inl_eval_ctx);
        }
        let joiner_ctx = JoinerCtx {
            eval_ctx: Arc::clone(&inl_eval_ctx),
            enable_vectorized_expression: vars.enable_vectorized_expression,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
        };
        let joiner = match new_joiner(
            &joiner_ctx,
            v.join_type,
            inner_child_idx == 0,
            &default_values,
            v.other_conditions.clone(),
            &left_types,
            &right_types,
            Some(&children_used),
            false,
        ) {
            Ok(j) => j,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        let outer_key_cols: Vec<usize> =
            v.outer_join_keys.iter().map(|c| c.index as usize).collect();
        let inner_key_cols: Vec<usize> =
            v.inner_join_keys.iter().map(|c| c.index as usize).collect();
        let inner_key_col_ids: Vec<i64> = v.inner_join_keys.iter().map(|c| c.id).collect();
        let key_collators = v
            .inner_join_keys
            .iter()
            .map(|c| tidb_types::collate::get_collator(c.ret_type.get_collate()))
            .collect();

        let outer_hash_cols: Vec<usize> =
            v.outer_hash_keys.iter().map(|c| c.index as usize).collect();
        let inner_hash_cols: Vec<usize> =
            v.inner_hash_keys.iter().map(|c| c.index as usize).collect();
        let hash_collators = v
            .inner_hash_keys
            .iter()
            .map(|c| tidb_types::collate::get_collator(c.ret_type.get_collate()))
            .collect();

        let parts = IndexLookUpJoinParts {
            base,
            outer_ctx: OuterCtx {
                row_types: outer_types.into_iter().map(Arc::new).collect(),
                key_cols: outer_key_cols,
                hash_types: outer_hash_types,
                hash_cols: outer_hash_cols,
                filter: outer_filter,
            },
            inner_ctx: InnerCtx {
                row_types: inner_types,
                key_cols: Arc::from(inner_key_cols),
                key_col_ids: Arc::from(inner_key_col_ids),
                key_collators,
                hash_types: inner_hash_types,
                hash_cols: inner_hash_cols,
                hash_collators,
                col_lens: v.idx_col_lens.clone(),
                has_prefix_col,
            },
            reader_builder: Arc::new(reader_builder),
            joiner,
            is_outer_join: v.join_type.is_outer_join(),
            index_ranges: v.ranges.range().to_vec(),
            key_off2_idx_off: v.key_off2_idx_off.clone(),
            last_col_helper: v.compare_filters.clone(),
            concurrency: vars.index_lookup_join_concurrency().max(0) as usize,
            max_batch_size: vars.index_join_batch_size.max(0) as usize,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
            outer_filter_ctx: OuterFilterCtx {
                eval_ctx: inl_eval_ctx,
                enable_vectorized_expression: vars.enable_vectorized_expression,
            },
        };
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::IndexLookUpJoin);
        Some(new_index_look_up_join(parts))
    }

    /// buildMergeJoin builds MergeJoinExec executor.
    ///
    /// The session values the executor reads are taken here (N2). Go's `defaultValues == nil`
    /// is an empty `DefaultValues` (the planner never sets an empty non-nil slice). The
    /// `StmtCtx` field is not kept (never read).
    // go: executorBuilder.buildMergeJoin L2 (session values taken here [M-CTX]; NewJoiner returns an error where Go panics)
    pub async fn build_merge_join(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalMergeJoin,
    ) -> Option<MergeJoinExec> {
        use tidb_planner::PhysicalPlan as _;
        let left_exec = Box::pin(self.build(sctx, Some(&v.children()[0]))).await;
        if self.err.is_some() {
            return None;
        }
        let left_exec = left_exec?;

        let right_exec = Box::pin(self.build(sctx, Some(&v.children()[1]))).await;
        if self.err.is_some() {
            return None;
        }
        let right_exec = right_exec?;
        self.build_merge_join_from_child_execs(sctx, v, left_exec, right_exec)
    }

    /// The part of `buildMergeJoin` after the children are built: tests pass child executors
    /// (Go's tests give the builder mock plans that return them).
    // go-part: executorBuilder.buildMergeJoin L1 (after the children are built)
    pub fn build_merge_join_from_child_execs(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalMergeJoin,
        left_exec: Box<dyn Executor>,
        right_exec: Box<dyn Executor>,
    ) -> Option<MergeJoinExec> {
        use tidb_planner::PhysicalPlan as _;
        let mut default_values = v.default_values.clone();
        if default_values.is_empty() {
            if v.join_type == JoinType::RightOuterJoin {
                default_values =
                    vec![tidb_types::datum::Datum::default(); left_exec.schema().len()];
            } else {
                default_values =
                    vec![tidb_types::datum::Datum::default(); right_exec.schema().len()];
            }
        }

        let mut cols_from_children: &[Arc<Column>] = &v.schema().columns;
        if v.join_type == JoinType::LeftOuterSemiJoin
            || v.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_from_children = &cols_from_children[..cols_from_children.len() - 1];
        }

        let left_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(left_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let right_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(right_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let (left_exec, right_exec, mj_prefetch) =
            crate::decode_sql_digests::maybe_wrap_join_children(
                &*sctx,
                left_exec,
                right_exec,
                crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.left_conditions),
                crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.right_conditions),
                crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.other_conditions),
            );
        let vars = sctx.get_session_vars();
        let base = new_base_executor_with_ret_types(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.sealed_ret_field_types().cloned(),
            v.id() as isize,
            vec![left_exec, right_exec],
        );
        let children_used = mark_children_used_cols(
            cols_from_children,
            &[v.children()[0].schema(), v.children()[1].schema()],
        );
        let children_used: [Vec<usize>; 2] = [children_used[0].clone(), children_used[1].clone()];
        let mut mj_eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref p) = mj_prefetch {
            mj_eval_ctx = p.armed_eval_ctx(mj_eval_ctx);
        }
        let joiner_ctx = JoinerCtx {
            eval_ctx: Arc::clone(&mj_eval_ctx),
            enable_vectorized_expression: vars.enable_vectorized_expression,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
        };
        let joiner = match new_joiner(
            &joiner_ctx,
            v.join_type,
            v.join_type == JoinType::RightOuterJoin,
            &default_values,
            v.other_conditions.clone(),
            &left_types,
            &right_types,
            Some(&children_used),
            false,
        ) {
            Ok(j) => j,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };

        let left_table =
            new_merge_join_table(0, v.left_join_keys.clone(), v.left_conditions.clone());
        let right_table =
            new_merge_join_table(1, v.right_join_keys.clone(), v.right_conditions.clone());

        let (mut inner_table, outer_table) = if v.join_type == JoinType::RightOuterJoin {
            (left_table, right_table)
        } else {
            (right_table, left_table)
        };
        inner_table.is_inner = true;

        // optimizer should guarantee that filters on inner table are pushed down
        // to tikv or extracted to a Selection.
        if !inner_table.filters.is_empty() {
            self.err = Some(tidb_base::errors::annotate(
                tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                "merge join's inner filter should be empty.",
            ));
            return None;
        }

        let core = new_merge_join_core(
            v.compare_funcs.clone(),
            joiner,
            v.join_type.is_outer_join(),
            v.desc,
            inner_table,
            outer_table,
            MergeJoinCtx {
                eval_ctx: mj_eval_ctx,
                enable_vectorized_expression: vars.enable_vectorized_expression,
                // `e.MaxChunkSize()`: read again when the executor opens.
                max_chunk_size: vars.max_chunk_size as usize,
            },
        );
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::MergeJoin);
        Some(new_merge_join_exec(base, core))
    }

    /// The index hash join over the index lookup join `buildIndexLookUpJoin` makes, with a
    /// copy of its joiner for each inner worker.
    // go: executorBuilder.buildIndexNestedLoopHashJoin L1
    pub async fn build_index_nested_loop_hash_join(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalIndexHashJoin,
    ) -> Option<IndexNestedLoopHashJoin> {
        let join_exec = self.build_index_look_up_join(sctx, &v.index_join).await;
        if self.err.is_some() {
            return None;
        }
        let e = join_exec?;
        let concurrency = e.concurrency;
        let joiners = (0..concurrency)
            .map(|_| e.core.joiner.clone_joiner())
            .collect();
        Some(new_index_nested_loop_hash_join(
            e,
            joiners,
            v.keep_outer_order,
        ))
    }

    /// Builds `IndexLookUpMergeJoin` from a `PhysicalIndexMergeJoin` plan.
    // go: executorBuilder.buildIndexLookUpMergeJoin L2 (session values taken here [M-CTX])
    pub async fn build_index_look_up_merge_join(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalIndexMergeJoin,
    ) -> Option<IndexLookUpMergeJoin> {
        use tidb_expression::expression::Expr;
        use tidb_planner::PhysicalPlan as _;

        let inner_child_idx = v.inner_child_idx as usize;
        let outer_plan = Arc::clone(&v.children()[1 - inner_child_idx]);
        let outer_exec = Box::pin(self.build(sctx, Some(&outer_plan))).await;
        if self.err.is_some() {
            return None;
        }
        let outer_exec = outer_exec?;
        let outer_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(outer_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();

        let inner_plan = Arc::clone(&v.children()[inner_child_idx]);
        let mut inner_types = Vec::with_capacity(inner_plan.schema().len());
        for col in &inner_plan.schema().columns {
            let mut t = (*col.ret_type).clone();
            // Avoid truncation errors when converting outer columns to build lookup keys.
            if t.eval_type() == tidb_parser::types::ETString {
                t.set_flen(tidb_parser::types::UnspecifiedLength);
            }
            inner_types.push(t);
        }

        let (outer_filter, left_types, right_types) = if inner_child_idx == 0 {
            if !v.left_conditions.is_empty() {
                self.err = Some(tidb_base::errors::annotate(
                    tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                    "join's inner condition should be empty",
                ));
                return None;
            }
            (
                v.right_conditions.clone(),
                inner_types.clone(),
                outer_types.clone(),
            )
        } else {
            if !v.right_conditions.is_empty() {
                self.err = Some(tidb_base::errors::annotate(
                    tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                    "join's inner condition should be empty",
                ));
                return None;
            }
            (
                v.left_conditions.clone(),
                outer_types.clone(),
                inner_types.clone(),
            )
        };

        let default_values = if v.default_values.is_empty() {
            vec![tidb_types::datum::Datum::default(); inner_types.len()]
        } else {
            v.default_values.clone()
        };

        let outer_key_cols: Vec<usize> =
            v.outer_join_keys.iter().map(|c| c.index as usize).collect();
        let inner_key_cols: Vec<usize> =
            v.inner_join_keys.iter().map(|c| c.index as usize).collect();
        let inner_key_col_ids: Vec<i64> = v.inner_join_keys.iter().map(|c| c.id).collect();
        let key_collators = v
            .inner_join_keys
            .iter()
            .map(|c| tidb_types::collate::get_collator(c.ret_type.get_collate()))
            .collect();

        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::IndexLookUpJoin);

        let mut reader_builder = match self
            .new_data_reader_builder(sctx, Some(Arc::clone(&inner_plan)))
            .await
        {
            Ok(rb) => rb,
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        };
        match Box::pin(prepare_index_join_inner(
            &mut reader_builder.builder,
            sctx,
            &inner_plan,
        ))
        .await
        {
            Ok(inner) => {
                reader_builder.index_join_inner = Some(Arc::new(parking_lot::Mutex::new(inner)));
            }
            Err(err) => {
                self.err = Some(err);
                return None;
            }
        }

        let outer_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&outer_filter);
        let other_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.other_conditions);
        let (outer_exec, inl_merge_prefetch) = if outer_has_decode {
            crate::decode_sql_digests::maybe_wrap_single_child(&*sctx, outer_exec, true)
        } else if other_has_decode {
            if let Some(prefetch) =
                crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_session(
                    &*sctx,
                    crate::decode_sql_digests::TriggerCondition::Both,
                )
            {
                let killer = sctx.sql_killer();
                let vars = sctx.get_session_vars();
                reader_builder.sql_digest_prefetch = Some(Arc::clone(&prefetch));
                let wrapped = crate::decode_sql_digests::wrap_child_with_prefetch(
                    outer_exec,
                    Arc::clone(&prefetch),
                    0,
                    vars,
                    &killer,
                );
                (wrapped, Some(prefetch))
            } else {
                (outer_exec, None)
            }
        } else {
            (outer_exec, None)
        };

        let vars = sctx.get_session_vars();
        let base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            vec![outer_exec],
        );

        let mut cols_from_children: &[Arc<Column>] = &v.schema().columns;
        if v.join_type == JoinType::LeftOuterSemiJoin
            || v.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_from_children = &cols_from_children[..cols_from_children.len() - 1];
        }
        let children_used = mark_children_used_cols(
            cols_from_children,
            &[v.children()[0].schema(), v.children()[1].schema()],
        );
        let children_used: [Vec<usize>; 2] = [children_used[0].clone(), children_used[1].clone()];
        let concurrency = vars.index_lookup_join_concurrency().max(1) as usize;
        let mut inl_merge_eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref p) = inl_merge_prefetch {
            inl_merge_eval_ctx = p.armed_eval_ctx(inl_merge_eval_ctx);
        }
        let joiner_ctx = JoinerCtx {
            eval_ctx: Arc::clone(&inl_merge_eval_ctx),
            enable_vectorized_expression: vars.enable_vectorized_expression,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
        };
        let mut joiners = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            match new_joiner(
                &joiner_ctx,
                v.join_type,
                inner_child_idx == 0,
                &default_values,
                v.other_conditions.clone(),
                &left_types,
                &right_types,
                Some(&children_used),
                false,
            ) {
                Ok(j) => joiners.push(j),
                Err(err) => {
                    self.err = Some(err);
                    return None;
                }
            }
        }

        let outer_join_key_exprs = v
            .outer_join_keys
            .iter()
            .map(|c| Expr::Column((**c).clone()).into_ref())
            .collect();
        let inner_join_key_exprs = v
            .inner_join_keys
            .iter()
            .map(|c| Expr::Column((**c).clone()).into_ref())
            .collect();
        let key_off2_key_off_order_by_idx: Vec<usize> = v
            .key_off2_key_off_order_by_idx
            .iter()
            .map(|&i| i as usize)
            .collect();

        let parts = IndexLookUpMergeJoinParts {
            base,
            outer_merge_ctx: OuterMergeCtx {
                row_types: outer_types,
                join_keys: v.outer_join_keys.clone(),
                join_key_exprs: outer_join_key_exprs,
                key_cols: outer_key_cols,
                filter: outer_filter,
                need_outer_sort: v.need_outer_sort,
                compare_funcs: v.outer_compare_funcs.clone(),
            },
            inner_merge_ctx: InnerMergeCtx {
                reader_builder: Arc::new(reader_builder),
                row_types: inner_types,
                join_keys: v.inner_join_keys.clone(),
                join_key_exprs: inner_join_key_exprs,
                key_cols: Arc::from(inner_key_cols),
                key_col_ids: Arc::from(inner_key_col_ids),
                key_collators,
                compare_funcs: v.compare_funcs.clone(),
                col_lens: v.idx_col_lens.clone(),
                desc: v.desc,
                key_off2_key_off_order_by_idx,
            },
            joiners,
            is_outer_join: v.join_type.is_outer_join(),
            index_ranges: v.ranges.range().to_vec(),
            key_off2_idx_off: v.key_off2_idx_off.clone(),
            last_col_helper: v.compare_filters.clone(),
            concurrency,
            max_batch_size: vars.index_join_batch_size.max(0) as usize,
            outer_filter_ctx: OuterFilterCtx {
                eval_ctx: inl_merge_eval_ctx,
                enable_vectorized_expression: vars.enable_vectorized_expression,
            },
        };
        Some(new_index_look_up_merge_join(parts))
    }

    /// Builds a [`crate::join::hash_join_v2::HashJoinV2Exec`] from `v` (`tidb_hash_join_version = optimized`).
    // go: executorBuilder.buildHashJoinV2 L2 (session values taken here [M-CTX])
    pub async fn build_hash_join_v2(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalHashJoin,
    ) -> Option<Box<dyn Executor>> {
        use tidb_planner::PhysicalPlan as _;
        let left_exec = Box::pin(self.build(sctx, Some(&v.children()[0]))).await;
        if self.err.is_some() {
            return None;
        }
        let left_exec = left_exec?;
        let right_exec = Box::pin(self.build(sctx, Some(&v.children()[1]))).await;
        if self.err.is_some() {
            return None;
        }
        let right_exec = right_exec?;
        self.build_hash_join_v2_from_child_execs(sctx, v, left_exec, right_exec)
            .map(|e| Box::new(e) as Box<dyn Executor>)
    }

    /// The part of `buildHashJoinV2` after children are built (callable directly in unit tests).
    // go-part: executorBuilder.buildHashJoinV2 L1 (after the children are built)
    pub fn build_hash_join_v2_from_child_execs(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &PhysicalHashJoin,
        left_exec: Box<dyn Executor>,
        right_exec: Box<dyn Executor>,
    ) -> Option<crate::join::hash_join_v2::HashJoinV2Exec> {
        use tidb_planner::PhysicalPlan as _;
        let right_as_build_side = !((v.inner_child_idx == 1 && v.use_outer_to_build)
            || (v.inner_child_idx == 0 && !v.use_outer_to_build));

        let lhs_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(left_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let rhs_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(right_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let mut joined_types = Vec::with_capacity(lhs_types.len() + rhs_types.len());
        joined_types.extend_from_slice(&lhs_types);
        joined_types.extend_from_slice(&rhs_types);

        if v.inner_child_idx == 1 {
            if !v.right_conditions.is_empty() {
                self.err = Some(tidb_base::errors::annotate(
                    tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                    "join's inner condition should be empty",
                ));
                return None;
            }
        } else if !v.left_conditions.is_empty() {
            self.err = Some(tidb_base::errors::annotate(
                tidb_base::dbterror::exeerrors::ErrBuildExecutor.clone(),
                "join's inner condition should be empty",
            ));
            return None;
        }

        let (build_side_child, build_keys, probe_keys, build_filter, probe_filter) =
            if v.use_outer_to_build {
                if v.inner_child_idx == 1 {
                    (
                        0usize,
                        &v.left_join_keys,
                        &v.right_join_keys,
                        v.left_conditions.clone(),
                        Vec::new(),
                    )
                } else {
                    (
                        1usize,
                        &v.right_join_keys,
                        &v.left_join_keys,
                        v.right_conditions.clone(),
                        Vec::new(),
                    )
                }
            } else if v.inner_child_idx == 0 {
                (
                    0usize,
                    &v.left_join_keys,
                    &v.right_join_keys,
                    Vec::new(),
                    v.right_conditions.clone(),
                )
            } else {
                (
                    1usize,
                    &v.right_join_keys,
                    &v.left_join_keys,
                    Vec::new(),
                    v.left_conditions.clone(),
                )
            };

        let probe_key_col_idx: Vec<usize> = probe_keys.iter().map(|c| c.index as usize).collect();
        let build_key_col_idx: Vec<usize> = build_keys.iter().map(|c| c.index as usize).collect();

        let mut cols_from_children: &[Arc<Column>] = &v.schema().columns;
        if v.join_type == JoinType::LeftOuterSemiJoin
            || v.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_from_children = &cols_from_children[..cols_from_children.len() - 1];
        }
        let children_used = mark_children_used_cols(
            cols_from_children,
            &[v.children()[0].schema(), v.children()[1].schema()],
        );
        let l_used = children_used[0].clone();
        let r_used = children_used[1].clone();
        let (l_used_in_other_condition, r_used_in_other_condition) =
            if !v.other_conditions.is_empty() {
                let left_col_size = v.children()[0].schema().len();
                extract_used_columns_in_join_other_condition(&v.other_conditions, left_col_size)
            } else {
                (Vec::new(), Vec::new())
            };

        let mut left_types: Vec<tidb_parser::types::FieldType> =
            Vec::with_capacity(v.left_join_keys.len() + v.left_na_join_keys.len());
        let mut right_types: Vec<tidb_parser::types::FieldType> =
            Vec::with_capacity(v.right_join_keys.len() + v.right_na_join_keys.len());
        for (i, col) in v.left_join_keys.iter().enumerate() {
            left_types.push(lhs_types[col.index as usize].clone());
            left_types[i].set_flag(col.ret_type.get_flag());
        }
        let mut offset = v.left_join_keys.len();
        for (i, col) in v.left_na_join_keys.iter().enumerate() {
            left_types.push(lhs_types[col.index as usize].clone());
            left_types[i + offset].set_flag(col.ret_type.get_flag());
        }
        for (i, col) in v.right_join_keys.iter().enumerate() {
            right_types.push(rhs_types[col.index as usize].clone());
            right_types[i].set_flag(col.ret_type.get_flag());
        }
        offset = v.right_join_keys.len();
        for (i, col) in v.right_na_join_keys.iter().enumerate() {
            right_types.push(rhs_types[col.index as usize].clone());
            right_types[i + offset].set_flag(col.ret_type.get_flag());
        }

        for (i, cond) in v.equal_conditions.iter().enumerate() {
            let sf = cond.as_scalar_function().expect("equal condition");
            let (chs, coll) = sf.charset_and_collation();
            left_types[i].set_charset(chs);
            left_types[i].set_collate(coll);
            right_types[i].set_charset(chs);
            right_types[i].set_collate(coll);
        }
        offset = v.equal_conditions.len();
        for (i, cond) in v.na_equal_conditions.iter().enumerate() {
            let sf = cond
                .as_scalar_function()
                .expect("null aware equal condition");
            let (chs, coll) = sf.charset_and_collation();
            left_types[i + offset].set_charset(chs);
            left_types[i + offset].set_collate(coll);
            right_types[i + offset].set_charset(chs);
            right_types[i + offset].set_collate(coll);
        }

        let (build_key_types, probe_key_types, build_types) = if right_as_build_side {
            (right_types, left_types, rhs_types)
        } else {
            (left_types, right_types, lhs_types)
        };

        let eq_has_decode =
            crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.equal_conditions)
                || crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.na_equal_conditions);
        let (left_exec, right_exec, hj_v2_prefetch) =
            crate::decode_sql_digests::maybe_wrap_join_children(
                &*sctx,
                left_exec,
                right_exec,
                eq_has_decode
                    || crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.left_conditions),
                eq_has_decode
                    || crate::decode_sql_digests::exprs_have_decode_sql_digests(
                        &v.right_conditions,
                    ),
                crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.other_conditions),
            );
        let vars = sctx.get_session_vars();
        let mut hj_v2_eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        if let Some(ref p) = hj_v2_prefetch {
            hj_v2_eval_ctx = p.armed_eval_ctx(hj_v2_eval_ctx);
        }
        let cfg = crate::join::hash_join_v2::HashJoinV2Config {
            eval_ctx: hj_v2_eval_ctx,
            enable_vectorized_expression: vars.enable_vectorized_expression,
            init_chunk_size: vars.init_chunk_size as usize,
            max_chunk_size: vars.max_chunk_size as usize,
            join_type: v.join_type,
            right_as_build_side,
            concurrency: v.concurrency.max(1),
            build_side_child,
            build_filter,
            probe_filter,
            other_condition: v.other_conditions.clone(),
            l_used,
            r_used,
            l_used_in_other_condition,
            r_used_in_other_condition,
            build_key_col_idx,
            build_types,
            build_key_types,
            probe_key_col_idx,
            probe_key_types,
            joined_types,
        };
        let base = new_base_executor(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            vec![left_exec, right_exec],
        );
        tidb_metrics::expensive(tidb_metrics::ExpensiveExec::HashJoin);
        Some(crate::join::hash_join_v2::new_hash_join_v2_exec(base, cfg))
    }
}

/// The inner side of an index join, prepared when the join is built (spec D12.7 §4.3): one
/// node per inner plan node, with the part of Go's per-task building that needs the session —
/// the readers without ranges (`buildNoRange*`), and the session values of the Projection,
/// Selection and aggregation executors. Each task copies it and builds its executors from the
/// copy (`build_executor_for_index_join_internal`).
///
/// The readers are held by value: one node per inner plan node, made once per join.
/// Pre-computed condition-based partition pruning state for an `IndexJoin` partitioned inner
/// reader (N2: `dataReaderBuilder.partitionPruning` runs once pre-`open()` in
/// `prepare_index_join_inner`, matching Go's `sync.Once` result without holding `sctx`).
// glue: pre-computed dataReaderBuilder.partitionPruning state (N2, spec D12.7 §4.3)
#[derive(Clone)]
pub struct IndexJoinPartState {
    pub tbl: TableRef,
    pub pruned_partitions: Vec<Arc<dyn PhysicalTable>>,
}

impl IndexJoinPartState {
    fn partitioned_table(&self) -> Result<&dyn PartitionedTable, Error> {
        self.tbl.get_partitioned_table().ok_or_else(|| {
            Error::plain("partitioned inner table does not implement PartitionedTable")
        })
    }
}

#[allow(clippy::large_enum_variant)]
pub enum IndexJoinInner {
    TableReader {
        plan: Plan,
        reader: TableReaderExecutor,
        use_dynamic_partition_prune: bool,
        part_state: Option<IndexJoinPartState>,
    },
    IndexReader {
        plan: Plan,
        reader: IndexReaderExecutor,
        use_dynamic_partition_prune: bool,
        part_state: Option<IndexJoinPartState>,
    },
    IndexLookUpReader {
        plan: Plan,
        reader: IndexLookUpExecutor,
        use_dynamic_partition_prune: bool,
        part_state: Option<IndexJoinPartState>,
    },
    Projection {
        plan: Plan,
        ctx: crate::projection::ProjectionExecutorContext,
        base: exec::BaseExecutorV2,
        stats_coll: Option<Arc<tidb_execdetails::execdetails::RuntimeStatsColl>>,
        num_workers: i64,
        max_chunk_size: i64,
        child: Box<IndexJoinInner>,
    },
    Selection {
        plan: Plan,
        ctx: crate::select::SelectionExecutorContext,
        base: exec::BaseExecutorV2,
        stats_coll: Option<Arc<tidb_execdetails::execdetails::RuntimeStatsColl>>,
        child: Box<IndexJoinInner>,
    },
    HashAgg {
        plan: Plan,
        env: AggBuildEnv,
        child: Box<IndexJoinInner>,
    },
    StreamAgg {
        plan: Plan,
        env: AggBuildEnv,
        child: Box<IndexJoinInner>,
    },
    UnionScan {
        plan: Plan,
        base: exec::BaseExecutorV2,
        expr_ctx: ExprContextRef,
        stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>,
        loc: Arc<tidb_base::gostd::time::Location>,
        sql_mode: tidb_base::mysql::SQLMode,
        connection_id: u64,
        start_ts: u64,
        in_dml: bool,
        enable_vectorized_expression: bool,
        /// Cached-table snapshot resolved once pre-open in `prepare_index_join_inner`
        /// (`rs-native-opt`, #658) instead of re-resolving on every inner lookup task.
        resolved_cache: Option<Arc<tidb_infoschema::table::ImmutableKvCache>>,
        sql_digest_prefetch: Option<Arc<crate::decode_sql_digests::LazyFullSnapshotPrefetch>>,
        child: Box<IndexJoinInner>,
    },
}

impl IndexJoinInner {
    /// A copy for one task: the readers are copied field by field (what `buildNoRange*` would
    /// build again), the prototype bases without children.
    // glue: per-task copy of the prepared inner side (spec D12.7 §4.3)
    pub fn copy_for_task(&self) -> IndexJoinInner {
        match self {
            IndexJoinInner::TableReader {
                plan,
                reader,
                use_dynamic_partition_prune,
                part_state,
            } => IndexJoinInner::TableReader {
                plan: Arc::clone(plan),
                reader: copy_table_reader(reader),
                use_dynamic_partition_prune: *use_dynamic_partition_prune,
                part_state: part_state.clone(),
            },
            IndexJoinInner::IndexReader {
                plan,
                reader,
                use_dynamic_partition_prune,
                part_state,
            } => IndexJoinInner::IndexReader {
                plan: Arc::clone(plan),
                reader: copy_index_reader(reader),
                use_dynamic_partition_prune: *use_dynamic_partition_prune,
                part_state: part_state.clone(),
            },
            IndexJoinInner::IndexLookUpReader {
                plan,
                reader,
                use_dynamic_partition_prune,
                part_state,
            } => IndexJoinInner::IndexLookUpReader {
                plan: Arc::clone(plan),
                reader: copy_index_look_up_reader(reader),
                use_dynamic_partition_prune: *use_dynamic_partition_prune,
                part_state: part_state.clone(),
            },
            IndexJoinInner::Projection {
                plan,
                ctx,
                base,
                stats_coll,
                num_workers,
                max_chunk_size,
                child,
            } => IndexJoinInner::Projection {
                plan: Arc::clone(plan),
                ctx: ctx.clone(),
                base: base.clone_without_children(),
                stats_coll: stats_coll.clone(),
                num_workers: *num_workers,
                max_chunk_size: *max_chunk_size,
                child: Box::new(child.copy_for_task()),
            },
            IndexJoinInner::Selection {
                plan,
                ctx,
                base,
                stats_coll,
                child,
            } => IndexJoinInner::Selection {
                plan: Arc::clone(plan),
                ctx: ctx.clone(),
                base: base.clone_without_children(),
                stats_coll: stats_coll.clone(),
                child: Box::new(child.copy_for_task()),
            },
            IndexJoinInner::HashAgg { plan, env, child } => IndexJoinInner::HashAgg {
                plan: Arc::clone(plan),
                env: env.copy(),
                child: Box::new(child.copy_for_task()),
            },
            IndexJoinInner::StreamAgg { plan, env, child } => IndexJoinInner::StreamAgg {
                plan: Arc::clone(plan),
                env: env.copy(),
                child: Box::new(child.copy_for_task()),
            },
            IndexJoinInner::UnionScan {
                plan,
                base,
                expr_ctx,
                stmt_ctx,
                loc,
                sql_mode,
                connection_id,
                start_ts,
                in_dml,
                enable_vectorized_expression,
                resolved_cache,
                sql_digest_prefetch,
                child,
            } => IndexJoinInner::UnionScan {
                plan: Arc::clone(plan),
                base: base.clone_without_children(),
                expr_ctx: Arc::clone(expr_ctx),
                stmt_ctx: Arc::clone(stmt_ctx),
                loc: Arc::clone(loc),
                sql_mode: *sql_mode,
                connection_id: *connection_id,
                start_ts: *start_ts,
                in_dml: *in_dml,
                enable_vectorized_expression: *enable_vectorized_expression,
                resolved_cache: resolved_cache.clone(),
                sql_digest_prefetch: sql_digest_prefetch.clone(),
                child: Box::new(child.copy_for_task()),
            },
        }
    }
}

/// Resolves the [`PartitionedTable`] for a partitioned `IndexJoin` inner reader, checks its
/// `partition_expr` pre-`open()` (so deferred `blocked-by:D08.*` errors surface before any
/// executor opens), and runs condition-based `dataReaderBuilder.partitionPruning` once.
// glue: pre-open partition preparation for IndexJoin inner readers (N2, A3 PART4)
async fn prepare_index_join_part_state(
    b: &ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    tbl: &TableRef,
    plan_part_info: Option<&tidb_planner::core::physical_plans::PhysPlanPartInfo>,
) -> Result<IndexJoinPartState, Error> {
    let tb_id = tbl.meta().id;
    let resolved = match &b.is {
        Some(is) => is.table_by_id_checked(IsCtx::background(), tb_id).await?,
        None => None,
    };
    let part_tbl = match resolved {
        Some(t) if t.get_partitioned_table().is_some() => t,
        _ => Arc::clone(tbl),
    };
    let pt = part_tbl.get_partitioned_table().ok_or_else(|| {
        Error::plain("partitioned inner table does not implement PartitionedTable")
    })?;
    let _ = pt.partition_expr()?;
    let pruned_partitions = data_reader_partition_pruning(sctx, pt, plan_part_info)?;
    Ok(IndexJoinPartState {
        tbl: part_tbl,
        pruned_partitions,
    })
}

/// Prepares the inner side of an index join (spec D12.7 §4.3): walks the inner plan as
/// `buildExecutorForIndexJoinInternal` does, and does the part of each case that needs the
/// session. The branches Go stops at in the first task (a UnionScan, a global index on a
/// partitioned table) stop here, before any executor is opened.
// glue: build-time half of dataReaderBuilder.buildExecutorForIndexJoinInternal (N2, spec D12.7 §4.3)
pub async fn prepare_index_join_inner(
    b: &mut ExecutorBuilder,
    sctx: &mut dyn SessionContext,
    plan: &Plan,
) -> Result<IndexJoinInner, Error> {
    use tidb_planner::PhysicalPlan as _;
    let use_dynamic_partition_prune = sctx
        .get_session_vars()
        .stmt_ctx()
        .use_dynamic_partition_prune();
    let any = plan.as_any();
    if let Some(v) = any.downcast_ref::<PhysicalTableReader>() {
        let reader = build_no_range_table_reader(b, sctx, v).await?;
        let part_state = if let Some(tbl) = reader.table.as_ref()
            && tbl.meta().get_partition_info().is_some()
            && use_dynamic_partition_prune
        {
            Some(prepare_index_join_part_state(b, sctx, tbl, v.plan_part_info.as_deref()).await?)
        } else {
            None
        };
        return Ok(IndexJoinInner::TableReader {
            plan: Arc::clone(plan),
            reader,
            use_dynamic_partition_prune,
            part_state,
        });
    }
    if let Some(v) = any.downcast_ref::<PhysicalIndexReader>() {
        let mut reader = build_no_range_index_reader(b, sctx, v).await?;
        let part_state = if let Some(tbl) = reader.table.as_ref().map(Arc::clone)
            && tbl.meta().get_partition_info().is_some()
        {
            let is_global = v
                .index_plans
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
                .is_some_and(|is| is.index.global);
            if use_dynamic_partition_prune && is_global {
                let pt = tbl.get_partitioned_table().ok_or_else(|| {
                    Error::plain(format!("table {} is not partitioned", tbl.meta().id))
                })?;
                reader.partition_id_map =
                    get_partition_ids_after_pruning(sctx, pt, v.plan_part_info.as_deref())?;
                None
            } else if use_dynamic_partition_prune {
                Some(
                    prepare_index_join_part_state(b, sctx, &tbl, v.plan_part_info.as_deref())
                        .await?,
                )
            } else {
                None
            }
        } else {
            None
        };
        return Ok(IndexJoinInner::IndexReader {
            plan: Arc::clone(plan),
            reader,
            use_dynamic_partition_prune,
            part_state,
        });
    }
    if let Some(v) = any.downcast_ref::<PhysicalIndexLookUpReader>() {
        let mut reader = build_no_range_index_look_up_reader(b, sctx, v).await?;
        let part_state = if let Some(tbl) = reader.table.as_ref().map(Arc::clone)
            && tbl.meta().get_partition_info().is_some()
        {
            let is_global = v
                .index_plans
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
                .is_some_and(|is| is.index.global);
            if use_dynamic_partition_prune && is_global {
                let pt = tbl.get_partitioned_table().ok_or_else(|| {
                    Error::plain(format!("table {} is not partitioned", tbl.meta().id))
                })?;
                reader.partition_id_map =
                    get_partition_ids_after_pruning(sctx, pt, v.plan_part_info.as_deref())?;
                None
            } else if use_dynamic_partition_prune {
                Some(
                    prepare_index_join_part_state(b, sctx, &tbl, v.plan_part_info.as_deref())
                        .await?,
                )
            } else {
                None
            }
        } else {
            None
        };
        return Ok(IndexJoinInner::IndexLookUpReader {
            plan: Arc::clone(plan),
            reader,
            use_dynamic_partition_prune,
            part_state,
        });
    }
    if let Some(v) = any.downcast_ref::<tidb_planner::core::physical_plans::PhysicalUnionScan>() {
        let ori_encounter = b.encounter_union_scan;
        b.encounter_union_scan = true;
        let child_res = Box::pin(prepare_index_join_inner(b, sctx, &v.children()[0])).await;
        b.encounter_union_scan = ori_encounter;
        let mut child = child_res?;
        let start_ts = b.get_snapshot_ts(sctx).await?;
        let vars = sctx.get_session_vars();
        let stmt_ctx = vars.stmt_ctx_arc();
        let in_dml = b.in_update_stmt || b.in_delete_stmt || b.in_insert_stmt;
        // rs-native-opt (#658): resolve the cached-table snapshot and mark the leaf template
        // dummy once pre-open so every per-task `copy_for_task()` reuses it without repeating
        // `TableCacheLease.load(SeqCst)` + `try_read_from_cache` per inner lookup task.
        let resolved_cache =
            resolve_cached_table_for_index_join_inner(&mut child, &stmt_ctx, start_ts, in_dml);
        let sql_digest_prefetch =
            if crate::decode_sql_digests::exprs_have_decode_sql_digests(&v.conditions) {
                crate::decode_sql_digests::LazyFullSnapshotPrefetch::from_session(
                    &*sctx,
                    crate::decode_sql_digests::TriggerCondition::Side(0),
                )
            } else {
                None
            };
        let mut expr_ctx = sctx.get_expr_ctx();
        if let Some(ref p) = sql_digest_prefetch {
            expr_ctx = p.armed_expr_ctx(expr_ctx);
        }
        return Ok(IndexJoinInner::UnionScan {
            plan: Arc::clone(plan),
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            expr_ctx,
            stmt_ctx,
            loc: vars.location(),
            sql_mode: tidb_base::mysql::SQLMode(vars.sql_mode),
            connection_id: vars.connection_id,
            start_ts,
            in_dml,
            enable_vectorized_expression: vars.enable_vectorized_expression,
            resolved_cache,
            sql_digest_prefetch,
            child: Box::new(child),
        });
    }
    if let Some(v) = any.downcast_ref::<PhysicalProjection>() {
        let child = Box::pin(prepare_index_join_inner(b, sctx, &v.children()[0])).await?;
        let vars = sctx.get_session_vars();
        return Ok(IndexJoinInner::Projection {
            plan: Arc::clone(plan),
            ctx: new_projection_executor_context(&*sctx),
            base: new_base_executor_v2(vars, &sctx.sql_killer(), None, 0, Vec::new()),
            stats_coll: vars.stmt_ctx().runtime_stats_coll.clone(),
            num_workers: vars.projection_concurrency(),
            max_chunk_size: vars.max_chunk_size,
            child: Box::new(child),
        });
    }
    if let Some(v) = any.downcast_ref::<PhysicalSelection>() {
        let child = Box::pin(prepare_index_join_inner(b, sctx, &v.children()[0])).await?;
        let vars = sctx.get_session_vars();
        return Ok(IndexJoinInner::Selection {
            plan: Arc::clone(plan),
            ctx: new_selection_executor_context(&*sctx),
            base: new_base_executor_v2(vars, &sctx.sql_killer(), None, 0, Vec::new()),
            stats_coll: vars.stmt_ctx().runtime_stats_coll.clone(),
            child: Box::new(child),
        });
    }
    if let Some(v) = any.downcast_ref::<PhysicalHashAgg>() {
        let child = Box::pin(prepare_index_join_inner(b, sctx, &v.children()[0])).await?;
        return Ok(IndexJoinInner::HashAgg {
            plan: Arc::clone(plan),
            env: AggBuildEnv::from_session(&*sctx),
            child: Box::new(child),
        });
    }
    if let Some(v) = any.downcast_ref::<PhysicalStreamAgg>() {
        let child = Box::pin(prepare_index_join_inner(b, sctx, &v.children()[0])).await?;
        return Ok(IndexJoinInner::StreamAgg {
            plan: Arc::clone(plan),
            env: AggBuildEnv::from_session(&*sctx),
            child: Box::new(child),
        });
    }
    Err(tidb_base::errors::new(
        "Wrong plan type for dataReaderBuilder",
    ))
}

/// A copy of a table reader without ranges (what `buildNoRangeTableReader` built).
// glue: field copy of a no-range TableReaderExecutor (spec D12.7 §4.3)
fn copy_table_reader(e: &TableReaderExecutor) -> TableReaderExecutor {
    TableReaderExecutor {
        ctx: e.ctx.clone(),
        base: e.base.clone_without_children(),
        index_usage_reporter: e.index_usage_reporter.clone(),
        table: e.table.clone(),
        kv_range_builder: e.kv_range_builder.clone(),
        ranges: e.ranges.clone(),
        grouped_ranges: e.grouped_ranges.clone(),
        group_by_col_idxs: e.group_by_col_idxs.clone(),
        kv_ranges: e.kv_ranges.clone(),
        dag_pb: e.dag_pb.clone(),
        start_ts: e.start_ts,
        txn_scope: e.txn_scope.clone(),
        read_replica_scope: e.read_replica_scope.clone(),
        is_staleness: e.is_staleness,
        net_data_size: e.net_data_size,
        columns: e.columns.clone(),
        result_handler: None,
        plans: e.plans.clone(),
        table_plan: e.table_plan.clone(),
        mem_tracker: e.mem_tracker.clone(),
        select_result_hook: e.select_result_hook.clone(),
        keep_order: e.keep_order,
        desc: e.desc,
        by_items: e.by_items.clone(),
        paging: e.paging,
        store_type: e.store_type,
        cor_col_in_filter: e.cor_col_in_filter,
        cor_col_in_access: e.cor_col_in_access,
        virtual_column_index: e.virtual_column_index.clone(),
        virtual_column_ret_field_types: e.virtual_column_ret_field_types.clone(),
        batch_cop: e.batch_cop,
        dummy: e.dummy,
    }
}

/// A copy of an index reader without ranges (what `buildNoRangeIndexReader` built).
// glue: field copy of a no-range IndexReaderExecutor (spec D12.7 §4.3)
fn copy_index_reader(e: &IndexReaderExecutor) -> IndexReaderExecutor {
    IndexReaderExecutor {
        ctx: e.ctx.clone(),
        base: e.base.clone_without_children(),
        index_usage_reporter: e.index_usage_reporter.clone(),
        table: e.table.as_ref().map(Arc::clone),
        index: Arc::clone(&e.index),
        physical_table_id: e.physical_table_id,
        ranges: e.ranges.clone(),
        grouped_ranges: e.grouped_ranges.clone(),
        partitions: e.partitions.clone(),
        part_range_map: e.part_range_map.clone(),
        kv_ranges: e.kv_ranges.clone(),
        dag_pb: e.dag_pb.clone(),
        start_ts: e.start_ts,
        txn_scope: e.txn_scope.clone(),
        read_replica_scope: e.read_replica_scope.clone(),
        is_staleness: e.is_staleness,
        net_data_size: e.net_data_size,
        result: None,
        columns: e.columns.clone(),
        output_columns: e.output_columns.clone(),
        partition_id_map: e.partition_id_map.clone(),
        paging: e.paging,
        keep_order: e.keep_order,
        desc: e.desc,
        by_items: e.by_items.clone(),
        cor_col_in_filter: e.cor_col_in_filter,
        cor_col_in_access: e.cor_col_in_access,
        idx_cols: e.idx_cols.clone(),
        col_lens: e.col_lens.clone(),
        plans: e.plans.clone(),
        mem_tracker: e.mem_tracker.as_ref().map(Arc::clone),
        select_result_hook: e.select_result_hook.clone(),
        dummy: e.dummy,
    }
}

/// A copy of an index lookup reader without ranges (what `buildNoRangeIndexLookUpReader`
/// built).
// glue: field copy of a no-range IndexLookUpExecutor (spec D12.7 §4.3)
fn copy_index_look_up_reader(e: &IndexLookUpExecutor) -> IndexLookUpExecutor {
    IndexLookUpExecutor {
        ctx: e.ctx.clone(),
        base: e.base.clone_without_children(),
        index_usage_reporter: e.index_usage_reporter.clone(),
        table: e.table.as_ref().map(Arc::clone),
        index: Arc::clone(&e.index),
        ranges: e.ranges.clone(),
        grouped_ranges: e.grouped_ranges.clone(),
        dag_pb: e.dag_pb.clone(),
        start_ts: e.start_ts,
        txn_scope: e.txn_scope.clone(),
        read_replica_scope: e.read_replica_scope.clone(),
        is_staleness: e.is_staleness,
        handle_idx: e.handle_idx.clone(),
        handle_cols: e.handle_cols.clone(),
        primary_key_index: e.primary_key_index.as_ref().map(Arc::clone),
        table_request: e.table_request.clone(),
        columns: e.columns.clone(),
        partition_id_map: e.partition_id_map.clone(),
        data_reader_builder: e.data_reader_builder.clone(),
        idx_net_data_size: e.idx_net_data_size,
        avg_row_size: e.avg_row_size,
        partition_table_mode: e.partition_table_mode,
        pruned_partitions: e.pruned_partitions.clone(),
        partition_range_map: e.partition_range_map.clone(),
        finished_tx: None,
        result_rx: None,
        result_curr: None,
        workers: Default::default(),
        mem_tracker: e.mem_tracker.as_ref().map(Arc::clone),
        check_index_value: e.check_index_value.clone(),
        grouped_kv_ranges: e.grouped_kv_ranges.clone(),
        worker_started: false,
        by_items: e.by_items.clone(),
        keep_order: e.keep_order,
        desc: e.desc,
        index_paging: e.index_paging,
        cor_col_in_idx_side: e.cor_col_in_idx_side,
        cor_col_in_tbl_side: e.cor_col_in_tbl_side,
        cor_col_in_access: e.cor_col_in_access,
        idx_plans: e.idx_plans.clone(),
        idx_plan_un_nature_orders: e.idx_plan_un_nature_orders.clone(),
        tbl_plans: e.tbl_plans.clone(),
        idx_cols: e.idx_cols.clone(),
        col_lens: e.col_lens.clone(),
        pushed_limit: e.pushed_limit,
        stats: None,
        select_result_hook: e.select_result_hook.clone(),
        dummy: e.dummy,
        index_look_up_push_down: e.index_look_up_push_down,
    }
}

/// Inspects a prepared `IndexJoinInner` template to check whether its leaf reader targets a
/// cached table and, if so, resolves its snapshot and sets `dummy = true` on the template
/// BEFORE the inner reader opens so zero TiKV RPCs are issued on cache hit.
// glue: pre-open cached table check for IndexJoin inner UnionScan (zero TiKV RPCs on cache hit)
fn resolve_cached_table_for_index_join_inner(
    inner: &mut IndexJoinInner,
    stmt_ctx: &tidb_sessionctx::stmtctx::StatementContext,
    start_ts: u64,
    in_dml: bool,
) -> Option<Arc<tidb_infoschema::table::ImmutableKvCache>> {
    match inner {
        IndexJoinInner::Selection { child, .. } => {
            resolve_cached_table_for_index_join_inner(child, stmt_ctx, start_ts, in_dml)
        }
        IndexJoinInner::TableReader { reader, .. } => {
            let tbl = reader.table.as_ref().map(Arc::clone)?;
            resolve_cache_and_mark_dummy(&tbl, stmt_ctx, start_ts, in_dml, || reader.set_dummy())
        }
        IndexJoinInner::IndexReader { reader, .. } => {
            let tbl = reader.table.as_ref().map(Arc::clone)?;
            resolve_cache_and_mark_dummy(&tbl, stmt_ctx, start_ts, in_dml, || reader.set_dummy())
        }
        IndexJoinInner::IndexLookUpReader { reader, .. } => {
            let tbl = reader.table.as_ref().map(Arc::clone)?;
            resolve_cache_and_mark_dummy(&tbl, stmt_ctx, start_ts, in_dml, || reader.set_dummy())
        }
        _ => None,
    }
}

// glue: helper shared by resolve_cached_table_for_index_join_inner
fn resolve_cache_and_mark_dummy(
    tbl: &TableRef,
    stmt_ctx: &tidb_sessionctx::stmtctx::StatementContext,
    start_ts: u64,
    in_dml: bool,
    set_dummy: impl FnOnce(),
) -> Option<Arc<tidb_infoschema::table::ImmutableKvCache>> {
    if tbl.meta().table_cache_status_type != tidb_model::TableCacheStatusEnable {
        return None;
    }
    let cached_tbl = tbl.as_cached_table()?;
    let lease_secs = tidb_sessionctx::variable::tidb_vars::TableCacheLease
        .load(Ordering::SeqCst)
        .max(0) as u64;
    let lease_duration = std::time::Duration::from_secs(lease_secs);
    let (cache_data, loading) = cached_tbl.try_read_from_cache(start_ts, lease_duration);
    if let Some(cache_data) = cache_data {
        stmt_ctx
            .read_from_table_cache
            .store(true, Ordering::Relaxed);
        set_dummy();
        return Some(cache_data);
    }
    if !loading && !in_dml && !stmt_ctx.in_explain_stmt {
        cached_tbl.update_lock_for_read(start_ts, lease_duration);
    }
    None
}

/// `dataReaderBuilder.partitionPruning`: condition-based dynamic partition pruning for an
/// index join's partitioned inner side (runs once pre-`open()` in `prepare_index_join_inner`,
/// avoiding Go's `sync.Once` while keeping `DataReaderBuilder` session-free under N2).
// go: dataReaderBuilder.partitionPruning L2 (runs once pre-open in prepare_index_join_inner instead of lazy sync.Once, N2)
pub fn data_reader_partition_pruning(
    sctx: &mut dyn SessionContext,
    tbl: &dyn PartitionedTable,
    plan_part_info: Option<&tidb_planner::core::physical_plans::PhysPlanPartInfo>,
) -> Result<Vec<Arc<dyn PhysicalTable>>, Error> {
    partition_pruning_exec(sctx, tbl, plan_part_info)
}

/// `buildIndexRangeForEachPartition` partitions `lookup_contents` by `content_pos` (physical
/// partition ID) and builds per-partition index ranges for each used partition.
#[allow(clippy::too_many_arguments)]
// go: buildIndexRangeForEachPartition L1
pub fn build_index_range_for_each_partition(
    rctx: &RangerContext,
    used_partitions: &[Arc<dyn PhysicalTable>],
    content_pos: &[i64],
    lookup_contents: &[IndexJoinLookUpContent<'_>],
    index_ranges: &mut [Range],
    key_off2_idx_off: &[isize],
    mut cwc: Option<&mut ColWithCmpFuncManager>,
    st: &EvalState,
) -> Result<HashMap<i64, Vec<Range>>, Error> {
    let mut content_bucket: HashMap<i64, Vec<&IndexJoinLookUpContent<'_>>> =
        HashMap::with_capacity(used_partitions.len());
    for p in used_partitions {
        content_bucket.insert(p.get_physical_id(), Vec::with_capacity(8));
    }
    for (i, &pos) in content_pos.iter().enumerate() {
        if let Some(bucket) = content_bucket.get_mut(&pos) {
            bucket.push(&lookup_contents[i]);
        }
    }
    let mut next_range: HashMap<i64, Vec<Range>> = HashMap::with_capacity(used_partitions.len());
    for p in used_partitions {
        let pid = p.get_physical_id();
        let bucket = content_bucket.get(&pid).map_or(&[][..], |v| v.as_slice());
        let ranges = build_ranges_for_index_join(
            rctx,
            bucket,
            index_ranges,
            key_off2_idx_off,
            cwc.as_deref_mut(),
            st,
        )?;
        next_range.insert(pid, ranges);
    }
    Ok(next_range)
}

/// `getPartitionKeyColOffsets` maps join key column IDs to table column offsets and verifies that
/// every column referenced by `pt.partition_expr()` is covered by those join keys.
/// Returns an empty `Vec` (matching Go `nil`) when per-row partition pruning is not possible.
// go: getPartitionKeyColOffsets L1
pub fn get_partition_key_col_offsets(
    key_col_ids: &[i64],
    pt: &dyn PartitionedTable,
) -> Result<Vec<usize>, Error> {
    let cols = pt.cols();
    let mut key_col_offsets = Vec::with_capacity(key_col_ids.len());
    for &col_id in key_col_ids {
        let Some(offset) = cols.iter().position(|col| col_id == col.id) else {
            return Ok(Vec::new());
        };
        key_col_offsets.push(offset);
    }
    let Some(pe) = pt.partition_expr()? else {
        return Ok(Vec::new());
    };
    let offset_set: HashSet<usize> = key_col_offsets.iter().copied().collect();
    for &offset in &pe.column_offset {
        if !offset_set.contains(&offset) {
            return Ok(Vec::new());
        }
    }
    Ok(key_col_offsets)
}

/// Return value of [`prune_partition_for_inner_executor`].
pub struct InnerPartitionPruneResult {
    pub used_partitions: Vec<Arc<dyn PhysicalTable>>,
    pub can_prune: bool,
    pub content_pos: Vec<i64>,
}

/// `dataReaderBuilder.prunePartitionForInnerExecutor` intersects pre-computed condition pruning
/// with per-row partition lookup using the batch's outer join keys.
// go: dataReaderBuilder.prunePartitionForInnerExecutor L1
pub fn prune_partition_for_inner_executor(
    ectx: &dyn ExprContext,
    part_state: &IndexJoinPartState,
    lookup_contents: &[IndexJoinLookUpContent<'_>],
) -> Result<InnerPartitionPruneResult, Error> {
    let cond_prune_result = &part_state.pruned_partitions;
    if lookup_contents.is_empty() {
        return Ok(InnerPartitionPruneResult {
            used_partitions: Vec::new(),
            can_prune: false,
            content_pos: Vec::new(),
        });
    }
    let pt = part_state.partitioned_table()?;
    let key_col_offsets = get_partition_key_col_offsets(&lookup_contents[0].key_col_ids, pt)?;
    if key_col_offsets.is_empty() {
        return Ok(InnerPartitionPruneResult {
            used_partitions: cond_prune_result.clone(),
            can_prune: false,
            content_pos: Vec::new(),
        });
    }

    let mut locate_key = vec![Datum::default(); pt.cols().len()];
    let mut partitions: HashMap<i64, Arc<dyn PhysicalTable>> = HashMap::new();
    let mut content_pos = vec![0i64; lookup_contents.len()];
    let eval_ctx = ectx.get_eval_ctx();
    for (idx, content) in lookup_contents.iter().enumerate() {
        for (i, data) in content.keys.iter().enumerate() {
            locate_key[key_col_offsets[i]] = data.clone();
        }
        let p = match pt.get_partition_by_row(eval_ctx.as_ref(), &locate_key) {
            Ok(p) => p,
            Err(err) if ErrNoPartitionForGivenValue.equal(&err) => continue,
            Err(err) => return Err(err),
        };
        let pid = p.get_physical_id();
        partitions.entry(pid).or_insert(p);
        content_pos[idx] = pid;
    }

    let mut used_partitions = Vec::with_capacity(partitions.len());
    for p in cond_prune_result {
        if partitions.contains_key(&p.get_physical_id()) {
            used_partitions.push(Arc::clone(p));
        }
    }
    // To make the final key ranges involving multiple partitions ordered.
    used_partitions.sort_by_key(|p| p.get_physical_id());
    Ok(InnerPartitionPruneResult {
        used_partitions,
        can_prune: true,
        content_pos,
    })
}

impl DataReaderBuilder {
    /// BuildExecutorForIndexJoin: the inner executor of one task, built from a copy of the
    /// prepared inner side (Go walks `builder.plan` with the session, spec D12.7 §4.3).
    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.BuildExecutorForIndexJoin L2 (walks the prepared inner side instead of the plan; the execution context and the evaluation state are passed in [M-GOCTX])
    pub async fn build_executor_for_index_join(
        &self,
        ctx: &ExecCtx,
        lookup_contents: &[IndexJoinLookUpContent<'_>],
        index_ranges: &mut [Range],
        key_off2_idx_off: &[isize],
        cwc: Option<&mut ColWithCmpFuncManager>,
        st: &EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&Arc<Tracker>>,
        interrupt_signal: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Box<dyn Executor>, Error> {
        let inner = self
            .index_join_inner
            .as_ref()
            .ok_or_else(|| tidb_base::errors::new("Wrong plan type for dataReaderBuilder"))?
            .lock()
            .copy_for_task();
        let mut inner_exec = self
            .build_executor_for_index_join_internal(
                ctx,
                inner,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
                can_reorder_handles,
                mem_tracker,
                interrupt_signal,
            )
            .await?;
        if let Some(ref prefetch) = self.sql_digest_prefetch {
            let proto_base = inner_exec.base().clone_without_children();
            inner_exec = crate::decode_sql_digests::wrap_child_with_prefetch_from_proto(
                inner_exec,
                Arc::clone(prefetch),
                1,
                &proto_base,
            );
        }
        Ok(inner_exec)
    }

    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.buildExecutorForIndexJoinInternal L2 (the switch is on the prepared inner side; the UnionScan case stops at build time; the test mock reader case is not ported [M-GOCTX])
    fn build_executor_for_index_join_internal<'a>(
        &'a self,
        ctx: &'a ExecCtx,
        plan: IndexJoinInner,
        lookup_contents: &'a [IndexJoinLookUpContent<'a>],
        index_ranges: &'a mut [Range],
        key_off2_idx_off: &'a [isize],
        cwc: Option<&'a mut ColWithCmpFuncManager>,
        st: &'a EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&'a Arc<Tracker>>,
        interrupt_signal: &'a Arc<std::sync::atomic::AtomicBool>,
    ) -> futures::future::BoxFuture<'a, Result<Box<dyn Executor>, Error>> {
        Box::pin(async move {
            match plan {
                IndexJoinInner::TableReader {
                    plan,
                    reader,
                    use_dynamic_partition_prune,
                    part_state,
                } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<PhysicalTableReader>()
                        .expect("a TableReader inner side");
                    self.build_table_reader_for_index_join(
                        ctx,
                        v,
                        reader,
                        use_dynamic_partition_prune,
                        part_state,
                        lookup_contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc,
                        st,
                        can_reorder_handles,
                        mem_tracker,
                        interrupt_signal,
                    )
                    .await
                }
                IndexJoinInner::IndexReader {
                    plan,
                    reader,
                    use_dynamic_partition_prune,
                    part_state,
                } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<PhysicalIndexReader>()
                        .expect("an IndexReader inner side");
                    self.build_index_reader_for_index_join(
                        ctx,
                        v,
                        reader,
                        use_dynamic_partition_prune,
                        part_state,
                        lookup_contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc,
                        st,
                        mem_tracker,
                        interrupt_signal,
                    )
                    .await
                }
                IndexJoinInner::IndexLookUpReader {
                    plan,
                    reader,
                    use_dynamic_partition_prune,
                    part_state,
                } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<PhysicalIndexLookUpReader>()
                        .expect("an IndexLookUpReader inner side");
                    self.build_index_look_up_reader_for_index_join(
                        ctx,
                        v,
                        reader,
                        use_dynamic_partition_prune,
                        part_state,
                        lookup_contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc,
                        st,
                        mem_tracker,
                        interrupt_signal,
                    )
                    .await
                }
                IndexJoinInner::Projection { .. } => {
                    self.build_projection_for_index_join(
                        ctx,
                        plan,
                        lookup_contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc,
                        st,
                        can_reorder_handles,
                        mem_tracker,
                        interrupt_signal,
                    )
                    .await
                }
                // Need to support physical selection because after PR 16389, TiDB will push down all the expr supported by TiKV or TiFlash
                // in predicate push down stage, so if there is an expr which only supported by TiFlash, a physical selection will be added after index read
                IndexJoinInner::Selection {
                    plan,
                    ctx: sel_ctx,
                    base,
                    stats_coll,
                    child,
                } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<PhysicalSelection>()
                        .expect("a Selection inner side");
                    let child_exec = self
                        .build_executor_for_index_join_internal(
                            ctx,
                            *child,
                            lookup_contents,
                            index_ranges,
                            key_off2_idx_off,
                            cwc,
                            st,
                            can_reorder_handles,
                            mem_tracker,
                            interrupt_signal,
                        )
                        .await?;
                    let mut e = SelectionExec {
                        ctx: sel_ctx,
                        base: base.build_new_base_executor_v2(
                            stats_coll.as_ref(),
                            Some(v.schema().clone()),
                            v.id() as isize,
                            vec![child_exec],
                        ),
                        batched: false,
                        has_sleep: false,
                        has_decode_sql_digests: false,
                        filters: v.conditions.clone(),
                        selected: Vec::new(),
                        input_row: None,
                        child_result: None,
                        mem_tracker: None,
                        eval_state: EvalState::new(),
                        rpn: RpnState::default(),
                    };
                    e.open_inner(ctx)?;
                    Ok(Box::new(e) as Box<dyn Executor>)
                }
                IndexJoinInner::HashAgg { plan, env, child } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<PhysicalHashAgg>()
                        .expect("a HashAgg inner side");
                    let child_exec = self
                        .build_executor_for_index_join_internal(
                            ctx,
                            *child,
                            lookup_contents,
                            index_ranges,
                            key_off2_idx_off,
                            cwc,
                            st,
                            can_reorder_handles,
                            mem_tracker,
                            interrupt_signal,
                        )
                        .await?;
                    let mut e = build_hash_agg_from_child_exec_with_env(
                        &env,
                        Some(child_exec),
                        v.schema(),
                        v.id(),
                        &v.group_by_items,
                        &v.agg_funcs,
                    )?;
                    e.open_self(ctx)?;
                    Ok(Box::new(e) as Box<dyn Executor>)
                }
                IndexJoinInner::StreamAgg { plan, env, child } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<PhysicalStreamAgg>()
                        .expect("a StreamAgg inner side");
                    let child_exec = self
                        .build_executor_for_index_join_internal(
                            ctx,
                            *child,
                            lookup_contents,
                            index_ranges,
                            key_off2_idx_off,
                            cwc,
                            st,
                            can_reorder_handles,
                            mem_tracker,
                            interrupt_signal,
                        )
                        .await?;
                    let mut e = build_stream_agg_from_child_exec_with_env(
                        &env,
                        Some(child_exec),
                        v.schema(),
                        v.id(),
                        &v.group_by_items,
                        &v.agg_funcs,
                    )?;
                    e.open_self(ctx)?;
                    Ok(Box::new(e) as Box<dyn Executor>)
                }
                IndexJoinInner::UnionScan {
                    plan,
                    base,
                    expr_ctx,
                    stmt_ctx,
                    loc,
                    sql_mode,
                    connection_id,
                    start_ts,
                    in_dml,
                    enable_vectorized_expression,
                    resolved_cache,
                    sql_digest_prefetch,
                    child,
                } => {
                    let v = plan
                        .as_any()
                        .downcast_ref::<tidb_planner::core::physical_plans::PhysicalUnionScan>()
                        .expect("a UnionScan inner side");
                    self.build_union_scan_for_index_join(
                        ctx,
                        v,
                        base,
                        expr_ctx,
                        stmt_ctx,
                        loc,
                        sql_mode,
                        connection_id,
                        start_ts,
                        in_dml,
                        enable_vectorized_expression,
                        resolved_cache,
                        sql_digest_prefetch,
                        *child,
                        lookup_contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc,
                        st,
                        can_reorder_handles,
                        mem_tracker,
                        interrupt_signal,
                    )
                    .await
                }
            }
        })
    }

    /// Builds an inner `UnionScanExec` for an IndexJoin task (`builder.go:4677`).
    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.buildUnionScanForIndexJoin L1 [M-GOCTX]
    async fn build_union_scan_for_index_join(
        &self,
        ctx: &ExecCtx,
        v: &tidb_planner::core::physical_plans::PhysicalUnionScan,
        base: exec::BaseExecutorV2,
        expr_ctx: ExprContextRef,
        stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>,
        loc: Arc<tidb_base::gostd::time::Location>,
        sql_mode: tidb_base::mysql::SQLMode,
        connection_id: u64,
        start_ts: u64,
        in_dml: bool,
        enable_vectorized_expression: bool,
        resolved_cache: Option<Arc<tidb_infoschema::table::ImmutableKvCache>>,
        sql_digest_prefetch: Option<Arc<crate::decode_sql_digests::LazyFullSnapshotPrefetch>>,
        child: IndexJoinInner,
        lookup_contents: &[IndexJoinLookUpContent<'_>],
        index_ranges: &mut [Range],
        key_off2_idx_off: &[isize],
        cwc: Option<&mut ColWithCmpFuncManager>,
        st: &EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&Arc<Tracker>>,
        interrupt_signal: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Box<dyn Executor>, Error> {
        let reader = self
            .build_executor_for_index_join_internal(
                ctx,
                child,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
                can_reorder_handles,
                mem_tracker,
                interrupt_signal,
            )
            .await?;
        let mut ret = build_union_scan_from_reader_inner(
            reader,
            v,
            base,
            expr_ctx,
            stmt_ctx,
            loc,
            sql_mode,
            connection_id,
            start_ts,
            in_dml,
            enable_vectorized_expression,
            Some(resolved_cache),
            sql_digest_prefetch,
        )?;
        let cached_prefetch = ret
            .as_any()
            .and_then(|a| a.downcast_ref::<crate::union_scan::UnionScanExec>())
            .and_then(|us| us.cached_sql_digest_prefetch());
        if let Some(prefetch) = cached_prefetch {
            prefetch.on_non_empty_chunk(0).await?;
        }
        if let Some(us) = ret
            .as_any_mut()
            .and_then(|a| a.downcast_mut::<crate::union_scan::UnionScanExec>())
        {
            us.base.base.killer.handle_sql_killer_signal()?;
            us.open_self(ctx)?;
        }
        Ok(ret)
    }

    /// The table reader of a task: the prepared reader's copy (Go's `buildNoRangeTableReader`)
    /// reading the task's handles or common handle ranges.
    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.buildTableReaderForIndexJoin L2 (the no-range reader and condition-pruned partitions are prepared pre-open in prepare_index_join_inner, so cor_col_in_filter rewrites dag_pb per task from st; a time-sliced yield between building the ranges or handles and building the reader, N2, N3 §3.1 item 5, N4 §3.4 [M-GOCTX])
    async fn build_table_reader_for_index_join(
        &self,
        ctx: &ExecCtx,
        v: &PhysicalTableReader,
        mut e: TableReaderExecutor,
        use_dynamic_partition_prune: bool,
        part_state: Option<IndexJoinPartState>,
        lookup_contents: &[IndexJoinLookUpContent<'_>],
        index_ranges: &mut [Range],
        key_off2_idx_off: &[isize],
        mut cwc: Option<&mut ColWithCmpFuncManager>,
        st: &EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&Arc<Tracker>>,
        interrupt_signal: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Box<dyn Executor>, Error> {
        if !can_reorder_handles {
            // `canReorderHandles` is set to false only in IndexMergeJoin. IndexMergeJoin will trigger a dead loop problem
            // when enabling paging(tidb/issues/35831). But IndexMergeJoin is not visible to the user and is deprecated
            // for now. Thus, we disable paging here.
            e.paging = false;
        }
        // Go's buildTableReaderForIndexJoin calls buildNoRangeTableReader fresh per task,
        // serializing live CorrelatedColumn.Data into dagPB. Here the template is prepared
        // once pre-open (N2), so rewrite dag_pb from the task's EvalState when
        // cor_col_in_filter is set (mirrors IndexReaderExecutor::open_with_kv_ranges).
        e.rewrite_dag_pb_for_cor_col(st)?;
        let tbl = e
            .table
            .clone()
            .ok_or_else(|| Error::plain("buildTableReaderForIndexJoin: table is None"))?;
        let tb_info = tbl.meta();
        let kv_ctx = crate::table_reader::kv_ctx_from_dctx_with_span(&e.ctx.dctx, ctx);
        if tb_info.get_partition_info().is_none() || !use_dynamic_partition_prune {
            if v.is_common_handle {
                let kv_ranges = build_kv_ranges_for_index_join(
                    Some(&e.ctx.dctx),
                    &e.ctx.rctx,
                    get_physical_table_id(tbl.as_ref()),
                    -1,
                    lookup_contents,
                    index_ranges,
                    key_off2_idx_off,
                    cwc,
                    st,
                    mem_tracker,
                    Some(interrupt_signal),
                )?;
                yield_between_phases().await;
                return self
                    .build_table_reader_from_kv_ranges(&kv_ctx, e, kv_ranges)
                    .await;
            }
            let (handles, _) = dedup_handles(lookup_contents);
            yield_between_phases().await;
            return self
                .build_table_reader_from_handles(&kv_ctx, e, handles, can_reorder_handles)
                .await
                .map(|e| Box::new(e) as Box<dyn Executor>);
        }

        let part_state = part_state.ok_or_else(|| {
            Error::plain("buildTableReaderForIndexJoin: missing prepared partition state")
        })?;
        let pt = part_state.partitioned_table()?;
        let used_partition_list = &part_state.pruned_partitions;
        let used_partitions: HashSet<i64> = used_partition_list
            .iter()
            .map(|p| p.get_physical_id())
            .collect();
        let key_col_offsets = if !lookup_contents.is_empty() {
            get_partition_key_col_offsets(&lookup_contents[0].key_col_ids, pt)?
        } else {
            Vec::new()
        };

        if v.is_common_handle {
            let mut kv_ranges: Vec<KeyRange> = if !key_col_offsets.is_empty() {
                let mut locate_key = vec![Datum::default(); pt.cols().len()];
                // Group lookup_contents by pid so KV ranges for the same partition can be merged.
                let mut lookup_contents_by_pid: BTreeMap<i64, Vec<&IndexJoinLookUpContent<'_>>> =
                    BTreeMap::new();
                let eval_ctx = e.ctx.ectx.get_eval_ctx();
                for content in lookup_contents {
                    for (i, data) in content.keys.iter().enumerate() {
                        locate_key[key_col_offsets[i]] = data.clone();
                    }
                    let p = match pt.get_partition_by_row(eval_ctx.as_ref(), &locate_key) {
                        Ok(p) => p,
                        Err(err) if ErrNoPartitionForGivenValue.equal(&err) => continue,
                        Err(err) => return Err(err),
                    };
                    let pid = p.get_physical_id();
                    if !used_partitions.contains(&pid) {
                        continue;
                    }
                    lookup_contents_by_pid.entry(pid).or_default().push(content);
                }
                let mut out = Vec::with_capacity(lookup_contents.len());
                for (pid, contents) in lookup_contents_by_pid {
                    let tmp = build_kv_ranges_for_index_join(
                        Some(&e.ctx.dctx),
                        &e.ctx.rctx,
                        pid,
                        -1,
                        &contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc.as_deref_mut(),
                        st,
                        None,
                        Some(interrupt_signal),
                    )?;
                    out.extend(tmp);
                }
                out
            } else {
                let mut out = Vec::with_capacity(used_partitions.len() * lookup_contents.len());
                for p in used_partition_list {
                    let tmp = build_kv_ranges_for_index_join(
                        Some(&e.ctx.dctx),
                        &e.ctx.rctx,
                        p.get_physical_id(),
                        -1,
                        lookup_contents,
                        index_ranges,
                        key_off2_idx_off,
                        cwc.as_deref_mut(),
                        st,
                        mem_tracker,
                        Some(interrupt_signal),
                    )?;
                    out.extend(tmp);
                }
                out
            };
            // The key ranges should be ordered.
            kv_ranges.sort_by(|a, b| a.start_key.0.cmp(&b.start_key.0));
            yield_between_phases().await;
            return self
                .build_table_reader_from_kv_ranges(&kv_ctx, e, kv_ranges)
                .await;
        }

        let (handles, valid_contents) = dedup_handles(lookup_contents);
        let mut kv_ranges: Vec<KeyRange> = if !key_col_offsets.is_empty() {
            let mut locate_key = vec![Datum::default(); pt.cols().len()];
            let mut out = Vec::with_capacity(valid_contents.len());
            let eval_ctx = e.ctx.ectx.get_eval_ctx();
            for content in valid_contents {
                for (i, data) in content.keys.iter().enumerate() {
                    locate_key[key_col_offsets[i]] = data.clone();
                }
                let p = match pt.get_partition_by_row(eval_ctx.as_ref(), &locate_key) {
                    Ok(p) => p,
                    Err(err) if ErrNoPartitionForGivenValue.equal(&err) => continue,
                    Err(err) => return Err(err),
                };
                let pid = p.get_physical_id();
                if !used_partitions.contains(&pid) {
                    continue;
                }
                let handle = Handle::Int(IntHandle(content.keys[0].get_int64()));
                let (ranges, _) = table_handles_to_kv_ranges(pid, &[handle]);
                out.extend(ranges);
            }
            out
        } else {
            let mut out = Vec::with_capacity(used_partition_list.len() * handles.len());
            for p in used_partition_list {
                let (ranges, _) = table_handles_to_kv_ranges(p.get_physical_id(), &handles);
                out.extend(ranges);
            }
            out
        };

        // The key ranges should be ordered.
        kv_ranges.sort_by(|a, b| a.start_key.0.cmp(&b.start_key.0));
        yield_between_phases().await;
        self.build_table_reader_from_kv_ranges(&kv_ctx, e, kv_ranges)
            .await
    }

    /// buildTableReaderFromKvRanges: the table reader over `ranges`.
    // go: dataReaderBuilder.buildTableReaderFromKvRanges L1 [M-GOCTX]
    pub async fn build_table_reader_from_kv_ranges(
        &self,
        kv_ctx: &tidb_kv::Context,
        e: TableReaderExecutor,
        ranges: Vec<KeyRange>,
    ) -> Result<Box<dyn Executor>, Error> {
        let mut b = RequestBuilder::default();
        b.set_key_ranges(ranges);
        self.build_table_reader_base(kv_ctx, e, b)
            .await
            .map(|e| Box::new(e) as Box<dyn Executor>)
    }

    /// The index reader of a task: the prepared reader's copy opened over the task's kv
    /// ranges.
    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.buildIndexReaderForIndexJoin L2 (the no-range reader, condition-pruned partitions, and global-index partition_id_map are prepared pre-open; a time-sliced yield between building the ranges and opening the reader, N2, N3 §3.1 item 5 [M-GOCTX])
    async fn build_index_reader_for_index_join(
        &self,
        ctx: &ExecCtx,
        v: &PhysicalIndexReader,
        mut e: IndexReaderExecutor,
        use_dynamic_partition_prune: bool,
        part_state: Option<IndexJoinPartState>,
        lookup_contents: &[IndexJoinLookUpContent<'_>],
        index_ranges: &mut [Range],
        key_off2_idx_off: &[isize],
        cwc: Option<&mut ColWithCmpFuncManager>,
        st: &EvalState,
        memory_tracker: Option<&Arc<Tracker>>,
        interrupt_signal: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Box<dyn Executor>, Error> {
        let partitioned = e
            .table
            .as_ref()
            .is_some_and(|t| t.meta().get_partition_info().is_some());
        if !partitioned || !use_dynamic_partition_prune {
            let kv_ranges = build_kv_ranges_for_index_join(
                Some(&e.ctx.dctx),
                &e.ctx.rctx,
                e.physical_table_id,
                e.index.id,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
                memory_tracker,
                Some(interrupt_signal),
            )?;
            let kv_ctx = crate::table_reader::kv_ctx_from_dctx_with_span(&e.ctx.dctx, ctx);
            yield_between_phases().await;
            e.open_with_kv_ranges(&kv_ctx, st, kv_ranges).await?;
            return Ok(Box::new(e));
        }

        if v.index_plans
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            .is_some_and(|is| is.index.global)
        {
            e.ranges = build_ranges_for_index_join(
                &e.ctx.rctx,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
            )?;
            yield_between_phases().await;
            e.open_impl(ctx).await?;
            return Ok(Box::new(e));
        }
        let part_state = part_state.ok_or_else(|| {
            Error::plain("buildIndexReaderForIndexJoin: missing prepared partition state")
        })?;
        let InnerPartitionPruneResult {
            used_partitions: used_partition,
            can_prune,
            content_pos,
        } = prune_partition_for_inner_executor(e.ctx.ectx.as_ref(), &part_state, lookup_contents)?;
        if !used_partition.is_empty() {
            if can_prune {
                let range_map = build_index_range_for_each_partition(
                    &e.ctx.rctx,
                    &used_partition,
                    &content_pos,
                    lookup_contents,
                    index_ranges,
                    key_off2_idx_off,
                    cwc,
                    st,
                )?;
                e.partitions = used_partition;
                e.ranges = index_ranges.to_vec();
                e.part_range_map = range_map;
            } else {
                e.partitions = used_partition;
                e.ranges = build_ranges_for_index_join(
                    &e.ctx.rctx,
                    lookup_contents,
                    index_ranges,
                    key_off2_idx_off,
                    cwc,
                    st,
                )?;
            }
            yield_between_phases().await;
            e.open_impl(ctx).await?;
            return Ok(Box::new(e));
        }
        let mut ret = TableDualExec {
            base: e.base.clone_without_children(),
            num_dual_rows: 0,
            num_returned: 0,
        };
        ret.open(ctx).await?;
        Ok(Box::new(ret))
    }

    /// The index lookup reader of a task: the prepared reader's copy opened over the task's
    /// kv ranges.
    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.buildIndexLookUpReaderForIndexJoin L2 (the no-range reader, condition-pruned partitions, and global-index partition_id_map are prepared pre-open; a time-sliced yield between building the ranges and opening the reader, N2, N3 §3.1 item 5 [M-GOCTX])
    async fn build_index_look_up_reader_for_index_join(
        &self,
        ctx: &ExecCtx,
        v: &PhysicalIndexLookUpReader,
        mut e: IndexLookUpExecutor,
        use_dynamic_partition_prune: bool,
        part_state: Option<IndexJoinPartState>,
        lookup_contents: &[IndexJoinLookUpContent<'_>],
        index_ranges: &mut [Range],
        key_off2_idx_off: &[isize],
        cwc: Option<&mut ColWithCmpFuncManager>,
        st: &EvalState,
        mem_tracker: Option<&Arc<Tracker>>,
        interrupt_signal: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Box<dyn Executor>, Error> {
        self.builder
            .ti
            .use_table_look_up
            .store(true, Ordering::SeqCst);

        let tbl = e
            .table
            .clone()
            .ok_or_else(|| Error::plain("buildIndexLookUpReaderForIndexJoin: table is None"))?;
        let tb_info = tbl.meta();
        if tb_info.get_partition_info().is_none() || !use_dynamic_partition_prune {
            let physical_table_id = get_physical_table_id(tbl.as_ref());
            let kv_range = build_kv_ranges_for_index_join(
                Some(&e.ctx.table_ctx.dctx),
                &e.ctx.table_ctx.rctx,
                physical_table_id,
                e.index.id,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
                mem_tracker,
                Some(interrupt_signal),
            )?;
            e.grouped_kv_ranges = vec![crate::distsql::KvRangesWithPhysicalTblID {
                physical_table_id,
                key_ranges: kv_range,
            }];
            yield_between_phases().await;
            if !e.dummy {
                e.open_internal(ctx)?;
            }
            return Ok(Box::new(e));
        }

        if v.index_plans
            .first()
            .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            .is_some_and(|is| is.index.global)
        {
            e.ranges = build_ranges_for_index_join(
                &e.ctx.table_ctx.rctx,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
            )?;
            yield_between_phases().await;
            e.open(ctx).await?;
            return Ok(Box::new(e));
        }

        let part_state = part_state.ok_or_else(|| {
            Error::plain("buildIndexLookUpReaderForIndexJoin: missing prepared partition state")
        })?;
        let InnerPartitionPruneResult {
            used_partitions: used_partition,
            can_prune,
            content_pos,
        } = prune_partition_for_inner_executor(
            e.ctx.table_ctx.ectx.as_ref(),
            &part_state,
            lookup_contents,
        )?;
        if !used_partition.is_empty() {
            if can_prune {
                let range_map = build_index_range_for_each_partition(
                    &e.ctx.table_ctx.rctx,
                    &used_partition,
                    &content_pos,
                    lookup_contents,
                    index_ranges,
                    key_off2_idx_off,
                    cwc,
                    st,
                )?;
                e.pruned_partitions = used_partition;
                e.ranges = index_ranges.to_vec();
                e.partition_range_map = range_map;
            } else {
                e.pruned_partitions = used_partition;
                e.ranges = build_ranges_for_index_join(
                    &e.ctx.table_ctx.rctx,
                    lookup_contents,
                    index_ranges,
                    key_off2_idx_off,
                    cwc,
                    st,
                )?;
            }
            e.partition_table_mode = true;
            yield_between_phases().await;
            e.open(ctx).await?;
            return Ok(Box::new(e));
        }
        let mut ret = TableDualExec {
            base: e.base.clone_without_children(),
            num_dual_rows: 0,
            num_returned: 0,
        };
        ret.open(ctx).await?;
        Ok(Box::new(ret))
    }

    /// The projection over a task's inner executor. Go's deferred recover (for a failpoint's
    /// panic) is not ported; on an error the child is closed as in Go.
    #[allow(clippy::too_many_arguments)]
    // go: dataReaderBuilder.buildProjectionForIndexJoin L2 (the session values from the prepared inner side; the deferred recover serves a failpoint and is not ported [M-DEFER])
    async fn build_projection_for_index_join(
        &self,
        ctx: &ExecCtx,
        v: IndexJoinInner,
        lookup_contents: &[IndexJoinLookUpContent<'_>],
        index_ranges: &mut [Range],
        key_off2_idx_off: &[isize],
        cwc: Option<&mut ColWithCmpFuncManager>,
        st: &EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&Arc<Tracker>>,
        interrupt_signal: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Box<dyn Executor>, Error> {
        let IndexJoinInner::Projection {
            plan,
            ctx: proj_ctx,
            base,
            stats_coll,
            num_workers,
            max_chunk_size,
            child,
        } = v
        else {
            return Err(tidb_base::errors::new(
                "Wrong plan type for dataReaderBuilder",
            ));
        };
        let v = plan
            .as_any()
            .downcast_ref::<PhysicalProjection>()
            .expect("a Projection inner side");
        let child_exec = self
            .build_executor_for_index_join_internal(
                ctx,
                *child,
                lookup_contents,
                index_ranges,
                key_off2_idx_off,
                cwc,
                st,
                can_reorder_handles,
                mem_tracker,
                interrupt_signal,
            )
            .await?;

        let mut e = ProjectionExec::new(
            proj_ctx,
            base.build_new_base_executor_v2(
                stats_coll.as_ref(),
                Some(v.schema().clone()),
                v.id() as isize,
                vec![child_exec],
            ),
            num_workers,
            new_evaluator_suite(&v.exprs, v.avoid_column_evaluator),
            v.calculate_no_delay,
        );

        // If the calculation row count for this Projection operator is smaller
        // than a Chunk size, we turn back to the un-parallel Projection
        // implementation to reduce the goroutine overhead.
        if (v.stats_count() as i64) < max_chunk_size {
            e.num_workers = 0;
        }
        if let Err(err) = e.open_inner(ctx) {
            for mut child in e.base.meta.take_all_children() {
                terror::log(exec::close(child.as_mut()).await.err().as_ref());
            }
            return Err(err);
        }
        Ok(Box::new(e))
    }
}

impl IndexJoinExecutorBuilder for DataReaderBuilder {
    // glue: Go interface method IndexJoinExecutorBuilder.BuildExecutorForIndexJoin (dataReaderBuilder's)
    fn build_executor_for_index_join<'a>(
        &'a self,
        ctx: &'a ExecCtx,
        lookup_contents: &'a [IndexJoinLookUpContent<'a>],
        index_ranges: &'a mut [Range],
        key_off2_idx_off: &'a [isize],
        cwc: Option<&'a mut ColWithCmpFuncManager>,
        st: &'a EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&'a Arc<Tracker>>,
        interrupt_signal: &'a Arc<std::sync::atomic::AtomicBool>,
    ) -> futures::future::BoxFuture<'a, Result<Box<dyn Executor>, Error>> {
        Box::pin(DataReaderBuilder::build_executor_for_index_join(
            self,
            ctx,
            lookup_contents,
            index_ranges,
            key_off2_idx_off,
            cwc,
            st,
            can_reorder_handles,
            mem_tracker,
            interrupt_signal,
        ))
    }
}

/// dedupHandles: the int handles of the lookup contents whose keys all equal the first one,
/// and those contents.
// go: dedupHandles L1
pub fn dedup_handles<'c, 'a>(
    lookup_contents: &'c [IndexJoinLookUpContent<'a>],
) -> (Vec<Handle>, Vec<&'c IndexJoinLookUpContent<'a>>) {
    let mut handles = Vec::with_capacity(lookup_contents.len());
    let mut valid_lookup_contents = Vec::with_capacity(lookup_contents.len());
    for content in lookup_contents {
        let mut is_valid_handle = true;
        let handle = tidb_kv::key::IntHandle(content.keys[0].get_int64());
        for key in &content.keys {
            if handle.0 != key.get_int64() {
                is_valid_handle = false;
                break;
            }
        }
        if is_valid_handle {
            handles.push(Handle::Int(handle));
            valid_lookup_contents.push(content);
        }
    }
    (handles, valid_lookup_contents)
}

/// buildRangesForIndexJoin builds kv ranges for index join when the inner plan is index scan plan.
// go: buildRangesForIndexJoin L2 (the compare filters' evaluation state is passed in [N4])
pub fn build_ranges_for_index_join<'a, C: Borrow<IndexJoinLookUpContent<'a>>>(
    rctx: &RangerContext,
    lookup_contents: &[C],
    ranges: &mut [Range],
    key_off2_idx_off: &[isize],
    mut cwc: Option<&mut ColWithCmpFuncManager>,
    st: &EvalState,
) -> Result<Vec<Range>, Error> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let mut ret_ranges = Vec::with_capacity(ranges.len() * lookup_contents.len());
    let last_pos = ranges[0].low_val.len() - 1;
    let mut tmp_datum_ranges = Vec::with_capacity(lookup_contents.len());
    for content in lookup_contents {
        let content = content.borrow();
        for ran in ranges.iter_mut() {
            for (key_off, &idx_off) in key_off2_idx_off.iter().enumerate() {
                ran.low_val[idx_off as usize] = content.keys[key_off].clone();
                ran.high_val[idx_off as usize] = content.keys[key_off].clone();
            }
        }
        let Some(cwc) = cwc.as_deref_mut() else {
            // A deep copy is need here because the old []*range.Range is overwritten
            for ran in ranges.iter() {
                ret_ranges.push(ran.clone());
            }
            continue;
        };
        let next_col_ranges = cwc.build_ranges_by_row(rctx, st, content.row)?;
        for next_col_ran in &next_col_ranges {
            for ran in ranges.iter_mut() {
                ran.low_val[last_pos] = next_col_ran.low_val[0].clone();
                ran.high_val[last_pos] = next_col_ran.high_val[0].clone();
                ran.low_exclude = next_col_ran.low_exclude;
                ran.high_exclude = next_col_ran.high_exclude;
                ran.collators = next_col_ran.collators.clone();
                tmp_datum_ranges.push(ran.clone());
            }
        }
    }

    if cwc.is_none() {
        return Ok(ret_ranges);
    }

    union_ranges(rctx, tmp_datum_ranges, true)
}

/// buildKvRangesForIndexJoin builds kv ranges for index join when the inner plan is index scan plan.
#[allow(clippy::too_many_arguments)]
// go: buildKvRangesForIndexJoin L2 (the compare filters' evaluation state is passed in; failpoint testIssue49033 not ported [N4, M-MEM])
pub fn build_kv_ranges_for_index_join<'a, C: Borrow<IndexJoinLookUpContent<'a>>>(
    dctx: Option<&DistSQLContext>,
    pctx: &RangerContext,
    table_id: i64,
    index_id: i64,
    lookup_contents: &[C],
    ranges: &mut [Range],
    key_off2_idx_off: &[isize],
    mut cwc: Option<&mut ColWithCmpFuncManager>,
    st: &EvalState,
    mem_tracker: Option<&Arc<Tracker>>,
    interrupt_signal: Option<&Arc<std::sync::atomic::AtomicBool>>,
) -> Result<Vec<KeyRange>, Error> {
    let mut kv_ranges: Vec<KeyRange> = Vec::with_capacity(ranges.len() * lookup_contents.len());
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let interrupt_signal = interrupt_signal.map(|s| &**s);
    let last_pos = ranges[0].low_val.len() - 1;
    let mut tmp_datum_ranges = Vec::with_capacity(lookup_contents.len());
    for content in lookup_contents {
        let content = content.borrow();
        for ran in ranges.iter_mut() {
            for (key_off, &idx_off) in key_off2_idx_off.iter().enumerate() {
                ran.low_val[idx_off as usize] = content.keys[key_off].clone();
                ran.high_val[idx_off as usize] = content.keys[key_off].clone();
            }
        }
        let Some(cwc) = cwc.as_deref_mut() else {
            // Index id is -1 means it's a common handle.
            let tmp_kv_ranges = if index_id == -1 {
                common_handle_ranges_to_kv_ranges(dctx, &[table_id], ranges)?
            } else {
                index_ranges_to_kv_ranges_with_interrupt_signal(
                    dctx,
                    table_id,
                    index_id,
                    ranges,
                    mem_tracker,
                    interrupt_signal,
                )?
            };
            kv_ranges = tmp_kv_ranges.append_self_to(kv_ranges);
            continue;
        };
        let next_col_ranges = cwc.build_ranges_by_row(pctx, st, content.row)?;
        for next_col_ran in &next_col_ranges {
            for ran in ranges.iter_mut() {
                ran.low_val[last_pos] = next_col_ran.low_val[0].clone();
                ran.high_val[last_pos] = next_col_ran.high_val[0].clone();
                ran.low_exclude = next_col_ran.low_exclude;
                ran.high_exclude = next_col_ran.high_exclude;
                ran.collators = next_col_ran.collators.clone();
                tmp_datum_ranges.push(ran.clone());
            }
        }
    }
    if let Some(mem_tracker) = mem_tracker {
        if let Some(first) = kv_ranges.first() {
            mem_tracker.consume((2 * first.start_key.0.capacity() * kv_ranges.len()) as i64)?;
        }
        if let Some(first) = tmp_datum_ranges.first() {
            mem_tracker.consume(
                2 * tidb_types::datum::estimated_mem_usage(
                    &first.low_val,
                    tmp_datum_ranges.len() as isize,
                ),
            )?;
        }
    }
    if cwc.is_none() {
        kv_ranges.sort_by(|i, j| i.start_key.0.cmp(&j.start_key.0));
        return Ok(kv_ranges);
    }

    let tmp_datum_ranges = union_ranges(pctx, tmp_datum_ranges, true)?;
    // Index id is -1 means it's a common handle.
    if index_id == -1 {
        let tmp_key_ranges =
            common_handle_ranges_to_kv_ranges(dctx, &[table_id], &tmp_datum_ranges)?;
        return Ok(tmp_key_ranges.first_partition_range().to_vec());
    }
    let tmp_key_ranges = index_ranges_to_kv_ranges_with_interrupt_signal(
        dctx,
        table_id,
        index_id,
        &tmp_datum_ranges,
        mem_tracker,
        interrupt_signal,
    )?;
    Ok(tmp_key_ranges.first_partition_range().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::tests::{MockSession, test_plan};

    #[tokio::test]
    async fn dispatch_reports_the_executor_block() {
        let mut s = MockSession::new(u64::MAX);
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        assert!(b.build(&mut s, None).await.is_none());
        assert!(b.err.is_none());
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        assert!(
            b.build(&mut s, Some(&test_plan(PhysicalKind::TableReader)))
                .await
                .is_none()
        );
        assert_eq!(
            b.err.unwrap().to_string(),
            "a TableReader plan that is not a *core.PhysicalTableReader"
        );
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        assert!(
            b.build(&mut s, Some(&test_plan(PhysicalKind::IndexReader)))
                .await
                .is_none()
        );
        assert_eq!(
            b.err.unwrap().to_string(),
            "an IndexReader plan that is not a *core.PhysicalIndexReader"
        );
        for (kind, expected) in [
            (
                PhysicalKind::TableScan,
                "[executor:8114]Unknown Plan *core.PhysicalTableScan",
            ),
            (
                PhysicalKind::IndexScan,
                "[executor:8114]Unknown Plan *core.PhysicalIndexScan",
            ),
            (
                PhysicalKind::LocalIndexLookUp,
                "[executor:8114]Unknown Plan *core.PhysicalLocalIndexLookUp",
            ),
        ] {
            let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
            assert!(b.build(&mut s, Some(&test_plan(kind))).await.is_none());
            assert_eq!(b.err.unwrap().to_string(), expected, "{kind:?}");
        }
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        assert!(
            b.build(&mut s, Some(&test_plan(PhysicalKind::IndexLookUpReader)))
                .await
                .is_none()
        );
        assert_eq!(
            b.err.unwrap().to_string(),
            "an IndexLookUpReader plan that is not a *core.PhysicalIndexLookUpReader"
        );
    }

    /// `buildSort` / `buildTopN` build the executor over the child's executor; both run (the
    /// sort on its parallel path, sort.go:170, with the session's worker count).
    #[tokio::test]
    async fn builds_sort_and_top_n() {
        use tidb_planner::physicalop::BasePhysicalPlan;

        let mut s = MockSession::new(u64::MAX);
        let (child, _) = crate::testutil::mock_plan(5);
        let key = Expr::Column((*child.schema().columns[0]).clone()).into_ref();
        let by_items = vec![ByItems {
            expr: key,
            desc: true,
        }];
        let base = || {
            let mut base = BasePhysicalPlan::default();
            base.children = vec![Arc::clone(&child)];
            base
        };
        let ctx = crate::exec::ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));

        let top_n: Plan = Arc::new(PhysicalTopN {
            base: base(),
            by_items: by_items.clone(),
            offset: 1,
            count: 2,
            ..PhysicalTopN::default()
        });
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        let mut e = b.build(&mut s, Some(&top_n)).await.expect("built");
        assert!(b.err.is_none());
        e.open(&ctx).await.unwrap();
        let mut chk = crate::internal::exec::executor::new_first_chunk(e.as_ref());
        e.next(&ctx, &mut chk).await.unwrap();
        let got: Vec<i64> = (0..chk.num_rows())
            .map(|i| chk.get_row(i).get_int64(0))
            .collect();
        assert_eq!(got, vec![3, 2]);
        e.close().await.unwrap();

        let sort: Plan = Arc::new(PhysicalSort {
            base: base(),
            by_items,
            is_partial_sort: false,
        });
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        let mut e = b.build(&mut s, Some(&sort)).await.expect("built");
        e.open(&ctx).await.unwrap();
        let mut got = Vec::new();
        loop {
            e.next(&ctx, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            got.extend((0..chk.num_rows()).map(|i| chk.get_row(i).get_int64(0)));
        }
        assert_eq!(got, vec![4, 3, 2, 1, 0]);
        e.close().await.unwrap();

        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        assert!(
            b.build(&mut s, Some(&test_plan(PhysicalKind::TopN)))
                .await
                .is_none()
        );
        assert_eq!(
            b.err.unwrap().to_string(),
            "a TopN plan that is not a *core.PhysicalTopN"
        );
    }

    /// `ExecutorBuilder::get_snapshot` forwards `kvopt::ReplicaRead` and `kvopt::MatchStoreLabels`
    /// to the snapshot for relaxed-loaded global `tidb_replica_read`, `SET`, and
    /// `/*+ READ_CONSISTENT_REPLICA() */` hints.
    #[tokio::test]
    async fn get_snapshot_forwards_replica_read_from_relaxed_global_and_hint() {
        use parking_lot::Mutex;
        use tidb_kv::context::Context;
        use tidb_kv::key::Key;
        use tidb_kv::kv::{
            BatchGetOption, BatchGetter, GetOption, Getter, Iterator as KvIterator, KvFuture,
            Retriever, Snapshot, ValueEntry,
        };
        use tidb_kv::option::{ReplicaReadClosest, ReplicaReadFollower};

        struct RecordingSnap {
            replica_read: Mutex<Option<ReplicaReadType>>,
            match_labels: Mutex<Vec<metapb::StoreLabel>>,
        }
        impl Getter for RecordingSnap {
            fn get<'a>(
                &'a self,
                _: &'a Context,
                _: &'a Key,
                _: &'a [GetOption],
            ) -> KvFuture<'a, ValueEntry> {
                Box::pin(async { Err(Error::plain("unused")) })
            }
        }
        impl Retriever for RecordingSnap {
            fn iter<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                Box::pin(async { Err(Error::plain("unused")) })
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                Box::pin(async { Err(Error::plain("unused")) })
            }
        }
        impl BatchGetter for RecordingSnap {
            fn batch_get<'a>(
                &'a self,
                _: &'a Context,
                _: &'a [Key],
                _: &'a [BatchGetOption],
            ) -> KvFuture<'a, std::collections::HashMap<Vec<u8>, ValueEntry>> {
                Box::pin(async { Err(Error::plain("unused")) })
            }
        }
        impl Snapshot for RecordingSnap {
            fn set_option(&self, opt: isize, val: Box<dyn std::any::Any + Send + Sync>) {
                if opt == kvopt::ReplicaRead
                    && let Some(&rr) = val.downcast_ref::<ReplicaReadType>()
                {
                    *self.replica_read.lock() = Some(rr);
                } else if opt == kvopt::MatchStoreLabels
                    && let Some(labels) = val.downcast_ref::<Vec<metapb::StoreLabel>>()
                {
                    *self.match_labels.lock() = labels.clone();
                }
            }
        }

        // Case 1: relaxed-loaded mixed-cluster global value ('follower').
        let snap1 = Arc::new(RecordingSnap {
            replica_read: Mutex::new(None),
            match_labels: Mutex::new(Vec::new()),
        });
        let mut s = MockSession::new(100);
        s.vars.stmt_ctx_mut().is_read_only = true;
        s.vars
            .set_system_var_with_relaxed_validation("tidb_replica_read", "follower")
            .unwrap();
        s.snapshot = Some(Arc::clone(&snap1) as Arc<dyn Snapshot>);
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        b.get_snapshot(&mut s).await.unwrap();
        assert_eq!(*snap1.replica_read.lock(), Some(ReplicaReadFollower));
        assert!(snap1.match_labels.lock().is_empty());

        // Case 2: session stays 'leader', statement carries READ_CONSISTENT_REPLICA hint + zone scope.
        let snap2 = Arc::new(RecordingSnap {
            replica_read: Mutex::new(None),
            match_labels: Mutex::new(Vec::new()),
        });
        let mut s = MockSession::new(100);
        s.vars.stmt_ctx_mut().is_read_only = true;
        s.vars.stmt_ctx_mut().stmt_hints.has_replica_read_hint = true;
        s.vars.stmt_ctx_mut().stmt_hints.replica_read = ReplicaReadClosest.0;
        s.snapshot = Some(Arc::clone(&snap2) as Arc<dyn Snapshot>);
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        b.read_replica_scope = "z2".to_owned();
        b.get_snapshot(&mut s).await.unwrap();
        assert_eq!(*snap2.replica_read.lock(), Some(ReplicaReadClosest));
        assert_eq!(
            *snap2.match_labels.lock(),
            vec![metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "z2".to_owned(),
            }]
        );
    }

    /// The index join plans dispatch to their builders (Go's type switch): a plan of the
    /// kind that is not of the physical type is an error, the index merge join is a stub.
    #[tokio::test]
    async fn index_join_plans_dispatch_to_their_builders() {
        let mut s = MockSession::new(u64::MAX);
        for (kind, msg) in [
            (
                PhysicalKind::IndexJoin,
                "an IndexJoin plan that is not a *core.PhysicalIndexJoin",
            ),
            (
                PhysicalKind::IndexHashJoin,
                "an IndexHashJoin plan that is not a *core.PhysicalIndexHashJoin",
            ),
            (
                PhysicalKind::IndexMergeJoin,
                "an IndexMergeJoin plan that is not a *core.PhysicalIndexMergeJoin",
            ),
        ] {
            let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
            assert!(b.build(&mut s, Some(&test_plan(kind))).await.is_none());
            assert_eq!(b.err.unwrap().to_string(), msg);
        }
    }

    // ------------------------------------------------------------------ index join ranges

    /// generateIndexRange of `executor_pkg_test.go`: a point range over `vals`.
    fn generate_index_range(vals: &[i64]) -> Range {
        let low = generate_datum_slice(vals);
        Range {
            high_val: low.clone(),
            low_val: low,
            collators: tidb_types::collate::get_binary_collator_slice(vals.len()),
            low_exclude: false,
            high_exclude: false,
        }
    }

    /// generateDatumSlice of `executor_pkg_test.go`.
    fn generate_datum_slice(vals: &[i64]) -> Vec<tidb_types::datum::Datum> {
        vals.iter()
            .map(|&v| tidb_types::datum::new_int_datum(v))
            .collect()
    }

    fn lookup_content(keys: &[i64]) -> IndexJoinLookUpContent<'static> {
        IndexJoinLookUpContent {
            keys: generate_datum_slice(keys),
            row: tidb_chunk::row::Row::default(),
            key_cols: Arc::from(Vec::<usize>::new()),
            key_col_ids: Arc::from(Vec::<i64>::new()),
        }
    }

    fn index_ranges() -> Vec<Range> {
        vec![
            generate_index_range(&[1, 1, 1, 1, 1]),
            generate_index_range(&[1, 1, 2, 1, 1]),
            generate_index_range(&[1, 1, 2, 1, 2]),
            generate_index_range(&[1, 1, 3, 1, 1]),
            generate_index_range(&[2, 1, 1, 1, 1]),
            generate_index_range(&[2, 1, 2, 1, 1]),
        ]
    }

    /// The kv ranges are in order and do not overlap.
    fn assert_kv_ranges_in_order(kv_ranges: &[KeyRange]) {
        for (i, r) in kv_ranges.iter().enumerate() {
            assert!(r.start_key.0 < r.end_key.0);
            if i > 0 {
                assert!(r.start_key.0 >= kv_ranges[i - 1].end_key.0);
            }
        }
    }

    /// Port of `TestBuildKvRangesForIndexJoinWithoutCwc` (`pkg/executor/executor_pkg_test.go`).
    #[test]
    fn build_kv_ranges_for_index_join_without_cwc() {
        let s = MockSession::new(1);
        let rctx = s.get_ranger_ctx();
        let contents: Vec<_> = [[1, 1], [1, 2], [2, 1], [2, 2], [2, 3]]
            .iter()
            .map(|k| lookup_content(k))
            .collect();
        let mut ranges = index_ranges();
        let kv_ranges = build_kv_ranges_for_index_join(
            None,
            &rctx,
            0,
            0,
            &contents,
            &mut ranges,
            &[1, 3],
            None,
            &EvalState::new(),
            None,
            None,
        )
        .unwrap();
        assert_eq!(kv_ranges.len(), 30);
        assert_kv_ranges_in_order(&kv_ranges);
    }

    /// Port of `TestBuildKvRangesForIndexJoinWithoutCwcAndWithMemoryTracker`: twice the
    /// lookup rows consume twice the memory. Go's figure for 10 rows (25560 bytes) is not
    /// checked: the kv range building accounts the capacities of the keys Rust allocates
    /// (`indexRangesToKVWithoutSplit` L2, A1), not Go's (spec D12.7 §5).
    #[test]
    fn build_kv_ranges_for_index_join_with_memory_tracker() {
        let s = MockSession::new(1);
        let rctx = s.get_ranger_ctx();
        let consumed = |n: i64| {
            let contents: Vec<_> = (0..n).map(|i| lookup_content(&[1, i])).collect();
            let mut ranges = index_ranges();
            let mem_tracker =
                tidb_memory::tracker::new_tracker(tidb_memory::tracker::LabelForIndexWorker, -1);
            let kv_ranges = build_kv_ranges_for_index_join(
                None,
                &rctx,
                0,
                0,
                &contents,
                &mut ranges,
                &[1, 3],
                None,
                &EvalState::new(),
                Some(&mem_tracker),
                None,
            )
            .unwrap();
            assert_kv_ranges_in_order(&kv_ranges);
            mem_tracker.bytes_consumed()
        };
        let bytes_consumed1 = consumed(10);
        let bytes_consumed2 = consumed(20);
        assert_eq!(2 * bytes_consumed1, bytes_consumed2);
        assert!(bytes_consumed1 > 0);
    }

    /// Without the next column's filters the ranges are the index ranges with the lookup
    /// keys written at `keyOff2IdxOff`, one copy per lookup row.
    #[test]
    fn build_ranges_for_index_join_without_cwc() {
        let s = MockSession::new(1);
        let rctx = s.get_ranger_ctx();
        let contents = vec![lookup_content(&[7, 8]), lookup_content(&[9, 10])];
        let mut ranges = vec![
            generate_index_range(&[1, 2, 3]),
            generate_index_range(&[4, 5, 6]),
        ];
        let out = build_ranges_for_index_join(
            &rctx,
            &contents,
            &mut ranges,
            &[0, 2],
            None,
            &EvalState::new(),
        )
        .unwrap();
        let vals: Vec<Vec<i64>> = out
            .iter()
            .map(|r| r.low_val.iter().map(|d| d.get_int64()).collect())
            .collect();
        assert_eq!(
            vals,
            vec![vec![7, 2, 8], vec![7, 5, 8], vec![9, 2, 10], vec![9, 5, 10]]
        );
        for r in &out {
            let low: Vec<i64> = r.low_val.iter().map(|d| d.get_int64()).collect();
            let high: Vec<i64> = r.high_val.iter().map(|d| d.get_int64()).collect();
            assert_eq!(low, high);
        }
    }

    /// dedupHandles keeps the lookup rows whose keys are all the same integer (the handle).
    #[test]
    fn dedup_handles_keeps_rows_with_one_handle() {
        let contents = vec![
            lookup_content(&[1, 1]),
            lookup_content(&[2, 3]),
            lookup_content(&[4, 4]),
        ];
        let (handles, valid) = dedup_handles(&contents);
        assert_eq!(handles.len(), 2);
        assert_eq!(handles[0].int_value(), 1);
        assert_eq!(handles[1].int_value(), 4);
        assert_eq!(valid.len(), 2);
        assert_eq!(valid[1].keys[0].get_int64(), 4);
    }

    #[test]
    fn index_join_inner_partition_pruning_and_per_partition_ranges() {
        tidb_planner::register_expression_hooks();
        let make_col = |id: i64, name: &str, offset: isize| {
            let mut ft = new_field_type(tidb_base::mysql::TypeLong);
            ft.set_flen(11);
            Arc::new(ColumnInfo {
                id,
                name: tidb_parser::model::CIStr::new(name),
                offset,
                field_type: ft,
                state: tidb_model::StatePublic,
                ..Default::default()
            })
        };
        let def = |id: i64, name: &str, lt: &str| tidb_model::PartitionDefinition {
            id,
            name: tidb_parser::model::CIStr::new(name),
            less_than: Some(vec![lt.to_owned()]),
            ..Default::default()
        };
        let tbl_info = Arc::new(TableInfo {
            id: 77,
            dbid: 1,
            name: tidb_parser::model::CIStr::new("t_part_ij"),
            columns: Some(vec![make_col(1, "a", 0), make_col(2, "b", 1)]),
            state: tidb_model::StatePublic,
            version: 5,
            max_column_id: 3,
            partition: Some(Box::new(tidb_model::PartitionInfo {
                type_: tidb_parser::model::PartitionTypeRange,
                expr: "`a`".to_owned(),
                enable: true,
                num: 3,
                definitions: Some(vec![
                    def(101, "p0", "10"),
                    def(102, "p1", "20"),
                    def(103, "p2", "30"),
                ]),
                ..Default::default()
            })),
            ..Default::default()
        });
        let tbl = tidb_infoschema::tables::table_from_meta(Default::default(), tbl_info).unwrap();
        let pt = tbl.get_partitioned_table().unwrap();

        // get_partition_key_col_offsets:
        assert_eq!(get_partition_key_col_offsets(&[1], pt).unwrap(), vec![0]);
        assert_eq!(
            get_partition_key_col_offsets(&[2, 1], pt).unwrap(),
            vec![1, 0]
        );
        assert!(get_partition_key_col_offsets(&[2], pt).unwrap().is_empty());
        assert!(
            get_partition_key_col_offsets(&[999], pt)
                .unwrap()
                .is_empty()
        );

        let s = MockSession::new(1);
        let ectx = s.get_expr_ctx();
        let rctx = s.get_ranger_ctx();

        // Condition pruning kept p0 (101) and p2 (103), excluding p1 (102).
        let part_state = IndexJoinPartState {
            tbl: Arc::clone(&tbl),
            pruned_partitions: vec![
                pt.get_partition(101).unwrap(),
                pt.get_partition(103).unwrap(),
            ],
        };
        let make_lc = |k: i64, col_ids: &[i64]| {
            let mut lc = lookup_content(&[k]);
            lc.key_col_ids = Arc::from(col_ids.to_vec());
            lc
        };

        // Lookup keys: 5 -> p0 (101), 15 -> p1 (102, filtered out by cond prune),
        // 25 -> p2 (103), 50 -> ErrNoPartitionForGivenValue (skipped cleanly).
        let contents = vec![
            make_lc(5, &[1]),
            make_lc(15, &[1]),
            make_lc(25, &[1]),
            make_lc(50, &[1]),
        ];
        let res =
            prune_partition_for_inner_executor(ectx.as_ref(), &part_state, &contents).unwrap();
        assert!(res.can_prune);
        let pids: Vec<i64> = res
            .used_partitions
            .iter()
            .map(|p| p.get_physical_id())
            .collect();
        assert_eq!(pids, vec![101, 103]);
        assert_eq!(res.content_pos, vec![101, 102, 103, 0]);

        let mut base_ranges = vec![generate_index_range(&[0])];
        let range_map = build_index_range_for_each_partition(
            &rctx,
            &res.used_partitions,
            &res.content_pos,
            &contents,
            &mut base_ranges,
            &[0],
            None,
            &EvalState::new(),
        )
        .unwrap();
        assert_eq!(range_map.len(), 2);
        assert_eq!(range_map[&101].len(), 1);
        assert_eq!(range_map[&101][0].low_val[0].get_int64(), 5);
        assert_eq!(range_map[&103].len(), 1);
        assert_eq!(range_map[&103][0].low_val[0].get_int64(), 25);

        // Non-partition join key (col b = id 2): cannot prune per row, keeps cond_prune_result.
        let non_part_contents = vec![make_lc(7, &[2])];
        let res2 =
            prune_partition_for_inner_executor(ectx.as_ref(), &part_state, &non_part_contents)
                .unwrap();
        assert!(!res2.can_prune);
        assert_eq!(res2.used_partitions.len(), 2);

        // Empty lookup contents: returns empty used_partitions.
        let res3 = prune_partition_for_inner_executor(ectx.as_ref(), &part_state, &[]).unwrap();
        assert!(!res3.can_prune);
        assert!(res3.used_partitions.is_empty());
    }

    // ------------------------------------------------------------------ #1030 correlated TableReader under IndexJoin

    struct T3RowSelectResult {
        rows: Vec<(i64, String)>,
        pos: usize,
    }

    #[async_trait::async_trait]
    impl tidb_store::distsql::SelectResult for T3RowSelectResult {
        async fn next_raw(&mut self, _ctx: &tidb_kv::Context) -> Result<Option<Vec<u8>>, Error> {
            Ok(None)
        }

        async fn next(
            &mut self,
            _ctx: &tidb_kv::Context,
            chk: &mut tidb_chunk::Chunk,
        ) -> Result<(), Error> {
            chk.reset();
            let take = chk
                .required_rows()
                .min(self.rows.len().saturating_sub(self.pos));
            for (c_int, c_str) in &self.rows[self.pos..self.pos + take] {
                chk.append_int64(0, *c_int);
                chk.append_string(1, c_str.as_bytes());
            }
            self.pos += take;
            Ok(())
        }

        fn into_iter(
            &mut self,
            _intermediate_field_types: Vec<Vec<Arc<tidb_parser::types::FieldType>>>,
        ) -> Result<Box<dyn tidb_store::distsql::SelectResultIter>, Error> {
            Err(Error::plain("not implemented"))
        }

        fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    struct StaticStringRowsExec {
        base: crate::internal::exec::executor::BaseExecutorV2,
        rows: Vec<String>,
        pos: usize,
    }

    #[async_trait::async_trait]
    impl Executor for StaticStringRowsExec {
        // glue: Go reflect.TypeOf(e).String() for Next tracing span name
        fn go_type_name(&self) -> &'static str {
            "*test.StaticStringRowsExec"
        }

        fn base(&self) -> &crate::internal::exec::executor::BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut crate::internal::exec::executor::BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
            self.pos = 0;
            Ok(())
        }
        async fn next(&mut self, _ctx: &ExecCtx, req: &mut tidb_chunk::Chunk) -> Result<(), Error> {
            req.reset();
            let take = req
                .required_rows()
                .min(self.rows.len().saturating_sub(self.pos));
            for s in &self.rows[self.pos..self.pos + take] {
                req.append_string(0, s.as_bytes());
            }
            self.pos += take;
            Ok(())
        }
        async fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    struct StaticIntRowsExec {
        base: crate::internal::exec::executor::BaseExecutorV2,
        rows: Vec<i64>,
        pos: usize,
    }

    #[async_trait::async_trait]
    impl Executor for StaticIntRowsExec {
        // glue: Go reflect.TypeOf(e).String() for Next tracing span name
        fn go_type_name(&self) -> &'static str {
            "*test.StaticIntRowsExec"
        }

        fn base(&self) -> &crate::internal::exec::executor::BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut crate::internal::exec::executor::BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
            self.pos = 0;
            Ok(())
        }
        async fn next(&mut self, _ctx: &ExecCtx, req: &mut tidb_chunk::Chunk) -> Result<(), Error> {
            req.reset();
            let take = req
                .required_rows()
                .min(self.rows.len().saturating_sub(self.pos));
            for &v in &self.rows[self.pos..self.pos + take] {
                req.append_int64(0, v);
            }
            self.pos += take;
            Ok(())
        }
        async fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Builds a `PhysicalTableReader` for `t3 (c_int int primary key, c_str varchar(40))`
    /// with pushed-down `Selection(gt(cor_col, t3.c_str))`, matching `executor/jointest/join:385-387`.
    async fn make_correlated_t3_table_reader_fixture(
        s: &mut MockSession,
        cor_col: &tidb_expression::CorrelatedColumn,
        is_common_handle: bool,
    ) -> (ExecutorBuilder, Plan) {
        use tidb_base::mysql::{TypeLong, TypeTiny, TypeVarchar};
        use tidb_expression::scalar_function::{ast_func as ast, new_function};
        use tidb_model::{DBInfo, StatePublic};
        use tidb_parser::model::CIStr;

        let mut int_ft = new_field_type(TypeLong);
        int_ft.set_flen(11);
        let mut str_ft = new_field_type(TypeVarchar);
        str_ft.set_flen(40);

        let c_int_info = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("c_int"),
            offset: 0,
            field_type: int_ft.clone(),
            state: StatePublic,
            ..Default::default()
        });
        let c_str_info = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("c_str"),
            offset: 1,
            field_type: str_ft.clone(),
            state: StatePublic,
            ..Default::default()
        });
        let indices = if is_common_handle {
            Some(vec![Arc::new(tidb_model::IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                table: CIStr::new("t3"),
                columns: Some(vec![tidb_model::IndexColumn {
                    name: CIStr::new("c_int"),
                    offset: 0,
                    length: tidb_parser::types::UnspecifiedLength,
                    ..Default::default()
                }]),
                state: StatePublic,
                primary: true,
                unique: true,
                ..Default::default()
            })])
        } else {
            None
        };
        let tbl_info = Arc::new(TableInfo {
            id: 303,
            dbid: 1,
            name: CIStr::new("t3"),
            pk_is_handle: !is_common_handle,
            is_common_handle,
            columns: Some(vec![Arc::clone(&c_int_info), Arc::clone(&c_str_info)]),
            indices,
            state: StatePublic,
            ..Default::default()
        });

        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("repro1030"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&tbl_info)]);
        let mut isb = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        isb.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        let is: crate::glue::InfoSchemaRef = Arc::new(isb.build(1).await);

        let t3_c_int = Arc::new(Column {
            id: 1,
            unique_id: 11,
            index: 0,
            ret_type: Arc::new(int_ft),
            ..Column::default()
        });
        let t3_c_str = Arc::new(Column {
            id: 2,
            unique_id: 12,
            index: 1,
            ret_type: Arc::new(str_ft),
            ..Column::default()
        });
        let t3_schema =
            tidb_expression::new_schema(vec![Arc::clone(&t3_c_int), Arc::clone(&t3_c_str)]);

        let ectx = s.get_expr_ctx();
        let gt_cond = new_function(
            ectx.as_ref(),
            ast::GT,
            new_field_type(TypeTiny),
            vec![
                Expr::CorrelatedColumn(cor_col.clone()).into_ref(),
                Expr::Column((*t3_c_str).clone()).into_ref(),
            ],
        )
        .unwrap();

        let stats = Some(Arc::new(tidb_planner::property::StatsInfo {
            row_count: 100.0,
            ..Default::default()
        }));
        let mut scan = PhysicalTableScan {
            table: Arc::clone(&tbl_info),
            columns: vec![c_int_info, c_str_info].into(),
            store_type: TiKV,
            ..Default::default()
        };
        scan.set_id(71);
        scan.set_schema(t3_schema.clone());
        scan.set_stats(stats.clone());
        let scan_ref: Plan = Arc::new(scan);

        let mut sel = PhysicalSelection {
            conditions: vec![gt_cond].into(),
            ..Default::default()
        };
        sel.set_id(72);
        sel.set_children(vec![Arc::clone(&scan_ref)]);
        sel.set_stats(stats.clone());
        let sel_ref: Plan = Arc::new(sel);

        let mut reader = PhysicalTableReader {
            table_plan: Some(Arc::clone(&sel_ref)),
            table_plans: vec![scan_ref, sel_ref],
            store_type: TiKV,
            read_req_type: Cop,
            is_common_handle,
            ..Default::default()
        };
        reader.set_id(73);
        reader.set_schema(t3_schema);
        reader.set_stats(stats);
        let reader_plan: Plan = Arc::new(reader);

        let b = new_executor_builder(s, Some(is), Arc::new(TelemetryInfo::default()));
        (b, reader_plan)
    }

    /// Regression test for #1030: `DataReaderBuilder::build_table_reader_for_index_join` must
    /// rewrite `dag_pb` with the current `EvalState` correlated values when `cor_col_in_filter`
    /// is true (both int-handle and common-handle paths).
    #[tokio::test]
    async fn index_join_inner_table_reader_rewrites_correlated_dag_pb() {
        use tidb_base::mysql::TypeVarchar;

        let mut str_ft = new_field_type(TypeVarchar);
        str_ft.set_flen(40);
        let cor_col = tidb_expression::CorrelatedColumn {
            column: Column {
                id: 1,
                unique_id: 21,
                index: 0,
                ret_type: Arc::new(str_ft),
                ..Column::default()
            },
            slot: tidb_expression::CorrSlot(21),
        };

        for is_common_handle in [false, true] {
            let mut s = MockSession::new(42);
            let (mut b, reader_plan) =
                make_correlated_t3_table_reader_fixture(&mut s, &cor_col, is_common_handle).await;

            let mut rb = b
                .new_data_reader_builder(&mut s, Some(Arc::clone(&reader_plan)))
                .await
                .unwrap();
            let inner = prepare_index_join_inner(&mut rb.builder, &mut s, &reader_plan)
                .await
                .unwrap();
            rb.index_join_inner = Some(Arc::new(parking_lot::Mutex::new(inner)));

            let captured_dags: Arc<parking_lot::Mutex<Vec<tipb::DagRequest>>> =
                Arc::new(parking_lot::Mutex::new(Vec::new()));
            let cap = Arc::clone(&captured_dags);
            rb.select_result_hook = SelectResultHook {
                select_result_func: Some(Arc::new(move |_ctx, _dctx, kv_req, _fts, _ids| {
                    let mut dag = tipb::DagRequest::new();
                    protobuf::Message::merge_from_bytes(&mut dag, &kv_req.data)
                        .expect("valid DagRequest bytes");
                    cap.lock().push(dag);
                    Box::pin(async move {
                        Ok(Box::new(T3RowSelectResult {
                            rows: Vec::new(),
                            pos: 0,
                        })
                            as Box<dyn tidb_store::distsql::SelectResult>)
                    })
                })),
            };

            let interrupt = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let contents = vec![lookup_content(&[1])];
            let mut ranges = vec![generate_index_range(&[0])];

            let cases: Vec<(Datum, tipb::ExprType, &[u8])> = vec![
                (
                    tidb_types::datum::new_string_datum("happy archimedes".to_owned()),
                    tipb::ExprType::String,
                    b"happy archimedes",
                ),
                (
                    tidb_types::datum::new_string_datum("zen sammet".to_owned()),
                    tipb::ExprType::String,
                    b"zen sammet",
                ),
                (Datum::default(), tipb::ExprType::Null, b""),
            ];

            for (datum, _, _) in &cases {
                let mut st = EvalState::new();
                st.set_correlated(&cor_col, datum.clone());
                let mut ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
                ctx.eval_state = st.clone();

                let mut exec = rb
                    .build_executor_for_index_join(
                        &ctx,
                        &contents,
                        &mut ranges,
                        &[0],
                        None,
                        &st,
                        true,
                        None,
                        &interrupt,
                    )
                    .await
                    .unwrap();
                exec::close(exec.as_mut()).await.unwrap();
            }

            let dags = captured_dags.lock();
            assert_eq!(
                dags.len(),
                cases.len(),
                "is_common_handle={is_common_handle}"
            );
            for (i, ((_, expected_tp, expected_val), dag)) in
                cases.iter().zip(dags.iter()).enumerate()
            {
                let sel_exec = dag
                    .get_executors()
                    .iter()
                    .find(|e| e.get_tp() == tipb::ExecType::TypeSelection)
                    .expect("DagRequest must contain a Selection executor");
                let lhs = &sel_exec.get_selection().get_conditions()[0].get_children()[0];
                assert_eq!(
                    lhs.get_tp(),
                    *expected_tp,
                    "case {i} (is_common_handle={is_common_handle}): correlated LHS ExprType mismatch"
                );
                assert_eq!(
                    lhs.get_val(),
                    *expected_val,
                    "case {i} (is_common_handle={is_common_handle}): correlated LHS bytes mismatch"
                );
            }
        }
    }

    /// End-to-end regression test for #1030 (`executor/jointest/join:385-387`):
    /// `NestedLoopApplyExec` over `t2` driving `IndexLookUpJoin` and `IndexNestedLoopHashJoin`
    /// (`t1` outer, `t3` inner `TableReader` with correlated pushed-down `Selection: t2.c_str > t3.c_str`).
    #[tokio::test]
    async fn apply_index_join_and_index_hash_join_correlated_table_reader_selection() {
        use tidb_base::mysql::{TypeLong, TypeVarchar};

        let mut int_ft = new_field_type(TypeLong);
        int_ft.set_flen(11);
        let mut str_ft = new_field_type(TypeVarchar);
        str_ft.set_flen(40);

        let cor_col = Arc::new(tidb_expression::CorrelatedColumn {
            column: Column {
                id: 1,
                unique_id: 21,
                index: 0,
                ret_type: Arc::new(str_ft.clone()),
                ..Column::default()
            },
            slot: tidb_expression::CorrSlot(21),
        });

        let t3_data: Arc<Vec<(i64, String)>> = Arc::new(vec![
            (1, "sweet hoover".to_owned()),
            (2, "awesome elion".to_owned()),
            (3, "hungry khayyam".to_owned()),
            (4, "objective kapitsa".to_owned()),
        ]);

        for use_hash_join in [false, true] {
            let mut s = MockSession::new(42);
            let (mut b, reader_plan) =
                make_correlated_t3_table_reader_fixture(&mut s, &cor_col, false).await;

            let mut rb = b
                .new_data_reader_builder(&mut s, Some(Arc::clone(&reader_plan)))
                .await
                .unwrap();
            let inner = prepare_index_join_inner(&mut rb.builder, &mut s, &reader_plan)
                .await
                .unwrap();
            rb.index_join_inner = Some(Arc::new(parking_lot::Mutex::new(inner)));

            // Mock TiKV coprocessor: decode the sent DagRequest, inspect Selection's gt(lhs, t3.c_str),
            // and filter t3 rows by both requested int handles and `lhs > t3.c_str`.
            let rows_ref = Arc::clone(&t3_data);
            rb.select_result_hook = SelectResultHook {
                select_result_func: Some(Arc::new(move |_ctx, _dctx, kv_req, _fts, _ids| {
                    let mut dag = tipb::DagRequest::new();
                    protobuf::Message::merge_from_bytes(&mut dag, &kv_req.data)
                        .expect("valid DagRequest bytes");
                    let sel_exec = dag
                        .get_executors()
                        .iter()
                        .find(|e| e.get_tp() == tipb::ExecType::TypeSelection)
                        .expect("Selection executor");
                    let lhs = &sel_exec.get_selection().get_conditions()[0].get_children()[0];
                    let lhs_str = if lhs.get_tp() == tipb::ExprType::String {
                        Some(std::str::from_utf8(lhs.get_val()).unwrap().to_owned())
                    } else {
                        None
                    };

                    let mut key_ranges: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                    if let Some(krs) = &kv_req.key_ranges {
                        for batch in krs.ranges() {
                            for kr in batch.iter() {
                                key_ranges.push((kr.start_key.0.clone(), kr.end_key.0.clone()));
                            }
                        }
                    }

                    let matched: Vec<(i64, String)> = match lhs_str {
                        None => Vec::new(),
                        Some(bound) => rows_ref
                            .iter()
                            .filter(|(id, s)| {
                                let rk = tidb_tablecodec::tablecodec::encode_row_key_with_handle(
                                    303,
                                    &Handle::Int(tidb_kv::key::IntHandle(*id)),
                                );
                                let in_range = key_ranges.iter().any(|(lo, hi)| {
                                    lo.as_slice() <= rk.0.as_slice()
                                        && rk.0.as_slice() < hi.as_slice()
                                });
                                in_range && bound.as_str() > s.as_str()
                            })
                            .cloned()
                            .collect(),
                    };

                    Box::pin(async move {
                        Ok(Box::new(T3RowSelectResult {
                            rows: matched,
                            pos: 0,
                        })
                            as Box<dyn tidb_store::distsql::SelectResult>)
                    })
                })),
            };

            let vars = s.get_session_vars();
            let t1_schema = tidb_expression::new_schema(vec![Arc::new(Column {
                id: 1,
                unique_id: 1,
                index: 0,
                ret_type: Arc::new(int_ft.clone()),
                ..Column::default()
            })]);
            let t1_exec: Box<dyn Executor> = Box::new(StaticIntRowsExec {
                base: new_base_executor_v2(vars, &s.sql_killer(), Some(t1_schema), 83, Vec::new()),
                rows: vec![4, 3, 2, 1],
                pos: 0,
            });

            let ij_schema = tidb_expression::new_schema(vec![
                Arc::new(Column {
                    id: 1,
                    unique_id: 1,
                    index: 0,
                    ret_type: Arc::new(int_ft.clone()),
                    ..Column::default()
                }),
                Arc::new(Column {
                    id: 1,
                    unique_id: 11,
                    index: 1,
                    ret_type: Arc::new(int_ft.clone()),
                    ..Column::default()
                }),
                Arc::new(Column {
                    id: 2,
                    unique_id: 12,
                    index: 2,
                    ret_type: Arc::new(str_ft.clone()),
                    ..Column::default()
                }),
            ]);
            let joiner_ctx = JoinerCtx {
                eval_ctx: s.get_expr_ctx().get_eval_ctx(),
                enable_vectorized_expression: vars.enable_vectorized_expression,
                init_chunk_size: vars.init_chunk_size as usize,
                max_chunk_size: vars.max_chunk_size as usize,
            };
            let ij_joiner = new_joiner(
                &joiner_ctx,
                JoinType::InnerJoin,
                false,
                &[Datum::default(), Datum::default()],
                Vec::new(),
                std::slice::from_ref(&int_ft),
                &[int_ft.clone(), str_ft.clone()],
                None,
                false,
            )
            .unwrap();
            let lookup = new_index_look_up_join(IndexLookUpJoinParts {
                base: new_base_executor(
                    vars,
                    &s.sql_killer(),
                    Some(ij_schema.clone()),
                    77,
                    vec![t1_exec],
                ),
                outer_ctx: OuterCtx {
                    row_types: vec![Arc::new(int_ft.clone())],
                    key_cols: vec![0],
                    hash_types: vec![int_ft.clone()],
                    hash_cols: vec![0],
                    filter: Vec::new(),
                },
                inner_ctx: InnerCtx {
                    row_types: vec![int_ft.clone(), str_ft.clone()],
                    key_cols: Arc::from([0usize]),
                    key_col_ids: Arc::from([1i64]),
                    key_collators: vec![tidb_types::collate::get_binary_collator()],
                    hash_types: vec![int_ft.clone()],
                    hash_cols: vec![0],
                    hash_collators: vec![tidb_types::collate::get_binary_collator()],
                    col_lens: vec![tidb_parser::types::UnspecifiedLength],
                    has_prefix_col: false,
                },
                reader_builder: Arc::new(rb),
                joiner: ij_joiner,
                is_outer_join: false,
                index_ranges: vec![generate_index_range(&[0])],
                key_off2_idx_off: vec![0],
                last_col_helper: None,
                concurrency: 2,
                max_batch_size: 256,
                init_chunk_size: 32,
                max_chunk_size: 1024,
                outer_filter_ctx: OuterFilterCtx {
                    eval_ctx: s.get_expr_ctx().get_eval_ctx(),
                    enable_vectorized_expression: vars.enable_vectorized_expression,
                },
            });

            let inner_exec: Box<dyn Executor> = if use_hash_join {
                let j0 = new_joiner(
                    &joiner_ctx,
                    JoinType::InnerJoin,
                    false,
                    &[Datum::default(), Datum::default()],
                    Vec::new(),
                    std::slice::from_ref(&int_ft),
                    &[int_ft.clone(), str_ft.clone()],
                    None,
                    false,
                )
                .unwrap();
                let j1 = j0.clone_joiner();
                Box::new(new_index_nested_loop_hash_join(lookup, vec![j0, j1], true))
            } else {
                Box::new(lookup)
            };

            let t2_schema = tidb_expression::new_schema(vec![Arc::new(cor_col.column.clone())]);
            let t2_exec: Box<dyn Executor> = Box::new(StaticStringRowsExec {
                base: new_base_executor_v2(vars, &s.sql_killer(), Some(t2_schema), 26, Vec::new()),
                rows: vec![
                    "zen sammet".to_owned(),
                    "happy fermat".to_owned(),
                    "happy archimedes".to_owned(),
                    "happy hypatia".to_owned(),
                ],
                pos: 0,
            });

            let apply_schema = tidb_expression::new_schema(vec![
                Arc::new(cor_col.column.clone()),
                Arc::new(Column {
                    id: 1,
                    unique_id: 1,
                    index: 1,
                    ret_type: Arc::new(int_ft.clone()),
                    ..Column::default()
                }),
                Arc::new(Column {
                    id: 1,
                    unique_id: 11,
                    index: 2,
                    ret_type: Arc::new(int_ft.clone()),
                    ..Column::default()
                }),
                Arc::new(Column {
                    id: 2,
                    unique_id: 12,
                    index: 3,
                    ret_type: Arc::new(str_ft.clone()),
                    ..Column::default()
                }),
            ]);
            let apply_joiner = new_joiner(
                &joiner_ctx,
                JoinType::LeftOuterJoin,
                false,
                &[Datum::default(), Datum::default(), Datum::default()],
                Vec::new(),
                std::slice::from_ref(&str_ft),
                &[int_ft.clone(), int_ft.clone(), str_ft.clone()],
                None,
                false,
            )
            .unwrap();
            let apply_ctx = crate::join::apply_join_core::ApplyExecCtx {
                eval_ctx: s.get_expr_ctx().get_eval_ctx(),
                enable_vectorized_expression: vars.enable_vectorized_expression,
                mem_quota_apply_cache: 0,
                stmt_mem_tracker: vars.stmt_ctx().mem_tracker.clone(),
                stmt_runtime_stats_coll: vars.stmt_ctx().runtime_stats_coll.clone(),
            };
            let mut apply = crate::join::apply_join::new_nested_loop_apply_exec(
                crate::join::apply_join::NestedLoopApplyParts {
                    base: new_base_executor_v2(
                        vars,
                        &s.sql_killer(),
                        Some(apply_schema),
                        24,
                        vec![t2_exec, inner_exec],
                    ),
                    ctx: apply_ctx,
                    inner_filter: Vec::new(),
                    outer_filter: Vec::new(),
                    joiner: apply_joiner,
                    can_use_cache: false,
                    outer_schema: vec![Arc::clone(&cor_col)],
                    outer: true,
                },
            );

            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            exec::open(&ctx, &mut apply).await.unwrap();
            let mut max_by_c_str: BTreeMap<String, Option<i64>> = BTreeMap::new();
            let mut chk = exec::new_first_chunk(&apply);
            loop {
                exec::next(&ctx, &mut apply, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for r in 0..chk.num_rows() {
                    let row = chk.get_row(r);
                    let key = String::from_utf8(row.get_string(0).to_vec()).unwrap();
                    let val = if row.is_null(1) {
                        None
                    } else {
                        Some(row.get_int64(1))
                    };
                    let entry = max_by_c_str.entry(key).or_insert(None);
                    if let Some(v) = val {
                        *entry = Some(entry.map_or(v, |cur| cur.max(v)));
                    }
                }
            }
            exec::close(&mut apply).await.unwrap();

            let expected: BTreeMap<String, Option<i64>> = [
                ("happy archimedes".to_owned(), Some(2)),
                ("happy fermat".to_owned(), Some(2)),
                ("happy hypatia".to_owned(), Some(2)),
                ("zen sammet".to_owned(), Some(4)),
            ]
            .into_iter()
            .collect();
            assert_eq!(
                max_by_c_str, expected,
                "use_hash_join={use_hash_join}: correlated IndexJoin/IndexHashJoin returned wrong max"
            );
        }
    }

    /// Regression test for D09.12 PART5: `IndexJoin` inner builders (`prepare_index_join_inner`,
    /// `build_index_reader_for_index_join`, `build_index_look_up_reader_for_index_join`) must
    /// populate `partition_id_map` from pruned partitions, bypass per-partition `part_state`, and
    /// send index scan KV ranges against the base table ID (never partition IDs).
    #[tokio::test]
    async fn index_join_inner_global_index_reader_and_lookup_scan_base_table() {
        use tidb_base::mysql::{PriKeyFlag, TypeLong};
        use tidb_model::{
            DBInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, StatePublic,
        };
        use tidb_parser::model::{CIStr, PartitionTypeRange};
        use tidb_planner::core::physical_plans::PhysPlanPartInfo;

        tidb_planner::register_expression_hooks();

        let make_col = |id: i64, name: &str, offset: isize, pk: bool| {
            let mut ft = new_field_type(TypeLong);
            ft.set_flen(11);
            if pk {
                ft.add_flag(PriKeyFlag);
            }
            Arc::new(ColumnInfo {
                id,
                name: CIStr::new(name),
                offset,
                field_type: ft,
                state: StatePublic,
                ..Default::default()
            })
        };
        let def = |id: i64, name: &str, lt: &str| PartitionDefinition {
            id,
            name: CIStr::new(name),
            less_than: Some(vec![lt.to_owned()]),
            ..Default::default()
        };
        let c_a = make_col(1, "a", 0, true);
        let c_k = make_col(2, "k", 1, false);
        let c_v = make_col(3, "v", 2, false);
        let global_idx = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_k"),
            table: CIStr::new("t_global_ij"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 1,
                length: tidb_parser::types::UnspecifiedLength,
                ..Default::default()
            }]),
            global: true,
            state: StatePublic,
            ..Default::default()
        });
        let tbl_info = Arc::new(TableInfo {
            id: 77,
            dbid: 1,
            name: CIStr::new("t_global_ij"),
            pk_is_handle: true,
            columns: Some(vec![Arc::clone(&c_a), Arc::clone(&c_k), Arc::clone(&c_v)]),
            indices: Some(vec![Arc::clone(&global_idx)]),
            state: StatePublic,
            version: 5,
            max_column_id: 4,
            partition: Some(Box::new(PartitionInfo {
                type_: PartitionTypeRange,
                expr: "`a`".to_owned(),
                enable: true,
                num: 3,
                definitions: Some(vec![
                    def(101, "p0", "10"),
                    def(102, "p1", "20"),
                    def(103, "p2", "30"),
                ]),
                ..Default::default()
            })),
            ..Default::default()
        });

        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&tbl_info)]);
        let mut isb = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        isb.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        let is: crate::glue::InfoSchemaRef = Arc::new(isb.build(1).await);

        let col_expr = |id: i64, idx: isize| {
            Arc::new(Column {
                id,
                unique_id: id,
                index: idx,
                ret_type: Arc::new(new_field_type(TypeLong)),
                ..Default::default()
            })
        };
        let all_cols = vec![col_expr(1, 0), col_expr(2, 1), col_expr(3, 2)];
        let all_names: tidb_types::field_name::NameSlice = ["a", "k", "v"]
            .into_iter()
            .map(|n| {
                Arc::new(tidb_types::field_name::FieldName {
                    db_name: CIStr::new("test"),
                    tbl_name: CIStr::new("t_global_ij"),
                    col_name: CIStr::new(n),
                    ..Default::default()
                })
            })
            .collect();
        // Prune explicitly to p0 (101) and p2 (103), excluding p1 (102).
        let plan_part_info = Some(Arc::new(PhysPlanPartInfo {
            partition_names: vec![CIStr::new("p0"), CIStr::new("p2")],
            columns: all_cols.into(),
            column_names: all_names,
            ..Default::default()
        }));
        let stats = Some(Arc::new(tidb_planner::property::StatsInfo {
            row_count: 100.0,
            ..Default::default()
        }));
        let pid_col_info = Arc::new(tidb_model::new_extra_phys_tbl_id_col_info());
        let pid_col_expr = col_expr(tidb_model::ExtraPhysTblID as i64, 2);

        // --- Case 1: Covering global index inner (`PhysicalIndexReader`) ---
        {
            let mut s = MockSession::new(42);
            s.vars.state.partition_prune_mode = "dynamic".to_owned();
            s.vars.stmt_ctx_mut().use_dynamic_prune_mode = true;
            let mut idx_scan = PhysicalIndexScan {
                table: Arc::clone(&tbl_info),
                index: Arc::clone(&global_idx),
                columns: vec![
                    Arc::clone(&c_k),
                    Arc::clone(&c_a),
                    Arc::clone(&pid_col_info),
                ]
                .into(),
                ..Default::default()
            };
            idx_scan.set_id(10);
            idx_scan.set_schema(tidb_expression::new_schema(vec![
                col_expr(2, 0),
                col_expr(1, 1),
                Arc::clone(&pid_col_expr),
            ]));
            idx_scan.set_stats(stats.clone());
            let idx_scan_ref: Plan = Arc::new(idx_scan);

            let mut reader = PhysicalIndexReader {
                index_plan: Some(Arc::clone(&idx_scan_ref)),
                index_plans: vec![idx_scan_ref],
                plan_part_info: plan_part_info.clone(),
                ..Default::default()
            };
            reader.set_id(11);
            reader.set_schema(tidb_expression::new_schema(vec![
                col_expr(2, 0),
                col_expr(1, 1),
                Arc::clone(&pid_col_expr),
            ]));
            reader.set_stats(stats.clone());
            let reader_plan: Plan = Arc::new(reader);

            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut rb = b
                .new_data_reader_builder(&mut s, Some(Arc::clone(&reader_plan)))
                .await
                .unwrap();
            let mut inner = prepare_index_join_inner(&mut rb.builder, &mut s, &reader_plan)
                .await
                .unwrap();
            let captured_tids: Arc<parking_lot::Mutex<Vec<i64>>> =
                Arc::new(parking_lot::Mutex::new(Vec::new()));
            let cap = Arc::clone(&captured_tids);
            let hook = SelectResultHook {
                select_result_func: Some(Arc::new(move |_ctx, _dctx, kv_req, _fts, _ids| {
                    if let Some(krs) = &kv_req.key_ranges {
                        for part in krs.ranges() {
                            for kr in part.iter() {
                                cap.lock()
                                    .push(tidb_tablecodec::decode_table_id(&kr.start_key));
                            }
                        }
                    }
                    Box::pin(async move {
                        Ok(Box::new(T3RowSelectResult {
                            rows: Vec::new(),
                            pos: 0,
                        })
                            as Box<dyn tidb_store::distsql::SelectResult>)
                    })
                })),
            };
            match &mut inner {
                IndexJoinInner::IndexReader {
                    reader, part_state, ..
                } => {
                    assert!(
                        part_state.is_none(),
                        "global-index IndexReader must not populate per-partition part_state"
                    );
                    assert_eq!(
                        reader.partition_id_map,
                        [101i64, 103i64].into_iter().collect(),
                        "global-index IndexReader must carry pruned partition_id_map"
                    );
                    reader.select_result_hook = hook;
                }
                _ => panic!("expected IndexJoinInner::IndexReader"),
            }
            rb.index_join_inner = Some(Arc::new(parking_lot::Mutex::new(inner)));

            let interrupt = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let contents = vec![lookup_content(&[5]), lookup_content(&[25])];
            let mut ranges = vec![generate_index_range(&[0])];
            let st = EvalState::new();
            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            let mut exec = rb
                .build_executor_for_index_join(
                    &ctx,
                    &contents,
                    &mut ranges,
                    &[0],
                    None,
                    &st,
                    false,
                    None,
                    &interrupt,
                )
                .await
                .unwrap();
            let mut chk = exec::new_first_chunk(exec.as_ref());
            exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
            exec::close(exec.as_mut()).await.unwrap();

            let tids = captured_tids.lock();
            assert!(!tids.is_empty(), "expected index scan KV ranges");
            assert!(
                tids.iter().all(|&tid| tid == 77),
                "global-index IndexReader must scan base table 77, got {tids:?}"
            );
        }

        // --- Case 2: Non-covering global index inner (`PhysicalIndexLookUpReader`) ---
        {
            let mut s = MockSession::new(42);
            s.vars.state.partition_prune_mode = "dynamic".to_owned();
            s.vars.stmt_ctx_mut().use_dynamic_prune_mode = true;
            let mut idx_scan = PhysicalIndexScan {
                table: Arc::clone(&tbl_info),
                index: Arc::clone(&global_idx),
                columns: vec![
                    Arc::clone(&c_k),
                    Arc::clone(&c_a),
                    Arc::clone(&pid_col_info),
                ]
                .into(),
                ..Default::default()
            };
            idx_scan.set_id(20);
            idx_scan.set_schema(tidb_expression::new_schema(vec![
                col_expr(2, 0),
                col_expr(1, 1),
                Arc::clone(&pid_col_expr),
            ]));
            idx_scan.set_stats(stats.clone());
            let idx_scan_ref: Plan = Arc::new(idx_scan);

            let mut tbl_scan = PhysicalTableScan {
                table: Arc::clone(&tbl_info),
                columns: vec![Arc::clone(&c_a), Arc::clone(&c_v)].into(),
                store_type: TiKV,
                ..Default::default()
            };
            tbl_scan.set_id(21);
            tbl_scan.set_schema(tidb_expression::new_schema(vec![
                col_expr(1, 0),
                col_expr(3, 1),
            ]));
            tbl_scan.set_stats(stats.clone());
            let tbl_scan_ref: Plan = Arc::new(tbl_scan);

            let mut reader = PhysicalIndexLookUpReader {
                index_plan: Some(Arc::clone(&idx_scan_ref)),
                table_plan: Some(Arc::clone(&tbl_scan_ref)),
                index_plans: vec![idx_scan_ref],
                table_plans: vec![tbl_scan_ref].into(),
                extra_handle_col: Some(col_expr(1, 0)),
                plan_part_info,
                ..Default::default()
            };
            reader.set_id(22);
            reader.set_schema(tidb_expression::new_schema(vec![
                col_expr(1, 0),
                col_expr(3, 1),
            ]));
            reader.set_stats(stats);
            let reader_plan: Plan = Arc::new(reader);

            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut rb = b
                .new_data_reader_builder(&mut s, Some(Arc::clone(&reader_plan)))
                .await
                .unwrap();
            let mut inner = prepare_index_join_inner(&mut rb.builder, &mut s, &reader_plan)
                .await
                .unwrap();
            let captured_tids: Arc<parking_lot::Mutex<Vec<i64>>> =
                Arc::new(parking_lot::Mutex::new(Vec::new()));
            let cap = Arc::clone(&captured_tids);
            let hook = SelectResultHook {
                select_result_func: Some(Arc::new(move |_ctx, _dctx, kv_req, _fts, _ids| {
                    if let Some(krs) = &kv_req.key_ranges {
                        for part in krs.ranges() {
                            for kr in part.iter() {
                                cap.lock()
                                    .push(tidb_tablecodec::decode_table_id(&kr.start_key));
                            }
                        }
                    }
                    Box::pin(async move {
                        Ok(Box::new(T3RowSelectResult {
                            rows: Vec::new(),
                            pos: 0,
                        })
                            as Box<dyn tidb_store::distsql::SelectResult>)
                    })
                })),
            };
            match &mut inner {
                IndexJoinInner::IndexLookUpReader {
                    reader, part_state, ..
                } => {
                    assert!(
                        part_state.is_none(),
                        "global-index IndexLookUp must not populate per-partition part_state"
                    );
                    assert_eq!(
                        reader.partition_id_map,
                        [101i64, 103i64].into_iter().collect(),
                        "global-index IndexLookUp must carry pruned partition_id_map"
                    );
                    reader.select_result_hook = hook;
                }
                _ => panic!("expected IndexJoinInner::IndexLookUpReader"),
            }
            rb.index_join_inner = Some(Arc::new(parking_lot::Mutex::new(inner)));

            let interrupt = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let contents = vec![lookup_content(&[5]), lookup_content(&[25])];
            let mut ranges = vec![generate_index_range(&[0])];
            let st = EvalState::new();
            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            let mut exec = rb
                .build_executor_for_index_join(
                    &ctx,
                    &contents,
                    &mut ranges,
                    &[0],
                    None,
                    &st,
                    false,
                    None,
                    &interrupt,
                )
                .await
                .unwrap();
            let mut chk = exec::new_first_chunk(exec.as_ref());
            exec::next(&ctx, exec.as_mut(), &mut chk).await.unwrap();
            exec::close(exec.as_mut()).await.unwrap();

            let tids = captured_tids.lock();
            assert!(!tids.is_empty(), "expected index scan KV ranges");
            assert!(
                tids.iter().all(|&tid| tid == 77),
                "global-index IndexLookUp inner must scan base table 77, got {tids:?}"
            );
        }
    }

    #[test]
    fn csd8a_cluster_table_pre_open_guard() {
        for allowed in [
            "TIFLASH_REPLICA",
            "tiflash_replica",
            "CLUSTER_SLOW_QUERY",
            "cluster_slow_query",
            "CLUSTER_PROCESSLIST",
            "cluster_memory_usage",
            "CLUSTER_MEMORY_USAGE_OPS_HISTORY",
            "CLUSTER_TRX_SUMMARY",
            "CLUSTER_STATEMENTS_SUMMARY",
            "CLUSTER_STATEMENTS_SUMMARY_HISTORY",
            "CLUSTER_STATEMENTS_SUMMARY_EVICTED",
            "CLUSTER_TIDB_TRX",
            "CLUSTER_DEADLOCKS",
        ] {
            assert!(
                check_cluster_table_execution_supported(allowed).is_ok(),
                "{allowed} must be allowed"
            );
        }
        let err = check_cluster_table_execution_supported("CLUSTER_TIDB_INDEX_USAGE").unwrap_err();
        assert_eq!(
            tidb_base::blocked::blocked_by(&err),
            Some("X"),
            "CLUSTER_TIDB_INDEX_USAGE: {err}"
        );
    }
}
