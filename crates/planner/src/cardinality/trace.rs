//! go-file: pkg/planner/cardinality/trace.go
//!
//! The estimation traces (`TRACE PLAN TARGET='estimation'`, the optimizer debug trace) remain
//! a boundary (`blocked-by:D10.6`, specs/D10.6-cardinality §1.2): the entry points return a
//! boundary error when either trace is on. `recordUsedItemStatsStatus` (VS2-05) records
//! non-`FullLoad` column/index statistics into `StatementContext.UsedStatsInfo` (D00.1 P1-1),
//! resolving table/partition names via `crate::core::stats::get_tbl_info_for_used_stats_by_physical_id`.

// Go package-level names (pseudoEqualRate, TypeLonglong, ...), mapping rule M-GONAME.
#![allow(non_upper_case_globals)]

use std::sync::{Arc, Mutex};

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_sessionctx::stmtctx::UsedStatsInfoForTable;
use tidb_statistics::histogram::StatsLoadedStatus;
use tidb_statistics::table::ColAndIdxExistenceMap;
use tidb_statistics::{Column, Index};

use crate::PlanCtx;

/// The statistics item of `recordUsedItemStatsStatus` (Go's `stats any`: a `*Column` or an
/// `*Index`, possibly nil).
pub(crate) enum StatsItem<'a> {
    Column(Option<&'a Column>),
    Index(Option<&'a Index>),
}

/// The optimizer debug trace and the CE trace are not ported (module doc): a statement with
/// either on gets a boundary error instead of an estimate without its trace.
// glue: boundary of the trace functions of trace.go / debugtrace (D10.6 part 2)
pub(crate) fn check_no_trace(sctx: &PlanCtx<'_>) -> Result<(), Error> {
    let sc = sctx.vars.stmt_ctx();
    if sc.enable_optimizer_debug_trace || sc.enable_optimizer_ce_trace {
        return Err(blocked(
            "D10.6",
            "optimizer debug trace / CE trace of the estimation",
        ));
    }
    Ok(())
}

/// recordUsedItemStatsStatus only records un-FullLoad item load status during user query.
// go: recordUsedItemStatsStatus L1
pub(crate) fn record_used_item_stats_status(
    sctx: &PlanCtx<'_>,
    stats: StatsItem<'_>,
    table_id: i64,
    id: i64,
) {
    // Sometimes we try to use stats on _tidb_rowid (id == -1), which must be empty, we ignore this case here.
    if id <= 0 {
        return;
    }
    let (is_index, missing, load_status) = match stats {
        StatsItem::Column(None) => (false, true, None),
        StatsItem::Column(Some(c)) => (false, false, Some(&c.stats_loaded_status)),
        StatsItem::Index(None) => (true, true, None),
        StatsItem::Index(Some(idx)) => (true, false, Some(&idx.stats_loaded_status)),
    };

    // no need to record
    if !missing && load_status.is_some_and(StatsLoadedStatus::is_full_load) {
        return;
    }

    // need to record
    let stats_record = sctx
        .vars
        .stmt_ctx()
        .get_used_stats_info(true)
        .expect("init_if_nil=true always initializes UsedStatsInfo");
    if stats_record.get_used_info(table_id).is_none() {
        let (name, tbl_info) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(sctx, table_id);
        stats_record.record_used_info(
            table_id,
            Arc::new(Mutex::new(UsedStatsInfoForTable {
                name,
                tbl_info,
                ..UsedStatsInfoForTable::default()
            })),
        );
    }
    let Some(record_for_tbl) = stats_record.get_used_info(table_id) else {
        return;
    };
    let mut record = record_for_tbl.lock().unwrap_or_else(|e| e.into_inner());

    let status_str = if missing {
        // Figure out whether it's really not existing.
        // Accept both `Arc<ColAndIdxExistenceMap>` coerced directly to `Arc<dyn Any>` and a
        // double-wrapped `Arc<Arc<ColAndIdxExistenceMap>>` so callers holding `Arc<ColAndIdxExistenceMap>`
        // (N13) cannot silently fail the downcast.
        let analyzed = record
            .col_and_idx_status
            .as_ref()
            .and_then(|s| {
                s.downcast_ref::<ColAndIdxExistenceMap>().or_else(|| {
                    s.downcast_ref::<Arc<ColAndIdxExistenceMap>>()
                        .map(Arc::as_ref)
                })
            })
            .is_some_and(|m| m.has_analyzed(id, is_index));
        if analyzed {
            // If this item has been analyzed but there's no its stats, we should mark it as uninitialized.
            StatsLoadedStatus::default().status_to_string().to_string()
        } else {
            // Otherwise, we mark it as missing.
            "missing".to_string()
        }
    } else {
        load_status
            .map(|s| s.status_to_string().to_string())
            .unwrap_or_default()
    };

    if is_index {
        record.index_stats_load_status.insert(id, status_str);
    } else {
        record.column_stats_load_status.insert(id, status_str);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::any::Any;
    use tidb_base::mysql::TypeLong;
    use tidb_infoschema::autoid::Allocators;
    use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{
        ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, StatePublic,
        TableInfo,
    };
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_sessionctx::exprstatic::new_expr_context;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_statistics::histogram::{
        new_histogram, new_stats_all_evicted_status, new_stats_full_load_status,
    };
    use tidb_statistics::table::new_col_and_index_existence_map_without_size;

    struct NoopGlobal;
    impl GlobalVarAccessor for NoopGlobal {
        fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _name: &str,
            _val: &str,
            _is_init: bool,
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

    fn make_table_info(id: i64, name: &str, partitions: Option<Vec<(i64, &str)>>) -> TableInfo {
        let mut t = TableInfo {
            id,
            name: CIStr::new(name),
            state: StatePublic,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                offset: 0,
                field_type: FieldType::new(TypeLong),
                state: StatePublic,
                ..ColumnInfo::default()
            })]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_a"),
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("a"),
                    offset: 0,
                    length: -1,
                    ..IndexColumn::default()
                }]),
                state: StatePublic,
                ..IndexInfo::default()
            })]),
            ..TableInfo::default()
        };
        if let Some(parts) = partitions {
            t.partition = Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(
                    parts
                        .into_iter()
                        .map(|(pid, pname)| PartitionDefinition {
                            id: pid,
                            name: CIStr::new(pname),
                            ..PartitionDefinition::default()
                        })
                        .collect(),
                ),
                ..PartitionInfo::default()
            }));
        }
        t
    }

    #[test]
    fn get_tbl_info_resolves_plain_global_and_partition_ids() {
        let data = new_data();
        let plain = make_table_info(10, "t_plain", None);
        let parted = make_table_info(20, "t_part", Some(vec![(21, "p0"), (22, "p1")]));
        for tbl_info in [plain, parted] {
            let item = TableItem {
                db_name: CIStr::new("test"),
                db_id: 1,
                table_name: tbl_info.name.clone(),
                table_id: tbl_info.id,
                schema_version: 0,
                tomb: false,
            };
            let tbl_ref = table_from_meta(Allocators::default(), Arc::new(tbl_info))
                .expect("table_from_meta");
            data.add(item, tbl_ref);
        }
        let is = new_info_schema_v2(None, None, data);

        let mut vars = SessionVars::new(Box::new(NoopGlobal));
        let expr_ctx = new_expr_context(vec![]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.domain_info_schema = Some(Arc::new(is));

        let (plain_name, plain_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 10);
        assert_eq!(plain_name, "t_plain");
        assert_eq!(plain_meta.as_ref().map(|m| m.id), Some(10));

        let (global_name, global_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 20);
        assert_eq!(global_name, "t_part global");
        assert_eq!(global_meta.as_ref().map(|m| m.id), Some(20));

        let (p0_name, p0_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 21);
        assert_eq!(p0_name, "t_part p0");
        assert_eq!(p0_meta.as_ref().map(|m| m.id), Some(20));

        let (p1_name, p1_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 22);
        assert_eq!(p1_name, "t_part p1");
        assert_eq!(p1_meta.as_ref().map(|m| m.id), Some(20));

        let (unknown_name, unknown_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 999);
        assert_eq!(unknown_name, "tableID 999");
        assert!(unknown_meta.is_none());
    }

    #[test]
    fn record_used_item_stats_status_covers_evicted_uninitialized_missing_and_any_shapes() {
        let mut vars = SessionVars::new(Box::new(NoopGlobal));
        let expr_ctx = new_expr_context(vec![]);
        let ctx = PlanCtx::new(&mut vars, expr_ctx);
        let empty_hist = || new_histogram(1, 0, 0, 1, Arc::new(FieldType::new(TypeLong)), 0, 0);

        // FullLoad is ignored.
        let mut full_col = Column::with_histogram(empty_hist());
        full_col.stats_loaded_status = new_stats_full_load_status();
        record_used_item_stats_status(&ctx, StatsItem::Column(Some(&full_col)), 100, 1);
        assert_eq!(ctx.vars.stmt_ctx().recorded_stats_load_status_cnt(), 0);

        // Non-positive IDs (e.g. _tidb_rowid = -1) are ignored.
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 100, -1);
        assert_eq!(ctx.vars.stmt_ctx().recorded_stats_load_status_cnt(), 0);

        // Direct Arc<ColAndIdxExistenceMap> coerced to Arc<dyn Any>.
        let mut em = new_col_and_index_existence_map_without_size();
        em.insert_col(1, true);
        em.insert_index(2, true);
        let used = ctx.vars.stmt_ctx().get_used_stats_info(true).unwrap();
        used.record_used_info(
            100,
            Arc::new(Mutex::new(UsedStatsInfoForTable {
                name: "t1".to_string(),
                col_and_idx_status: Some(Arc::new(em) as Arc<dyn Any + Send + Sync>),
                ..UsedStatsInfoForTable::default()
            })),
        );

        // Missing + analyzed=true -> "unInitialized" (col 1 & idx 2).
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 100, 1);
        record_used_item_stats_status(&ctx, StatsItem::Index(None), 100, 2);
        // Missing + analyzed=false -> "missing" (col 3 & idx 4).
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 100, 3);
        record_used_item_stats_status(&ctx, StatsItem::Index(None), 100, 4);
        // Evicted -> "allEvicted" (col 5).
        let mut ev_col = Column::with_histogram(empty_hist());
        ev_col.stats_loaded_status = new_stats_all_evicted_status();
        record_used_item_stats_status(&ctx, StatsItem::Column(Some(&ev_col)), 100, 5);

        assert_eq!(ctx.vars.stmt_ctx().recorded_stats_load_status_cnt(), 5);
        let info = used.get_used_info(100).unwrap();
        let guard = info.lock().unwrap();
        assert_eq!(
            guard.column_stats_load_status.get(&1).map(String::as_str),
            Some("unInitialized")
        );
        assert_eq!(
            guard.index_stats_load_status.get(&2).map(String::as_str),
            Some("unInitialized")
        );
        assert_eq!(
            guard.column_stats_load_status.get(&3).map(String::as_str),
            Some("missing")
        );
        assert_eq!(
            guard.index_stats_load_status.get(&4).map(String::as_str),
            Some("missing")
        );
        assert_eq!(
            guard.column_stats_load_status.get(&5).map(String::as_str),
            Some("allEvicted")
        );
        drop(guard);

        // Double-wrapped Arc<Arc<ColAndIdxExistenceMap>> is also accepted safely.
        let mut em2 = new_col_and_index_existence_map_without_size();
        em2.insert_col(7, true);
        let wrapped: Arc<ColAndIdxExistenceMap> = Arc::new(em2);
        used.record_used_info(
            200,
            Arc::new(Mutex::new(UsedStatsInfoForTable {
                name: "t2".to_string(),
                col_and_idx_status: Some(Arc::new(wrapped) as Arc<dyn Any + Send + Sync>),
                ..UsedStatsInfoForTable::default()
            })),
        );
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 200, 7);
        let info2 = used.get_used_info(200).unwrap();
        let guard2 = info2.lock().unwrap();
        assert_eq!(
            guard2.column_stats_load_status.get(&7).map(String::as_str),
            Some("unInitialized")
        );
    }
}
