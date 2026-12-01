//! go-file: pkg/planner/cardinality/trace.go
//!
//! The estimation traces (`TRACE PLAN TARGET='estimation'`, the optimizer debug trace) and the
//! record of used statistics are not in D10.6 part 1 (VS1-29; specs/D10.6-cardinality §1.2):
//! the entry points of the estimation return a boundary error when either trace is on, and
//! the used-statistics record waits for `StatementContext.UsedStatsInfo` (owned by D11.2,
//! specs/D11.2-stats-load tasks P1-1).

// Go package-level names (pseudoEqualRate, TypeLonglong, ...), mapping rule M-GONAME.
#![allow(non_upper_case_globals)]

use std::sync::{Arc, Mutex};

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_model::TableInfo;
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

/// Lookup table name and `TableInfo` by physical ID for used-stats recording
/// (Go `cardinality.GetTblInfoForUsedStatsByPhysicalID`, wired to `core.getTblInfoForUsedStatsByPhysicalID`).
// glue: Go package-level hook GetTblInfoForUsedStatsByPhysicalID via PlanCtx.domain_info_schema
fn get_tbl_info_for_used_stats_by_physical_id(
    sctx: &PlanCtx<'_>,
    id: i64,
) -> (String, Option<Arc<TableInfo>>) {
    let mut full_name = format!("tableID {id}");
    let Some(is) = sctx.domain_info_schema.as_ref() else {
        return (full_name, None);
    };
    let Ok(Some(tbl_info)) = is.table_by_id(id) else {
        return (full_name, None);
    };
    full_name = tbl_info.name.o.clone();
    if let Some(pi) = tbl_info.get_partition_info() {
        let defs = pi.definitions.as_deref().unwrap_or(&[]);
        if let Some(def) = defs.iter().find(|d| d.id == id) {
            full_name.push(' ');
            full_name.push_str(&def.name.o);
        } else if !defs.is_empty() {
            full_name.push_str(" global");
        }
    }
    (full_name, Some(tbl_info))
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
        let (name, tbl_info) = get_tbl_info_for_used_stats_by_physical_id(sctx, table_id);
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
        let analyzed = record
            .col_and_idx_status
            .as_ref()
            .and_then(|s| s.downcast_ref::<ColAndIdxExistenceMap>())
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
