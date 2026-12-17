//! go-file: pkg/statistics/handle/cache/stats_table_row_cache.go
//!
//! Process-wide merge-only table row / column length cache for `INFORMATION_SCHEMA.TABLES`
//! and `INFORMATION_SCHEMA.PARTITIONS` (`D12.13 IS3`, `specs/D12.13-infoschema-reader/spec.md`
//! §2.2 & §3.3).
//!
//! Reads `mysql.stats_meta` and `mysql.stats_histograms` directly through
//! [`StatsStorageReader::open_snapshot(None)`] at a fresh TSO (no internal SQL bootstrapping,
//! matching Go `UpdateByID`'s independent internal session transaction).

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use futures::stream::{self, StreamExt, TryStreamExt};
use tidb_base::Error;
use tidb_model::{StatePublic, TableInfo};
use tidb_types::field_type::{UnspecifiedLength, VarStorageLen};

use super::super::storage_read::{StatsHistogramRow, StatsMetaRow, StatsStorageReader};

/// Threshold above which `UpdateByID` scans all rows once instead of issuing point reads per ID.
const POINT_LOOKUP_LIMIT: usize = 64;
/// Maximum concurrent per-ID point lookups in `UpdateByID` when `1 <= unique_ids.len() <= 64`.
const POINT_LOOKUP_CONCURRENCY: usize = 16;

/// Composite key `(table_id, hist_id)` for column byte lengths (`tableHistID`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TableHistID {
    pub table_id: i64,
    pub hist_id: i64,
}

/// Process-wide merge-only cache of `mysql.stats_meta.count` and `mysql.stats_histograms.tot_col_size`
/// (`StatsTableRowCache`).
#[derive(Debug, Default)]
pub struct StatsTableRowCache {
    table_rows: RwLock<HashMap<i64, u64>>, // N13-allow: Go StatsTableRowCache.mu RWMutex guarding tableRows map
    col_length: RwLock<HashMap<TableHistID, u64>>, // N13-allow: Go StatsTableRowCache.mu RWMutex guarding colLength map
}

impl StatsTableRowCache {
    /// Creates an empty [`StatsTableRowCache`].
    // glue: Go &StatsTableRowCache{tableRows: ..., colLength: ...}
    pub fn new() -> Self {
        Self::default()
    }

    /// `StatsTableRowCache.GetTableRows` (`stats_table_row_cache.go:55-59`).
    // go: StatsTableRowCache.GetTableRows L1
    pub fn get_table_rows(&self, id: i64) -> u64 {
        self.table_rows
            .read()
            .expect("table_rows lock poisoned")
            .get(&id)
            .copied()
            .unwrap_or(0)
    }

    /// `StatsTableRowCache.GetColLength` (`stats_table_row_cache.go:62-66`).
    // go: StatsTableRowCache.GetColLength L1
    pub fn get_col_length(&self, id: TableHistID) -> u64 {
        self.col_length
            .read()
            .expect("col_length lock poisoned")
            .get(&id)
            .copied()
            .unwrap_or(0)
    }

    /// Merge-only update matching Go `maps.Copy(c.tableRows, ...)` / `maps.Copy(c.colLength, ...)`.
    /// Entries whose rows disappeared from `mysql.stats_meta` retain their last cached value.
    // glue: Go maps.Copy merge step of StatsTableRowCache.UpdateByID
    pub fn merge_counts(
        &self,
        table_rows: HashMap<i64, u64>,
        col_length: HashMap<TableHistID, u64>,
    ) {
        {
            let mut dst = self.table_rows.write().expect("table_rows lock poisoned");
            dst.extend(table_rows);
        }
        {
            let mut dst = self.col_length.write().expect("col_length lock poisoned");
            dst.extend(col_length);
        }
    }

    /// `StatsTableRowCache.UpdateByID` (`stats_table_row_cache.go:69-83`).
    ///
    /// Opens a fresh TSO snapshot (`open_snapshot(None)`) via `reader` so callers inside explicit
    /// transactions or stale-read sessions still see up-to-date stats, matching Go's independent
    /// internal SQL session.
    // go: StatsTableRowCache.UpdateByID L2 (reads mysql.stats_meta and mysql.stats_histograms via StatsStorageReader fresh TSO snapshot instead of internal SQL)
    pub async fn update_by_id(
        &self,
        reader: &dyn StatsStorageReader,
        ids: &[i64],
    ) -> Result<(), Error> {
        let snap = reader.open_snapshot(None).await?;
        let mut table_rows = HashMap::new();
        let mut col_length = HashMap::new();

        if ids.is_empty() {
            let (meta_rows, hist_rows) =
                futures::try_join!(snap.read_stats_meta_all(), snap.read_stats_histograms(None),)?;
            for row in meta_rows {
                table_rows.insert(row.table_id, row.count as u64);
            }
            for row in hist_rows {
                if row.is_index == 0 {
                    col_length.insert(
                        TableHistID {
                            table_id: row.table_id,
                            hist_id: row.hist_id,
                        },
                        row.tot_col_size.max(0) as u64,
                    );
                }
            }
        } else {
            let unique_ids: HashSet<i64> = ids.iter().copied().collect();
            if unique_ids.len() <= POINT_LOOKUP_LIMIT {
                let snap_ref = snap.as_ref();
                let fetched: Vec<(Option<StatsMetaRow>, Vec<StatsHistogramRow>)> =
                    stream::iter(unique_ids.iter().copied())
                        .map(|id| async move {
                            futures::try_join!(
                                snap_ref.read_stats_meta_by_table_id(id),
                                snap_ref.read_stats_histograms_by_table_id(id),
                            )
                        })
                        .buffer_unordered(POINT_LOOKUP_CONCURRENCY)
                        .try_collect()
                        .await?;
                for (meta_opt, hist_rows) in fetched {
                    if let Some(row) = meta_opt {
                        table_rows.insert(row.table_id, row.count as u64);
                    }
                    for row in hist_rows {
                        if row.is_index == 0 {
                            col_length.insert(
                                TableHistID {
                                    table_id: row.table_id,
                                    hist_id: row.hist_id,
                                },
                                row.tot_col_size.max(0) as u64,
                            );
                        }
                    }
                }
            } else {
                let (meta_rows, hist_rows) = futures::try_join!(
                    snap.read_stats_meta_all(),
                    snap.read_stats_histograms(None),
                )?;
                for row in meta_rows {
                    if unique_ids.contains(&row.table_id) {
                        table_rows.insert(row.table_id, row.count as u64);
                    }
                }
                for row in hist_rows {
                    if row.is_index == 0 && unique_ids.contains(&row.table_id) {
                        col_length.insert(
                            TableHistID {
                                table_id: row.table_id,
                                hist_id: row.hist_id,
                            },
                            row.tot_col_size.max(0) as u64,
                        );
                    }
                }
            }
        }

        self.merge_counts(table_rows, col_length);
        Ok(())
    }

    /// `StatsTableRowCache.EstimateDataLength` (`stats_table_row_cache.go:87-113`).
    ///
    /// Returns `(row_count, avg_row_length, data_length, index_length)`.
    // go: StatsTableRowCache.EstimateDataLength L1
    pub fn estimate_data_length(&self, table: &TableInfo) -> (u64, u64, u64, u64) {
        let mut row_count = self.get_table_rows(table.id);
        let (mut data_length, mut index_length) =
            self.get_data_and_index_length(table, table.id, row_count);
        if let Some(pi) = table.get_partition_info() {
            // For partition table, data only stores in partition level.
            // Keep `index_length` for global index.
            row_count = 0;
            data_length = 0;
            for def in pi.definitions.iter().flatten() {
                let pi_row_cnt = self.get_table_rows(def.id);
                row_count = row_count.wrapping_add(pi_row_cnt);
                let (par_data_len, par_index_len) =
                    self.get_data_and_index_length(table, def.id, pi_row_cnt);
                data_length = data_length.wrapping_add(par_data_len);
                index_length = index_length.wrapping_add(par_index_len);
            }
        }
        let avg_row_length = data_length.checked_div(row_count).unwrap_or(0);
        if table.is_sequence() {
            // sequence is always 1 row regardless of stats.
            row_count = 1;
        }
        (row_count, avg_row_length, data_length, index_length)
    }

    /// `StatsTableRowCache.GetDataAndIndexLength` (`stats_table_row_cache.go:180-219`).
    // go: StatsTableRowCache.GetDataAndIndexLength L1
    pub fn get_data_and_index_length(
        &self,
        info: &TableInfo,
        physical_id: i64,
        row_count: u64,
    ) -> (u64, u64) {
        let cols = info.columns.as_deref().unwrap_or(&[]);
        let mut column_length = vec![0u64; cols.len()];
        let mut data_length = 0u64;
        for (i, col) in cols.iter().enumerate() {
            if col.state != StatePublic {
                continue;
            }
            let storage_len = col.field_type.storage_length();
            let length = if storage_len != VarStorageLen {
                row_count.wrapping_mul(storage_len as u64)
            } else {
                self.get_col_length(TableHistID {
                    table_id: physical_id,
                    hist_id: col.id,
                })
            };
            data_length = data_length.wrapping_add(length);
            column_length[i] = length;
        }

        let mut index_length = 0u64;
        let is_partitioned = info.get_partition_info().is_some();
        for idx in info.indices.iter().flatten() {
            if idx.state != StatePublic {
                continue;
            }
            if is_partitioned {
                // Global indexes calculated in table level.
                if idx.global && info.id != physical_id {
                    continue;
                }
                // Normal indexes calculated in partition level.
                if !idx.global && info.id == physical_id {
                    continue;
                }
            }
            for col in idx.columns.iter().flatten() {
                if col.length == UnspecifiedLength {
                    if let Some(&len) = column_length.get(col.offset as usize) {
                        index_length = index_length.wrapping_add(len);
                    }
                } else {
                    index_length =
                        index_length.wrapping_add(row_count.wrapping_mul(col.length as u64));
                }
            }
        }
        (data_length, index_length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tidb_base::mysql;
    use tidb_model::{
        ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, SequenceInfo,
    };
    use tidb_parser::model::CIStr;
    use tidb_types::field_type::new_field_type;

    fn mk_col(id: i64, offset: isize, name: &str, tp: u8) -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            offset,
            name: CIStr::new(name),
            field_type: new_field_type(tp),
            state: StatePublic,
            ..ColumnInfo::default()
        })
    }

    #[test]
    fn estimate_partitioned_global_and_local_indexes_and_sequence() {
        let cache = StatsTableRowCache::new();
        cache.merge_counts(
            HashMap::from([(100, 100), (101, 40), (102, 60)]),
            HashMap::from([
                (
                    TableHistID {
                        table_id: 100,
                        hist_id: 2,
                    },
                    500,
                ),
                (
                    TableHistID {
                        table_id: 101,
                        hist_id: 2,
                    },
                    200,
                ),
                (
                    TableHistID {
                        table_id: 102,
                        hist_id: 2,
                    },
                    300,
                ),
            ]),
        );

        let tbl = TableInfo {
            id: 100,
            name: CIStr::new("t_part"),
            state: StatePublic,
            columns: Some(vec![
                mk_col(1, 0, "id", mysql::TypeLonglong), // 8 bytes fixed
                mk_col(2, 1, "s", mysql::TypeVarchar),   // varlen
            ]),
            indices: Some(vec![
                Arc::new(IndexInfo {
                    id: 1,
                    name: CIStr::new("uk_global"),
                    global: true,
                    state: StatePublic,
                    columns: Some(vec![IndexColumn {
                        name: CIStr::new("s"),
                        offset: 1,
                        length: UnspecifiedLength,
                        use_changing_type: false,
                    }]),
                    ..IndexInfo::default()
                }),
                Arc::new(IndexInfo {
                    id: 2,
                    name: CIStr::new("idx_local"),
                    global: false,
                    state: StatePublic,
                    columns: Some(vec![IndexColumn {
                        name: CIStr::new("id"),
                        offset: 0,
                        length: UnspecifiedLength,
                        use_changing_type: false,
                    }]),
                    ..IndexInfo::default()
                }),
            ]),
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![
                    PartitionDefinition {
                        id: 101,
                        name: CIStr::new("p0"),
                        ..PartitionDefinition::default()
                    },
                    PartitionDefinition {
                        id: 102,
                        name: CIStr::new("p1"),
                        ..PartitionDefinition::default()
                    },
                ]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        };

        // Table level global index: col_length(100, 2) = 500
        // p0 (40 rows): data = 40*8 + 200 = 520, local idx = 40*8 = 320
        // p1 (60 rows): data = 60*8 + 300 = 780, local idx = 60*8 = 480
        // Total: rows = 100, data = 1300, avg = 13, index = 500 + 320 + 480 = 1300
        let (rows, avg, data, idx) = cache.estimate_data_length(&tbl);
        assert_eq!((rows, avg, data, idx), (100, 13, 1300, 1300));

        // Merge-only: updating with empty map keeps old entries.
        cache.merge_counts(HashMap::new(), HashMap::new());
        assert_eq!(cache.get_table_rows(101), 40);

        // Sequence always reports row_count = 1 regardless of stats.
        let seq = TableInfo {
            id: 999,
            name: CIStr::new("s1"),
            state: StatePublic,
            sequence: Some(Box::new(SequenceInfo::default())),
            ..TableInfo::default()
        };
        let (s_rows, s_avg, s_data, s_idx) = cache.estimate_data_length(&seq);
        assert_eq!((s_rows, s_avg, s_data, s_idx), (1, 0, 0, 0));
    }

    mod update_by_id_tests {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use async_trait::async_trait;

        use super::super::super::super::storage_read::{
            StatsBucketRow, StatsExtendedRow, StatsFMSketchRow, StatsReadSnapshot, StatsTopNRow,
        };

        struct MockSnapshot {
            meta: Vec<StatsMetaRow>,
            hist: Vec<StatsHistogramRow>,
            meta_all_calls: AtomicUsize, // N13-allow: test-only mock call counter
            meta_point_calls: AtomicUsize, // N13-allow: test-only mock call counter
            hist_all_calls: AtomicUsize, // N13-allow: test-only mock call counter
            hist_point_calls: AtomicUsize, // N13-allow: test-only mock call counter
        }

        impl MockSnapshot {
            fn new(meta: Vec<StatsMetaRow>, hist: Vec<StatsHistogramRow>) -> Self {
                Self {
                    meta,
                    hist,
                    meta_all_calls: AtomicUsize::new(0), // N13-allow: test-only mock call counter
                    meta_point_calls: AtomicUsize::new(0), // N13-allow: test-only mock call counter
                    hist_all_calls: AtomicUsize::new(0), // N13-allow: test-only mock call counter
                    hist_point_calls: AtomicUsize::new(0), // N13-allow: test-only mock call counter
                }
            }
        }

        #[async_trait]
        impl StatsReadSnapshot for MockSnapshot {
            fn snapshot_ts(&self) -> u64 {
                1
            }
            async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
                self.meta_all_calls.fetch_add(1, Ordering::Relaxed);
                Ok(self.meta.clone())
            }
            async fn read_stats_meta_since(
                &self,
                _last_version: u64,
                _table_ids: Option<&[i64]>,
            ) -> Result<Vec<StatsMetaRow>, Error> {
                Ok(Vec::new())
            }
            async fn read_stats_meta_by_table_id(
                &self,
                table_id: i64,
            ) -> Result<Option<StatsMetaRow>, Error> {
                self.meta_point_calls.fetch_add(1, Ordering::Relaxed);
                Ok(self.meta.iter().find(|r| r.table_id == table_id).cloned())
            }
            async fn read_stats_histograms(
                &self,
                _tid_range: Option<(i64, i64)>,
            ) -> Result<Vec<StatsHistogramRow>, Error> {
                self.hist_all_calls.fetch_add(1, Ordering::Relaxed);
                Ok(self.hist.clone())
            }
            async fn read_stats_histograms_by_table_id(
                &self,
                table_id: i64,
            ) -> Result<Vec<StatsHistogramRow>, Error> {
                self.hist_point_calls.fetch_add(1, Ordering::Relaxed);
                Ok(self
                    .hist
                    .iter()
                    .filter(|r| r.table_id == table_id)
                    .cloned()
                    .collect())
            }
            async fn read_stats_histogram_meta(
                &self,
                _table_id: i64,
                _is_index: i64,
                _hist_id: i64,
            ) -> Result<Option<StatsHistogramRow>, Error> {
                Ok(None)
            }
            async fn read_stats_histogram_exists(
                &self,
                _table_id: i64,
                _is_index: i64,
                _hist_id: Option<i64>,
            ) -> Result<bool, Error> {
                Ok(false)
            }
            async fn read_stats_buckets_for_indexes(
                &self,
                _tid_range: Option<(i64, i64)>,
            ) -> Result<Vec<StatsBucketRow>, Error> {
                Ok(Vec::new())
            }
            async fn read_stats_buckets(
                &self,
                _table_id: i64,
                _is_index: i64,
                _hist_id: i64,
                _priority: isize,
            ) -> Result<Vec<StatsBucketRow>, Error> {
                Ok(Vec::new())
            }
            async fn read_stats_top_n_for_indexes(
                &self,
                _tid_range: Option<(i64, i64)>,
            ) -> Result<Vec<StatsTopNRow>, Error> {
                Ok(Vec::new())
            }
            async fn read_stats_top_n(
                &self,
                _table_id: i64,
                _is_index: i64,
                _hist_id: i64,
            ) -> Result<Vec<StatsTopNRow>, Error> {
                Ok(Vec::new())
            }
            async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
                Ok(Vec::new())
            }
            async fn read_stats_fm_sketch(
                &self,
                _table_id: i64,
                _is_index: i64,
                _hist_id: i64,
            ) -> Result<Option<Vec<u8>>, Error> {
                Ok(None)
            }
            async fn read_stats_extended(
                &self,
                _table_id: i64,
                _last_version: u64,
            ) -> Result<Vec<StatsExtendedRow>, Error> {
                Ok(Vec::new())
            }
        }

        struct MockReader {
            snap: Arc<MockSnapshot>,
        }

        #[async_trait]
        impl StatsStorageReader for MockReader {
            async fn open_snapshot(
                &self,
                snapshot_ts: Option<u64>,
            ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
                assert_eq!(snapshot_ts, None, "UpdateByID must open fresh TSO snapshot");
                Ok(Arc::clone(&self.snap) as Arc<dyn StatsReadSnapshot>)
            }
        }

        #[tokio::test]
        async fn update_by_id_point_lookup_and_over_64_full_scan_and_unsigned_count() {
            let mut meta = Vec::new();
            let mut hist = Vec::new();
            for tid in 1..=70i64 {
                // Use an unsigned count exceeding i64::MAX on tid=1 to verify `as u64` reinterpretation.
                let count = if tid == 1 {
                    (u64::MAX - 7) as i64
                } else {
                    tid * 10
                };
                meta.push(StatsMetaRow {
                    table_id: tid,
                    count,
                    ..StatsMetaRow::default()
                });
                hist.push(StatsHistogramRow {
                    table_id: tid,
                    is_index: 0,
                    hist_id: 2,
                    // Negative tot_col_size on tid=2 must clamp to 0.
                    tot_col_size: if tid == 2 { -42 } else { tid * 100 },
                    ..StatsHistogramRow::default()
                });
                // Index histograms (is_index = 1) must be ignored.
                hist.push(StatsHistogramRow {
                    table_id: tid,
                    is_index: 1,
                    hist_id: 1,
                    tot_col_size: 9999,
                    ..StatsHistogramRow::default()
                });
            }

            // 1. <= 64 unique IDs (with duplicates): concurrent point lookups.
            let snap_small = Arc::new(MockSnapshot::new(meta.clone(), hist.clone()));
            let reader_small = MockReader {
                snap: Arc::clone(&snap_small),
            };
            let cache = StatsTableRowCache::new();
            cache
                .update_by_id(&reader_small, &[1, 2, 1, 3])
                .await
                .unwrap();
            assert_eq!(snap_small.meta_all_calls.load(Ordering::Relaxed), 0);
            assert_eq!(snap_small.hist_all_calls.load(Ordering::Relaxed), 0);
            assert_eq!(snap_small.meta_point_calls.load(Ordering::Relaxed), 3);
            assert_eq!(snap_small.hist_point_calls.load(Ordering::Relaxed), 3);
            assert_eq!(cache.get_table_rows(1), u64::MAX - 7);
            assert_eq!(cache.get_table_rows(2), 20);
            assert_eq!(
                cache.get_col_length(TableHistID {
                    table_id: 2,
                    hist_id: 2
                }),
                0
            );
            assert_eq!(
                cache.get_col_length(TableHistID {
                    table_id: 3,
                    hist_id: 2
                }),
                300
            );
            assert_eq!(
                cache.get_col_length(TableHistID {
                    table_id: 3,
                    hist_id: 1
                }),
                0
            );
            assert_eq!(cache.get_table_rows(4), 0);

            // 2. > 64 unique IDs (65 IDs: 6..=70): switches to full-scan + filter, preserves prior entries.
            let snap_large = Arc::new(MockSnapshot::new(meta, hist));
            let reader_large = MockReader {
                snap: Arc::clone(&snap_large),
            };
            let over_64_ids: Vec<i64> = (6..=70).collect();
            assert_eq!(over_64_ids.len(), 65);
            cache
                .update_by_id(&reader_large, &over_64_ids)
                .await
                .unwrap();
            assert_eq!(snap_large.meta_all_calls.load(Ordering::Relaxed), 1);
            assert_eq!(snap_large.hist_all_calls.load(Ordering::Relaxed), 1);
            assert_eq!(snap_large.meta_point_calls.load(Ordering::Relaxed), 0);
            assert_eq!(snap_large.hist_point_calls.load(Ordering::Relaxed), 0);
            // Requested IDs updated:
            assert_eq!(cache.get_table_rows(6), 60);
            assert_eq!(cache.get_table_rows(70), 700);
            assert_eq!(
                cache.get_col_length(TableHistID {
                    table_id: 70,
                    hist_id: 2
                }),
                7000
            );
            // Unrequested IDs (4, 5) not loaded:
            assert_eq!(cache.get_table_rows(4), 0);
            assert_eq!(cache.get_table_rows(5), 0);
            // Merge-only: previously cached tid=1 preserved:
            assert_eq!(cache.get_table_rows(1), u64::MAX - 7);
        }
    }
}
