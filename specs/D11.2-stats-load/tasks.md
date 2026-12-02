# D11.2 统计信息加载（tasks）

本块尚未开工，只有下面从其他块移交来的条目；开工时并入正式的任务列表。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D00.1）used-stats 记录：`StatementContext.GetUsedStatsInfo`、`StatementContext.RecordedStatsLoadStatusCnt`、`UsedStatsInfo.GetUsedInfo`、`UsedStatsInfo.Keys`、`UsedStatsInfo.RecordUsedInfo`、`UsedStatsInfo.Values`、`UsedStatsInfoForTable.FormatForExplain`、`UsedStatsInfoForTable.WriteToSlowLog`、`UsedStatsInfoForTable.collectFromColOrIdxStatus`、`UsedStatsInfoForTable.recordedColIdxCount`（已在 VS2-05 移植至 `crates/sessionctx/src/stmtctx.rs`）

## 从 VS1-29（D10.6 / D11.1 第 1 部分）移交

- [x] 统计缓存（`StatsCacheImpl`、`MapCache`、`LFU`、`Handle`、`InitStatsLite`/`InitStats` 与只读 `StatsStorageReader` KV 直读）：每张表一个不可变 `Arc<Table>` 快照，更新与淘汰均先复制再整体替换（VS2-06a，[spec.md](spec.md)）；`getStatsTable` / `getLatestVersionFromStatsTable` / `LoadTableStats` 接线（VS2-06b）
- [x] 同步统计加载（`syncload`、`CollectPredicateColumnsPoint`、`SyncWaitStatsLoadPoint`、`Domain` 统计循环与 2 线程 `ControlRuntime` 10,000 表容量测试，VS2-06b）
- [x] `asyncload.AsyncLoadHistogramNeededItems`：128 分片 `NeededStatsMap` 队列与 `LoadNeededHistograms` / `CleanFakeItemsForShowHistInFlights`（已在 VS2-06a 移植至 `crates/statistics/src/asyncload.rs` 与 `handle/storage_read.rs`，解除原 `neededStatsMap.Insert` 桩）
- [x] `recordUsedItemStatsStatus`（D10.6，`crates/planner/src/cardinality/trace.rs`）与 P1-1 的 used-stats 记录一起（已在 VS2-05 移植）
- [x] 淘汰：`HistColl.DropEvicted`、`Column` / `Index` 的 `DropUnnecessaryData`（在副本上调用，Go `lfu_cache.go:190`；已在 VS2-05 移植）

## 后续切片跟踪项（来自 VS2-06a `#648` / VS2-06b `#652` 评审）

- [x] **VS2-07 (`EXPLAIN` / used-stats 接线)**：`initStats`（`crates/planner/src/core/stats.rs`）已记录 `StmtCtx.GetUsedStatsInfo`（对齐 Go `pkg/planner/core/stats.go:525-533`），使 `EXPLAIN` 的 `stats:pseudo` / `stats:partial[...]` 与慢日志 `Stats:` 字段对齐 Go。（注：`load_table_stats` 在 Go 中仅由 `buildIndexUsageReporter` 在 `IndexUsageCollector != nil` 时调用，随 `SHOW INDEX USAGE` 一并接线。）
- [ ] **VS2-07 / 规模化性能准备**：
  - `init_stats_buckets_4_chunk` 按索引逐行克隆 `Table` 的 `O(buckets^2)` 拷贝优化为每表/每页批量合并再替换（`crates/statistics/src/handle/bootstrap.rs`）。
  - `stats_top_n` 热点读取可按需改用 `batch_get` 与按页快照/GC safepoint 边界检查。
  - `Lfu` 缓存统计对齐（非 `Put` 路径计数与衰减策略）与 `send_load_requests` 队列满时按批次并发入队（避免单语句 N 个缺失项在满队列时串行阻塞 N×timeout）。
- [ ] **VS2-08（Domain 切流与运维配置）**：
  - 将 `performance.stats-lease` 配置接线到 `Domain` 初始化（替代当前默认 3s 硬编码），并对齐 Go 负 lease / `None` lease 语义（仍创建 `StatsHandle` 与 `SubLoadWorker`，仅跳过 `loadStatsWorker`）。
  - 为 `init_stats` / `update` 循环接入 `exit_rx` 协作取消（对齐 Go `cancelFns`，避免停机等待 5s abort）。
