# D11.2 统计信息加载与缓存（spec）

状态：第 1 部分（VS2-06a）与第 2 部分（VS2-06b：同步统计加载、优化器收集/等待点、`Domain` 后台统计循环与 `getStatsTable`/`getLatestVersionFromStatsTable`/`LoadTableStats` 接线）已完成实现（2026-12-02）。块：D11.2（ROADMAP P3），crate `tidb-statistics`（N0 rank 10）、`tidb-domain`（N0 rank 12）与 `tidb-planner`（N0 rank 13）。相关：[VS2 计划](../VS2-sysbench-readonly/plan.md) §3.2、§4.3、§6.1、§6.2、§9.2；[D11.1 spec](../D11.1-statistics/spec.md)；[N0](../exceptions/N0-crate-layering/spec.md)；[N13](../exceptions/N13-shared-metadata/spec.md)（共享元数据不可变规则）。

引用：Go TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/`。

## 1. 范围

Go 范围：`pkg/statistics/asyncload/`、`pkg/statistics/handle/`（不含只写/GC/导入导出路径 `autoanalyze`、`ddl`、`globalstats`、`history`、`lockstats`、`usage` 与 `storage/{save,update,gc,json}.go`）。其中 `storage/read.go` 全部 22 个函数与 `storage/stats_read_writer.go` 中的 4 个只读包装方法在 tracker 中由 `X` 改归 `D11.2`（VS2 计划 §3.2）。

### 1.1 第 1 部分（VS2-06a，本 PR）

覆盖 VS2 `functions.tsv` 中 `VS2-06a` 的全部 **174 个待移植函数 + 2 个不移植标注**（`GetMaxTidRecordForTest`、`NewStatsCacheImplForTest` 仅测试辅助，合计 2,874 行 Go 函数体）：

| Go 文件 | Rust 文件 | 内容 |
|---|---|---|
| `statistics/asyncload/async_load.go` | `crates/statistics/src/asyncload.rs` | 128 分片 `NeededStatsMap` 与全局 `AsyncLoadHistogramNeededItems` 队列（解除原 `neededStatsMap.Insert` 桩） |
| `statistics/handle/cache/internal/mapcache/map_cache.go` | `crates/statistics/src/handle/cache/mapcache.rs` | `MapCache`（COW 模式下使用的无容量限制映射缓存） |
| `statistics/handle/cache/internal/lfu/key_set.go`, `key_set_shard.go`, `lfu_cache.go` | `crates/statistics/src/handle/cache/lfu.rs` | 256 分片 `KeySetShard` 与有容量配额的 `LFU` 缓存（按副本调用 `DropEvicted`，遵守 N13） |
| `statistics/handle/cache/internal/metrics/metrics.go` | `crates/statistics/src/handle/cache/metrics.rs` | 统计缓存 Prometheus 指标（`tidb_statistics_stats_cache_op`、`tidb_statistics_stats_cache_val`） |
| `statistics/handle/cache/statscacheinner.go`, `statscache.go` | `crates/statistics/src/handle/cache/mod.rs` | `StatsCache` 包装、`StatsCacheImpl`（原子切换、批量更新 `cacheOfBatchUpdate`、`Update` 增量刷新、`UpdateStatsHealthyMetrics`） |
| `statistics/handle/logutil/logutil.go` | `crates/statistics/src/handle/logutil.rs` | 统计专用日志辅助（带 `"category" => "stats"` 与采样限流） |
| `statistics/handle/metrics/metrics.go` | `crates/statistics/src/handle/metrics.rs` | 健康度分桶配置与指标（`tidb_statistics_stats_healthy`、`tidb_statistics_historical_stats`、`tidb_statistics_stats_delta_load_duration_seconds`） |
| `statistics/handle/util/lease_getter.go`, `table_info.go` | `crates/statistics/src/handle/util.rs` | `LeaseGetter`（原子 `Duration`）与 `TableInfoGetter`（直接支持 `InfoSchemaV2` 普通表与分区表查找） |
| `statistics/handle/storage/read.go`, `stats_read_writer.go` | `crates/statistics/src/handle/storage_read.rs` | 只读存储解码、装配与 `StatsStorageReader` 倒置异步 trait（`TableStatsFromStorage`、`HistogramFromStorageWithPriority`、`CMSketchAndTopNFromStorageWithHighPriority`、`FMSketchFromStorage`、`ExtendedStatsFromStorage`、`LoadNeededHistograms`、`convertBoundFromBlob` 等） |
| `statistics/handle/bootstrap.go` | `crates/statistics/src/handle/bootstrap.rs` | `Handle.InitStatsLite`、`Handle.InitStats`、单快照分页并发加载（有界并发）与全量/轻量化分阶段装配 |
| `statistics/handle/handle.go` | `crates/statistics/src/handle/mod.rs` | `Handle`（`NewHandle`、`GetPhysicalTableStats`、`GetNonPseudoPhysicalTableStats`、`isSystemTable`、`Clear`、`Close`；写路径 `FlushStats`/`StartWorker` 保持只读边界桩） |
| `tidb-domain` 直读实现（glue，L2 承载） | `crates/domain/src/stats_kv.rs` | `DomainStatsStorageReader`：基于 `tidb-infoschema` 实时 `TableInfo` + `tidb-tablecodec::rowcodec` + `Storage::get_snapshot` 实现 `StatsStorageReader`，支持单次加载单快照、聚簇/非聚簇双布局与 `idx_ver` 范围扫描 |

### 1.2 第 2 部分（VS2-06b）与边界

覆盖 VS2 `functions.tsv` 中 `VS2-06b` 的全部 **32 个待移植函数 + 1 个不移植标注**（`CollectPredicateColumnsPoint.expandStatsNeededColumnsForStaticPruning` 标 `EXC.B1`，合计 1,097 行 Go 函数体，跨 D11.2 16 个、D09.13 8+1 个、D06.5 8 个）：

| Go 文件 | Rust 文件 | 内容 |
|---|---|---|
| `statistics/handle/syncload/stats_syncload.go` | `crates/statistics/src/handle/syncload.rs` | 14 个同步加载函数：`GetSyncLoadConcurrencyByCPU`、`NewStatsSyncLoad`、`SendLoadRequests`（单飞去重）、`SyncWaitStatsLoad`（含 drop guard 清理与超时指标）、`removeHistLoadedColumns`、`AppendNeededItem`、`SubLoadWorker`、`HandleOneTask`、`isVaildForRetry`、`handleOneItemTask`、`readStatsForOneItem`、`drainColTask`（优先队列 + 超时降级）、`writeToTimeoutChan`、`updateCachedItem`（N13 写时复制） |
| `planner/core/logical_plan_builder.go` | `crates/planner/src/core/logical_plan_builder.rs` | `getLatestVersionFromStatsTable`（接入 `NewPlanCacheKey` 驱动 `tidb_plan_cache_invalidation_on_fresh_stats`）与 `getStatsTable`（解除无句柄简化，完整接入 `OptObjectiveDeterminate`、空表/过期/未初始化伪统计与指标；无 `StatsHandle` 时保持伪统计兼容） |
| `planner/core/rule_collect_plan_stats.go`、`optimizer.go` | `crates/planner/src/core/rule_collect_plan_stats.rs`、`optimizer.rs` | 8 个规则与辅助函数：`CollectPredicateColumnsPoint.markAtLeastOneFullStatsLoadForEachTable`、`CollectDependingVirtualCols`、`collectSyncIndices`、`collectHistNeededItems`、`RequestLoadStats`、`SyncWaitStatsLoad`、`SyncWaitStatsLoadPoint.{Name,Optimize}`（移除 `optimizer.rs` 中 `StatsLoadPoint` / `SYNC_WAIT_STATS_LOAD_POINT` 桩；`expandStatsNeededColumnsForStaticPruning` 标 `EXC.B1`） |
| `planner/core/stats.go`、`physical_plans.go`、`point_get_plan.go` | 同路径 `.rs` | 接通 `loadTableStats` 与 `PhysicalTableReader`/`PhysicalIndexReader`/`PhysicalIndexLookUpReader`/`PointGetPlan` 的 `LoadTableStats`（移除 4 处 `blocked-by:D10.2` 桩） |
| `domain/domain.go` | `crates/domain/src/domain.rs` | 8 个统计句柄与后台循环方法：`StatsHandle`、`CreateStatsHandle`、`LoadAndUpdateStatsLoop`、`UpdateTableStatsLoop`、`StartLoadStatsSubWorkers`、`initStats`、`loadStatsWorker`、`asyncLoadHistogram`；在 `Domain::start` 中接入 2 线程 `ControlRuntime`，在 `Domain::close` 中有序退出并关闭 `StatsHandle` |

- **不移植写路径（`X`）**：`FlushStats`（`DumpStatsDeltaToKV`）、`StartWorker`（`StatsUsage.StartWorker`）、`StatsMetaCountAndModifyCountForUpdate` 的 `FOR UPDATE` 加锁读、内部 SQL 会话池 `SysSessionPool`，以及 `Domain.UpdateTableStatsLoop` 中的 `statsOwner` 选举、`deltaUpdateTickerWorker`、`dumpColStatsUsageWorker`、`gcStatsWorker`、`autoAnalyzeWorker`、`analyzeJobsCleanupWorker`、`indexUsageWorker`（只读节点按 N11 §4.1 委托给集群中的 Go TiDB）。

## 2. 承载方式与关键工程契约（L2）

### 2.1 N0 接口倒置（`StatsStorageReader`）

`tidb-statistics` 位于 N0 rank 10，`tidb-store` 位于 rank 11，`tidb-domain` 位于 rank 12。为避免向上依赖执行器或内部 SQL 会话池，在 `crates/statistics/src/handle/storage_read.rs` 定义两个只读异步 trait：

- `StatsStorageReader`：提供 `open_snapshot(snapshot_ts: Option<u64>) -> Result<Arc<dyn StatsReadSnapshot>, Error>`，在每次加载入口获取单张只读快照句柄；
- `StatsReadSnapshot`：基于**同一张 KV 快照**提供对 6 张 `mysql.stats_*` 系统表的类型化只读查询方法（`read_stats_meta_all`、`read_stats_meta_since`、`read_stats_meta_by_table_id`、`read_stats_histograms_all`、`read_stats_histograms_by_table_id`、`read_stats_histogram_meta`、`read_stats_buckets_for_indexes`、`read_stats_buckets`、`read_stats_top_n_for_indexes`、`read_stats_top_n`、`read_stats_fm_sketch_all`、`read_stats_fm_sketch`、`read_stats_extended`）。

### 2.2 `DomainStatsStorageReader` 三项直读工程契约（VS2 计划 §4.3）

1. **单次加载单快照一致性（Single Snapshot TS per Load）**：
   - `InitStatsLite`、`InitStats`（含所有并发分页任务）、`StatsCacheImpl.Update`（含本轮内触发的 `TableStatsFromStorage`）、`LoadNeededHistograms`（含全部待加载列/索引）和 `ReloadExtendedStatistics` 在入口处调用一次 `open_snapshot(None)`（即向 `store.current_version(GlobalTxnScope)` 申请一次 TSO 并创建一张 `Arc<dyn Snapshot>`），整个加载过程中所有 6 张系统表与全部分页任务共用该 `Snapshot`，绝不跨表重取 TSO。
   - 若调用方显式传入非零 `snapshot`（如 `TableStatsFromStorage` / `StatsMetaByTableIDFromStorage`），则以 `Version(snapshot)` 打开该时间戳快照。
2. **跟随实时 `TableInfo` 兼容聚簇与非聚簇布局，且增量刷新必走 `idx_ver` 索引**：
   - 每次扫描系统表前从实时 `InfoSchemaV2`（经 `InfoCache::get_latest()`）查表并读取 `TableInfo`（`pk_is_handle`、`is_common_handle`、各列 `ColumnInfo` 与各索引 `IndexInfo`）。
   - **聚簇布局（v8.5.8 全新引导）**：
     - `mysql.stats_meta`：`PRIMARY KEY (table_id) CLUSTERED`（整型句柄 `pk_is_handle && !is_common_handle`），按 `table_id` 点查直接 `snap.get` 构造记录键；增量 `WHERE version > last_version` 走 `idx_ver` 索引范围扫描 + 按 handle 回表。
     - `mysql.stats_histograms` / `mysql.stats_buckets` / `mysql.stats_fm_sketch`：复合聚簇主键（`is_common_handle == true`），按 `(table_id[, is_index[, hist_id]])` 前缀构造 common-handle 范围扫描；分页 `table_id >= start AND table_id < end` 直接按 common-handle 范围扫描，无需全表扫。
   - **非聚簇布局（历史版本升级集群）**：
     - 表无聚簇主键（使用隐式 `_tidb_rowid` 记录键）时，优先利用 `TableInfo` 上的主/唯一/普通索引（如 `PRIMARY`、`tbl`、`idx_ver`、`idx_1`）经 `encode_index_seek_key` 构造索引范围，通过 `cut_index_key_new` / `decode_index_handle` 提取 rowid 后按记录键回表解码；若某测试表未建对应索引则回退到记录前缀扫描并按条件过滤。
   - **`idx_ver` 强制范围扫描**：`mysql.stats_meta` 的 `read_stats_meta_since(last_version, filter_table_ids)` 在表存在 `idx_ver` 索引时，构造 `encode_index_seek_key(tbl.id, idx_ver.id, encoded(last_version)).prefix_next()` 到 `idx_ver` 末尾的严格范围扫描，从索引键/值解出主键 handle（聚簇整型句柄或非聚簇 `_tidb_rowid`）并按需过滤/回表，最后按 `version` 升序返回；绝不对 `mysql.stats_meta` 执行全表扫描。
3. **2 线程 `ControlRuntime` 有界并发与协作让出**：
   - `InitStats` 并发分页（`initStatsHistogramsConcurrency`、`initStatsTopNConcurrency`、`initStatsBucketsConcurrency`）使用有界并发信号量（默认上限 4，且不超过配置并发度），且每个扫描迭代批次与分页任务之间显式调用 `tokio::task::yield_now().await`，避免在仅 2 线程的 `ControlRuntime` 上长时间占用 worker 线程而饿死 50ms `mdl_check_loop` 或 `/health` 探针。

## 3. N13 共享不可变快照规则

- `Table`、`HistColl`、`Column`、`Index`、`Histogram`、`TopN`、`CMSketch`、`FMSketch`、`ColAndIdxExistenceMap`、`ExtendedStatsColl` 继续保持零内部可变性；缓存与异步队列中存放的所有表统计均为不可变 `Arc<Table>`。
- `InitStatsLite`、`InitStats`、`StatsCacheImpl.Update`、`LoadNeededHistograms`、`ReloadExtendedStatistics` 在修改表统计前一律先经 `Table::copy()` 或 `Table::shallow_copy()` 构造新副本，完成后整体替换缓存项。
- `LFU` 容量淘汰（`dropMemory`）对被淘汰的表统计先 `Table::copy()` 再在副本上调用 `DropEvicted()`，将裁剪后的新 `Arc<Table>` 放回 `resultKeySet`，确保并发持有旧 `Arc<Table>` 的查询完全不受影响。
- 缓存容器与队列自身的并发原语（`RwLock`、`Mutex`、`Atomic*`）位于 `crates/statistics/src/asyncload.rs` 与 `crates/statistics/src/handle/`，不出现在任何共享元数据值类型字段中，并逐行标注 `// N13-allow: <reason>`，满足 `scripts/check_model_mutability.py`。

## 4. 与 Go 的差异（均已在代码中标注）

1. **内部 SQL 池替换为 `StatsStorageReader` 只读 KV 直读（`L2`，VS2 计划 §4.3 / §9.2 #4）**：
   - `pkg/statistics/handle/bootstrap.go`、`pkg/statistics/handle/cache/statscache.go`、`pkg/statistics/handle/storage/read.go`、`pkg/statistics/handle/storage/stats_read_writer.go` 中 Go 经 `SysSessionPool` 执行 `SELECT` 的位置改为通过 `StatsStorageReader` 打开单次只读 `StatsReadSnapshot` 读取。`genInitStatsHistogramsSQL` / `genInitStatsTopNSQLForIndexes` / `genInitStatsBucketsSQLForIndexes` 仍忠实保留以便与 Go SQL 形态对齐与测试验证。
2. **LFU 主缓存实现（`L2`，`lfu_cache.go`）**：
   - Go 依赖第三方 `dgraph-io/ristretto`（带后台异步缓冲队列与 4-bit Count-Min 频率草图）。Rust 在 `crates/statistics/src/handle/cache/lfu.rs` 实现同语义的频率感知有界主缓存（同步应用写入并维护访问计数、按容量淘汰最不常用项，触发 `onEvict` / `onReject` / `onExit` 回调并执行副本 `DropEvicted`），无 `ristretto` 的异步写入延迟窗口，`WaitForAsyncUpdates` 为同步无操作。保留 256 分片 `keySetShard` 以保留已淘汰表的骨架元数据。
3. **`StatsMetaCountAndModifyCountForUpdate`（`storage/read.go:57`）**：
   - 只读节点禁止执行 `SELECT ... FOR UPDATE` 加锁读，调用 `for_update = true` 时返回 `tidb_base::blocked("X", ...)`。
4. **`Handle.FlushStats` 与 `Handle.StartWorker`（`handle.go:329,336`）**：
   - 写路径统计回写（`DumpStatsDeltaToKV`）与统计使用上报收集器（`StatsUsage`）属 `X` / 后续范围，只读节点记录边界桩并在 `FlushStats` 返回/记录无写操作。
5. **`Handle.isSystemTable`（`handle.go:283`）**：
   - Go 通过 `SPool().Get()` 取会话再取 `InfoSchema`；Rust 直接读取 `Handle` 持有的 `InfoSchema` 提供者（或传入的 `InfoSchemaV2`），逻辑与 `autoid.IsMemSchemaID`、`systemDBIDCache` 及 `filter.IsSystemSchema` 完全一致。
6. **Panic 守卫与结构化日志（`CLAUDE.md` 规则 12）**：
   - Go 的 `defer recover()`（`lfu_cache.go:158,168,211`、`bootstrap.go:174`、`stats_syncload.go:265,310`、`domain.go:2651,2676,2709`）全部使用 `tidb_base::panic_guard::catch_unwind_capture` / `catch_unwind_future`，日志全部经 `tidb_base::log_*!` 输出，字段名与消息字面量与 Go 对齐。
7. **同步加载单飞去重与跨运行时等待（`L2`，`stats_syncload.go:67,86,509`）**：
   - Go 使用包级 `singleflight.Group` 并在 `DoChan` 内为每个去重键启动协程；Rust 在 `StatsSyncLoad` 实例内维护带超时的 `SyncLoadSingleFlight`（避免并行单元测试跨实例串扰，生产环境单 `Domain` 单 `Handle` 语义完全等价），并通过有界双队列（`NeededItemsCh` / `TimeoutItemsCh`）与 `StatsLoadWaiter`（`Mutex + Condvar`）连接同步规划器线程（`ExecPool`）与异步 `SubLoadWorker`（2 线程 `ControlRuntime`），任务丢弃或 `Domain::close` 时通过 `Drop` 自动释放单飞键与唤醒等待者。
8. **`Domain` 统计循环只读裁剪（`L2`，`domain.go:2516-2737`）**：
   - `Domain::update_table_stats_loop` 仅启动只读的 `loadStatsWorker`（先 `initStats` 再按 `statsLease` 周期调 `StatsHandle::update`）与 `asyncLoadHistogram`（等待 `InitStatsDone` 后周期调 `LoadNeededHistograms`），不参与 `statsOwner` 竞选、不启动写路径 worker；`Domain::start` 自动启动 `LoadAndUpdateStatsLoop` 并在 `Domain::close` 统一回收。

9. **`SyncWaitStatsLoad` 对未送达的项报错（`go-fix`，上游 release-8.5 提交 `84ed2e3a8b`，上游 issue `67629`，裁定 R100（待负责人批准，tidb-rs#1268），宪章第一条 2 与第九条 1(a)）**：
   - Go v8.5.8 `statsSyncLoad.SyncWaitStatsLoad`（`stats_syncload.go:134-182`）只在自身计时器先触发时返回 `sync load stats timeout`；若各结果通道都先送达（例如单飞请求在没有 worker 取走前就超时，送达 `sync load took too long to return`），但仍有请求项不在结果中，则落到 `:181` 的 `return nil`：调用方 `SyncWaitStatsLoad`（`rule_collect_plan_stats.go:368-386`）不设置 `IsSyncStatsFailed`，不追加 warning、不跳过计划缓存（`tidb_stats_load_pseudo_timeout = ON`），也不返回错误（`OFF`），`SyncLoadTimeoutCounter` 不计数。
   - tidb-rs 按上游修复：此时 `SyncLoadTimeoutCounter` 加 1 并返回 `sync load stats failed: some requested items are not loaded in time`；调用方不变（与上游一致）。Rust 中组截止时间不晚于语句截止时间时由组截止时间确定性地胜出（`StatsLoadWaiter::wait_until`），不修复时这类语句总是静默继续。测试：`crates/statistics/tests/stats_handle_unit.rs::syncload_failed_result_before_timer_reports_error`（移植上游 `TestSyncWaitStatsLoadWithFailedResultBeforeTimer`）、`syncload_retry_timeout_and_drop_guard_cleanup` 第 1a 步、`crates/planner/tests/stats_syncload.rs` 第 2a 步。

## 5. 测试

- `crates/statistics` 单元测试：
  - `asyncload`：`NeededStatsMap` 128 分片插入（`full_load` 单调升级）、删除、计数与 `AllItems`；
  - `cache`：`MapCache` COW 拷贝与内存记账、`LFU` 容量配额淘汰（验证副本 `DropEvicted` 不修改外部持有的旧 `Arc<Table>`，N13 断言）、`SetCapacity` 动态缩容淘汰、`StatsCacheImpl` 批量更新/版本推进/健康度分桶指标；
  - `storage_read` & `bootstrap` & `handle`：mock `StatsStorageReader` 覆盖 `InitStatsLite`、`InitStats`（顺序与并发分页）、`StatsCacheImpl.Update`（含跳过未变表、仅更新计数 `ShallowCopy`、重读直方图/桶/TopN/CMSketch/FMSketch/ExtendedStats）、`LoadNeededHistograms`（列与索引、`full_load` 真/假、未分析列空占位、`CleanFakeItemsForShowHistInFlights`）、`convertBoundFromBlob`（含 `BIT` 与字符串/整数/日期类型）、`isSystemTable` 与 `GetPhysicalTableStats` 伪表缓存规则。
- `crates/domain` mock KV 快照测试（`crates/domain/src/stats_kv.rs`）：
  - 构造内存 `Storage` / `Snapshot` 与真实 `rowcodec` / `tablecodec` 编码的 6 张 `mysql.stats_*` 表：
  - **单快照一致性**：在 `InitStatsLite`、`InitStats`、`StatsCacheImpl.Update`、`LoadNeededHistograms` 期间并发推进 store 最新版本并写入新版数据，断言整个加载全程只申请 1 次 `current_version`，6 张表与全部分页任务读到同一 snapshot ts，无撕裂状态；
  - **双表布局等价性**：同时构造 v8.5.8 聚簇布局（`PKIsHandle` / `IsCommonHandle`）与历史升级非聚簇布局（`_tidb_rowid` + `PRIMARY`/`tbl`/`idx_ver`/`idx_1` 索引），验证两种布局读出的 `statistics::Table` 逐字段完全等价；
  - **`idx_ver` 增量索引扫描**：记录 mock `Snapshot` 的每次 `iter(start, end)` 与 `get(key)` 范围，显式断言 `StatsCacheImpl.Update` 仅扫描 `idx_ver` 索引中 `> last_version` 区间并按需回表，**零次**全表扫描 `mysql.stats_meta` 记录前缀；
  - **2 线程 `ControlRuntime` 有界并发与 10,000 表容量测试**：在 2 线程 `ControlRuntime` 上构造 10,000 张表（每表含 `stats_meta` + 列直方图/TopN/桶 + 二级索引直方图/TopN/桶），与 50ms MDL/health 心跳并发执行 `InitStatsLite` 与全量并发 `InitStats`（`max_concurrency=4`），验证单快照、无饿死并输出实测耗时/RSS/最大心跳延迟。
  - **`Domain` 统计循环测试**：在聚簇与非聚簇双布局下验证 `LoadAndUpdateStatsLoop` → `InitStatsLite` → `SubLoadWorker` 同步加载 → `loadStatsWorker` 经 `idx_ver` 增量刷新 → `Domain::close` 优雅退出。
- `crates/planner` 端到端集成测试（`crates/planner/tests/stats_syncload.rs`）：
  - 冷启动 `InitStatsLite` 后首条 `SELECT c FROM sbtest1 WHERE k = 42` 经 `CollectPredicateColumnsPoint` → `RequestLoadStats` → `SubLoadWorker` → `SyncWaitStatsLoadPoint` 加载真实直方图与 TopN，使 `estRows` 命中真实 TopN（聚簇与非聚簇双布局）；
  - 模拟 `ANALYZE` 推进 `mysql.stats_meta.version`（`idx_ver` 增量扫）→ `getLatestVersionFromStatsTable` 推进 → `tidb_plan_cache_invalidation_on_fresh_stats` 自动使旧缓存失效并重新缓存（聚簇与非聚簇双布局）；
  - `CollectDependingVirtualCols`、`SyncWaitStatsLoad` 超时与 `StatsLoadPseudoTimeout` 开/关行为、`LoadTableStats` 写入 `UsedStatsInfo`。
