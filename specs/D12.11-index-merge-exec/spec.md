# D12.11 IndexMergeReader 执行器（`IndexMergeReaderExecutor`）：spec

状态：规范评审中（Wave 2 执行器部分，切片 `IM2`）。块：`D12.11`（53 个 Go 函数：`pkg/executor/index_merge_reader.go` 51 个 + `pkg/executor/builder.go` 2 个）；主要 crate `tidb-executor`（N0 rank 14），配套对比接入 `tidb-server`（N0 rank 16，`shadow_compare.rs`）。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/executor/`，另有说明的除外。

相关：`CLAUDE.md` 规则 9（物理计划只读共享）、规则 14（重算子拆同步 `*Core` + 并发/异步外壳）；[N3 / A1 spec](../exceptions/N3-A1-concurrency-memory/spec.md)（取消、内存记账、Drop 清理）；[D10.7 spec](../D10.7-index-merge/spec.md)（前置规划器与 `PhysicalIndexMergeReader`）；[D12.1 spec](../D12.1-read-executors/spec.md)（`TableReaderExecutor`、`IndexLookUpExecutor`、`DataReaderBuilder::build_table_reader_from_handles`、`SortedSelectResults`）；[D12.10 spec](../D12.10-apply/spec.md)（`EvalState` 关联列传播）。

---

## 1. Go 函数清单与职责（53 个）

| Go 文件 | 函数组 | 数量 | 职责 |
|---|---|---|---|
| `builder.go:4419, 4528` | `buildNoRangeIndexMergeReader`、`executorBuilder.buildIndexMergeReader` | 2 | 执行前边界守卫（静态分区/全局索引/缓存表/`ByItems` 列校验）、逐条构建 partial index/table `DAGRequest`、构建最终回表 `DAGRequest`、调用 `partition_pruning_exec` 准备动态分区列表、计算 `partialNetDataSizes` |
| `index_merge_reader.go:168-660, 820-976, 1734` | `IndexMergeReaderExecutor.{Table, Open, rebuildRangeForCorCol, buildPartialWorkerKVRanges, startWorkers, waitPartialWorkersAndCloseFetchChan, startIndexMergeProcessWorker, startPartialIndexWorker, startPartialTableWorker, initRuntimeStats, getPartitalPlanID, getTablePlanRootID, startIndexMergeTableScanWorker, buildFinalTableReader, Next, getResultTask, Close}` + `handleWorkerPanic` + `syncErr` | 19 | 生命周期、关联列范围与 DAG 重建、按分区展开 KV ranges、四类 worker 编排、有序结果消费与关闭清理 |
| `index_merge_reader.go:681-819` | `partialTableWorker.{needPartitionHandle, fetchHandles, getRetTpsForTableScan, extractTaskHandles, buildTableTask}` | 5 | 以 `TableReaderExecutor` 扫部分表路径并产出 handle 任务 |
| `index_merge_reader.go:1759-1925` | `partialIndexWorker.{needPartitionHandle, fetchHandles, getRetTpsForIndexScan, extractTaskHandles, buildTableTask}` | 5 | 通过 DistSQL `RequestBuilder` 扫部分索引路径、多分区有序合并（`SortedSelectResults`）并产出 handle 任务 |
| `index_merge_reader.go:1024-1733` | `handleHeap.{Len, Less, Swap, Push, Pop}`、`indexMergeProcessWorker.{NewHandleHeap, pruneTableWorkerTaskIdxRows, fetchLoopUnionWithOrderBy, fetchLoopUnion, fetchLoopIntersectionWithOrderBy, fetchLoopIntersection}`、`pushedLimitCountingDown`、`intersectionCollectWorker.doIntersectionLimitAndDispatch`、`intersectionProcessWorker.{consumeMemDelta, doIntersectionPerPartition}` | 15 | Union 去重（无序 / 保序堆归并）、Intersection 按分区并行计数交集、`PushedLimit` 计数裁剪与内存追踪；注：`fetchLoopIntersectionWithOrderBy`（`1569-1572`）在 Go v8.5.8 中为空体 `// todo`，且 `startIndexMergeProcessWorker`（`361-365`）对 `isIntersection && keepOrder` 直接 `panic`，Rust 对该不可达组合返回显式内部错误 |
| `index_merge_reader.go:1929-2065` | `indexMergeTableScanWorker.{pickAndExecTask, handleTableScanWorkerPanic, executeTask}` | 3 | 并发回表取行（复用 `DataReaderBuilder::build_table_reader_from_handles`）、`keep_order` 按 `index_order` 重排与行完整性校验 |
| `index_merge_reader.go:2067-2106` | `IndexMergeRuntimeStat.{String, Clone, Merge, Tp}` | 4 | `EXPLAIN ANALYZE` 统计（`TpIndexMergeRunTimeStats = 13`） |

> 范围外（写路径 `X`）：`mem_reader.go` 的 `buildMemIndexMergeReader` / `memIndexMergeReader.*` 与 `UnionScanExec` 分支不在只读节点范围内。

---

## 2. Rule 14 架构切分：同步 `*Core` + 异步 Worker 外壳

遵循 `CLAUDE.md` 规则 14 与既有 `index_lookup_join_core.rs` / `apply_join_core.rs` 范式，将全部确定性状态机下沉至纯同步模块，零 Tokio/网络依赖，便于全边界单测与 `govec` 直接驱动。

### 2.1 纯同步核心（`crates/executor/src/index_merge_core.rs`）

1. **`ExtractHandlesCore`**：
   - 统一封装 `partialIndexWorker` 与 `partialTableWorker` 的 handle 提取、批大小倍增（`batch_size = min(batch_size * 2, max_batch_size)`，初值按 `calculate_batch_size` / `min(max_chunk_size, index_lookup_size)`）、`pushed_limit` 扫描键上限（`offset + count`）与保序行（`idx_rows`）收集；
   - 按 `need_partition_handle` 选择 `build_handle_from_index_row` 或 `build_partition_handle_from_index_row`（复用 `handle_cols.rs` 已有实现）。
2. **`UnionProcessCore`**（对应 `fetchLoopUnion` + `pushedLimitCountingDown`）：
   - 持有 `HandleMap<bool>` 去重；动态分区模式下自动包装 `Handle::Partition(pid, h)` 确保跨分区不误碰撞；
   - 应用 `pushed_limit_counting_down`（先扣 `offset`，再扣 `count`，归零即停止发射任务）。
3. **`OrderByUnionCore`**（对应 `handleHeap` + `fetchLoopUnionWithOrderBy` + `pruneTableWorkerTaskIdxRows`）：
   - 维护带 `ByItems` 比较器（`CompareFunc`）的二叉堆（有 `required_cnt` 时为大顶堆，堆顶保存当前保留集合中的最差项以便 O(log K) 淘汰；无界时按顺序归并）与 `HandleMap<bool>` 去重、按 `IndexLookupSize` 切分带 `index_order: HandleMap<usize>` 的回表任务；
   - **修复 Go v8.5.8 静默丢行 Bug（`dulao5/tidb-rs#988`，见 §5.1 与 §5.4）**：预分配容量保持上限 `pre_alloc = required_cnt.min(1024)`，堆逻辑上限 `required_cnt` 保持真实的 `offset.saturating_add(count)`，并将堆内存记账至 reader 的 `MemoryTracker`（使 `tidb_mem_quota_query` 生效）。
4. **`IntersectionShardCore` & `IntersectionLimitCore`**（对应 `intersectionProcessWorker` + `intersectionCollectWorker`）：
   - 按分区维护 `MemAwareHandleMap<i64>`（记录内存增量经 `consume_mem_delta` 上报 `MemoryTracker`），统计每个 handle 在各 partial worker 中的出现次数；当 `count == partial_cnt` 时凑满 `IndexLookupSize` 批量发射回表任务；
   - 有 `pushed_limit` 时由 `IntersectionLimitCore` 汇总各分区输出并执行 `pushed_limit_counting_down`。
5. **`TableTaskReorderCore`**（对应 `executeTask` 尾部重排与校验）：
   - `keep_order == true` 时通过 `handle_cols.build_handle(row)`（动态分区模式下再读 `ExtraPhysTblID` 列组装 `Handle::Partition`）查 `task.index_order` 重排 `task.rows`；
   - 当 `table_plans.len() == 1`（无回表 `Selection` / `Limit` / `TopN`）时校验 `task.rows.len() == task.handles.len()`，防止数据/索引不一致漏检。
6. **`IndexMergeRuntimeStat`**（`crates/execdetails/src/execdetails.rs` 或 `crates/executor/src/index_merge_core.rs` 接入 `RuntimeStatsColl`）：
   - `tp() -> TpIndexMergeRunTimeStats (13)`；
   - `to_string()` 输出与 Go v8.5.8 实机格式一致：`index_task:{fetch_handle:<dur>, merge:<dur>}, table_task:{num:<n>, concurrency:<c>, fetch_row:<dur>, wait_time:<dur>}`；
   - `merge()` 与 Go v8.5.8 L1 对齐（保留 `self.wait_time += self.wait_time` 并附 `// go-bug:` 注释，见 §5.2，不改动 `EXPLAIN ANALYZE` 输出语义）。

### 2.2 异步外壳（`crates/executor/src/index_merge.rs`）与 Builder（`crates/executor/src/builder.rs`）

1. **`builder.rs` 接入与状态回滚**：
   - 在 `ExecutorBuilder::build_executor`（`crates/executor/src/builder.rs:282, 592`）分派 `PhysicalKind::IndexMergeReader`；
   - 镜像 `build_index_look_up_reader`（`builder.rs:3079-3138`）：在修改 `self.ti.use_index_merge` / `use_table_look_up` 与 `stmt_ctx.index_names` / `table_ids` / `is_tikv` **之前**执行全部 pre-Open 边界守卫——静态分区（`ts.is_partition().0` 或任一 partial scan `is_partition().0` -> `blocked("D06.4", ...)`）、全局索引（`check_no_global_index` -> `blocked("D09.12", ...)`）、缓存表（`ts.table.table_cache_status_type != Disable` -> `blocked("D06.4", ...)`）与 `assert_by_items_are_columns`（`builder.go:4534, 4550, 4558`）；若 `build_no_range_index_merge_reader` 返回 `Err`，回滚上述状态字段；
   - `build_no_range_index_merge_reader`：
     - 调用 `b.valid_can_read_temporary_or_cache_table(&ts.table)`；
     - 遍历 `v.partial_plans_flat`：
       - `PhysicalIndexScan`：`build_index_req(sctx, &is.index.columns, ts.handle_cols.num_cols(), plans)`；
       - `PhysicalTableScan`：`build_table_req(b, sctx, partial_ts.columns.len(), plans)`（注意取 `partial_ts.columns.len()` 而非 `v.schema().columns.len()`）；
     - 最终回表请求：`build_table_req(b, sctx, v.schema().columns.len(), &v.table_plans)`；
     - 计算 `partial_net_data_sizes`（调用 `v.get_partial_reader_net_data_size_with_vars(sctx.vars)`）；
     - 注：与 `build_index_look_up_reader`（`builder.rs:3045`）一致，不调用未移植的 `D14.1` `ExecutorCounterIndexMergeReaderExecutor.Inc()`。
   - `build_index_merge_reader`：
     - 若 `use_dynamic_partition_prune() && !ts.is_partition().0 && ts.table.get_partition_info().is_some()`，调用 `partition_pruning_exec(sctx, pt, v.plan_part_info.as_deref())` 填充 `partition_table_mode = true` 与 `pruned_partitions`。
2. **Coprocessor 线协议与 `EvalState` 传播**：
   - **关联列求值与无共享可变 `DAGRequest`**：
     - 完整覆盖 3 条关联列路径：`cor_col_in_access`（`rebuild_range_for_cor_col`）、`is_cor_col_in_table_filter`（`index_merge_reader.go:175-180`，在 `Open` 按 `ctx.eval_state` 重建局部 `table_dag_pb`）以及 `is_cor_col_in_partial_filters`（`index_merge_reader.go:580-586`，在各 partial worker 内按 `ctx.eval_state` 构造局部 `dag_pb`），绝不跨线程原地修改共享 `e.dag_pbs`。
   - **Partial index worker**：
     - 通过 `RequestBuilder` 构造 `kv::Request`：`StoreType::TiKV`、`keep_order`、`desc`、`paging`（`min/max_paging_size = max(existing, batch_size)`）、`new_closest_read_adjuster`、`KeyRanges`（按 `KvRangesWithPhysicalTblID` 展开并排序）；
     - 多分区且 `!by_items.is_empty()` 时，复用 `crates/store/src/distsql/select_result.rs:200` 的 `new_sorted_select_results` 归并各分区流；
     - 显式携带 `(group_idx, par_tbl_idx)`，避免 Go 第 1799/1910 行将展平结果下标直接索引 `prunedPartitions` 的越界风险。
   - **Partial table worker**（严格对照 `index_merge_reader.go:518-524, 571-632`）：
     - 复用既有 `TableReaderExecutor`（`table_reader.rs:200`），`batch_size = min(max_chunk_size, index_lookup_size)`；
     - 动态分区且 `by_items.is_empty()` 时，不排序，逐个遍历 `pruned_partitions` 执行；
     - 动态分区且 `!by_items.is_empty()` 时，**在 worker 内本地克隆并按 `PhysicalID` 排序 `pruned_partitions`（不原地修改共享切片，消除 Go 第 572 行数据竞争）**，再绑定 `KvRangeBuilderFromRangeAndPartition`（`builder.rs:3610`）对 `e.table` 做单次有序扫描。
   - **Table scan workers**（并发度 `IndexLookupConcurrency`，最多 `task_cnt`）：
     - 在 `build_final_table_reader` 中先调用 `table_reader_exec.build_virtual_column_info()`（镜像 `IndexLookUpExecutor` at `distsql.rs:1228`），再调用 `DataReaderBuilder::build_table_reader_from_handles(&kv_ctx, table_reader_exec, handles, true)`（`builder.rs:3267`，已完整支持 handle 排序与 `Handle::Partition` 分区路由与回表 `Selection`/`Limit`/`TopN`）。
3. **N3 并发、取消、异常与内存管理**：
   - 取消信号采用 `tokio::sync::watch::channel(false)`（所有通道 `send` 与 `recv` 均 `tokio::select!` 监听取消信号，杜绝早停（如 `LIMIT 0` / 错误退出）时的 worker 阻塞死锁）；
   - `start_index_merge_process_worker` 对 `is_intersection && keep_order` 返回显式内部错误（对应 Go 第 361-365 行防御性 panic）；
   - `fetch_loop_intersection` 若 `partition_table_mode && pruned_partitions.is_empty()`，在启动 worker 前直接返回空结果（避免 Go 第 1601/1709 行 `workerCnt == 0` 的 `% 0` panic）；
   - 每个任务经 `catch_unwind_future` 捕获 panic 转为结构化错误并取消全局 `watch`；
   - `Next` 按 `result_ch` 顺序等待 `task.done_rx`（`oneshot`），保证结果顺序确定性；
   - `Close` 发出取消信号、等待全部 `JoinHandle` 退出、回收并 `Close` 内部资源、登记 `IndexMergeRuntimeStat`、`FinalDetach` 内存追踪器；未 `Close` 即 `Drop` 时中止全部任务并清零内存账本。
4. **Router 与 `shadow_compare.rs`**：
   - `crates/poc/session/src/router/precheck.rs` 已放行 `OR` 与 `USE_INDEX_MERGE` 提示，无需放宽路由白名单；
   - `crates/server/src/shadow_compare.rs` 为 `PhysicalKind::IndexMergeReader` 补齐全部 **7 处**匹配分支：`collect_plan_unique_keys`（`:419`）、`reader_order_mode`（`:594`，注意 `partial_plans[0]` 可为 `PhysicalTableScan` 或 `PhysicalIndexScan`，结合 `im.keep_order` 与 `im.by_items` 判定 `TiedOrderBy` vs `StrictOrdered`）、**`child_is_strictly_ordered`（`:661`）**、`plan_has_nondeterministic_limit`（`:714`，同时检查 `im.pushed_limit`、`im.table_plans` 与全部 `im.partial_plans_flat`）、`format_explain_brief`（`:745`）、`analyze_physical_plan`（`:881`，`effective_top`）、`extract_streaming_sort_keys`（`:1049`）。

---

## 3. 验证计划

1. **同步核心单测（`crates/executor/src/index_merge_core.rs`）**：
   - `ExtractHandlesCore`：int handle / common handle / partition handle、`batch_size` 倍增、`pushed_limit` 截断；
   - `UnionProcessCore`：跨 partial path 重复 handle 去重、分区表同 handle 不同 `pid` 不误去重、`offset` + `count` 边界（含 `count = 0`）；
   - `OrderByUnionCore`：`ByItems` ASC/DESC 多列归并、相等键稳定去重、**`LIMIT 1200` / `LIMIT 100 OFFSET 1000` / `LIMIT 10 OFFSET 1024` 全量行数回归校验与 `MemoryTracker` 堆内存记账/配额校验（锁定 `#988` / §5.1）**；
   - `IntersectionShardCore` + `IntersectionLimitCore`：2/3 索引交集、多分区并行分片、空分区列表不除零、`MemoryTracker` 增量与释放归零、`pushed_limit` 截断；
   - `TableTaskReorderCore`：乱序回表结果按 `index_order` 还原、纯回表行数不匹配报错；
   - `IndexMergeRuntimeStat`：`String` 格式化与 `Merge`（L1 对齐 Go v8.5.8 行为，含 §5.2 `go-bug` 回归校验）。
2. **`govec` 向量（`tidb-rs-tracker` 新增独立 `indexmerge` 域）**：
   - 基于 Go v8.5.8 模拟 `SelectResultHook` 生成双架构（`arm64` + `amd64`）向量，覆盖 Union 无序/保序、Intersection、Partial Table + Partial Index 混合、动态分区、错误传播与早停；
   - 对命中 `#988`（`OFFSET + COUNT > 1024`）的向量记录，采用显式精确谓词 `isIndexMerge1024Bug`（与 `isConcatWSVecPacketBug` / `isFindInSetVecLastMatchBug` 相同范式）校验 Go 仅因 1024 截断偏离正确行数，确保偏离始终受机器校验而非静默排除。
3. **异步外壳与真集群端到端验证**：
   - 提前 `Close` / `Drop` 无泄漏、并发 worker 报错与 panic 传播、关联子查询内层 IndexMerge（`EvalState` 传播含 `cor_col_in_table_filter` 与 `cor_col_in_partial_filters`）；
   - 在隔离的 `tiup playground v8.5.8 --kv.binpath "$(tools/tikv-patched.sh)"` 上与 Go TiDB v8.5.8 实测对比：
     - Union（无序、保序 `ORDER BY ... LIMIT`、大 `LIMIT > 1024` 对比 `NO_INDEX_MERGE()`）；
     - Intersection（`/*+ USE_INDEX_MERGE(t, idx_a, idx_b) */`）；
     - 复合主键（CommonHandle）与 `PARTITION BY HASH` 动态分区表（含保序与非保序、虚拟列）；
     - `EXPLAIN` 与 `EXPLAIN ANALYZE` 格式；
   - 运行 `tools/ab` `integrationtest` 覆盖涉及 IndexMerge 的套件，在 PR 正文报告 `unsupported → match` 实测增量。

---

## 4. 边界桩变化预计

- `D12.11` 为全新执行器实现，不新增任何 `blocked-by:` 桩；
- 复用既有 `check_no_global_index`（`D09.12`）、静态分区/缓存表守卫（`D06.4`）与写路径边界（`X`），`scripts/stub_ratchet.tsv` 保持净零或下降。

---

## 5. 已知差异与宪章第九条核对

### 5.1 Go v8.5.8 `NewHandleHeap` 在 `ORDER BY ... LIMIT > 1024` 静默丢行（`dulao5/tidb-rs#988`，宪章 Art. 9.3，`upstream-pitfall` + `go-bug-fixed`）

- **Go 源码根因**：`pkg/executor/index_merge_reader.go:1077` 在 `NewHandleHeap` 中写 `requiredCnt = min(1024, pushedLimit.Count + pushedLimit.Offset)`（注释意图仅为预分配上限 `// Pre-allocate up to 1024 to avoid oom`），却将该截断后的 `requiredCnt` 存入 `handleHeap.requiredCnt`，随后 `fetchLoopUnionWithOrderBy`（`index_merge_reader.go:1149`）依据 `taskHeap.Len() > int(taskHeap.requiredCnt)` 弹出堆顶元素，导致任何 `Offset + Count > 1024` 的保序 IndexMerge 查询都会静默截断为最多 1024 行（当 `Offset >= 1024` 时直接返回 0 行）。
- **Go TiDB `v8.5.8` 实机复现**（`/home/admin/.tiup/components/tidb/v8.5.8/tidb-server --store=unistore`，2000 行表 `t(id PK, a, b, c, KEY idx_a(a), KEY idx_b(b))`，全部行满足 `a = 1 OR b = 1`，已 `ANALYZE TABLE t`；完整复现步骤见 `dulao5/tidb-rs#988`）：
  - `SELECT /*+ USE_INDEX_MERGE(t, idx_a, idx_b) */ id FROM t WHERE a = 1 OR b = 1 ORDER BY id LIMIT 1200`：**Go IndexMerge 返回 `1024` 行**；同查询加 `NO_INDEX_MERGE()` 返回 **`1200` 行**（静默丢失 176 行）。
  - `... ORDER BY id LIMIT 100 OFFSET 1000`：**Go IndexMerge 返回 `24` 行**；`NO_INDEX_MERGE()` 返回 **`100` 行**（静默丢失 76 行）。
  - `... ORDER BY id LIMIT 10 OFFSET 1024`：**Go IndexMerge 返回 `0` 行**；`IGNORE_INDEX(t, idx_a, idx_b)` 返回 **`10` 行**（结果全丢）。
- **Rust 处理与裁定依赖（`dulao5/tidb-rs#988`，宪章 Art. 1.2 & Art. 9.3 资源行为例外）**：
  - 维护者（Maya）已在 `#988` 确认该问题为真实静默丢行 Bug，但因修复将堆保留上限从 `<= 1024` 变为 `offset + count`，涉及内存上界变化（Art. 9.3 资源行为例外），已排入次日负责人决策文档由负责人确认（本 spec PR `#986` 与 `IM1a`/`IM1b` 均可先合入，仅 **`IM2` 需等负责人确认后再合入**）。
  - `IM2` 实现要求：
    1. 保持切片预分配上限为 `1024`（`pre_alloc = required_cnt.min(1024)`）；
    2. 将 `OrderByUnionCore` 堆内存记账至 reader 的 `MemoryTracker`，使 `tidb_mem_quota_query` 照常约束内存上限；
    3. 单元测试同时锁定 `> 1024` 行数正确性与堆内存记账；
    4. 在 `docs/testing/rulings.toml` 登记 `class = "divergence"`、`plane = "rows"`、`approver = "pending-owner"`（标注 `go-bug-fixed`、`#988` 及堆内存从 `<= 1024` 变为 `offset + count` 的资源行为差异；`rulings_pushdown.tsv` 记 `-` / `none`，纯 TiDB 侧归并堆逻辑，不改变 TiKV 下推）；若负责人否决，则回退为保持 Go v8.5.8 的 1024 截断行为。

### 5.2 Go v8.5.8 `IndexMergeRuntimeStat.Merge` `WaitTime` 自加翻倍笔误（`index_merge_reader.go:2100`，`go-bug-kept`）

- **Go 源码**：`pkg/executor/index_merge_reader.go:2100` 写为 `e.WaitTime += e.WaitTime`（而非 `e.WaitTime += tmp.WaitTime`）。
- **Rust 处理（L1 保持 Go 行为）**：`EXPLAIN ANALYZE` 文本属于宪章 Art. 9.3 排除项（仅覆盖错误行/panic，不覆盖元信息与说明文本），因此 `IndexMergeRuntimeStat::merge` 原样保持 Go v8.5.8 行为（`self.wait_time += self.wait_time`），附 `// go-bug:` 注释并在 `IM2` 登记跟踪 `upstream-pitfall` + `go-bug-kept` issue，无需引入额外偏离或负责人决定。

### 5.3 Go v8.5.8 内部并发/越界安全加固（对合法查询无外部行为差异）

- **`partialTableWorker` 在 `!by_items.is_empty()` 分支就地排序共享 `prunedPartitions` 数据竞争**（`index_merge_reader.go:572`）：Rust 在每个 `partial_table_worker` 的 `!by_items.is_empty()` 分支内本地克隆并按 `PhysicalID` 排序；
- **`fetchLoopIntersection` 空 `prunedPartitions` 除零 panic**（`index_merge_reader.go:1601, 1709`）：Rust 在 `partition_table_mode && pruned_partitions.is_empty()` 时直接返回 0 行；
- **`partialIndexWorker` 结果数组下标直接索引 `prunedPartitions`**（`index_merge_reader.go:1799, 1910`）：Rust 显式携带 `(group_idx, par_tbl_idx)`。

### 5.4 需要负责人决定的事项

1. **`dulao5/tidb-rs#988`（§5.1，`IM2` 合入前确认）**：修复 Go v8.5.8 `NewHandleHeap` 1024 行静默截断 Bug 同时将保序堆保留上限从 `<= 1024` 调整为 `offset + count`（已挂接 reader `MemoryTracker` 受 `tidb_mem_quota_query` 约束），属于宪章 Art. 9.3 资源行为例外，已由维护者排入次日负责人决策文档。本事项不阻塞规范 PR `#986` 及规划器切片 `IM1a`/`IM1b`，仅作为 `IM2` 的合入前置条件。除此之外无其他需要负责人决定的事项。

---

## 所用 ID 定义

- **D10.7 / D12.11**：IndexMerge 规划器块 / IndexMerge 执行器块。
- **D06.4 / D09.12**：分区元数据与缓存表 / 分区裁剪与全局索引。
- **D12.1 / D12.10**：基础读执行器（`TableReader`/`IndexLookUp`）/ 子查询 Apply 执行器（`EvalState` 传播）。
- **IM2**：Wave 2 IndexMerge 执行器垂直切片。
- **N3 / A1**：并发取消与内存追踪架构例外。
- **Rule 14**：重算子拆分为纯同步 `*Core` 与异步/并发外壳的工程规范。
- **X**：只读节点范围外（写路径脏数据合并 `mem_reader`）。
