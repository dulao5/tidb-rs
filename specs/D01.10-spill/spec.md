# D01.10 会话内存追踪接线、落盘容器与算子落盘（spec）

状态：待 Lucky 审阅（`2026-12-16`，Maya 已确认 §6.3 全部 4 项设计决定并挂自动合并）。审阅人：Lucky（`du-lucky-agent`）；协调人批准（`CLAUDE.md` Rule 20，涉及跨 `tidb-memory`、`tidb-chunk`、`tidb-executor`、`tidb-session`、`poc-server` 架构边界、并发模型 `N3`（异步并发运行时例外）/ 内存模型 `A1`（按实际分配记账与动作链例外）与临时偏差裁定 `R51`（HashJoin v1 内存超限暂不落盘返回 `8175`）/ `R55`（MergeJoin 内表超限暂不落盘返回 `8175`）/ `R64`（CTE 存储超限暂不落盘返回 `8175`）回收）：Maya 已确认（详见 §6.3「维护者已定」与同目录 [tasks.md](./tasks.md)）。关联 issue：`#344`（会话内存追踪与落盘）、`#605`（`GROUP BY` 超内存配额返回 `8175`）、`#609`（B2 底层 `SpillFile` 流解耦架构决议）。

所属 crate：`tidb-base`、`tidb-memory`、`tidb-chunk`、`tidb-sessionctx`、`tidb-executor`、`tidb-session`、`poc-server`（以及可选后续 Part 9 涉及的 `tidb-server`；并在 `crates/poc/session` 路由器白名单同步已有会话参数）。

基线与块归属：TiDB `v8.5.8`（`8b857efa2`），Go 源码路径默认相对于 `pkg/`（入口与二进制文件以全路径给出）。遵循 `CLAUDE.md` Rule 15，**本任务不新开任何 tracker 块**；全部分步切片严格归入既有未关闭/收尾块：`D01.10`（落盘容器与磁盘 chunk）、`D01.7`（Chunk 与列存：`blocks_done.tsv:11` 登记 `316/330`，其中另 `14` 个延后函数归 `D01.10` 承担；注 `func_blocks.tsv` 共列 `331` 行）、`D00.3`（通用工具，按需整文件移植）、`D12.2`（基础执行算子，含语句驱动 `select.go` 全局磁盘追踪接线）、`D12.3`（聚合执行器框架，Part C 并行落盘恢复）、`D12.4`（聚合函数实现，Part S 序列化/反序列化）、`D12.5`（排序与 TopN 执行器）、`D12.6`（HashJoin v1）、`D12.8`（MergeJoin）、`D12.10`（Apply、CTE、Shuffle 与 Expand）、`D05.3`（会话执行主流程）与 `D03.1`（连接、协议与服务端游标）。

---

## 1. 现状盘点 — 已有能力 vs 真正缺口（含 `#344` 与 `#605` 核实）

### 1.1 已具备能力（无需重复建设）

经逐文件核实，当前 `tidb-rs` 已经具备完整的内存账号树、配额动作框架、系统变量与 `EXPLAIN ANALYZE` 观测通道：

| 层次 | 已有实现与位置 | 已覆盖能力 |
|---|---|---|
| `tidb-memory`（`D15.1`（内存统计与配额，例外 A1）已收口，`#![deny(unsafe_code)]`） | `crates/memory/src/{tracker,action,alloc,sqlkiller,meminfo,memstats,cgroup}.rs` | `Tracker` 树（`attach_to`、`detach`、`consume`、`record`、`checkpoint`、`replace_bytes_used`、`closed_children`）、硬/软限额（`0.8`）、`ActionOnExceed` / `BaseOOMAction` / `PanicOnExceed`（`8175`）/ `LogOnExceed`（`8001`）/ `re_arrange_fallback`、`DefPanicPriority`（`0`）..`DefRateLimitPriority`（`4`）、`TrackedAlloc`、`SqlKiller`、`MemUsageTop1Tracker` |
| 实例级 OOM 与监控 | `crates/session/src/server_memory_limit.rs:33-150`、`crates/poc/server/src/main.rs` | `ServerMemoryLimitHandle`（超过 `tidb_server_memory_limit` 时向 top-1 会话发 `8176` 并于 60s 后强制结束）、`GLOBAL_MEMORY_OPS_HISTORY_MANAGER`（50 槽环形记录） |
| 会话级 root 与系统变量 | `crates/sessionctx/src/variable/session.rs:236-255,477-592,983-1040`、`sysvar_data.rs:407,423,537,653,655,757,779` | `SessionVars.mem_root`（`LabelForSession`，`DefTiDBMemQuotaQuery`）与 `disk_root`；可复用 `PanicOnExceed`/`LogOnExceed`；`READONLY_MEMORY_GLOBAL_SYSVARS` 含 `tidb_mem_oom_action`、`tidb_enable_tmp_storage_on_oom`、`tidb_server_memory_limit` 等 9 项全局变量原子同步 |
| 语句级绑定 | `crates/executor/src/select.rs:715-757`（`reset_context_of_stmt`）、`crates/executor/src/exec.rs:25-27` | `sc.mem_tracker` 已 `attach_to(&vars.mem_root)`；`sc.disk_tracker` 在 `EnableTmpStorageOnOOM` 开启时 `attach_to(&vars.disk_root)`；`ExecCtx` 持有 `stmt: Arc<StatementContext>` |
| `EXPLAIN ANALYZE` 内存/磁盘列 | `crates/planner/src/core/common_plans.rs:887-948` | `get_runtime_info` 与 `getRuntimeInfoStr` 已通过 `sc.{mem,disk}_tracker` 与 `closed_child_max_consumed` 输出 `memory` 和 `disk` 列 |
| 算子 `Tracker` 与部分状态机 | `crates/executor/src/{aggregate/agg_hash_executor,sortexec/sort,sortexec/sort_partition,sortexec/topn,join/hash_table_v1,join/merge_join_core,cte,cteutil}.rs` | 各重算子均已创建并挂载 `mem_tracker` / `disk_tracker`；其中 `HashAggExec` 已移植单线程落盘主循环（`agg_hash_executor.rs:566-618,1235-1405`，包括 `AggSpillDiskAction`、`spill_unprocessed_data`、`get_next_chunk`、`reset_spill_mode`）及并行 `ParallelAggSpillDiskAction` 框架 |
| `HashAgg` 等辅助字段核实 | `crates/sessionctx/src/variable/session_fields.rs:1119,1131`、`crates/session/src/session.rs:1363` | 真实会话经 `load_common_global_variables` 按 `sysvar_data.rs` 默认值运行 `SetSession` 钩子，将 `track_aggregate_memory_usage` 与 `enable_parallel_hashagg_spill` 设为 `ON`（仅直接调 `SessionVars::new` 的单测因未加载 `sysvar_data` 而保持 `SessionVarsFields::default()` 的 `false`） |

**`#344` 与过时桩注释澄清**：
- `crates/executor/src/aggregate/agg_hash_executor.rs:612-614,894-895`、`sort.rs:398,446,844`、`topn.rs:513` 与 tracker `stubs.tsv` 中保留着 `"the Rust session has no memory tracker yet"` 的历史说明——该假设已过时。`SessionVars.mem_root` 与 `disk_root` 已在 `D15.1` 与 `D05.2`（`SessionVars` 与 `StatementContext`，例外 `N2`）落地并绑定于 `reset_context_of_stmt`。
- 当前执行器之所以未接通，仅因为按 `N2`/`N3`（并发与内存架构例外）约束，`ExecCtx` 不直接持有 `SessionVars`，而缺少从 `ExecCtx` 沿 `ctx.stmt.mem_tracker.get_parent()` 读取 `vars.mem_root` 的窄接口。只需将 `Tracker::get_parent` 设为 `pub` 并在 `ExecCtx` 提供 `session_mem_tracker(&self)` 即可接通，不违反 `N2`。

**`#605` 现状核实**：
- `crates/poc/session/src/router/precheck.rs:188-192` 已放行普通 `GROUP BY` 进入新栈（仅拒绝 `WITH ROLLUP`，原因在于 `LogicalExpand` 尚在待移植范围）；
- `crates/session/src/tests/sbtest_results.rs:2005-2110`（`issue_605_group_by_mem_quota_query_returns_8175`）已实测验证 `SET @@tidb_mem_quota_query = 1; SELECT sum(b) FROM t GROUP BY a` 在新栈正确返回 Go 错误码 `8175`（`ErrMemoryExceedForQuery`），且恢复配额后正常出数。仍在 PoC 兜底的仅有 `WITH ROLLUP` 与显式启用 `--new-stack=off` 回滚开关的场景。

### 1.2 真正缺口清单

| 维度 | 缺口明细 |
|---|---|
| 全局磁盘配额、目录锁与服务端启动/关停 | `pkg/util/disk/tempDir.go`（5 个函数）、`pkg/util/disk/tracker.go` 类型/构造别名、`pkg/util/sys/storage/sys_{posix,windows,other}.go`（3 个函数）、`select.go` 中的 `GLOBAL_DISK_USAGE_TRACKER` + `GlobalPanicOnExceed`（`"Out Of Quota For Local Temporary Space!"`）及 `vars.disk_root.attach_to(&GLOBAL_DISK_USAGE_TRACKER)`；`crates/poc/server/src/main.rs` 缺失 `--temp-dir` / `--tmp-storage-path` / `--tmp-storage-quota` CLI 参数、启动 `InitializeTempDir` + `checkTempStorageQuota` 校验以及停机 `CleanUp()` |
| `#609 B2` 底层 `SpillFile` 与校验/加密流 | `pkg/util/checksum/checksum.go`（10 个函数，1024B 校验块）、`pkg/util/encrypt/aes_layer.go`（13 个函数，1024B AES-128-CTR 流与 `CtrCipher`）、`pkg/util/chunk/chunk_util.go` 的 `diskFileReaderWriter`（5 个函数，隶属 `D01.7`）、`pkg/util/chunk/row_in_disk.go` 的 `ReaderWithCache` |
| `D01.10` 落盘容器与迭代器 | `DataInDiskByChunks`（`chunk_in_disk.go` 剩余 18 个函数，消除 `chunk_in_disk.rs` 2 处桩）、`DataInDiskByRows`（`row_in_disk.go` 21 个函数）、`RowContainer` 落盘 + `SortedRowContainer` + `SpillDiskAction`/`SortAndSpillDiskAction`（`row_container.go` 29 个函数，消除 `row_container.rs` 1 处桩）、`rowContainerReader`（`row_container_reader.go` 8 个函数）、`iterator4RowContainer`（`iterator.go` 9 个函数，隶属 `D01.7`） |
| 序列化工具与并行聚合落盘函数 | `pkg/util/serialization/{common_util,serialization_util,deserialization_util}.go`（`D00.3` 49 个函数）与 `pkg/executor/aggfuncs/*` 剩余 `162` 个 `D12.4`（聚合函数实现）Part S 函数 |
| 执行器落盘实现与动作接线 | `HashAggExec`（`D12.3` 剩余 15 个并行落盘/恢复函数、消除 3 处桩、`session_mem_tracker` 接线）、`SortExec`（`D12.5` 27 个生产 + 8 个排序测试辅助函数、消除 7 处 `stubs.tsv` / 9 处 `stub_ratchet` 桩、`external_sorting` 与 `reload_cursor`）、`TopNExec`（`D12.5` 29 个落盘函数、消除 6 处 `stubs.tsv` / 11 处 `stub_ratchet` 桩、改造 `RowWithError` 携带已落盘读回行）、`HashJoinV1Exec`（消除 `hash_join_v1_core.rs:133` 桩与恢复 `chk_buf`）、`MergeJoinExec`（消除 `merge_join_core.rs:355` 桩与支持 `GroupRows` 读磁盘）、`CTEExec`（`cte.rs:852` `setup_cte_storage_tracker` 接入 `ActionSpill` 与 `StorageRC` 落盘支持） |
| 路由器系统变量同步 | `crates/poc/session/src/router/sync.rs`（`SYNCED_SYSVARS`）及 `crates/poc/session/src/lib.rs`（`IGNORED_SYSVARS`）已同步 `tidb_mem_quota_query`，但尚未同步 `tidb_enable_parallel_hashagg_spill`、`tidb_hashagg_partial_concurrency`、`tidb_hashagg_final_concurrency`、`tidb_executor_concurrency`，需补齐以便纯 SQL E2E 通过 `SET` 切换并/单线程并发落盘 |

### 1.3 明确排除项（Out of Scope）

| 项 | 位置 | 原因 |
|---|---|---|
| `HashJoinV2` 及其落盘 | Go `pkg/executor/join/{hash_join_v2,hash_table_v2,hash_join_spill,hash_join_spill_helper,base_join_probe,inner_join_probe,outer_join_probe,join_row_table,join_table_meta,row_table_builder,tagged_ptr,hash_join_base}.go`、`crates/executor/src/builder.rs:5257` | `HashJoinV2` 本身尚未在 `tidb-rs` 移植，所属 `118+` 个未移植函数留待独立的 `VS-HashJoinV2`（HashJoin v2 垂直切片）专项（本任务仅完成已移植的 `HashJoinV1` 落盘） |
| `CursorRowContainer` 服务端游标落盘 | `crates/server/src/cursor.rs:35`、`docs/compatibility.md:90` | 归属 `D03.1`，`stubs.tsv` 无对应桩，已在 `docs/compatibility.md:90` 登记；为控制单轮主线改动并先行完成执行器核心与 `R51`/`R55`/`R64` 回收，列为**可选后续 Part 9**（独立 PR 在 Part 8 之后收尾） |
| `TopNExec` Rank TopN（带前缀截断） | Go `pkg/executor/sortexec/topn.go:386,427,454,685`（4 个函数）、`crates/executor/src/sortexec/topn.rs:496-502,363-370` | 属于 `D12.5` Rank TopN 特性（窗口 TopN 优化产物），与落盘无关，保留 `blocked-by:D12.5` 桩 |
| Go failpoint 注入点 | `injectChunkInDiskRandomError`、`injectTopNRandomFail`、`SlowSomeWorkers`、`testRowContainerDeadLock`、`issue60926`、`spillToDiskOutOfDiskQuota` 等 | 按 `tidb-rs` 工程规则，生产代码不引入 failpoint 框架（改在 Rust 单元测试用可注入错误源/通道测试替代） |

---

## 2. Go v8.5.8 内存追踪与落盘机制对齐

### 2.1 Memory & Disk Tracker 树拓扑

```text
Memory Tracker 树（tidb_memory::tracker::Tracker）        Disk Tracker 树（同为 Tracker 结构）
=================================================        ==========================================
GlobalMemoryUsageTracker [LabelForGlobalMemory]          GLOBAL_DISK_USAGE_TRACKER [LabelForGlobalStorage]
  (注: GlobalPanicOnExceed; 全局不挂 children 链)           (limit = Config.temp_storage_quota; -1 不限, >0 触发
  ^                                                          GlobalPanicOnExceed: "Out Of Quota For Local Temporary Space!")
  | (is_global=true, 仅作父级统计不挂 children)            ^
  |                                                        | (vars.disk_root.attach_to(&GLOBAL_DISK_USAGE_TRACKER))
SessionVars.mem_root [LabelForSession]                   SessionVars.disk_root [LabelForSession]
  (limit = tidb_mem_quota_query, soft = 0.8 * hard)        (limit = -1; 关闭/重置于 reset_context_of_stmt)
  (Hard Action: PanicOnExceed[8175] | LogOnExceed[8001])   ^
  (Fallback 链挂载处: 各算子注册 Spill/SortAndSpill/SoftLimit) |
  ^                                                        |
  | (attach_to when reset_context_of_stmt)                 | (attach_to when EnableTmpStorageOnOOM == ON)
StmtCtx.mem_tracker [LabelForSQLText]                    StmtCtx.disk_tracker [LabelForSQLText]
  (closed_children: 算子 Close 时摘除前留存 MaxConsumed     (closed_children: 同左，供 EXPLAIN ANALYZE 读取)
   供 EXPLAIN ANALYZE memory 列使用)                       ^
  ^                                                        |
  +-- HashAggExec.mem_tracker [plan_id]                    +-- HashAggExec.disk_tracker [plan_id]
  |     +-- (TrackedAlloc 记账于此节点)                    |     +-- DataInDiskByChunks.disk_tracker / SpillHelper
  +-- SortExec.mem_tracker [plan_id]                       +-- SortExec.disk_tracker [plan_id]
  |     +-- sortPartition.mem_tracker [LabelForRowChunks]  |     +-- sortPartition/ParallelSort.disk_tracker
  +-- TopNExec.mem_tracker [plan_id]                       +-- TopNExec.disk_tracker [plan_id]
  |     +-- TopNChunkHeap / Workers                        |     +-- topNSpillHelper.sortedRowsInDisk[*]
  +-- HashJoinExec.mem_tracker [plan_id]                   +-- HashJoinExec.disk_tracker [plan_id]
  |     +-- hashRowContainer [LabelForBuildSideResult]     |     +-- RowContainer.disk_tracker -> DataInDiskByRows
  +-- MergeJoinExec.mem_tracker [plan_id]                  +-- MergeJoinExec.disk_tracker [plan_id]
  |     +-- inner RowContainer [LabelForInnerTable]        |     +-- inner RowContainer.disk_tracker
  +-- CTEExec.mem_tracker [plan_id]                        +-- CTEExec.disk_tracker [plan_id]
        +-- StorageRC [LabelForCTEStorage]                       +-- StorageRC.disk_tracker -> DataInDiskByRows
```

**关键实现不变量**（与 `crates/executor/src/exec.rs:162-167` 及 `A1 §3.3` 一致）：
1. 算子内存动作检查点（`checkpoint`）只在 `TrackedAlloc` 直接记账的叶子节点调用（或手动调用 `Tracker::consume` 处），不得由上层算子代调，否则祖先 `grew` 标志先被清零会丢失子算子动作触发。
2. `EXPLAIN ANALYZE` 已支持通过 `FinalDetach` 将 `Close` 阶段归零摘除前的峰值写入父 `StmtCtx.{mem,disk}_tracker.closed_children`（`crates/planner/src/core/common_plans.rs:889-906`）；凡新接入 `disk_tracker` 的算子在 `Close` 摘除前均需保留等价 `max_consumed` 记录或保持在 `Close` 后才从 `StmtCtx.disk_tracker` 结算。
3. **跨句清理**：`reset_context_of_stmt`（`select.rs:715-726`）在语句开始前调用 `vars.mem_root.detach()`、`vars.mem_root.unbind_actions()`、`vars.disk_root.detach()`，保证即使上一条语句中途报错或提前 `Drop`，旧算子的 spill action 也不会泄漏到下一条语句。此外各算子在自身 `Close` 仍需按 Go 对称调用 `set_finished()`（`BaseOOMAction::get_fallback()` 会惰性跳过已 `is_finished()` 的节点）。

### 2.2 `ActionOnExceed` 优先级、触发阈值与回退链

`crates/memory/src/action.rs:143-154` 已按 `L1`（逐行对译移植等级）移植了 Go 全套优先级与 `re_arrange_fallback` 排序逻辑：
- `DefRateLimitPriority = 4`（Coprocessor 限速，最高）
- `DefCursorFetchSpillPriority = 3`（游标落盘，仅在写客户端阶段发生、不需重读）
- `DefSpillPriority = 2`（常规执行器落盘动作）
- `DefLogPriority = 1`（`LogOnExceed`，`8001`）
- `DefPanicPriority = 0`（`PanicOnExceed`，`8175` / `GlobalPanicOnExceed`，最低）

#### （1）硬限额落盘链（`SortExec`、`TopNExec`、`HashJoinV1Exec`、`MergeJoinExec`、`CTEExec`）

挂载在 `vars.mem_root` 的硬限额（`action_mu_for_hard_limit`，阈值 = `tidb_mem_quota_query`）。当 `tidb_enable_tmp_storage_on_oom == ON` 时通过 `fallback_old_and_set_new_action` 注册（并由 `re_arrange_fallback` 按优先级自动排序）：

| 算子与 Action 类型 | Go 参考源码 | 足够数据落盘判定（`hasEnoughDataToSpill`） | 不可落盘/落盘无效时的回退语义 |
|---|---|---|---|
| `RowContainer`（`HashJoinV1`、`MergeJoin`、`CTE` 共用）`SpillDiskAction` | `pkg/util/chunk/row_container.go:135-137,437-470` | 恒为 `true`（仅在未触发 `notSpilled` 状态时触发一次） | 已落盘/正落盘且 `t.check_exceed()` 仍成立时，沿 `fallback` 触发 `LogOnExceed`/`PanicOnExceed`（`8175`） |
| `SortedRowContainer` `SortAndSpillDiskAction` | `pkg/util/chunk/row_container.go:616-619,684-686` | `self.mem_tracker.bytes_consumed() > t.get_bytes_limit() / 10` | 数据不足 10% 配额或已落盘且仍超限时回退（`8001`/`8175`） |
| 单线程 `SortExec` `sortPartitionSpillDiskAction` | `pkg/executor/sortexec/sort_partition.go:272-275`、`sort_spill.go:41-80` | `partition.mem_tracker.bytes_consumed() > partition.spill_limit`（`spill_limit = vars.mem_root.get_bytes_limit() / 10`） | 同上：已触发或阈值不足且 `t.check_exceed()` 时回退 |
| 并行 `SortExec` `parallelSortSpillAction` | `pkg/executor/sortexec/sort_spill.go:98-128` | `sort_tracker.bytes_consumed() >= passed_in_tracker.get_bytes_limit() / 10` | `t.check_exceed() && !hasEnoughData`（或已进入/完成落盘时需进一步升级 — 注：Go L103 仅 `!hasEnoughData` 时立即回退，并发落盘期间等待结束后下一次增长或因无更多分片可落而由后续消费触发；详见 §3.4）时回退 |
| `TopNExec` `topNSpillAction` | `pkg/executor/sortexec/topn_spill.go:270-289`、`sort_spill.go:126-128` | `topn_tracker.bytes_consumed() >= passed_in_tracker.get_bytes_limit() / 10` | 同 `parallelSortSpillAction`：`t.check_exceed() && !hasEnoughData` 时调用 `trigger_fall_back_action(t)` |

当 `tidb_enable_tmp_storage_on_oom == OFF` 时，各算子不注册落盘动作，`vars.mem_root` 仅保留 `PanicOnExceed`（`8175`）或 `LogOnExceed`（`8001`）。

#### （2）软限额落盘链（`HashAggExec`）

挂载在 `vars.mem_root` 的软限额（`action_mu_for_soft_limit`，阈值 = `int64(float64(tidb_mem_quota_query) * 0.8)`，已在 `tidb-memory/src/tracker.rs:78-104` 实现）。硬限额侧保持 `PanicOnExceed`/`LogOnExceed` 不变，从而构成“80% 软限额先落盘减压、极端不可泄压时 100% 硬限额兜底取消/打日志”的双层结构：

| 模式与 Action 类型 | Go 参考源码 | 触发条件与限额细节 | 重入与回退语义 |
|---|---|---|---|
| 单线程 `HashAggExec` `AggSpillDiskAction` | `pkg/executor/aggregate/agg_spill.go:43,322-350` | `track_aggregate_memory_usage && EnableTmpStorageOnOOM`；`inSpillMode == 0` && `agg_tracker.bytes_consumed() >= t.get_bytes_limit() / 5` && `spillTimes < maxSpillTimes`（`10`） | 允许最多触发 `10` 轮（每次 `reset_spill_mode` 清零 `inSpillMode` 以便下一轮读盘恢复时若再超软限继续只保留当前已有组、把新组写到新盘文件）；超过 `10` 次或数据不足 20% 限额时调用 `fallback` |
| 并行 `HashAggExec` `ParallelAggSpillDiskAction` | `pkg/executor/aggregate/agg_spill.go:191-201,357-382` | `track_aggregate_memory_usage && EnableTmpStorageOnOOM && enable_parallel_hashagg_spill`；`agg_tracker.bytes_consumed() >= t.get_bytes_limit() / 5` | 每次 `needSpill -> inSpilling -> spillTriggered` 完成后，下一次再超软限仍可再次进入 `needSpill`（`setNeedSpill` 不检查 `status == noSpill`，`agg_spill.go:191-201`）；仅当 `!hasEnoughDataToSpill` 返回 `false` 时触发软限回退链（注：当内存继续暴涨越过 `100%` 硬限额时，由 `walk.act()` 的 `root_exceed` 先行触发硬限 `8175`/`8001`） |

#### （3）全局磁盘配额链

- `GLOBAL_DISK_USAGE_TRACKER`（`LabelForGlobalStorage`）在进程启动时创建，限额设为 `cfg.temp_storage_quota`（默认 `-1` 不限制；`>= 0` 为字节上限）。
- `GLOBAL_DISK_USAGE_TRACKER` 绑定 `GlobalPanicOnExceed`（`DefPanicPriority = 0`）。当任意落盘文件写盘调用 `disk_tracker.consume(delta)` 使全局总量达到或超过 `temp_storage_quota` 时，依 `N3 §3.4`（`panic -> Result`、`L2`（结构改写移植等级））立即返回 `Error`，错误文本为 `"Out Of Quota For Local Temporary Space!"`（逐字对齐 Go `pkg/executor/select.go:120,170-180` 与 `util.GetRecoverError`）。

### 2.3 各算子集成总表

| 算子 | 挂载路径与获取方式 | 注册位置 | 卸载 / 清理位置 | 备注 |
|---|---|---|---|---|
| `HashAggExec`（单线程） | `ctx.session_mem_tracker()` | `init_for_unparallel_exec` | `Close` 调 `spill_action.set_finished()` + `data_in_disk.close()` | `agg_hash_executor.rs` 已有全套单线程落盘/恢复主循环，仅缺 `DataInDiskByChunks` 与 `session_mem_tracker` 接线 |
| `HashAggExec`（并行） | `ctx.session_mem_tracker()` | `init_for_parallel_exec` | `Close` 调 `parallel_agg_spill_action.set_finished()` + `spill_helper.close()` | 需 `D12.4` Part S 聚合状态序列化与 `D12.3` Part C 分区写/恢复；**Part 2 期间保持并行模式不绑 `session_mem_tracker`，避免并行测试命中未实现的 `spill()` 桩** |
| `SortExec`（单线程） | `ctx.session_mem_tracker()` | `switch_to_new_sort_partition` | `Close` 关闭所有 `sortPartitions` 及 `curPartition`、使对应 `spill_action` `set_finished()` | 触发落盘后停止往当前分区加行，切新分区继续接收后续行；输出阶段多路归并（`externalSorting`） |
| `SortExec`（并行） | `ctx.session_mem_tracker()` | `Open`（非单线程分支） | `Close` 调 `spill_action.set_finished()` + `spill_helper.close()` | fetcher 与 `parallelExec` / `generateResultFromMemory` 检查 `is_spill_needed()`，汇总各 worker 本地已排序切片转存 `DataInDiskByChunks`，再多路归并输出 |
| `TopNExec` | `ctx.session_mem_tracker()` | `Open` | `Close` 调 `spill_action.set_finished()` + `spill_helper.close()` | 阶段 1 `loadChunksUntilTotalLimit` / 阶段 2 `executeTopNWhenNoSpillTriggered` 触发后，先把 `chkHeap` 落盘，再启动 `topNWorker` 边收边溢出成多个已排好序的 `DataInDiskByChunks`，最后单盘直读或磁盘多路归并 |
| `HashJoinV1Exec` | `ctx.session_mem_tracker()` | `BuildWorkerV1::build_hash_table_for_list`（`prepare_row_container`） | `HashJoinV1Exec::close` 调 `row_container.action_spill().set_finished()` / unbind 并 `row_container.close()` | 仅构建侧 `RowContainer` 落盘，内存哈希表保留 `RowPtr` 与 key 哈希；探查阶段按 `RowPtr` 必要时从盘回读整行（恢复 `chk_buf` / `chk_buf_size_for_one_probe` 统计） |
| `MergeJoinExec` | `ctx.session_mem_tracker()` | `MergeJoinTable::init`（仅 `is_inner == true`） | `MergeJoinTable::finish` 调 `row_container.close()` 与 `set_finished()` | 仅内表分组缓冲 `RowContainer` 落盘；`GroupRows` 迭代支持从磁盘分页读回并向上传递 `Error` |
| `CTEExec` | `ctx.session_mem_tracker()` | `setup_cte_storage_tracker`（`res_tbl`、`iter_in_tbl`、`iter_out_tbl`） | `CteStorageLease` / `StorageGuard` Drop 时关闭 `StorageRC` 并使 `action_spill` `set_finished()` | 同时支持非递归与递归迭代中间表；`StorageRC` 落盘后 `add`/`get_chunk`/`get_row` 切走 `in_disk` |

---

## 3. `#609 B2` 底层 `SpillFile` 封装、临时目录管理与落盘容器格式

### 3.1 Crate 分层（`layers.toml`）、`#![deny(unsafe_code)]` 与依赖检查

严格遵循 `layers.toml`（架构分层规范 `N0`）“rank 只能严格向下依赖，新增 `D00.3`（按需通用工具）放入用到的最底层 crate”与所有分层 crate 的 `#![deny(unsafe_code)]` 要求：

| 模块与 Go 对应 | 放置 Crate（Rank） | 依赖检查（均已存在于 `Cargo.lock`，`0` 新外部 crate） | `unsafe` 策略 |
|---|---|---|---|
| `disk::{tempDir, tracker}`、`sys_storage`（`D00.3`） | `tidb-memory`（rank `1`） | 为 `tidb-memory` 已有的 `nix = "0.29"` 启用 `"fs"` 特性（提供 `nix::sys::statvfs::statvfs`）；文件锁直接用 Rust 1.93 标准库 `std::fs::File::try_lock()` 替代 `fslock`；目录路径直接引用已有 `tidb_base::config` | `#![deny(unsafe_code)]`，`0` `unsafe` |
| `checksum`、`encrypt`、`SpillFile` / `diskFileReaderWriter`（`#609 B2`、`D00.3`、`D01.7`） | `tidb-chunk`（rank `3`） | `Cargo.lock` 已含 `crc32fast = "1.5.3"`、`aes = "0.8.4"`、`cipher = "0.4.4"`、`tempfile = "3.27.0"`、`getrandom`/`rand`；`encrypt` 使用 `aes::Aes128` + 15 行大端计数异或块函数实现 AES-128-CTR（与 Go `cipher.NewCTR` 逐字节一致，无需引入 `ctr` crate） | `#![deny(unsafe_code)]`，`0` `unsafe` |
| `serialization`（`D00.3` 49 个函数） | `tidb-chunk`（rank `3`） | 因 `deserialization_util.go:33` 的 `PosAndBuf::reset` 必须接收 `&chunk::Column`，`tidb-chunk`（rank 3）是能同时见到 `tidb-types` 与 `Column` 的最底层 crate | `#![deny(unsafe_code)]`；Go 原版的 `unsafe.Pointer` 读写全部改为安全小端字节序（`to_le_bytes`/`from_le_bytes`） |
| `GlobalDiskUsageTracker`、`GlobalPanicOnExceed`、`ExecCtx::session_mem_tracker` | `tidb-executor`（rank `14`）+ `tidb-memory`（`Tracker::get_parent` 公开） | 仅依赖既有下层 crate | `#![deny(unsafe_code)]` |
| `--temp-dir` / `--tmp-storage-path` / `--tmp-storage-quota` CLI 与停机清理 | `poc-server`（`crates/poc/server/src/main.rs`，`#![forbid(unsafe_code)]`） | 复用 `tidb-memory::disk` 与 `tidb-executor::select` | `#![forbid(unsafe_code)]` |

### 3.2 临时目录管理（`tidb-memory::disk`）与 `poc-server` 启动/关停

1. **`disk::temp_dir`（对齐 Go `pkg/util/disk/tempDir.go:42-127`）**：
   - `CheckAndInitTempDir()`：使用并发单次门控（`OnceCell` / `Mutex` 防并发重入初始化，等价 Go `singleflight`）：当配置 `temp_storage_path` 存在则直接返回，否则记录 INFO 日志（精确消息 `"Tmp-storage-path not found. Try to initialize TempDir."`）并调用 `InitializeTempDir()`。
   - `InitializeTempDir()`：若目录不存在则创建目录并设 Unix 权限 `0750`；打开/创建 `<temp_storage_path>/_dir.lock` 并调用非阻塞排他锁 `File::try_lock()`。若已被其他实例占用（`TryLockError::WouldBlock`），按 `N9`（可观测性与日志规范）/ `CLAUDE.md` Rule 12 使用 `tidb_base::log_error!` 输出与 Go `tempDir.go:76-79` 一致的错误信息后返回错误。将锁句柄长期保存在全局进程级 `LazyLock<Mutex<Option<File>>>`（保证进程退出前锁不被 Drop 释放）。读取目录项：若存在除 `_dir.lock` 与 `record` 之外的遗留子目录/文件，派发后台异步清理任务（`tokio::task::spawn_blocking` 或 `std::thread::spawn` 避免阻塞启动/请求路径）逐个 `remove_dir_all`/`remove_file`，失败记 WARN（`"Remove temporary file error"`）。
   - `CleanUp()`：释放并关闭全局 `_dir.lock` 文件句柄。
   - `CheckAndCreateDir(path)`：目录不存在时以 `0750` 递归创建。
2. **磁盘容量探测（`tidb-memory::sys_storage`，对齐 Go `pkg/util/sys/storage/sys_posix.go`）**：
   - 调用 `nix::sys::statvfs::statvfs(path)` 计算 `stat.blocks_available() as u64 * stat.fragment_size() as u64`（等价 Go `Bavail * uint64(Bsize)`，Unix 下返回非特权用户可用字节容量；Windows 保留 `fs2`/标准 API 占位或 `cfg(unix)` / `cfg(not(unix))` 编译全覆盖）。
3. **`poc-server`（`crates/poc/server/src/main.rs`）**：
   - 新增 CLI 参数（`Args` 结构体，并遵循 `is_cli` 覆盖配置文件优先级；核实 Go `cmd/tidb-server/main.go:218,551-553` 与 `crates/base/src/config/types_gen.rs:27-29`：`temp_dir` 与 `temp_storage_path` 在 Go 中是两个独立配置项，互不为别名）：
     - `--temp-dir`（精确对齐 Go `cmd/tidb-server/main.go:218,551-553`，仅覆写 `cfg.temp_dir`，默认 `"/tmp/tidb"`，与 OOM 落盘目录无关）
     - `--tmp-storage-path`（与 Go TOML 配置项 `tmp-storage-path` 同名，仅覆写 `cfg.temp_storage_path` 后再经 `update_temp_storage_path()` 规范化）
     - `--tmp-storage-quota`（与 Go TOML 配置项 `tmp-storage-quota` 同名，仅覆写 `cfg.temp_storage_quota`）
   - 若 `EnableTmpStorageOnOOM.load(SeqCst)` 为真：在配置确定后、`printInfo()` 之前调用 `cfg.update_temp_storage_path()`、`disk::initialize_temp_dir()`（失败则 `log_fatal!` + exit）和 `check_temp_storage_quota()`（若 `cfg.temp_storage_quota >= 0` 且 `capacity_byte < cfg.temp_storage_quota as u64`，使用 Go `cmd/tidb-server/main.go:362` 精确格式化文本 `log_fatal!` 并退出）。
   - 启动后端组件时调用 `GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(tidb_cfg.temp_storage_quota)`。
   - 在优雅停机/信号处理器清理路径调用 `tidb_memory::disk::cleanup()`。

### 3.3 `#609 B2` `SpillFile` 封装与安全生命周期

遵循 `#609 B2` 决议与 `docs/architecture/engineering.md:199`，**上层容器（`DataInDiskByChunks`、`DataInDiskByRows`）不再直接操作裸 `*os.File`、散落的 `checksumWriter` / `cipherWriter` 指针和 `os.Remove`**，而是统一通过 `tidb-chunk` 内的 **`SpillFile`**（内部承载并实现 Go `diskFileReaderWriter`（`chunk_util.go:209-256`）及 `ReaderWithCache`（`row_in_disk.go:380-424`）语义）完成所有文件 I/O：

```text
上层逻辑视图（透明字节流）
  write(plain_bytes) / read_at(offset, len) / read_section(offset, len)
        |
        v
  [SpillFile::Cache + CRC-32 Checksum Layer (pkg/util/checksum/checksum.go)]
    - 1024B 校验块 = [4B LE IEEE CRC-32][<=1020B payload]
    - 写侧未满 1024B 的尾部缓存在 memory cache（ReaderWithCache 透明命中）
    - 读侧定位 cursor = (off / 1020) * 1024，校验 4B CRC-32，失败返回 "error checksum"
        |
        v  （当 security.spilled_file_encryption_method != "plaintext"，例如 "aes128-ctr"）
  [AES-128-CTR Encrypt Layer (pkg/util/encrypt/aes_layer.go)]
    - 随机 16B Key（OS CSPRNG: getrandom）+ 随机 63-bit/64-bit Nonce（BigEndian 前 8B）
    - 1024B 加密块（aesBlockCount = 64 个 16B AES 块），按块序号大端计数器加密/解密
    - 写侧未满 1024B 尾部由第二层 ReaderWithCache 透明读取
        |
        v
  [Temp File Handle + DiskTracker Accounting]
    - tempfile::Builder::new().prefix(&prefix).permissions(0o600).tempfile_in(&temp_dir)
      （底层保证 O_CREAT | O_EXCL | O_RDWR，模式 0600，绝不复用或暴露已有文件）
    - 写入成功时同步向绑定 DiskTracker 记账（consume(n) 返回 Err 时停止写并传播配额错误）
    - Drop Guard（RAII）：Drop 时自动删除磁盘文件、释放 OS fd 并将 DiskTracker 已用字节归零
```

**为什么必须使用 `SpillFile` + `NamedTempFile`（`Drop` 守卫）**：
- 在异步任务调度或 `KILL` / future `Drop` 取消场景下，Go 原生通过 `defer` / `Close()` 显式调用 `os.Remove` 容易在异常提前返回或 Future 被 Abort 时漏删临时文件；Rust 将 `NamedTempFile`（或在已主动 `close()` 时先删文件并置零 `DiskTracker`）封装在 `SpillFile` 及其 `Drop` 实现中，结合 `CLAUDE.md` Rule 8 保证无论正常 `Close`、错误返回、`KILL` 还是任务取消 drop，均实现 **0 泄漏临时文件 + DiskTracker 严格归零**。
- **修复 Go `offWrite` 内部重复计算（见 §6.1）**：Go `diskFileReaderWriter.write`（`chunk_util.go:254`）已执行 `l.offWrite += int64(writeNum)`，而 `DataInDiskByChunks.Add`（`chunk_in_disk.go:123`）又额外执行一次 `d.dataFile.offWrite += serializedBytesNum`，导致 `chunk_in_disk` 中 `offWrite` 为真实长度的 2 倍（虽因 `off` 单调递增未立刻报错，但污染了 `SectionReader` 长度上界）。`SpillFile` 在单一写入入口 `write_all()` 内**仅精确累加一次真实写入的逻辑长度 `logical_len`**。

### 3.4 `N3` / `NoSteal` 阻塞 I/O 与防死锁并发设计

这是本 spec 最关键的架构与并发安全边界。Go TiDB 依赖 G-M-P 调度器把 `sync.Cond.Wait()` 阻塞的 goroutine 让出给运行核上的其它 goroutine；而在 Rust 的 `NoSteal`（单线程 `current_thread`）和有界线程池环境下（规范 `N3 §3.1, §3.6`）：
1. **禁止直接在 Tokio worker 线程执行同步磁盘读写**：所有成批文件创建、整批 Chunk 序列化写盘与随机/顺序磁盘读取回放，**必须**通过 `ExecCtx::pool` 内的 **`BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`**（`crates/runtime/src/blocking.rs:28-30` 已专门预留 `BlockingKind::Spill`，独立 256 槽队列，不与其它阻塞工作互相饿死）卸载到专用阻塞线程池，避免触发 `N3` poll-stall（`>10ms`）告警或饿死调度器。
2. **禁止在 `ActionOnExceed::action` 内阻塞等待（消除 `NoSteal` 死锁）**：
   - `Tracker::checkpoint` 在调用 `ActionOnExceed::action` 时可能运行在异步任务或持锁前夕的同步函数中。如果像 Go 那样在 `Action` 内部执行 `cond.Wait()`（如 `ParallelAggSpillDiskAction`、`parallelSortSpillAction`、`topNSpillAction`、`SpillDiskAction`、`sortPartitionSpillDiskAction`）或同步跑文件 I/O，在 `NoSteal` 拓扑下单线程正卡在 `Action::action()` 同步等待条件变量，而负责实际写盘并释放空间的兄弟异步任务根本没有机会在同一线程被 poll，造成**必现死锁**。
   - **Rust L2 统一替代方案（非阻塞标志 + 异步等待）**：
     1. **`ParallelAgg` / `ParallelSort` / `TopN`**：`ActionOnExceed::action(t)` **仅取短互斥锁设置状态标志**（如 `NeedSpill`）并记录 `bytes_consumed`/`bytes_limit` 后**立刻返回**；当 `status == InSpilling` 且无法再设置新落盘请求时，**不阻塞 `Wait()`**，而是直接判断 `!hasEnoughDataToSpill`（或在需要升格时触发 fallback）并返回，把等待迁移到异步 worker 轮询点：`await_end_of_spill().await`（基于 `tokio::sync::Notify` 实现，0 CPU 自旋且完全让出调度器）。实际落盘方法 `spill()` 内部密集读写 I/O 通过 `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)` 执行。
     2. **`RowContainer`、`SortedRowContainer` 与 `SortPartition`（落实 `N3-A1 §3.2` L263 契约）**：Go 的 `SpillDiskAction.Action` 另起后台 goroutine 与读协程通过 `mutexForRowContainer` 竞争读写锁。Rust 中 **`SpillDiskAction::action` 只原子置位 `need_spill = true`**，不派生脱缰任务、也不加锁等待；由容器当前持有者（`BuildWorkerV1`、`MergeJoinExec`、`CTEProducer`、`SortExec::fetch_chunks_unparallel`）在安全点调用 **`spill_if_needed_async(pool).await`**（在没有任何并发浅拷贝或仅在独占可变阶段时通过 `spawn_blocking(BlockingKind::Spill, ...)` 写盘并切换为 `in_disk`，然后清理内存与 `action_spill`）。这样既彻底消除单容器多线程锁争用（保留 Go 在动作顺序上的精确等价语义），又避免 `NoSteal` 死锁与析构竞态。
     3. **只读行句柄生命周期（`HashRowContainer` 与 `MergeJoin::GroupRows`）**：当 `RowContainer` 处于内存态时，`get_row` 借用 `Arc<Chunk>`（`Row<'_>` 或 `RowHandle`）；一旦落盘（`in_disk.is_some()`），单行随机回读需要新分配承载该行的小型/缓冲 `Chunk`。Rust 对 `HashJoinV1` 的 `get_matched_rows_and_ptrs`（同时恢复 `chk_buf` / `chk_buf_size_for_one_probe` 记账，对齐 `hash_table_v1.go:467-510`）以及 `MergeJoin` 的 `GroupRows` 改用受 `RowHandle` / 私有暂存 `Chunk`（如 `GroupRows` 在本地保留最近读回的 `Arc<Chunk>` 缓存行）承载解码后的行数据，保证编译期生命周期成立且零 `unsafe`；在多探查 worker（`ProbeWorkerV1`）并发读盘场景，通过 `spawn_blocking(BlockingKind::Spill, ...)`（或同步短缓存页 + 按块预读）并在读取侧用独立文件偏移随机读 `pread`（Unix `FileExt::read_at` 是无状态并发安全的 `&File` 方法！）。
     4. **`TopNExec` 的 `RowWithError`（`topn.rs:545-546`）**：当前 `topn.rs` 只放 `RowPtr` 进 `result_channel`，默认行必定还在 `self.heap().chunks()` 里；在落盘触发后（`GenerateTopNResultsWhenSpillOnlyOnce` / `generateResultWithMultiWayMerge`），结果行直接来自从磁盘读回的独立 `Chunk`。因此将 `TopNExec` 内部结果类型与 `SortExec` 对齐，改为携带 `RowHandle`（即 `RowWithError<RowHandle>`），内存未落盘时由 `Arc::clone(&heap_chunk)` 构成，落盘时由磁盘回读 `Arc<Chunk>` + `row_idx` 构成，零额外行拷贝。

### 3.5 容器二进制格式（L1 字节对齐）

为兼顾 `#609` 兼容验证与 govec/E2E 字节语义一致，两个底层容器延续 Go `v8.5.8` 的二进制布局（仅用安全小端整数替代 `unsafe.Pointer` 内存强转）：

1. **`DataInDiskByChunks`（`pkg/util/chunk/chunk_in_disk.go:244-273`，单逻辑流 `SpillFile`）**：
   - 元信息在内存中保存 `offset_of_each_chunk: Vec<i64>`、`total_data_size: i64`、`total_row_num: i64`。
   - 每个 `Chunk` 序列化块布局（与 Go 64-bit 架构 `intLen=8, int64Len=8` 一致，小端字节序）：
     - Chunk 头（32B + `selSize`B）：`| numVirtualRows: i64 | capacity: i64 | requiredRows: i64 | selSize: i64 | sel[]: [i64] |`
     - 各列顺序拼接：`ColumnMeta`（32B）：`| length: i64 | nullMapSize: i64 | dataSize: i64 | offsetSize: i64 |` + `nullBitmap: [u8]` + `data: [u8]` + `offsets: [i64]`（与 `tidb-chunk` `N5a`（列存布局规范）完全一致，编码开销接近零拷贝）。
2. **`DataInDiskByRows`（`pkg/util/chunk/row_in_disk.go:212-376`，双 `SpillFile`：数据流 + 偏移流）**：
   - `dataFile`：按行顺序写入 `rowInDisk`：`[sizesOfColumns: [i64; num_cols]（NULL 记为 -1，非 NULL 为列原始字节长度）][非 NULL 列的 raw cell bytes 顺序拼接]`。
   - `offsetFile`：每写入一个 `Chunk` 的各行，连续追加该批每行在 `dataFile` 中的起始逻辑字节偏移 `i64` 序列（8B/行），内存中仅保存 `num_rows_of_each_chunk: Vec<usize>` 与 `row_num_of_each_chunk_first_row: Vec<usize>`。随机读单行（`GetRow(RowPtr)`）只需 O(1) 读取 `offsetFile` 8B 得到行偏移，再一次性向 `dataFile` 读取该行。

---

## 4. 分步拆分计划（可独立合并的 Parts，`<= ~2k` 行）

遵循 `CLAUDE.md` Rule 15（零新块）与 Rule 19（每个 PR 净改代码约 `<= ~2k` 行、可独立过全量 CI 并独立合并），将全部工作拆分为 **10 个必选 Part（编号 1、2、3、4、5a、5b、6a、6b、7、8）与 1 个可选后续 Part（9）**。

### 4.1 拆分总览与精确统计

> **两套桩口径说明**：`tidb-rs-tracker/data/stubs.tsv` 按“函数+符号条目”登记了 **`21`** 条 `D01.10` 桩；而仓库内的 `scripts/check_stub_ratchet.py`（基线 `scripts/stub_ratchet.tsv`）按源码注释与 `blocked("D01.10", ...)` 调用行计数，共有 **`28`** 个标记（`sort.rs`、`sort_spill.rs`、`topn.rs`、`topn_chunk_heap.rs` 的部分桩函数上同时带有注释行与 `blocked()` 返回行，因此比 `stubs.tsv` 多 `7` 个标记）。下表**同时列出两套口径**，并在所有 Part 收尾后精确双双归零（`21/21` 与 `28/28`）。

| Part | 名称与核心范围 | 归属既有块 | 新移植 Go 函数数 | 消除 `stubs.tsv` | 消除 `stub_ratchet`（`28` 基线） | 预估改动量（不含向量） |
|---|---|---|---|--:|--:|--:|
| **Part 1（`SP1`）** | `disk::tempDir`/`tracker` + `sys_storage` + `checksum` + `encrypt` + `SpillFile`（`#609 B2`）+ `GlobalDiskUsageTracker` + `poc-server` CLI/启停接线 + `ExecCtx::session_mem_tracker` | `D00.3`（31）、`D01.7`（5）、`D12.2`、`D05.3`、`D03.1` | **36**（`D00.3` 31 + `D01.7` 5） | 0 | 0（`28 -> 28`） | ~1,500 行 |
| **Part 2（`SP2`）** | `DataInDiskByChunks` 全量读写 + `unparallel HashAggExec` 接入 `session_mem_tracker` 闭环 | `D01.10`（18）、`D12.3` | **18**（`D01.10`） | **2** | **2**（`28 -> 26`） | ~900 行 |
| **Part 3（`SP3`）** | `DataInDiskByRows`（双文件行式落盘、顺序 chunk 与随机 row 读回、`ReaderWithCache`） | `D01.10`（21） | **21**（`D01.10`） | 0 | 0（`26 -> 26`） | ~900 行 |
| **Part 4（`SP4`）** | `RowContainer` 落盘 + `SortedRowContainer` + `SpillDiskAction` / `SortAndSpillDiskAction` + `rowContainerReader` + `iterator4RowContainer` | `D01.10`（37）、`D01.7`（9） | **46**（`D01.10` 37 + `D01.7` 9） | **1** | **1**（`26 -> 25`） | ~1,500 行 |
| **Part 5a（`SP5a`）** | `SortExec` 单/并行落盘、`sortPartition` 落盘、`reloadCursor` 与 `externalSorting` 外部归并 | `D12.5`（27 生产 + 8 测试辅助） | **27**（+8 测试辅助） | **7** | **9**（`25 -> 16`） | ~1,600 行 |
| **Part 5b（`SP5b`）** | `TopNExec` 落盘（`topn_spill` + `topn_worker` + `topn` 多阶段/多路归并 + `RowWithError<RowHandle>`） | `D12.5`（29） | **29** | **6** | **11**（`16 -> 5`） | ~1,600 行 |
| **Part 6a（`SP6a`）** | `pkg/util/serialization`（49）+ `D12.4` 并行聚合落盘序列/反序列化辅助（66）及 7 类聚合函数（30） | `D00.3`（49）、`D12.4` Part S（96） | **145**（`D00.3` 49 + `D12.4` 96） | 0 | 0（`5 -> 5`） | ~1,700 行 |
| **Part 6b（`SP6b`）** | `D12.4` 剩余两大变体文件 `func_first_row.go`（30）与 `func_max_min.go`（36）落盘序列化 | `D12.4` Part S（66） | **66**（`D12.4`） | 0 | 0（`5 -> 5`） | ~1,100 行 |
| **Part 7（`SP7`）** | 并行 `HashAggExec` 落盘与分区恢复（`D12.3` Part C 15 个函数）+ 路由器 `SYNCED_SYSVARS` 并发/并行落盘开关 | `D12.3` Part C（15） | **15**（`D12.3`） | **3** | **3**（`5 -> 2`） | ~1,400 行 |
| **Part 8（`SP8`）** | `HashJoinV1`、`MergeJoin`、`CTE` 落盘接线与 `R51`/`R55`/`R64` 偏差裁定回收 | `D12.6`、`D12.8`、`D12.10` | **2+**（`HashJoinV1` `ActionSpill`/`chk_buf` 等接线及未补录清理） | **2** | **2**（`2 -> 0`） | ~1,400 行 |
| **Part 9（`SP9`，可选后续）** | `CursorRowContainer` 接入 `RowContainer` + `RowContainerReader` + `DefCursorFetchSpillPriority` | `D03.1` | 适配重构（复用 Part 4） | 0 | 0 | ~700 行 |
| **必选合计（Part 1–8）** | — | **全归现有块（0 新块）** | **`D01.10`: 76（100/100）<br>`D01.7`: 14（330/330）<br>`D00.3`: 80<br>`D12.4`: 162（663/663）<br>`D12.3`: 15（100/100）<br>`D12.5`: 56（+8 测试）** | **21 / 21** | **28 / 28** | 每 PR 均 `<= ~1.7k` 行 |

### 4.2 依赖关系 DAG

```mermaid
flowchart LR
  P1["Part 1 (SP1): disk / sys_storage / checksum / encrypt / SpillFile / poc-server / ExecCtx"]
  P2["Part 2 (SP2): DataInDiskByChunks + Unparallel HashAgg Spill"]
  P3["Part 3 (SP3): DataInDiskByRows + ReaderWithCache"]
  P4["Part 4 (SP4): RowContainer Spill / SortedRowContainer / rowContainerReader / iterator4RowContainer"]
  P5a["Part 5a (SP5a): SortExec Spill & External Merge"]
  P5b["Part 5b (SP5b): TopNExec Spill & Multi-Way Merge"]
  P6a["Part 6a (SP6a): util/serialization + aggfuncs spill helpers & 7 aggfuncs"]
  P6b["Part 6b (SP6b): aggfuncs first_row & max_min spill"]
  P7["Part 7 (SP7): Parallel HashAgg Spill / Restore + Router Sync"]
  P8["Part 8 (SP8): HashJoinV1 / MergeJoin / CTE Spill + Retire R51/R55/R64"]
  P9["Part 9 (SP9 Optional): CursorRowContainer Spill (D03.1)"]

  P1 --> P2
  P1 --> P3
  P2 --> P5a
  P2 --> P5b
  P2 --> P7
  P3 --> P4
  P4 --> P8
  P4 --> P9
  P6a --> P6b
  P6b --> P7
  P5a --> P5b
```

说明：Part 2（`DataInDiskByChunks`）与 Part 3（`DataInDiskByRows`）在 Part 1 合入后即可**并行开发**；Part 6a（`serialization` 与基础聚合函数落盘序列化）亦只依赖 `tidb-chunk` 与 `tidb-executor` 现有接口，可与 Part 2–5 **并行推进**。Part 5b 安排在 Part 5a 之后，因为 `TopNExec` 复用 `sort_util` 的 `disk_source` 与多路归并基础设施，但二者可严格控制在各 ~1.6k 行内独立合并。

---

### 4.3 各 Part 详细实施与验收规范

#### Part 1（`SP1`）：`disk`、`sys_storage`、`checksum`、`encrypt`、`SpillFile`（`#609 B2`）与服务端全局接线

- **目标文件**：
  - `crates/memory/Cargo.toml`（`nix` 增 `"fs"` 特性）、`crates/memory/src/lib.rs`、`crates/memory/src/tracker.rs`（公开 `pub fn get_parent(&self) -> Option<Arc<Tracker>>`）
  - `crates/memory/src/disk.rs`（`tempDir.go` 5 个函数 + `tracker.go` 类型别名 `DiskTracker` / 构造函数）
  - `crates/memory/src/sys_storage.rs`（`GetTargetDirectoryCapacity`）
  - `crates/chunk/Cargo.toml`（引入 workspace 既有的 `crc32fast`、`aes`、`cipher`、`tempfile`）、`crates/chunk/src/lib.rs`
  - `crates/chunk/src/checksum.rs`、`crates/chunk/src/encrypt.rs`、`crates/chunk/src/chunk_util.rs`（实现 `#609 B2` `SpillFile` / `diskFileReaderWriter`）
  - `crates/executor/src/exec.rs`（`ExecCtx::session_mem_tracker(&self) -> Option<Arc<Tracker>>`）、`crates/executor/src/select.rs`（`GLOBAL_DISK_USAGE_TRACKER`、`GlobalPanicOnExceed`、在 `reset_context_of_stmt` 将 `vars.disk_root` attach 到 `GLOBAL_DISK_USAGE_TRACKER`）
  - `crates/poc/server/src/main.rs`（`--temp-dir` / `--tmp-storage-path` / `--tmp-storage-quota` 参数、启动目录初始化、容量检查、`GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit` 与停机 `CleanUp`）
- **移植 Go 函数（36 个）**：
  - `D00.3`（31 个）：`disk/tempDir.go`（`CheckAndInitTempDir`、`checkTempDirExist`、`InitializeTempDir`、`CleanUp`、`CheckAndCreateDir` = 5）；`sys/storage/sys_{posix,windows,other}.go`（`GetTargetDirectoryCapacity` 3）；`checksum/checksum.go`（`NewWriter`、`Writer.{AvailableSize,Write,Buffered,Flush,GetCache,GetCacheDataOffset,Close}`、`NewReader`、`Reader.ReadAt` = 10）；`encrypt/aes_layer.go`（`NewCtrCipher`、`NewCtrCipherWithBlockSize`、`CtrCipher.stream`、`NewWriter`、`Writer.{AvailableSize,Write,Buffered,Flush,GetCache,GetCacheDataOffset,Close}`、`NewReader`、`Reader.ReadAt` = 13）。
  - `D01.7`（5 个）：`chunk_util.go`（`diskFileReaderWriter.{initWithFileName,getReader,getSectionReader,getWriter,write}`）。
- **消除 Stubs**：`0`（无功能行为变化，仅基础设施就绪）。
- **验收要点**：
  1. `checksum.rs`（对齐 `checksum_test.go`：单块/跨块/未刷盘尾部、单比特篡改返回 `"error checksum"`）；`encrypt.rs`（对齐 `aes_layer_test.go`：密文 ≠ 明文、随机偏移 `ReadAt` 解密一致、块边界 1024B/16B 一致性）；
  2. `disk.rs`：临时目录权限 `0750`、同目录第二实例被 `_dir.lock` 拒绝并打准确 ERROR 日志、`InitializeTempDir` 保留 `_dir.lock`/`record` 并异步删其余陈旧文件、`CleanUp` 释放锁；
  3. `SpillFile`：文件权限 `0600`、`Drop`（含错误路径与提早丢弃）后文件物理消失且 `DiskTracker` 字节归零、`GLOBAL_DISK_USAGE_TRACKER` 超限精准返回 `"Out Of Quota For Local Temporary Space!"`；
  4. `poc-server` 带过小 `--tmp-storage-quota` 与隔离 `--tmp-storage-path` 的启动测试/二进制校验。

#### Part 2（`SP2`）：`DataInDiskByChunks`（`D01.10`）与单线程 `HashAggExec` 落盘闭环

- **目标文件**：
  - `crates/chunk/src/chunk_in_disk.rs`
  - `crates/executor/src/aggregate/agg_hash_executor.rs`（仅在 `is_unparallel_exec` 时通过 `ctx.session_mem_tracker()` 设置 `self.session_mem_tracker`；并将异步 I/O 调用处通过 `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)` 封装；保持**并行 `HashAggExec` 的 `session_mem_tracker` 暂不注入**至 Part 7）
- **移植 Go 函数（18 个 `D01.10`）**：
  - `chunk_in_disk.go` 剩余全部 18 个条目（与既有的 5 个合计 `23/23`）：`Add`、`FillChunk`、`GetChunk`、`deserializeChunkData`、`deserializeColMeta`、`deserializeColumns`、`deserializeDataToChunk`、`deserializeOffsets`、`deserializeSel`、`getChunkSize`、`initDiskFile`、`readFromFisk`、`serializeChunkData`、`serializeColMeta`、`serializeColumns`、`serializeDataToBuf`、`serializeOffset`、以及 `injectChunkInDiskRandomError`（记为测试不移植边界/以可注入错替代）。
- **消除 Stubs（2 条 `stubs.tsv` / 2 个 `stub_ratchet`）**：
  - `crates/chunk/src/chunk_in_disk.rs:67` `add`
  - `crates/chunk/src/chunk_in_disk.rs:76` `get_chunk`
- **验收要点**：
  1. `chunk_in_disk.rs` 覆盖固定长/变长/Decimal/Time/JSON/Enum/Vector 列、带 `sel` 选择数组（如 `is_full_chk == true` 与稀疏 `sel`）、明文与 `aes128-ctr` 加密往返一致性；
  2. 单线程 `HashAggExec`（`tidb_hashagg_partial_concurrency = 1, tidb_hashagg_final_concurrency = 1` 或含 `DISTINCT` 强制走单线程）：在低 `tidb_mem_quota_query` 下真实落盘多轮恢复，结果与 Go v8.5.8 逐行一致、`EXPLAIN ANALYZE` 显式非零 `disk`、结束后临时文件清理且 `mem_tracker`/`disk_tracker` 归零；`tidb_enable_tmp_storage_on_oom=OFF` 时返回 `8175`；`tidb_mem_oom_action=LOG` 仅打日志且成功完成；
  3. 同步校验 `issue_605_group_by_mem_quota_query_returns_8175` 及全部现有聚合测试全绿无回归。

#### Part 3（`SP3`）：`DataInDiskByRows`（`D01.10`）

- **目标文件**：
  - `crates/chunk/src/row_in_disk.rs`（新增模块）与 `crates/chunk/src/lib.rs`
  - `crates/chunk/src/chunk_util.rs`（完善 `SpillFile::reader_with_cache()` 对应 `ReaderWithCache`，支持在未刷满 1024B 校验/加密块时透明读取未刷缓存数据）
- **移植 Go 函数（21 个 `D01.10`）**：
  - `row_in_disk.go` 全部 21 个函数：`NewDataInDiskByRows`、`DataInDiskByRows.{Add,Close,GetChunk,GetDiskTracker,GetRow,GetRowAndAppendToChunk,Len,NumChunks,NumRowsOfChunk,getOffset,initDiskFile}`、`chunkInDisk.WriteTo`、`chunkInDisk.getOffsetsOfRows`、`offsetsOfRows.WriteTo`、`rowInDisk.{ReadFrom,WriteTo}`、`convertFromRow`、`diskFormatRow.toRow`、`NewReaderWithCache`、`ReaderWithCache.ReadAt`。
- **消除 Stubs**：`0`（`row_container.rs` 中的 `DataInDiskByRows` 占位枚举留至 Part 4 删除）。
- **验收要点**：
  1. `DataInDiskByRows`：混合 NULL 与非 NULL（含全空 NULL 行与极长 VARCHAR/BLOB 跨多 1024B 加密块）、`Add` 后立刻未 Close 时通过 `ReaderWithCache` 执行 `GetRow`/`GetChunk` 读回、追加至已有目标 `Chunk`（满容自动分新 `Chunk`）、`Close` 后移除两个临时文件（`dataFile` + `offsetFile`）且 `diskTracker` 归零；
  2. 明文与 `aes128-ctr` 加密双模式全测；字节篡改验证返回 checksum 错误；超配额验证 `diskTracker.consume` 返回 `"Out Of Quota For Local Temporary Space!"`。

#### Part 4（`SP4`）：`RowContainer` 落盘、`SortedRowContainer`、`rowContainerReader` 与 `iterator4RowContainer`

- **目标文件**：
  - `crates/chunk/src/row_container.rs`（移除 `pub enum DataInDiskByRows {}` 桩，替换自 `crate::row_in_disk::DataInDiskByRows`；补全 `RowContainer` 落盘方法、`SpillDiskAction`、`SortedRowContainer` 与 `SortAndSpillDiskAction`）
  - `crates/chunk/src/row_container_reader.rs`（新增 `RowContainerReader`，实现 `NoSteal`-安全异步预取或 `BlockingPool` 驱动的分块前向迭代器）
  - `crates/chunk/src/iterator.rs`（新增 `Iterator4RowContainer`，补齐 `D01.7` 遗留的 9 个函数）
  - `crates/chunk/src/lib.rs`
- **移植 Go 函数（37 个 `D01.10` + 9 个 `D01.7` = 46 个）**：
  - `D01.10`（`row_container.go` 29 + `row_container_reader.go` 8）：`RowContainer.{SpillToDisk,spillToDisk,hasEnoughDataToSpill,ActionSpill,ActionSpillForTest,AlreadySpilledSafeForTest,GetRowAndAlwaysAppendToChunk}`、`SpillDiskAction.Action`、`baseSpillDiskAction.{action,GetPriority,Reset,WaitForTest,getStatus,setStatus}`、`NewSortedRowContainer`、`SortedRowContainer.{Add,Close,Sort,SpillToDisk,hasEnoughDataToSpill,ActionSpill,ActionSpillForTest,GetMemTracker,GetSortedRow,GetSortedRowAndAlwaysAppendToChunk,keyColumnsLess,lessRow}`、`SortAndSpillDiskAction.{Action,WaitForTest}`；`NewRowContainerReader`、`rowContainerReader.{Next,Current,End,Error,Close,initializeChannel,startWorker}`。
  - `D01.7`（`iterator.go` 9）：`NewIterator4RowContainer`、`iterator4RowContainer.{Len,setNextPtr,Begin,Next,Current,End,ReachEnd,Error}`。
- **异步/并发映射细节（`N3-A1` 对齐）**：
  - `SpillDiskAction::action` 与 `SortAndSpillDiskAction::action` 仅在满足 `hasEnoughDataToSpill` 时非阻塞设 `NeedSpill` 状态并立刻返回；容器提供 `pub fn need_spill(&self) -> bool` 与 `pub async fn spill_if_needed(&mut self, pool: Option<&BlockingPool>) -> Result<(), Error>`（通过 `spawn_blocking(BlockingKind::Spill, ...)` 写盘并切换 `in_disk`、置 `Action` 节点完毕状态），同时保留同步测试辅助入口 `spill_to_disk()` 供纯同步单元测试调用；
  - `SortedRowContainer::Sort` 中的每 `10240` 次比较检查（`SignalCheckpointForSort`）保持通过 `mem_tracker.handle_kill_signal()` 返回 `Result` 提前中止排序。
- **消除 Stubs（1 条 `stubs.tsv` / 1 个 `stub_ratchet`）**：
  - `crates/chunk/src/row_container.rs:34` `DataInDiskByRows`
- **验收要点**：
  1. `RowContainer` 落盘前后 `Add`/`GetChunk`/`GetRow`/`NumRow`/`Reset`/`Close` 全生命周期测试、`SortedRowContainer` `<=10%` 限额不落盘回退 vs `>10%` 排序落盘、排序中途触发 `SqlKiller`、`rowContainerReader` 早关闭与磁盘错误传播、`iterator4RowContainer` 跨空 chunk 与错误传播测试；
  2. 将 `D01.10`（100/100）与 `D01.7`（330/330）在容器层收口。

#### Part 5a（`SP5a`）：`SortExec` 落盘与外部多路归并（`D12.5`）

- **目标文件**：
  - `crates/executor/src/sortexec/sort_spill.rs`
  - `crates/executor/src/sortexec/sort_partition.rs`
  - `crates/executor/src/sortexec/sort_util.rs`（`DiskSource`、实现 `reload_cursor`）
  - `crates/executor/src/sortexec/parallel_sort_spill_helper.rs`
  - `crates/executor/src/sortexec/sort.rs`（`external_sorting`、`open` 接入 `ctx.session_mem_tracker()`、`switch_to_new_sort_partition`、`fetch_chunks_unparallel`、`fetch_chunks_parallel`、`generate_result`、`generate_result_from_disk`、`spill_sorted_rows_in_memory`）
- **移植 Go 函数（`D12.5` Sort 部分 27 个生产函数 + 8 个测试辅助，并实现已占位桩 `spill` / `spill_impl` / `reload_cursor`）**：
  - `sort.go`（`externalSorting`，并激活已有 `generateResultFromDisk` 路径）；
  - `sort_partition.go`（10：`actionSpill`、`getDiskTracker`、`getIsSpillingNoLock`、`hasEnoughDataToSpill`、`isSpillTriggered`、`isSpillTriggeredNoLock`、`setIsSpilling`、`setSpillTriggered`、`spillToDisk`、`spillToDiskImpl`）；
  - `sort_spill.go`（8：`hasEnoughDataToSpill`、`newParallelSortSpillDiskAction`、`parallelSortSpillAction.{Action,GetPriority,actionImpl}`、`sortPartitionSpillDiskAction.{Action,GetPriority,executeAction}`）；
  - `parallel_sort_spill_helper.go`（8：`initForSpill`、`isInSpillingNoLock`、`isNotSpilledNoLock`、`releaseMemory`、`setInSpilling`、`setNeedSpillNoLock`、`setNotSpilled`、`spillTmpSpillChunk`；并落实 `spill` 与 `spillImpl`）；
  - 8 个排序 `*ForTest`（含对既有已实现方法的 tracker 补录：`GetSortPartitionListLenForTest`、`InitUnparallelModeForTest`、`numRowInMemoryForTest`，与新增 `GetRowNumInOnePartitionDiskForTest`、`GetRowNumInOnePartitionMemoryForTest`、`IsSpillTriggeredInOnePartitionForTest`、`SetSmallSpillChunkSizeForTest`、`numRowInDiskForTest`）。
- **异步/并发细节（`NoSteal` 安全）**：
  - `SortPartitionSpillDiskAction` 不再在 `Action` 内直接派生不受 `ExecPool` 管理的 goroutine 竞争锁：在 `SortExec::fetch_chunks_unparallel` 循环写入前/后检查 `cur_partition.need_spill()` 并以 `spawn_blocking(BlockingKind::Spill, ...)` 完成排序写盘、切换 `cur_partition`；
  - `ParallelSortSpillAction` 非阻塞设置 `NeedSpill`，`fetch_chunks_parallel`、`parallel_sort_worker` 与 `generate_result` 在异步循环点调用 `spill_helper.wait_for_spill_done().await` 并在 `spawn_blocking(BlockingKind::Spill, ...)` 内执行 worker 局部排序与多路写盘；
  - 并行与单线程两种路径在 `SortExec::close` 均显式 `set_finished()` 并释放磁盘临时文件。
- **消除 Stubs（7 条 `stubs.tsv` / 9 个 `stub_ratchet`）**：
  - `parallel_sort_spill_helper.rs:76` `spill`、`parallel_sort_spill_helper.rs:84` `spill_impl`
  - `sort.rs:384/386` `external_sorting`、`sort.rs:446` `switch_to_new_sort_partition`、`sort.rs:844` `open`
  - `sort_spill.rs:26/28` `action`
  - `sort_util.rs:330` `reload_cursor`
- **验收要点**：单线程多分区落盘外部归并、并行排序读取期与输出期两次切入落盘（`generateResultFromMemory` 转 `spillSortedRowsInMemory`）、`< 10%` 限额时回退触发 `8175`、盘满触发 `"Out Of Quota For Local Temporary Space!"`、`Close` / `Drop` 零泄漏。

#### Part 5b（`SP5b`）：`TopNExec` 落盘与多路归并（`D12.5`）

- **目标文件**：
  - `crates/executor/src/sortexec/topn_spill.rs`（新增）
  - `crates/executor/src/sortexec/topn_worker.rs`（新增）
  - `crates/executor/src/sortexec/topn.rs`（接入 `ctx.session_mem_tracker()`，落实阶段 1 堆落盘、阶段 2 并发 worker 落盘、`RowWithError<RowHandle>` 结果队列、`generateResultWithMultiWayMerge`、`GenerateTopNResultsWhenSpillOnlyOnce`）
  - `crates/executor/src/sortexec/topn_chunk_heap.rs`（移植 `TestKillSignalInTopN`）
- **移植 Go 函数（`D12.5` TopN 29 个生产函数 + `topn.rs` 测试状态校验）**：
  - `topn_spill.go`（15）：`newTopNSpillerHelper`、`topNSpillAction.{Action,GetPriority}`、`topNSpillHelper.{addInDisk,close,isInSpillingNoLock,isNotSpilledNoLock,isSpillNeeded,isSpillTriggered,setInSpilling,setNeedSpillNoLock,setNotSpilled,spill,spillHeap,spillTmpSpillChunk}`；
  - `topn_worker.go`（5 生产）：`newTopNWorker`、`topNWorker.{initWorker,fetchChunksAndProcess,fetchChunksAndProcessImpl,run}`（`injectFailPointForTopNWorker` 不移植）；
  - `topn.go`（9 落盘相关，含已有 2 个在内存阶段无落盘分支基础上补全落盘路径）：`GenerateTopNResultsWhenSpillOnlyOnce`、`checkSpillAndExecute`、`executeTopNWhenNoSpillTriggered`、`executeTopNWhenSpillTriggered`、`generateResultWithMultiWayMerge`、`generateTopNResultsWhenNoSpillTriggered`、`generateTopNResultsWhenSpillTriggered`、`spillRemainingRowsWhenNeeded`、`spillTopNExecHeap`（另 `InitTopNExecForTest`、`GetResultForTest`、`SetTruncateKeyMetasForTest` 及 `topn.rs` 已有的 4 个 `*ForTest` 在收尾时一并清理对齐）。
- **消除 Stubs（6 条 `stubs.tsv` / 11 个 `stub_ratchet`）**：
  - `topn.rs:312/314` `fetch_chunks_from_child`、`topn.rs:318/320` `spill_top_n_exec_heap`、`topn.rs:323/325` `execute_top_n_when_spill_triggered`、`topn.rs:391/393` `generate_top_n_results_when_spill_triggered`、`topn.rs:513` `open`
  - `topn_chunk_heap.rs:258/260` `test_kill_signal_in_top_n`
- **验收要点**：阶段 1 `loadChunksUntilTotalLimit` 触发落盘、阶段 2 堆替换期（`inMemoryThenSpillFlag = false` 保留 `offset` 前缀跳过逻辑）与结果发送阶段中途触发落盘（`inMemoryThenSpillFlag = true`）、单次落盘直读（`GenerateTopNResultsWhenSpillOnlyOnce`）与多次落盘 `DiskSource` 多路归并 + `Offset/Count` 边界测试、`TestKillSignalInTopN`、`<= 10%` 限额返回 `8175`。

#### Part 6a（`SP6a`）：`pkg/util/serialization`（`D00.3`）+ `D12.4` 并行聚合落盘序列/反序列化辅助与 7 类聚合函数

- **目标文件**：
  - `crates/chunk/src/serialization/{mod,common_util,serialization_util,deserialization_util}.rs` + `crates/chunk/src/lib.rs`
  - `crates/executor/src/aggfuncs/spill_serialize_helper.rs`（新增）
  - `crates/executor/src/aggfuncs/spill_deserialize_helper.rs`（新增）
  - `crates/executor/src/aggfuncs/mod.rs`（`AggFunc` trait 增加 `serialize_partial_result`、`deserialize_partial_result`、`deserialize_partial_result_common`）
  - `crates/executor/src/aggfuncs/func_{sum,avg,count,bitfuncs,group_concat,json_arrayagg,json_objectagg}.rs`
- **移植 Go 函数（49 个 `D00.3` + 96 个 `D12.4` Part S = 145 个）**：
  - `D00.3`（`pkg/util/serialization` 全量 49 个）：`PosAndBuf.Reset`、`deserializeBuffer`、`serializeBuffer` 与 23 对 `Serialize*` / `Deserialize*`（`Bool`、`Byte`、`Int`、`Int8`、`Uint8`、`Int32`、`Uint32`、`Int64`、`Uint64`、`Float32`、`Float64`、`MyDecimal`、`Time`、`GoTimeDuration`/`TimeDuration`、`TypesDuration`、`JSONTypeCode`、`BinaryJSON`、`Set`、`Enum`、`Opaque`、`String`、`BytesBuffer`、`Interface`）。注：`Interface` 中时间/Decimal/Duration/JSON 字节布局严格对齐 Go `serialization_util.go` 以便后续与并行 `HashAgg` / `govec` 一一对应。
  - `D12.4`（96 个）：`spill_serialize_helper.go`（33）+ `spill_deserialize_helper.go`（33）+ `aggfuncs.go`（3：`baseAggFunc.{SerializePartialResult,DeserializePartialResult}`、`deserializePartialResultCommon`）+ `func_sum.go`（6）+ `func_avg.go`（6）+ `func_count.go`（3）+ `func_bitfuncs.go`（3）+ `func_group_concat.go`（3）+ `func_json_arrayagg.go`（3）+ `func_json_objectagg.go`（3）。
- **消除 Stubs**：`0`（方法已挂接至 `AggFunc`，待 Part 7 调用）。
- **验收要点**：`serialization` 往返编解码单测（含边界数字、MyDecimal、Time/Duration/BinaryJSON/Opaque/Enum/Set 及 Go `govec` 向量）；各已移植聚合函数 `Alloc -> Update -> SerializePartialResult -> Chunk -> DeserializePartialResult -> MergePartialResult -> AppendFinalResult2Chunk` 全往返一致性与零 `unsafe` 校验。

#### Part 6b（`SP6b`）：`D12.4` 剩余两大类聚合函数落盘序列化（`func_first_row.go` + `func_max_min.go`）

- **目标文件**：
  - `crates/executor/src/aggfuncs/func_first_row.rs`
  - `crates/executor/src/aggfuncs/func_max_min.rs`
- **移植 Go 函数（66 个 `D12.4` Part S，将 `D12.4` 推进至 `663/663`）**：
  - `func_first_row.go`（30 个方法：`firstRow4{Int,Float32,Float64,Decimal,String,Time,Duration,JSON,Enum,Set}` 10 个变体 × `{SerializePartialResult, DeserializePartialResult, deserializeForSpill}`）
  - `func_max_min.go`（36 个方法：`maxMin4{Int,Uint,Float32,Float64,Decimal,String,Time,TimeSliding,Duration,JSON,Enum,Set}` 12 个变体 × `{SerializePartialResult, DeserializePartialResult, deserializeForSpill}`）
- **消除 Stubs**：`0`。
- **验收要点**：全类型变体 `FIRST_ROW` / `MAX` / `MIN` 落盘序列化/反序列化往返测试（含 `isNull` / `hasGotValue` 标志位、NULL 与非 NULL 混排、变长 String/Enum/Set/JSON/Decimal），确认 `D12.4` 收口 `663/663`。

#### Part 7（`SP7`）：并行 `HashAggExec` 落盘与磁盘恢复（`D12.3` Part C）+ 路由器同步

- **目标文件**：
  - `crates/executor/src/aggregate/agg_spill.rs`（新增/补充并行恢复与异步/阻塞写盘控制）
  - `crates/executor/src/aggregate/agg_hash_partial_worker.rs`（`prepare_for_spill`、`spill_data_to_disk`、`spill_data_to_disk_impl`、`spill_remaining_data_to_disk` 及 `spill_partial_result` 辅调）
  - `crates/executor/src/aggregate/agg_hash_final_worker.rs`（`get_input_from_disk`、`restore_data_from_disk`，实现 `run` 与 `send_final_result` 磁盘分支）
  - `crates/executor/src/aggregate/agg_hash_executor.rs`（实现 `spill`、在 `init_for_parallel_exec` 接通 `ctx.session_mem_tracker()`、调整 `wait_for_spill_and_spill_if_needed`、`fetch_child_data` 与 `parallel_exec`；并将缺序列化器的聚合函数按 §6.3 裁定安全门控）
  - `crates/poc/session/src/router/sync.rs`、`crates/poc/session/src/lib.rs`（将 `tidb_enable_parallel_hashagg_spill`、`tidb_hashagg_partial_concurrency`、`tidb_hashagg_final_concurrency`、`tidb_executor_concurrency` 加入 `SYNCED_SYSVARS` 与 `IGNORED_SYSVARS`）
- **移植 Go 函数（15 个 `D12.3`，将 `D12.3` 推进至 `100/100`）**：
  - `agg_hash_executor.go`（1：`HashAggExec.spill`）
  - `agg_hash_partial_worker.go`（4：`HashAggPartialWorker.{prepareForSpill,spillDataToDisk,spillDataToDiskImpl,spillRemainingDataToDisk}`）
  - `agg_hash_final_worker.go`（2：`HashAggFinalWorker.{getInputFromDisk,restoreDataFromDisk}`）
  - `agg_spill.go`（8：`parallelHashAggSpillHelper.{addListInDisks,getListInDisks,getNextPartition,processRow,restoreFromOneSpillFile,restoreOnePartition,setInSpilling,setSpillTriggered}`；其中部分骨架此前已在 Part B 预置或需于本 Part 完成 `part_funcs.tsv` 实盘录入口径）
- **消除 Stubs（3 条 `stubs.tsv` / 3 个 `stub_ratchet`）**：
  - `agg_hash_executor.rs:1028` `spill`
  - `agg_hash_final_worker.rs:239` `send_final_result`
  - `agg_hash_final_worker.rs:283` `run`
- **验收要点**：
  1. 并行 `HashAgg` 在软限额（`0.8 * hard_limit` 且 `>= 0.2 * hard_limit`）多轮连续落盘 256 分区到 `DataInDiskByChunks` 并由各 `FinalWorker` 从盘逐区恢复再聚合，输出与单线程/Go v8.5.8 逐行一致（含全 NULL、空输入 `default_val`、`COUNT/SUM/AVG/GROUP_CONCAT/MAX/MIN/FIRST_ROW/JSON_*AGG`）；
  2. `tidb_enable_parallel_hashagg_spill = OFF` 时不触发并行落盘而于硬限额返回 `8175`；极端配额 `tidb_mem_quota_query = 1` 触发硬限额 `8175`（`issue_605_group_by_mem_quota_query_returns_8175` 仍通过）。

#### Part 8（`SP8`）：`HashJoinV1`、`MergeJoin`、`CTE` 落盘接线与裁定回收（`R51`/`R55`/`R64`）

- **目标文件**：
  - `crates/executor/src/join/hash_table_v1.rs`（新增 `ActionSpill`、`AlreadySpilledSafeForTest`、恢复 `chk_buf`/`chk_buf_size_for_one_probe` 与 `GetOneMatchedRow` / `GetMatchedRowsAndPtrs` 落盘后只读缓冲记账；补充 `D12.6` 已移植 `GetNullBucketRows` 与 3 个 NAAJ 方法在 tracker 的补录）
  - `crates/executor/src/join/hash_join_v1_core.rs`、`crates/executor/src/join/hash_join_v1.rs`（`prepare_row_container` 注册 `action_spill`；`build_hash_table_for_list` 每次 `put_chunk` 后异步检查并 `spill_if_needed(&pool).await`；`close` 中调用 `action_spill.set_finished()` 并 `unbind`）
  - `crates/executor/src/join/merge_join_core.rs`、`crates/executor/src/join/merge_join.rs`（`MergeJoinTable::init` 注册 `rc.action_spill()`；异步检查点推进 `rc.spill_if_needed(&pool).await`；`GroupRows` 在 `rc` 已落盘时从 `in_disk` 读出带缓存 `Arc<Chunk>` 的行并在 `error()` 正确暴露磁盘错误）
  - `crates/executor/src/cteutil.rs`、`crates/executor/src/cte.rs`（实现 `StorageRC::{action_spill, spill_if_needed}` 与已落盘态下的 `add`/`get_chunk`/`get_row`；`setup_cte_storage_tracker` 注册 `action_spill` 至 `ctx.session_mem_tracker()`；`CteProducer` 写循环异步落盘及 Drop/Close 解绑）
  - `docs/testing/rulings.toml`、`docs/testing/rulings_pushdown.tsv`、`docs/architecture/engineering.md`（删去 `R51`、`R55`、`R64` 并将原测试改写为覆盖小配额落盘成功与 `tidb_enable_tmp_storage_on_oom=OFF` 返回 `8175`）
- **消除 Stubs（2 条 `stubs.tsv` / 2 个 `stub_ratchet`，至此 `D01.10` `21/21` 与 `28/28` 全部清零）**：
  - `crates/executor/src/join/hash_join_v1_core.rs:133` `prepare_row_container`
  - `crates/executor/src/join/merge_join_core.rs:355` `init`
- **验收要点**：`HashJoinV1`（Inner/Left/Right/Semi/Anti/NAAJ）构建侧落盘探查、`MergeJoin` 超大内表同键分组落盘与跨 `chunk` 分组拼接、`CTE` 普通与递归 CTE 多轮迭代存储落盘（对齐 `R64` 证据中的 20 万行递归 CTE 低配额场景），全量对照 Go v8.5.8 无偏差。

#### Part 9（`SP9`，可选后续收尾）：`CursorRowContainer` 服务端游标落盘（`D03.1`）

- **目标文件**：`crates/server/src/cursor.rs`、`docs/compatibility.md`（收口第 90 行兼容差距）。
- **设计要点**：将 `crates/server/src/cursor.rs` 内部的 `Vec<Chunk>` 替换为 `tidb_chunk::RowContainer` + `RowContainerReader`，将 `ActionWithPriority(rc.action_spill(), DefCursorFetchSpillPriority)`（优先级 `3`）挂载至 `QueryCtx` 提供的 `mem_root`（注意 `crates/server` 仅通过 `driver::QueryCtx` 边界访问会话资源，需确保 `COM_STMT_CLOSE` / 错误清理时解除注册并调用 `rc.close()`）。待 Part 8 合入及裁定清理完成后另起独立 PR 实施，不阻塞主线收口。

---

## 5. E2E 验证与验收标准

Part 1–8 在完成各自单测外，**每当对应执行器落盘上线（Part 2、5a、5b、7、8）均须通过完整端到端 SQL 验证**（以 `poc-server` 与本地 `TiDB v8.5.8` 实例并排对比，同时支持 `--runtime-topology=steal` 与 `no-steal`）。

### 5.1 必须覆盖的 6 类 E2E 场景（跨全部 6 类算子）

目标算子矩阵：单线程 `HashAgg`（`DISTINCT` 或 `concurrency=1`）、并行 `HashAgg`、单线程 `Sort`、并行 `Sort`、`TopN`、`HashJoinV1`、`MergeJoin`、普通与递归 `CTE`。

| 序号 | 场景配置 | 预期结果与可观测判定 |
|---|---|---|
| **1. 正常落盘与结果/观测对齐** | 启动参数含独立 `--tmp-storage-path`，`SET @@tidb_mem_quota_query = <触发落盘但能容纳基础页的合理小值>`（例如 `64KB`–`2MB`），`tidb_enable_tmp_storage_on_oom = ON` | 查询成功返回全部数据，行结果与 `TiDB v8.5.8` 完全一致（排序类逐行比对、聚合类按排序键/集合比对）；`EXPLAIN ANALYZE` 对应算子显示有效非零 `disk`（`FormatBytes`）与 `memory`；查询结束（含 `StmtCtx` 重置与结果集关闭）后 `--tmp-storage-path` 目录下 **0 个残留文件** |
| **2. 关闭落盘触发 `8175`** | 同第 1 项数据量与低配额，全局设置 `tidb_enable_tmp_storage_on_oom = OFF`（`tidb_mem_oom_action = 'CANCEL'`） | 语句不写盘、直接以 `ERROR 8175` 失败（含精确 `[conn=<id>]` 后缀，全文本与 Go 一致）；`vars.mem_root` / `vars.disk_root` 在错误返回后无遗留子 tracker 或残留 action；下一条正常配额查询立即成功 |
| **3. `LOG` 模式降级放行** | `tidb_enable_tmp_storage_on_oom = OFF` 且 `tidb_mem_oom_action = 'LOG'` | 语句不返回 `8175`，完整返回正确数据；服务端日志恰好输出一次对应 `mem_exceed_error`（`8001` 格式化文本）告警 |
| **4. 临时空间配额上限触发** | 以小配额 `--tmp-storage-quota=<N>` 启动节点后执行第 1 项超额落盘查询 | 语句在写出超过上限后立刻失败并返回 Go 精确文本 `"Out Of Quota For Local Temporary Space!"`；失败后已写的半截临时文件立刻被 Drop 删除，释放配额后后续落盘查询恢复可用 |
| **5. 磁盘加密与校验损坏检测** | 配置 `security.spilled-file-encryption-method = "aes128-ctr"` 后触发真实大查询落盘；另附单测/白盒校验对已写落盘文件篡改 1 字节 | `aes128-ctr` 模式下落盘查询结果与明文模式完全一致，且盘上文件不含明文记录字符串；磁盘任意 1024B 校验块字节翻转立即触发 `"error checksum"` 错误而非返回错误数据 |
| **6. 中途 `KILL` 与异步 Future `Drop` 清理** | 在大落盘查询执行期触发 `KILL QUERY <conn_id>` 或客户端主动断开连接 | 查询立即终止；`steal` 与 `no-steal` 运行时均无死锁或 panic；临时目录 **0 个遗留文件**，`mem_root` / `disk_root` / `GLOBAL_DISK_USAGE_TRACKER` 全部归零 |

### 5.2 路由器系统变量白名单要求

当前 `crates/poc/session/src/router/sync.rs:17-79`（`SYNCED_SYSVARS`）仅包含了 `tidb_mem_quota_query`。为了让纯 SQL E2E 通过 `--new-stack=strict|fallback` 直接使用：
- `SET @@tidb_executor_concurrency = ...`
- `SET @@tidb_hashagg_partial_concurrency = ...` / `tidb_hashagg_final_concurrency = ...`
- `SET @@tidb_enable_parallel_hashagg_spill = ...`

需要在 Part 7 将上述 4 个（`sysvar_data.rs` 与新栈钩子早已完备的）会话变量补充到 `SYNCED_SYSVARS` 与 `IGNORED_SYSVARS`；而全局变量 `tidb_enable_tmp_storage_on_oom` 与 `tidb_mem_oom_action` 属于 `ScopeGlobal`（已在 `READONLY_MEMORY_GLOBAL_SYSVARS` 支持通过 cluster/全局配置同步；在单节点 E2E 亦可在测试框架通过原子全局状态或集群 `SET GLOBAL` 配置切换）。

---

## 6. 已知差异、偏差裁定回收（`R51`/`R55`/`R64`）与待决项

### 6.1 已知差异（vs Go `v8.5.8`）

1. **内存计量口径（延续例外 `A1`）**：Go 算子调用手写估算公式 `Consume(delta)`（`pkg/executor/aggregate/agg_hash_executor.go:798` 等）；Rust 按 `A1 §3.5` 通过 `TrackedAlloc` 记录实际分配字节数，因此**同一 `tidb_mem_quota_query` 下触发落盘/触发 `8175` 的临界数据行数可能存在带宽内差异（`[0.3×, 1.5×]`）**，E2E 与单测允许按实际触发边界重新标定配额。
2. **落盘同步原语改为非阻塞标志 + 异步等待（`NoSteal` 防死锁）**：Go 的 `SpillDiskAction.Action`（`row_container.go:437`）、`sortPartitionSpillDiskAction`（`sort_spill.go:48`）、`parallelSortSpillAction`（`sort_spill.go:98`）、`topNSpillAction`（`topn_spill.go:270`）、`ParallelAggSpillDiskAction`（`agg_spill.go:365`）在 `Action` 内调用 `sync.Cond.Wait()` 或同步阻塞派生写盘。Rust 按 `N3-A1 §3.2` L263 改为 `Action` 只置状态标志（并在 `NoSteal` 下绝不阻塞当前执行线程），由异步任务通过 `Notify::await` 与 `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)` 完成文件 I/O。内部并发调度机制不同，外部 SQL 行为、动作优先级与报错语义一致。
3. **修复 Go `DataInDiskByChunks.Add` 内部 `offWrite` 双重累加（仅内部状态差异）**：Go `pkg/util/chunk/chunk_util.go:254`（`diskFileReaderWriter.write`）与 `pkg/util/chunk/chunk_in_disk.go:123`（`DataInDiskByChunks.Add`）对同一批写入先后两次累加 `offWrite`。Rust 的 `SpillFile`（#609 B2）在底层统一计数一次逻辑字节长度，内部偏移更精准，外部字节流格式与读回行为一致。
4. **全局磁盘超限由 `panic` 改为结构化 `Err`（`N3 §3.4`，`L2`）**：Go `pkg/executor/select.go:180` 在 `globalPanicOnExceed.Action` 直接执行 `panic("Out Of Quota For Local Temporary Space!")` 并依赖外层 `recover()` + `GetRecoverError` 转为错误；Rust `Tracker::consume` 按 `N3 §3.4` 与 `L2` 改为返回 `Result<(), Error>`（错误文本逐字相同，避免触发 `panic_guard` 产生无谓栈捕获与状态损坏）。
5. **消除 Go `unsafe.Pointer` 内存强转**：Go `pkg/util/chunk/chunk_in_disk.go:196-326` 与 `pkg/util/serialization/*.go` 用 `unsafe.Pointer` 直接读取 `int`/`int64`/`float64` 内存字节；Rust 在维持完全一致的 64 位小端二进制格式前提下改用安全切片与 `from_le_bytes`/`to_le_bytes`，满足全栈 `#![deny(unsafe_code)]`。
6. **临时文件权限与 RAII 清理增强**：Go 通过 `os.CreateTemp` 默认建 `0600` 文件并依赖显式 `Close()` 内 `os.Remove` 清理；Rust `SpillFile` 使用 `tempfile::Builder`（`0600` + `O_EXCL`）并通过 `Drop` 守卫确保即便发生异步任务取消、`KILL` 或提前报错退出，也即时删文件并归零 `DiskTracker`。

### 6.2 偏差裁定与文档清理计划

| 文档 / 记录 | 回收或清理内容 | 执行时机 |
|---|---|---|
| `docs/testing/rulings.toml` | 删除临时偏差裁定 `R51`（`L768-779` `hash-join-build-side-over-quota-without-spill`）、`R55`（`L826-837` `merge-join-inner-group-over-quota-without-spill`）与 `R64`（`L954-965` `cte-storage-over-quota-without-spill`） | 随 **Part 8** 合并一并删除（并保留/改写对应的落盘 + `tidb_enable_tmp_storage_on_oom=OFF -> 8175` 测试） |
| `docs/testing/rulings_pushdown.tsv` | 删除第 78、82、90 行对 `R51`、`R55`、`R64` 的登记 | 随 **Part 8** 同步删除 |
| `docs/architecture/engineering.md` | 删除 §7.1（`L129`）`R51/R55/R64` 行，更新 §7.3（`L149` 落盘状态改为已完成）与 §9.4 第 4 条（`L199`） | 随 **Part 8** 同步更新 |
| `docs/compatibility.md` | 将第 90 行（`CursorRowContainer`）文本中的 `chunk.ListInDisk` 更正为 Go 实际使用的 `chunk.RowContainer` + `chunk.NewRowContainerReader`；若实施可选 Part 9，则在 Part 9 合并后删除第 90 行兼容差距条目 | 文档勘误可随 Part 4；条目删除随可选 Part 9 |
| GitHub Issue `#344` 与 `#605` | `#605` 已在本 PR 前通过 `precheck.rs` 与 `issue_605_group_by_mem_quota_query_returns_8175` 核实关闭（仅留 `WITH ROLLUP` 见总表）；`#344` 在主线 A（Part 8）与主线 B（Part 7）全部合入、21/21 桩归零后关闭并清理旧注释 | Part 2/5a/5b/7/8 随各 Part 渐进清理；`#344` 于主线 A/B 均收口后关闭 |
| `tidb-rs-tracker` | 每个 Part 合并前按 `CLAUDE.md` Rule 3 运行 `parts.py scan --write` 与 `check_stub_ratchet.py --write`，并补全早期已移植但漏登记的符号（`topn.rs` 4 个 `*ForTest`、`sort_partition.rs` `numRowInMemoryForTest`、`hash_join_v1` 的 `GetNullBucketRows` + 3 个 NAAJ 方法、`cte.rs`/`cteutil.rs` 已移植部分），最终使 `D01.10`（100/100）、`D01.7`（330/330）、`D12.3`（100/100）、`D12.4`（663/663）、`D12.8`（12/12）等全数收敛并更新 `blocks_done.tsv` | 按 Part 伴随提交 |

### 6.3 维护者已定（Maya `2026-12-16` 确认，见 `tasks.md`）

1. **`D12.4` §8 第 2 条：无序列化实现的聚合函数在并行 HashAgg 落盘时的处理（已定）**
   - **事实**：`VAR_POP`/`VAR_SAMP`/`STDDEV_POP`/`STDDEV_SAMP`（非 DISTINCT）、`APPROX_COUNT_DISTINCT`、`APPROX_PERCENTILE` 以及 `VECTOR` 类型的 `FIRST_ROW`/`MAX`/`MIN` 在 Go `pkg/executor/builder.go` 允许走并行 `HashAgg`，但它们在 `pkg/executor/aggfuncs/aggfuncs.go:230-235` 仅继承了 `baseAggFunc` 空序列化实现：落盘时列长度为 0（`agg_hash_partial_worker.go` 跳过写入），恢复时 `DeserializePartialResult` 返回 `nil` 导致 `agg_spill.go:301,315` 下标越界 panic。
   - **结论**：在 **Part 7** 开工前先在本地 Go `v8.5.8` 上实测复现。若确实复现 panic 或结果错误，开英文 issue 并按宪章第九条第 3 款走 ruling，对包含未实现序列化器的聚合函数关闭并行落盘（退回非落盘路径或走硬限额 `8175`，以 Go 不 panic 时的行为为准）；若复现不了，则与 Go 完全对齐。
2. **`poc-server` CLI 参数（已定）**
   - **核实结果**：Go `cmd/tidb-server/main.go:218,551-553` 的 `--temp-dir` 写的是独立字段 `cfg.TempDir`（默认 `"/tmp/tidb"`），与 OOM 落盘字段 `cfg.TempStoragePath`（TOML `tmp-storage-path`）**不是同一含义**，不设别名。
   - **结论**：保留 `--temp-dir` 绑定 `cfg.temp_dir`（精确对齐 Go）；新增 `--tmp-storage-path` 与 `--tmp-storage-quota` 分别绑定 `cfg.temp_storage_path` 与 `cfg.temp_storage_quota`（与 Go TOML 配置项同名），不传时继承 TOML / `Defaults`。
3. **`pkg/util/serialization`（`D00.3` 49 个函数）放入 `tidb-chunk`（已定）**
   - **结论**：放在 `tidb-chunk::serialization`（rank 3），满足 `N0` 最低层放置原则，可供后续 `HashJoinV2` 复用。
4. **排期与分轨（已定，详见 [tasks.md](./tasks.md)）**
   - **主线 A（不依赖 211 个序列化函数，优先合并）**：`Part 1 -> Part 2 / Part 3 -> Part 4 -> Part 5a -> Part 5b -> Part 8`，让单线程 `HashAgg`、`Sort`、`TopN`、`HashJoinV1`、`MergeJoin`、`CTE` 落盘及 `R51`/`R55`/`R64` 回收先行合入，无需等待并行 `HashAgg` 序列化前置。
   - **主线 B（211 个序列化前置 + 并行 `HashAgg` 落盘）**：`Part 6a -> Part 6b -> Part 7`（`D00.3` `serialization` 49 + `D12.4` Part S 162 + `D12.3` Part C 15）。
   - **可选后续主线 C（Part 9，`CursorRowContainer`，`D03.1`）**：放到主线 A/B 收口之后单独开 PR 实施。

---

## 附：本文所用项目编号

- `A1` / `N3`：内存管理与并发运行时架构例外（按 `TrackedAlloc` 实际分配记账、落盘纳入动作链、`NoSteal` 协程安全与 `BlockingPool` 阻塞卸载）
- `N0` / `N2` / `N5a` / `N9`：Crate 分层边界、`SessionVars`/`StatementContext` 上下文分离、`tidb-chunk` 列存布局、日志与可观测性结构化对齐
- `L1` / `L2`：Go → Rust 移植等级（`L1` 逐行结构与语义对齐；`L2` 接口或并发机制按 Rust 安全模型改写）
- `D00.3`：通用叶子工具包（`util/*`，按需整文件移植到用到它的最底层 crate）
- `D01.7` / `D01.10`：Chunk 与内存列存 / 落盘容器与磁盘 Chunk
- `D03.1` / `D05.2` / `D05.3`：连接协议与游标 / `SessionVars` 与 `StatementContext` / 会话执行主流程
- `D12.2` / `D12.3` / `D12.4` / `D12.5` / `D12.6` / `D12.8` / `D12.10`：基础执行算子 / 聚合执行器框架 / 聚合函数实现 / 排序与 TopN / HashJoin / MergeJoin / Apply、CTE、Shuffle 与 Expand
- `D15.1`：内存统计、Tracker 树与配额动作链
- `R51` / `R55` / `R64`：HashJoin v1、MergeJoin 与 CTE 在落盘移植前超过内存配额时按无落盘路径返回 `8175` 的临时偏差裁定（随 Part 8 回收）
- `VS-HashJoinV2`：后续 `HashJoinV2` 及其分区落盘垂直切片专项
