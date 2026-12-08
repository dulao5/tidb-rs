# D12.10 子查询 Apply 执行器（含 ApplyCache、外半连接 Joiner、MaxOneRowExec 与 EvalState 传播）：spec

状态：实现中，本 spec 随实现一起提交。块：D12.10（及 D12.6 / D12.0 / D12.2 / D10.1 关联子查询执行前置）；主要 crate `tidb-executor`（N0 rank 14），另改 `tidb-expression`、`tidb-sessionctx`、`tidb-expr-pushdown` 与 `tidb-planner`（仅 `plan_to_pb.rs` / `util/misc.rs` / `logical_window.rs`，不触碰 `physical_plans.rs` / `logical_plans.rs`，与规划器侧 D09.6 零冲突并行）。

引用：TiDB `v8.5.8`，路径相对于 `pkg/executor/`，另有说明的除外。

相关：CLAUDE.md 规则 9（物理计划只读共享）、规则 14（重算子拆同步 `*Core` + 并发/异步外壳）；[N3](../exceptions/N3-A1-concurrency-memory/spec.md)（取消、内存、Drop 清理）；[D12.6 spec](../D12.6-hash-join/spec.md)（`joiner`、`JoinRuntimeStats`、`aggExecutorTreeInputEmpty`）；[D08.3 spec](../D08.3-pushdown/spec.md)（`EvalState` 与 `expr_to_pb`）。

## 1. 这个切片在 Go 里做什么

### 1.1 内容

| Go 文件 | 本 PR 移植 | 内容 |
|---|---|---|
| `internal/applycache/apply_cache.go` | 全部 9 个函数 | `ApplyCache`、`NewApplyCache`、`Get`、`Set`、`GetMemTracker`、`applyCacheKVMem`、`applyCacheKey.Hash`、`get`/`put`/`removeOldest` |
| `join/joiner.go` | 剩余 4 种 joiner（23 个函数） | `leftOuterSemiJoiner`、`antiLeftOuterSemiJoiner`、`nullAwareAntiSemiJoiner`、`nullAwareAntiLeftOuterSemiJoiner` 及 `NewJoiner` 中对应分支（移除 D12.6 全部 3 处 `blocked` 桩） |
| `join/hash_join_v1.go` | 5 个函数 | `NestedLoopApplyExec.{Open, Next, Close, fetchSelectedOuterRow, fetchAllInners}`（`aggExecutorTreeInputEmpty` 与 `JoinRuntimeStats` 已在 D12.6 移植） |
| `parallel_apply.go` | 全部 11 个函数 | `ParallelNestedLoopApplyExec.{Open, Next, Close, notifyWorker, outerWorker, innerWorker, putResult, handleWorkerPanic, fetchAllInners, fetchNextOuterRow, fillInnerChunk}` |
| `select.go` | 2 个函数 | `MaxOneRowExec.{Open, Next}`（`Close` 走 `BaseExecutorV2` 默认实现） |
| `table_reader.go`、`distsql.go`、`builder.go` | 关联列求值接线 | `TableReaderExecutor.Open` 接通 `PhysicalTableScan.ResolveCorrelatedColumns`、`rebuildIndexRanges` 接通 `SubstituteCorCol2Constant`、`ToPB` 经 `BuildPBContext.corr_values` 传递 `EvalState`，移除 5 处 `D10.1` 关联访问桩 |

> 注：`buildApply` 与 `buildMaxOneRow`（`builder.go`）依赖 D09.6 规划器 PR 1 的 `PhysicalApply` / `PhysicalMaxOneRow` 结构体与 `coreusage::extract_cor_columns_by_schema*`；待规划器 PR 1 合入后用小 PR 接线即可。本 PR 不改动 `PhysicalPlan` 定义，确保两条线并行无冲突。

### 1.2 执行流程核对（逐条对照 Go v8.5.8 源码）

- **`ApplyCache`**（`apply_cache.go`）：底层用 `kvcache.SimpleLRUCache(usize::MAX, 0.1, 0)`，自行按 `MemQuotaApplyCache` 控制内存；单条目 `applyCacheKVMem = len(key) + list.GetMemTracker().BytesConsumed()` 超过容量直接返回 `false` 不淘汰旧项；否则循环 `RemoveOldest()` 直到 `mem + BytesConsumed() <= memCapacity`。Rust 版把淘汰循环、同键覆盖退账与 `put` 放进同一把 `parking_lot::Mutex` 锁内，消除并发写入时的容量竞态与重复记账，并以 `Arc<List>` 存储缓存值，支持多个并行 worker 无拷贝并发遍历同一缓存结果集。
- **4 种新 `Joiner`**（`joiner.go:458-840`）：
  - `LeftOuterSemiJoiner`：匹配输出 `(outer, 1)`，未匹配且无 NULL 输出 `(outer, 0)`，未匹配且有 NULL 输出 `(outer, NULL)`。
  - `AntiLeftOuterSemiJoiner`：匹配输出 `(outer, 0)`，未匹配且无 NULL 输出 `(outer, 1)`，未匹配且有 NULL 输出 `(outer, NULL)`。
  - `NullAwareAntiSemiJoiner`：对 `x NOT IN (SELECT y ...)`，内侧任一行满足其他过滤条件即判定匹配（拒绝该外侧行），否则 `OnMissMatch` 输出外侧行。
  - `NullAwareAntiLeftOuterSemiJoiner`：按 `NAAJType`（`LeftNotNullRightNotNull` -> `0`，其余三种含 NULL 情况 -> `NULL`）输出匹配结果；`OnMissMatch` 输出 `(outer, 1)`。通过 `Joiner::try_to_match_inners_na` 承载 Go 的变参 `opt ...NAAJType`，不破坏现有调用方签名。
- **`NestedLoopApplyExec`**（`hash_join_v1.go:1185-1405`）：
  - `Open` 只打开 `OuterExec`，**不**打开 `InnerExec`；建 `memTracker`、`LabelForInnerList` 与可选 `ApplyCache`（`LabelForApplyCache`）。
  - `fetchSelectedOuterRow`：读外侧 chunk，做 `VectorizedFilter`；首个非空外侧 chunk 若只有 1 行且 `aggExecutorTreeInputEmpty(OuterExec)` 为真，则将该行标记为未选中（触发 `OnMissMatch`，保证 `SELECT COUNT(1), (SELECT COUNT(1) ...)` 在空表上子查询列返回 `NULL`）。未选中行在 `Outer == true` 时调用 `Joiner.OnMissMatch(false, row, req)`。
  - `fetchAllInners`：每次为当前外侧行打开 `InnerExec`，无论 `Open` 或 `Next` 是否报错，返回前必调用 `exec.Close(InnerExec)`；启用 cache 时新建 `List`，否则复用 `List.Reset()`。
  - `Next`：内侧迭代器耗尽时先对上一个未匹配的 `outerRow` 调 `OnMissMatch(hasNull, outerRow, req)`，再取下一个选中外侧行、绑定关联列、查/写 `ApplyCache`、驱动 `Joiner.TryToMatchInners` 直到 `req.IsFull()`。
  - `Close`：登记 `JoinRuntimeStats`（标签小写 `"concurrency"` = `0` 与 `cache:ON/OFF`、`cacheHitRatio`），关闭 `OuterExec`。
- **`ParallelNestedLoopApplyExec`**（`parallel_apply.go`）：
  - 1 个 `outer_worker` 读 `OuterExec`、过滤后将 `Arc<TrackedOuterChunk>` + 行号 + `selected` 发往多消费者 `outer_row_ch`（不调 `aggExecutorTreeInputEmpty`，与 Go 一致）。
  - `concurrency` 个 `inner_worker` 从 `free_chk_ch` 取空 chunk，独立持有 `inner_exec`、`joiner`、`inner_filter` 与隔离的 `EvalState`，共享 `Arc<ApplyCache>` 与原子命中计数，填满 chunk 后发往 `result_chk_ch`。
  - 1 个 `notify_worker` 等所有 worker 结束后发送 `None` 哨兵。
  - `Close` 触发 `exit` watch 通道、等待全部任务结束、收回 `outer_exec` 与全部 `inner_worker`、关闭 `outer_exec`、登记 `JoinRuntimeStats`（标签大写 `"Concurrency"` = `concurrency`）；若未 `Close` 直接 `Drop`，通过 `AbortHandle` 中止任务并由 `FinalDetach` 归零摘除 `mem_tracker`。
- **`MaxOneRowExec`**（`select.go:872-918`）：`Open` 重置 `evaluated = false`；首次 `Next` 读子执行器：0 行补 1 行全 NULL，>1 行返回 `ErrSubqueryMoreThan1Row`（1242），恰好 1 行时再读一次确认无第二行（跨 chunk 的第 2 行同样报 1242）；后续 `Next` 直接返回空 chunk。

## 2. Go → Rust 的核心结构映射

### 2.1 `EvalState` 传播（N4 §3.4，Rule 9）

- Go 直接修改共享物理计划里的 `*CorrelatedColumn.Data`，在并行 Apply 或不可变计划树下不安全。Rust 中将 `EvalState` 内部改为 `Option<Arc<HashMap<i64, Datum>>>`（空状态 8 字节零分配，`Clone` 为 O(1)，`set_correlated` 通过 `Arc::make_mut` 在单引用时原地复用哈希表）。
- `ExecCtx` 新增 `pub eval_state: EvalState` 及 `with_eval_state(...)`，Apply 为每个外侧行从父 `ctx.eval_state` 派生子 `EvalState`（天然支持多层嵌套关联子查询）。
- 内侧算子在 `Open` / worker 启动时接收 `ctx.eval_state.clone()`：`SelectionExec`、`ProjectionExec`（含 `ProjectionWorker`）、`StreamAggExec`、`HashAggExec`（含 `HashAggPartialWorker`）、`Joiner`、`HashJoinV1Exec`（`ProbeWorkerV1`）、`MergeJoinExec`、`IndexLookUpJoin`、`IndexNestedLoopHashJoin`。
- DistSQL 路径：`BuildPBContext` 新增 `pub corr_values: Option<Arc<HashMap<i64, Datum>>>`（`tidb-sessionctx` 已有 `Datum` 依赖，无循环依赖），`TableReaderExecutor` / `IndexReaderExecutor` / `IndexLookUpExecutor` 在 `cor_col_in_filter` / `cor_col_in_idx_side` / `cor_col_in_tbl_side` 重建 DAG 时传入 `with_corr_values(ctx.eval_state.corr_values())`，`plan_to_pb.rs` 与 `get_push_down_ctx_from_build_pb_context` 据此构造 `EvalState`。同时 `TableReaderExecutor::open_impl` 与 `rebuild_index_ranges` 分别接通 `PhysicalTableScan::resolve_correlated_columns` 与 `substitute_cor_col2_constant`。

### 2.2 Rule 14 切分与无自引用游标

- `apply_join_core.rs` 放置纯同步 `NestedLoopApplyCore`、`ListCursor` / `ListCursorIter`、`bind_outer_row_and_encode_key`、`filter_and_append_inner_chunk`、`build_apply_runtime_stats`，零异步 I/O，便于独立单测与串行/并行复用。
- `apply_join.rs` 为串行异步外壳；`parallel_apply.rs` 为并发 worker 外壳（`ExecPool` + `WaitGroup` + `FinalDetach` + `catch_unwind_future`）。
- 用 `ListCursor { chk_idx, row_idx }` + `Option<usize>`（外侧行索引）替代 Go 的 `*chunk.Row` 与 `chunk.Iterator` 字段，零 `unsafe`、跨 `Next` 可恢复。

## 3. 边界桩变化

本 PR 移除 8 处 `blocked(...)` 调用/拦截分支，`scripts/stub_ratchet.tsv` 中 `executor` 计数的 `blocked-by:` 桩数从 `109` 降至 `104`（净减少 5 处，新增 0 处）：
- `crates/executor/src/join/joiner.rs`：移除 3 处 `blocked("D12.6", ...)`（`NullAwareAntiSemiJoiner`、`LeftOuterSemiJoiner`、`AntiLeftOuterSemiJoiner`）。
- `crates/executor/src/table_reader.rs`：移除 1 处 `blocked("D10.1", ...)`（`PhysicalTableScan.ResolveCorrelatedColumns`）。
- `crates/executor/src/distsql.rs`：移除 1 处 `blocked("D10.1", ...)`（`SubstituteCorCol2Constant` in `rebuildIndexRanges`）。
- `crates/executor/src/builder.rs`：移除 3 处 `cor_col_in_access` 的 `blocked("D10.1", ...)` 拦截（`build_table_reader`、`build_index_reader`、`build_index_look_up_reader`）。

## 4. 测试计划

见 `crates/executor/src/join/apply_join_tests.rs` 及更新后的 `merge_join_tests.rs` / `executor_required_rows_test.rs`：
1. `ApplyCache`：LRU 淘汰、超容跳过、同键覆写内存不泄漏、4 线程并发读写压力测试。
2. 4 种新 `Joiner`：match / miss / NULL / `TryToMatchOuters` / `NAAJType` 四象限 / `Clone` / `JoinerType`，以及通过 `MergeJoinExec` 的 `LeftOuterSemiJoin` / `AntiLeftOuterSemiJoin` 端到端与 `required_rows` 验证。
3. `MaxOneRowExec`：0 行补 NULL、单行、同 chunk 2 行报错 1242、跨 chunk 1+1 行报错 1242、关闭后重开；另含 `govec` `basicexec` 域的 `max_one_row` 向量回放（`crates/executor/tests/govec_basicexec.rs`）。
4. `NestedLoopApplyExec`：6 种连接类型 × 小 chunk（1/2/16）断点续传、关联内侧 `SelectionExec`、`ApplyCache` 命中率与运行时统计（`concurrency:0`）、`aggExecutorTreeInputEmpty` 规则、`InnerExec` 在 `Open`/`Next` 出错时必被关闭、两层嵌套关联 Apply、`OnMissMatch` 填满 `RequiredRows = 1` 边界不越界写 chunk。
5. `ParallelNestedLoopApplyExec`：4 并发开/关缓存与串行结果完全一致、重开、`Concurrency:4` 统计、提前 `Close` 不死锁、worker 报错传播、中途 `Drop` 中止任务并归还语句内存、`OnMissMatch` 填满 `RequiredRows = 1` 边界正确执行下一外侧行内侧子查询（回归测试 `apply_on_miss_match_chunk_full_boundary_runs_next_outer_inner`，对应 `#930` / `R63`）。
6. `BuildPBContext` 与 `rebuild_index_ranges`：验证不同 `EvalState` 下 `PhysicalSelection::to_pb` 编码出对应常量值，以及 `rebuild_index_ranges` 生成对应点查范围。

## 5. 已知差异（与 Go TiDB v8.5.8 对照）

本切片与 Go TiDB `v8.5.8`（`8b857efa2`）的全部有意差异与记账差异登记如下（机械映射 `N2` / `N4` / `M-CTX` / `M-DEFER` / `M-GO` / `M-PANIC` / `M-ROW` 以及未移植的 failpoint 注入点 `parallelApplyGetCachePanic` / `parallelApplySetCachePanic`、`parallelApplyOuterWorkerPanic` / `parallelApplyInnerWorkerPanic` 见上文 §2）：

1. **`OnMissMatch` 填满输出 chunk 后的提前返回（`go-bug-fixed`，`#930`，`R63`，宪章第一条 2 与第九条 3）**：
   - **Go `v8.5.8` 行为**：`ParallelNestedLoopApplyExec.fillInnerChunk`（`pkg/executor/parallel_apply.go:377-384`）在 `OnMissMatch` 填满 `req`（`req.IsFull() == true`）后仍调用 `fetchNextOuterRow(id, req)` 消费下一条外侧行 `R2` 存入 `e.outerRow[id]`，随即因 `req.IsFull()` 直接 `return nil`，未重置 `e.hasMatch[id]` 也未执行 `fetchAllInners`。下一次 `fillInnerChunk` 入口见 `innerIter` 已到 `End()` 且 `!hasMatch`，便直接对 `R2` 调 `OnMissMatch`（静默丢弃内侧匹配结果，输出错行）。已在 Go `v8.5.8` 实测复现（`tidb-server --store=unistore`，2048 行交替 32 行未匹配 / 32 行匹配，`tidb_init_chunk_size = tidb_max_chunk_size = 32`、`tidb_executor_concurrency = 2`：串行 Apply 返回 `1024/2048` 匹配，并行 Apply 3 次返回 `1016`、`1015`、`1013`）。串行 `NestedLoopApplyExec.Next`（`pkg/executor/join/hash_join_v1.go:1347-1353`）同样在 `OnMissMatch` 后缺少 `req.IsFull()` 检查，当下一条外侧行未被选中且 `Outer == true` 时会向已满 `req` 越界追加行（超过 `RequiredRows`）。
   - **Rust 行为**：`NestedLoopApplyExec::next`（`crates/executor/src/join/apply_join.rs`）与 `ParallelNestedLoopApplyExec::fill_inner_chunk`（`crates/executor/src/join/parallel_apply.rs`）在 `on_miss_match` 之后立即清零 `outer_row` 并在 `req.is_full()` 时返回 `Ok(())`，与串行 Apply / MySQL 结果一致且不越界。已登记 `docs/testing/rulings.toml` `R63`（`approver = "pending-owner"`，Maya 按 Art. 9.3 确认）及边界单测 `apply_on_miss_match_chunk_full_boundary_runs_next_outer_inner`。

2. **`ParallelNestedLoopApplyExec` 外侧 chunk 内存生命周期（`A1` 内存记账差异）**：
   - **Go `v8.5.8` 行为**：`ParallelNestedLoopApplyExec.Open` / `outerWorker`（`pkg/executor/parallel_apply.go:101-103, 221`）将读出的每个外侧 chunk 追加到 `e.outerList`（挂在 `LabelForOuterList` 下）并一直保留到 `Close()`，原因是 Go 通过无引用计数的 `*chunk.Row` 指针跨 channel 传给 `innerWorker`。这使大外侧表扫描的 `Mem_max` 和 `tidb_mem_quota_query`（8175）随外侧总行数线性增长。
   - **Rust 行为**：`TrackedOuterChunk`（`crates/executor/src/join/parallel_apply.rs`）通过 `Arc` 持有在途外侧 chunk 并在最后一个引用释放时立即在 `LabelForOuterList` 退账 `consume(-mem_bytes)`。在 `A1`（真实分配记账，见 `docs/compatibility.md` 内存记账条目）下，本实现保留 `LabelForOuterList` 记账树与 `8175` 检查点语义，但将外侧扫描峰值内存从 `O(N_outer)` 降为 `O(concurrency)`；相同 `tidb_mem_quota_query` 阈值下更晚触发 8175，`EXPLAIN ANALYZE` 报告的 `Mem_max` 更低。

3. **串行 `NestedLoopApplyExec` 缓存 `InnerList` 的内存 tracker 挂载（`A1` 内存记账差异）**：
   - **Go `v8.5.8` 行为**：`NestedLoopApplyExec.fetchAllInners`（`pkg/executor/join/hash_join_v1.go:1314-1316`）在 `CanUseCache == true` 时调用 `chunk.NewListWithMemTracker(..., e.InnerList.GetMemTracker())`，使每个进入 `ApplyCache` 的 `List` 同时挂在 `LabelForInnerList` 与 `LabelForApplyCache` 两处重复记账；而 Go 自己的并行实现 `ParallelNestedLoopApplyExec.fetchAllInners`（`pkg/executor/parallel_apply.go:313-315`）使用不挂载父 tracker 的 `chunk.NewList(...)`，仅由 `ApplyCache.Set` 在 `LabelForApplyCache` 下记账一次。
   - **Rust 行为**：`NestedLoopApplyExec::fetch_all_inners`（`crates/executor/src/join/apply_join.rs`）在 `can_use_cache == true` 时使用不挂载父 tracker 的 `new_list(...)`（与 Go `parallel_apply.go:315` 一致），使每条缓存项仅在 `LabelForApplyCache` 下记账一次，避免 `A1` 下的重复记账与过期引用残留。
