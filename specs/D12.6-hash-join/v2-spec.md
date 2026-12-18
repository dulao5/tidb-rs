# D12.6 hash join v2（`tidb_hash_join_version = optimized`）：spec

状态：草案，第 1 轮评审（Lydia，2026-12-18）的意见已改：会话级 `SET` 被原型白名单挡住（§1.3、Part 0、§7.3、§9.2 第 8 条）及三处小问题（§4.1、§4.3、§7.2）。§9.1 的三项负责人决定未变、仍待决（起草：Maya）。只有 spec，本 PR 不含代码。块：D12.6（hash join 与 joiner，ROADMAP P4），承接 [D12.6 v1 spec](./spec.md) §2.1 里留给命名切片 `VS-HashJoinV2` 的函数；另含 D10.1 的 1 个函数（`PhysicalHashJoin.CanUseHashJoinV2`）和 D12.1 的 1 个叶子函数（`collectColumnIndexFromExpr`）。crate：`tidb-executor`（N0 rank 14），`tidb-planner` 只动 1 个函数。

引用：TiDB `v8.5.8`（`8b857efa2`），路径默认相对于 `pkg/executor/join/`；tidb-rs `main` `9a26aa7d`。从代码推出、没有实测的结论标"推断"。

相关：[D12.6 v1 spec](./spec.md)（共享的外壳部分、通道映射、`FinalDetach`、R51）；[D01.10 spec](../D01.10-spill/spec.md) 与 [tasks](../D01.10-spill/tasks.md)（落盘基础设施，本块的落盘建在它上面，§4.8）；[N6 spec](../exceptions/N6-hashagg/spec.md)（扁平表、内核开关与对照模式，§5 的性能部分照它）；[N3](../exceptions/N3-A1-concurrency-memory/spec.md)（并发、取消、内存，含 A1）；[mappings.md](../../docs/porting/mappings.md)；CLAUDE.md 规则 14、15、19、20。

---

## 0. 结论

1. **v8.5.8 里 v2 是选用的，默认不走**：`tidb_hash_join_version` 默认 `legacy`（`pkg/sessionctx/variable/tidb_vars.go:1675`），只有用户显式设成 `optimized`（会话、全局或 `SET_VAR` hint）时才可能走 v2；即使设了，也只有带等值键的 inner / left outer / right outer join 走 v2，其余（semi、anti semi、left outer semi、cross、null-aware、`<=>`）仍走 v1（§1）。Go 自己的 integrationtest 中没有一条 join 语句在 `optimized` 下执行。所以**真实负载默认一条都不会命中 v2**；本块的价值是：(a) 给选用 v2 的用户与 Go 相同的行为；(b) 关闭 D12.6 块里剩下的 243 个函数；(c) v2 的行存表与分区并行建表是一个比 v1 更好的性能基础（§5）。
2. **优先级建议**：Part 0（约 150 行，§6）现在就做——今天用 `SET_VAR` hint 设了 `optimized` 后 tidb-rs 把**所有** hash join 都挡成 `blocked`，而 Go 只把 inner / outer 交给 v2，Part 0 让其余 join 照 Go 走 v1。会话 / 全局级的 `SET tidb_hash_join_version` 在 strict 下今天在 SET 语句本身就返回 1235（原型会话的系统变量白名单），要等系统变量 SET 移到新栈（D12.12 的 sysvar-SET 工作）才放开，不在本块范围（§1.3）。Part 1–8 排在 D01.10 主线 A 和 v1 的性能工作（`docs/architecture/engineering.md` §9.4 第 2 项）之后。是否这样排是负责人的决定（§9.1 第 1 条）。
3. **设计**：按规则 14，算法放进同步的 Core（行表构建、分区哈希表构建、inner / outer 探测、扫描未匹配行、落盘选择），Go 的 goroutine / channel 结构留在外壳 `HashJoinV2Exec`。Go 用 `unsafe.Pointer` 存进 `uintptr`（依赖"堆对象不移动"）的带标记指针，改成**安全 Rust** 的 `RowRef(u64)`：高 24 位是同样的标记，低 40 位是"段号 + 段内行号"；行的字节布局除首 8 字节的内容外与 Go 逐字节相同；`used` 标志从 null map 挪到每段一个原子位图。整个块**零 `unsafe`**（§4.3）。
4. **结果一致**：并发度 1 时 Go 的输出顺序是确定的，Rust 逐行相同（包括 `probe_collision`，推断）；并发度大于 1 时 Go 的输出顺序取决于调度，按多重集比较（§4.6）。
5. **落盘**：v2 的落盘（`hashJoinSpillHelper`）只用 `DataInDiskByChunks`，依赖 D01.10 **Part 1（`SpillFile`、磁盘 tracker、`ExecCtx::session_mem_tracker`、`BlockingPool::try_spawn_blocking`，PR #1217）和 Part 2（`DataInDiskByChunks` 读写）**，不依赖 Part 3/4（行容器）和 Part 6（序列化），不另造落盘层（§4.8）。落盘合入之前，v2 与 v1 一样超额时返回 8175（建议把 R51 临时扩到 v2，负责人决定，§9.1 第 2 条）。
6. **拆分**：Part 0–7 共 9 个 PR（Part 7 分 a/b），每个非测试代码约 1k 行以内，逐个可合并、可测试；Part 8（超越 Go 的内核优化）是实现例外，单独确认（§6、§5.3）。

## 1. v8.5.8 中 v2 什么时候生效

### 1.1 条件

`executorBuilder.buildHashJoin`（`pkg/executor/builder.go:1852-1855`）：

```go
if b.sctx.GetSessionVars().UseHashJoinV2 && join.IsHashJoinV2Supported() && v.CanUseHashJoinV2() {
    return b.buildHashJoinV2(v)
}
```

| 条件 | 来源 | 实际取值 |
|---|---|---|
| `UseHashJoinV2` | `tidb_hash_join_version` 的 `SetSession`（`pkg/sessionctx/variable/sysvar.go:2603-2613`）：`strings.ToLower(val) == "optimized"`；作用域 GLOBAL \| SESSION，可由 `SET_VAR` hint 设置 | **默认 `legacy`，即 false**（`tidb_vars.go:1675` `DefTiDBHashJoinVersion = joinversion.HashJoinVersionLegacy`） |
| `IsHashJoinV2Supported()` | `hash_join_v2.go:62`：`!heapObjectsCanMove() && sizeOfUintptr >= sizeOfUnsafePointer` | Go 1.2x 的 GC 不移动堆对象，64 位平台恒为 true |
| `CanUseHashJoinV2()` | `pkg/planner/core/physical_plans.go:1579`：连接类型是 `InnerJoin` / `LeftOuterJoin` / `RightOuterJoin`；没有 NA 键（`LeftNAJoinKeys` 为空）；至少一个等值键；没有 `<=>`（`IsNullEQ` 全为 false） | semi、anti semi、left outer semi、anti left outer semi、cross join、`NOT IN` 的 null-aware join、`<=>` 连接都返回 false，走 v1 |

规划器不读这个变量（`pkg/planner` 中只有 `CanUseHashJoinV2` 本身），所以 **`EXPLAIN` 的计划在两个版本下完全相同**；不同的只有执行器，以及 `EXPLAIN ANALYZE` 的 execution info（v2 的 `hashJoinRuntimeStatsV2.String`，`hash_join_v2.go:1487`）。

v8.5.8 的 `pkg/executor/join/` 中**没有** `semi_join_probe.go`、`anti_semi_join_probe.go`：v2 只实现了 inner 和两种 outer join。本 spec 只按 v8.5.8 写；上游以后的版本是否扩大 v2 的范围或改默认值，不在依据之内（CONSTITUTION 第一条 3，换基线是一次上游同步），若改了，本块优先级随之提高。

### 1.2 真实查询命中 v2 的频率

- 默认配置：**0**。
- Go v8.5.8 的 `tests/integrationtest/t/` 全部 `.test` 中，`tidb_hash_join_version` 只出现在 `sessionctx/setvar.test` 的 4 条"读写变量本身"的语句里，没有一条 join 在 `optimized` 下执行。v2 只由 Go 的单测（`pkg/executor/join/*_test.go`、`pkg/executor/test/jointest/hashjoin/hash_join_test.go` 等 3 个文件，用 `HashJoinV2Strings` 两个版本各跑一遍）覆盖。
- tidb-rs 的 `tools/ab` 语料：`corpus/ngaut-difftests/real_statements.txt` 只有 1 条 `set_var(tidb_hash_join_version=optimized)`，是 semi join 的 `EXPLAIN`，不会走 v2。

结论：v2 是选用功能，优先级低于默认路径上的工作。

### 1.3 tidb-rs 今天的状态

- **会话 / 全局级的 `SET` 走不到执行器**：strict 下 `SET tidb_hash_join_version = optimized`（以及 `SET GLOBAL`）在 SET 语句本身就返回 `ERROR 1235 ... setting system variable 'tidb_hash_join_version'`：它被原型会话的系统变量白名单挡住（`crates/poc/session/src/lib.rs` 约 2600 行），根本到不了 `build_hash_join`（评审中在 strict 实例上实测）。维护者决定：**不改 `crates/poc`**（CLAUDE.md 规则 13，原型冻结）。所以在本块内，只有 `SET_VAR` hint（`/*+ set_var(tidb_hash_join_version=optimized) */`）能让语句带着 `optimized` 到达执行器；会话 / 全局级的 SET 要等系统变量 SET 移到新栈（D12.12 的 sysvar-SET 工作，分支 `maya/sysvar-set`）后才放开。这是本块所有 E2E 的前提：Part 0–7 的 strict E2E 一律用 hint；sysvar-SET 合入后再补一轮会话级 `SET` 的 E2E。
- `crates/executor/src/builder.rs` `build_hash_join`：`use_hash_join_v2` 为真就返回 `blocked("D12.6", ...)`，**没有**检查 `CanUseHashJoinV2`，所以用 hint 设了 `optimized` 后 semi / anti / cross 等 Go 走 v1 的 join 也被挡住（strict 下返回 `blocked-by:D12.6`，fallback 下回落原型）。这比 Go 的范围宽，Part 0 修正（只对 hint 路径可见，见上一条）。
- `build_hash_join_v2`、`extract_used_columns_in_join_other_condition` 是桩；`hash_join_base.rs` 的 `HashJoinSpillHelper` 是空枚举，`fetch_build_side_rows` 的 `syncer` / `spillHelper` 分支返回 `blocked`。tracker `stubs.tsv` 中 D12.6 的 5 条桩都属于本块，本块完成后全部消失。

## 2. Go 函数清单

### 2.1 本块要移植的（v2 专有）

`func_blocks.tsv` 中归 D12.6、位于以下文件的 243 个函数，其中 20 个是只给测试用的（`*ForTest`、`mockJoinProbe`、`newMockJoinProbe`、`newJoinHashTableForTest`、`triggerIntest`、`issue59377Intest`），不移植（与 v1 spec §6 第 7 条相同）。

| Go 文件 | 行数 | 函数 | 其中只测试用 | 内容 | Part |
|---|--:|--:|--:|---|---|
| `join_table_meta.go` | 352 | 10 | 0 | `joinTableMeta`、`newTableMeta`（行布局、键模式、null map 长度）、`getKeyProp`、取键与列空值 | 1 |
| `join_row_table.go` | 261 | 23 | 0 | `rowTableSegment`、`rowTable`、`setNextRowAddress` / `getNextRowAddress`、字节序掩码（`init`）、`heapObjectsCanMove` | 1 |
| `tagged_ptr.go` | 78 | 5 | 0 | `taggedPtr`、`tagPtrHelper` | 1 |
| `row_table_builder.go` | 356 | 14 | 0 | 一个建表侧 chunk → 各分区的行表段：序列化键、FNV 哈希、分区、填行 | 2（落盘恢复的 2 个在 7b） |
| `hash_table_v2.go` | 254 | 19 | 1 | `subTable`（桶数组 + 链）、`hashTableV2`、`rowIter`（扫描未匹配行） | 2 |
| `hash_join_v2.go` | 1610 | 80 | 3 | `hashTableContext`、`HashJoinCtxV2`、分区数、`BuildWorkerV2` / `ProbeWorkerV2`、`HashJoinV2Exec` 的 `Open` / `Next` / `Close`、建表任务分配、恢复轮次、`hashJoinRuntimeStatsV2` | 2、5、7 |
| `base_join_probe.go` | 819 | 31 | 9 | `ProbeV2` 接口、`baseJoinProbe`：探测 chunk 的预处理（过滤、序列化键、哈希、查桶）、行转列输出、其他条件 | 3（落盘的 3 个在 7） |
| `inner_join_probe.go` | 102 | 5 | 0 | `innerJoinProbe.Probe` | 3 |
| `outer_join_probe.go` | 398 | 14 | 0 | `outerJoinProbe`：内侧建表（未匹配的探测行补 NULL）、外侧建表（`used` 标志 + 探测结束后扫行表） | 4 |
| `hash_join_spill.go` | 89 | 6 | 0 | `hashJoinSpillAction` | 7a |
| `hash_join_spill_helper.go` | 606 | 36 | 7 | `hashJoinSpillHelper`：选分区、写段 / 探测 chunk、`restoreStack`、恢复准备 | 7a、7b |
| **合计** | **4925** | **243** | **20** | 要移植 223 个 | |

另外：

| 位置 | 函数 | 块 | Part |
|---|---|---|---|
| `pkg/planner/core/physical_plans.go:1579` | `PhysicalHashJoin.CanUseHashJoinV2` | D10.1 | 0 |
| `pkg/executor/builder.go:1852` | `executorBuilder.buildHashJoin` 的 v2 分支（函数本身已移植） | D12.6 | 0 |
| `pkg/executor/builder.go:1681` | `executorBuilder.buildHashJoinV2` | D12.6 | 6 |
| `pkg/executor/builder.go:1672` | `extractUsedColumnsInJoinOtherCondition` | D12.6 | 6 |
| `pkg/executor/builder.go:1649` | `collectColumnIndexFromExpr`（只被上一个调用，叶子函数，CONSTITUTION 第四条 5） | D12.1 | 6 |
| `hash_join_base.go:244` | `checkAndSpillRowTableIfNeeded` | D12.6 | 7a |
| `hash_join_base.go:259` | `buildWorkerBase.fetchBuildSideRows` 的 `syncer` / `spillHelper` 分支（函数已移植，分支是桩） | D12.6 | 7a |

### 2.2 与 v1 共享、已经移植的

不重写，直接复用（v1 spec §1.1、§4）：

- `hash_join_base.go`：`hashjoinWorkerResult`、`hashJoinCtxBase`、`probeSideTupleFetcherBase`（`initializeForProbeBase`、`getProbeSideResource`、`fetchProbeSideChunks`、`handleProbeSideFetcherPanic`）、`wait4BuildSide`、`probeWorkerBase.initializeForProbe`、`syncerAdd` / `syncerDone`、`hashJoinRuntimeStats`（v2 的统计嵌入它）、`hashStatistic`。Rust 的 `fetch_probe_side_chunks` / `wait4_build_side` 已经按 Go 收 `is_build_empty`、`check_spill` 两个闭包，v2 直接传自己的。
- `joinversion.IsOptimizedVersion`、`hash/fnv`（`tidb_base::gostd::fnv`）、`memory.LabelForHashTableInHashJoinV2`、`DefSpillPriority`。
- D01.8 `codec.SerializeKeys`（含三种 `SerializeMode`，有 govec）；D01.7 chunk 的 `AppendCellFromRawData`、`AppendCellNTimes`、`CopySelectedRowsWithRowIDFunc`、`SetNumVirtualRows`、`SetInCompleteChunk`、`AppendPartialRow`、`GetRaw`、`GetFixedLen`；D01.9 `CanUseRawMemAsKey`；D08 `VectorizedFilter`；builder 的 `markChildrenUsedCols`。
- v1 外壳的胶水：`run_in`（task + `WaitGroup` + drop guard）、`FinalDetach`、`catch_unwind_future` 的用法、`Arc<AsyncMutex<mpsc::Receiver>>` 多消费者通道（`distsql.rs`、`parallel_apply.rs` 已有）。

v2 **不用** `joiner.go`：行的拼接、其他条件、未匹配行的补 NULL 都在各 `*_join_probe.go` 里。

### 2.3 不移植

- 20 个只测试用的函数（§2.1）。
- failpoint（`killedDuringBuild`、`createTasksPanic`、`finalizeCurrentSegPanic`、`ConsumeRandomPanic` 等）：与 v1 相同，不移植。
- `heapObjectsCanMove`（`go:linkname` 到 Go runtime）、`init` / `initializeBitMasks`（为在 null map 里做 32 位原子读写而按字节序算掩码）：Rust 不需要（§4.3），L2 标注说明。

## 3. 文件与类型（Go → Rust）

模块 `crates/executor/src/join/`，文件对文件（CONSTITUTION 第二条 1）：

| Rust 文件 | Go 来源 | 内容 | 规则 14 的归属 |
|---|---|---|---|
| `join_table_meta.rs` | join_table_meta.go | `JoinTableMeta`、`KeyMode`、`KeyProp` | Core（纯函数） |
| `join_row_table.rs` | join_row_table.go | `RowTableSegment`、`RowTable` | Core |
| `tagged_ptr.rs` | tagged_ptr.go | `RowRef`、`TagPtrHelper` | Core |
| `row_table_builder.rs` | row_table_builder.go | `RowTableBuilder` | Core |
| `hash_table_v2.rs` | hash_table_v2.go | `SubTable`、`HashTableV2`、`RowIter` | Core |
| `base_join_probe.rs` | base_join_probe.go | `BaseJoinProbe`、`JoinProbe`（`ProbeV2` 的 enum 分发，`M-IFACE`） | Core |
| `inner_join_probe.rs` / `outer_join_probe.rs` | 同名 | 两种探测 | Core |
| `hash_join_v2_core.rs` | hash_join_v2.go 的计算部分 | `HashTableContext`、`HashJoinCtxV2`、分区数与分区号、`BuildWorkerV2` / `ProbeWorkerV2` 的同步方法、建表任务的切分（`checkBalance` / `createTasks` 的计算）、`hashJoinRuntimeStatsV2` | Core |
| `hash_join_v2.rs` | hash_join_v2.go 的 goroutine / channel 部分 | `HashJoinV2Exec`：`Open` / `Next` / `Close` / `Drop`、所有 task 与通道、恢复轮次的驱动 | 外壳 |
| `hash_join_spill.rs` / `hash_join_spill_helper.rs` | 同名 | 落盘动作、落盘选择与读写 | 状态与选择在 Core，文件 I/O 经 D01.10 的阻塞池 |
| `hash_join_v2_tests.rs` 等 | `*_test.go` | 单测 | — |

`PhysicalHashJoin::can_use_hash_join_v2` 在 `crates/planner/src/core/physical_plans.rs`；`build_hash_join_v2`、`extract_used_columns_in_join_other_condition`、`collect_column_index_from_expr` 在 `crates/executor/src/builder.rs`。

## 4. 设计

### 4.1 Go 的执行流程（逐条与源码核对过）

1. **`Open`**（`hash_join_v2.go:713`）：按建表侧算 `joinTableMeta`（外侧建表的 outer join 需要 `used` 标志）；建执行器的 tracker 与磁盘 tracker；`tidb_enable_tmp_storage_on_oom = ON` 且分区数 > 1 时注册 `hashJoinSpillAction`（`:747`）。分区数 = 不小于并发度的 2 的幂，最大 16（`genHashJoinPartitionNumber`，`:315`）；默认并发度 5 → 8 个分区。
2. **建表第一步：分区**（`fetchAndBuildHashTableImpl`，`:1237`）：1 个取数 goroutine 读建表侧子节点，经容量 1 的通道发给 `Concurrency` 个建表 worker；每个 worker 对每个 chunk：建表侧过滤 → `SerializeKeys` → FNV-1 64 位哈希 → 高位取分区号（`hash >> (64 - log2(P))`）→ 按行写进**本 worker 自己的**各分区行表段（`appendToRowTable`）。过滤掉或键为 NULL 的行：不需要保留时丢弃，需要保留（外侧建表）时按 `fakePartIndex` 轮流放进各分区，不进哈希表。段满 1024 行或 64 MiB 时封段（`finalizeCurrentSeg`，记账）。
3. **建表第二步：合并与建哈希表**：把各 worker 的段按 worker 顺序拼成每个分区一张行表（`mergeRowTablesToHashTable`，`:235`），这时可能触发落盘（`tryToSpill`）；每个分区建一个桶数组（长度 = 不小于有效键行数的 2 的幂，至少 32）。再起 1 个任务生成 goroutine 和 `Concurrency` 个建表 worker：分区数等于并发度且各分区段数均衡（`checkBalance`）时每个分区一个任务，否则按段切成多个任务、轮流各分区。写桶的方式由任务本身决定（`subTable.build`，`hash_table_v2.go:107-131`）：一个任务覆盖整个分区（`start == 0 && end == len(segments)`）时非原子写，否则用 CAS——不均衡时某个分区的段数不超过一步（`segStep`）也会走非原子路径。新行插在链头，桶和每行的 next 字段都是带标记的指针。
4. **探测**：1 个取数 goroutine（与 v1 共享）+ `Concurrency` 个探测 worker。worker 对每个探测 chunk：`SetChunkForProbe`（探测侧过滤、序列化键、哈希、按分区成批查桶，落盘了的分区的行写进探测侧落盘 chunk），然后反复 `Probe` 直到这块做完：沿链比较键，匹配的建表行先缓存 32 行再成批"行转列"（`batchConstructBuildRows`），结果 chunk 满了就发送、换新的。
5. **扫描未匹配行**（外侧建表的 outer join）：所有探测 worker 结束后，waiter 再起 `Concurrency` 个 goroutine，按总行数平分行表，输出 `used` 标志未置位的行（探测侧补 NULL）。
6. **恢复轮次**（`startBuildAndProbe`，`:1052`）：一轮建表 + 探测结束后，若有落盘的分区，从栈里取一个分区，以它的落盘数据为建表侧和探测侧再做一轮（行重新哈希到新分区，可以再次落盘），最多 `maxSpillRound` 轮（分区数 8 时是 3），超过返回 `Exceed max spill round`。
7. **`Next`**：第一次调用时起 `startBuildAndProbe`；之后从容量 `Concurrency+1` 的结果通道取 chunk，交换列，把 chunk 还给来源 worker。`Close` 与 v1 同样排空通道、等 waiter、清哈希表、写统计、释放磁盘。

### 4.2 Core 与外壳的切分（规则 14）

Go v2 的探测接口本来就是可恢复的：`Probe` 填到结果 chunk 满或这块探测 chunk 做完就返回，状态（当前探测行、链上的位置、缓存的建表行）都在 `baseJoinProbe` 里。所以 Core 直接是 Go 的接口，不需要像 v1 那样另加游标：

| Core | 同步方法（不 await、不碰通道） | 外壳中的调用者 |
|---|---|---|
| `RowTableBuilder` + 本 worker 的 `WorkerRowTables` | `process_one_chunk(chk, type_ctx, ctx, killer) -> Result<()>`、`append_remaining_row_locations()`；恢复时 `process_one_restored_chunk` | 建表 worker task：每收到一个 chunk 调一次，之后 `ctx.checkpoint().await` |
| `HashTableContext` | `merge_row_tables_to_hash_table(..) -> Result<usize>`、`create_tasks` 的切分（返回任务列表）、`SubTable::build(task_segments, buckets, tag)` | 建表 task：合并、生成任务；建哈希表 worker task：每个任务调一次 `build` |
| `JoinProbe`（`Inner` / `Outer`） | `set_chunk_for_probe(chk)`、`probe(result_chk, killer) -> Result<()>`、`is_current_chunk_probe_done()`、`init_for_scan_row_table()`、`scan_row_table(result_chk, killer)`、`is_scan_row_table_done()`；落盘相关 `set_restored_chunk_for_probe`、`spill_remaining_probe_chunks` 只产出要写的 chunk，写盘在外壳 | 探测 worker task 与扫描 task：结果 chunk 满了就发送，再取一个新的继续调 |
| `HashJoinSpillHelper` 的选择逻辑 | `choose_partitions_to_spill`、`prepare_for_restoring`、`restore_stack` | 取数 task 在 `checkAndSpillRowTableIfNeeded` 处调用，写盘见 §4.8 |

- KILL：Core 在 Go 调 `checkSQLKiller` 的位置照样调 `killer.handle_signal()`（建表每 10 行、恢复每 100 行、每次 `Probe` / `ScanRowTable` 之后）；外壳在每个 chunk 之间调 `ctx.checkpoint().await`（让出与配额，`M-KILL`，与 v1 §4.7 相同）。
- 一次 `Probe` 最多填满一个结果 chunk（`MaxChunkSize` 行），一个建表 chunk 最多 `MaxChunkSize` 行，所以 Core 内不需要额外的让出点。

### 4.3 行表与行引用（安全 Rust）

**Go 的做法与它为什么要那样做**：行存在 `rowTableSegment.rawData []byte` 里；桶和每行的 next 字段是 `taggedPtr`（`uintptr`）：低位是行的地址，高位（地址的前导零，最多 24 位）是标记。Go 不能把标记放进 `unsafe.Pointer`（GC 会检查它的合法性），所以存成 `uintptr`，再靠"Go 的堆对象不移动"（`heapObjectsCanMove()`，经 `go:linkname` 读 runtime）保证 GC 之后地址仍有效——GC 看不见这些引用，正确性靠段一直被别的引用留住。`used` 标志放在 null map 的第一位，探测 worker 并发置位，所以读 null map 的前 31 列时要用 32 位原子读（`isColumnNullThreadSafe`），还要按字节序算掩码。

**Rust 的做法**（全部是安全代码，`tidb-executor` 保持 `#![deny(unsafe_code)]`）：

```text
RowRef(u64) = [ tag : 24 位 ][ seg : 30 位 ][ row : 10 位 ]
  tag : 与 Go 相同的语义——这一位置起整条链上所有行哈希值高 24 位的按位或
  seg : 分区内的段号 + 1（0 表示 nil，所以 RowRef(0) == Go 的 taggedPtr(0)）
  row : 段内行号（段最多 1024 行，maxRowTableSegmentSize）
```

- **标记宽度固定为 24 位**。Go 的宽度是 `min(24, 所有段首尾地址的前导零个数)`（`initTaggedBits`、`mergeRowTablesToHashTable`）。Go 在 linux/amd64 上的堆地址从 `0x00c0_0000_0000` 附近开始，前导零正好 24 个，所以实际宽度就是 24（推断；Part 1 用一个 Go 测试在 amd64 与 arm64 上打出实际值核实，若不是 24，按实测值定常量）。标记只是过滤（`lookup` / `getNextRowAddress` 在标记不包含探测哈希的高位时提前结束），不影响结果；宽度和哈希都与 Go 相同时，链上被检查的行和 `probe_collision` 计数也与 Go 相同。
- **行的字节布局与 Go 相同**：`[next 8 字节][null map][键长 / 序列化键][列数据][补齐到 8 字节]`，`newTableMeta` 按 L1 移植（包括有 `used` 标志时 null map 多留一位、按 4 字节取整）。唯一的区别是首 8 字节存 `RowRef` 的小端值而不是地址。所以**建表结束时**，除这 8 字节外，Rust 的 `rawData` 可以与 Go 逐字节比对（§7.2 的 govec）。探测开始后就不再相同：外侧建表的 outer join 中 Go 在行字节的 null map 里置 `used` 位（`join_table_meta.go:115-122`），Rust 的这一位恒为 0（`used` 在位图里），所以 govec 只在建表结束、探测之前取样。数值一律按小端读写（Go 写的是本机字节序；tidb-rs 只支持小端目标，L2 注明）。
- **`used` 标志**挪到段上的 `used: Box<[AtomicU64]>`（每段最多 16 个字，只有需要时才分配），置位用 `fetch_or(Relaxed)`（先 `load` 判断已置位就不写，避免争用缓存行），扫描时在所有探测 worker 结束（task join 建立 happens-before）之后读。null map 中保留的那一位恒为 0。于是行字节在建完哈希表之后**完全只读**，`isColumnNullThreadSafe`、`isReadNullMapThreadSafe`、`usedFlagMask` / `bitMaskInUint32` 的字节序处理都不需要（L2：`setUsedFlag` / `isCurrentRowUsed` 改读写位图）。
- **段**：`RowTableSegment { raw: Vec<u8>, hash_values: Vec<u64>, row_start_offset: Vec<u64>, valid_join_key_pos: Vec<u32>, used: Option<Box<[AtomicU64]>>, finalized: bool }`，用 A1 的 `TrackedAlloc` 分配（§4.7）。`getRowPointer(i)` 变成 `&raw[row_start_offset[i]..]`；定长行（`meta.isFixedLength`）可以直接算偏移，省掉一次读（性能项，§5.2）。
- **代价**：每走一步链比 Go 多一次读 `row_start_offset[row]`（同一段 8 KiB 以内，通常在缓存中）和边界检查。Part 2 的微基准量出这项开销；若显著，改成 `[tag 24][seg 21][offset/8 19]`（段字节上限要随之下调到 4 MiB 并相应提前封段——封段只改变段的边界，不改变行的顺序，因此不改变结果），作为维护者可定的内部参数。注意段边界变了会影响两处：`checkBalance` / `createTasks` 按段数切任务，任务切法随之不同（只影响建桶是 CAS 还是非原子、链里同一桶内跨段的先后在并发度大于 1 时本来就不确定；并发度 1 时仍是一个任务、顺序不变）；`hashjoin_rowtable` govec 记录的段号不再与 Go 相同，届时该领域改为只比较行在分区内的顺序与字节，不比较段号。

**为什么不用 `unsafe` 的真实指针**：收益只是省一次读，而它要求段在哈希表的整个生命周期内不移动、不释放，落盘时还要清空分区，并发置位 `used` 又要在共享的字节上做原子写——这些在 Go 里由 GC 与约定保证，在 Rust 里都要靠 `unsafe` 的审计来保证。先用安全设计，基准证明有必要时再讨论（§9.3 第 4 条）。

### 4.4 哈希与分区

- Part 1–7 与 Go 相同：键用 `SerializeKeys` 序列化（同样的 `SerializeMode`），哈希是 FNV-1 64 位（`hash/fnv.New64`，先乘后异或），分区号是哈希的高 `log2(P)` 位，桶号是 `hash & posMask`，标记是高 24 位。这样分区内容、链的结构、`probe_collision` 都与 Go 相同，并发度 1 时可以逐行比对。
- 恢复时的重新哈希（`rehash`：把旧哈希值的 8 字节再做一次 FNV）照移植。
- 换更快的哈希只影响分区和链的结构，不影响结果的多重集，但会让 `probe_collision` 和落盘选择的分区不同，这属于 Part 8 的实现例外（§5.3）。

### 4.5 并发与所有权

task 与通道一一对应 Go（`M-GO`、`M-CH`、`M-WG`，与 v1 §4.4 相同的写法）：

| Go | Rust |
|---|---|
| 建表侧取数 goroutine → `srcChkCh`（容量 1）→ `Concurrency` 个建表 worker | `mpsc`（容量 1），接收端放进 `Arc<AsyncMutex<mpsc::Receiver>>` 由各 worker 共用 |
| `errCh`（容量 1+N）、`doneCh`（容量 N）、`wg`、`fetcherAndWorkerSyncer` | 同容量的 `mpsc`；`tidb_runtime::WaitGroup` |
| `buildTaskCh`（容量 N）→ N 个建哈希表 worker | 同上的多消费者通道 |
| `buildFinished`、`joinResultCh`（容量 N+1）、`probeChkResourceCh`、`probeResultChs`、`joinChkResourceCh`、`closeCh` | 与 v1 相同（v1 spec §4.4 的表） |

**所有权**（Go 中所有 goroutine 共享 `hashTableContext`，靠"每个 worker 只写自己的下标"避免竞争；Rust 要让编译器看得见这一点）：

1. **分区阶段**：`hashTableContext.rowTables[workerID]` 改为 `Arc<[Mutex<WorkerRowTables>]>`，每个 worker 处理一个 chunk 时锁自己那一格（无竞争，锁的代价可忽略，且锁不跨 await）。需要它的原因是落盘：Go 的取数 goroutine 在 `checkAndSpillRowTableIfNeeded` 中等所有 worker 处理完手上的 chunk（`fetcherAndWorkerSyncer.Wait`）后直接读写所有 worker 的行表；Rust 的取数 task 在同一时刻依次锁各格，取走要落盘分区的段后立即放锁，写盘在锁外（§4.8）。
2. **合并**：建表 task 在 `wg` 结束后取出所有格（此时没有别的持有者），按 worker 顺序拼成每分区的 `RowTable`（只移动 `Vec` 头，不复制段）。
3. **建哈希表**：桶数组 `Arc<[AtomicU64]>` 共享；每个任务**按值**拿走它负责的段区间（`Vec<RowTableSegment>`），写这些行的 next 字段（独占，所以是普通的 `&mut` 写），用 CAS（同一分区有多个任务时）或 `Relaxed` 的读写（一个任务负责整个分区时，对应 Go 的非原子路径）更新桶，做完把段交回。全部任务结束后组装成 `HashTableV2`，放进 `Arc` 发布（照 v1 的 `OnceLock` 做法），探测和扫描只读它。
4. **探测**：每个探测 worker 独占自己的 `JoinProbe`（Go 也是一 worker 一个）；`used` 位图是原子的，可以经 `&` 置位。
5. **恢复轮次**：上一轮的 `HashTableV2` 在 `reset` 时由外壳取回（所有探测 task 已交回它的引用）并释放，与 v1 `release_build_side` 同样的理由（行表的 tracker 才能归零）。

子执行器的所有权、`Close` / `Drop` / `FinalDetach`、panic 转错误、`defer` 变 drop guard，全部照 v1 spec §4.4–§4.6。

### 4.6 结果顺序与一致性

**并发度 1**（`tidb_executor_concurrency = 1` 或 `tidb_hash_join_concurrency = 1`）：分区数 1，一个建表 worker，`checkBalance` 为真，一个任务按顺序非原子建表，一个探测 worker；也不注册落盘（分区数不大于 1）。Go 的输出是确定的，Rust 必须**逐行相同**：

- 对一个探测行，匹配的建表行按链的顺序输出，即同一个桶里**插入的逆序**；
- 内侧建表的 outer join：一次 `Probe` 先输出这一批的匹配行，再在末尾补这一批未匹配的探测行（`buildResultForNotMatchedRows`）——**这与 v1 不同**（v1 在每个探测行的位置就地输出），所以 v1 不能作逐行的参照，只能作多重集参照；
- 有其他条件时，先按上面的顺序生成候选再过滤，顺序不变；
- 外侧建表的 outer join：探测结束后按"分区 → 段 → 行"的顺序扫描未匹配行。

**并发度大于 1**：Go 的顺序取决于调度——哪个建表 worker 拿到哪个 chunk（决定段在分区内的位置，即链的顺序）、同一分区多任务 CAS 的先后、探测 worker 结果交到 `Next` 的先后、扫描未匹配行的切分。Go 可能给出的任一顺序都符合规格（`M-MAPORDER` 的"Go 自己的结果依赖顺序"一款），Rust 不追求某个特定顺序；`tools/ab` 对没有顶层 `ORDER BY` 的语句按多重集比较，`LIMIT` 无 `ORDER BY` 的语句 Go 本身不确定。登记在本 spec（§8 第 3 条），不进偏差台账。

**落盘时**：落盘的分区在后面的轮次输出，输出的多重集不变，顺序与 Go 一样取决于选中的分区（选择算法照移植，按 tracker 字节决定，A1 的字节数与 Go 不同，所以选中的分区可能不同，§8 第 2 条）。

### 4.7 内存记账、KILL、panic

- **记账**（A1，与 v1 §4.7 相同的原则）：段的 `raw` / `hash_values` / `row_start_offset` / `valid_join_key_pos`、桶数组、`used` 位图都在 `hashTableContext.memoryTracker`（`LabelForHashTableInHashJoinV2`，挂在执行器 tracker 下）的 `TrackedAlloc` 中分配，按实际字节记账；Go 正向 `Consume` 的位置（`finalizeCurrentSeg`、`tryToSpill` 的预记、`resetHashTableContextForRestore` 的负记）改为 `flush` + `checkpoint()?`。Go 在建桶数组**之前**先预记它的大小，好让落盘动作有机会先触发（`tryToSpill` 的注释）；Rust 保留这个时机：先 `consume(估算)` 并检查，再 `consume(-估算)`，然后真正分配（由 `TrackedAlloc` 记实际字节）。
- **超额**：Part 7 之前不注册落盘动作，语句超过 `tidb_mem_quota_query` 时返回 8175，经建表 task → `buildFinished` → `joinResultCh` → `Next`，与 v1 的 R51 相同（§9.1 第 2 条）。
- **panic**：每个 task 的主体用 `catch_unwind_future` 包住，按 Go 各自的 recover 处理函数发往 `errCh` / `buildFinished` / `joinResultCh`（`handleFetchAndBuildHashTablePanic`、`handleProbeWorkerPanic`、`handleJoinWorkerPanic`、`startBuildAndProbe` 的 `defer`）。Go 中两处 `panic("...should not reach here")` / `"build key is integer but probe key is not integer"` 照样是 panic（逻辑错误），被 task 边界转成同样文本的错误。

### 4.8 落盘（Part 7）：建在 D01.10 上

**v2 用到的 D01.10 能力**：

| v2 的需要 | Go | D01.10 提供者 |
|---|---|---|
| 每个（worker, 分区）一个落盘容器，按 chunk 写、按 chunk 读回（`Add`、`NumChunks`、`FillChunk`、`Close`） | `chunk.DataInDiskByChunks` | **Part 2**（`DataInDiskByChunks` 全量读写） |
| 临时目录、`SpillFile`（校验、加密、`Drop` 删除）、磁盘 tracker 与全局磁盘配额 | `pkg/util/disk`、`checksum`、`encrypt` | **Part 1**（PR #1217） |
| 落盘动作注册到会话 tracker（`FallbackOldAndSetNewAction`） | `e.Ctx().GetSessionVars().MemTracker` | **Part 1**（`ExecCtx::session_mem_tracker`） |
| 写盘不阻塞运行时线程 | goroutine 直接写 | **Part 1**（`BlockingPool` / `try_spawn_blocking`，§3.4） |
| 动作里不同步等待（Go `actionImpl` 在 `sync.Cond` 上等 `inSpilling` 结束） | `hashJoinSpillAction.actionImpl` | D01.10 spec §3.4（1）的非阻塞背压模式（`InSpilling` 时直接返回，等待放在 worker 的 await 点，用 `Notify`）；由 Part 5a / Part 7 首先实现，v2 复用同一个辅助类型，**不另写一份** |

不依赖 Part 3（`DataInDiskByRows`）、Part 4（`RowContainer`）、Part 6（聚合序列化）、Part 8（v1 落盘）。

**v2 自己的部分**（L1 移植，带 `// go:`）：落盘状态机（`notSpilled` / `needSpill` / `inSpilling`）、`hasEnoughDataToSpill`（执行器 tracker ≥ 限额 / 20）、`choosePartitionsToSpill`（按分区内存降序，直到降到限额的一半）、建表侧段的落盘格式（`hash u64` + `validJoinKey` + `rowData` 三列，行数据直接是 §4.3 的行字节）、探测侧落盘格式（`hash` + 序列化键 + 原列）、`restoreStack`、`maxSpillRound` 与 `Exceed max spill round`、恢复时的重新哈希与再落盘。

**写盘放在哪里**：Go 在取数 goroutine 里（`checkAndSpillRowTableIfNeeded`，等所有 worker 停下后）、在建表结束时（`spillRemainingRows`、`tryToSpill`）、在探测 worker 里（`spillProbeChk`）同步写文件。Rust 在同样的位置，把"要写的段 / chunk"交给 `BlockingPool::spawn_blocking(BlockingKind::Spill, ..)` 并 `await` 它（这些位置都在 task 的异步上下文里，不在 `ActionOnExceed::action` 里），所以不阻塞运行时线程，也不需要 `try_spawn_blocking` 的兜底路径。动作本身只在短互斥锁内改状态，与 D11（持有者完成落盘）一致。

### 4.9 builder 与路由

- Part 0：`build_hash_join` 改为与 Go 相同的三个条件；`is_hash_join_v2_supported()` 恒为 true（L2：Rust 没有会移动对象的 GC，目标都是 64 位）；`can_use_hash_join_v2` 按 L1。条件成立时仍返回 `blocked("D12.6", ...)`，直到 Part 6。Part 0 不碰原型会话的系统变量白名单（规则 13），所以它只对 `SET_VAR` hint 路径有效（§1.3）。
- Part 6：`build_hash_join_v2` 按 L1（`buildHashJoinV2` 的分支、`RightAsBuildSide` 的判定、键类型的 flag / collation 复制、`markChildrenUsedCols`、其他条件的列），会话值在建执行器时取（`M-CTX`，与 v1 相同）。`executor_metrics.ExecutorCountHashJoinExec` 不移植（D14.1，与 v1 相同）。路由器无需改动（hash join 已经路由到新栈）。

## 5. 性能

### 5.1 目标

| # | 指标 | 目标 |
|---|---|---|
| G1 | SQL 级：TPC-H 中 join 最重的语句，两边都设 `tidb_hash_join_version = optimized` | tidb-rs 进程 CPU ≤ Go 的 0.9 倍；墙钟 ≤ Go 的 1.0 倍；峰值 RSS ≤ Go 的 0.6 倍 |
| G2 | 算子级：同形数据 | Rust v2 的 CPU ≤ Go v2 的 0.8 倍 |
| G3 | 与 Rust v1 比 | 报告数字，不设门槛；给负责人判断"v1 计划是否值得用 v2 内核"（§9.3 第 2 条）的依据 |
| G4 | 落盘 | 同一配额下结果相同，落盘字节数与 Go 同量级，峰值 RSS ≤ Go 的 0.6 倍 |

这些是 Part 6 合入后第一次测量的目标；Part 1–7 是 L1（加 §4.3 的安全布局），不为性能改变 Go 的算法。

### 5.2 不改变 Go 的算法也能比 Go 快的地方（Part 1–7 中直接做，L2）

都不改变结果（包括并发度 1 时的行序和 `probe_collision`）：

1. **没有 GC**：Go 的段是 64 MiB 级的大 `[]byte`，释放要等 GC，GOGC=100 时堆可以涨到存活数据的两倍；落盘后的 `clearSegments` 也要等下一次 GC 才真正还给系统。Rust 在 `clear_segments` / `reset` / `Close` 时立即释放，峰值 RSS 预期显著低于 Go（HashAgg 已经实测 0.9 GB 对 2.8 GB，engineering.md §9.2）。
2. **不为 GC 设计布局**：Go 必须把引用藏进 `uintptr` 并依赖 `heapObjectsCanMove`；Rust 的 `RowRef` 是普通整数，段可以按估算的行宽**一次预留**（定长行可精确算出 1024 行的字节数），Go 的 `rawData` 从容量 0 开始 `append`，每段要经历多次倍增复制。
3. **null map 读取不用原子操作**：`used` 标志挪出行字节后，行在探测时只读；Go 在外侧建表时对前 31 列每读一次 null 位都做一次 `atomic.LoadUint32`。
4. **去掉热循环里的 map 分配**：Go 每次成批行转列（每 32 行）都 `make(map[int]int)` 建列下标映射（`base_join_probe.go:535`），每次输出探测列时又建一个 `map[int]struct{}`（`:614`）。Rust 在 `Open` 时算好这两张表，存成 `Vec`。
5. **成批行转列按列特化**：`AppendCellFromRawData` 每格判断一次定长 / 变长；Rust 对每列在 `Open` 时选好定长或变长的拷贝函数，定长列 32 行一次循环。
6. **探测前预取**：Go 先按分区成批查好整块 chunk 的桶头（`matchedRowsHeaders`），这本来就适合预取；Rust 在批量查桶时对桶和链头的行发预取（x86_64 上用 `std::arch` 的 `_mm_prefetch`，较新的 Rust 版本在启用 SSE 时可以在安全代码中调用——Part 3 实测确认，不行就不做；aarch64 没有稳定 API，不预取）。

### 5.3 需要实现例外的（Part 8，另写例外 spec，负责人确认后才做）

1. **换哈希函数**：FNV-1 每字节一次乘法；`OneInt64` 键（最常见）可以直接对 8 字节做一次乘移混合，变长键用 `foldhash`（N6 已引入）。结果多重集不变，但分区、链、`probe_collision` 与落盘选择会与 Go 不同。
2. **键不逐行序列化成 `Vec<Vec<u8>>`**：整块的键写进一块连续缓冲（N6 的 `KeyBatch` 做法，`go-dup` 标注）；`OneInt64` 时直接比较 `i64`，不经过序列化。
3. **先比完整哈希再比键**：段里已经有每行的 `hash_values`，比较键之前先比 64 位哈希（`probe_collision` 的计数方式要随之说明）。
4. **内核开关与对照模式**：照 N6 §4.4，进程级环境变量选择 `faithful` / 优化内核，对照模式下两个内核对同一输入分别建表、探测并比较。

### 5.4 基准计划

| # | 基准 | 方法 |
|---|---|---|
| B1 | 算子级 | `#[ignore]` 的 `hashjoin_v2_bench` 测试（与 N6 的 `hashagg_bench` 同样做法，mock 子节点，`cargo test -p tidb-executor --release --lib hashjoin_v2_bench -- --ignored --nocapture`）。数据形状照 Go `pkg/executor/benchmark_test.go` 的 `BenchmarkHashJoinExec` / `BenchmarkOuterHashJoinExec`（INT 键 + VARCHAR 列、INT + DOUBLE、键重复度 1 / 10 / 100）和 `join/bench_test.go` 的 `BenchmarkHashTableBuild` / `ConcurrentBuild`（300 万行）；建表侧 10⁵–10⁷ 行；inner、内侧建表与外侧建表的 left outer；有无其他条件；并发度 1、5、8、16。四方：Rust v2、Rust v1、Go v2、Go v1。Go 侧在 tracker 仓库加一个 Go 基准文件，用 `pkg/executor/join` 的测试辅助构造 `HashJoinV2Exec`（Go 自带的 `benchmark_test.go` 只构造 v1）。报告 CPU 时间、墙钟、分配次数、峰值 tracker 字节 |
| B2 | SQL 级 | TPC-H SF1 与 SF10，strict 模式，两边 `SET GLOBAL tidb_hash_join_version = optimized`（并另跑一组 `legacy` 作对照），join 重的 Q3、Q5、Q7、Q8、Q9、Q10、Q13（left outer）、Q18、Q21；交替运行，每项至少 7 次取中位数和 95% 置信区间（#263 的做法）；报告进程 CPU、墙钟、峰值 RSS，以及 `EXPLAIN ANALYZE` 中 HashJoin 的 `build_hash_table` / `probe` 时间 |
| B3 | 落盘 | `tidb_mem_quota_query` 设为建表侧大小的 1/4，inner 与 outer 各一组：落盘字节、轮次、墙钟、峰值 RSS；`tidb_enable_tmp_storage_on_oom = OFF` 时 8175 |
| B4 | 回归 | Part 3 起每个 Part 的 PR 附 B1 的 inner / outer 两个形状，确认不比上一个 Part 慢；Part 2 附 §4.3 `RowRef` 多一次读的开销（链长 1、4、16） |

结论写进 `specs/D12.6-hash-join/v2-report.md`（Part 6 之后）。

## 6. 拆分（每个 PR 非测试代码约 1k 行以内）

顺序即合入顺序；每个 Part 单独可合并、可测试。行数是 Rust 非测试代码的估计（v1 的经验是 Go 行数的约 1.4–1.7 倍，含文档注释）。状态见 [v2-tasks.md](./v2-tasks.md)。

| Part | 范围（Go 函数） | 估计行数 | 依赖 | 测试 | 消除的桩 |
|---|---|--:|---|---|---|
| **0** | `CanUseHashJoinV2`（D10.1）、`IsHashJoinV2Supported`、`build_hash_join` 的 v2 分支改成 Go 的三个条件（条件成立时仍 `blocked`） | ~150 | 无 | 单测：`can_use_hash_join_v2` 覆盖 7 种连接类型、NA 键、无等值键、`<=>`；Strict E2E **只用 `SET_VAR` hint**：`/*+ set_var(tidb_hash_join_version=optimized) */` 下 semi / anti semi / `NOT IN` / cross / `<=>` 连接与 Go 结果相同（今天是 `blocked-by:D12.6`）；会话 / 全局级 `SET` 在 strict 下仍是 1235，等 D12.12 的 sysvar-SET 工作（§1.3） | 无（`build_hash_join` 的桩缩小范围） |
| **1** | `join_table_meta.go`（10）、`join_row_table.go`（20，不含 `heapObjectsCanMove`、`init`、`initializeBitMasks`）、`tagged_ptr.go`（5）；§4.3 的 `RowRef` 与段 | ~750 | Part 0 | 移植 `join_table_meta_test.go`（6 个）、`join_row_table_test.go`、`tagged_ptr_test.go`；新 govec 领域 `hashjoin_meta`（`newTableMeta` 对随机键 / 列类型、有无其他条件、有无 `used` 标志的全部字段，§7.2）；Go 侧核实标记宽度 | 无 |
| **2** | `row_table_builder.go`（12，不含恢复）、`hash_table_v2.go`（18）、`hashTableContext` 与分区函数（hash_join_v2.go 中约 20 个）、`BuildWorkerV2.processOneChunk` / `buildHashTable` 的同步部分 | ~1000 | Part 1 | 移植 `row_table_builder_test.go`（`TestKey`、`TestColumnsBasic`、`TestColumnsAllDataTypes`、`TestLargeColumn`、`TestBalanceOfFilteredRows`、`TestSetupPartitionInfo`）与 `hash_table_v2_test.go`（`TestHashTableSize`、`TestBuild`、`TestConcurrentBuild`、`TestLookup`、`TestRowIter`）；新 govec 领域 `hashjoin_rowtable`（每行字节去掉首 8 字节、`hashValues`、`validJoinKeyPos`、分区号）；B4 的 `RowRef` 开销 | 无 |
| **3** | `base_join_probe.go`（非落盘的 19 个）、`inner_join_probe.go`（5）、`NewJoinProbe`、`HashJoinCtxV2` | ~950 | Part 2 | 移植 `inner_join_probe_test.go`（4 个 + 嵌套循环的期望结果生成）；proptest：同一输入跑 Rust v1 Core 与 v2 Core，多重集相同（随机类型、NULL、重复键、其他条件、`Sel`）；结果 chunk 满时的恢复 | 无 |
| **4** | `outer_join_probe.go`（14） | ~550 | Part 3 | 移植 `left_outer_join_probe_test.go`、`right_outer_join_probe_test.go`；proptest 对 v1 扩到 left / right outer × 内侧 / 外侧建表；单 worker 时未匹配行在批末的顺序 | 无 |
| **5** | 外壳 `HashJoinV2Exec`（hash_join_v2.go 中非恢复的约 35 个：`Open` / `Next` / `Close`、建表与探测的 task、`createTasks` / `checkBalance` / `createBuildTasks` / `buildHashTable`、`runJoinWorker` / `probeAndSendResult` / `scanRowTableAfterProbeDone` / `waitJoinWorkers`、panic 处理）、`hashJoinRuntimeStatsV2` | ~1100 | Part 4 | 照 v1 §5.1 的外壳单测：多 worker 结果 = Core（多重集）、并发度 1 逐行 = Core、两侧子节点出错、`Next` 中途 `Close` 再 `Open`、不 `Close` 直接 drop（tracker 归零、task 全部结束）、8175、KILL；`hashJoinRuntimeStatsV2.String` 的格式单测 | 无 |
| **6** | `buildHashJoinV2`、`extractUsedColumnsInJoinOtherCondition`、`collectColumnIndexFromExpr`；去掉 Part 0 留下的 `blocked` | ~350 | Part 5；§9.1 第 2 条 | builder 单测（`RightAsBuildSide` 四种组合、内侧条件非空时的 `ErrBuildExecutor`、键类型 flag 与 collation）；**Strict E2E vs Go**（§7.3）；B1、B2 第一次测量 | `build_hash_join_v2`、`extract_used_columns_in_join_other_condition`，`build_hash_join` 的 v2 分支（3 条） |
| **7a** | `hash_join_spill.go`（6）、`hash_join_spill_helper.go` 的状态、选择与建表侧写盘（约 20 个）、`tryToSpill`、`checkAndSpillRowTableIfNeeded`、`fetchBuildSideRows` 的落盘分支 | ~950 | Part 6；**D01.10 Part 1、Part 2**；D01.10 §3.4（1）的非阻塞辅助（Part 5a 或 Part 7 先合入的那个） | 移植 `inner_join_spill_test.go`、`outer_join_spill_test.go` 中只到建表侧落盘的用例；动作在 `InSpilling` 时不阻塞；`hasEnoughDataToSpill` / 回退到 8175；磁盘 tracker 归零、文件删除（正常、出错、KILL、drop） | `HashJoinSpillHelper`、`fetch_build_side_rows`（2 条） |
| **7b** | 探测侧落盘与恢复轮次：`SetRestoredChunkForProbe`、`SpillRemainingProbeChunks`、`restoreAndProbe`、`*ForRestore*`、`controlWorkersForRestore`、`processOneRestoredChunk`、`rehash`、`startBuildAndProbe` 的循环、`prepareForRestoring`、`initMaxSpillRound`、`releaseDisk`、`reset` | ~900 | Part 7a | 移植其余落盘单测（含 `TestFallBackAction`、`TestIssue59377`、多轮再落盘、`Exceed max spill round`）；B3；E2E：小配额下 TPC-H join 结果与 Go 相同、`EXPLAIN ANALYZE` 的 disk 列非零 | 无（R51 的 v2 部分撤销，§9.1 第 2 条） |
| **8**（可选） | §5.3 的实现例外 | 另定 | 例外 spec 获负责人确认；Part 6 的 B1、B2 数据 | 照 N6 §6：内核开关下 govec / proptest / 对照模式全过 | — |

并行：Part 0 与其余无关，可以马上做；Part 3 / 4 都在 Part 2 之后，Part 4 依赖 Part 3 的 `BaseJoinProbe`，所以串行；Part 7a 可以在 Part 6 合入后、D01.10 Part 2 合入后开始。

**在制品（规则 15）**：D12.6 已经是开着的块（v2 的函数在 `optimized` 下可达），本块不新开块。

## 7. 测试

### 7.1 Go 单测

`pkg/executor/join/` 中 v2 的单测随对应 Part 移植（CONSTITUTION 第七条 1）：`join_table_meta_test.go`、`join_row_table_test.go`、`tagged_ptr_test.go`、`row_table_builder_test.go`、`hash_table_v2_test.go`、`inner_join_probe_test.go`、`left_outer_join_probe_test.go`、`right_outer_join_probe_test.go`、`inner_join_spill_test.go`、`outer_join_spill_test.go`。它们用嵌套循环算期望结果并排序比较，不依赖存储。读 `rawData` 地址、`taggedBits` 的断言改为对应的 `RowRef` 断言（L2，逐处注明）。`bench_test.go` 变成 B1 的一部分。

### 7.2 govec

v1 没有加 govec（v1 spec §5.2：joiner 的输入是执行器级的）。v2 有两处纯函数式、易于生成向量的核心，值得加：

| 领域 | 输入 | Go 侧记录 | 覆盖 |
|---|---|---|---|
| `hashjoin_meta` | 建表列类型、键下标与键类型（含有无符号混合、collation、ENUM / SET / BIT / DECIMAL / 时间）、其他条件用到的列、输出列、`needUsedFlag` | `newTableMeta` 的全部字段（`keyMode`、`rowColumnsOrder`、`columnsSize`、`serializeModes`、`nullMapLength`、`rowDataOffset`、`isJoinKeysInlined` 等） | Part 1 |
| `hashjoin_rowtable` | 一个建表 chunk（含 `Sel`、NULL、超长列）、上面的 meta、分区数、建表侧过滤结果、`keepFilteredRows` | **建表结束、探测之前**每段每行的字节（去掉首 8 字节；探测中 Go 会在行内置 `used` 位，§4.3）、`hashValues`、`validJoinKeyPos`、行所在分区与段（若改用 §4.3 的备选编码，段号不再比较） | Part 2 |

向量按 amd64 / arm64 分别生成（规则 4）。

### 7.3 端到端（Part 6 起，维护者在合入前运行 `tools/ab`）

- **Strict 模式对 Go，两边都用 `SET_VAR(tidb_hash_join_version=optimized)` hint**（会话级 `SET` 在 strict 下到不了新栈，§1.3；D12.12 的 sysvar-SET 合入后，改为会话级 `SET` 再跑一轮）：
  - TPC-H SF1 22 条（多重集；行数与 plan digest 相同）；
  - 从 Go `pkg/executor/test/jointest/hashjoin/hash_join_test.go`、`test/issuetest/executor_issue_test.go`、`test/seqtest/seq_executor_test.go` 中 `HashJoinV2Strings` 两个版本都跑的 SQL 摘成 `tools/ab/corpus` 的一个文件；
  - 一组随机 join 语料：inner / left / right outer × 内侧 / 外侧建表（`HASH_JOIN_BUILD` / `HASH_JOIN_PROBE` hint）× 单键 / 多键 / 字符串键（多种 collation）/ 有无其他条件 / 有无单侧过滤 / NULL 键 / 大量重复键；
  - **并发度 1**（hint 中同时 `set_var(tidb_executor_concurrency=1)`）再跑一遍上面的语料：此时 Go 的输出是确定的，用逐行比较（在语句上加不改变语义的标记让比较器按 exact 处理，或直接比较两边的原始行序）。
- Part 0：同样的语料中 semi / anti semi / `NOT IN` / cross / `<=>` 的语句，用 hint 设 `optimized` 时 strict 从 `blocked-by:D12.6` 变为与 Go 相同。
- Part 7b：小配额（B3）下的同一语料，以及 `tidb_enable_tmp_storage_on_oom = OFF` 时的 8175。
- 会话级测试检查结果行和列元数据（CLAUDE.md §3）。

## 8. 与 Go 的已知差异

1. **行引用不是指针**（§4.3）：`RowRef` 代替 `taggedPtr`，标记宽度固定 24 位（Go 由地址决定，实际推断也是 24）；`used` 标志在段的位图里而不在 null map 里。只是内部差异。若 Go 在某个平台上的实际宽度不是 24，`EXPLAIN ANALYZE` 的 `probe_collision` 会不同——这个数在 Go 里本来就随地址布局变化。
2. **内存记账的数值**：A1 记实际分配（与 v1 §6 第 2 条相同）；落盘选择按 tracker 字节，所以选中的分区和轮次可能与 Go 不同，结果多重集不变。
3. **并发度大于 1 时的输出顺序**：与 Go 一样不确定（§4.6），Rust 给出 Go 也可能给出的一种。
4. **Part 7 合入前不落盘**：超额返回 8175（§9.1 第 2 条）。
5. **测试钩子与 failpoint** 不移植（§2.3）。
6. 发现 Go v2 的问题时按 CLAUDE.md 规则 6 开 `upstream-pitfall` issue，并在此登记。

## 9. 待决与已定

### 9.1 需要负责人决定（CONSTITUTION 第九条 1）

1. **优先级（范围与顺序，第九条 1(c)）**：v8.5.8 默认不走 v2。建议：Part 0 现在做；Part 1–7 排在 D01.10 主线 A 和 v1 性能工作之后；Part 8 等 Part 6 的基准数据再说。选项：(A) 按建议；(B) Part 0–6 现在就做（v2 的行表设计可以先为 v1 的性能工作探路）；(C) 只做 Part 0，其余推迟到上游同步改了默认值时。**建议 (A)**。
2. **Part 7 之前超额的行为（资源行为，第九条 1(a)）**：Go 默认 `tidb_enable_tmp_storage_on_oom = ON`、并发度 5，所以几乎每个 v2 都注册落盘动作。选项：(A) 把 R51 临时扩到 v2：Part 6 合入后 v2 超额返回 8175，Part 7b 合入时撤销（v2 是选用的，影响面比 v1 的 R51 更小）；(B) Part 6 不放开，v2 一直 `blocked`，等 Part 7b 一起放开。**建议 (A)**：能早一步用 strict E2E 验证 v2 的正确性。
3. **Part 8 是否作为实现例外立项**（第九条 1(b)）：在 Part 6 的基准之后，由 Maya 写例外 spec 给负责人确认。现在只需确认"方向上允许"，不需要批准具体内容。

### 9.2 维护者已定（第九条 2，负责人评审时可以推翻）

1. 拆分与顺序按 §6。
2. 行引用与布局按 §4.3（安全 Rust、`RowRef` 的位分配、标记 24 位、`used` 位图、`newTableMeta` 按 L1）；Part 2 的基准若显示多一次读的代价显著，改用 §4.3 末尾的备选编码（内部参数）。
3. 所有权按 §4.5（每 worker 一格的行表锁、建哈希表的任务按值拿走段、`Arc` 发布只读的哈希表）。
4. 共享代码复用 `hash_join_base.rs` 与 v1 外壳的胶水，不复制。
5. 落盘建在 D01.10 Part 1、Part 2 与 §3.4（1）的非阻塞辅助上，不另写落盘层；写盘在 task 的 await 点经阻塞池完成。
6. 测试按 §7（Go 单测随 Part 移植、两个新 govec 领域、对 v1 Core 的 proptest、`optimized` 下的 strict E2E 含并发度 1 的逐行比较）。
7. Part 0 不等其余 Part，单独合入。
8. 不为放开会话 / 全局级 `SET tidb_hash_join_version` 修改 `crates/poc`（规则 13）；本块的 E2E 用 `SET_VAR` hint，会话级 `SET` 随 D12.12 的 sysvar-SET 工作放开（§1.3，评审意见，维护者 2026-12-18 决定）。

### 9.3 风险与待查

1. **使用面窄**：默认不走 v2，生产负载几乎不会替我们发现问题；正确性只能靠 §7 的语料与 proptest。随机语料要覆盖 collation、NULL、重复键、外侧建表。
2. **v1 能否做逐行参照**：不能（内侧建表 outer join 的未匹配行位置不同，§4.6），v1 只作多重集参照；逐行参照只有 Go 本身（并发度 1 的 E2E）。
3. **外壳的并发复杂度**：v2 比 v1 多一个建表阶段的多生产者 / 多消费者结构和恢复轮次，`Close` / `Drop` 的排空与 tracker 归零要逐条照 v1 §4.5 的测试做；Part 5 前用 `audit-block` 审一遍（规则 19）。
4. **`unsafe` 的诱惑**：若基准显示探测的瓶颈在链的间接读，有人会提议用真实指针。本 spec 的立场是先用安全设计；要改需要单独说明收益与审计方案，并经维护者同意。
5. **系统变量 SET 的时间**：会话 / 全局级 `optimized` 在 strict 下何时可用取决于 D12.12 的 sysvar-SET 工作，不取决于本块；在那之前用户只能用 hint 让 v2 在 strict 下执行（fallback 下 SET 由原型执行，原型跑 v1，结果多重集相同）。
6. **D01.10 的时间**：Part 7 等 D01.10 Part 1、Part 2 和非阻塞辅助；若 D01.10 排期变化，Part 7 顺延，R51 的 v2 部分随之保留。
7. **待查**：(a) Go 实际的标记宽度（Part 1 核实）；(b) `tools/ab` 是否比较 `EXPLAIN ANALYZE` 的 execution info 中的 `probe_collision`（Part 5 时查 `compare.rs`）；(c) Go 的 `"build key is integer but probe key is not integer"` 能否从 SQL 触发（Part 1 用 govec 生成器尝试；能触发就是 Go 的 panic，照第九条 3 处理）。

## 附：本文所用 ID

- A1：内存记账与配额的设计（按实际分配记账、动作链），并入 N3 spec
- D01.7 / D01.8 / D01.9：chunk、codec、collation 块
- D01.10：落盘容器与算子落盘（Part 1 = 落盘文件基础设施，Part 2 = `DataInDiskByChunks`，Part 5a = Sort 落盘，Part 7 = 并行 HashAgg 落盘，Part 8 = v1 等的落盘）
- D10.1：物理算子定义；D12.1：读执行器与 builder 的通用部分；D14.1：执行器指标
- D11：`specs/exceptions/P0-decisions.md` 中"行容器由持有者完成落盘"的负责人决定
- D12.6：本块，hash join（v1 / v2）与 joiner
- D12.12：EXPLAIN ANALYZE、PREPARE、SHOW 等语句执行（其中的 sysvar-SET 工作把系统变量 SET 移到新栈）
- N0：crate 分层；N3：并发、取消与错误边界；N6：HashAgg 的扁平分组表与内核开关（实现例外）
- R51：`docs/testing/rulings.toml` 中 hash join 超额不落盘、返回 8175 的临时偏差
- VS-HashJoinV2：承接 hash join v2 的命名切片（即本 spec）
- M-CH、M-CTX、M-GO、M-IFACE、M-KILL、M-MAPORDER、M-WG：`docs/porting/mappings.md` 中的映射规则
- L1 / L2：来源标注的等级（逐行对应 / 有理由的改写）
- PoC：原型实现（fallback 模式的回落目标）
