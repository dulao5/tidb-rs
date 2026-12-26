# D12.7 index join 执行器：spec

状态：VSJ-05b（tidb-rs#761）实现中，本 spec 随实现一起提交。块：D12.7（ROADMAP L3），另含 D00.3 的 `util/mvmap`、D12.1 的 `dedupHandles`、D10.1 的 `PhysicalTableScan.ResolveCorrelatedColumns`；crate `tidb-executor`（N0 rank 14）、`tidb-base`、`tidb-planner`、`tidb-expression`。

引用：TiDB `v8.5.8`，路径相对于 `pkg/executor/`，另有说明的除外。

相关：[VS-Join plan](../VS-Join/plan.md) §4.5（本块的设计要求）；[VS-Join tasks](../VS-Join/tasks.md) VSJ-05b 一行；[D12.6 spec](../D12.6-hash-join/spec.md)（hash join 的 Core / 外壳切分与 `joiner`，本 spec 照它写）；[D10.3 物理 join spec](../D10.3-physical-join/spec.md) §11（本块执行的 index join 计划，VSJ-05a）；[D12.1 spec](../D12.1-read-executors/spec.md)（读表执行器与 `dataReaderBuilder` 的基础）；[N3](../exceptions/N3-A1-concurrency-memory/spec.md)（并发、取消、内存）；[mappings.md](../../docs/porting/mappings.md)；CLAUDE.md 规则 14（同步 Core + worker 外壳）。

## 1. 这个块在 Go 里做什么

### 1.1 内容

| Go 文件 | 本任务移植 | 内容 |
|---|---|---|
| `join/index_lookup_join.go` | 全部 29 个函数 | `IndexLookUpJoin`（保序的 index join）：一个外侧 worker、N 个内侧 worker；`compareRow`、`newList`；`indexLookUpJoinRuntimeStats` |
| `join/index_lookup_hash_join.go` | 全部 28 个函数 | `IndexNestedLoopHashJoin`（index hash join）：有序（`KeepOuterOrder`）与无序两种结果模式 |
| `builder.go` | 13 个（另有 5 个桩） | `buildIndexLookUpJoin`、`buildIndexNestedLoopHashJoin`、`dataReaderBuilder` 的 7 个 `*ForIndexJoin` / `buildTableReaderFromKvRanges`、`buildRangesForIndexJoin`、`buildKvRangesForIndexJoin`、`dedupHandles` |
| `pkg/util/mvmap/mvmap.go` | 全部 11 个 | 多值 map（`MVMap`），`IndexLookUpJoin` 用它按编码后的 join key 找内侧行 |
| `pkg/planner/core/physical_plans.go` | 1 个 | `PhysicalTableScan.ResolveCorrelatedColumns`（从 VSJ-05a 移来，D10.3 物理 join spec §11.10 第 1 条） |

函数清单是 `specs/VS-Join/functions.tsv` 中 item 为 VSJ-05b 的行：103 行，77 个移植（D12.7 64 个、D00.3 11 个、D12.1 1 个、D10.1 1 个），26 个 `not_ported`（§2.1）。

### 1.2 `IndexLookUpJoin` 的执行流程（`join/index_lookup_join.go`，逐条与源码核对过）

- **启动**（`Next` 第一次调用，`startWorkers` :190-207）：并发度 `tidb_index_lookup_join_concurrency`（`IndexLookupJoinConcurrency()`）；`resultCh`、`innerCh` 容量都是并发度；一个外侧 worker（`newOuterWorker` :209-224，批大小 `min(req.RequiredRows(), tidb_index_join_batch_size)`）与 N 个内侧 worker（`newInnerWorker` :226-273）。每个内侧 worker 复制一份 `IndexRanges`（并发改区间，Go 注释"to avoid data race"）、复制一份 `LastColHelper` 并换新的 `TmpConstant`，并把 `2 * EstimatedMemUsage(区间下界, 区间数)` 记到**语句** tracker 上（从不释放，:254-260）。
- **外侧 worker**（`outerWorker.run` :378-414，`buildTask` :432-504）：每轮先把批大小翻倍（`increaseBatchSize`，不超过上限），外连接时若 `Next` 已经写过 `requiredRows` 就用它；按 `nextChunkCap` 逐块读子节点直到凑够行数或读完（chunk 容量从 `InitCap` 起按读到的行数翻倍）；一行也没读到时结束；有外侧过滤条件时对每块求 `outerMatch`（`VectorizedFilter`），每块的 `[]bool` 容量记到 task tracker；为每块建一个单列 blob 的 `encodedLookUpKeys` chunk。task 先发给 `innerCh`，再发给 `resultCh`（保证主线程按外侧顺序取 task）。出错时把错误放进 task 的 `doneCh` 只发给 `resultCh`；panic 时置 `Finished`、记 warn 日志 `outerWorker panicked`，建一个只带错误的 task 发给 `resultCh`；退出时关闭两个通道。
- **内侧 worker**（`innerWorker.run` :515-542，`handleTask` :552-575）：取 task，依次：
  1. `constructLookupContent`（:577-642）：对每个外侧行 `constructDatumLookupKey`（:644-684）：被外侧过滤掉、hash key 有 NULL、转换成内侧类型溢出（`ErrOverflow` / `ErrWarnDataOutOfRange`）或转换后与原值比较不相等时不查（返回 nil）；转换错误中 SET / ENUM 的截断不算错。不查的行在 `encodedLookUpKeys` 中追加 NULL；`ErrWrongValue`（非法日期）的行也追加 NULL 并跳过。其余行把 hash key 用 `codec.EncodeKey` 编码（错误经 `StmtCtx.HandleError`）存进 `encodedLookUpKeys`；有前缀列时按前缀长度截断 lookup key（`CutDatumByPrefixLen`）。每块第一行把 `EstimatedMemUsage(lookupKey, 行数)` 记到内侧 worker 的 tracker；最后把所有 `encodedLookUpKeys` 的内存记到 task tracker，再 `sortAndDedupLookUpContents`（:686-706：按 key 排序，key 相同时有 `nextColCompareFilters` 再按受影响列比较外侧行，然后去重）。
  2. `fetchInnerResults`（:722-781）：第一次时由 `ReaderBuilder.BuildExecutorForIndexJoin` 建内侧执行器（已经打开），建 `innerResult`（标签 `LabelForBuildSideResult`，挂到 task tracker）；循环读内侧执行器直到读完（`maxFetchSize > 0` 时读够就停，只有 index hash join 无序模式用）；读完或出错时关闭内侧执行器。每次循环先检查 worker 的 ctx 是否已取消。
  3. `buildLookUpMap`（:783-816）：内侧行的 hash key 没有 NULL 时编码成 key，`RowPtr` 的 8 个字节作值放进 `MVMap`。
  错误或 panic 都写进 task 的 `doneCh`（容量 1）；`handleTask` 结束时把内侧 worker 的 tracker 清零。
- **主线程**（`Next` :276-332）：外连接时把 `req.RequiredRows()` 写进 `requiredRows`；`getFinishedTask`（:334-364）：当前 task 没做完就继续用它，否则把上一个 task 的 tracker 脱离，取下一个 task 并等它的 `doneCh`（`resultCh` 关闭时返回结束）。然后逐个外侧行：内侧迭代器用完时 `lookUpMatchedInners`（:366-376）用编码 key 在 `MVMap` 中取匹配的内侧行（`MVMap.Get` 按插入顺序返回）；`TryToMatchInners` 分批写入结果；迭代器用完时没有匹配就 `OnMissMatch`，游标移到下一行；`req` 满了就返回。
- **Close**（:828-841）：取消 worker 的 ctx，等所有 worker 结束（`WorkerWg.Wait`），丢弃 tracker 与当前 task，`Finished` 置假，`prepared` 置假，`BaseExecutor.Close`；有运行时统计时延迟注册。

### 1.3 `IndexNestedLoopHashJoin` 的执行流程（`join/index_lookup_hash_join.go`）

它嵌入 `IndexLookUpJoin`，外侧 worker 相同，内侧 worker 不同：**用外侧行建哈希表**，用内侧行去探测。

- **启动**（`startWorkers` :158-197）：无序模式有全局 `resultCh`（容量为并发度）；有序模式没有全局 `resultCh`，每个 task 自带一个容量 `numResChkHold = 4` 的 `resultCh`，另有 `taskCh`（容量为并发度）按外侧顺序传 task。每个内侧 worker 有自己的结果 chunk 资源通道（无序 1 个、有序 4 个 chunk）。外侧 worker 与每个内侧 worker 都包在 `util.WithRecovery(..., finishJoinWorkers)` 中；另起 `wait4JoinWorkers`（:229-237）等所有 worker 结束后关闭 `resultCh` / `taskCh`。每个内侧 worker 用自己的 joiner（`buildIndexNestedLoopHashJoin` 克隆并发度个）。
- **`finishJoinWorkers`**（:199-227）：panic 时置 `Finished`、取消 ctx、记下第一个 panic 错误（`panicErr`），无序模式把错误发给 `resultCh`，有序模式发一个只带错误的 task 给 `taskCh`；最后 `WorkerWg.Done()`。
- **外侧 worker**（`indexHashJoinOuterWorker.run` :368-409、`buildTask` :411-439）：用 `outerWorker.buildTask`，再加每块每行的 `outerRowStatus`；有序模式另建 task 的 `resultCh` 与 `matchedInnerRowPtrs`。出错时有序模式建容量 2 的 `resultCh` 并先发给 `taskCh`，再发给 `innerCh`。task 先发 `innerCh`，有序模式再发 `taskCh`。注意 index hash join 的 `Next` 不写 `requiredRows`，所以外侧批大小只看批大小。
- **内侧 worker**（`run` :537-609、`handleTask` :679-772）：
  - 增量取内侧行（`supportIncrementalLookUp` :470-476）：无序模式且连接类型是 inner / left outer / right outer / anti semi 时 `maxFetchSize = 4096`，否则一次读完。
  - `handleTask`：另起 goroutine 对外侧行建哈希表（`buildHashTableForOuterResult` :625-667：外侧过滤掉或 hash key 有 NULL 的行不放；`codec.HashChunkRow` 出错时 panic，由 recover 变成 `errors.Errorf("%v", r)`；每块开始时 `Finished` 为真就停），同时 `constructLookupContent` + `fetchInnerResults`；等建表结束后先检查取内侧行的错误，再检查建表的错误。建表 panic 时 `handleHashJoinInnerWorkerPanic`（:669-677）还会把错误发给 `resultCh`。
  - **无序**（`doJoinUnordered` :774-814）：逐个内侧行 `joinMatchedInnerRow2Chunk`（:844-886）：`getMatchedOuterRows`（:816-842）按 hash 取候选外侧行，`EqualChunkRow` 再比较，semi join 已经匹配过的外侧行跳过；`TryToMatchOuters` 分批写入结果并更新外侧行的状态；结果满了就发出去、取新 chunk。增量模式下内侧执行器还没读完时返回，`handleTask` 再读下一批、再 join；读完后才对没有匹配的外侧行 `OnMissMatch`。
  - **有序**（`doJoinInOrder` :907-970）：先对所有内侧行 `collectMatchedInnerPtrs4OuterRows`（:888-905）把匹配的内侧 `RowPtr` 记到每个外侧行下；再按外侧顺序 `TryToMatchInners` / `OnMissMatch`；结束时最后一个结果 chunk 有行就发出去，否则还给资源通道。`handleTask` 的 defer 在有序模式下把错误发到 task 的 `resultCh`，并关闭它。
- **主线程**：无序 `runUnordered`（:275-281）从 `resultCh` 取结果；有序 `runInOrder`（:252-273）先从 `taskCh` 取 task（`isDryUpTasks`），task 带错误就返回，否则读 task 的 `resultCh` 直到关闭。`getResultFromChannel`（:300-331）在 ctx 被取消时返回 `panicErr`（有的话），否则返回 ctx 的错误。`handleResult` 交换列后把 chunk 还给 `result.src`。
- **Close**（:343-366）：取消 ctx，排空 `resultCh` / `taskCh`（`channel.Clear` 读到通道关闭，即等 `wait4JoinWorkers`，也就等所有 worker 结束），关闭各 worker 的资源通道，`Finished`、`prepared` 置假，`BaseExecutor.Close`。

### 1.4 builder 与内侧执行器（`builder.go`）

- `buildIndexLookUpJoin`（:3414-3552）：建外侧子执行器；内侧类型取内侧计划的 schema 并把字符串类型的 `Flen` 设为未指定（`Datum.ConvertTo` 不截断，上游 `21232`）；外侧 hash key 的类型用内侧 key 的排序规则与 key 列自己的 flag；按 `JoinKey` 而不是子节点 schema 建 hash 类型；内侧条件非空时报 `ErrBuildExecutor`（"join's inner condition should be empty"）；`DefaultValues` 为空时用全 NULL；有前缀列时 `HasPrefixCol`；`newDataReaderBuilder(innerPlan)`；`NewJoiner`（`markChildrenUsedCols`）；外侧 / 内侧 key 列、内侧 key 的列 ID 与排序规则、hash 列与 hash 排序规则；`JoinResult = TryNewCacheChunk`；计数器 `ExecutorCounterIndexLookUpJoin`。
- `buildIndexNestedLoopHashJoin`（:3652-3668）：在上面的结果上建 `IndexNestedLoopHashJoin`，克隆并发度个 joiner。
- `buildExecutorForIndexJoinInternal`（:4627-4675）按内侧计划的类型分派：TableReader、IndexReader、IndexLookUpReader、UnionScan（写路径，桩）、Projection、Selection、HashAgg、StreamAgg；后四种先递归建子节点，再建自己并只打开自己（`open` / `OpenSelf`）。
- `buildTableReaderForIndexJoin`（:4701-4828）：`buildNoRangeTableReader`；非分区表（或不用动态裁剪）时，common handle 用 `buildKvRangesForIndexJoin`（索引 ID -1）后 `buildTableReaderFromKvRanges`，int handle 用 `dedupHandles` 后 `buildTableReaderFromHandles`（D12.1 已移植）；分区表的动态裁剪一支是桩（§3）。
- `buildIndexReaderForIndexJoin`（:4968-5028）、`buildIndexLookUpReaderForIndexJoin`（:5030-5101）：`buildNoRange*`，非分区表时 `buildKvRangesForIndexJoin` 后 `open`；IndexLookUp 先设 `Ti.UseTableLookUp`；全局索引与分区裁剪的分支是桩（§3）。
- `buildProjectionForIndexJoin`（:5103-5153）：子节点建好后建 `ProjectionExec`，行数估计小于 `MaxChunkSize` 时不并行；出错或 panic 时关闭子执行器。
- `buildRangesForIndexJoin`（:5155-5196）：把每个 lookup content 的 key 填进区间模板（就地改模板），没有 `cwc` 时克隆追加；有 `cwc` 时用 `BuildRangesByRow` 求下一列的区间，替换模板最后一列，最后 `UnionRanges`。
- `buildKvRangesForIndexJoin`（:5199-5272）：同上，没有 `cwc` 时每个 content 直接转 KV 区间（common handle 用 `CommonHandleRangesToKVRanges`，否则 `IndexRangesToKVRangesWithInterruptSignal`），排序后返回；有 `cwc` 时先 `UnionRanges` 再整体转 KV 区间。KV 区间与临时区间的内存估算记到传入的 tracker。
- `dedupHandles`（:4830-4848）：key 都是同一个 int 时才是合法的 handle。

### 1.5 调用方与路由

- 生产调用方是 `executorBuilder.build` 对 `PhysicalIndexJoin` / `PhysicalIndexHashJoin` 的分派（builder.go:270-275）。计划由 VSJ-05a 的 `tryToGetIndexJoin` 产生。
- 路由（plan §4.1 规则 b）：`precheck.rs` 在 VSJ-07 之前见到 `JOIN` 一律回退原型，所以本任务合入后生产路径上 join 语句仍不进新栈；`--new-stack=strict` 与会话级测试（直接调新栈）能执行到这里。`PhysicalIndexMergeJoin` 仍停在 `buildIndexLookUpMergeJoin` 的桩上。
- `PhysicalTableScan.ResolveCorrelatedColumns` 在 Go 中只有 `TableReaderExecutor.Open`（`table_reader.go:266`，读表的访问条件含关联列，即 Apply 内侧）、`IndexMergeReaderExecutor` 与 MPP `fragment.go` 调用；index join 不调用它。本任务移植函数本身与单元测试，`TableReaderExecutor.Open` 的关联列分支仍是桩，等 Apply（VS-Subquery）提供关联列的值（§3、§9 第 1 条）。

### 1.6 依赖

全部已移植：`joiner`（D12.6）、`chunk.List`、`Iterator4Slice` / `Iterator4List`、`codec.EncodeKey` / `HashChunkRow` / `EqualChunkRow`、`unsafeHashTable`（D12.6 的 `hash_table_v1.rs`）、`ColWithCmpFuncManager`（VSJ-05a）、`ranger.UnionRanges` / `CutDatumByPrefixLen`、distsql 的区间转换、读表执行器与 `buildNoRange*`、`buildTableReaderFromHandles` / `buildTableReaderBase`（D12.1 第 2C 部分）、`ProjectionExec` / `SelectionExec` / `HashAggExec` / `StreamAggExec`。

## 2. 函数清单的划分

### 2.1 移植（77 个）与不移植（26 个）

见 §1.1。`not_ported` 的 26 行：

- `index_lookup_merge_join.go` 的 21 个与 `buildIndexLookUpMergeJoin`：IndexMergeJoin 执行器只在 `tidb_enable_index_merge_join=ON`（默认 OFF）或 `INL_MERGE_JOIN` hint 下用到；`buildIndexLookUpMergeJoin` 留桩（§3）。
- `buildUnionScanForIndexJoin`：写路径（脏事务的 UnionScan），留桩。
- `partitionPruning`（dataReaderBuilder 的方法）、`prunePartitionForInnerExecutor`：分区表内侧（D09.12 / D06.4），留桩。
- `buildHashJoinV2`：hash join v2（`tidb_hash_join_version=optimized`，v8.5.8 默认 legacy），留桩。

### 2.2 清单外、随本任务一起移植的

- `pkg/util/mvmap/fnv.go` 的 `fnvHash64`（D00.3）：`MVMap` 的哈希函数。
- `pkg/expression/util.go` 的 `SubstituteCorCol2Constant`（D08.12）：`ResolveCorrelatedColumns` 用它。关联列的值在执行器的求值状态里（N4 §3.4），所以多一个 `&EvalState` 参数（L2）。

## 3. 边界桩

| Rust 位置 | Go 位置 | 类型 | 调用时 |
|---|---|---|---|
| `build_index_look_up_merge_join` | builder.go:3554 `buildIndexLookUpMergeJoin` | `blocked-by:D12.7`（不移植，§2.1） | 计划是 `PhysicalIndexMergeJoin`（只在打开 `tidb_enable_index_merge_join` 时出现） |
| `build_union_scan_for_index_join` | builder.go:4677 | `blocked-by:X`（写路径） | 内侧计划是 UnionScan；规划器在 `constructInnerUnionScan`（`blocked-by:D09.8`）已先停下，走不到 |
| `DataReaderBuilder::partition_pruning` | builder.go:5682 | `blocked-by:D09.12` | 内侧 TableReader 是分区表且用动态裁剪 |
| `prune_partition_for_inner_executor` | builder.go:3983 | `blocked-by:D09.12` | 内侧 IndexReader / IndexLookUp 是分区表且用动态裁剪（非全局索引） |
| 内侧 IndexReader / IndexLookUp 的全局索引分支 | builder.go:4985-4997、:5054-5067（`getPartitionIDsAfterPruning`） | `blocked-by:D09.12` | 全局索引（分区表） |
| `build_hash_join_v2` | builder.go:1681 | `blocked-by:D12.6`（VS-HashJoinV2） | `buildHashJoin` 选 v2 时；`buildHashJoin` 本身仍是 `blocked-by:D10.1` 的桩 |
| `SubstituteCorCol2Constant` 的 `GROUPING` 分支 | expression/util.go:691-695 | `blocked-by:D09.4`（`GROUPING` 函数未移植） | 访问条件里有 `GROUPING`（走不到：它只出现在 Expand 之上） |
| `TableReaderExecutor.Open` 的关联列分支（已有） | table_reader.go:264-277 | 保留 `blocked-by:D10.1`，说明改为"等 Apply 提供关联列的值" | Apply 内侧（VS-Subquery） |

删除：`physical_plans.rs` 的 `resolve_correlated_columns` 桩（整函数）；`builder.rs` 中 `build` 默认分支对 `IndexJoin` / `IndexHashJoin` 的覆盖（原来落在 `("D12.0", "an executor for this plan")`）。

## 4. Go → Rust 的结构映射

### 4.1 文件与类型

| Rust 文件 | Go 来源 | 内容 |
|---|---|---|
| `crates/base/src/mvmap/mod.rs`、`fnv.rs` | util/mvmap | `MVMap`、`Iterator`、`fnv_hash64` |
| `crates/executor/src/join/index_lookup_join_core.rs` | index_lookup_join.go | Core：`OuterCtx`、`InnerCtx`、`IndexJoinLookUpContent`、`LookUpJoinTask` 的数据、外侧批的后半段（过滤、编码 key 的 chunk）、`constructLookupContent` / `constructDatumLookupKey` / `sortAndDedupLookUpContents` / `compareRow` / `buildLookUpMap` / `hasNullInJoinKey` / `lookUpMatchedInners`、主线程逐行 join 的一步、运行时统计 |
| `crates/executor/src/join/index_lookup_join.rs` | index_lookup_join.go | 外壳：`IndexLookUpJoin` 的 `Open` / `Next` / `Close` / `Drop`、`startWorkers`、两个 worker 的 `run`、`buildTask` 的取数部分、`fetchInnerResults`、`handleTask`、`getFinishedTask`、`IndexJoinExecutorBuilder` trait |
| `crates/executor/src/join/index_lookup_hash_join_core.rs` | index_lookup_hash_join.go | Core：`buildHashTableForOuterResult`、`getMatchedOuterRows`、`joinMatchedInnerRow2Chunk`、`collectMatchedInnerPtrs4OuterRows`、`doJoinUnordered`、`doJoinInOrder`（后三者是可恢复的状态机） |
| `crates/executor/src/join/index_lookup_hash_join.rs` | index_lookup_hash_join.go | 外壳：`IndexNestedLoopHashJoin` 与它的 worker、通道 |
| `crates/executor/src/join/index_join_tests.rs` | — | 单元测试 |
| `crates/executor/src/builder.rs` | builder.go | 两个 `build*Join`、`DataReaderBuilder` 的 `*ForIndexJoin`、区间函数、`dedup_handles`、桩 |
| `crates/planner/src/core/physical_plans.rs` | physical_plans.go | `resolve_correlated_columns` |
| `crates/expression/src/util.rs` | expression/util.go | `substitute_cor_col2_constant` |

### 4.2 Core 与外壳的切分（规则 14）

- **Core 是同步的**，不持有通道，不起任务。`IndexLookUpJoin` 的 Core 是一组以 task 的字段为参数的函数（下称 "task 的字段"：`outer_result`、`outer_match`、`encoded_lookup_keys`、`inner_result`、`lookup_map`、游标），外加两个持有状态的类型：`InnerWorkerCore`（内侧 worker 去掉通道后的部分：两侧上下文、复制的区间、`nextColCompareFilters`、tracker、求值状态）与 `IndexLookUpJoinCore`（主线程的 joiner、内侧迭代器的位置、`innerPtrBytes`）。
- **一个 Go 函数里既算又收发**的地方拆成 Core 的步骤加外壳的循环：
  - `outerWorker.buildTask`：读子节点的循环（`exec.Next` 是异步的）在外壳；读完之后的过滤与编码 key 的 chunk 是 Core 的 `finish_outer_task`（`go-part`）。
  - `innerWorker.handleTask` / `fetchInnerResults`：建内侧执行器、读内侧执行器在外壳；`constructLookupContent`、`buildLookUpMap` 在 Core。
  - `IndexLookUpJoin.Next`：取 task（等 `doneCh`）在外壳；每个外侧行的那一步（`lookUpMatchedInners`、`TryToMatchInners`、`OnMissMatch`、游标）是 Core 的 `join_one_step`，外壳按 Go 的循环调用它直到 `req` 满或 task 做完。
  - index hash join 的 `joinMatchedInnerRow2Chunk` / `doJoinUnordered` / `doJoinInOrder`：在 Go 发送结果 chunk 的地方（`resultCh <- joinResult`）Core 返回 `JoinStep::Full`，游标留在状态里；外壳发出结果、取新 chunk（`getNewJoinResult`）后再调同一个函数，从游标处继续（同 D12.6 §4.2）。匹配行保存为 `RowPtr`，恢复时在剩下的行上重建 `Iterator4Slice`。
- 结果相同的理由：Core 的每一步与 Go 循环体的一次迭代一一对应，外壳在 Go 收发的位置收发，背压（每个 worker 同时最多 1 个或 4 个结果 chunk）与 Go 相同。
- **内侧 task 各阶段之间的让出点**（#792，N3 §3.1 第 5 条）：内侧 worker 处理一个 task 的几个同步阶段（`constructLookupContent` 连同其中的 `sortAndDedupLookUpContents`、`buildKvRangesForIndexJoin` 与建内侧读表执行器、`buildLookUpMap`；index hash join 还有 `buildHashTableForOuterResult` 与之后的连接）原来在一次 poll 里连着跑完：等在 `innerCh` 里的下一个 task 收下时不挂起，上一个 task 的 `buildLookUpMap` 也连进来。TPC-H Q3（SF1）上每个 task 这样占住运行时线程约 11 ms（p50，最长 37 ms），超过 10 ms 的 poll 停顿阈值（#787）。外壳在每个阶段之前加一个让出点 `yield_between_phases`：
  - `IndexLookUpJoin`（`handle_task_body`）：`constructLookupContent` 之前、`fetchInnerResults` 之前、`buildLookUpMap` 之前；
  - `IndexNestedLoopHashJoin`（`handle_task_body`）：建哈希表之前、`constructLookupContent` 之前、`fetchInnerResults` 之前、连接之前；
  - builder（`buildTableReaderForIndexJoin`、`buildIndexReaderForIndexJoin`、`buildIndexLookUpReaderForIndexJoin`）：建好 kv 区间（或 `dedupHandles`）之后、建或打开读表执行器之前。
  
  让出点就是不带检查的 checkpoint（`tidb_runtime::checkpoint(&())`）：本次 poll 用完时间片（默认 1 ms）才让出，否则只读一次时钟；不做 KILL 检查和内存检查，所以 Go 检查 KILL 与配额的位置不变（`M-KILL` 的检查点仍只在 Go 的位置）。Core 不变，仍是同步的；各阶段的先后、错误的先后与 Go 相同，让出只把一个 task 分到几次 poll 里。一个阶段本身超过阈值时（例如单个 task 的 `constructLookupContent` 很长）要在 Core 里分步，本任务不做，需要时另开 issue。

### 4.3 内侧执行器在执行时怎么建（N2）

Go 的内侧 worker 在执行中对每个 task 调 `BuildExecutorForIndexJoin`，它用 builder 里的会话（`b.sctx`）现建读表执行器（`buildNoRangeTableReader` 等）、Projection、Selection、聚合。tidb-rs 的执行器不持有会话（N2），worker 任务里没有 `SessionContext`。做法：

- **建执行器时准备好"内侧模板"**（glue `prepare_index_join_inner`）：在 `buildIndexLookUpJoin` 中、`newDataReaderBuilder` 之后，用会话把内侧计划树走一遍，对每个节点做 Go 每个 task 都会做的、只依赖会话与计划的那一半：TableReader / IndexReader / IndexLookUpReader 调 `buildNoRange*`（得到不带区间的读表执行器）；Projection / Selection / HashAgg / StreamAgg 取出各自要读的会话值（执行器上下文、`BaseExecutorV2` 的原型、并发度、`EnableVectorizedExpression` 等）。模板存在 `DataReaderBuilder` 中（`index_join_inner` 字段），只读、在 worker 间共享（`Arc`）。
- **每个 task 照 Go 的顺序建执行器**（`build_executor_for_index_join_internal` 等函数，L2）：复制模板中的读表执行器（与 `buildNoRange*` 的结果逐字段相同：DAG 请求、列、`paging`、运行时统计的同一个对象），再按 Go 设置区间、打开；Projection / Selection / 聚合按 Go 的构造逻辑从模板的值与子执行器建成，再 `open` / `OpenSelf`。
- 结果相同的理由：`buildNoRange*` 在一条语句内对同一个计划总是得到相同的结果（它读的会话值在语句执行中不变，快照 TS 已在 `newDataReaderBuilder` 时冻结）。差别只是 `buildNoRange*` 的错误（如分区表、缓存表的 `blocked`）在建 join 执行器时就返回，而 Go 在第一个 task 时返回——对路由器更好：还没有执行器打开，语句可以回退（§6 第 3 条）。
- 聚合的构造：`buildHashAggFromChildExec` / `buildStreamAggFromChildExec` 原来直接读会话。改为先由胶水 `AggBuildEnv::from_session` 取出它们读的会话值，函数体读 `AggBuildEnv`；普通的 `buildHashAgg` / `buildStreamAgg` 路径行为不变（同一组值，同一时刻取）。

### 4.4 task、通道与所有权（`M-GO`、`M-CH`、`M-WG`）

goroutine → `HomeTasks` 的 task（N3 §3.1 第 3 条的例外，不是 Go 移植），用 D12.6 的方式计数（`WaitGroup` + drop guard）：

- **先在 `Next` 里运行**：外侧 worker 和第一个内侧 worker 由 `Next` 在等结果时顺便 poll，不另起 task，省掉跨线程唤醒。`Close` 等 worker 结束时也这样 poll。
- **活多了就移到池里**：一个 task 超过 128 行外侧行时、需要第二个内侧 worker 时，或 `Next` 装满一个 chunk、要交给上层处理时，全部移到 `ExecPool`（没有池时在当前 runtime 上），之后与 Go 一样并行。128 行这一条是实测加上的：没有它时，外侧 worker 要和第一个大 task 轮流运行，读下一批就晚了，5,000 行的 join 延迟多出 9%–20%。128（代码里的 `MAX_ROWS_AT_HOME`）是可以再调的经验值，与外侧批大小从小到大的增长方式有关；改了增长方式就要重新测。
- **内侧 worker 按需启动**：Go 一开始就起 N 个；这里由外侧 worker 在发 task 之前判断，已启动的都在忙才再起一个，上限仍是 N。内侧 worker 的结构（tracker、复制的区间）仍在 `startWorkers` 里一次建好 N 个，所以内存记账和超配额报错的时刻与 Go 相同。

**IndexLookUpJoin**

| Go | Rust |
|---|---|
| `lookUpJoinTask`（外侧、内侧 worker 与主线程共享同一个指针） | `Box<LookUpJoinTask>` 在三者之间**移交**：外侧 worker 建好后连同一个 `oneshot` 发送端交给内侧 worker；内侧 worker 做完后通过 `oneshot` 把 task 与错误一起交给主线程 |
| `innerCh`（容量并发度，N 个 worker 共同接收） | `mpsc`，接收端在 `Arc<tokio::Mutex>` 中 |
| `resultCh`（容量并发度） | `mpsc`，元素是 task 的 `oneshot` 接收端（Go 的 `task.doneCh`）；外侧 worker 先发 `innerCh` 再发 `resultCh`，主线程按外侧顺序取 |
| `task.doneCh`（容量 1） | `oneshot`；外侧 worker 出错或 panic 时直接放好结果再发给 `resultCh` |
| worker 的 ctx 与 `cancelFunc` | `watch`（`FinishCh`），`Close` 发出；worker 在 Go `select ctx.Done()` 的位置检查 |
| `Finished *atomic.Value` | `Arc<AtomicBool>`，也作为 `IndexRangesToKVRangesWithInterruptSignal` 的中断信号 |
| `WorkerWg` | `WaitGroup` 与 `HomeTasks::join` |

外侧子执行器随外侧 worker 的 task 移交，task 结束时通过 `oneshot` 交回，`Close` 等到后放回再由 `BaseExecutor.Close` 关闭（同 D12.6 §4.4）。内侧执行器属于 task（`task.inner_exec`），按 Go 在 `fetchInnerResults` 的 defer 位置关闭（drop guard）。

**IndexNestedLoopHashJoin**

| Go | Rust |
|---|---|
| `innerCh` | 同上 |
| 全局 `resultCh`（无序） | `mpsc`；每个 worker 与 `finishJoinWorkers` 持有发送端，waiter 在 Go `close` 的位置丢弃最后一个 |
| `taskCh`（有序）与 `task.resultCh`（容量 4，出错的 task 容量 2） | `taskCh` 传"task 句柄"（task 的错误与它 `resultCh` 的接收端）；task 本体（含 `resultCh` 的发送端）发给内侧 worker |
| `joinChkResourceCh[i]` | 每个 worker 一个 `mpsc`，预先放满；`indexHashJoinResult.src` 是它的发送端 |
| `panicErr`（`Mutex` + `atomic.Bool`） | `Arc<parking_lot::Mutex<Option<Error>>>` + `AtomicBool` |
| `util.WithRecovery(f, finishJoinWorkers)` | task 主体包在 `catch_unwind_future` 中，结束时调 `finish_join_workers` |

### 4.5 生命周期：`Close` 与 `Drop`

- `IndexLookUpJoin.Close`：发出取消、await 所有 task（Go 的 `WorkerWg.Wait`；Rust 还要取回外侧子执行器），丢弃当前 task（其中的内侧执行器若还开着，先关闭）、tracker，`Finished`、`prepared` 置假，`BaseExecutor.Close`，延迟注册统计。
- `IndexNestedLoopHashJoin.Close`：发出取消；排空 `resultCh` / `taskCh` 直到关闭（等 waiter，也就等所有 worker）；await 所有 task；丢弃资源通道；其余同上。
- **`Drop`**（Rust 独有，N3 §3.5）：没有 `Close` 就被丢弃时，发出取消，直接丢弃还在 `Next` 里运行的 worker，abort 已移到池里的 task。worker 持有的内侧执行器随 task 被丢弃（它们自己的 `Drop` 中止各自的读）。abort 不等 task 结束（正在另一个线程上执行的 task 要到下一个等待点才停，被取消的 future 稍后才在运行时上丢弃，例如内侧 worker 的 `handleTask` 清零 guard 这时才把自己的 tracker 清零），这时脱离 tracker 可能让语句 tracker 永久留下错误的余额（`Tracker::remove` 先断开再减去子 tracker 的字节，记账先加子 tracker 再读父 tracker）。所以执行器 tracker 的最终清零与脱离由执行器和每个 task 共享的 `FinalDetach`（胶水，`final_detach.rs`）完成：执行器把它放在最后一个字段，外侧 worker 和每个内侧 worker 在 future（或交回的值）丢弃之后才放下自己的份额，最后一个放下的执行它，此时已没有 task 能再记账（#781，与 hash join、sort 的 #776 相同）。index hash join 的守卫放在它自己的最后一个字段（在内嵌的 `IndexLookUpJoin` 之后）；它被丢弃时先把内嵌执行器的 tracker 交给自己的守卫，内嵌执行器不再自己清零脱离。
- **`Close` 与守卫**：`IndexLookUpJoin.Close` 照 Go（`index_lookup_join.go` 的 `e.memTracker = nil`）丢掉 tracker 但不脱离它：task 都已等到，守卫不执行就放下（`leave_attached`），之后丢弃执行器也不脱离这个 tracker，与改动前相同；每次 `Open` 建新的 tracker 和新的守卫。`IndexNestedLoopHashJoin.Close` 不脱离 tracker（与 Go 相同），`Open` 复用同一个 tracker（`Reset` 后重新挂上）和同一个守卫，执行器之后被丢弃时由守卫清零脱离，也与改动前相同。
- 任何一个 task 不能完成（runtime 关闭）时，`Close` 在其他步骤做完后返回该错误（同 D12.6）。
- **`startWorkers` 中途出错**：Go 先起外侧 worker，再建内侧 worker；建某个内侧 worker 时可能超过内存配额（在 `Consume` 中 panic），之后由 `Close` 取消并等待外侧 goroutine、关闭子执行器。Rust 先建好全部内侧 worker，再起外侧 worker，所以出错时还没有 task，外侧子执行器仍在执行器里，由 `Close` 关闭，正好一次。用户看到的错误相同；区别只是外侧子执行器这时还没有开始读。测试 `inner_worker_creation_failure_still_closes_the_outer_child`。

### 4.6 panic、错误与 `defer`（`M-PANIC`、`M-DEFER`）

- 每个 worker 的主体用 `catch_unwind_future` 包住，panic 转成 `get_recover_error` 的错误，按 Go 各自的 recover 处理：`IndexLookUpJoin` 的外侧 worker 置 `Finished`、记 warn 日志 `outerWorker panicked`（字段 `recover`、`stack`）并发一个带错误的 task；内侧 worker 置 `Finished`、记 `innerWorker panicked`，错误写进当前 task 的 `doneCh`；index hash join 走 `finishJoinWorkers`。
- `handleTask` 结束时把内侧 worker 的 tracker 清零（Go 的 defer），两种执行器都用跨过主体的 drop guard，主体 panic 时也清零（评审第 1 轮修正 index hash join 原来在主体返回后才清零的问题，测试 `inner_panic_releases_the_inner_worker_memory`）。`fetchInnerResults` 的"不再需要就关闭内侧执行器"是 drop guard。`buildProjectionForIndexJoin` 出错时关闭子执行器同理。
- 超过内存配额时 Go 在 `Consume` 中 panic，Rust 是 `consume` 返回的错误，走同一条错误路径（N3 3.4）。
- index hash join 建哈希表出错时 Go `panic(err.Error())` 再 recover 成 `errors.Errorf("%v", r)`：错误变成只有消息的普通错误（1105）。Rust 照此把错误换成 `Error::plain(消息)`，并同样发一次到 `resultCh`。

### 4.7 内存记账（`M-MEM`）

- tracker 树与 Go 相同：语句 tracker ← 执行器 tracker（`e.ID()`）← 每个 task 的 tracker（标签 -1）← `outerResult` / `innerResult` 的 `List` tracker；内侧 worker 的 tracker（`LabelForIndexJoinInnerWorker`）挂在执行器 tracker 上。Go 的每处 `Consume` 照移植（估算值）。
- `MVMap`、index hash join 的哈希表在 Go 中不记账；Rust 的 `unsafeHashTable` 需要一个 `TrackedAlloc`，给它一个不挂在树上的 tracker（与 Go 一样不计入语句）。
- 复制区间时记到语句 tracker 的估算值从不释放（Go :259），照移植。

### 4.8 其他映射

- `IndexJoinExecutorBuilder` 接口是 trait，方法返回 boxed future（`M-IFACE`、`M-GOCTX`）；`DataReaderBuilder` 实现它，测试用 mock 实现。参数多了 `&ExecCtx`（打开执行器要用）与求值状态（`BuildRangesByRow` 要用）。
- `IndexJoinLookUpContent.Row` 是借用外侧 `List` 的 `Row<'a>`；task 的字段分开借用。
- `MVMap` 的值是 `RowPtr` 的 8 个字节，照 Go 的内存布局（`chk_idx`、`row_idx` 各 4 字节，小端，`unsafe.Pointer` 写入在 amd64 / arm64 上都是小端）。
- `ctx.Err()`：worker 的 ctx 被取消时 Go 返回 `context.Canceled`，Rust 返回消息为 `context canceled` 的普通错误。`Next` 的 ctx（会话的）在 Rust 中由丢弃 future 取消（`M-GOCTX`），没有对应的 `select`。
- 运行时统计：`indexLookUpJoinRuntimeStats` 的计数用 `AtomicI64`（Go 用 `atomic.AddInt64`），`Close` 时注册它的快照。

## 5. 测试计划与结果

### 5.1 Rust 单测（实际写的，全部通过）

- `crates/base/src/mvmap/mod.rs`：`put_get_len_and_iterate`（同 key 多值按插入顺序、不同 key、空 key、`Len`、`Iterator`）、`fnv_hash_matches_go`、`slices_roll_over`（data slice 超过 64 KiB 换页）。`crates/base/src/gostd/fnv.rs`：`io_write_matches_hasher_write`（`Sum64` 作为 `io::Write`）。
- `crates/executor/src/join/index_join_tests.rs`（25 个；#770 用一个新测试替换了原来固定 Go 行为的测试，仍是 25 个；#781 加 8 个，#792 加 2 个，共 35 个）：
  - Core：`hash_join_core_in_order_resumes_at_full_chunks`、`hash_join_core_unordered_resumes_at_full_chunks`（结果 chunk 满时返回 `Full`，下次从断点继续，结果与按定义算出的相同）、`hash_join_core_semi_join_outputs_each_outer_row_once`。
  - 外壳（mock 外侧子执行器 + mock `IndexJoinExecutorBuilder`）：`lookup_join_every_joiner_keeps_the_outer_order`（`IndexLookUpJoin` 的 inner / left outer / semi / anti semi，结果按外侧顺序；结束后 tracker 归零）、`hash_join_every_joiner_in_both_orders`（index hash join 有序与无序）、`small_result_chunks`、`outer_filter_rows_are_unmatched`、`hash_join_incremental_fetch`（`maxRowsPerFetch` 的增量取内侧行）、`errors_and_panics_reach_next`（内侧出错、外侧出错、内侧 panic）、`close_in_the_middle_then_reopen`、`drop_in_the_middle_aborts_the_tasks`、`killed_statement_returns_the_kill_error`。评审第 1 轮加：`inner_worker_creation_failure_still_closes_the_outer_child`（第二个内侧 worker 超过内存配额，`Close` 关闭外侧子执行器正好一次，§4.5）、`inner_panic_releases_the_inner_worker_memory`（§4.6）。
  - tracker 的最终清零与脱离（#781，§4.5，三种外壳：`IndexLookUpJoin`、无序与有序的 index hash join）：`drop_at_every_await_zeroes_memory_and_preserves_killer`（在每个等待点丢弃语句）、`dropped_while_the_outer_worker_is_inside_a_poll_detaches_after_it` 与 `dropped_while_an_inner_worker_is_inside_a_poll_detaches_after_it`（被丢弃时某个 task 正卡在一次 poll 里，tracker 要等它的 future 丢弃后才脱离）、`every_task_holds_a_share_of_the_final_detach`（task 都停住时守卫的份额与已启动的 task 数正好对上，内侧 worker 启动前后各查一次）、`dropped_before_its_tasks_start_detaches_after_its_fields`、`dropped_on_an_error_or_early_return_detaches_after_its_last_task`（外侧出错、内侧出错、读到第一块就返回，都不调 `Close`）、`close_then_drop`、`reopen_after_close_keeps_the_tracker_attached`（`Close` 后再 `Open`：index hash join 复用同一个 tracker 和守卫，换新守卫会让旧守卫立刻执行，把刚挂上的 tracker 又脱离）。
  - 查找键（评审第 1 轮，`lookup_keys` 模块，每个测试都用变异验证过：把对应分支改坏时失败）：转换后值不同不查找（DOUBLE 1.5 → BIGINT）、溢出与 NULL 与外侧过滤不查找且不报错（BIGINT 300 → TINYINT）、YEAR 越界（`ErrWarnDataOutOfRange`）不查找、ENUM / SET 的截断不是错误（其他类型是）、查找键只含索引列而哈希键含全部 join key、按 key 排序去重（含不区分大小写的排序规则）、`compareRow`、前缀索引列的查找键截到前缀长度、查找表跳过 NULL join key、index hash join 哈希命中后再比较 key（哈希冲突不连接）。
  - 被外侧过滤拒绝的外侧行算作未匹配（#770，裁定 R53）：`outer_row_rejected_by_the_outer_filter_is_unmatched_with_and_without_join_keys`。没有 join key 与有 join key 两种情况，inner / left outer / semi / anti semi 四种 joiner，`IndexLookUpJoin` 与有序、无序的 index hash join（并发 1 与 2、批大小 25000 与 1，外侧 2 行一块）。外侧过滤 `v > 5` 拒绝 (1,1) 与 (3,2)，其中 (1,1) 的 key 在内侧有行：left outer join 给它们补 NULL，anti semi join 输出它们，inner 与 semi join 不输出。没有 join key 的计划规划器能产生（`indexJoinPathBuild` 在下一列有引用外侧列的比较条件时接受 0 个 join key，`index_join_path.go:268-286`），例如 `tj1 LEFT JOIN ti1 ON ti1.a = 1 AND ti1.b > tj1.b AND tj1.c > 5`（索引 `ti1(a, b)`）。去掉修正时这个测试失败（被拒绝的行与每个内侧行连接，即 Go v8.5.8 的结果，§6 第 14 条）。left outer semi 两种 joiner 是 D12.6 的边界桩（VS-Subquery），本测试不覆盖。
  - 内侧 task 各阶段之间的让出点（#792，§4.2）：`inner_worker_yields_before_each_phase_of_a_task`（在时间片为 0 的 `ExecPool` 任务里跑 `IndexLookUpJoin` 内侧 worker 的 `handleTask`，数它的 poll：lookup contents 在第 2 次 poll、内侧读表执行器在第 3 次 poll 建，读完并关闭内侧执行器的那次 poll 之后还有一次 poll 才建 lookup map；时间片用不完时整个 task 只有 1 次 poll，让出点不额外挂起）、`both_shells_are_correct_when_every_yield_point_suspends`（两种外壳、三种顺序、四种 joiner、多个 task 与内侧 worker，worker 跑在时间片为 0 的 `ExecPool` 上，每个让出点都挂起；结果、外侧顺序与内存都与不让出时相同）。其余测试跑在普通 tokio runtime 上，checkpoint 在那里不让出。
- `crates/executor/src/builder.rs`：`index_join_plans_dispatch_to_their_builders`；Go 单测 `TestBuildKvRangesForIndexJoinWithoutCwc`（30 个区间，顺序相同）、`TestBuildKvRangesForIndexJoinWithoutCwcAndWithMemoryTracker`（只比较"区间数翻倍时记账翻倍"，数值见 §6 第 10 条）的移植；`build_ranges_for_index_join_without_cwc`、`dedup_handles_keeps_rows_with_one_handle`。
- `crates/expression/src/util.rs`：`substitute_cor_col2_constant_folds_correlated_values`。
- `crates/planner/src/core/physical_plans_tests.rs`：`resolve_correlated_columns_builds_the_int_handle_range_of_the_current_value`。
- 会话测试：`every_fallback_point_restores_the_session` 的 join 用例仍停在执行器 builder 的 D12.0 默认分支，只改了注释（§6 第 3 条）。

**计划了但没有写的**（原因）：

- 内侧四种形态（TableReader、IndexReader、IndexLookUpReader、Projection on TableReader）的执行：要 mock select result 与 distsql 的存储层，测试的 mock 内侧直接给出行。由 VSJ-07 的端到端验收覆盖（§8 第 1 条）。
- `ResolveCorrelatedColumns` 的 common handle 一支：要建聚簇索引的表与主键索引信息，只测了 int handle 一支。

### 5.2 govec

计划中 `buildRangesForIndexJoin` / `buildKvRangesForIndexJoin` / `dedupHandles` 的向量没有加：这几个函数的输入要执行器级的区间、`IndexJoinLookUpContent` 与外侧行，在 govec 的生成器里要另建一套执行器上下文；改为移植 Go 自己的两个单测（§5.1）。执行器本身同 D12.6 不加 govec。

本任务加的 govec 记录是 VSJ-05a 评审的后续（规划部分，D10.3）：`findbest` 的 `sys/index_join` 加 17 条查询 × 5 组选项 = 85 条（2922 → 3007），arm64 回放 0 差异：

- 内侧聚合按比索引更多的列分组（3 条，hash join 关闭时选 index join）；
- 下一个索引列上常量的 `OR`（不经 `in` 函数的两个区间，7 条）：Rust 中停在 D10.7（`EXPECTED_BLOCKED` 的 D10.7 从 60 改为 95）；
- `<>` 给出两个区间（3 条，选 index hash join），与 Go 相同；
- 没有 join key、常量覆盖内侧索引的笛卡尔积（4 条，D10.3 spec §11.6 的说明）。

amd64 向量来自 tracker CI，本任务没有重新生成。

### 5.3 端到端

VSJ-07 放开路由后由 plan §6.2 的验收覆盖（TPC-C Stock-Level 的 `IndexJoin`、TPC-H Q8 的 `IndexHashJoin`）。会话层现在走不到 index join：伪统计信息下 join 选 MergeJoin（merge join 执行器未移植），解析器不支持 hint（D02.2）。

## 6. 与 Go 的已知差异

1. **内侧执行器的会话部分在建 join 执行器时做一次**（§4.3）。结果相同；`buildNoRange*` 的错误提前到建执行器时返回。
2. **index hash join 的建表与取内侧行不并发**（`handleTask` :714-734）：Rust 在同一个 worker 任务里先建哈希表、再取内侧行（Go 起一个 goroutine 并发）；错误的先后照 Go（先看取内侧行的错误，再看建表的错误），建表出错时同样先发一次错误到 `resultCh`。只影响时间，不影响结果。
3. **会话测试中 join 语句停下的位置**：仍停在执行器 builder 的 D12.0 默认分支。伪统计信息下这个 join 的计划是 MergeJoin（不是 index join），merge join 执行器未移植；VSJ-05a 时测试注释说停在 index join，是错的，已改。
4. **结果顺序**：`IndexLookUpJoin` 与有序的 index hash join 与 Go 相同（外侧顺序）；无序 index hash join 多 worker 时的输出顺序取决于调度，与 Go 一样不确定。
5. **内存记账的数值**：`List` 的 chunk 照 D12.6 按实际大小记账；其余是 Go 的估算值。
6. **`Close` 额外 await 所有 task**（同 D12.6 §6 第 5 条）。
7. **`ResolveCorrelatedColumns` 不写回 `ts.Ranges`**（physical_plans.go:1119、:1123）：计划是共享、只读的（规则 9），区间作为返回值交给调用方，Go 写回计划节点（并发执行时是数据竞争）。int handle 一支 Go 直接对含关联列的条件建区间（ranger 求值时读关联列的 `Data`），Rust 的 ranger 求值没有求值状态，所以先用 `SubstituteCorCol2Constant` 把关联列换成值再建区间，点集相同。
8. **测试钩子**：failpoint（`inlNewInnerPanic`、`ConsumeRandomPanic`、`TestIssue30211`、`testIndexHashJoin*`、`TestIssue49692` 等）与 `runtime/trace` 区域不移植。
9. **执行器计数器** `ExecutorCounterIndexLookUpJoin`：执行器的指标向量（D14.1）未移植，同其他执行器。
10. **`buildKvRangesForIndexJoin` 的内存记账数值**（`builder.go` 的 `memTracker.Consume`，Go 单测 `TestBuildKvRangesForIndexJoinWithoutCwcAndWithMemoryTracker` 期望 25560）：Rust 是 18240。distsql 把区间换成 kv 区间时按 Rust 实际分配的容量记账（A1），Go 按 Go 切片的大小。移植的单测只比较"区间数翻倍时记账翻倍"的关系。只影响内存配额，不影响结果。
11. **`finishJoinWorkers` 先记 `panicErr` 再取消**（`index_lookup_hash_join.go:199-220`）：Go 先 `cancelFunc()` 再加锁写 `panicErr`；Rust 先写再取消，保证主线程被取消唤醒时一定看到这个错误。Go 里主线程可能先看到通道关闭、漏掉错误（竞争），Rust 不会漏。见 #768（`upstream-pitfall`、`go-bug-fixed`，理论上的竞争，未在 Go 上复现）。
12. **取结果时偏向结果通道**（`index_lookup_hash_join.go:305-313`）：Go 的 `select` 在结果与 ctx 取消同时就绪时随机选；Rust 的 `select!` 是 `biased`，先取结果。只影响取消与最后一个结果同时到达时的先后。
13. **joiner 移进 worker**：Go 的 worker 共享执行器的 `joiners[i]`；Rust 把每个 joiner 移进它的 worker 任务，`Close` 时取回（再 `Open` 时还要用）。没有可见差异。
14. **被外侧过滤拒绝的外侧行在 `IndexLookUpJoin` 中算作未匹配**（`index_lookup_join.go:366-376` `lookUpMatchedInners`、:276-332 `Next`）：Go v8.5.8 中被拒绝的行没有查找键（`constructDatumLookupKey` :645-647 返回 nil），编码键是 NULL，字节为空；没有 join key 时内侧行的编码键也为空，`lookUpMatchedInners` 找到所有内侧行，`Next` 不看 `outerMatch`，于是这行与每个内侧行连接，而不是补 NULL（LEFT）或算作未匹配（semi / anti semi / inner）。已在 v8.5.8 上复现：`tj1(id pk,a,b,c)` 行 (1,1,0,1)、(2,1,0,10)、(3,1,5,2)、(4,1,5,20)，`ti1(id pk,a,b,v, key ab(a,b))` 行 (1,1,3,100)、(2,1,7,200)、(3,2,9,300)，`SELECT /*+ INL_JOIN(ti1) */ * FROM tj1 LEFT JOIN ti1 ON ti1.a = 1 AND ti1.b > tj1.b AND tj1.c > 5` 中 tj1 的 1、3 两行没有补 NULL。正确结果是 tj1 1、3 补 NULL，tj1 2 连接 ti1 1、2，tj1 4 连接 ti1 2；Go 的 `IndexNestedLoopHashJoin`（`buildHashTableForOuterResult` :644-646 跳过被拒绝的行）与 `HashJoin` 给出正确结果。tidb-rs 在 `look_up_matched_inners` 中对被拒绝的行不查找（没有匹配的内侧行），由 `on_miss_match` 补 NULL 或算作未匹配，与 index hash join 相同；其余操作顺序照 Go。有 join key 时内侧编码键不会为空，结果不变。见 #770（`upstream-pitfall`、`go-bug-fixed`），裁定 R53（宪章第九条 3：在 v8.5.8 上复现的结果错误，Go 的另一条路径正确；负责人 2026-12-08 批准），测试 `outer_row_rejected_by_the_outer_filter_is_unmatched_with_and_without_join_keys`。
15. **内侧 task 各阶段之间的让出点**（§4.2，#792；`index_lookup_join.go` :552-575 `handleTask`、:722 `fetchInnerResults`，`index_lookup_hash_join.go` :679-771 `handleTask`，`builder.go` :4701 `buildTableReaderForIndexJoin`、:4968 `buildIndexReaderForIndexJoin`、:5030 `buildIndexLookUpReaderForIndexJoin`）：Go 里这些阶段在一个 goroutine 里连着跑，长时间运行的 goroutine 由 Go 的调度器抢占；Rust 没有抢占，外壳在阶段之间放让出点，本次 poll 用完时间片才让出。只影响调度，不做额外的 KILL 或内存检查，结果与错误不变。
16. **小 join 的 worker 先在 `Next` 里运行，内侧 worker 按需启动**（§4.4，N3 §3.1 第 3 条的例外，负责人 2026-12-26 确认；Go `index_lookup_join.go` 与 `index_lookup_hash_join.go` 的 `startWorkers` 一开始就为每个 worker 起 goroutine）：结果、顺序、错误和内存记账不变。调用方在两次 `Next` 之间不会停着未移走的活：只要返回了整块的行，worker 就已移到池里。测试 `a_small_join_stays_in_the_callers_task`（不超过 128 行的一个 task 全程在调用方的 task 里，更大的 task 或多个 task 时在池里）。

## 7. 已决定的点

### 7.1 需要负责人决定

无（没有宪章第九条 1 的四类事项）。

### 7.2 维护者已定（按本 spec 的建议）

1. Core / 外壳的切分按 §4.2；task 在 worker 之间移交而不是共享（§4.4）。
2. 内侧执行器的会话部分在建 join 执行器时做一次，存成只读模板（§4.3）；聚合的两个构造函数改为读 `AggBuildEnv`。
3. index hash join 的建表在 worker 任务内顺序执行（§6 第 2 条）。
4. 执行器与 builder 不加 govec（§5.2）：`buildRangesForIndexJoin` / `buildKvRangesForIndexJoin` / `dedupHandles` 由移植的 Go 单测覆盖，执行器靠单元测试与 VSJ-07 的端到端验收。（原计划加 govec，实现时改了，待维护者确认。）
5. `ResolveCorrelatedColumns` 本任务移植并删除整函数桩，`TableReaderExecutor.Open` 的关联列分支等 Apply（§1.5）。
6. 内侧 task 各阶段之间的让出点只加在外壳与 builder 的异步函数里，Core 不变；让出点只让出、不做 KILL 与内存检查（§4.2，#792 的提议）。一个阶段本身超过 poll 停顿阈值时在 Core 里分步，另开 issue。（待维护者确认。）

## 8. 交给后续任务的注意点

1. VSJ-07 放开路由时，端到端验收要覆盖内侧四种形态、外连接、前缀索引列与 compare filters（下一列上的比较条件）。
2. VS-Subquery 移植 Apply 时，`TableReaderExecutor.Open` 的关联列分支改为调用 `resolve_correlated_columns`，传入 Apply 写入关联值的求值状态。

## 本文所用 ID

- A1：内存记账与配额的设计，并入 N3 spec
- D00.3：`util/*` 叶子工具文件（按需整文件移植）
- D06.4：分区表与缓存表
- D08.12：表达式工具函数（`expression/util.go` 等）
- D09.4：窗口函数与 `GROUPING` 等逻辑算子
- D09.12：分区裁剪
- D10.1：物理算子定义与 task
- D12.0：执行器框架与 builder 的分派
- D12.1：读表执行器
- D12.6：hash join 执行器与 joiner
- D12.7：本块，index join 执行器
- D14.1：执行器的指标
- N0：crate 分层；N2：会话与语句上下文的设计；N3：并发、取消与错误边界；N4：表达式的求值状态
- VS-Join：多表连接纵向切片；VSJ-05a：index join 计划；VSJ-05b：本任务；VSJ-07：join 的 EXPLAIN 与路由放开
- R53：`docs/testing/rulings.toml` 中本块的裁定（被外侧过滤拒绝的外侧行算作未匹配）
- VS-Subquery、VS-HashJoinV2：承接本切片不做的函数的后续命名切片
- M-CH、M-CTX、M-DEFER、M-GO、M-GOCTX、M-IFACE、M-KILL、M-MEM、M-PANIC、M-WG：`docs/porting/mappings.md` 中的映射规则
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
- X：不移植（写路径等）
