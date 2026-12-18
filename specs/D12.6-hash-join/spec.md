# D12.6 hash join v1 执行器与 joiner：spec

状态：VSJ-04（tidb-rs#733）已实现，本 spec 随实现一起提交。块：D12.6（ROADMAP P4），另含 D01.10 的行容器内存部分与 D00.3 的 `ConcurrentBitmap`、`hash/fnv`；crate `tidb-executor`（N0 rank 14）、`tidb-chunk`、`tidb-base`、`tidb-sessionctx`。

引用：TiDB `v8.5.8`，路径相对于 `pkg/executor/join/`，另有说明的除外。

相关：[VS-Join plan](../VS-Join/plan.md) §4.4（本块的设计要求）、§9.1 决定 2（落盘动作不注册）、§9.2 第 2、5 条；[VS-Join tasks](../VS-Join/tasks.md) VSJ-04 一行；[D12.3 spec](../D12.3-agg-executors/spec.md)（并行执行器的写法，本 spec 照它）；[D12.5 spec](../D12.5-sort/spec.md) §7（并行 sort 的 task 映射，本块照它）；[N3](../exceptions/N3-A1-concurrency-memory/spec.md)（并发、取消、内存，含 A1、A2）；[mappings.md](../../docs/porting/mappings.md)；CLAUDE.md 规则 14（同步 Core + worker 外壳）。

## 1. 这个块在 Go 里做什么

### 1.1 内容

| Go 文件 | 本任务移植 | 内容 |
|---|---|---|
| `hash_join_v1.go` | 26 个函数（不含 NAAJ 三个探测函数、`NestedLoopApplyExec`） | `HashJoinV1Exec`：`Open` / `Next` / `Close`；建表 goroutine（`fetchAndBuildHashTable`、`BuildHashTableForList`）；探测 worker（`runJoinWorker`、`join2Chunk`、`joinMatchedProbeSideRow2Chunk*`、`handleUnmatchedRowsFromHashTable`）；`joinRuntimeStats`；`aggExecutorTreeInputEmpty` |
| `hash_join_base.go` | 15 个（不含 `checkAndSpillRowTableIfNeeded`） | 取建表侧数据（`fetchBuildSideRows`）、探测侧取数 goroutine（`fetchProbeSideChunks`、`wait4BuildSide`、`getProbeSideResource`）、`hashJoinRuntimeStats` |
| `hash_table_v1.go` | 32 个（不含 `ActionSpill`、`AlreadySpilledSafeForTest`、`GetNullBucketRows`） | `HashContext`、`hashRowContainer`（行容器 + 哈希表）、`entryStore`、`unsafeHashTable`、`concurrentMapHashTable` |
| `concurrent_map.go` | 5 个 | 320 个分片的 `concurrentMap` |
| `joiner.go` | 33 个（五种连接类型 + `baseJoiner` + `NewJoiner` / `JoinerType`） | 把匹配到的行拼成输出行、执行其他连接条件、处理未匹配的外侧行 |
| `joinversion/join_version.go` | 1 个 | `IsOptimizedVersion` |
| `pkg/util/chunk/row_container.go` | 19 个（内存部分，D01.10） | `RowContainer`、`mutexForRowContainer` |
| `pkg/util/bitmap/concurrent.go` | 7 个（D00.3） | `ConcurrentBitmap` |
| `pkg/executor/builder.go` | 2 个，均为桩 | `buildHashJoin`、`extractUsedColumnsInJoinOtherCondition` |

函数清单是 `specs/VS-Join/functions.tsv` 中 item 为 VSJ-04 的行（140 个要移植：D12.6 114 个（其中 2 个是桩）、D01.10 19 个、D00.3 7 个；另有 307 个 `not_ported` 的行不移植）。

### 1.2 执行流程要点（逐条与源码核对过）

- **建表**（`Next` 第一次调用时启动）：建表 goroutine 再起一个取数 goroutine（`fetchBuildSideRows`），通过容量 1 的 `buildSideResultCh` 把建表侧 chunk 交给 `BuildHashTableForList`；后者把每个 chunk 加进行容器（`RowContainer.Add`），对连接键算 FNV-1 64 位哈希，键不为 NULL（或该键是 null-safe 等值）的行插进哈希表。哈希表是 320 个分片的 map，值是 `entry` 链表，新 entry 插在链表头（`value.Next = old`），所以同一个键匹配到的行按插入的**逆序**出现。
- **`UseOuterToBuild`**（外连接用外侧建表）：每个建表 chunk 配一个 `ConcurrentBitmap`，探测时匹配到的建表行置位；所有探测结束后，每个 worker 按 `i = WorkerID; i += Concurrency` 扫描自己负责的 chunk，对没有置位的行调 `OnMissMatch`。建表时对外侧过滤条件求值，不满足的行不进哈希表（但仍在行容器中，最后作为未匹配行输出）。
- **探测**：探测侧取数 goroutine 从 `probeChkResourceCh` 取空 chunk，读子节点，第一次读完后等建表结束（`wait4BuildSide`）；建表侧为空且连接类型是 inner / semi 时不再探测。`Concurrency` 个 worker 各有自己的输入通道（容量 1）、结果 chunk 资源通道（容量 1），结果统一发往容量 `Concurrency+1` 的 `joinResultCh`；`Next` 交换列后把 chunk 还给对应 worker（`result.src`）。每个 worker 同时只有一个结果 chunk（背压）。
- **join2Chunk**：对探测 chunk 执行外侧过滤，算哈希，检查 KILL；逐行：未选中或键有 NULL → `OnMissMatch`；否则取匹配行（semi / anti semi 无条件时只取一行），用 `TryToMatchInners` 分批写入结果 chunk，结果满了就发送、换新 chunk、检查 KILL。
- **Close**：关闭 `closeCh`、置 `finished`；若已 `Prepared`：排空 `buildFinished`（等建表 goroutine 结束）、排空 `joinResultCh`（等 waiter 关闭它，也就是等所有 worker 结束）、关闭并排空 `probeChkResourceCh`、排空 `probeResultChs`、关闭并排空每个 `joinChkResourceCh`、关闭行容器、解绑落盘动作、等 waiter；最后把哈希统计写进运行时统计，`BaseExecutor.Close`，延迟注册统计。

### 1.3 调用方

- 生产调用方是 `executorBuilder.buildHashJoin`（builder.go）。它读 `PhysicalHashJoin`（D10.1 的物理算子，VSJ-03 移植，未合入），本任务把它留成 `blocked-by:D10.1` 的桩（§3）。所以本任务合入后执行器只在单测中构造，生产路径要等 VSJ-03 合入后由跟进任务接上 builder，VSJ-07 放开路由。
- `aggExecutorTreeInputEmpty` 在 Go 中只有 `NestedLoopApplyExec` 调用（VS-Subquery），照移植。
- `joinversion.IsOptimizedVersion` 由 `tidb_hash_join_version` 的 `SetSession` 调用（sysvar.go），原来内联在 `ss_tidb_hash_join_version` 中，改为调用它。

### 1.4 依赖

全部已移植：chunk（`List`、`MutRow`、`Iterator4Slice`、`copy_selected_join_rows_*`）、codec（`hash_chunk_selected`、`equal_chunk_row`）、表达式（`vectorized_filter*`、`eval_bool`）、`hack.MemAwareMap`、tracker 与 `TrackedAlloc`、`tidb-runtime` 的 `WaitGroup`、`ExecPool`。

## 2. 函数清单的划分

### 2.1 移植（140 个）

见 §1.1。不移植的行（`not_ported` 一列）：hash join v2 与它的落盘（`VS-HashJoinV2`）、NAAJ 与 Apply（`VS-Subquery`）、行容器的落盘（`VS-Spill`）、LeftOuterSemi / AntiLeftOuterSemi / null-aware joiner（`VS-Subquery`）。

### 2.2 清单外、随本任务一起移植的

- `hash/fnv` 的 `New64`（`tidb_base::gostd::fnv`，Go 标准库，`go-std:` 标注）。`codec::hash_chunk_selected` 对 `std::hash::Hasher` 泛型，FNV-1 的 `write` 按 Go 先乘后异或。

## 3. 边界桩

| Rust 位置 | Go 位置 | 类型 | 调用时 |
|---|---|---|---|
| `build_hash_join` | builder.go `buildHashJoin` | 临时 `blocked-by:D10.1`；VSJ-07 已接上（D10.3 spec §12.2 第 3 条），只剩 `UseHashJoinV2 && IsHashJoinV2Supported() && CanUseHashJoinV2()` 一支 `blocked-by:D12.6`（hash join v2 spec Part 0 照 Go 收窄；其余 join 在 `optimized` 下走 v1） | `PhysicalHashJoin` 未移植（VSJ-03）；路由器在 VSJ-07 之前不会把 join 交给新栈 |
| `extract_used_columns_in_join_other_condition` | builder.go | `blocked-by:D12.6`（hash join v2） | 只有 `buildHashJoinV2` 调用 |
| `new_joiner` 对 LeftOuterSemi、AntiLeftOuterSemi、`isNA` | joiner.go `NewJoiner` | `blocked-by:D12.6`（VS-Subquery），返回错误 | 建执行器时（Go 是 panic 之外的正常分支；Rust 改为 `Result`，L2） |
| `fetch_build_side_rows` 的 `syncer` / `spillHelper` 参数非空 | hash_join_base.go | `blocked-by:D12.6`（hash join v2 的落盘） | v1 总是传 `nil` |
| 落盘动作的注册点（`BuildHashTableForList` 中 `EnableTmpStorageOnOOM` 分支、`Close` 中的解绑） | hash_join_v1.go | 只有注释 `glue: blocked-by:D01.10` | 不报错：负责人决定（plan §9.1 决定 2）不注册落盘动作，超额时走 Go 的动作链到取消（8175），登记为 R51 |
| `DataInDiskByRows` | util/chunk/row_container.go | `blocked-by:D01.10`，空枚举 | 行容器从不落盘，落盘分支在类型上不可达（`match *d {}`） |

## 4. Go → Rust 的结构映射

### 4.1 文件与类型

模块 `crates/executor/src/join/`：

| Rust 文件 | Go 来源 | 内容 |
|---|---|---|
| `concurrent_map.rs` | concurrent_map.go | `ConcurrentMap` |
| `hash_table_v1.rs` | hash_table_v1.go | `HashContext`、`HashRowContainer`、`EntryStore`、`BaseHashTable` trait 与两个实现 |
| `joiner.rs` | joiner.go | `Joiner` trait、`BaseJoiner`、五个 joiner |
| `hash_join_v1_core.rs` | hash_join_v1.go | 同步、单线程的建表与探测状态机（规则 14，下文统称 Core）：`HashJoinCtxV1`、`BuildWorkerV1`、`ProbeWorkerV1` 的计算部分；`joinRuntimeStats`、`aggExecutorTreeInputEmpty` |
| `hash_join_base.rs` | hash_join_base.go | 外壳的公共部分：取数 task、`wait4BuildSide`、运行时统计 |
| `hash_join_v1.rs` | hash_join_v1.go | `HashJoinV1Exec`：task、通道、`Open` / `Next` / `Close` / `Drop` |
| `tests.rs` | — | Core 与外壳的单测 |

行容器在 `crates/chunk/src/row_container.rs`，`ConcurrentBitmap` 在 `crates/base/src/bitmap.rs`，`IsOptimizedVersion` 在 `crates/sessionctx/src/variable/joinversion.rs`（Go 中 `sessionctx/variable` 依赖它，放在 sessionctx crate 不违反分层），builder 的两个桩在 `crates/executor/src/builder.rs`。

### 4.2 Core 与外壳的切分（规则 14）

Go 的一个探测 worker 在同一个函数里既做计算又做通道收发（`sendingResultAndCheckSignal` 在 `joinMatchedProbeSideRow2Chunk` 的循环中间）。Rust 把计算部分做成可恢复的同步状态机：

- Core 不是单独的类型，而是 `ProbeWorkerV1` / `BuildWorkerV1` 上的同步方法（Go 的 worker 结构体去掉通道之后的部分；通道在外壳的 task 里）。`ProbeWorkerV1::join2_chunk(&mut self, ctx, type_ctx, killer, probe_chk, result_chk) -> Result<ProbeStep>`：从 worker 的游标处继续，返回 `Done`（这块探测 chunk 做完）或 `Full`（结果 chunk 满了，Go 在此调 `sendingResultAndCheckSignal`）。外壳收到 `Full` 后发送结果、取新 chunk、检查 KILL，再调同一个函数继续。Core 没有单独的让出点：外壳在两块探测 chunk 之间调 `ctx.checkpoint().await`（§4.7）。
- 游标：探测行号，以及当前行的阶段（尚未处理 / 正在输出匹配行：匹配行的 `RowPtr` 列表、已输出到第几行、`hasMatch`、`hasNull` / 这一行已做完）。为了恢复时能重新读出剩下的匹配行，取匹配行时总是同时取 `RowPtr`（`GetMatchedRowsAndPtrs` 的 `needPtr` 恒为真；Go 的 `GetMatchedRows` 丢弃它们，结果相同）。semi / anti semi 无条件时 `GetOneMatchedRow` 不给 `RowPtr`，但 joiner 在这种情况下总是直接走到迭代器末尾，恢复时没有剩下的行。Go 的 `Iterator4Slice` 在恢复时按剩下的行重建（L2），为此给 `Iterator4Slice` 加了两个胶水方法 `position`、`take_rows`。
- 同理：`join2_chunk_for_outer_hash_join`、`handle_unmatched_rows_from_hash_table`（游标是 chunk 号与行号）、建表 `build_hash_table_for_chunk`。
- 不用"输出缓冲区"把多块结果攒起来再发：Go 每个 worker 同时只有一个结果 chunk，背压与之相同。

### 4.3 会话与上下文（N2，`M-CTX`）

执行器不持有会话。Go 在执行时从 `SessCtx` 读的东西在建执行器时取一份（与 D12.3 §4.2 相同）：求值上下文、`EnableVectorizedExpression`、`InitChunkSize` / `MaxChunkSize`。语句的 tracker、类型上下文从 `ExecCtx.stmt` 读，KILL 从 `ExecCtx.killer` 读。

### 4.4 并发（`M-GO`、`M-CH`、`M-WG`）

goroutine → `ExecPool` 上的 task（没有池时在当前 runtime 上，与 D12.5 §7.2 相同）。启动 task 的是 `hash_join_v1.rs` 的胶水函数 `run_in`（照并行 projection 的写法：`WaitGroup` 计数加 drop guard，task 结束、panic 或被 abort 时都会 `done`），没有复用 sort 的 `Spawner`（它绑在 sort 的 worker 结构上）。task 的 `AbortHandle` 放在共享列表里，建表 task 再起的取数 task、waiter 再起的扫描 task 也登记进去，`Drop` 时全部 abort。task 数与 Go 相同：建表 task、建表侧取数 task、探测侧取数 task、`Concurrency` 个探测 worker、waiter（`UseOuterToBuild` 时由它再起 `Concurrency` 个扫描未匹配行的 task）。

| Go 通道 | 容量 | Rust |
|---|---|---|
| `joinResultCh` | Concurrency+1 | `mpsc`；waiter 在 Go `close` 的位置丢弃最后一个发送端 |
| `probeChkResourceCh` | Concurrency，预先放满 | `mpsc`，接收端在探测侧取数 task 中 |
| `probeResultChs[i]` | 1 | `mpsc`，发送端在取数 task、接收端在 worker i；`probeChkResource.dest` 是它的 `WeakSender`，取数 task 结束（Go 的 `close`）后 worker 的通道才能关闭 |
| `joinChkResourceCh`（每个 worker） | 1 | `mpsc`；`hashjoinWorkerResult.src` 是它的发送端 |
| `buildFinished chan error` | 1，由建表 task 的 panic 处理关闭 | `mpsc`，接收端在 `Arc<tokio::Mutex>` 中，取数 task 的 `wait4BuildSide` 与 `Close` 共用；建表 task 结束时丢弃发送端即关闭 |
| `buildSideResultCh` | 1 | `mpsc` |
| `fetchBuildSideRowsOk chan error` | 1 | `mpsc` |
| `doneCh`、`closeCh` | 只用 `close` 广播 | `watch`（sort 的 `FinishCh`） |
| `finished atomic.Bool`、`requiredRows int64` | — | `Arc<AtomicBool>`、`Arc<AtomicI64>` |

**建表结果的所有权**：Go 中所有 goroutine 共享 `*hashRowContainer`，探测 worker 在建表前就拿到浅拷贝。Rust 中建表 task 独占 `HashRowContainer`（插入需要 `&mut`），建表结束（包括出错、panic）时由 drop guard 把它连同 `outerMatchedStatus` 一起放进 `Arc<OnceLock<…>>`，然后才关闭 `buildFinished`。探测 worker 在 `wait4BuildSide` 之后才会收到探测 chunk，所以它们在第一次用到时再取浅拷贝（L2）。分片 map 因此不需要锁：建表时 `&mut`，探测时只读（`concurrentMap` 的 `RWMutex` 不移植，L2 [M-LOCK]）。

**子执行器的所有权**：照 D12.5，两个子执行器分别交给建表侧取数 task 与探测侧取数 task，task 结束时作为返回值交回（建表侧取数 task 的 `JoinHandle` 由建表 task 在结尾 await），`Close` 等到 task 结束后放回，再由 `BaseExecutor.Close` 关闭。探测 worker 同样随 task 交回，所以执行器可以再次 `Open`。

### 4.5 生命周期：`Close` 与 `Drop`

- `Close` 按 Go 的顺序：发 `closeCh`、置 `finished`；若 `Prepared`：排空 `buildFinished`、排空 `joinResultCh`（等 waiter 丢弃发送端），然后 **await 所有 task**（Go 没有这一步，Go 的 `Clear` 已经保证 goroutine 结束；Rust 还要取回子执行器），丢弃各资源通道，让每个探测 worker 放下对建表结果的引用（胶水 `release_build_side`：Go 靠 GC 共享行容器，Rust 要独占它才能关闭；不放下时行容器的 tracker 不会脱离，`Close` 后执行器 tracker 仍有余额，单测检查了这一点），关闭行容器（Go 用 `WithRecovery` 包住并记 warn 日志，Rust 记同样的日志），等 waiter。随后写统计、`BaseExecutor.Close`、注册统计。
- `Open` 失败、`Next` 之前 `Close`（`Prepared` 为假）：没有 task，只关闭 `closeCh`。
- **`Drop`**（Rust 独有，N3 §3.5）：没有 `Close` 就被丢弃时，发 `closeCh`、置 `finished`、abort 所有 task。abort 不等 task 结束（正在另一个线程上执行的 task 要到下一个等待点才停，被取消的 future 稍后才在运行时上丢弃），这时脱离 tracker 可能让语句 tracker 永久留下错误的余额（`Tracker::remove` 先断开再减去子 tracker 的字节，记账先加子 tracker 再读父 tracker），所以执行器 tracker（内存与磁盘）的最终清零与脱离由执行器和每个 task 共享的 `FinalDetach`（胶水，`final_detach.rs`）完成：执行器把它放在最后一个字段，task 在 future（或交回的值）丢弃之后才放下自己的份额，最后一个放下的执行它，此时已没有 task 能再记账（#776，与并行 projection 的 #757 相同）。`Close` 不脱离 tracker（与 Go 相同），执行器之后被丢弃时由它执行。
- 任何一个 task 不能完成（runtime 关闭）时，`Close` 在其他步骤做完后返回该错误（与 D12.5 相同）。

### 4.6 panic、错误与 `defer`（`M-PANIC`、`M-DEFER`）

每个 task 的主体用 `catch_unwind_future` 包住，panic 转成 `get_recover_error` 的错误，按 Go 各自的 recover 处理函数发送：探测 worker、扫描未匹配行的 task 发往 `joinResultCh`；探测侧取数 task 关闭所有 `probeResultChs` 再发错误；建表 task 发往 `buildFinished` 后关闭它；建表侧取数 task 发往 `fetchBuildSideRowsOk` 后关闭它。Go 的 `defer close(chkCh)` 是 drop guard。超过内存配额时 Go 在 `Consume` 中 panic，Rust 是 `consume` / `checkpoint` 返回的错误，走同一条路径。

### 4.7 内存记账（`M-MEM`、A1）

- 记账按 A1（与 D12.3 §4.6 相同）：会增长的容器用 `TrackedAlloc` 分配，按实际字节数记账；Go 正向 `Consume` 的位置改为 `alloc.flush()` + `mem_tracker.checkpoint()?`。
  - 哈希表：分片 map（`MemAwareMap<u64, u64, TrackedAlloc>`）与 `entryStore` 的切片在 `hashRowContainer.memTracker` 的 `TrackedAlloc` 中分配，`PutChunkSelected` 结尾 Go 的 `Consume(GetAndCleanMemoryDelta())` 改为 checkpoint。`GetAndCleanMemoryDelta` 仍照移植（Go 估算的增量，不再记账）。
  - 行容器：chunk 的大小照 Go 由 `List.Add` 记账（实际大小）。
  - `outerMatchedStatus` 的位图照 Go `Consume(BytesConsumed())`；`GetMatchedRowsAndPtrs` 中对 `innerPtrs`、`chkBuf` 的估算照 Go 记（它们是短期缓冲，不走 `TrackedAlloc`）。
- tracker 树与 Go 相同：语句 tracker ← 执行器 tracker（`e.ID()`）← 行容器 tracker（`LabelForBuildSideResult`）← 行容器中 `List` 的 tracker。
- **超额**：动作链与 Go 相同，只是没有落盘动作（plan §9.1 决定 2，R51）：语句超过 `tidb_mem_quota_query` 时 `PanicOnExceed` 返回 `[executor:8175]`，错误经建表 task → `buildFinished` → 探测侧取数 task → `joinResultCh` → `Next` 返回，与 Go 关闭落盘时（`tidb_enable_tmp_storage_on_oom=OFF`）相同。
- KILL：Go 调 `SQLKiller.HandleSignal()` 的三处照移植（`join2Chunk`、`join2ChunkForOuterHashJoin` 开头与 `sendingResultAndCheckSignal`）。让出与执行配额的动作（N3 §3.1 第 5 条）在外壳：探测 worker 每处理完一块探测 chunk 调一次 `ctx.checkpoint().await`；一块探测 chunk 最多 `MaxChunkSize` 行，结果满时 worker 本来就会在发送处让出，所以 Core 不再按 `CheckpointStride` 返回检查点。

### 4.8 其他映射

- `entry` 的指针改为 `u64` 下标（高 32 位是切片号，低 32 位是切片内位置，`u64::MAX` 是 nil）；`BaseHashTable.Get` 返回下标，`entry(ref)` 取 entry（L2）。
- `HashContext.HashVals []hash.Hash64` → `Vec<Fnv64>`。
- `Joiner` 是 trait（`M-IFACE`）；`Clone` 返回 `Box<dyn Joiner>`；条件表达式是不可变的 `Arc<Expr>`，`Clone` 共享它们（Go 深拷贝，L2 [M-EXPR]）；每个 joiner 自带求值状态（`EvalState`、`RpnState`，N4 §3.4）。
- `chunk.Iterator` 是 chunk crate 的 `Iterator` trait；joiner 的 `TryToMatch*` 收 `&mut Iterator4Slice`。
- `aggExecutorTreeInputEmpty` 的两个类型断言改为 `Executor` 的两个 `M-IFACE` 方法：`agg_is_child_return_empty() -> Option<bool>`（HashAgg、StreamAgg 返回 `Some`）、`is_union_exec() -> bool`（UnionExec 未移植，恒为假）。

## 5. 测试计划

### 5.1 Rust 单测（`crates/executor/src/join/tests.rs`）

- Core：五种连接类型的结果（与手算的期望比较）、建表侧为空、探测侧为空、NULL 键、null-safe 等值键、重复键（含匹配顺序是插入的逆序）、`UseOuterToBuild`（左 / 右外连接、带外侧过滤）、其他连接条件、semi / anti semi 有无条件、结果 chunk 满时的恢复。
- 外壳：多 worker 的结果与 Core 相同（无序比较，含 `UseOuterToBuild`）；小用例逐行与 Core 相同；建表侧子节点出错、探测侧子节点出错（`Close` 后子节点都已关闭、没有未结束的 task）；`Next` 中途 `Close` 后再 `Open` 重跑（worker 与子节点都已交回，tracker 归零）；`Next` 之前 `Close`；不 `Close` 直接 drop（task 被 abort，子节点随之被丢弃）；内存超额返回 8175（R51 的 `test` 字段，`Close` 后语句 tracker 归零）。子节点 panic 与 KILL 没有单独的单测（panic 走 `catch_unwind_future` 与 D12.5 相同的路径）。
- 行容器、`ConcurrentBitmap`、FNV 各自的单测。

### 5.2 govec

不加。joiner 没有现成的 govec 领域；它的输入是执行器级的（两侧 chunk、连接条件），向量生成器要模拟会话与表达式，代价与收益不相称。正确性由 §5.1 的单测与 VS-Join 第一期验收（plan §6.2，TPC-H 与 `tools/ab` 对 Go 的比较）覆盖。

### 5.3 端到端

VSJ-07 放开路由后由 plan §6.2 的验收覆盖。

## 6. 与 Go 的已知差异

1. **落盘**：不注册落盘动作（R51）。Go 默认 `tidb_enable_tmp_storage_on_oom=ON`，建表侧超额时先落盘；tidb-rs 直接走到取消，返回 8175。`VS-Spill` 完成后撤销。
2. **内存记账的数值**：按 A1 记实际分配，与 Go 的估算不同（D12.3 §6 同类差异）。
3. **结果顺序**：多 worker 时输出的 chunk 次序取决于调度，与 Go 一样不确定；单 worker 时与 Go 相同。
4. **探测 worker 的浅拷贝在建表之后才取**（§4.4），对结果没有影响。
5. **`Close` 额外 await 所有 task**（§4.5），并取回子执行器。
6. **`GetOneMatchedRow` 的 `chkBuf`**（hash_table_v1.go:174-181）：Go 在同一个键的第 128 次哈希冲突时调 `c.chkBuf.Reset()`，而行容器在内存中时 `chkBuf` 一直是 `nil`，`(*Chunk).Reset` 先写 `c.sel` 会空指针 panic。这要求 128 个连接键不同、64 位 FNV 哈希相同的建表行，实际不可达，也没有复现；Rust 的 `chkBuf` 恒为空、没有这一步，不会 panic。只是内部差异，已登记 `upstream-pitfall` + `go-bug-fixed` issue #737。
7. **测试钩子**：`IsChildCloseCalledForTest`、failpoint（`issue30289`、`ConsumeRandomPanic`、`killedInJoin2Chunk` 等）与 `triggerIntest` 不移植。

## 7. 已决定的点

### 7.1 负责人已定

- plan §9.1 决定 2（A）：不注册落盘动作，超额返回 8175，登记为 `docs/testing/rulings.toml` R51。

### 7.2 维护者已定（plan §9.2，按本 spec 的建议）

1. Core / 外壳的切分按 §4.2（可恢复的状态机，不缓冲多块结果）。
2. 建表结果的所有权按 §4.4（建表 task 独占，结束时发布，探测 worker 事后取浅拷贝）。
3. `buildHashJoin` 留 `blocked-by:D10.1` 的桩，不移植物理计划；接上 builder 的跟进任务在 VSJ-03 合入后做。
4. govec 不加（§5.2）。

### 7.1 交给 VS-Subquery 的注意点（#738 审查）

1. 克隆出的 joiner 各自持有关联列值的副本。Apply 下，Apply 写入的关联值不会到达每个 probe worker；VS-Subquery 移植 Apply 时要让各 worker 读到同一份值（照 Go 的共享方式）。
2. `shallow_copy` 不带 null 桶；null-aware anti join（NAAJ）需要它，VS-Subquery 移植 NAAJ 时要补上。
3. VSJ-07 的端到端验收要覆盖建在外侧的外连接（`UseOuterToBuild`）和重复很多的连接键（本块没有 govec，靠单元测试与该验收）。

## 本文所用 ID

- A1：内存记账与配额的设计（`TrackedAlloc`、tracker 树、动作链），并入 N3 spec
- A2：执行模型（保留 Go 的算子 worker 结构，worker 映射到共享线程池），并入 N3 spec
- D00.3：`util/*` 叶子工具文件（按需整文件移植）
- D01.10：落盘容器与磁盘 chunk（本任务移植行容器的内存部分）
- D10.1：物理算子定义与 task
- D12.3：聚合执行器框架
- D12.5：排序类执行器
- D12.6：本块，hash join 与 joiner（含 Apply）
- N0：crate 分层
- N2：会话与语句上下文的设计
- N3：并发、取消与错误边界（含 A1、A2）
- N4：表达式的求值状态（`EvalState`）
- N6：哈希聚合、哈希 join、排序的数据结构（例外）
- R51：`docs/testing/rulings.toml` 中本任务登记的偏差（hash join 不落盘，超额返回 8175）
- VS-Join：多表连接纵向切片；VSJ-03：物理 join 计划；VSJ-04：本任务；VSJ-07：join 的 EXPLAIN 与路由放开
- VS-Spill、VS-Subquery、VS-HashJoinV2：承接本切片不做的函数的后续命名切片
- M-CH、M-CTX、M-DEFER、M-EXPR、M-GO、M-IFACE、M-KILL、M-LOCK、M-MEM、M-PANIC、M-WG：`docs/porting/mappings.md` 中的映射规则
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
- PoC：原型实现（新栈路由回退的目标）
