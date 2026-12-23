# D12.6 hash join v2（`tidb_hash_join_version = optimized`）与落盘：spec

状态：Tier-2 规格修订稿（2026-12-23，基于 2026-12-18 草案更新：Part 0 `#1223`、D12.12 sysvar-SET `#1237`/`#1321`、D01.10 落盘基础设施 `#1217`/`#1227`/`#1284`/`#1287` 已全部合入 `main`；收敛为 5 个可独立合入 PR 的切片计划，补充零 `Arc` 争用并发设计与实测基线；已完成 `pro` 模型自审并纳入 Lucky 第 1 轮评审的全部修改与 §9.1 拍板）。只有 spec，本 PR 不含代码。

块：D12.6（hash join 与 joiner，ROADMAP P4），承接 [D12.6 v1 spec](./spec.md) §2.1 中留给 `VS-HashJoinV2` 的全部剩余函数（tracker `func_blocks.tsv` 剩余 **245** 个 D12.6 符号，含 **19** 个仅测试用 `X` 符号、**226** 个非测试符号，另含 D12.1 叶子函数 `collectColumnIndexFromExpr`；消除 `stubs.tsv` 全部 **5** 条 D12.6 桩并关闭 D12.6 块）。crate：`tidb-executor`（N0 rank 14）。

引用：TiDB `v8.5.8`（`8b857efa2`），路径默认相对于 `pkg/executor/join/`；tidb-rs `main` `bbcf95fd`。从代码推出、尚未实测的结论标"推断"。

相关：[D12.6 v1 spec](./spec.md)（共享外壳、通道映射、`FinalDetach`）；[D01.10 spec](../D01.10-spill/spec.md)（已关闭，提供 `SpillFile`、`DataInDiskByChunks`、`BlockingPool` 与非阻塞落盘模式）；[N6 spec](../exceptions/N6-hashagg/spec.md)（内核开关与对照模式）；[N3](../exceptions/N3-A1-concurrency-memory/spec.md)（并发、取消、内存，含 A1）；[mappings.md](../../docs/porting/mappings.md)；[cached-table-benchmark.md](../../docs/perf/cached-table-benchmark.md) 与 PR `#1387`（多核 `Arc` 引用计数争用教训）；CLAUDE.md 规则 13–20。

---

## 0. 结论

1. **与 v1 的关系及默认开关**：Go v8.5.8 中 `tidb_hash_join_version` 默认值为 **`legacy`**（`pkg/sessionctx/variable/tidb_vars.go:1675`，即 `UseHashJoinV2 = false`），默认走 v1；仅当用户显式设置 `tidb_hash_join_version = optimized`（会话级 `SET`、全局级 `SET GLOBAL` 或 `SET_VAR` hint）且满足全部三个条件（`UseHashJoinV2 && IsHashJoinV2Supported() && CanUseHashJoinV2()`）时才进入 v2。semi / anti semi / left outer semi / anti left outer semi / cross / null-aware / `<=>` 均继续走 v1。**Part 0（`#1223`）与 D12.12 sysvar-SET（`#1237`/`#1321`）均已合入 `main`**，当前会话级 `SET` 与 `SET_VAR` hint 均已直达新栈（§1）。
2. **Core 与外壳切分（规则 14）**：同步计算全部放进 Core（行表布局、安全 `RowRef`、分区行表构建、分区哈希表构建、inner/outer 探测与未匹配行扫描、落盘分区选择与恢复栈），异步并发与文件 I/O 调度留在外壳 `HashJoinV2Exec`。Go 依赖"堆对象不移动"把 `unsafe.Pointer` 塞进 `uintptr` 的带标记指针，改写为**零 `unsafe`** 的 `RowRef(u64) = [tag 24][seg 30][row 10]`（已核实 Go `tagged_ptr.go:22` `maxTaggedBits = 24`）；`used` 标志独立为每段 `Box<[AtomicU64]>`，行字节建表后完全只读（§4.3）。
3. **落盘建在已合入的 D01.10 基础设施上**：D01.10 已关闭，本块直接复用 `DataInDiskByChunks`、`SpillFile`、`ExecCtx::session_mem_tracker`、`BlockingPool::spawn_blocking(BlockingKind::Spill, ..)` 以及 `crates/executor/src/aggregate/agg_spill.rs` 已验证的非阻塞 `Notify` 背压模式（替代 Go 的 `sync.Cond.Wait()`），并沿用 `hash_join_v1.rs` 的硬限额注册/解绑与 `FinalDetach` 清理模式，不另造落盘层（§4.8）。
4. **并发模型与零 `Arc` 争用**：吸取 147 列宽表多核性能回归（`#1387`、`docs/perf/cached-table-benchmark.md` 中共享 `Arc` 原子引用计数导致跨核 `__aarch64_ldadd8` 缓存行乒乓）的教训，v2 在并行建表/探测热路径上禁止按行/按块克隆任何跨线程 `Arc`：元数据按值扁平持有、单层只读 `Arc` 在 worker 启动时克隆一次、热路径通过 `EvalContext::type_ctx_ref()` 借用 `&TypeContext`、空 `other_condition` 跳过 `eval_bool`、每 worker 使用独立 `TrackedAlloc::new_account()` 与私有 scratch/`RpnState`、外侧建表 `used` 位图采用读前检查（read-before-write）消除 RFO 争用（§4.5.2）。
5. **切片拆分（5 个可独立合入的 PR，关闭 D12.6）**：在已合入的 Part 0 基础上拆分为 **S1–S5 共 5 个 PR**，每个 PR 非测试代码约 850–1,400 行（符合规则 19；如总改动接近/超出 2k 行或跨模块则提交前以 `pro` 执行 `audit-block`），逐个可合入、可测试；S3 接通 `builder.rs` 并跑完 E2E 与四方性能基准，S4–S5 补齐建表侧/探测侧落盘与多轮恢复并关闭 `D12.6`（5/5 桩清零，393/393 函数收口）（§6）。

---

## 1. 与现有 Hash Join v1 的关系及触发条件

### 1.1 触发条件与默认开关（逐行对齐 Go v8.5.8）

`executorBuilder.buildHashJoin`（`pkg/executor/builder.go:1852-1855`；Part 0 `#1223` 已在 `crates/executor/src/builder.rs:5921` 移植）：

```go
if b.sctx.GetSessionVars().UseHashJoinV2 && join.IsHashJoinV2Supported() && v.CanUseHashJoinV2() {
    return b.buildHashJoinV2(v)
}
```

| 条件 | Go 来源 | 默认值与实际取值 | tidb-rs 当前状态（`main@bbcf95fd`） |
|---|---|---|---|
| `UseHashJoinV2` | `tidb_hash_join_version` 的 `SetSession`（`sysvar.go:2603-2613`：`strings.ToLower(val) == "optimized"`，作用域 `GLOBAL \| SESSION`，支持 `SET_VAR` hint） | **默认 `legacy`（`false`）**（`tidb_vars.go:1675`） | 已完整支持：会话级 `SET`、实例/全局级查询与 `SET_VAR` hint 均已在新栈生效（D12.12 `#1237`/`#1321` 已合入），默认保持 `legacy` |
| `IsHashJoinV2Supported()` | `hash_join_v2.go:62`：`!heapObjectsCanMove() && sizeOfUintptr >= sizeOfUnsafePointer` | 64 位 Go 1.2x 恒为 `true` | 已在 `crates/executor/src/join/hash_join_v2_core.rs:16` 移植（恒为 `true`） |
| `CanUseHashJoinV2()` | `pkg/planner/core/physical_plans.go:1579`：`InnerJoin` / `LeftOuterJoin` / `RightOuterJoin`；`LeftNAJoinKeys` 为空；至少 1 个等值键；无 `<=>`（`IsNullEQ` 全为 `false`） | semi / anti semi / left outer semi / anti left outer semi / cross / null-aware / `<=>` 均返回 `false`，走 v1 | 已在 Part 0 (`#1223`) 移植并在 `build_hash_join` 接线 |

### 1.2 v1 与 v2 共存边界

- **规划器零差异**：规划器除 `CanUseHashJoinV2()` 外不读取 `tidb_hash_join_version`，因此 **`EXPLAIN` 计划在 `legacy` 与 `optimized` 下完全相同**；可见差异仅在执行器实现与 `EXPLAIN ANALYZE`（v2 输出 `hashJoinRuntimeStatsV2.String()` 含 `probe_collision`，落盘时由 `DiskTracker` 驱动 `EXPLAIN ANALYZE` 的 `disk` 列）。
- **v1 代码零改动**：`hash_join_v1.rs`、`hash_join_v1_core.rs`、`hash_table_v1.rs`、`joiner.rs` 保持不变，继续承担默认路径（`legacy`）及全部 v2 不支持的 join 类型。v2 **不使用** `joiner.go`——行拼接、`other_condition` 求值与未匹配行补 NULL 全部内聚在 `base_join_probe.rs` / `inner_join_probe.rs` / `outer_join_probe.rs`。
- **共享基础层零复制**：v2 直接复用已移植的 `crates/executor/src/join/hash_join_base.rs`（`HashJoinCtxBase`、`ProbeSideTupleFetcherBase`、`fetch_probe_side_chunks`、`wait4_build_side`、`probe_worker_base`、`HashJoinRuntimeStats`、`HashStatistic`、`build_worker_base::fetch_build_side_rows`），仅补齐 `hash_join_base.rs` 中原本为 v2 预留的 `HashJoinSpillHelper` 与 `check_and_spill_row_table_if_needed` 两个落盘钩子（S4）。
- **既有接口调整点（S3 / S4）**：
  - `crates/executor/src/builder.rs:5915`：`build_hash_join` 当前返回 `Option<HashJoinV1Exec>`（调用方在 `:404` 装箱），S3 需将其返回类型拓宽为 `Option<Box<dyn Executor>>` 以同时返回 v1 与 v2；
  - `crates/executor/src/builder.rs:6175`：现有桩 `extract_used_columns_in_join_other_condition` 的签名为 `(expr: &[ExprRef], col_pos: &HashMap<i64, usize>) -> Result<Vec<usize>, Error>`，S3 需恢复为与 Go `pkg/executor/builder.go:1672` 一致的 `(expr: &[ExprRef], left_column_size: usize) -> (Vec<usize>, Vec<usize>)`；
  - `crates/executor/src/join/hash_join_base.rs:392,404`：现有 `HashJoinSpillHelper` 为空枚举且 `fetch_build_side_rows` 未传 `BlockingPool` / worker 行表槽位句柄；S4 需将其替换为真正的落盘助手并传入异步写盘上下文（`v1` 继续传 `None`）。
- **当前剩余桩（`stubs.tsv` 全部 5 条，均为 D12.6）**：
  1. `crates/executor/src/builder.rs::build_hash_join`（v2 分支：S3 缩窄为临时落盘门控 `!EnableTmpStorageOnOOM || P <= 1`，S5 彻底消除）
  2. `crates/executor/src/builder.rs::build_hash_join_v2`（S3 消除）
  3. `crates/executor/src/builder.rs::extract_used_columns_in_join_other_condition`（S3 消除）
  4. `crates/executor/src/join/hash_join_base.rs::HashJoinSpillHelper`（S4 消除）
  5. `crates/executor/src/join/hash_join_base.rs::fetch_build_side_rows`（非空 `spill_helper` 分支，S4 消除）

---

## 2. Go 函数清单与收口账目

### 2.1 D12.6 剩余符号精确盘点（核对 `tidb-rs-tracker/data/func_blocks.tsv`）

`func_blocks.tsv` 中 `D12.6` 总计 **393** 个符号：已入 `part_funcs.tsv` **148** 个（v1、`joiner`、`concurrent_map`、`join_version`、`hash_join_base` 15/16、`builder` 2/3），剩余 **245** 个（其中 **19** 个为仅测试用 `X` 符号，非测试符号 **226** 个；扣除已在 Part 0 归并的 `heapObjectsCanMove` 以及 Rust 不需要的 `init`/`initializeBitMasks` 共 3 个，加 D12.1 叶子函数 `collectColumnIndexFromExpr` 1 个，实际新移植 **224** 个）。

| Go 文件 | Go 行数 | 剩余符号 | 仅测试用 (`X`) | 非测试符号 | 核心内容 | 切片 |
|---|--:|--:|--:|--:|---|---|
| `tagged_ptr.go` | 78 | 5 | 0 | 5 | `taggedPtr`、`tagPtrHelper`（`maxTaggedBits = 24`） | S1 |
| `join_table_meta.go` | 352 | 10 | 0 | 10 | `joinTableMeta`、`newTableMeta`、`getKeyProp`、键/空值布局 | S1 |
| `join_row_table.go` | 261 | 23 | 0 | 23* | `rowTableSegment`、`rowTable`、`set/getNextRowAddress`（含 `heapObjectsCanMove` 已归并、`init`/`initializeBitMasks` L2 不需要） | S1 |
| `row_table_builder.go` | 356 | 14 | 0 | 14 | 建表 chunk → 分区行表段、FNV-1 哈希、填行（恢复相关 2 个在 S5） | S1 / S5 |
| `hash_table_v2.go` | 254 | 19 | 1 | 18 | `subTable`、桶数组与链、`hashTableV2`、`rowIter` | S1 |
| `base_join_probe.go` | 819 | 31 | 9 | 22 | `ProbeV2` 接口、`baseJoinProbe`（过滤、序列化键、查桶、批转列、其他条件；落盘相关 3 个在 S5） | S2 / S5 |
| `inner_join_probe.go` | 102 | 5 | 0 | 5 | `innerJoinProbe.Probe` | S2 |
| `outer_join_probe.go` | 398 | 14 | 0 | 14 | `outerJoinProbe`（内侧建表补 NULL + 外侧建表 `used` 扫描） | S2 |
| `hash_join_v2.go` | 1610 | 80 | 3 | 77 | `hashTableContext` 与分区函数（S1 约 18）、`HashJoinCtxV2` 与 `HashJoinV2Exec` 非恢复部分及 `hashJoinRuntimeStatsV2`（S2/S3 约 48）、恢复轮次（S5 约 11） | S1 / S2 / S3 / S5 |
| `pkg/executor/builder.go` | — | 1 | 0 | 1 | `executorBuilder.buildHashJoinV2`（加已入 `part_funcs` 但仍为桩的 `extractUsedColumnsInJoinOtherCondition` 及 D12.1 叶子 `collectColumnIndexFromExpr`） | S3 |
| `hash_join_base.go` | — | 1 | 0 | 1 | `checkAndSpillRowTableIfNeeded`（加 `fetchBuildSideRows` 非空 `spillHelper` 分支） | S4 |
| `hash_join_spill.go` | 89 | 6 | 0 | 6 | `hashJoinSpillAction`、`hasEnoughDataToSpill` | S4 |
| `hash_join_spill_helper.go` | 606 | 36 | 6 | 30 | 落盘状态机、分区选择、建表侧写盘（S4）；探测侧写盘、`restoreStack`、多轮恢复（S5） | S4 / S5 |
| **合计（D12.6 剩余）** | **4925+** | **245** | **19** | **226** | 关闭 D12.6：`393/393`（`374` 移植/L2 归并 + `19` 测试专用 `X`，0 桩） | S1–S5 |

### 2.2 不移植的符号（`X` 分类，与 v1 spec 一致）

- **19 个仅测试辅助符号**：`hash_table_v2.go`（1：`newJoinHashTableForTest`）、`base_join_probe.go`（9：`mockJoinProbe` 及方法 / `newMockJoinProbe`）、`hash_join_v2.go`（3：`triggerIntest` / `issue59377Intest` 等）、`hash_join_spill_helper.go`（6：`areAllPartitionsSpilledForTest`、`isProbeSkippedInRestoreForTest`、`isRespillTriggeredForTest`、`isSpillTriggedInBuildingStageForTest`、`isSpillTriggeredBeforeBuildingHashTableForTest`、`isSpillTriggeredForTest`）。
- 全部 failpoint（`killedDuringBuild`、`createTasksPanic`、`finalizeCurrentSegPanic`、`ConsumeRandomPanic` 等）。
- `heapObjectsCanMove`（Go runtime `go:linkname`，已在 `hash_join_v2_core.rs` 归并为常量 `true`）与 `init` / `initializeBitMasks`（Go 为在 null map 做 32 位原子写而按端序算掩码，Rust `used` 位图独立故不需要，标注 L2）。

---

## 3. 文件与模块布局（Go → Rust）

位于 `crates/executor/src/join/`，严格按文件对文件（CONSTITUTION 第二条 1）和规则 14（Core / Shell 分离）：

| Rust 文件 | Go 来源 | 职责 | 规则 14 归属 | 切片 |
|---|---|---|---|---|
| `tagged_ptr.rs` | `tagged_ptr.go` | `RowRef(u64)`、`TagPtrHelper` | Core | S1 |
| `join_table_meta.rs` | `join_table_meta.go` | `JoinTableMeta`、`KeyMode`、`KeyProp`、扁平列/类型元数据 | Core（纯函数） | S1 |
| `join_row_table.rs` | `join_row_table.go` | `RowTableSegment`（含 `AtomicU64` `used` 位图）、`RowTable` | Core | S1 |
| `row_table_builder.rs` | `row_table_builder.go` | `RowTableBuilder`（分区、哈希、行编码、恢复行编码） | Core | S1 / S5 |
| `hash_table_v2.rs` | `hash_table_v2.go` | `SubTable`、`HashTableV2`、`RowIter` | Core | S1 |
| `base_join_probe.rs` | `base_join_probe.go` | `BaseJoinProbe`、`JoinProbe`（`enum` 静态分发，`M-IFACE`） | Core | S2 / S5 |
| `inner_join_probe.rs` | `inner_join_probe.go` | `InnerJoinProbe` | Core | S2 |
| `outer_join_probe.rs` | `outer_join_probe.go` | `OuterJoinProbe`（内侧建表 / 外侧建表） | Core | S2 |
| `hash_join_v2_core.rs` | `hash_join_v2.go` 计算部分 | `HashTableContext`、`HashJoinCtxV2`、分区数、`check_balance`/`create_tasks`、同步 build/probe 逻辑、`HashJoinRuntimeStatsV2` | Core | S1 / S2 / S3 |
| `hash_join_v2.rs` | `hash_join_v2.go` 并发外壳 | `HashJoinV2Exec`（`Open`/`Next`/`Close`/`Drop`、tasks、channels、恢复轮次驱动） | Shell | S3 / S4 / S5 |
| `hash_join_spill.rs` | `hash_join_spill.go` | `HashJoinSpillAction`（非阻塞 `Notify` 背压）、`has_enough_data_to_spill` | Shell / Core | S4 |
| `hash_join_spill_helper.rs` | `hash_join_spill_helper.go` | `HashJoinSpillHelper`、分区选择、`RestoreStack`、`rehash`、落盘 chunk 编解码 | Core 状态机 + `BlockingPool` I/O | S4 / S5 |
| `hash_join_v2_tests.rs` 等 | `*_test.go` | 移植的 Go 单测、proptest、外壳测试、落盘测试 | 测试 | S1–S5 |

`build_hash_join_v2`、`extract_used_columns_in_join_other_condition`、`collect_column_index_from_expr` 位于 `crates/executor/src/builder.rs`（S3）。

**S1–S2 与 S4 的解耦接缝（避免循环依赖与临时桩）**：Go 中 `HashTableContext`（S1）与 `BaseJoinProbe`（S2）只查询 `isPartitionSpilled(part_idx)` 和 `isSpillTriggered()`。S1–S2 中这些方法接收轻量只读切片 `spilled_partitions: &[bool]`（非落盘路径传空切片或全 `false`），不引用 `HashJoinSpillHelper` 类型，从而 S1/S2/S3 编译独立且不引入任何新桩。Go 仅在建表 worker 同步点修改分区落盘状态，因此 **S4 在每次落盘同步点结束后必须刷新一份最新的 `spilled_partitions` 快照**传给后续步骤。

---

## 4. 详细设计

### 4.1 执行流程（与 Go v8.5.8 逐段核对）

1. **`Open`（`hash_join_v2.go:713`）**：构建 `JoinTableMeta`（外侧建表 outer join 开启 `need_used_flag`）；挂接执行器 `MemTracker`（子 tracker 标签 `LabelForHashTableInHashJoinV2`）与 `DiskTracker`；当 `tidb_enable_tmp_storage_on_oom = ON` 且 `partition_number > 1` 时向会话 `MemTracker` 注册硬限额动作 `HashJoinSpillAction`（`fallback_old_and_set_new_action`，与 Go `hash_join_v2.go:750` 和 v1 一致）。分区数 `P = next_pow2(concurrency).min(16)`（默认并发度 5 → 8 分区）。
2. **建表阶段一（分区填段，`fetchAndBuildHashTableImpl`）**：1 个取数 task 读建表侧子节点，经容量 1 的多消费者通道送给 `concurrency` 个建表 worker；每个 worker 执行：建表侧过滤 → `SerializeKeys` → FNV-1 64 位哈希 → 高 `log2(P)` 位取分区号 → 写入**本 worker 私有**的对应分区 `RowTableSegment`。被过滤或键含 NULL 的行：需保留（外侧建表）时按 `fake_part_index` 轮询写入各分区但不进哈希表，否则丢弃。段满 1024 行或 64 MiB 封段并 `flush()` 记账。
3. **建表阶段二（合并与建哈希表）**：合并各 worker 段（按 worker 序号，仅移 `Vec` 头不拷贝字节）；预记桶数组估算内存以触发可能落盘（`try_to_spill`，注意 §4.7 防重复扣减约束）；随后 `can_spill_flag` 置 `false`；照 Go `mergeRowTablesToHashTable` 对**全部分区 `0..P`**（含空分区与已落盘分区）创建 `SubTable` 与桶数组——已落盘分区的段已清空，因此按 `max(next_pow2(0), 32)` 分配最小的 **32 槽**桶数组（探测行仍会查它）；由 `check_balance` / `create_tasks` 切分建桶任务，单任务覆盖整分区走非原子写，多任务共享分区走 CAS，新行头插进桶链。
4. **探测阶段**：复用 `hash_join_base.rs` 的 1 个探测取数 task + `concurrency` 个探测 worker。每个探测 chunk：`set_chunk_for_probe`（过滤、序列化键、FNV-1 哈希、批量查桶头；已落盘分区的行写入探测侧落盘 chunk），随后循环调用 `probe`：沿链比键，每累积 32 条匹配建表行批量行转列（`batch_construct_build_rows`），结果 chunk 满即发出并回收空闲 chunk。（注意保留 `outer_join_probe.go:292` `probeForInnerSideBuild` 在 `if matchedRowsHeaders != 0` 之外递减 `remainCap` 的精确行为，保证并发度 1 批次边界一致。）
5. **扫描未匹配行（外侧建表 outer join）**：全部探测 worker 结束后，`concurrency` 个扫描 task 按总行数均分行表，输出 `used == 0` 的建表行（探测侧补 NULL）。
6. **恢复轮次（`startBuildAndProbe` 循环）**：一轮探测结束后若 `restore_stack` 非空，弹出一个已落盘分区，以其落盘的建表/探测 `DataInDiskByChunks` 为输入重新 FNV-1 `rehash` 到新分区（可再次落盘），上限按 Go `hash_join_v2.go:659-667`：`P <= 1` 时为 `1`，否则 `int(math.Log(1024) / math.Log(float64(P)))`（`P=8` 为 3），超出返回 `"Exceed max spill round"`。
7. **`Next` / `Close` / `Drop`**：首次 `Next` 启动 `start_build_and_probe`；后续从容量 `concurrency + 1` 的 `join_result_ch` 接收并交换列缓冲。`Close` 与 `Drop` 严格遵循 v1 spec §4.5、N3 §3.5、`agg_spill.rs:176-212` 与 `hash_join_v1.rs:117-125`：取消/等待全部后台 task、`retire_spill_action`（`set_finished()` + `unbind_action_from_hard_limit()`）、`mark_closed()` + `FinalDetach` 经 `BlockingPool` 排空并删除全部落盘文件、释放行表与桶数组、调用 `Tracker::zero_and_detach_keeping_max`，确保内存与磁盘 tracker 精确归零。

### 4.2 规则 14：同步 Core 与异步外壳边界

Go v2 的探测接口天然可中断恢复（游标保存在 `BaseJoinProbe` 内），每次 `probe()` 最多产出 `MaxChunkSize` 行，无需额外状态机包装：

| Core 组件 | 纯同步接口（不 `await`、不碰通道、不直接做文件 I/O） | 外壳调用点 |
|---|---|---|
| `RowTableBuilder` + `WorkerRowTables` | `process_one_chunk(chk, type_ctx, spilled, killer) -> Result<()>`、`append_remaining_row_locations()`、`process_one_restored_chunk(...)` | 建表 worker task：每块调用一次后 `ctx.checkpoint().await` |
| `HashTableContext` | `merge_row_tables_to_hash_table(spilled) -> Result<usize>`、`create_tasks()`、`SubTable::build(segs, buckets, tag)` | 建表协调 task + 建哈希表 worker task |
| `JoinProbe`（`Inner` / `Outer`） | `set_chunk_for_probe(chk, spilled)`、`probe(result_chk, killer)`、`is_current_chunk_probe_done()`、`init_for_scan_row_table()`、`scan_row_table(result_chk, killer)`、`is_scan_row_table_done()`、`set_restored_chunk_for_probe`、`take_spill_probe_chunks` | 探测/扫描 worker task：产出满 chunk 即发通道，产出落盘 chunk 交给 `BlockingPool` |
| `HashJoinSpillHelper` 决策核 | `choose_partitions_to_spill`、`prepare_for_restoring`、`pop_restore_partition`、`rehash_value` | 取数/协调 task 同步决策后，经 `BlockingPool::spawn_blocking(BlockingKind::Spill, ..)` 异步落盘/读盘 |

KILL 检查：Core 在与 Go 相同频次处调用 `killer.handle_signal()`（建表每 10 行、恢复每 100 行、每次 `probe` / `scan_row_table` 后）；外壳在 chunk 边界调用 `ctx.checkpoint().await`。

### 4.3 安全 Rust 行表布局与 `RowRef`（零 `unsafe`）

`crates/executor` 保持 `#![deny(unsafe_code)]`：

```text
RowRef(u64) = [ tag : 24 位 ][ seg : 30 位 ][ row : 10 位 ]
  tag : 链上所有行 64 位哈希高 24 位的按位或（与 Go tagged_ptr.go:22 maxTaggedBits=24 一致）
  seg : 分区内段号 + 1（0 表示 nil，RowRef(0) == Go taggedPtr(0)）
  row : 段内行号（0..1024，maxRowTableSegmentSize = 1024）
```

- **固定 24 位标记（标注 L2）**：Go 的实际有效标记宽度为每段 `min(24, LeadingZeros64(seg start | end))`，合并时对所有段取最小值（`join_row_table.go:131`、`hash_join_v2.go:266`）；在 64 位平台上实际为 24 仅是因为 Go 的堆 arena hint 起始于 `0xc0 << 32`（40 位地址，高 24 位前导零）。Rust 采用固定 24 位 `RowRef` 标记属于安全 Rust 所需的 **L2 改写**（与 Go 40 位堆地址布局下结果一致；S1 单测仍保留在 amd64/arm64 上复核 Go 运行时实际位宽的校验）。
- **行字节布局与 Go 逐字节对齐**：`[next: 8B LE RowRef][null_map][key_len / serialized_key][columns][8B align]`，`new_table_meta` 按 L1 移植（含 `need_used_flag` 时 null map 多留 1 bit 且按 4 字节对齐）。建表结束、探测之前，除首 8 字节外与 Go `rawData` 逐字节相同，供 S1 的 `hashjoin_rowtable` govec 逐字节验证。
- **独立 `used` 原子位图**：外侧建表 outer join 时，每段（含落盘恢复新建的段！）分配 `used: Option<Box<[AtomicU64]>>`（每段最多 16 个 `u64`，全零初始化，仅 128 字节），行字节中的 null map 预留位恒为 0，行字节在建完哈希表后**完全只读**。省去 Go 对前 31 列 null map 的 `atomic.LoadUint32` 与字节序掩码表。
- **段结构体与定长步长条件**：
  - 使用项目现有的 `allocator_api2::vec::Vec<T, TrackedAlloc>`（`crates/memory/src/alloc.rs:67`）：
    `RowTableSegment { raw: AllocVec<u8, TrackedAlloc>, hash_values: AllocVec<u64, TrackedAlloc>, row_start_offset: AllocVec<u64, TrackedAlloc>, valid_join_key_pos: AllocVec<u32, TrackedAlloc>, used: Option<Box<[AtomicU64]>>, finalized: bool }`。
  - **定长行偏移快速路径的严格前提**：Go `join_table_meta.go:178-193,257-280` 中 `meta.isFixedLength` 仅反映**已保存列**（不含非内联的变长等值键，如 `utf8mb4_general_ci` 字符串键），且 `meta.rowLength` 不含首 8B `next`、`null_map`、非内联定长键与尾部 8B 对齐补白。因此直接算偏移**必须同时满足 `meta.is_fixed_length && meta.is_join_keys_fixed_length`**，步长为 `row_stride = round_up_8(meta.row_data_offset + meta.row_length)`（仅当 `is_join_keys_fixed_length == true` 时 `row_data_offset >= 0`）；其他情形统一查 `row_start_offset[row]`。若 S1 微基准显示变长行间接读显著，可切换备选编码 `[tag 24][seg 21][offset/8 19]`（段上限 4 MiB），不引入 `unsafe`。

### 4.4 哈希与分区

S1–S5 严格保持与 Go 相同的编码与哈希：`codec::serialize_keys`（同 `SerializeMode`）+ FNV-1 64 位（`tidb_base::gostd::fnv::new64()`，已核实为 FNV-1）+ 高 `log2(P)` 位分区 + `hash & pos_mask` 桶下标 + 高 24 位 tag + 恢复轮次 FNV-1 `rehash`。确保并发度 1 时输出行序与 `probe_collision` 与 Go 完全一致。

### 4.5 并发模型与消除 `Arc` 引用计数争用

#### 4.5.1 Task、通道与所有权

Task 与通道一一对应 Go（`M-GO`、`M-CH`、`M-WG`，复用 v1 外壳胶水）：
- 建表取数 → `src_chk_ch`（cap=1，`Arc<AsyncMutex<mpsc::Receiver>>`）→ `N` 建表 worker；
- `build_task_ch`（cap=`N`）→ `N` 建哈希表 worker；
- `probe_chk_resource_ch` / `probe_result_chs` / `join_chk_resource_ch` / `join_result_ch`（cap=`N+1`）/`build_finished` / `close_ch` 均复用 v1 通道拓扑。
- **阶段化无竞争所有权**：
  1. 分区阶段：`row_tables[worker_id]` 为 `Arc<[Mutex<WorkerRowTables>]>`，每 worker 只锁自己槽位（无竞争、锁不跨 `await`）；仅当落盘同步点等待全部 worker 暂停后，取数 task 逐槽摘走待落盘分区的段并立即放锁。
  2. 合并阶段：建表协调 task 在 `WaitGroup` 结束后按值收回全部段，合并为各分区 `RowTable`（O(段数) 移指针，零拷贝）。
  3. 建桶阶段：桶数组 `Arc<[AtomicU64]>` 共享；每个建桶任务按值领走所属段切片写 `next` 字段（独占 `&mut`），写桶时整分区单任务用 `Relaxed`、多任务用 CAS，完毕交回段；全部完成后打包为只读 `HashTableV2` 放入单一 `Arc` 发布。
  4. 探测与扫描阶段：每个探测 worker 独占自己的 `JoinProbe`；`HashTableV2` 只读共享；`used` 位图原子置位；探测结束后 `WaitGroup` 建立 happens-before，扫描 task 只读 `used` 位图。
  5. 恢复轮次重置：上一轮全部探测/扫描 task 退出后释放只读 `Arc<HashTableV2>`，内存立即归零再进入下一轮。

#### 4.5.2 消除多核 `Arc` 引用计数争用（吸取 147 列宽表与缓存表性能教训）

前期在 147 列宽表（PR `#1387` `79e22f99`）与缓存表全扫（`docs/perf/cached-table-benchmark.md`）的多核剖析中已实证：当多个并发 worker 在每行或每块热循环中反复克隆同一个跨线程共享 `Arc`（如进程级 `UTC` `Arc<Location>`、共享 `Arc<ColumnInfo>` / `Arc<FieldType>` / `Arc<FieldName>` / 共享 `Arc<Account>`）时，ARM64 原子指令 `__aarch64_ldadd8_{relax,rel}` 会在单一缓存行上剧烈乒乓，造成 8 核扩展性雪崩（实测占 CPU `>36%` 乃至 `>85%`）。Hash Join v2 天生有 `N` 个建表 worker 与 `N` 个探测 worker 并行跑在不同核上，必须在设计期即杜绝此类争用：

| 潜在争用点 | 错误做法（禁止） | v2 强制设计（S1–S5 评审必查项） |
|---|---|---|
| 元数据与列类型 (`FieldType` / `KeyProp` / 列映射) | 在 `JoinTableMeta` 或 `Chunk` 构造中保存 `Vec<Arc<FieldType>>` 并按 chunk/行克隆 | `JoinTableMeta` 按值持有 `Vec<FieldType>`、`Vec<usize>`、`Vec<SerializeMode>`、列拷函数指针；整份不可变上下文打包进**单一粗粒度 `Arc<HashJoinSharedV2>`**，仅在 `Open` 创建每个 worker 时 `Arc::clone` **1 次**；热循环只拿 `&JoinTableMeta` / `&[FieldType]`（每行/每块 **0 次 `Arc::clone`**） |
| `TypeContext` / `other_condition` / `EvalContext` (`UTC` `Arc<Location>`) | 在 `serialize_keys` 或过滤路径中反复调用 `ctx.type_ctx()`（克隆全局 `UTC` `Arc<Location>`） | (1) `serialize_keys`（`crates/codec/src/codec.rs:509` 借用 `&TypeContext`）以及 `BuildFilter` / `ProbeFilter` / `OtherCondition` 统一通过已合入的 **`EvalContext::type_ctx_ref()`**（`crates/sessionctx/src/exprstatic/evalctx.rs:362`）零克隆借用；(2) `other_condition` 为空时**彻底跳过** `eval_bool`；(3) `other_condition` 非空时每探测 worker 持有私有 `Vec<ExprRef>`、私有 `RpnState` 与 `exec_ctx.eval_state`（同时兼容 `ApplyExec` 关联列），按整块向量化求值 |
| 行转列映射表 | 像 Go `base_join_probe.go:535,614` 每 32 行分配 `HashMap` | 在 `Open` 时预计算 `build_col_map: Vec<usize>` 与 `probe_col_map: Vec<usize>` 存入 `BaseJoinProbe`，热循环 O(1) 切片索引、零堆分配 |
| 桶与段访问 | 按段或按行包 `Arc<RowTableSegment>` 并在探测链上克隆 | 整张 `HashTableV2`（含所有 `SubTable` 与 `Vec<RowTableSegment>`）只包**外层 1 个 `Arc`**，各 worker 在阶段启动时拿 1 份引用，探测与扫描全程借用 `&HashTableV2` / `&[RowTableSegment]`，链遍历零原子操作 |
| `used` 位图并发置位（外侧建表 outer join） | 每次匹配无条件 `fetch_or(mask, Relaxed)` | **读前检查（read-before-write）**：`if (word.load(Ordering::Relaxed) & mask) == 0 { word.fetch_or(mask, Ordering::Relaxed); }`，倾斜键重复命中时退化为纯共享只读缓存行访问，消除 RFO 缓存行乒乓；Inner Join 与内侧建表完全不分配、不访问 `used` 位图 |
| `TrackedAlloc` / `MemTracker` 记账 | 各 worker 克隆同一个 `TrackedAlloc`（`crates/memory/src/alloc.rs:65` 共享同一 `Arc<Account>` 缓冲计数器） | 每个建表/探测 worker 在初始化时调用 **`TrackedAlloc::new_account()`**（`alloc.rs:119`）获得独立 `Account`，零跨核计数争用；在封段（1024 行 / 64 MiB）以及读取 `mem_tracker.bytes_consumed()`（`has_enough_data_to_spill`、`choose_partitions_to_spill`）之前显式调用 `flush()`（避免 64 KiB 批量缓冲滞后） |
| 通道载荷与临时缓冲 | 通过 `Arc<Chunk>` 在 worker 间共享或每块新建 `Vec` | 通道传递拥有所有权的 `Chunk`（经 `probe_chk_resource_ch` / `join_chk_resource_ch` 回收复用）；每 worker 私有复用 `hash_buf: Vec<u64>`、`key_buf`、`matched_refs: Vec<RowRef>`、`row_idx_buf` |

S3 性能验证中除 TPC-H 外，须专门跑一组 **147 列宽表多核 Join 基准（`t=1, 4, 8`）** 检查扩展性与火焰图，确认原子引用计数占比 `< 2%`。

### 4.6 结果顺序与一致性

- **并发度 1**（`tidb_executor_concurrency = 1` 或 `tidb_hash_join_concurrency = 1`）：`P = 1`，单建表 worker、单任务非原子建桶、单探测 worker、不注册落盘。输出必须与 Go **逐行完全一致**（包括内侧建表 outer join 在每批末尾输出未匹配行以及 `outer_join_probe.go:292` 的 `remainCap` 递减语义——与 v1 就地输出不同，故 v1 仅作多重集参照，Go 并发度 1 作逐行参照）。
- **并发度 > 1**：与 Go 同样取决于调度，按多重集比较（`M-MAPORDER`）。
- **落盘时**：落盘分区在后续恢复轮次输出，多重集与内存路径完全一致。

### 4.7 内存记账、KILL 与 panic

- **A1 记账**：`RowTableSegment` 各 `AllocVec`、桶数组、`used` 位图全部绑定 `LabelForHashTableInHashJoinV2` 子 tracker（挂在执行器 tracker 下），每 worker 经独立 `TrackedAlloc::new_account()` 按实际字节记账，并在封段与落盘判断前 `flush()`。
- **桶分配前预记（`try_to_spill` 时机与防重复扣减）**：Go `hash_join_v2.go:203-233` 先 `consume(est)`（全部分区的桶估算内存）再调 `spillRowTable(hashTableMemoryUsage)`（后者同时扣减 `seg_bytes + est[spilled]`）并补回 `getHashTableMemoryUsage(32) * len(spilled)`（因为已落盘分区随后仍建 32 槽最小 `SubTable`）。Rust 在 A1 下由 `TrackedAlloc` 记录**全部 `P` 个分区**（包括已落盘和空分区的 32 槽最小 `SubTable`）实际分配的桶内存，若照搬 `consume(-est)` 又在 `spill_row_table_impl` 中减去 `est[spilled]` 会造成**重复扣减**。因此 Rust 明确约定：
  1. `try_to_spill` 先 `consume(est)` 触发配额检查；
  2. 若触发落盘，`spill_row_table_impl` 仅释放落盘分区的段内存（段 `drop` 时由 `TrackedAlloc` 自动释放 `seg_bytes`，**绝不**额外扣减 `est[spilled]`）；
  3. 无论是否落盘，`try_to_spill` 在退出前精确执行一次 `consume(-est)` 撤销估算预记，随后为**全部 `P` 个分区**（未落盘分区按有效键数、已落盘/空分区按 32 槽）通过 `TrackedAlloc` 分配真实 `SubTable` 桶数组。
- **Panic 边界**：全部后台 task 主体使用 `catch_unwind_future`，按 Go 各自 recover 函数转成错误经 `err_ch` / `build_finished` / `join_result_ch` 上报并唤醒等待方，禁止孤儿 task 或死锁。

### 4.8 落盘设计（S4–S5，复用已合入的 D01.10 基础设施）

D01.10 已完整关闭，Hash Join v2 直接复用以下现成组件，**不新增任何底层落盘抽象**：

| 需求 | 复用的 D01.10 现成组件 | 说明 |
|---|---|---|
| 分区落盘文件读写 | `tidb_chunk::chunk_in_disk::DataInDiskByChunks`（`add` / `num_chunks` / `fill_chunk` / `close`） | 按 `(worker_id, partition_id)` 建实例；内部基于 `SpillFile`（校验和、加密、临时目录、全局磁盘配额） |
| 内存动作注册与解绑 | `ExecCtx::session_mem_tracker` + `fallback_old_and_set_new_action`（硬限额，同 Go `hash_join_v2.go:750` 与 v1）+ `retire_spill_action`（同 `hash_join_v1.rs:117-125`） | `Open` 注册（当 `EnableTmpStorageOnOOM && P > 1`），`Close` / `Drop` 调用 `set_finished()` + `unbind_action_from_hard_limit()` |
| 非阻塞 OOM 动作与背压 | 借鉴 `crates/executor/src/aggregate/agg_spill.rs` 的非阻塞 `Mutex` + `tokio::sync::Notify` 机制，**严格保留 Go `hash_join_spill.go:47-85` 的回退条件** | 替换 Go `hashJoinSpillAction.actionImpl` 中的阻塞 `sync.Cond.Wait()`：(1) **仅在 `InSpilling`** 时直接返回、不触发 fallback（作为 `cond.Wait` 的非阻塞替代，异步 worker 在 `await` 点等待 `Notify` 完成落盘，兼容 `Topology::Steal` 与 `NoSteal`）；(2) **其他状态（`NotSpilled` 及 `NeedSpill`）**严格按 Go 两段判断：仅当处于 `NotSpilled && t.check_exceed() && has_enough_data_to_spill(hj_tracker, t) && can_spill()` 时转入 `NeedSpill` 并从**传入的 `t`** 记录 `bytes_consumed` / `bytes_limit` 后返回；否则（包括已在 `NeedSpill` 但 `can_spill_flag` 已变为 `false` 或数据不足）若 `t.check_exceed() && (!has_enough_data_to_spill(hj_tracker, t) || !can_spill())`，立即调用 `trigger_fallback_action(t)` 升级回退（8175 / cancel），防止越过最后可落盘点后内存无界增长 |
| 异步磁盘 I/O | `BlockingPool::spawn_blocking(BlockingKind::Spill, ..)` | `hash_join_base.rs::fetch_build_side_rows` 新增传入 `BlockingPool` 与 worker 段槽位句柄，使建表侧写盘（`check_and_spill_row_table_if_needed`、`spill_remaining_rows`、`try_to_spill`）、探测侧写盘（`spill_probe_chk`）与恢复读盘全部在 worker 异步上下文中通过 `BlockingPool` 执行并 `await` |

**核心策略与 Go 不变量（L1 移植 `hash_join_spill.go` & `hash_join_spill_helper.go`）**：
1. **触发阈值（基于传入 `Action(t)` 的 tracker `t`）**：`has_enough_data_to_spill(hj_tracker, t)` 在先 `flush()` 后检查 `hj_tracker.bytes_consumed() >= t.get_bytes_limit() / 20`（`t` 为触发 `Action` 时传入的 tracker，不一定是 session tracker）且 `can_spill_flag == true`（合并后、建桶前置 `false`）；触发时在 `action_impl` 中从 `t` 记录 `bytes_consumed = t.bytes_consumed()` 与 `bytes_limit = t.get_bytes_limit()`；不满足时转发 fallback action（最终触发 8175 `Out Of Memory Quota`）。
2. **分区选择（逐条对齐 `hash_join_spill_helper.go:235-291`）**：
   - 使用执行器 `h.mem_tracker.bytes_consumed()`（**不是**仅用于日志的 `h.bytes_consumed`）对比目标 `target = (h.bytes_limit.load() as f64 * 0.5) as i64`（其中 `h.bytes_limit` 来自触发时传入 `Action(t)` 的 `t.get_bytes_limit()`）；
   - **第一步**先累加已落盘分区新产生的行表内存（及 `hash_table_mem_usage`），若已足够降至 `target` 以下则立即返回，**不新增落盘分区**；
   - **第二步**对未落盘分区按内存降序做稳定排序（对应 Go `sort.SliceStable`），依次选中直到释放量达标；记录 `spillInfo` 日志（`"memory exceeds quota, spill to disk now."`，带 `consumed` / `quota`）。
3. **落盘格式（逐列对齐 Go）**：
   - **建表侧**（3 列 `Chunk`，`hash_join_spill_helper.go:91-97`）：`[0: hash_value (UINT64), 1: valid_join_key (TypeBit / 标志字节), 2: row_data (TypeBit / §4.3 行字节)]`，每 `spillChunkSize = 1024` 行刷入 `DataInDiskByChunks`；
   - **探测侧**（`2 + k` 列 `Chunk`，`hash_join_v2.go:1563-1571` `getProbeSpillChunkFieldTypes`）：`[0: hash_value (UINT64), 1: serialized_key (TypeBit), 2..=k+1: 原始探测列]`；恢复时 `set_restored_chunk_for_probe` 按 Go `base_join_probe.go:352-354` 断言 `chk.sel().is_none()`；
   - **全 worker 预分配（`hash_join_spill_helper.go:410-429`）**：每次选中落盘分区 `p` 时，必须为**所有 `w in 0..concurrency`** 分配 `build_rows_in_disk[w][p]` 与 `probe_rows_in_disk[w][p]`（即使某建表 worker 在 `p` 中有 0 段），因为任意探测 worker 都可能将探测行哈希进分区 `p` 并调用 `spill_probe_chk`；
   - **建表恢复与 `RowRef`/`used`**：由于 `can_spill_flag` 在建桶之前即置 `false`，落盘行首 8 字节 `next` 字段在恢复后的 `SubTable::build` 中会被安全覆盖；`process_one_restored_chunk` 创建的新 `RowTableSegment` 在 `need_used_flag == true` 时必须分配全零 `used: Some(Box<[AtomicU64]>)`。
4. **多轮恢复与上限**：每轮结束从 `restore_stack` 弹出一个分区，将其建表/探测 `DataInDiskByChunks` 作为新一轮输入，用旧哈希 8 字节重新 FNV-1 `rehash` 分配到 `P` 个子分区；`prepare_for_restoring` 按 Go `hash_join_spill_helper.go:510-516` 保持先检查 `last_round + 1 > max_spill_round` 再判断 `build_rows_in_disk` 是否为空的 L1 顺序（若实测表明这在正常收尾轮次误报且确属 Go 缺陷，再按宪法第九条 3 提 `upstream-pitfall`）。
5. **清理与生命周期保证**：`HashJoinSpillHelper::close()` 遍历并关闭所有活跃 `build_rows_in_disk`、`probe_rows_in_disk` 及 `restore_stack` 残留分区；未调用 `Close` 直接 `Drop` 时按 `agg_spill.rs:176-212` 使用 `mark_closed()` + `FinalDetach` 经 `BlockingPool` 排空并调用 `Tracker::zero_and_detach_keeping_max`；`SpillFile::drop` 兜底删临时文件。在正常结束、子算子报错、KILL、早 `Drop` 四种路径下磁盘 tracker 均归零且零残留文件。

---

## 5. 性能目标与基准计划

### 5.1 性能目标（S3 合入后首轮测量，S5 后补充落盘测量）

| # | 维度 | 目标 |
|---|---|---|
| G1 | SQL 级 TPC-H（`tidb_hash_join_version = optimized`） | tidb-rs 进程 CPU ≤ Go v2 的 0.9x；墙钟 ≤ Go v2 的 1.0x；峰值 RSS ≤ Go v2 的 0.6x |
| G2 | 算子级同形数据 | Rust v2 CPU ≤ Go v2 的 0.8x |
| G3 | Rust v2 vs Rust v1 | 报告四方数据（Rust v2 / Rust v1 / Go v2 / Go v1），为后续是否优化 v1 或立项算法例外提供量化依据 |
| G4 | 多核宽表扩展性（147 列宽表 Join，`t=1, 4, 8`） | 8 核扩展无 `Arc` 引用计数瓶颈（原子引用计数热点 `< 2%` CPU） |
| G5 | 落盘（S5） | 同一 `tidb_mem_quota_query` 下结果一致，落盘字节同量级，峰值 RSS ≤ Go v2 的 0.6x |

### 5.2 不改 Go 算法即可落地的零风险优化（S1–S5 直接做）

均不改变并发度 1 的行序与 `probe_collision`。按项目规则，其中 **Go 不存在的 Rust 原生优化**（第 1、2、4 项及第 5 项中的 read-before-write `used` 检查）在对应 PR 上必须加 **`rs-native-opt`** 标签；而安全 Rust 必需的结构转换（`RowRef` 与独立 `used` 位图，第 3 项）标注 L2 即可：
1. **无 GC 即时释放**（`rs-native-opt`）：`clear_segments` / `reset` / `Close` 立即归还 64 MiB 级段内存，避免 Go GOGC=100 导致的 2x 峰值堆膨胀。
2. **段缓冲一次预留**（`rs-native-opt`）：满足 `is_fixed_length && is_join_keys_fixed_length` 时精确预留 `1024 * row_stride` 字节，消除 Go `rawData` 倍增拷贝。
3. **行字节探测期纯只读**（L2 安全 Rust 必需转换）：独立 `used` 位图消除 Go 前 31 列 null map 的 `atomic.LoadUint32`。
4. **预计算列映射与特化拷贝**（`rs-native-opt`）：`Open` 时算好 `Vec` 映射和定长/变长列拷贝路径，消除每 32 行 `HashMap` 分配。
5. **§4.5.2 零 `Arc` 争用约束**（`type_ctx_ref()`、`TrackedAlloc::new_account()`、粗粒度单层 `Arc`、以及 `rs-native-opt` 读前检查 `used` 位图）。

*(注：若 S3/S5 基准显示需要换哈希函数、`KeyBatch` 连续键缓冲或 `OneInt64` 快速路径等改变 Go 算法/顺序的优化，另按 N6 规格立项为独立实现例外 PR，不阻塞 D12.6 关闭。)*

### 5.3 基准矩阵

| # | 基准 | 内容与运行方式 |
|---|---|---|
| B1 | 算子级四方基准 | `#[ignore]` `hashjoin_v2_bench`（`cargo test -p tidb-executor --release --lib hashjoin_v2_bench -- --ignored --nocapture`），覆盖 INT+VARCHAR / INT+DOUBLE、重复度 1/10/100、建表侧 `10^5–10^6` 行、Inner / LeftOuter（内外建表）、有无 `other_condition`、并发度 1/5/8；对照 Rust v2、Rust v1、Go v2、Go v1 |
| B2 | SQL 级 TPC-H + 147 列宽表 | 实集群 strict 模式，两边分别测 `SET tidb_hash_join_version = optimized` 与 `legacy`：TPC-H Q3/Q5/Q7/Q8/Q9/Q10/Q13/Q18/Q21（交替跑 7 次取中位数，汇报进程 CPU、墙钟、峰值 RSS、`EXPLAIN ANALYZE` build/probe 耗时）+ 147 列宽表 Join `t=1, 4, 8` 扩展性 |
| B3 | 落盘基准（S5） | `tidb_mem_quota_query` 设为建表内存 1/4，Inner 与 Outer 各一组：落盘字节、轮次、墙钟、峰值 RSS；以及 `tidb_enable_tmp_storage_on_oom = OFF` 返回 8175 |
| B4 | 单切片回归 | S1 附 `RowRef` 链查开销微基准（链长 1/4/16）；S2–S5 每个 PR 跑 B1 核心 2 组防回归 |

完整基准报告在 S3 合入后写入 `specs/D12.6-hash-join/v2-report.md`，S5 合入后补充落盘数据。

---

## 6. 切片计划（5 个可独立合入的 PR）

Part 0（`#1223`）已合入 `main`。剩余工作拆分为 **S1–S5 共 5 个串行可独立合入 PR**，每 PR 非测试代码约 850–1,400 行（满足规则 19；S3 含约 48 个 `hash_join_v2.go` 符号及 builder/测试，若总改动接近或超过 2k 行，提交前以 `pro` 子 agent 执行 `audit-block`）。详细进度见 [v2-tasks.md](./v2-tasks.md)。

| 切片 | 范围（文件与 Go 符号） | 估计非测试行数 | 依赖 | 必跑验证与测试 | 消除的桩 |
|---|---|--:|---|---|---|
| **Part 0** *(已合入 `#1223`)* | `CanUseHashJoinV2`、`IsHashJoinV2Supported`、`build_hash_join` 三条件判定 | ~150 | 无 | 已合入 `c9e4c2a3` | 0（缩小桩范围） |
| **S1** | **行表与哈希表 Core**：`tagged_ptr.rs`（5）、`join_table_meta.rs`（10）、`join_row_table.rs`（20）、`row_table_builder.rs`（非恢复 12）、`hash_table_v2.rs`（18）、`hash_join_v2_core.rs`（`HashTableContext`、分区函数、任务切分，约 18）；`spilled_partitions: &[bool]` 只读接缝 | ~1,400 | Part 0 | 移植 `tagged_ptr_test.go`、`join_table_meta_test.go`、`join_row_table_test.go`、`row_table_builder_test.go`、`hash_table_v2_test.go`；新增 govec 领域 **`hashjoin_meta`** 与 **`hashjoin_rowtable`**（含 `NeedSignFlag`、`KeepVarColumnLength -> Normal` 降级、浮点/DECIMAL/collation、`needUsedFlag=true`；arm64 本地生成 + amd64 取自 CI）；B4 `RowRef` 链长微基准 | 0 |
| **S2** | **Inner & Outer 探测 Core**：`base_join_probe.rs`（非落盘 19）、`inner_join_probe.rs`（5）、`outer_join_probe.rs`（14，保留 `probeForInnerSideBuild` `remainCap` 语义）、`HashJoinCtxV2` 核心字段；落实 §4.5.2 零 `Arc` 争用与预计算列映射 | ~1,300 | S1 | 移植 `inner_join_probe_test.go`、`left_outer_join_probe_test.go`、`right_outer_join_probe_test.go`；**proptest 对照 Rust v1 Core**（Inner / Left / Right × 内外建表 × NULL / 重复键 / collation / `other_condition` / `Sel` / chunk 满恢复）；单 worker 批末未匹配行序断言 | 0 |
| **S3** | **并发外壳 + Builder 接线 + 基准**：`hash_join_v2.rs`（`HashJoinV2Exec` `Open`/`Next`/`Close`/`Drop`、建表/探测/扫描 task、panic 边界、`HashJoinRuntimeStatsV2`，约 48 个非恢复符号）、`builder.rs`（拓宽 `build_hash_join` 返回 `Option<Box<dyn Executor>>`、`build_hash_join_v2`、`extract_used_columns_in_join_other_condition` 对齐 Go 签名、`collect_column_index_from_expr`；`build_hash_join` 暂加 S5 临时门控：仅在 `!EnableTmpStorageOnOOM || P <= 1` 时选 v2，其余走 v1） | ~1,400 | S2 | 完整外壳单测（多 worker = Core、并发度 1 逐行 = Core、子算子错、中途 `Close`+重 `Open`、早 `Drop` tracker 归零、KILL、8175、新增 `HashJoinRuntimeStatsV2.String` 格式测试）；builder 单测（含临时门控判定）；**实集群 strict/fallback E2E vs Go v8.5.8**（`tidb_enable_tmp_storage_on_oom = OFF` 与 `concurrency = 1`，覆盖 `SET` 与 `SET_VAR` hint、逐行与多重集、`EXPLAIN ANALYZE`）；**B1 & B2 基准写入 `v2-report.md`**（含 `pro` `audit-block`） | **2 条消除 + 1 条缩窄**（消除 `build_hash_join_v2`、`extract_used_columns_in_join_other_condition`；`build_hash_join` 保留 S5 临时落盘门控桩） |
| **S4** | **落盘动作、助手状态机与建表侧写盘**：`hash_join_spill.rs`（6，仅 `InSpilling` 抑制回退、`NotSpilled`/`NeedSpill` 严格保留 Go 回退条件）、`hash_join_spill_helper.rs`（状态机、两阶段 `choose_partitions_to_spill`、全 worker 预分配、每次同步点刷新 `spilled_partitions` 快照与建表侧 3 列 `DataInDiskByChunks` 写盘，约 17）、`hash_join_base.rs`（`check_and_spill_row_table_if_needed` + `fetch_build_side_rows` 传入 `BlockingPool`/槽位并实现非空 `spill_helper` 分支）、`hash_join_v2.rs`（硬限额注册/`retire_spill_action`、`try_to_spill` 防重复扣减、全部分区建 `SubTable`、`BlockingPool` 建表写盘与 `FinalDetach` 早 `Drop` 清理） | ~900 | S3 | 移植 `inner_join_spill_test.go` / `outer_join_spill_test.go` 中建表侧落盘、`hasEnoughDataToSpill` / 8175 回退、**"`can_spill_flag = false` 后超限 → 8175"（含 `NeedSpill` 状态）**与 `ApplyExec` 关联列用例（`TestInnerJoinUnderApplyExec` / `TestOuterJoinUnderApplyExec`）；`InSpilling` 非阻塞背压测试（`Topology::Steal` & `NoSteal`）；正常/报错/KILL/早 `Drop` 下磁盘 tracker 归零与临时文件全删断言 | **2 条**（`HashJoinSpillHelper`、`fetch_build_side_rows`；仅剩 `build_hash_join` 临时门控 1 条） |
| **S5** | **探测侧落盘、多轮恢复与关闭 D12.6**：`base_join_probe.rs`（落盘/恢复 3，含 `chk.sel().is_none()` 断言）、`row_table_builder.rs`（恢复 2，重建全零 `used` 位图）、`hash_join_spill_helper.rs`（`2 + k` 列探测侧写盘、`restoreStack`、`rehash`、`prepare_for_restoring`，约 13）、`hash_join_v2.rs`（`start_build_and_probe` 多轮恢复循环、`max_spill_round`、`Exceed max spill round`，约 11）；**移除 `build_hash_join` 的 S3/S4 临时落盘门控**；配对 `tidb-rs-tracker` 关闭 `D12.6` | ~850 | S4 | 移植全部剩余落盘单测（含 `TestFallBackAction`、`TestIssue59377`、多轮再落盘、`Exceed max spill round`）；**实集群低配额落盘 E2E vs Go v8.5.8**（`tidb_enable_tmp_storage_on_oom = ON`，结果一致 + `EXPLAIN ANALYZE` disk 列 > 0）；B3 落盘基准补充进 `v2-report.md`；tracker `converge.py --block D12.6` **393/393**、`check_blocks_done_converge.py`、`govec TestBlockCoverage` 全绿 | **1 条**（移除 `build_hash_join` 临时门控 → **D12.6 0 桩，关闭块**） |

> **S3/S4 期间的临时落盘门控（已由 Lucky & Maya 拍板）**：不在 `main` 上留"Go 本该落盘但我们报 8175"的窗口。S3、S4 期间 `build_hash_join` 仅在 Go v2 自身绝对不会落盘的场景下进入 v2（`!EnableTmpStorageOnOOM.load() || partition_number <= 1`），其余情形回落 v1（结果多重集与 Go 一致，仅 `EXPLAIN ANALYZE` 统计文本不同）。该门控标为临时 `glue` 并登记在 `stubs.tsv` / `stub_ratchet.tsv` 中，由 S5 合入时强制移除；S3 的实集群 E2E 与 B1/B2 基准在 `tidb_enable_tmp_storage_on_oom = OFF`（及 `concurrency = 1`）下执行。

---

## 7. 测试与验证计划

### 7.1 Go 单测移植（10 个测试文件，随 S1–S5 交付）

- S1：`tagged_ptr_test.go`、`join_table_meta_test.go`、`join_row_table_test.go`、`row_table_builder_test.go`、`hash_table_v2_test.go`
- S2：`inner_join_probe_test.go`、`left_outer_join_probe_test.go`、`right_outer_join_probe_test.go`
- S4 / S5：`inner_join_spill_test.go`、`outer_join_spill_test.go`（含 `TestInnerJoinUnderApplyExec`、`TestOuterJoinUnderApplyExec`、`TestFallBackAction`、`TestIssue59377`）

依赖 Go `rawData` 内存地址或 `taggedBits` 内部实现的断言改为等价的 `RowRef` 断言并逐处标注 L2；Go `join_stats_test.go` 仅测 v1，因此 S3 新增 `HashJoinRuntimeStatsV2.String()` / `Clone()` / `Merge()` 独立单测；`bench_test.go` 并入 B1 基准。

### 7.2 新增 govec 领域（S1）

| 领域 | 输入 | Go 侧比对输出 |
|---|---|---|
| `hashjoin_meta` | 建表列类型、键下标与键类型（含 `NeedSignFlag` 有/无符号混合、`KeepVarColumnLength -> Normal` 降级、浮点/DECIMAL/多 collation、ENUM/SET/BIT/时间）、其他条件列、输出列、`needUsedFlag`（true/false） | `newTableMeta` 全部字段（`keyMode`、`rowColumnsOrder`、`columnsSize`、`serializeModes`、`nullMapLength`、`rowDataOffset`、`isJoinKeysInlined`、`isJoinKeysFixedLength`、`isFixedLength` 等） |
| `hashjoin_rowtable` | 建表 chunk（含 `Sel`、NULL、超长变长列、浮点/DECIMAL/collation 键）、meta（含 `needUsedFlag=true`）、分区数、建表侧过滤结果、`keepFilteredRows` | 建表结束、探测之前每段每行字节（去掉首 8 字节 `RowRef`/指针）、`hashValues`、`validJoinKeyPos`、分区号与段号 |

遵守规则 4：arm64 向量本地生成，amd64 向量严格取自 `ubuntu-latest` CI 产物，禁止拷贝 arm64 覆盖 amd64。

### 7.3 Core 对照 Proptest（S2）

以随机 schema（整数、浮点、DECIMAL、多 collation 字符串、时间、NULL、重复键、`Sel` 选择向量、`other_condition`、小 `MaxChunkSize` 触发多次 `probe` 续接）驱动同一输入分别执行 **Rust v1 Core** 与 **Rust v2 Core**，断言 `Inner` / `LeftOuter` / `RightOuter` × 内侧/外侧建表全部多重集完全一致。

### 7.4 实集群端到端对照（S3 与 S5，独立 `tiup playground v8.5.8` + `tools/tikv-patched.sh`）

- **S3（非落盘全量，在 `tidb_enable_tmp_storage_on_oom = OFF` 及 `concurrency = 1` 下触发 v2）**：同时测试会话级 `SET tidb_hash_join_version = optimized` 与 `SET_VAR(tidb_hash_join_version=optimized)` hint（strict 与 fallback 双模式）：
  1. Go `HashJoinV2Strings` 测试语料摘录（Inner / Left / Right Outer × `HASH_JOIN_BUILD` / `HASH_JOIN_PROBE` 内外建表 × 单键/多键/collation/NULL/重复键/`other_condition`）；
  2. TPC-H SF1 join 重查询（结果多重集、列类型/列名、plan digest 一致）；
  3. **并发度 1**（`SET tidb_executor_concurrency = 1` 与 `SET_VAR(tidb_executor_concurrency=1)`）逐行顺序比对，验证与 Go 逐行一致；
  4. `EXPLAIN ANALYZE` 校验 `hashJoinRuntimeStatsV2` 文本格式（`build_hash_table`、`probe`、`probe_collision` 等字段完整可读，无内部错误或缺失）；
  5. 非 v2 join 类型（semi / anti / cross / `<=>` / `NOT IN`）在 `optimized` 下仍无缝走 v1，结果与 Go 一致。
- **S5（落盘全量）**：小 `tidb_mem_quota_query` 下运行 Inner / Left / Right Outer 触发单轮与多轮落盘，验证结果与 Go 完全一致、`EXPLAIN ANALYZE` 的 `DiskTracker` `disk` 列 > 0、超过 `max_spill_round` 返回 `Exceed max spill round`、`tidb_enable_tmp_storage_on_oom = OFF` 返回 8175。

---

## 8. 与 Go 的已知内部差异

1. **安全 `RowRef` 替代 `unsafe.Pointer` / `taggedPtr`**（§4.3，标注 L2）：标记宽度固定 24 位（Go 为 `min(24, 地址前导零)`，40 位堆地址布局下同为 24），`used` 标志独立到每段原子位图。用户不可见；并发度 1 的行序与 `probe_collision` 在 Go 常规 64 位堆布局下保持一致。
2. **A1 实际内存记账**：按 Rust 实际分配字节记账，落盘触发点和选中的分区可能与 Go 不同，但结果多重集与落盘清理语义完全一致（与 v1 / HashAgg 落盘相同）。
3. **非阻塞 OOM 背压**：`HashJoinSpillAction::action` 用 `Mutex + Notify` 替代 Go 的阻塞 `sync.Cond.Wait()`（D01.10 §3.4），避免阻塞异步运行时线程。
4. **并发度 > 1 的输出顺序**：与 Go 一样非确定（`M-MAPORDER`），Rust 产出合法多重集。
5. **不移植 failpoint 与 19 个仅测试用符号**（§2.2）。
6. 移植过程中若发现 Go v2 自身可复现的错结果或 panic（如 `prepareForRestoring` 轮次检查顺序问题），按宪法第九条 3 开 `upstream-pitfall` issue 并由维护者确认后再决定是否记入台账。

---

## 9. 已拍板决定与验收点

1. **§9.1 接线门控（已拍板：Lucky & Maya，2026-12-23）**：S3/S4 期间 `build_hash_join` 仅在 `!EnableTmpStorageOnOOM || P <= 1` 时路由至 v2，其余走 v1（`main` 上零"该落盘时报 8175"窗口），以临时 `glue` 记入 `stubs.tsv` / `stub_ratchet.tsv`，在 S5 合入落盘与恢复轮次时移除并关闭 D12.6。
2. **性能目标与宽表 `Arc` 争用验收**：§4.5.2 作为 S1–S5 代码审查必查项，§5.2 的 Rust 原生优化在对应 PR 标注 `rs-native-opt`；S3 在 `tidb_enable_tmp_storage_on_oom = OFF` 下报告 B1/B2（含 147 列宽表 `t=1,4,8` 扩展性），确认是否需要立项后续 Rust 原生算法例外。
