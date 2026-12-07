# N6 试点：HashAgg 内核（同步 `HashAggCore` + worker 壳；扁平分组表；同二进制双内核对照）

状态：**已确认**（2026-12-05；起草：Lucky，2026-12-04；评审：Maya，#716；§9.1 的三项由负责人通过卡片 d5132490 于 2026-12-04 23:32Z 全部同意）。类型：实现例外（N6 的第一个试点，只限 HashAgg）。依据：[#609](https://github.com/dulao5/tidb-rs/issues/609) 共识 v1.1 的 B1 / I2 与负责人决定 Q7（"N6 HashAgg 引擎试点：同意；N6 spec 交负责人；占一个在制品名额"），执行计划 [#612](https://github.com/dulao5/tidb-rs/issues/612)；性能依据 [#702](https://github.com/dulao5/tidb-rs/issues/702)（I0，Go v8.5.8 TPC-H 时间分布）和本 spec §3 的实测。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/`；tidb-rs `main` `0918291e`。凡是从代码推出、没有直接测到的结论，标"推断"。

## 0. 总结

1. **做什么**：把已经按 L1 合入的并行 HashAgg（D12.3 第 B 部分，`crates/executor/src/aggregate/`）分两步改造。第 1 步只按 Rule 14 拆分：算法状态机移进同步的 `HashAggCore`（无 channel、无 task），Go 的 goroutine / channel 结构留在 worker 壳里，**行为和性能不变**。第 2 步在 `Core` 的分组表接口后面加第二个实现（N6 内核：扁平分组表 + 键的连续存放 + 每行只算一次哈希），与 L1 内核在**同一个二进制**里并存，可以逐批对照。
2. **实测出来的一个前提更正**：#609 的讨论把 N6 的收益归于"开放寻址哈希表（SwissTable 一类）"。tidb-rs 的 L1 版**已经是** SwissTable：`AggPartialResultMapper` 是 `hashbrown::HashMap`（`tidb_kv::hack::MemAwareMap`）。所以 N6 的收益只能来自**数据布局和每行的工作量**，不能来自"换成开放寻址"。§3.3 的 profile 给出了具体的去处：每组 2 + F 次堆分配、每个分配都带一个 `Arc<Account>` 克隆、所有 worker 共用一个记账计数器的原子加、每行 3–4 次完整的键哈希。
3. **今天的 L1 与 Go 的差距**（§3.2，TPC-H SF1，单 TiKV，只用 strict 模式已能执行的单表聚合，tidb-rs 进程 CPU / Go 进程 CPU，7 次取中位数）：Q18 内层 `GROUP BY l_orderkey`（150 万组）约 **1.0–1.1×**；Q17 内层 `GROUP BY l_partkey`（20 万组，524 万行 partial 输入）**1.23×**；两个 20 万组以内的小查询 1.45× / 1.8×（绝对值 < 0.2 s）。结果全部一致。进程峰值内存 tidb-rs 已经远低于 Go（0.9 GB 对 2.8 GB，Go 的 GC 堆）。C5 要求"更低 CPU"，所以 HashAgg 这一项目前**没有达到**，需要 N6。
4. **两处不属于 N6 的前置修正**（第 0 步，§4.1，各开一个 issue，不占 N6 的在制品名额）：`CheckpointStride` 每次调用都检查 KILL 信号并读一次时钟（final worker 每组一次），改成每 N 次一次，A1 实测进程 CPU −7%；所有 worker 共用一个 `TrackedAlloc` 记账计数器，原子加在 10 个 worker 之间争用同一缓存行，改成每个 worker 一个本地账户。**N6 的收益在第 0 步之后的基线上计算**，不把这两项算进 N6。
5. **验收**（§6）：govec `aggexec` 在两种内核下全过；对照模式下所有测试和 A/B 负载 0 不一致；落盘触发、`tidb_mem_quota_query` 超限、并发度变量、KILL、runtime stats 的行为不变；性能目标是算子级 CPU ≤ L1 的 0.7 倍、分组表内存 ≤ L1 的 0.6 倍（≥ 10 万组时），SQL 级进程 CPU ≤ Go 的 0.9 倍。**达不到就保留 L1 内核**（`candidates.md` 排期建议原有的规则）。
6. **方法验证判据**（负责人在 #609 要求）：第 2 步的改动**不碰 worker 壳**（壳内改动 ≤ 50 行，只是选择内核），这就证明了"忠实移植的 L1 代码能低成本换芯"。

## 1. 问题与范围

### 1.1 为什么是 HashAgg

- I0（#702）：TPC-H 22 条在 Go 上，root 算子 CPU 的 97% 是 HashJoin（65.1%）和 HashAgg（31.9%）；HashAgg 的大头是 Q17（3.0 s，200 MiB）、Q18（1.0 s，337 MiB）、Q13（0.46 s）。这些也是 Go 内存最高的查询。
- HashAgg 的 L1 版已在主干，有 govec 领域 `aggexec`（`crates/executor/src/govec_aggexec_test.rs`）和落盘触发逻辑；HashJoin（D12.6）还没写。所以 HashAgg 是唯一能做"同二进制双内核逐批对照"的重算子（#609 fable 第二节第 1 点）。
- D12.3 spec 决定点 9："不等 N6，照 Go 的结构移植，N6 以后作为实现例外替换内部结构"。本 spec 就是那个"以后"。

### 1.2 范围

| 在范围内 | 不在范围内（§10 列出以后的扩展） |
|---|---|
| `HashAggExec` 的并行路径（partial / final worker）和单线程路径（`unparallelExec`）的分组表 | 聚合函数本身（D12.4 `AggFunc`，`Box<dyn Any>` 的 partial result 不变） |
| 分组键的批量编码（字节与 Go `codec.HashGroupKey` 完全相同，只是放进一块连续缓冲） | 分组键的编码规则（等值语义、collation、NULL、DECIMAL 的 flen 处理都不变） |
| 每行一次哈希、分区、partial → final 的交接、final 的合并与输出 | 软件预取、定长键内联、归一化前缀排序键（#609 共识：先有基准数据再说） |
| 内核选择开关与对照模式 | StreamAgg、窗口函数、`COUNT(DISTINCT)` 等函数内部的集合 |
| | 落盘的写盘部分（D01.10，`blocked-by:D01.10` 不变；本 spec 只要求分组表留出落盘需要的遍历接口） |
| | HashJoin（D12.6 按 Rule 14 从第一天写成 `Core` + 壳；v1 是否复用 N6 的表等本试点结束再定）；Sort |

## 2. 现状：Go v8.5.8 和 tidb-rs L1

### 2.1 Go 的结构

- **partial worker**（`executor/aggregate/agg_hash_partial_worker.go`）：`updatePartialResult`（`:256`）先 `GetGroupKey`（`agg_util.go:106`，逐个 group-by 表达式求值后用 `codec.HashGroupKey` 追加进 `[][]byte`，每行一个切片），再 `getPartialResultsOfEachRow`（`:219`）：每行 `murmur3.Sum32(key) % finalConcurrency`（`:226`）选 final worker，在该 worker 的 `AggPartialResultMapper`（`map[string][]PartialResult`）里查找，没有就分配；最后逐行逐函数 `UpdatePartialResult`。输入结束后 `shuffleIntermData`（`:287`）把每个 map 发给对应的 final worker。
- **final worker**（`agg_hash_final_worker.go`）：`mergeInputIntoResultMap`（`:73`）遍历收到的 map，按键在自己的 map 里查找，存在就 `MergePartialResult`，否则直接放入；`generateResultAndSend`（`:121`）遍历 map 输出。
- **单线程路径**（`agg_hash_executor.go`）：`execute`（`:730`）用 `groupSet`（`StringSetWithMemoryUsage`）记录出现过的键、`groupKeys` 记录插入顺序、`getPartialResults`（`:840`）在 `partialResultMap` 里查找或分配；`unparallelExec`（`:675`）按 `groupKeys` 的插入顺序输出。
- **内存**：`MemAwareMap` 按 Go map 的桶数估算，键长度和 `memDelta` 另计；每批 `Consume` 一次。

### 2.2 tidb-rs L1 的映射

L1 逐函数照搬上面的结构，差异是 A1 的记账方式（`TrackedAlloc` 按真实字节）和 N3 的 async 映射（`tokio::select!`、`watch`、`CheckpointStride`）。与本 spec 相关的事实：

| 项 | L1 现状 | 每组 / 每行的代价 |
|---|---|---|
| 分组表 | `MemAwareMap<AllocBox<[u8], ColAlloc>, AllocVec<PartialResult, ColAlloc>>` = `hashbrown::HashMap`，foldhash，每个 map 一个随机种子 | 槽位 40 字节（键的胖指针 16 + `Vec` 24），负载因子 7/8 |
| 每个新组的分配 | 键一个 `Box<[u8]>`、结果一个 `Vec<Box<dyn Any>>`、每个函数一个 `Box` | 2 + F 次分配；每个 `AllocBox` / `AllocVec` 里各存一份 `ColAlloc::Tracked`（`Arc<Account>` 克隆，原子加） |
| 每个分配的记账 | `TrackedAlloc::account`：`pending.fetch_add`，所有 partial / final worker 共用同一个 `Account` | 每次分配和释放一次跨核原子加 |
| 每行的哈希次数 | partial：`murmur3` 选分区 + `contains_key` + `get_mut`（3 次）；单线程：`group_set.exist` + `contains_key` + `get_mut`，新组再加 2 次插入（3–5 次）；final：合并时每个键再哈希一次 | 每次都对完整的键字节计算 |
| 键的存放 | 单线程路径同一个键存 3 份（`group_set`、`group_keys`、`partial_result_map`） | |
| 批内的键缓冲 | `Vec<Vec<u8>>`，每行一个（跨批复用） | |
| 让出与 KILL 检查 | final 的合并和输出循环每组调用一次 `CheckpointStride::checkpoint`，它每次都调用 `SqlKiller::handle_signal`，后者在连接存活检查打开时每次读一次时钟（`crates/memory/src/sqlkiller.rs:292`；Go 同样每次 `time.Now()`，但 Go 的 final worker 根本不在每组上检查） | 每组一次 `clock_gettime` |

## 3. 实测基线

### 3.1 方法

- 集群：`tiup playground v8.5.8`，1 PD、1 TiKV（补丁版 `2ffed34f2`，`tidbrs.2`）、Go TiDB `:4000`，`tools/weekly/tpch/tidb.toml`（coprocessor cache 关闭，与 I0 一致）。数据：`tiup bench tpch prepare --sf 1 --analyze=true`。机器：本项目评审 VM（arm64，10 核，19.5 GiB）。
- tidb-rs：`main` `0918291e` 的 release 版，`TIDB_RS_NEW_STACK=strict`，同一 PD；每条语句前重启进程（取每条语句自己的峰值 RSS）。
- 语句：TPC-H 中 HashAgg 最重的几处，取 strict 模式今天能执行的单表形状（join 形状要等 VS-Join）：

| ID | 语句 | 来源 | 组数 |
|---|---|---|---|
| A1 | `SELECT l_orderkey, SUM(l_quantity) FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300` | Q18 内层 | 150 万 |
| A2 | `SELECT l_partkey, 0.2*AVG(l_quantity) FROM lineitem GROUP BY l_partkey` | Q17 内层（去关联后） | 20 万 |
| A4 | `SELECT ps_partkey, SUM(ps_supplycost*ps_availqty) FROM partsupp GROUP BY ps_partkey` | Q11 形状 | 20 万 |
| A5 | `SELECT c_name, COUNT(*) FROM customer GROUP BY c_name` | 字符串键 | 15 万 |
| A6 | Q1 的聚合（`GROUP BY l_returnflag, l_linestatus`） | Q1 | 4 |

  （Q13 内层 `o_comment NOT LIKE …` 在 strict 下还是 `blocked-by:D08.6`，没测。）
- 两边的计划相同：partial `HashAgg` 下推到 TiKV，root 是并行的 final `HashAgg`（partial worker 用 final 模式的聚合函数合并 coprocessor 返回的部分结果）。
- 指标：每条语句预热 1 次，再跑 7 次（A2–A6 为 3 次），取进程 CPU（`/proc/<pid>/stat` 的 utime + stime 差值）和墙钟的中位数；结果按行排序后取 md5 比对。

### 3.2 结果

| ID | Go CPU (ms) | tidb-rs L1 CPU (ms) | 比值 | Go 墙钟 | tidb-rs 墙钟 | Go root `HashAgg` 内存（EXPLAIN ANALYZE） | tidb-rs 进程峰值 RSS − 空载 | 结果 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| A1 | 1,700–1,840 | 1,880–2,080 | 1.0–1.1× | 679 | 683–759 | 300.9 MB | 825 MB | 一致 |
| A2 | 2,010–2,060 | 2,490–2,600 | 1.23× | 758–776 | 853–863 | 178.8 MB | 466 MB | 一致 |
| A4 | 120–130 | 180–190 | 1.45× | 304 | 292 | — | 190 MB | 一致 |
| A5 | 100–110 | 200 | 1.8× | 89 | 91 | — | — | 一致 |
| A6 | 20 | 10 | 0.5× | 660 | 643 | — | — | 一致 |

- 同一 Go 进程的峰值 RSS 是 2.8 GB（GC 堆）；tidb-rs 的峰值 RSS 已经低得多，但 HashAgg 自己的那部分（不同口径，只能粗比）不比 Go 的 tracker 数字小。
- 进程 CPU 包含 coprocessor 响应的解码和 Projection / Selection；Go 的 `EXPLAIN ANALYZE`（A1）：root `HashAgg` 的 partial `tot_exec` 580 ms + final `tot_exec` 654 ms，大约是进程 CPU 的 2/3。
- 噪声：同一二进制连续 4 组 7 次运行的中位数在 1,840–2,080 ms 之间波动（约 ±6%）。验收要用更多次数和置信区间（§6.3）。

### 3.3 L1 的 profile（A1，`perf record -F 999 -g`，7,816 个样本）

| 份额 | 去处 | 归属 |
|---:|---|---|
| 12.8% | `TrackedAlloc::account` 的 `fetch_add`（共用的 `pending` 计数器） | 第 0 步（每个 worker 一个账户）+ N6（分配次数减少） |
| 8.8% | `Arc<Account>` 克隆 / 释放（每个键的 `Box` 和每组的 `Vec` 各带一份 `ColAlloc`） | N6（表只持有一份分配器） |
| 13.2% | `clock_gettime`：`CheckpointStride::checkpoint` → `SqlKiller::handle_signal` → `Instant::now`，在 final 的合并（742 个样本）和输出（278 个样本）中每组一次 | 第 0 步（见下） |
| 约 9% | jemalloc 小对象的分配和释放（`tcache_bin_flush_small`、`sdallocx`、`arena_cache_bin_fill_small`、`malloc`） | N6 |
| 约 8% | `hashbrown` 探测 + `memcmp` | N6（每行一次哈希，合并不重算） |
| 6.6% | `Column::append_int64`，来自 `FirstRow4Int::append_final_result2_chunk` | 不在 N6 范围（D12.4 的逐行输出；§10） |
| 6.5% | `HashAggPartialWorker::update_partial_result` 本身 | N6 |

注意：这是 VM 上按时钟采样的结果，读时钟的指令在虚拟机里可能被放大。第 0 步的 `CheckpointStride` 修改实测（同一数据、交替运行 4 组 × 7 次）把 A1 的进程 CPU 从约 1,995 ms 降到约 1,855 ms（−7%），比样本份额小。**N6 的验收只认端到端的 CPU 和内存数字，不认 profile 份额。**

## 4. 设计

### 4.1 第 0 步：两处前置修正（不属于 N6，不需要例外）

1. **`CheckpointStride` 只在每 `every` 次调用时检查 KILL**（`crates/runtime/src/slice.rs:334`）：把 `hook.check()?` 移进 `calls >= every` 分支。KILL 的反应延迟从 1 组变成最多 `every` 组（final worker 是 100 组，微秒级），N3 §3.1 第 5 条"长循环可取消"的要求不变。这是 N3 的胶水代码，不是 Go 的行为（Go 的 final worker 不在每组上检查）。影响所有使用 `CheckpointStride` 的循环，所以单独开 issue，由该 issue 的评审确认其他调用点。
2. **`TrackedAlloc` 每个 worker 一个本地账户**：partial / final worker 各自克隆出一个子账户（各自的 `pending`，满 `TRACKED_ALLOC_BATCH`（64 KiB）再交给共用的 `Tracker`），去掉跨核争用。属于 A1 的实现细节，单独开 issue。
   - **对超限时机的影响（不是"完全不变"）**：L1 所有 worker 共用一个 `pending`，tracker 最多落后真实总量 64 KiB；改成每个 worker 一个之后，最多落后 `worker 数 × 64 KiB`。为了把这个差距压到检查点之间，**每个 worker 在自己的每次 `checkpoint()` 之前先 `flush` 自己的账户**（L1 的调用点已经是 `alloc.flush(); mem_tracker.checkpoint()`，见 `agg_hash_partial_worker.rs`、`agg_hash_final_worker.rs`，只需保证 flush 的是本 worker 的子账户）。所以某个 worker 做检查点时，它自己的分配已经全部记入；其他 worker 未 flush 的部分最多 `(worker 数 − 1) × 64 KiB`，默认并发 5/5 时是 576 KiB。
   - **为什么可以接受**：Go 的 partial worker 本来就是每批（一个 chunk）`Consume` 一次 `memDelta`，各 worker 之间同样有一批的滞后；`tidb_mem_quota_query` 的默认值是 1 GiB，576 KiB 是 0.05%。为了检验这一点，§6.2 B1 专门加了 1 MiB 限额、并发 5/5 的用例：报错（8175 等）和是否触发落盘动作必须与 L1 相同，触发点允许晚不超过上面的界。

两项都先于第 1 步合入；§6 的"L1 基线"指合入这两项之后的 L1。

### 4.2 第 1 步：按 Rule 14 拆分（行为不变）；第 2 步落地后的 trait

新模块 `crates/executor/src/aggregate/core/`。第 1 步把同步部分搬进 core；第 2 步把分组表抽成 trait，下面是**合入的版本**（`core/mod.rs`）。它比最初设想的 `update_batch` / `for_each_group` 更细：trait 只管"查找、插入、合并、输出"，键的编码、逐行逐函数的 `update_partial_result`、检查点和 KILL 都留在泛型的调用方里，所以调用序列和检查点位置在两个内核里由同一段代码保证（§4.5）。

```rust
pub(crate) trait GroupTable: Send + Sized + 'static {
    type Ctx: Clone + Send + Sync + 'static;   // 语句级状态：L1 `()`，N6 哈希种子，对照模式 Arc<CompareCtx>
    type Gid: Copy + Send + 'static;           // 组号：L1 `()`（按键查），N6 `u32`
    type KeyBuf: KeyBuffer;                    // 一批的键：L1 `Vec<Vec<u8>>`，N6 `KeyBatch`
    type MergeSrc: Send;                       // 被合并的源表（消费中）
    type EmitSrc: Send;                        // 正在输出的表（消费中）
    const ORDERED: bool;                       // 组号按首次出现排序（N6 true：单线程路径不需要 group_keys）
    const CHECKS: bool = false;                // 只有对照表为 true：核心里的 check_lookup / check_partitions 只在它上面编译进热循环

    fn new_in(alloc: ColAlloc, ctx: &Self::Ctx) -> Self;
    fn new_like(&self, alloc: ColAlloc) -> Self;
    fn is_empty(&self) -> bool;
    fn group_count(&self) -> usize;
    fn hash_key(ctx: &Self::Ctx, key: &[u8]) -> u64;          // L1 恒为 0（不用哈希）
    fn partition(key: &[u8], hash: u64, n: usize) -> usize;   // L1 murmur3 % n；N6 乘移
    fn find(&mut self, key: &[u8], hash: u64) -> Option<Self::Gid> { unreachable!(..) }
                                                               // 单线程落盘模式：只有 ORDERED 的表（N6）实现
    fn find_or_insert_new(&mut self, key: &[u8], hash: u64,
        agg_funcs: &[Option<Arc<dyn AggFunc>>], cap: usize) -> Result<(Self::Gid, bool), Error>;
    fn results_mut(&mut self, gid: Self::Gid, key: &[u8]) -> &mut [PartialResult];
    fn check_lookup(&mut self, _ctx: &Self::Ctx, _key: &[u8], _row: usize, _batch: u64)
        -> Result<(), Error> { Ok(()) }                        // 对照模式：每次查找后的检查
    fn check_partitions(_tables: &[Self], _ctx: &Self::Ctx, _batch: u64)
        -> Result<(), Error> { Ok(()) }                        // 对照模式：每批后的组数检查
    fn into_merge_src(self) -> Self::MergeSrc;
    fn merge_src_len(src: &Self::MergeSrc) -> usize;
    fn merge_step<F: FnMut(&mut [PartialResult], &mut [PartialResult]) -> Result<(), Error>>(
        &mut self, src: &mut Self::MergeSrc, budget: usize, merge: F) -> Result<usize, Error>;
    fn into_emit_src(self) -> Self::EmitSrc;
    fn emit_src_len(src: &Self::EmitSrc) -> usize;
    fn emit_step<F: FnMut(&mut [PartialResult]) -> Result<bool, Error>>(
        src: &mut Self::EmitSrc, budget: usize, emit: F) -> Result<(usize, bool), Error>;
    fn clear_and_shrink(&mut self);
}

pub(crate) trait KeyBuffer: Default + Send {   // 一批的分组键（GetGroupKey 的两份翻译）
    fn encode(&mut self, eval_ctx, err_ctx, loc, vec_enabled, st, rpn, input: &Chunk,
              group_by_items: &[ExprRef]) -> Result<(), Error>;
    fn num_keys(&self) -> usize;
    fn key(&self, i: usize) -> &[u8];
    fn go_mem_usage(&self) -> i64;
}

pub(crate) enum CoreErr { Regular(Error), MemQuota(Error) }  // 保留 L1 的区分（D12.3 spec §4.5）
```

- **分派**：每个内核是一份单态化的代码。语句的内核由 `KernelCtx`（`L1` / `Flat(FlatHasher)` / `Compare(Arc<CompareCtx>)`）决定，枚举 `Partitions`（partial worker 的表）、`KernelTable`（partial → final 发送的表）、`MergeSrc` / `EmitSrc`（final）和单线程路径的内部枚举在**每批或每步 match 一次**，进入泛型函数后没有逐行的动态分派。
- `HashAggPartialCore`（不带类型参数）：`update_partial_result(ctx, chk, agg, final_concurrency)` 分派到泛型的 `update_partial_result::<T>` / `get_partial_results_of_each_row::<T>`（保留 `// go:` 标注）；`take_partitions() -> Vec<KernelTable>` 供壳 `shuffleIntermData` 发送。
- `HashAggFinalCore`：持有一个 `KernelTable`；`begin_merge`（保留两条快速路径：空输入跳过、第一个输入直接成为目标表）、`merge_step` / `emit_step` 带预算，**壳在两步之间 `await` `CheckpointStride`**。核心保持同步，N3 的协作让出（M-KILL）留在壳里。
- `HashAggUnparallelCore`：L1 `execute` 循环体（含键编码）和 `unparallelExec` 输出部分的同步版本。`!ORDERED`（L1、对照模式）沿用 `group_set` / `group_keys`；`ORDERED`（N6）直接按组号输出，落盘模式用 `find`，"没有输入时补一个空组"在输出时插入（带检查点）。
- `L1GroupTable`（现为 `FaithfulGroupTable`）：现有代码**原样搬入**（`MemAwareMap`、murmur3 分区），`find_or_insert_new` = 原来的 `contains_key` + `insert`，`results_mut` = 原来的 `get_mut`，map 调用序列与拆分前相同。壳（`agg_hash_partial_worker.rs`、`agg_hash_final_worker.rs`、`agg_hash_executor.rs`）只剩 channel、任务、`finishCh`、错误上报、runtime stats，以及对 core 的调用。
- **验收**（第 1 步 PR）：govec `aggexec` 全过；`crates/executor` 现有测试全过；§6.3 的微基准与拆分前相比 ±3% 以内；`// go:` 标注数不减少（`check_one_translation.py` 通过）。

落地的 trait 没有第 1 步计划里的 `for_each_group`：N6 表的 `into_emit_src` 不保留键。D01.10 C 部分（HashAgg 落盘写出）需要遍历键和部分结果，届时要给 trait 加一个方法。

### 4.3 第 2 步：N6 内核 `FlatGroupTable`

每个分区一个表：

```text
FlatGroupTable {
    index:   hashbrown::HashTable<u32>        // 只存组号 gid（4 字节/槽），负载因子 7/8
    hashes:  Vec<u64>                          // gid → 完整哈希；扩容、分区、合并都复用，不重算
    keys:    KeyArena + Vec<KeyLoc>            // 键字节连续存放在 64 KiB 的页里（超过一页的键单独一页）；
                                               //   KeyLoc = (页号, 页内偏移, 长度)，单表可超过 4 GiB
    results: Vec<PartialResult>                // gid * F + j；F 个函数的 partial result 连续存放
    alloc:   ColAlloc                          // 整张表一份分配器（不再每组克隆 Arc<Account>）
}
```

每批的处理（partial worker；单线程路径相同，只有一个分区）：

1. **编码**：group-by 表达式求值后，用与 `codec.HashGroupKey` 字节完全相同的编码写进一块连续缓冲 `KeyBatch { bytes: Vec<u8>, ends: Vec<u32> }`（跨批复用），代替 `Vec<Vec<u8>>`。这是 `HashGroupKey` 的第二份翻译，标 `// go-dup:`（`docs/porting/provenance.md` "一型一译"），并用性质测试证明与 L1 `hash_group_key` 逐字节相等（§6.1 C3）。
2. **哈希**：对整批的键各算一次 64 位哈希（foldhash，种子在 `HashAggExec::open` 时随机生成一次，所有 worker 共用，保证同一键在所有 partial worker 里进同一分区；每条语句换种子，防止构造冲突）。种子写进对照模式的失败日志；测试可以通过 `HashAggExec` 的测试钩子固定种子，失败可复现。
3. **分区**：`(hash >> 32) * final_concurrency >> 32`（乘移代替取模；Go 是 `murmur3 % n`，分区函数不同不影响结果，只影响哪个 final worker 拿到哪个组）。
4. **查找或插入**：`index.find_or_find_insert_slot(hash, |&g| hashes[g] == hash && key(g) == key, |&g| hashes[g])`。比较先比完整哈希再比字节，**相等只由键字节决定**，不由哈希决定。新组：键追加进 arena，`hashes` / `KeyLoc` 各追加一项，`results` 追加 F 个 `alloc_partial_result()`。得到每行的 `gid`。
5. **更新**：逐行逐函数 `update_partial_result(rows = [row], &mut results[gid * F + j])`，与 L1 的调用序列相同（每行一次，顺序相同）。
6. **检查点**：位置与 L1 相同（§4.5）。

partial → final：`shuffleIntermData` 发送的是 `FlatGroupTable`（整张表移动，不复制）。final 的 `merge_step` 按 `gid` 顺序遍历源表：用源表的 `hashes[g]`（不重算）在目标表查找；存在就逐函数 `merge_partial_result(src, dst)`，不存在就把键追加进目标 arena，`results` 的 F 个 `Box` 直接移动过去（不复制、不重新分配）。第一个输入直接成为目标表（与 L1 的快速路径相同）。

输出：按 `gid` 顺序（即插入顺序）逐组 `append_final_result2_chunk`，输出过的组立即释放它的 F 个 `Box`。

- **单线程路径的输出顺序与 L1 相同**：L1 按 `group_keys` 的插入顺序输出，N6 按 `gid` 顺序输出，两者都是首次出现的顺序。所以单线程路径可以逐行比对，不只是集合比对。
- 并行路径的输出顺序本来就不确定（D12.3 spec `M-MAPORDER`）；N6 的 final worker 按插入顺序输出，比 L1 的 map 遍历顺序更稳定，但仍按多重集比较。
- 组号是 `u32`：单个分区超过 2³² − 1 个组时返回内部错误（内存限额会先触发；推断：按每组至少 40 字节，需要 > 160 GiB）。

**合入版本与上面设计的差异**（第 2 步，`core/flat.rs`、`core/key_batch.rs`）：

- **按组的列分块存放**：`hashes`、`KeyLoc`、`results` 不是普通 `Vec`，而是每块 4096 个组的分段数组（`Segs`）：第一块像 `Vec` 一样倍增，之后每块整块分配。表增长时不复制这些列，最多浪费一个没用满的块；倍增的 `Vec` 最多空一半容量，扩容时还要新旧两份同时在内存里（并发 5/5、NDV 1e5 时峰值曾是 L1 的 0.8 倍以上，改成分块后约 0.5 倍）。`hashes` 仍是每组一个 `u64`。
- **`KeyLoc` 压成一个 `u64`**：页号 24 位 | 页内偏移 16 位 | 长度 24 位；超过一页的键单独一页，长度字段用哨兵值，真实长度取页的长度。上限：2²⁴ 页 × 64 KiB = 1 TiB 键字节，超过时返回内部错误（内存限额会先触发）。第一页也按倍增分配，所以组很少的表不会先占 64 KiB。
- **索引里的哈希**：`HashTable` 用 `hash.rotate_left(32)` 作为槽位哈希，因为分区已经用了高 32 位，同一分区里的键高位相近。
- **释放**：合并源表在 `into_merge_src` 时先丢掉索引，合并时释放游标之前的块和键页；输出时一开始就丢掉索引、`hashes`、`KeyLoc` 和键页（输出只需要 `results`），输出过的块随即释放。释放的 partial result 换成零大小的 `Box`，不再记账。
- **`KeyBatch`**：`ends` 是 `u32`（一批的键字节超过 4 GiB 时返回内部错误）。编码按列进行（`HashGroupKey` 的顺序），再按行把各列拼起来。Go 的 `HashGroupKey` 在 `EncodeMySQLTime` 出错时把这一行的整个 `buf[i]` 置为 nil（前面各列的字节也丢掉）；`KeyBatch` 用 `ColumnKeys.reset` 记下这一行，拼接时这一行从空开始，与 L1 逐字节相同（§6.1 C3 覆盖）。`codec` 本身没有改动：`varintFlag` + `encode_varint`、`compactBytesFlag` + `encode_compact_bytes` 在 `key_batch.rs` 里内联（整段标 `// go-dup:`）。
- **哈希**：`foldhash::fast::FixedState::with_seed(seed)`。种子在 `HashAggExec::open` 时由 `KernelCtx::open` 生成；测试用线程局部的钩子固定种子。
- **组号 `u32`**：单个分区最多 2³² − 2 个组，`u32::MAX` 不作为组号使用。它原来保留给对照表 `find` 里"只有 L1 有这个组"的占位值；对照表不是 `ORDERED`，单线程落盘模式查的是 L1 的 `groupSet`，那个 `find` 没有调用方，已删除（#763）。`find` 现在只由 `ORDERED` 的表实现，trait 的默认实现不可达。上限保留不变，以后对照表需要只查不插时不用再改组号的取值范围。

### 4.4 内核选择与对照模式

- **开关**：环境变量 `TIDB_RS_HASHAGG_KERNEL=faithful|flat|compare|compare-strict`，由 `tidb-executor` 自己读取，每个进程只读一次（`OnceLock`，`hashagg_kernel()`）；没设或为空时是 `flat`（第 3 步起；第 2 步时是 `faithful`）。**值无效时不回退**：每个 HashAgg 在 `Open` 时返回错误 `invalid TIDB_RS_HASHAGG_KERNEL: unknown hash aggregation kernel ...`。不加启动参数（`crates/poc` 按 CLAUDE.md 规则 13 冻结；#760 评审），**不加系统变量**（理由同 N12 §8 第 2 点：`tidb_rs_*` 写进 `mysql.global_variables`，Go 节点读到不认识的变量）。取值不用项目编号（CLAUDE.md 规则 5）：`faithful` 是忠实移植的 L1 内核，`flat` 是 N6 的扁平分组表；代码里对应 `HashAggKernel::Faithful` / `Flat`、`FaithfulGroupTable`（`core/faithful.rs`）/ `FlatGroupTable`。实现：`HashAggExec::open` 调用 `KernelCtx::open`，读取内核并生成本语句的种子；测试用线程局部的钩子覆盖内核和种子。默认值：第 2 步合入时为 `faithful`；第 3 步验收通过（`report.md`），随第 3 步的 PR 改为 `flat`，该 PR 在负责人确认报告后合入。
- **对照模式 `compare`**（诊断用，不作为默认值）：L1 内核照常执行并产出结果；N6 内核在同一批键上只做分组（步骤 1–4，表里的函数个数 F = 0，不调用聚合函数，所以不会重复产生 warning）。**分区用 L1 的 murmur3**，所以两个内核的每个分区、每个 final worker 拿到的键完全相同。检查：
  1. 每次查找后（`check_lookup`）：这一行在两个内核里"是不是新组"的判断相同；N6 存的键字节等于这一行的键。单线程路径的落盘模式（只查不插）走 L1 的 `groupSet`，不经过表的 `find`，所以这里没有额外的检查（对照表不实现 `find`；以后有只查不插的调用方时再加这项检查）。
  2. partial worker 每批之后（`check_partitions`）：它所有分区的组数之和相同。
  3. final worker 合并完一个输入之后：两边组数相同；开始输出时：本 worker 的组数相同。最后一个开始输出的 final worker 再比较所有 final worker 的组数之和（因为分区相同，这几条都成立才对）。

  由归纳可知，第 1 条成立时两个内核把行划分成完全相同的组；第 2、3 条覆盖整表移动和合并。单线程路径只有第 1 条（它不经过合并）。不一致时记一条 `error` 日志 `hash aggregation kernels disagree`（检查项、键的十六进制、行号、批号、本语句的哈希种子）；`HashAggExec` 第一次 `Open` 时记一条 `info` 日志 `hash aggregation runs in compare mode`（种子）；同一个执行器再次 `Open`（例如 apply 的内侧，每次换种子）只记 `debug` 日志，避免刷屏。对照模式下 L1 表和 N6 表用同一个 `ColAlloc`，语句的内存跟踪器看到两张表的字节：接近内存限额时，`compare` 可能比 `faithful` 更早触发 8175 或落盘动作。所以"仍用 L1 的结果"只指结果行，不保证内存行为与 `faithful` 相同；在内存紧的生产环境打开对照模式前要考虑这一点。开关有两个对照值：`compare` 只记日志，仍用 L1 的结果（生产二进制可用）；`compare-strict` 在第一次不一致时让语句失败，返回内部错误 `internal error: the hash aggregation kernels disagree (compare-strict)`（CI、tools/ab、weekly 构建用这个值）。final worker 开始输出时发现的不一致，在它第一次输出时返回。
- **完整的双执行比对**（两个内核都调用聚合函数，比较最终输出）只在测试里做（§6.1），因为 warning 和副作用要隔离。

### 4.5 不变的契约

| 项 | 要求 |
|---|---|
| 结果 | 与 Go 相同（多重集）；单线程路径与 L1 逐行相同 |
| 分组的等值语义 | 由 `HashGroupKey` 的字节决定（collation 的排序键、PAD SPACE、NULL 用 `NilFlag`、ENUM 按值、DECIMAL 的 `flen = 0`），N6 不改编码 |
| warning / 错误 | 聚合函数的调用序列不变，所以 warning 的内容、条数、顺序不变；编码错误仍经 `err_ctx.handle_error` |
| 内存记账 | 仍用 A1 的 `TrackedAlloc` 记真实字节。`checkpoint()` 的调用点与 L1 相同：单线程路径每个新组一次，partial worker 每批一次（有新组时，再加批末一次），final worker 每个输入一次。N6 用的字节更少，所以同一个 `tidb_mem_quota_query` 下超限得更晚。这是预期的收益，不是行为差异 |
| 落盘触发 | `AggSpillDiskAction` / `ParallelAggSpillDiskAction` 的注册、优先级、触发条件不变（按 tracker 字节）；触发后的写盘仍是 `blocked-by:D01.10` |
| 超限 | `tidb_enable_tmp_storage_on_oom = OFF` 或落盘不可用时，错误码和文案与 L1 相同（8175 等） |
| 并发度 | `tidb_hashagg_partial_concurrency` / `tidb_hashagg_final_concurrency` / `tidb_executor_concurrency` 的含义、单线程路径的判定（`HasDistinct`、`ORDER BY`、两者都是 1）不变 |
| KILL / 取消 | final 的合并和输出每 `FINAL_WORKER_CHECKPOINT_STRIDE` 组让出并检查一次（第 0 步之后的语义） |
| runtime stats | `HashAggRuntimeStats` 的字段和格式不变 |
| panic | 壳里的 `catch_unwind` 边界不变（`recovery_hash_agg`） |

## 5. 与 Go 的差异

- **用户可见：无。** 结果、warning、错误、EXPLAIN、runtime stats、系统变量都不变。
- **内部差异**（登记在 `docs/compatibility.md` 的实现例外段，不进偏差台账）：分区函数（乘移 + foldhash，Go 是 `murmur3 % n`），所以同一组落到的 final worker 不同；并行输出的顺序不同（Go 本来就不确定）；内存记账的数值不同（A1 本来就与 Go 不同，N6 更小）。

## 6. 验收

### 6.1 正确性

| # | 项 | 方法 | 目标 |
|---|---|---|---|
| C1 | govec | `govec_aggexec_test.rs` 的 `hash_agg_unparallel` / `hash_agg_parallel` / `build` 在 `faithful`、`flat`、`compare-strict` 三种内核下各跑一遍（测试参数化，CI 三个都跑） | 全过 |
| C2 | 双执行比对 | 性质测试（`proptest`）：随机 schema（INT / 无符号 / REAL 含 ±0 和 NaN 的编码 / DECIMAL 不同精度 / DATETIME 与 TIMESTAMP 跨时区 / DURATION / JSON / ENUM / SET / 字符串在 `utf8mb4_bin`、`utf8mb4_general_ci`、`utf8mb4_unicode_ci`、`utf8mb4_0900_ai_ci` 和 PAD SPACE 下大小写和尾部空格不同）、随机 NULL 比例、随机组数（1 … 10⁶）、随机批大小和并发度（1 … 8）；同一输入跑 L1 和 N6，比较最终输出（单线程逐行，并行按多重集）和 `SHOW WARNINGS` | 0 不一致，≥ 10⁴ 个用例 |
| C3 | 键编码 | 性质测试：`KeyBatch` 第 i 行的字节 == L1 `hash_group_key` 第 i 个键 | 逐字节相等 |
| C4 | 对照模式 | `compare-strict` 下跑：`crates/executor` 全部测试、integrationtest 普查中走新栈的聚合语句、tools/ab 的 TPC-H / sysbench `distinct_range` / TPCC 读负载、§6.3 的 SQL 基准 | 0 次对照失败 |
| C5 | 边界 | 单元测试：无 group by 且无输入（输出一行默认值）；只有一组；所有键都是 NULL；空字符串和 NULL 不同组；超过 64 KiB 的键；`final_concurrency` = 1；第一个输入直接成为目标表；输出中途 `chk.is_full()` 后继续 | 与 L1 相同 |

### 6.2 行为

| # | 项 | 方法 | 目标 |
|---|---|---|---|
| B1 | 超限 | `tidb_mem_quota_query` 设为 1 MiB，落盘打开 / 关闭 × 单线程 / 并行（含并发 5/5）× 两种内核；第 0b 步合入时先对 L1 跑一遍（每个 worker 一个账户前后对比） | 错误码、文案、是否触发落盘动作与 L1 相同；触发时 tracker 的字节数与真实总量之差不超过 §4.1 第 2 项的界 |
| B2 | 记账归零 | 语句结束（正常、出错、KILL、客户端断开）后 tracker 的字节数 | 0（与 L1 相同的测试套件） |
| B3 | KILL | 1,000 万组的输出和合并中途 `KILL QUERY` | 100 ms 内返回 1317，所有任务退出 |
| B4 | 并发度 | partial / final 并发度取 1/1、1/5、5/1、5/5、15/15 | 结果相同；1/1 走单线程路径 |

### 6.3 性能

基线是"第 0 步之后的 L1"，同一台机器、同一份数据，交替运行，每项至少 10 次，报告中位数和 95% 置信区间（与 #263 的做法相同）。

| # | 基准 | 方法 | 目标 |
|---|---|---|---|
| P1 | 算子级 | `crates/executor/src/aggregate/tests.rs` 的 `hashagg_bench`（`#[ignore]` 的测试，`cargo test -p tidb-executor --release --lib hashagg_bench -- --ignored --nocapture`；mock 会话是 crate 内部的，criterion 基准在 `benches/` 里用不到它，第 1 步 PR 中改成这样）：照 Go `executor/benchmark_test.go` 的 `BenchmarkAggGroupByNDV` / `BenchmarkHashAggRows` 的数据形状（mock 数据源，`SUM` + `FIRST_ROW`，INT 键）加一个字符串键的变体；行数 10⁶，NDV 10、10³、10⁵、10⁶；并发度 1 和 5。同一台机器上跑一次 Go 的同名基准作参考 | NDV ≥ 10⁵：N6 的 CPU 时间 ≤ L1 的 0.7 倍，分组表的峰值 tracker 字节 ≤ L1 的 0.6 倍；NDV ≤ 10³：CPU ≤ L1 的 1.05 倍（不变慢） |
| P2 | SQL 级 | §3 的 A1、A2、A4、A5、A6（TPC-H SF1，strict），再加 sysbench `oltp_read_only` 的 `distinct_range`（延迟敏感的小查询）。同时报告算子级份额：Go 一侧取 `EXPLAIN ANALYZE` 中 root `HashAgg` 的 partial + final `tot_exec`（§3.2），tidb-rs 一侧取 `HashAggRuntimeStats` 的同名字段（strict 支持 `EXPLAIN ANALYZE` 之前用微基准 P1 的同形数据代替） | 进程 CPU：A1、A2 ≤ Go 的 0.9 倍且 ≤ L1 的 0.85 倍；其余 ≤ L1 的 1.05 倍。墙钟 ≤ Go 的 1.0 倍。每条语句的峰值 RSS 增量：A1、A2 ≤ L1 的 0.6 倍。进程 CPU 包含 N6 不涉及的 coprocessor 解码和 Projection；没达标时用算子级份额判断差距是否在 HashAgg 里 |
| P3 | join 形状（VS-Join 可用后补测） | TPC-H Q13、Q17、Q18 全语句 | 与 P2 同样的目标；不阻塞第 3 步 |

结论写进 `specs/exceptions/N6-hashagg/report.md`，标明提交、数据、机器、每项的中位数和置信区间。**P1 或 P2 的 CPU 目标达不到时，不切换默认内核**：N6 内核保留在 `flat` 开关值后面，报告写明原因，由负责人决定继续优化（§10 的扩展）还是撤回（删除 N6 内核，保留第 1 步的拆分）。

### 6.4 方法验证（"L1 代码能低成本换芯"）

第 2 步 PR 中，`aggregate/core/` 以外的改动（壳、builder、配置）≤ 50 行，并且只是选择内核；壳的 channel、任务、错误上报不变。超过时在报告中说明原因。这一条作为 #609 Q8 / C5 的"工程方法被验证"判据之一，报告给负责人。

**第 2 步实测**（#760，相对 `d20ae0e8`，`git diff --numstat`）：`aggregate/core/` 以外的代码 +36 / −44 行，超过 50 行的预算。明细：

| 文件 | +/− | 内容 |
|---|---|---|
| `agg_hash_executor.rs` | +22 / −34 | 单线程路径的 `get_group_key` 调用（16 行）移进 `HashAggUnparallelCore::update_chunk`（扁平内核在那里一次算出整批的键和哈希）；`group_key_buffer` 字段删除；`L1GroupTable` 换成 `KernelTable` / `Partitions`；`Open` 里 `self.kernel.open()?` |
| `agg_hash_final_worker.rs` / `agg_hash_partial_worker.rs` | +8 / −8 | 只是类型名（`L1GroupTable` → `KernelTable`，core 不再带泛型参数） |
| `aggregate/mod.rs` | +2 / −1 | 导出 `HashAggKernel` / `hashagg_kernel` / `HASHAGG_KERNEL_ENV` |
| `executor/Cargo.toml` | +3 / −0 | `hashbrown`、`foldhash` 依赖 |
| `metrics/src/process.rs` | +1 / −1 | `cpu_seconds` 改为 `pub`，供 `hashagg_bench` 测进程 CPU |

超出的原因：一半以上是删除（单线程路径的分组键计算从壳移进 core），不是新增的选择逻辑；壳的 channel、任务、错误上报、检查点位置都没有改。两个 worker 壳只有类型名的改动。

## 7. 实施计划

| 步 | PR | 内容 | 合入条件 | 在制品 |
|---|---|---|---|---|
| 0a | issue + PR | `CheckpointStride` 每 N 次检查一次 KILL（§4.1 第 1 项） | N3 相关调用点评审；B3 类的取消测试 | 不占（N3 胶水） |
| 0b | issue + PR | `TrackedAlloc` 每个 worker 一个账户（§4.1 第 2 项） | A1 记账测试；B1（1 MiB、并发 5/5）；B2 | 不占（A1 细节） |
| 1 | PR | Rule 14 拆分：`aggregate/core/`、`GroupTable` trait、`L1GroupTable`、三个 `Core`，以及微基准 `hashagg_bench`（第 1 步先有 INT 键、10⁶ 行、四种 NDV、并发度 1 / 5；字符串键的变体和分组表峰值 tracker 字节在第 2 步加上）和 SQL 基准脚本 `tools/bench/hashagg/`（也用来测第 0 步的基线） | §4.2 的验收 | 占 N6 的名额（从这一步开始） |
| 2 | PR | `FlatGroupTable`、`KeyBatch`、开关和对照模式、C1–C5 测试；默认仍是 `faithful` | C1–C5、B1–B4 全过 | 同上 |
| 3 | PR | `report.md`（§6.3）；达标时把默认值改为 `flat`，并在一个周期内让 weekly 构建以 `compare-strict` 跑一遍 | 负责人确认报告 | 同上；合入后 N6 关闭，释放名额 |
| 4 | 以后 | L1 内核的去留（§9 第 3 项） | — | — |

- 每个 PR 正文的 "PoC replaced:" 写 none（HashAgg 不在 PoC 里）。
- 实现者：Lucky（第 0–3 步）；评审：Maya（按 12-04 的规则，每个 PR 一位评审）。
- 机器：第 3 步的测量用 §3 的同一台 VM 和同一份数据（`~/.tiup/data/lk-n6` 留着复用）。

## 8. 风险

| 风险 | 后果 | 对策 |
|---|---|---|
| 键相等只靠哈希判断（实现错误） | 不同的组被合并，结果错 | 相等一律比较键字节；C2 用小哈希空间的注入测试（测试里把哈希截成 4 位）强制大量冲突 |
| 第二份 `HashGroupKey` 翻译与 L1 漂移（上游同步只改了一份） | 分组语义不同 | `go-dup` 标注让同步工具同时列出两份；C3 每次 CI 都跑 |
| `results` 连续存放后，输出过的组的 `Box` 释放了但 `Vec` 本身要到表结束才释放 | 输出阶段峰值略高于 L1 逐组释放 | 每个指针 16 字节，100 万组约 16 MB；可接受，P2 的峰值 RSS 目标包含这一项 |
| 64 KiB 的 arena 页让小查询的内存变大 | 小组数时比 L1 多用内存 | 第一页按需从小容量增长（与 `Vec` 相同的倍增），到 64 KiB 后再分页 |
| 对照模式的开销被误用到生产 | 分组的 CPU 翻倍 | 默认不开；开时每条语句记一次 `info` 日志 |
| 收益不足（profile 份额在 VM 上被放大，见 §3.3） | P1/P2 不达标 | 按 §6.3 的规则保留 L1；第 1 步的拆分本身仍有价值（Rule 14） |

## 9. 决定

### 9.1 负责人已定（卡片 d5132490，2026-12-04 23:32Z，三项全部同意）

1. **范围和步骤**：本 spec 的第 0–3 步；第 0 步（两处前置修正）不计入 N6 的在制品名额。
2. **验收目标（即合入门槛）**：§6.3 的数字（算子级 CPU ≤ L1 的 0.7 倍、分组表内存 ≤ L1 的 0.6 倍；SQL 级进程 CPU ≤ Go 的 0.9 倍）。达不到就保留 L1 为默认内核。
3. **方法验证判据**：§6.4（第 2 步在 `core/` 以外的改动 ≤ 50 行）是否作为 C5 "工程方法被验证"的一条判据。

### 9.2 维护者已定（Lucky 提议，Maya 在 #716 评审中同意）

1. **开关的形式**：环境变量 `TIDB_RS_HASHAGG_KERNEL=faithful|flat|compare|compare-strict`（原为启动参数，#760 评审改为只用环境变量），不加系统变量（`tidb_rs_*` 写进 `mysql.global_variables`，Go 节点读到不认识的变量；同 N12 §8 第 2 点）。默认值随第 3 步的 PR 改为 `flat`（报告 `report.md`），该 PR 在负责人确认报告后合入。
2. **L1 内核的去留**：保留到 C5，作为对照模式的参照（weekly 构建定期以 `compare-strict` 跑），也给 D12.6 HashJoin v1 是否复用 N6 的表留出对比基础；C5 删除 PoC 时一起删除。

## 10. 以后的扩展（不在本 spec 的实现范围内）

按 #609 共识，只在 P1/P2 数据证明需要时，各自走例外流程：

- **定长键内联**：所有 group-by 列都是定长且非 NULL 时，键直接存进 `hashes` 旁的定长数组，比较用定长比较。
- **软件预取**：组数超过 L3 时，先对 `i + 16` 行算哈希并预取槽位。
- **聚合函数状态内联**（影响 D12.4 的 `AggFunc` 接口）：`COUNT` / `SUM` / `AVG` / `MIN` / `MAX` / `FIRST_ROW` 的定长状态放进按组的行格式数组，去掉每组每函数一个 `Box`，并按批更新。§3.3 的 `append_int64`（6.6%）也属于这一类（输出按列批量追加）。
- **HashJoin v1 复用 N6 的表**：D12.6 写完后，对照 v1 的 `hashRowContainer` 再决定。
- **Sort 的归一化前缀键**：需要每种 collation 的比较完全一致，风险更高，等 HashAgg 的结论（#609 fable 第二节第 5 点）。

## 11. 替换的 Go 范围

第 2 步之后，以下 Go 函数在 tidb-rs 中有两份实现：L1 内核保留原来的 `// go:` 标注；N6 内核标 `// go-exception: EXC-N6 <符号>`。`go-exception` 引用的例外 spec 必须是"已确认"（`docs/porting/provenance.md` 第 4 条），所以第 2 步 PR 同时更新识别这个标注的检查（`scripts/` 中检查标注的脚本和 tracker 的 `rs_provenance` 抽取），让 `EXC-N6` 指向本 spec，CI 才会接受。tracker 中这些函数标为"例外 N6"，L1 的移植状态不变。

| Go 位置 | N6 的改写 |
|---|---|
| `executor/aggregate/agg_hash_partial_worker.go` `HashAggPartialWorker.getPartialResultsOfEachRow`（`:219`） | §4.3 第 2–4 步：一次哈希、乘移分区、`FlatGroupTable` 查找或插入 |
| 同上 `updatePartialResult`（`:256`） | `KeyBatch` 编码 + `update_batch` |
| 同上 `shuffleIntermData`（`:287`） | 发送 `FlatGroupTable` |
| `executor/aggregate/agg_hash_final_worker.go` `mergeInputIntoResultMap`（`:73`） | 复用源表哈希的 `merge_step` |
| 同上 `generateResultAndSend`（`:121`） | 按 `gid` 顺序的 `emit_step` |
| `executor/aggregate/agg_hash_executor.go` `HashAggExec.getPartialResults`（`:840`）、`execute`（`:730`）中的 `groupSet` / `groupKeys` 部分、`unparallelExec`（`:675`）的输出部分 | 单线程路径用一张 `FlatGroupTable`（插入顺序即输出顺序） |
| `util/codec/codec.go` `HashGroupKey`（`:1490`） | 第二份翻译，写进连续缓冲（`go-dup`，不是例外） |
| `executor/aggfuncs/aggfuncs.go` `AggPartialResultMapper`（N6 内核不用） | — |
