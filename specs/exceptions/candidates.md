# 例外候选：详细说明

本文是 [例外清单](README.md) 中各项的理由和建议，状态以 README 的索引表为准。

## 来源一：初版清单（A–D）

依据宪章第三条。

列说明：
- **类型**：实现例外 = SQL 行为与 Go 相同，内部重新设计；特性例外 = 特性定义与 Go 不同；范围 = 不是例外，而是"何时做"的排期问题。
- **建议**：提出时的建议；决定见 README 索引表。

### A. 实现例外（来源：roadmap 和 Go 的结构性缺陷）

| # | 内容 | 涉及的 Go 范围 | 建议 | 主要理由 / 风险 |
|---|---|---|---|---|
| A1 | **统一内存模型**：Chunk/Column 缓冲区、语句级内存区域、可计算的内存预算（按实际分配计账，替代 Go 的 `memory.Tracker` 估算） | util/chunk, util/memory, 各执行器的内存统计 | 接受；P1 先写设计 spec，P4 执行器移植前定稿 | 收益最大的一项。约束：`tidb_mem_quota_query`、OOM 行为、超限报错等用户可见语义保持与 Go 一致 |
| A2 | **执行模型**：Go 每个算子用若干 goroutine worker；Rust 保持相同的算子结构和 `Next()` 接口，worker 映射到共享线程池 | executor 中各并发算子（hash join、hash agg、index lookup 等） | 接受，作为 A1 的配套设计 | 只改调度，不改算子语义；并发度变量的含义保持 |
| A3 | **缓存类**：coprocessor cache、plan cache、schema cache（infoschema v2）、统计信息缓存，按 Rust 的内存布局和淘汰策略重做 | store/copr 缓存、planner/core 的 plan cache、infoschema v2、statistics/handle/cache | 接受，分 4 个独立 spec，各自在所属块排期时提出 | 命中与淘汰的可观测行为（如 `last_plan_from_cache`、容量变量）保持一致 |
| A4 | **JSON**：二进制 JSON 格式保持兼容（与 TiKV 及存储一致），解析、序列化、路径求值按 Rust 重新实现 | types/json_binary*, expression 中的 JSON 函数 | 接受 | 函数语义、错误、排序和比较规则与 Go 一致；用 Go 生成的测试向量对照 |
| A5 | **SIMD / 向量化求值**：保留 Go 向量化函数的语义，实现上允许使用 SIMD | expression 中的 vectorized builtin | 接受，但按函数族逐个启用，每族先有忠实移植版本作为对照基准 | 防止为性能改动语义 |
| A6 | **读取路径**：coprocessor 响应零拷贝解码、批量请求等 | store/copr, distsql | 接受，P2 时提出 | 协议不变，只改实现 |

### B. 特性例外（来源：Go 已废弃 / 计划废弃 / 非默认路径）

| # | 内容 | v8.5.8 现状 | 涉及规模 | 建议 |
|---|---|---|---|---|
| B1 | **静态分区裁剪**（`tidb_partition_prune_mode=static`） | 默认 `dynamic`；设成 static 时 Go 会给出"已废弃"的 warning | planner 中 static 分区的 union 计划路径 | 不移植。设置 static 时报错 |
| B2 | **v1 统计信息**（`tidb_analyze_version=1`，CMSketch 等 v1 专用部分） | 默认 2；设成 1 时有废弃 warning | statistics 中 v1 专用代码 | tidb-rs 不执行 ANALYZE，只读取统计信息。建议只支持读取 v2；若集群里的表还是 v1 统计，就当作没有统计信息处理（与 Go 的伪统计路径一致）。这是用户可见的降级，正式 spec 中需写明 |
| B3 | **旧 cascades 优化器**（`pkg/planner/memo`、`pattern`、`implementation`） | 实验性，`tidb_enable_cascades_planner` 默认 OFF；上游已经另起了新实现 | 约 1.5k 行 | 不移植 |
| B4 | **新 cascades 优化器**（`pkg/planner/cascades/*`） | 实验性，默认 OFF，仍在开发中 | 约 5.2k 行 | 暂不移植，在上游同步时再评估。开启该变量时报错 |
| B5 | **代价模型 v1**（`tidb_cost_model_version=1`） | 默认 2；没有正式废弃 | `plan_cost_ver1.go` 约 1.3k 行，加上各算子中的 v1 分支 | 不移植，设置为 1 时报错。这是"非默认路径"而非"已废弃"，正式 spec 中需说明理由 |
| B6 | **已废弃的并发度变量**（`tidb_hash_join_concurrency` 等 9 个） | 废弃但仍然生效，并给 warning | 很小 | **不作为例外**，按 Go 照搬（成本很低，还能避免兼容问题）。列出来只是为了说明判断标准 |
| B7 | **始终开启的开关**（`tidb_enable_table_partition`、`tidb_enable_global_index`、`tidb_enable_exchange_partition` 等） | 只能是 ON，设置时给 warning | 很小 | 同 B6，照搬 |

### C. 新增能力（来源：roadmap，属于后续阶段）

| # | 内容 | 建议 |
|---|---|---|
| C1 | JSON_TABLE | 只读移植完成后，作为第一个新特性 spec |
| C2 | cached table 的新做法 | 同上，排在 C1 之后 |
| C3 | PostgreSQL / DuckDB 风格的语法和特性 | 等移植阶段结束后再规划，避免和移植中的 parser/planner 冲突 |

### D. 范围问题（不是例外，但需要确认排期）

| # | 内容 | 建议 |
|---|---|---|
| D1 | **TiFlash / MPP 相关的计划和执行**（planner/core 中约 700 处引用） | 只读阶段先不做，用边界桩隔开（遇到 TiFlash 副本时只走 TiKV 路径，或在强制 MPP 时报错），P5 之后单独排期。这样 P3 优化器的移植量会明显减少 |
| D2 | 写路径、事务、DDL | 已确定不在只读阶段内 |
| D3 | ddl、lightning、br、dxf、ttl、import 等后台和工具模块 | 不移植，由 Go TiDB 承担 |

## 来源二：Rust 有优势的其他领域（N1–N8）

在 A1–A6 之外。判断标准有三条，**同时满足**才列为例外：
1. **收益可测量**：CPU、内存、尾延迟、可靠性等方面，有明确的指标和基准；
2. **行为契约不变**：SQL 结果、错误、warning、系统变量语义仍与 Go 一致，能用现有的对照测试验证；
3. **改动集中**：偏离限制在一个"框架"层，框架之上的业务逻辑（函数体、规则、代价公式）仍按 L1 移植。

第 3 条是关键。例外要改的是"承载方式"，不是"业务逻辑"。否则例外会扩散成新一轮的自创代码。

### 第一类：不是"可选优化"，而是 Go 的写法在安全 Rust 中无法照搬，必须先设计

这三项不论是否追求性能都绕不开，**会影响之后的每一个块**。所以建议在 P1 之前作为"基础设计 spec"定下来，按例外流程由项目负责人确认。

| # | 内容 | Go 的现状 | Rust 的做法（建议） | 收益 |
|---|---|---|---|---|
| N1 | **计划树和表达式树的表示与所有权** | 指针互相引用的可变树，节点通过 interface 多态；列靠 `UniqueID` 标识；规则在原地改树，靠 `Clone` 复制子树 | 每条语句一个 arena，节点用下标引用；表达式不可变、可共享；规则按 Go 的步骤原样改写，只是把"改指针"换成"改下标" | 规则代码仍可逐行对应 Go；没有循环引用和泄漏；整棵树随语句一次释放 |
| N2 | **会话和语句上下文的共享状态** | `SessionVars`、`StatementContext` 是巨大的可变结构体（`session.go` 里有 22 处锁或原子操作），被 KILL、processlist、指标采集等多个 goroutine 并发访问，TiDB 历史上有大量 data race 相关的 bug | 按访问方式拆分：本连接独占的可变部分；跨线程只读的快照（processlist 读这个）；少量原子字段（kill 标志、内存统计）。由编译器保证没有数据竞争 | 一整类并发 bug 在编译期消失；processlist 等读取不再需要锁 |
| N3 | **并发、取消与错误边界**（扩展 A2） | goroutine + channel + context 取消；执行器里大量 `recover()` 把 panic 转成错误；Close 的顺序靠约定 | 共享线程池 + 显式取消令牌；`Result` 传递错误，只在线程边界用 `catch_unwind`；算子的 Close 由所有权（Drop）保证 | 取消和资源释放可预期；不会出现泄漏的 goroutine |

### 第二类：收益明确的"实现例外"（行为不变）

| # | 内容 | Go 的瓶颈 | Rust 的做法 | 预期收益 / 风险 |
|---|---|---|---|---|
| N4 | **表达式求值框架：单态化和静态分发**（与 A5 SIMD 互补） | 每个内置函数是 interface，每行求值走动态分发（`evalInt`/`evalString`…），向量化版本也要逐列分发；常量参数没有特化 | 用泛型按参数类型、是否常量生成专门版本，编译期决定调用路径（TiKV 的 `rpn_fn` 已经证明可行）。**函数体本身仍按 Go 的 L1 移植**，只有外层调度框架不同 | 表达式密集的查询 CPU 明显下降。风险在于框架和 Go 差别大，需要逐函数对照测试兜底 |
| N5 | **值的表示和零拷贝** | `Datum` 每个 72 字节，字符串和 `any` 带来额外分配；从 coprocessor 响应解码时要复制 | 用紧凑的 enum；字符串和字节按引用借用响应缓冲区；chunk 列直接指向收到的数据，到真正需要时才复制 | 读取路径分配大幅减少；与 A1、A6 一起设计 |
| N6 | **哈希聚合、哈希 join、排序的数据结构** | 分组键先序列化成 `[][]byte` 再放进 `map[string]`（`codec.HashGroupKey`）；哈希表里的 key 和 value 都是独立的堆对象 | 开放寻址的哈希表（SwissTable 一类），定长键内联存放，变长键放 arena；排序用规范化的排序键加基数排序；落盘（spill）纳入 A1 的统一内存预算 | 聚合、join、排序的 CPU 和内存都下降，落盘时机可预测。**注意**：没有 ORDER BY 时，输出行的顺序可能和 Go 不同（Go 本身也不保证顺序），对照测试要按集合比较 |
| N7 | **结果集编码和网络层** | chunk → 每行 Datum → 编码成协议包，中间多次分配；每个连接一个 goroutine | 从 chunk 直接编码成协议包，缓冲区复用；异步 IO，少量线程服务大量连接 | 大结果集的吞吐，以及高并发短查询的延迟和内存 |
| N8 | **系统变量注册表和建连成本** | 每个会话复制一份几百个变量的 map 和大结构体，取值靠字符串查找 | 编译期生成的静态注册表；会话里只保存改过的变量（写时复制）；取值用强类型字段 | 建连成本和每个连接的内存下降。变量的取值范围、校验、warning 仍按 Go 照搬 |

### 第三类：不建议作为例外（Rust 没有本质优势，或会破坏一致性）

| 内容 | 理由 |
|---|---|
| 优化器的规则、代价公式、基数估算 | 这是"行为"本身。Rust 写得再好，也会让计划和 Go 不一致；计划级对照测试也会失去意义 |
| 系统变量和 hint 的语义、错误码和文案、warning | 用户可见的契约 |
| 统计信息的数学计算（直方图、TopN、估算） | 同上；数据结构的内存布局可以归入 A3 |
| collation 和字符集规则 | 必须逐字节一致。性能优化（如排序键缓存）可以放在 N6 内部 |
| parser | 已经是语法表同构移植，再改没有收益 |
| 对象池等"绕开 GC"的技巧 | Rust 没有 GC，不需要；照搬反而增加复杂度。这类 Go 代码移植时直接去掉，按 L2 登记 |

### 排期建议

- **N1、N2、N3 加上 A1（内存模型）**：P1 之前作为"基础设计 spec"一起定。它们决定所有块的代码形态，晚定就要返工。
- **N4**：P1 表达式框架移植时定下。
- **N5、N6**：分别在 P2（读取路径）和 P4（执行器）开始前定下。
- **N7、N8**：P2 时定下。
- 每一项在 spec 中先写明"可测量的目标"（基准 SQL、指标，以 Go TiDB 的同一场景为对照）。验收时达不到目标的，按 L1 重新移植那一部分。

## 来源三：架构评审的第三层（S1–S4，C5 之后的重型改造）

来源：[#609 架构评审](https://github.com/dulao5/tidb-rs/issues/609)中 carbon 与 fable 的共识定稿 v1.1（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7301467502)，fable [确认](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7301779641)），执行计划见 #612。共识把建议分成三层：第一层是现在就埋的基底（下文写作"#609 第一层 B1–B4"，与本文"来源一"的特性例外 B1–B7 无关），第二层是本阶段的受控试点（"#609 第二层 I0–I3"），第三层就是这里的 S1–S4。第三层的约定是**只登记、不动工**：现在不写代码、不在 tracker 开块、不占在制品名额，只写明什么证据出现之后才值得立项。写法同 [ROADMAP](../ROADMAP.md) 第 6 节的推迟项。

S1–S4 现在**不是例外候选**，不进 [README](README.md) 的索引表。触发条件满足后，每一项先按宪章第三条 3 写正式的例外 spec，经项目负责人确认后才能开工。其中会改变用户可见资源行为或改变已确认决定的部分，按宪章第九条 1(a)(b) 由负责人决定，各项下面分别注明。

共同的时间约束：

- **最早阶段**：C5（只读阶段的 go/no-go 检查点：优化器和执行器完成、删除 PoC 原型、TPC-H 22 条与 Go 一致，见 [VISION](../../docs/VISION.md) 附录）之后。负责人 2026-12-01 决定 PoC 不设固定的删除日期（#609 Q5），所以这里的"C5 之后"以 PoC 实际删除为准，而不是日历上的 3 月。
- **C5 之前不做的事**（四项共同）：不写代码，不引入对应的新依赖，不在 tracker 开块，不改基础设计 spec 中与它相关的已确认决定。N3（并发与算子接口）、N4（表达式求值驱动）、N5a（根节点列格式）虽已标为"阶段六可演进"（#609 B4，2026-12-01 签字），那只表示以后**可以**走例外流程修改，不表示现在可以改。
- **证据来源**：Go 一侧是 I0（Go v8.5.8 上 TPC-H 22 条的时间分布：root 算子、coprocessor、网络与解码，#702）；tidb-rs 一侧是 C5 的判据场景（#609 Q8：TPC-H、sysbench、TPCC，要求结果一致、延迟和 CPU 都低于 Go，并在内存暴涨、海量表、缓存表这几个 Go 的痛点上明显更好）。下文"C5 基准"指这组场景：TPC-H 见 `tools/weekly/tpch/`，TPCC 见 `scripts/tpcc-prepare.sh` 与 `tools/ab`，sysbench 见 `scripts/sysbench-run.sh`，混合负载见 `scripts/n3-bench.sh`。

| # | 内容 | 来源 | 开工条件（摘要） |
|---|---|---|---|
| S1 | 全局 Morsel 流水线调度器，替换重算子的 Go 式 worker 壳 | carbon 蓝图支柱一（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7299780154)）；三层草案（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7301133935)） | C5 之后；C5 基准中 tidb-rs 输给 Go 的查询，差距落在 worker 壳的调度开销上；N6（哈希聚合等的数据结构）的 HashAgg 试点证明换内核可行；有固定的多核基准机 |
| S2 | 全局内存仲裁（`MemoryArbitrator`）与统一 buffer pool（VISION 第 71 行），含缩缓存、同构页压缩落盘、`io_uring` 落盘 | 蓝图支柱二、支柱六第 3 条；三层草案 | C5 之后；内存痛点场景里 tidb-rs 仍被杀或 RSS 暴涨，而可重建的缓存占着大量内存；或落盘的编解码 / IO 成为瓶颈；负责人决定新的杀查询时机 |
| S3 | Cranelift 分层 JIT，由 A3 plan cache 的热度触发 | 蓝图支柱四；三层草案 | C5 之后；profile 证明 root 侧表达式和算子占 CPU 比例高，且 A5 SIMD 试点之后剩下的是解释开销；两种 CPU 架构的 CI |
| S4 | `Topology::NumaSteal` 多插槽亲和（含容器 / K8s 退路），以及 Arrow `StringView` / `Decimal128` 布局的端到端评估 | 蓝图支柱五、Horizon 3 第 4 条；三层草案 | C5 之后；真实多路服务器上的跨插槽扩展问题实测；Arrow 布局要有零拷贝读文件或 GPU 这类真实的使用方 |

### S1. 全局 Morsel 流水线调度器（替换 Go 式 worker 壳）

**是什么。** 现在的重算子（并行 HashAgg、并行 Sort，以后的 HashJoin）照 Go 的 goroutine + channel 结构移植，每个算子自己起 worker、自己用 channel 交接数据；讨论中把这层叫作 `GoWorkerShell`。S1 是在阶段六把这层壳换成一个全局的、固定核数的 push 式 Morsel 调度器，算子内核按批次（morsel）被调度执行，不再各自起 worker。出处是 carbon 蓝图的建议 1.2（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7299780154)，"外层追平期用 `GoWorkerShell`，阶段六直接换 `MorselPipelineDriver`"）和共识 v1.1 第三层。

**触发条件。**

- profile 证据：在 C5 基准的 TPC-H 上，tidb-rs 没有达到"延迟和 CPU 都低于 Go"的查询，主要由 root 侧重算子（HashJoin、HashAgg、Sort）构成，并且 CPU profile 把差距归到壳上（channel 收发、任务唤醒、worker 空闲等待、分区间负载不均），而不是 `*Core` 里的算法本身。另一个触发信号是 N3 第 5 节"高并发分析负载"一项（64 个会话跑 TPC-H Q1、Q9 时同时运行的点查 p99 不高于 Go，用 `scripts/n3-bench.sh` 测）不达标，并且多级反馈队列（N3 第 3.1 节第 11 条记录的升级路径）也解决不了。
- 前置事实：#609 第二层 I2（N6 HashAgg 试点：在 `HashAggCore` 后面换哈希表，负责人 2026-12-01 批准，#609 Q7）已经证明"`*Core` 后面换芯"不改行为。
- 硬件：固定的独立基准机，tidb-rs 不与 TiKV、sysbench 同机，核数要足以看出并发扩展（例如 32 核以上）。现在只有单机 playground，没有固定基准机（#609 主楼"价值证明"一节）。

**最早阶段。** C5 之后。C5 之前不做：不替换任何算子的 worker 壳；不改变并发度变量（`tidb_executor_concurrency`、`tidb_hash_join_concurrency` 等）的含义和 EXPLAIN ANALYZE 里的并发信息（这是用户可见行为，立项时按宪章第九条 1(a) 由负责人决定）；不恢复已排除的 `Executor::try_next` 双入口（#609 共识"不做"）。

**已有的切口。**

- 重算子"单线程 `*Core` + worker 壳"的写法规则：`CLAUDE.md` 第 2 节第 14 条（#609 第一层 B1）。新写的重算子从一开始就这样分，壳换掉时 `*Core` 不用重写。
- 规则落地的现状（2026-12-04 在 main 上核对）：还没有任何重算子拆出 `*Core`。HashAgg 的 worker 仍在 `crates/executor/src/aggregate/agg_hash_executor.rs`、`agg_hash_partial_worker.rs`、`agg_hash_final_worker.rs` 里，拆分是 I2 的第一步；Sort（`crates/executor/src/sortexec/`，含 `parallel_sort_worker.rs`）按共识暂不动；HashJoin（D12.6，hash join 执行器块）尚未开工，要求从开工起就按此结构写。`GoWorkerShell` 只是讨论里的名字，代码里没有这个类型。
- 运行时：`crates/runtime/src/pool.rs`（唯一的数据面 `ExecPool`、`spawn_with_recover`、两种拓扑）和 `crates/runtime/src/slice.rs`（按时间片让出的 checkpoint，P0 决定 D33 "checkpoint 的形状"）。N3 已标"阶段六可演进"，范围正是"算子的 async 接口与 worker 拓扑"（[N3 spec](N3-A1-concurrency-memory/spec.md) 开头）。
- 算子接口保持 `#[async_trait] Executor`（`crates/executor/src/internal/exec/executor.rs`）。

### S2. 全局内存仲裁与统一 buffer pool（VISION 第 71 行）

**是什么。** VISION 阶段六"tidb-server 内统一的 buffer pool：各类缓存和算子内存由一个池统一管理和分配"（[VISION](../../docs/VISION.md) 第 71 行）的落地方案：一个全局的 `MemoryArbitrator`，把 plan cache、统计信息缓存、coprocessor cache 和可落盘的算子都登记进来，内存吃紧时先缩可以重建的缓存，再挑占内存最多的算子落盘，最后才杀查询。同一项还包括落盘的两处改造：内存页与落盘页同构（整页写盘，可选快速压缩，读回不再逐列解码），以及 Linux 上 `io_uring` + `O_DIRECT` 的落盘后端。出处是 carbon 蓝图建议 2.2 和支柱六第 3 条（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7299780154)），三层草案把它推到阶段六（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7301133935) 第一节第 4 条：改变杀查询的时机）。

**触发条件。**

- profile 证据（内存）：在 C5 判据点名的"内存暴涨"场景里，tidb-rs 在已有的 A1 记账（按实际分配计账）之下仍然出现 8175（单条语句超 `tidb_mem_quota_query`）或 8176（实例超 `tidb_server_memory_limit`）被杀、或 RSS 尖峰，而同一时刻 plan cache、统计信息缓存这类可重建的缓存占着相当一部分内存。只有"可以缩的缓存"确实存在，仲裁才有收益。
- profile 证据（落盘）：落盘多的查询（大 HashAgg、大 Sort、HashJoin）里，落盘容器的编解码 CPU 或写盘等待在 profile 中占显著份额，或者落盘时脏页回写造成同机其他查询的 p99 毛刺。只有出现后一种情况才值得做 `io_uring` / `O_DIRECT`。
- 硬件：内存可控的基准机（能稳定复现内存压力，配合 `tidb_server_memory_limit`），本地 NVMe 盘用于落盘。`io_uring` 部分还要求内核开启 `io_uring`、容器的 seccomp 不屏蔽它，并且必须有不可用时退回普通文件 IO 的路径和对应测试（fable 的 F6，[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7300804557)）。
- 决定权：先缩缓存再落盘会改变"哪条 SQL 在什么时候被杀"，属于用户可见的资源行为，按宪章第九条 1(a) 由负责人决定；同构页落盘要与临时存储配额、落盘文件加密、EXPLAIN ANALYZE 的磁盘用量逐项对齐 Go（fable 的 F5，同一评论）。

**最早阶段。** C5 之后。C5 之前不做：不建全局仲裁器，不给缓存加跨模块的回收回调，不改 8175 / 8176 的触发时机和顺序；D01.10（落盘容器块）第一版的容器格式照 Go（#609 第一层 B2）；不做页池（A1 第 3.4 节把页池推到 N5 / N6 定稿时按实测决定，那是算子内部的事，与本项的全局仲裁分开）；不引入压缩或 `io_uring` 依赖。

**已有的切口。**

- A1（统一内存模型）的记账底座：`crates/memory/src/alloc.rs`（`TrackedAlloc`）、`crates/memory/src/tracker.rs`（`Tracker`，含实例级的 `ServerMemoryLimit`、`MemUsageTop1Tracker`）、`crates/memory/src/action.rs`（超限动作链 `ActionOnExceed`）。实例级的 8176 控制器在 `crates/session/src/server_memory_limit.rs`。仲裁器以后可以挂在这条动作链和实例级控制器上。
- 按字节记账的缓存：实例级 plan cache `crates/planner/src/core/plan_cache_instance.rs`（字节估算在 `plan_cache_heap_size.rs`），统计信息缓存 `crates/statistics/src/handle/cache/mod.rs`（LFU，按内存配额）。它们都还**没有**"按目标字节数回收"的接口，这个接口要在 S2 立项时设计。coprocessor cache（D07.4，属于 A3）没有移植，`crates/store/src/copr/coprocessor.rs` 中有说明。
- 列缓冲对齐：`crates/chunk/src/goslice.rs` 中 4 KiB 以上的 `Owned` 缓冲按 64 字节对齐（#609 第一层 B3，#690 已合入），以后换成页式缓冲时对齐已经满足。
- 落盘：#609 第一层 B2（D01.10 的底层落盘文件流——目录锁、CRC32、可选 `aes128-ctr`、`DiskTracker`——按 L1 独立封装，与容器格式解耦）**尚未实现**。现在 `crates/chunk/src/chunk_in_disk.rs` 只移植了不涉及 IO 的五个方法，写盘和读盘返回 `blocked-by:D01.10`（桩棘轮 `scripts/check_stub_ratchet.py` 现在计 25 处这样的桩）；算子侧的落盘代码在 `crates/executor/src/aggregate/agg_spill.rs`、`crates/executor/src/sortexec/sort_spill.rs`。B2 做完之后，同构页和 `io_uring` 只需替换容器格式和底层后端。

### S3. Cranelift 分层 JIT（由 A3 plan cache 热度触发）

**是什么。** 短查询仍走现在的解释执行（N4 的 `RpnProgram` 向量驱动）；某个缓存计划累计处理的行数越过阈值后，在后台用 Cranelift 把多步表达式融合成一个函数，或生成多列排序 / 分组的专用比较器，编好后挂到实例级 plan cache 里共享，编译失败一律退回解释执行。这是 VISION 阶段六"计划级 JIT"（编译整条执行流水线）的第一步。出处是 carbon 蓝图支柱四（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7299780154)）和共识 v1.1 第三层。

**触发条件。**

- profile 证据：沿用 VISION 给计划级 JIT 设的前提——TPC-H / ClickBench 的 profile 证明 TiDB 侧（root task）的表达式和算子占 CPU 的比例足够高。Go 一侧的数据来自 I0（#702）；tidb-rs 一侧要在 C5 基准上复测。并且 #609 第二层 I3（A5 乐观 SIMD 试点，同样以 I0 为前提）做过之后，热点里剩下的主要是解释开销：逐节点分派、中间结果列的物化。
- 使用方式证据：负载里确实有反复执行、处理行数大的缓存计划（AP 类语句）。OLTP 点查不在目标内（VISION）。
- 前置工程：#313（快路径失败退回通用驱动 + 强制比对开关）完成，编译版本才有逐批与解释版本比对的手段；#312（热循环汇编检查）可以复用来检查生成的代码。
- 硬件：x86-64 和 arm64 两种架构的 CI 和基准机（Cranelift 两个后端都要测；现在 CI 已有 `ubuntu-24.04-arm` 作业）。

**最早阶段。** C5 之后。C5 之前不做：不引入 Cranelift 或任何代码生成依赖，不新建 JIT crate，不为 JIT 抽取 C ABI 的求值环境结构（蓝图中的 `JitEvalEnv` 不在共识里），不改 N4"函数体只按 Go 逐行版写一份"的规则（`scripts/check_one_translation.py`）。

**已有的切口。**

- 编译单元：N4 的 `RpnNode` / `RpnProgram`（`crates/expression/src/eval/mod.rs`），按后序平铺、不可变、`Send + Sync`，可以直接作为 JIT 的输入。编译结果在 `RpnState` 里缓存（I1 点查优化，#686；`crates/expression/src/expression.rs`）。N4 已标"阶段六可演进"（[N4 spec](N4-expr-eval/spec.md) 开头）。
- 挂载点：实例级 plan cache（A3，`crates/planner/src/core/plan_cache_instance.rs`）里的计划是不可变的 `Arc<PlanCacheValue>`，可以在实例内共享编译结果。每个条目现在只记 `last_used`，**没有**命中次数或累计行数的计数，触发 JIT 用的热度信号尚不存在，要在 S3 立项时补。
- 不依赖 JIT 的配套 #311–#314（分配 lint、热循环汇编检查、快路径退回与比对开关、表达式框架的类型层扩展）都还是 open 状态。

### S4. `Topology::NumaSteal` 多插槽亲和，及 Arrow `StringView` / `Decimal128` 端到端评估

**是什么。** 两件事放在一项里，因为都需要现在没有的硬件或使用方。一是新的运行时拓扑 `NumaSteal`：按 NUMA 节点（或共享 L3 的 CCD 组）各建一个绑核的运行时，域内 work stealing、跨域不偷，每个域有自己的 TiKV 连接流和内存分配区域（carbon 蓝图支柱五）。二是评估把根节点的列格式改成 Arrow 的 `StringView`（4 字节前缀内联）和 `Decimal128`（定点整数），为零拷贝读 Parquet / 湖仓、GPU 做准备（蓝图 Horizon 3 第 4 条）。出处见 [蓝图评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7299780154)；三层草案（[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7301133935) 第一节第 2 条）接受了 fable 的意见，只读阶段不写新拓扑。

**触发条件。**

- NUMA 的 profile 证据：在真实多路服务器上，C5 基准（sysbench 点查和 TPC-H 并发）的吞吐从单插槽扩到多插槽时明显不线性，而 profile（例如 `perf c2c`、远端内存访问计数）把损失归到跨节点访问：`Arc` 引用计数的缓存行乒乓、跨节点的 gRPC 任务唤醒、远端内存分配。M4 Mac mini 上"核数少反而快"的现象不算证据：那台机器没有 NUMA（fable 的 F2，[评论](https://github.com/dulao5/tidb-rs/issues/609#issuecomment-7300804557)）。
- NUMA 的硬件：至少两路（两个 NUMA 节点）的真实服务器；另要一套容器 / K8s 环境（CPU limit、拓扑被屏蔽、不允许绑核），验证拿不到拓扑时退回现有的 `Steal` 拓扑（fable 的 F6，同一评论）。
- Arrow 的证据：root 侧的字符串比较、十进制运算在 C5 基准的 profile 中占显著份额（`MyDecimal` 是 40 字节结构体，字符串是 offsets + bytes）；并且有真实的使用方需要 Arrow 布局，例如像 DuckDB 那样直接读文件（#173）或 GPU（#172）。评估必须把代价算进去：N5a 沿用 Go Chunk 是为了零拷贝解码 TiKV 返回的 chunk 编码，换布局会丢掉主数据源上的零拷贝（fable 评论第二节的表）。
- 决定权：`NumaSteal` 改变 P0 决定 D32（一个数据面 `ExecPool` 加一个独立的控制面运行时，语句不交接），Arrow 布局改变 N5a 和 P0 决定 D24（1 字节对齐的小端视图，不为对齐复制），都是改变已确认的决定，按宪章第九条 1(b) 由负责人决定。

**最早阶段。** C5 之后。C5 之前不做：只读阶段不新增运行时拓扑（#609 共识"不做"）；不改 N5a 的列布局；`Steal` 和 `NoSteal` 两种拓扑继续都过测试（N3 第 5 节"两种拓扑"），保证代码不依赖线程局部状态。

**已有的切口。**

- 拓扑枚举与双拓扑测试：`crates/runtime/src/pool.rs` 的 `Topology { Steal, NoSteal }`，文件头规定所有代码必须 `Send`、不依赖线程局部状态，测试在 `crates/runtime/tests/runtime.rs`。`NoSteal` 已经是"连接及其派生任务固定在一个线程上"，是按域固定的雏形；`NumaSteal` 在代码中不存在。控制面运行时在 `crates/runtime/src/control.rs`。架构审核 issue 是 #171（NUMA 与 64 核以上大机型，本里程碑留设计余地）。
- 列格式：N5a 已标"阶段六可演进"，并注明与 TiKV chunk 零拷贝解码的绑定（[N5a spec](N5a-chunk/spec.md) 开头）。列缓冲在 `crates/chunk/src/goslice.rs`（`Shared` 是借用 TiKV 响应的零拷贝视图，`Owned` 是自有缓冲，4 KiB 以上 64 字节对齐，#609 第一层 B3）和 `crates/chunk/src/column.rs`；十进制是 `crates/types/src/mydecimal.rs`。代码中没有任何 Arrow 类型。

### 编号说明（本节）

- S1–S4：#609 共识第三层的四项重型改造，即本节各条。
- #609 第一层 B1–B4：现在就埋的基底。B1 重算子单线程 `*Core` + worker 壳；B2 D01.10 的底层落盘文件流独立封装；B3 `GoSlice` 的 `Owned` 缓冲 4 KiB 以上 64 字节对齐；B4 N3、N4、N5a 标为"阶段六可演进"。与"来源一"的特性例外 B1–B7 不是一回事。
- #609 第二层 I0–I3：本阶段的受控试点。I0 Go 上 TPC-H 的时间分布（#702）；I1 点查分配削减（#686）；I2 N6 HashAgg 试点；I3 A5 乐观 SIMD 试点。
- C5：只读阶段的 go/no-go 检查点（VISION 附录）。D01.10：落盘容器块。D12.6：hash join 执行器块。D07.4：coprocessor cache 块。D32、D33、D24：[P0 决定清单](P0-decisions.md)中的运行时拓扑、checkpoint 形状、非对齐数据三条决定。
