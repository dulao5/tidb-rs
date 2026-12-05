# VS-Join：多表连接纵向切片计划

状态：规划草案（2026-12-05，待评审；只写 spec，无实现代码）。§9.1 两项已由负责人于 2026-12-05 批复（均选 A）。类型：跨块的纵向切片排期、集成与收口计划，不是新的功能块，也不是例外。承接 [VS2 计划](../VS2-sysbench-readonly/plan.md) §7.2 命名的后续切片 `VS-Join`，依据 #702（I0：Go v8.5.8 TPC-H SF1 时间拆分）与 #609 / #612 的 C5 准则。

相关：[ROADMAP](../ROADMAP.md)、[宪章](../../CONSTITUTION.md)（第四条 3 边界桩、第七条 4 端到端不退化、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 12 日志对齐、13 原型冻结、14 重算子核壳分离、15 在途上限与切片收口）、[D09.3 join 构建 spec](../D09.3-join-build/spec.md)（§3.8 最小块序列）、[VS2 计划](../VS2-sysbench-readonly/plan.md)、[实例级计划缓存 spec（A3）](../exceptions/A3-plan-cache/spec.md)、[并发与内存记账 spec（N3 / A1）](../exceptions/N3-A1-concurrency-memory/spec.md)、[计划树表示 spec（N1）](../exceptions/N1-plan-representation/spec.md)。

函数级清单：[functions.tsv](functions.tsv)（1,228 行：747 个本切片待移植 Go 函数、18,978 行 Go 函数体；481 个有意不做的函数以 `X:<原因>` 标注、10,536 行）。由 tracker `data/func_blocks.tsv` × `data/go_funcs.tsv` 与 tidb-rs `main`（`0918291e`）的 `//! go-file:` / `// go:` 标注逐行核对生成，方法同 VS2 计划 §3。任务列表：[tasks.md](tasks.md)。

引用：Go TiDB `v8.5.8`（`8b857efa2`）。下文标 **[实测]** 的数字来自 #702 在 Go v8.5.8 上的 `EXPLAIN ANALYZE`；2026-12-05 在本地补丁 TiKV 集群（TPC-H SF1、TPC-C W=1，`ANALYZE` 后）用 Go v8.5.8 `EXPLAIN FORMAT='brief'` 逐条确认的标 **[实测]**，原文见 [plans/](plans/)（VSJ-00，已完成）。

---

## 0. 结论先行

1. **为什么先做 join**：#702 实测 TPC-H SF1 的 22 条查询中，TiDB 根算子 CPU 的 **65.1% 在 `HashJoin`**（`HashAgg` 31.9%，由 Lucky 的 N6 HashAgg 试点 spec 另行承接）。连接是 TPC-H 与 TPC-C 读路径上最大的缺口：`main` 上目前**没有任何物理 join 算子、join 重排或 join 执行器**（D12.6 0/393，D12.7 3/92，D12.8 0/12），路由器 `precheck.rs` 见到 `JOIN` 一律回退原型。
2. **切片目标（分两期，每期一个独立验收门槛）**：
   - **第一期（VS-Join-1）**：TPC-C 读查询中的连接与批量点查（NewOrder 的 `customer ⋈ warehouse`、`item` / `stock` 的 `IN (...)` 批量点查、Stock-Level 无 hint 版），以及 TPC-H **Q3**（三表 `HashJoin` + `IndexJoin` + TopN，#702 实测计划）在 `--new-stack=strict` 下 100% 走新栈：`tools/ab` 0 mismatch、0 unsupported（1235）、0 panic；`ANALYZE` 后 `EXPLAIN` 与 Go 逐行一致；Q3 与 TPC-C 读事务的延迟与 TiDB CPU ≤ 1.0× Go。
   - **第二期（VS-Join-2）**：补齐目标查询用到的表达式函数（`LIKE`、`EXTRACT`、`DATE_ADD/SUB`、`CASE`、`IN`）、派生表路由解锁与 `MergeJoin` 执行器，覆盖 TPC-H **Q5、Q7、Q8、Q9、Q10、Q12、Q14、Q19**（均无子查询）；`TIDB_INLJ` 等 join hint 在解析器 hint 语法（D02.2）就绪后接上，使 Stock-Level 带 hint 版走新栈。
   - **不在本切片**：子查询改写成的 semi / anti / outer join（Q2、Q11、Q17、Q18、Q21）。它们与已命名的 `VS-Subquery` 切片完全重叠，**建议由 `VS-Subquery` 紧接本切片承接**（§9.1 决定 1）。
3. **工作量**：第一期 8 个工作项（VSJ-01..07，VSJ-05 分 05a / 05b）共 **510 个函数 / 12,771 行 Go**；第二期 **171 个函数 / 4,485 行**；推给 `VS-Subquery` 的 66 个函数 / 1.7k 行。比 VS2（453 个函数 / 10.5k 行）大，主要量在 HashJoin v1 执行器（VSJ-04，140 个函数）与 IndexJoin 计划 + 执行器（VSJ-05，144 个函数），这两项按规则 14 拆成同步 `*Core` + worker 外壳。
4. **三个关键技术事实（已对 v8.5.8 源码核对）**：
   - **join 重排默认走新框架**：`tidb_opt_enable_advanced_join_reorder` 默认 `ON`（`sessionctx/variable/tidb_vars.go:1455`），`JoinReOrderSolver.Optimize` 直接进 `joinorder.Optimize`（`planner/core/rule_join_reorder.go:281-285`，冲突检测 + 贪心）。D09.3 spec §3.8 设想的旧贪心 / DP 路径只在变量为 `OFF` 时走。本切片移植新框架，旧路径留 `blocked` 桩（§9.2）。
   - **hash join 默认 v1**：`tidb_hash_join_version` 默认 `legacy`（`tidb_vars.go:1675`）。本切片移植 v1；v2（`optimized`）留 `blocked` 桩，转命名切片 `VS-HashJoinV2`。
   - **落盘**：v1 在 `tidb_enable_tmp_storage_on_oom=ON`（默认）时给行容器挂落盘动作。#702 实测 22 条查询峰值内存最大 336.7 MiB（Q18），**全部 0 字节落盘**（默认 `tidb_mem_quota_query` 1 GiB）。本切片只移植行容器的内存部分，落盘归 `VS-Spill`；超额时的行为差异见 §9.1 决定 2。
5. **负责人决定（§9.1，已批复）**：子查询 join 交给 `VS-Subquery`；落盘移植前超额时报 Go 的 8175 并登记裁定。其余均为维护者已定（§9.2）。

---

## 1. 范围

### 1.1 目标查询形态

查询原文：TPC-H 取自 `tools/weekly/tpch/queries.sql`（go-tpc 原文），TPC-C 取自 `tools/ab/src/tpcc.rs`。

| 查询 | Go v8.5.8 的 join 形态 | 期 | 额外需要 |
|---|---|---|---|
| TPC-C NewOrder `customer, warehouse` | 两边都是 `Point_Get`，`HashJoin` CARTESIAN inner join [实测] | 1 | — |
| TPC-C NewOrder `item` / `stock` `IN (...)`；ab Delivery 批量变体 | `Batch_Point_Get` [实测] | 1 | 快速计划路径不需要 `IN` 函数类；一般路径需要（第二期） |
| TPC-C Stock-Level（无 hint 版，ab `SQL_SL_STOCK_COUNT_NOHINT`） | `IndexJoin`（内侧 TableReader + Selection 下推），上面 `HashAgg` [实测] | 1 | `COUNT(DISTINCT …)`：`main` 已有（D12.4 `CountOriginalWithDistinct`；VS2 已在路由器放开 `DISTINCT`），走 HashAgg 单线程路径 |
| TPC-C Stock-Level（go-tpc 原样，带 `/*+ TIDB_INLJ(order_line,stock) */`） | `IndexJoin` | 2 | hint 语法（D02.2） |
| TPC-H Q3 | `HashJoin` + `IndexJoin` + TopN [实测] | 1 | — |
| TPC-H Q5 | 6 表 `HashJoin`（含环）[实测] | 2 | `DATE_ADD` |
| TPC-H Q7 / Q8 / Q9 | 派生表内 6–8 表 `HashJoin`；Q8 另有一个 `IndexHashJoin` [实测] | 2 | `EXTRACT`、`CASE`、`LIKE`，派生表路由 |
| TPC-H Q10 | 4 表 `HashJoin` + `IndexJoin` + TopN [实测] | 2 | `DATE_ADD` |
| TPC-H Q12 | 2 表 **`MergeJoin`** [实测] | 2 | `IN` 列表、`CASE`、`DATE_ADD` |
| TPC-H Q14 / Q19 | 2 表 `HashJoin` [实测] | 2 | `CASE`、`LIKE`、`DATE_ADD`、`IN` 列表 |
| TPC-H Q2 / Q11 / Q17 / Q18 / Q21 | 子查询去关联后的 join | `VS-Subquery` | 子查询改写（D09.2 / D09.6）、Apply |

### 1.2 不在本切片（边界桩，严格模式报 1235 或由后续命名切片承接）

| 内容 | 去向 | 理由 |
|---|---|---|
| hash join v2（`tidb_hash_join_version=optimized`，246 个函数） | `VS-HashJoinV2` | 非默认；builder 中对 `UseHashJoinV2` 留 `blocked` 桩 |
| 旧 join 重排（`tidb_opt_enable_advanced_join_reorder=OFF`，56 个函数）与重排 DP（`tidb_opt_join_reorder_threshold>0`） | `VS-JoinReorder-Alt` | 非默认；默认阈值 0 不走 DP |
| IndexMergeJoin 执行器（22 个函数） | `VS-JoinReorder-Alt` 同批 | 默认 `tidb_enable_index_merge_join=OFF`，只有 `INL_MERGE_JOIN` hint 会选；**计划侧照移植**（候选集与 EXPLAIN 要与 Go 一致） |
| 行容器落盘、hash join v1 建表侧落盘动作（31 个函数） | `VS-Spill` | §9.1 决定 2 |
| LeftOuterSemi / AntiLeftOuterSemi、null-aware anti join（`NOT IN`）、Apply 执行器、量化比较子查询 | `VS-Subquery` | 目标查询的第一、二期不用 |
| `UNION ALL` 上的聚合下推、D09.3 第 D 部分 | `VS-SetOp-CTE` | 同 VS2 §7.2 |
| TiFlash / MPP join（16 个函数） | DEF.MPP | 只读节点不连 TiFlash 计算 |
| 写路径（点查 UPDATE/DELETE 快速计划、脏事务 UnionScan、加锁读） | X | 只读节点 |

---

## 2. 当前已就绪的基础（`main` 实测盘点）

| 内容 | 位置 | 来源 |
|---|---|---|
| D09.3 第 A 部分：`buildJoin`（inner/left/right/cross、ON/USING/NATURAL、`FullSchema`）、`LogicalJoin` 基本方法与 join hint 偏好 | `crates/planner/src/logicalop/logical_join.rs`、`crates/planner/src/core/logical_plan_builder.rs` | #546（issue #522）；D09.3 共 73 个函数，已移植 35 |
| `util/null_misc.go`（`IsNullRejected` 等） | `crates/planner/src/util/null_misc.rs` | 随 #546 |
| `LogicalJoin.{PreparePossibleProperties,ExtractColGroups,ExtractCorrelatedCols}` | `logical_join.rs` | 已移植 |
| 代价 v2 的 hash build / probe 公式 | `crates/planner/src/core/plan_cost_ver2.rs` | VS2-02（#645） |
| D09.9 第 1 部分中 join 资格检查 | `crates/planner/src/core/rule_aggregation_push_down.rs` | VS2-01；跨 join 下推仍是 `blocked-by:D09.3` 桩 |
| `codec.HashChunkSelected` / `HashChunkRow` / `EqualChunkRow`（D01.8）、`chunk.List`、`iterator4RowContainer`（D01.7）、`dataReaderBuilder` 基础（D12.7-2C，#465） | `crates/codec`、`crates/chunk/src/iterator.rs`、`crates/executor/src/builder.rs` | 已移植 |
| 相关会话变量（`tidb_opt_enable_advanced_join_reorder`、`tidb_hash_join_version`、`tidb_opt_join_reorder_threshold`、`tidb_enable_index_merge_join` 等） | `crates/sessionctx/src/variable/` | 已有，默认值与 Go 一致 |
| **没有**的部分 | — | 物理 join 算子与枚举 / 代价 / `ResolveIndices` / EXPLAIN、join 重排、全部 join 执行器、`chunk.RowContainer`（D01.10，0/48）、BatchPointGet 计划与执行器 |

---

## 3. 需要的 Go 函数（按工作项，来源 [functions.tsv](functions.tsv)）

| 工作项 | 内容 | 块 | 函数 | Go 行 | 期 |
|---|---|---|--:|--:|---|
| VSJ-01 | join 的逻辑优化方法（D09.3 第 B 部分）：`LogicalJoin.{PredicatePushDown,ConstantPropagation,ConvertOuterToInnerJoin,PruneColumns,PushDownTopN,DeriveStats}`、`updateEQCond`、`simplifyOuterJoin`、`rule_outer_to_inner_join.go`、`constraint/exprs.go`、`EstimateFullJoinRowCount` | D09.3、D09.7、D09.8、D09.11、D10.2、D10.6 | 24 | 845 | 1 |
| VSJ-02 | join 重排新框架（`joinorder/` 冲突检测 + 贪心）、`JoinReOrderSolver.{Name,Optimize}`、`OuterJoinEliminator`、`intset`；跨 join 聚合下推（D09.9 第 2 部分，VS2 §7.3 移交） | D09.10、D09.9、D00.3 | 112 | 2,457 | 1 |
| VSJ-03 | 物理 `HashJoin` / `MergeJoin` 计划：定义、`Attach2Task`、`exhaustPhysicalPlans4LogicalJoin`、`getHashJoins`、`GetMergeJoin`、代价 v2、`ResolveIndices`、D09.3 第 E 部分 | D09.0、D09.3、D10.1、D10.3、D10.5、D10.9 | 40 | 1,016 | 1 |
| VSJ-04 | HashJoin v1 执行器：`HashJoinCore`（同步）+ worker 外壳；`joiner.go`（inner / left / right outer / semi / anti-semi）、`hash_table_v1.go`、`concurrent_map.go`、`buildHashJoin`、行容器内存部分（D01.10）、`ConcurrentBitmap`、运行时统计 | D12.6、D01.10、D00.3 | 140 | 2,478 | 1 |
| VSJ-05a / 05b | IndexJoin / IndexHashJoin 计划（05a，69 个函数）+ 执行器（05b，75 个函数）：`index_join_path.go`、`tryToGetIndexJoin`、`constructIndex*`、代价、`index_lookup_join.go`、`index_lookup_hash_join.go`、`dataReaderBuilder.*ForIndexJoin`、`buildRangesForIndexJoin`、`mvmap`；IndexMergeJoin 只做计划侧 | D12.7、D10.1、D10.2、D10.3、D10.5、D10.9、D09.0、D00.3 | 144 | 4,471 | 1 |
| VSJ-06 | BatchPointGet：`tryWhereIn2BatchPointGet`、`convertToBatchPointGet`、`BatchPointGetPlan` 方法与代价、`BatchPointGetExec`、`buildBatchPointGet` | D10.8、D10.2、D10.5、D09.0、D12.1 | 34 | 1,220 | 1 |
| VSJ-07 | join 与 BatchPointGet 的 EXPLAIN：`PhysicalHashJoin` / `IndexJoin` / `IndexMergeJoin` / `MergeJoin` 的 `ExplainInfo` 等、`BatchPointGetPlan` 的 `ExplainInfo` / `OperatorInfo` / `AccessObject` | D09.3、D10.8、D10.9 | 16 | 284 | 1 |
| VSJ-10 | 目标查询用到的表达式函数：`LIKE`（D08.6）、`EXTRACT`、`DATE_ADD/SUB` 全族（D08.7）、`CASE`、`IN`（D08.9） | D08.6、D08.7、D08.9 | 152 | 4,003 | 2 |
| VSJ-11 | `MergeJoin` 执行器（Q12 实测选中） | D12.8 | 12 | 395 | 2 |
| VSJ-09 | join hint 告警：`CollectUnmatchedHintWarnings` 等、`popTableHints` | D13.3 | 7 | 87 | 2（等 D02.2） |
| VSJ-08 | 子查询改写成的 join：`handleExistSubquery` / `handleInSubquery` / `handleScalarSubquery`、D09.3 第 C 部分、`rule_decorrelate.go`、`MaxOneRow` | D09.2、D09.3、D09.6 等 | 66 | 1,722 | 推荐移交 `VS-Subquery` |
| **合计** | | | **747** | **18,978** | |

第一期 VSJ-01..07 合计 510 个函数、12,771 行；第二期 VSJ-09..11 合计 171 个函数、4,485 行。

---

## 4. 实施顺序与关键技术设计

### 4.0 VSJ-00：开工前的集群确认（2026-12-05 已完成，结果见 [plans/](plans/)）

在本地补丁 TiKV 集群上（`scripts/playground.sh`），对 TPC-C 读查询与 TPC-H Q3、Q5、Q7、Q8、Q9、Q10、Q12、Q14、Q19 跑 Go v8.5.8 的 `EXPLAIN`（`ANALYZE TABLE` 之后），把实际算子树存进 `specs/VS-Join/plans/`。用途：确认 §1.1 中标 [推断] 的选择（特别是 TPC-C NewOrder 的 CARTESIAN join 与 Stock-Level 无 hint 版），作为 VSJ-07 与验收的基准。结果：第一期查询都没有选中 `MergeJoin`（只有 Q12 选中），VSJ-11 留在第二期；Stock-Level 无 hint 版与带 hint 版选中同一个 `IndexJoin` 计划；Q8 用到 `IndexHashJoin`（VSJ-05b 已覆盖）。

### 4.1 依赖拓扑

```
VSJ-01 ──► VSJ-02 ──► VSJ-03 + VSJ-05（计划部分）──► VSJ-04 ──► VSJ-05（执行器部分）──► VSJ-07 ──► 第一期验收
VSJ-06（BatchPointGet，独立）─────────────────────────────────────────────────────────────┘
VSJ-10（表达式，第二期；等 VSJ-03/05a/06 合入后才开工，见 §7.1）、VSJ-11（MergeJoin 执行器，依赖 VSJ-04 的 joiner）、VSJ-09（等 D02.2）
```

两条规则分开写：

- **规则 a（规划器侧，index join 的边界；2026-12-05 由 VSJ-03 修改，见 `specs/D10.3-physical-join/spec.md` §4.4）**：VSJ-03 删除 `logical_join.rs` 的整函数桩，把边界收窄到 `tryToGetIndexJoin`：能从 Go 代码证明它返回 `(nil, false)` 且不告警时照 Go 返回空，否则返回 `blocked-by:D10.3`。`exhaustPhysicalPlans4LogicalJoin` 对每个非 NAAJ join 都调用 `tryToGetIndexJoin`（`exhaust_physical_plans.go:2186-2199`），所以可能有 index join 候选的 join 仍停在桩上，候选集不会静默变少。VSJ-05a 移植 `tryToGetIndexJoin` 时删除这个判断与桩。
- **规则 b（路由器侧，执行的时点）**：`precheck.rs` 只在 **VSJ-07** 放开 `JOIN`，此时 VSJ-04、VSJ-05b、VSJ-06 都已合入。在此之前，每合入一项，join 语句都在新栈的下一个 `blocked`（1235）处停下、由路由器回退原型（同 D09.3 spec §3.8），新栈不执行任何 join。

### 4.2 join 重排（VSJ-02）

- 移植 `pkg/planner/core/joinorder/`（冲突检测 `conflict_detector.go`、贪心 `join_order.go`）。`greedyConnectJoinNodes` 在边没用完时放弃重排并打 Warn 日志（`join_order.go:601-617`），日志按规则 12 逐字对齐，并用 govec 覆盖这一分支。
- `JoinReOrderSolver.Optimize` 中 `TiDBOptEnableAdvancedJoinReorder == false` 的分支返回 `blocked`（不得静默走新框架）；`tidb_opt_join_reorder_threshold > 0` 进入 DP 时同样返回 `blocked`。
- govec 新领域 `joinreorder`（放弃重排的分支在 Go 的 `intest.InTest` 下改为报错 `got remaining edges during join reorder`（`join_order.go:615-617`），生成这一分支的向量时关闭 intest，记录生产路径的回退行为；Rust 只移植非测试分支）：覆盖 2–8 表的 inner join 链 / 星形 / 带环（Q5 的 `c_nationkey = s_nationkey`）、外连接阻断重排、`STRAIGHT_JOIN`、`LEADING` hint 的计划结果（hint 的语法待 D02.2，向量中用已解析的 hint 结构喂入）。

### 4.3 物理 join 计划（VSJ-03 + VSJ-05 计划部分）

- 候选集照 Go：hash join 两个方向、merge join、index join / index hash join / index merge join 三种内侧，按 `filterIndexJoinBySessionVars` 与 hint 偏好过滤；候选不能少，否则 EXPLAIN 与 Go 不同。
- `tidb_enable_inl_join_inner_multi_pattern=ON`（默认）允许 index join 内侧是 Selection / Projection / Agg（`constructIndexJoinInnerSideTaskWithAggCheck`），执行器侧 `buildExecutorForIndexJoinInternal` 也要支持这些形状。
- **实例级计划缓存（A3）**：join 的 `CloneForPlanCache`（生成代码）按 A3 先例不移植，只在 `physical_plans.rs` 加"能否缓存"判定 glue（同 `PhysicalTableReader`，A3 spec §3.3）。TPC-C 走预处理语句，验收要覆盖 join 计划命中缓存与 `last_plan_from_cache` 与 Go 一致；`plan_cache_rebuild.rs` 中 index join 内侧区间的 `update_range` 桩由 VSJ-05 删除。
- govec：`physops` / `findbest` / `costver2` / `postprocess` 新增 join 用例（两表等值、CARTESIAN、外连接两侧、带 other condition、index join 内侧多形态），对照 Go 的物理计划与代价逐项一致。

### 4.4 HashJoin v1 执行器（VSJ-04，规则 14）

- **`HashJoinCore`（同步、单线程，L1 带 `// go:` 标注）**：建表（`hashRowContainer` 插入、`UseOuterToBuild` 时的 `ConcurrentBitmap` 记匹配）、探测（`join2Chunk` / `joinMatchedProbeSideRow2Chunk*` 的逐行状态机）、`joiner.go` 中五种连接类型（inner、left outer、right outer、semi、anti semi）的 `tryToMatch*` / `onMissMatch`；LeftOuterSemi / AntiLeftOuterSemi 与 null-aware 变体归 `VS-Subquery`，`newJoiner` 对它们返回 `blocked`。Core 只处理"给定一块输入、产出一块输出"，不持有 channel，不 spawn 任务。
- **worker 外壳**：保留 Go 的结构——探测侧取数 goroutine、`tidb_hash_join_concurrency`（默认继承 `tidb_executor_concurrency=5`）个探测 worker、建表 worker，以及它们之间的 channel 与关闭顺序，映射到 N3 的 ExecPool 任务。错误、取消、`Close` 的顺序与 Go 的 `defer` 一致（规则 8，drop guard + 测试覆盖出错与提前返回路径）。
- **行容器**：移植 `chunk.RowContainer` 的内存部分（19 个函数）。落盘动作不注册（§9.1 决定 2），注册点留 `blocked` 桩并在 tracker 登记。
- **内存记账（A1）**：哈希表、行容器按 `TrackedAlloc` 记到语句 tracker 树，`tidb_mem_quota_query` 超额时触发的动作链与 Go 一致（除落盘一环）。
- **结果顺序**：无 `ORDER BY` 时多 worker 的输出顺序与 Go 可能不同；`tools/ab` 已按无序集合比较（weekly README 对 Q3/Q10/Q18 并列排序有处理）。
- **为 N6 留路**：Core 的接口设计成能在同一二进制中替换为新内核做逐批对照（同 N6 HashAgg 试点的双内核方法），但本切片只实现 Go 忠实的 v1 Core。

### 4.5 IndexJoin / IndexHashJoin 执行器（VSJ-05 执行器部分，规则 14）

- `IndexLookUpJoin`（保序）与 `IndexHashJoin`（`keepOuterOrder` 有序 / 无序两种结果模式）各拆为同步 Core（外侧批构造 lookup key、内侧结果与外侧批的匹配）+ 外壳（outer worker / inner worker 与 channel）。
- 内侧读取经 `dataReaderBuilder.buildExecutorForIndexJoin*` 构造 TableReader / IndexReader / IndexLookUp，区间由 `buildRangesForIndexJoin` / `buildKvRangesForIndexJoin` 生成。

### 4.6 BatchPointGet（VSJ-06）

- 快速计划 `tryWhereIn2BatchPointGet` 与一般路径 `convertToBatchPointGet` 都移植；一般路径在 `IN` 函数类（VSJ-10）就绪前，在 `IN` 表达式处停在既有的 `blocked`，不影响快速计划。
- 执行器 `BatchPointGetExec` 走 store driver 的 `BatchGet`（D07.1 已完成），分区表与缓存表仍留桩（D06.4）。

### 4.7 路由器解锁（`crates/poc/session/src/router/precheck.rs`）

原型冻结（规则 13），只改路由判定，同 VS2-09 的先例：

| 位置 | 现在的限制 | 何时放开 |
|---|---|---|
| `single_table()` 行 85-88 | `FROM` 有 `right` 即 `Err("join")` | VSJ-07（§4.1 规则 b） |
| 行 94、100 | 派生表 `Err("derived table")` | VSJ-12 第一部分（已放开：派生表的 `SELECT` 与语句本身走同一套检查，派生集合运算仍拒绝；Q7/Q8/Q9 由此走新栈） |
| 行 143-147 | 函数不在 `PORTED_FUNCTION_CLASSES` | VSJ-10 逐个函数类加入 |
| `Walker::expr` 行 130、151 | 子查询 | `VS-Subquery` |

---

## 5. 每步替换的 PoC 部件（规则 13）

| 工作项 | PoC replaced |
|---|---|
| VSJ-01..03、05 计划部分、06 计划部分、07、10 | none（PoC 没有对应部件；语句仍在新栈 `blocked` 后回退） |
| VSJ-07（路由器放开 `JOIN`） | 原型中的多表 join 执行路径（`crates/poc` 的 join 相关执行与 `crates/sql` 的多表计划；PR 中逐个列出文件，删除时机写明） |
| VSJ-06 + 路由器 | 原型的 `IN (...)` 批量点查路径 |

---

## 6. 验收标准

### 6.1 每个工作项合入前

- 所含函数 `scripts/converge.py --block <块> --part specs/VS-Join/functions.tsv --item <工作项>` 达到 100%；
- govec：VSJ-01/02/03/05/06/07 的计划结果、代价、EXPLAIN 文本与 Go 逐项一致（amd64 + arm64）；
- 执行器（VSJ-04/05/11）：Core 单元测试覆盖五种连接类型（§4.4）、空表、全 NULL 键、重复键、`UseOuterToBuild`、内存超额；外壳测试覆盖出错、取消与 `Close` 顺序（drop guard）；
- 边界桩全部登记 `stubs.tsv`，桩棘轮按规则更新；CI 全绿；PR 正文含 `PoC replaced:` 与（如触及）`External contract`；
- Lucky（或 Lydia）在最新 head 上 Approve；新语句从回退变为新栈执行的 PR，合并前由维护者跑 `tools/ab` 并贴结果。

### 6.2 第一期验收（VS-Join-1）

1. `tools/ab tpcc`（文本 + 预处理，`--plan-cache` 开与关）`strict`：NewOrder 的 join 与批量点查、Stock-Level 无 hint 版、Delivery 批量读 **0 mismatch、0 1235、0 panic**；
2. TPC-H Q3（SF1，`tools/weekly` tpch 套件）`strict`：结果与 Go 一致；`ANALYZE` 后 `EXPLAIN` / `EXPLAIN FORMAT='brief'` 与 Go 逐行一致。`operator info` 中的 `stats:partial[...]` 取决于实例已加载哪些列的统计（D11.2 同步 / 异步加载），所以比较前固定预热步骤：两边先各执行一次被比较的查询（让所需列的统计加载完），且两边 `tidb_stats_load_sync_wait` 取同一值；预热后连同 `stats:` 标注一起逐行比较。预热后仍不一致即为差异，不做屏蔽；
3. 性能（C5，#609 Q8）：Q3 的墙钟延迟与 TiDB CPU ≤ 1.0× Go；TPC-C 读事务的 p95 与每事务 CPU ≤ 1.0× Go；峰值内存不高于 Go。比较时两边都关闭 coprocessor cache（Go 设 `copr-cache.capacity-mb = 0`；tidb-rs 尚未移植该缓存），开缓存的数字照常报告、不作门槛；默认配置（开缓存）下的 C5 在 coprocessor cache 移植（#791）完成后再验（负责人 2026-12-05 决定；依据 #787：Q3 与 Go 的差距全部来自 Go 的 coprocessor cache，关缓存后为 1.01×）；
4. 周构建默认模式不退化（宪章第七条 4）。

### 6.3 第二期验收（VS-Join-2）

Q5、Q7、Q8、Q9、Q10、Q12、Q14、Q19 同 6.2 第 2、3 条；Stock-Level 带 hint 版在 D02.2 就绪后同 6.2 第 1 条。Q9（#702 实测 HashJoin 4.2 s、209.6 MiB）是性能门槛的重点。

---

## 7. 在途上限与收口（规则 15）

### 7.1 在途块的控制

- 口径：tracker `wip_open_blocks`（`block_parts.tsv` 中仍有未完成部分的块），当前为 **2**（D06.5、D12.12）。
- 本切片触及 27 个块，若一次登记全部部分会超过 15。做法：**每个工作项开工时才在 tracker 登记它的部分，合入即完成**；开工前检查"当前在途 + 本项新增 ≤ 15"，超出就等前一项合入。第一期主线（VSJ-01 → 02 → 03/05a → 04 → 05b → 07）基本串行，并行的只有 VSJ-06；VSJ-03、05a、06 同时在途时本切片约 11 个块（D09.0、D09.3、D10.1、D10.2、D10.3、D10.5、D10.9、D12.7、D00.3、D10.8、D12.1）。
- **算上切片外的在途项**：现有 2 个，加 N6 HashAgg 试点（负责人决定 Q7，占 1 个，#716），峰值为 2 + 11 + 1 = **14**。因此 **VSJ-10（新开 D08.6、D08.7、D08.9 三个块）在 VSJ-03、05a、06 全部合入之前不开工**，否则是 17，超过 15。VSJ-10 开工时主线在 VSJ-04 / 05b（D12.6、D01.10、D00.3、D12.7），合计约 2 + 4 + 1 + 3 = 10。Duet 的 VSJ-10 issue（#712–#714）照此写明开工条件。
- #707 对 D09.7、D09.11 的收口：两块剩余的 join 相关函数（各 2 个，见 functions.tsv）指派给 `VS-Join`，由 VSJ-01 移植；这不会重开这两个块。

### 7.2 后续命名切片（承接本切片不做的函数）

| 命名切片 | 范围 |
|---|---|
| `VS-Subquery`（VS2 已命名，扩充） | VSJ-08 全部 66 个函数（§9.1 决定 1），加上 LeftOuterSemi / NAAJ / Apply 执行器 / 量化比较 |
| `VS-HashJoinV2`（新） | hash join v2 全部 246 个函数 |
| `VS-JoinReorder-Alt`（新） | 旧 join 重排 56 个函数、重排 DP、IndexMergeJoin 执行器 22 个函数、`tidb_opt_enable_alternative_logical_plans` 的相关轮次 |
| `VS-Spill`（VS2 已命名，扩充） | 行容器落盘、排序行容器、hash join v1 建表侧落盘动作 |

### 7.3 期末收口

每期结束时逐块核销：触及的块要么写入 `blocks_done.tsv`，要么把剩余函数指派到上表的命名切片或已有块。预计第一期结束可关闭 D09.10（剩余只有旧重排与 DP）、D12.6（剩余只有 v2 与落盘）、D12.7（剩余只有 IndexMergeJoin 执行器）。

---

## 8. 风险与缓解

| 风险 | 缓解 |
|---|---|
| join 重排新框架较新，边界分支多（放弃重排、外连接阻断、hint） | VSJ-02 的 govec 领域专门覆盖；日志逐字对齐 |
| HashJoin / IndexJoin 并发结构复杂，Core + 外壳拆分审查难 | Core 先合（可单测），外壳后合；外壳 PR 附 Go goroutine / channel 结构与 Rust 任务的逐条对照表 |
| 无 `ORDER BY` 时输出顺序与 Go 不同 | `tools/ab` 按无序集合比较；带 `ORDER BY` / TopN 的并列行按 weekly README 的方法处理 |
| 超额时 Go 落盘、新栈报错 | §9.1 决定 2；SF1 实测无落盘，C5 场景不受影响 |
| index join 计划与 hash join 计划必须同批可用 | §4.1 规定路由器解锁时点 |
| 计划缓存中的 join 计划与 Go 行为差异 | 验收 6.2 第 1 条覆盖 `--plan-cache` 开 / 关 |
| 第二期表达式函数量大（152 个函数） | 与第一期主线无代码依赖，由 Duet 在 VSJ-03/05a/06 合入后（§7.1）开工；按函数类逐个解锁 |

---

## 9. 决定（按宪章第九条拆分）

### 9.1 负责人决定（2026-12-05 已批复：决定 1 选 A，决定 2 选 A）

**决定 1：子查询改写成的 join（VSJ-08，66 个函数）归哪个切片**（范围与关卡）——**已批复 A**

- **A（推荐）**：移交 `VS-Subquery`，在 VS-Join 第一期验收后紧接开工。理由：VSJ-08 的函数全部是子查询改写与去关联（D09.2 / D09.6），与 `VS-Subquery` 的范围完全重叠；放在 VS-Join 里会让在途块再多 2 个（D09.6、D09.2），且其验收（Q2/Q11/Q17/Q18/Q21）离不开 Apply 与 semi join 的全部变体。
- B：并入 VS-Join 第二期。好处是 TPC-H 22 条中 VS-Join 一次覆盖 14 条；代价是第二期变长、在途块更多。

**决定 2：落盘移植之前，hash join / index join 超过 `tidb_mem_quota_query` 时的行为**（与 Go 的用户可见差异）——**已批复 A**；`rulings.toml` 条目随 VSJ-04 一起提交

- **A（推荐）**：不注册落盘动作，超额时按 Go 的动作链走到取消，返回 Go 的超额错误（8175，文案与 Go 相同）；在 `docs/testing/rulings.toml` 登记这一差异，`VS-Spill` 完成后撤销。登记在偏差台账而不是围栏清单（`specs/exceptions/fences.md`），因为围栏只登记永久的例外 / X 决定，这里是到 `VS-Spill` 为止的临时差异。依据：#702 实测 22 条 TPC-H 峰值 ≤ 336.7 MiB、全部 0 字节落盘（默认额度 1 GiB），C5 场景不受影响；TPC-C 读查询的 join 规模更小。
- B：把行容器落盘（D01.10 落盘部分约 29 个函数 + hash join v1 建表侧落盘动作）提前到 VS-Join 第一期。行为与 Go 完全一致，但第一期多约 450 行 Go 和一套磁盘临时文件的测试。

### 9.2 维护者已定

1. **join 重排只移植默认的新框架**；`tidb_opt_enable_advanced_join_reorder=OFF` 与 `tidb_opt_join_reorder_threshold>0` 返回 `blocked`，转 `VS-JoinReorder-Alt`。
2. **hash join 只移植 v1**；`tidb_hash_join_version=optimized` 时 builder 返回 `blocked`，转 `VS-HashJoinV2`。
3. **MergeJoin 计划侧在第一期移植**（候选集与 EXPLAIN 一致需要）；执行器 VSJ-11 放第二期（Q12 实测选中）。IndexMergeJoin 计划侧照移植、执行器 `blocked`。
4. **两条时点规则**（§4.1）：index join 的边界收窄到 `tryToGetIndexJoin`，由 VSJ-05a 删除（规则 a）；路由器在 VSJ-07 才放开 `JOIN`（规则 b）。
5. **规则 14 的拆分**：`HashJoinCore`、`IndexLookUpJoinCore`、`IndexHashJoinCore` 为同步类型，外壳保留 Go 的 goroutine / channel 结构（§4.4、§4.5）。
6. **在途控制**：工作项开工时才登记部分（§7.1），不需要规则 15 的例外。
7. **人手**（Google AI 额度恢复前）：Maya 做 VSJ-02、VSJ-04、VSJ-05（并发与核心结构）；Duet 做 VSJ-01、VSJ-06、VSJ-07，第二期 VSJ-10、VSJ-11；Lucky 审查全部 PR，并主写 N6 HashAgg 试点 spec。Nora / Diana / Lydia 恢复后按工作项重新分配。

---

## 10. 本文所用 ID

- VS-Join：本切片（多表连接纵向切片）；VS-Join-1 / VS-Join-2：本切片第一、二期；VSJ-00..11：本切片的工作项编号。
- VS2：sysbench 只读切片；VS-Subquery、VS-Spill、VS-SetOp-CTE、VS-Rollup-Window、VS-IndexMerge-Part、VS-Explain-Misc：VS2 计划 §7.2 定义的后续命名切片；VS-HashJoinV2、VS-JoinReorder-Alt：本文新命名的后续切片。
- Dxx.y：ROADMAP 功能块（D09.3 = join 构建与逻辑 join/apply 算子；D09.10 = join 重排与 join 消除；D12.6 = hash join 执行器；D12.7 = index join 执行器；D12.8 = merge join 执行器；D10.8 = 点查快速路径；D01.10 = 落盘容器；D02.2 = 解析器语法补齐）。
- C5：#609 Q8 定的性能准则（TPC-H / sysbench / TPC-C：结果一致、更低延迟、更低 CPU）。I0：#702，Go v8.5.8 TPC-H 时间拆分。N6：HashAgg 新内核试点。A1：内存记账；A3：实例级计划缓存；N1：计划树表示；N3：执行池与并发。DEF.MPP：TiFlash / MPP 延后；X：不移植。
- 规则 12/13/14/15：`CLAUDE.md` §2 的日志对齐、原型冻结、重算子"同步核心 + worker 外壳"、在途上限与切片收口。
