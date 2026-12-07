# DEF.MPP TiFlash / MPP 的规划器（第 1 步）：plan

状态：待评审（2026-12-07），与 [spec.md](spec.md) 一起评审。按 [specs/templates/plan.md](../templates/plan.md) 写；各部分（MP1–MP8）的 PR 在本文件对应的小节补上实测结果。

## 1. 范围（按部分）

- 每个部分移植的函数（文件 → 函数）见 [functions.tsv](functions.tsv)，共 87 个、2,797 行 Go 函数体；按部分：MP1 17 / 180、MP2 6 / 129、MP3 13 / 564、MP4 4 / 394、MP5 19 / 613、MP6 12 / 300、MP7 13 / 478、MP8 3 / 139。另有 spec §3.3 中两个 L2 函数（`convertToTableScan`、`enforceProperty`）在 MP2 补上 TiFlash / MPP 分支后改为 L1，`setupFineGrainedShuffle`、`generateRuntimeFilter`、`PhysicalHashJoin.explainInfo`、`PhysicalTableScan.OperatorInfo` 在 MP5 / MP6 去掉 L2 说明。
- 块内其余函数（fragment 的任务生成 12 个、MPP 执行与 batch coprocessor 等 233 个 DEF.MPP 行）属于第 2 步（#853），保持现有的 `blocked-by:DEF.MPP` / `go-exception`。
- converge：每个部分的 PR 对涉及的每个块运行一次，例如
  `scripts/converge.py --block D10.3 --part specs/DEF.MPP-mpp-planner/functions.tsv --item MP3 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv <Rust 文件>`，
  matched / total 写进 PR 正文和 [tasks.md](tasks.md)。

## 2. 边界桩

| Rust 位置 | Go 函数 | 类型 | 调用时的错误 |
|---|---|---|---|
| `crates/planner/src/optimize.rs` `optimize_stmt` 末尾（MP2 新增） | MPP 执行（`pkg/executor/builder.go:3829-3862` 之后的整条执行路径） | 临时 `blocked-by:DEF.MPP`，第 2 步删除 | `blocked("DEF.MPP", "TiFlash / MPP execution")`，1235；R62 的守卫接住（spec §4） |
| `crates/executor/src/builder.rs:1614`（已有） | `executorBuilder.buildTableReader` 的 TiFlash 分支、`buildMPPGather` | 临时 `blocked-by:DEF.MPP` | 不变；规划期间执行的子查询走到这里（spec §4.2 最后一行） |
| MP7：`GenerateRootMPPTasks` 不移植、不加调用方 | `fragment.go:114-135` 起的任务生成 | 第 2 步 | 无（没有调用方，不需要桩；`fragment.go` 的这些函数在 tracker 中保持 DEF.MPP） |
| MP8 的前提算子（窗口、UnionAll、Expand、CTE） | spec §3.7 | 由那些算子自己的现有桩覆盖 | 不变 |

MP2 删除 `find_best_task.rs:2833`、`:1371`、`task_base.rs:316`、`plan.rs:60` 四个 D10.1 桩，新增 `optimize.rs` 的一个 DEF.MPP 桩：桩棘轮按 port-block §3 情况 1（同一 PR 删掉覆盖这些分支的整段桩），PR 正文逐条列出。其余部分只删桩，棘轮用 `--write` 调低。

## 3. 固定写法（N1 §4）

1. `PhysicalExchangeSender` / `PhysicalExchangeReceiver` 实现 `Clone`，`impl PhysicalPlan` 写 `physical_plan_boilerplate!(ExchangeSender)` / `(ExchangeReceiver)`；`PhysicalKind` 加两个成员；`Init` 在 Go 调 `PlanID.Add(1)` 的同一位置调 `ctx.alloc_plan_id()`（spec §7 风险 1）。
2. `MppTask.ConvertToRootTaskImpl`、`enforceExchangerImpl` 改子节点用 `map_children` / `make_mut_plan`，只对真正要改的节点调用。
3. `ExchangeReceiver.GetExchangeSender`（Go 取 `Children()[0].(*PhysicalExchangeSender)`）写成 `arena.downcast_ref` 式的类型断言，失败时与 Go 一样 panic 的地方保留 panic（Go 会 panic 的输入在规划器中不可达，注释写明）。
4. `fineGrainedShuffleHelper` 的 `plans []*BasePhysicalPlan` 持有的是要回写 `TiFlashFineGrainedShuffleStreamCount` 的节点：Rust 中记录从根到节点的路径（子节点下标序列），遍历结束后按路径 `make_mut_plan` 回写，不在计划树中放可变引用。L2，理由写在标注中。
5. `RuntimeFilterGenerator.columnUniqueIDToRF` 用 `HashMap`，遍历影响输出时按 M-MAPORDER 取确定顺序并登记（§6）。

## 4. 共享修改的审计（N1 §5）

1. 对本步 Go 文件的 grep 结果（`fragment.go`、`runtime_filter*.go`、`tiflash_selection_late_materialization.go`、`task.go` 与 `exhaust_physical_plans.go` 中的本步函数、`task_base.go`、`optimizer.go`）：

   | Go 位置 | 初判 | 处理 |
   |---|---|---|
   | `fragment.go:475` `col.Index = i` | S：`cols` 来自 `Schema().Clone().Columns`（`:473`） | 不模拟 |
   | `task.go:257-258` `SetDecimalUnderLimit` / `SetFlenUnderLimit`、`:263-264` `SetType` / `SetFlen`（`negotiateCommonType`） | S：`commonType` 是 `AggFieldType` 新建的 | 不模拟 |
   | `task.go:346`、`:352` `cType.SetFlag(…)`（`convertPartitionKeysIfNeed`） | S：`cTypes[i].Clone()` | 不模拟 |
   | `task.go:1672` `divide.RetType = p.schema.Columns[i].RetType`（`convertAvgForMPP`） | V0 / V1 待核对：新函数与 agg 的 schema 列共用同一个 `*FieldType` | MP4 读代码确认之后是否有人改这个 FieldType；若有，按 `// Go aliasing (M-FT)` 模拟并加回归测试 |
   | `task.go:2215` `tp.SetFlag(…)`（`attach2TaskForMpp` 的 grouping sets） | S：`types.NewFieldType` 新建 | 不模拟（MP8） |
   | `task.go:1485`、`:1583`、`:1588`（`BuildFinalModeAggregation`，已移植） | 已由 D10.1 审计 | 不变 |

2. 读代码补充（各 PR 完成）：`convertPartitionKeysIfNeed` 中 `appendExpr` 往投影上追加列；`adjust3StagePhaseAgg` 改写 agg 函数描述（`AggFuncDesc` 的 `Mode`、`Args`）；late materialization 改 `PhysicalTableScan.LateMaterializationFilterCondition` 与 `PhysicalSelection.Conditions`；runtime filter 的 `assign` 改 `PhysicalTableScan.runtimeFilterList` 与 `PhysicalHashJoin.runtimeFilterList`。这些都是计划节点上的写，Rust 中经 `make_mut_plan`；结论写进上表。
3. 只改 charset / collation / decimal 的 V1：`negotiateCommonType` 的结果只进 cast 函数与 exchange 的 hash 列，不进客户端的列定义。
4. 用到 `split()` 的地方：预计没有；有则在 PR 中补充。

## 5. 测试

- Go 单测随代码移植：`pkg/planner/core/fragment_test.go`（MP7，不依赖存储的部分）、`runtime_filter_generator_test.go`（MP6）、`optimizer_test.go` 中 `negotiateCommonType` 的用例（`:54`、`:78` 一带，MP3）；late materialization 没有单测文件，用 govec 记录代替（宪章第七条 1）。
- govec（spec §6.2）：`findbest`、`explain`（`plan` 记录）、`costver2`、`pushdown_pb`，新领域 `mppfragment`；记录选项 `"tiflash"` 与固定的 stream count；amd64 来自 tracker CI。每个部分的条数写进 [tasks.md](tasks.md)。
- spec §3.6 中已移植函数的每个 MPP / TiFlash 分支，在下表记录覆盖它的 govec 记录类或测试名（MP2–MP5 的 PR 逐行补齐）：

  | Go 函数 / 分支 | 覆盖 |
  |---|---|
  | （各 PR 补） | |

- 真实集群（spec §6.1）：每周 `tiflash` 部分的 `EXPLAIN` 比较，`tiflash-expected.json` 的 `explain_equal` 只升不降。
- 会话测试：`tiflash_plan_is_explained_but_not_executed`、`explain_analyze_of_a_tiflash_plan_is_planned_again`（MP2），以及 #868 已有的 R62 测试保持通过。
- 失败的测试逐个标注 `blocked-by:<块>` 或 `bug`。

## 6. 偏离登记

| 位置 | 级别 | 理由 |
|---|---|---|
| `setupFineGrainedShuffleInternal` 的 helper 记录节点 | L2 | §3 第 4 条 |
| `optimize_stmt` 末尾的执行检查 | glue（`blocked-by:DEF.MPP`） | spec §4，第 2 步删除 |
| `RuntimeFilterGenerator` 的 map 遍历 | M-MAPORDER（如有影响） | MP6 核对后填写 |
| `getServerInfoByGRPC` 的并发 | 按 N3 的映射规则（goroutine + channel → task） | 结果按服务器下标排序，与 Go（`tables.go:2629-2679` 按 `idx` 排序）相同 |

## 7. 决定

见 [spec.md](spec.md) §9：需要负责人决定 2 项（`EXPLAIN` 与实际执行的计划在第 2 步之前不同；第 1 步完成条件统计的语句），维护者已定 10 项。

## 本文所用 ID

- DEF.MPP：TiFlash / MPP 块；MP1–MP8：spec §5 的部分；R62：TiFlash 边界的 TiKV 重新规划这一临时裁定
- D10.1：物理算子与 task；D10.3：物理实现的枚举
- N1：计划树与表达式树的表示（基础设计 spec）；N3：并发与取消（基础设计 spec）
- M-FT、M-MAPORDER：映射规则（FieldType 的别名、Go map 的遍历顺序，docs/porting/mappings.md）
