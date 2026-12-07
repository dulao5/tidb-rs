# DEF.MPP TiFlash / MPP 的规划器（第 1 步）：spec

状态：待评审（2026-12-07；只写 spec，无实现代码）。跟踪：#852（第 1 步）；前一步 #851（第 0 步，TiFlash 测试环境与每周统计，已完成）；后一步 #853（第 2 步，执行）。计划来源：[ROADMAP](../ROADMAP.md) §7.1（负责人 2026-12-07 决定）。基线：Go TiDB v8.5.8（`8b857efa2`）；tidb-rs `main` `2f91613a`；tracker `main`（`data/func_blocks.tsv`、`data/stubs.tsv`）。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)（第四条 3 边界桩、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 3、11、13）、[D10.1 spec](../D10.1-physical-plans/spec.md)（物理算子与 task）、[D10.3 spec](../D10.3-physical-join/spec.md)、[D10.5 spec](../D10.5-cost-model/spec.md)、[D10.9 spec](../D10.9-postprocess/spec.md)、[D05.3 spec](../D05.3-session/spec.md) §12（TiFlash 边界的 TiKV 重新规划，裁定 R62，PR #868 评审中）。plan：[plan.md](plan.md)；任务表：[tasks.md](tasks.md)；函数表：[functions.tsv](functions.tsv)（`converge.py --part` 用）。

本 spec 的部分编号用 MP0–MP8（MPP 规划器的第 0–8 部分），定义见文末。

---

## 0. 结论先行

1. **规划器的 MPP 骨架大半已经在了，缺的是"叶子"和"接口"**。TiFlash 访问路径（`genTiFlashPath`、`filterPathByIsolationRead`）、`MppTask` 类型、MPP 分区属性、各算子 `exhaustPhysicalPlans` 中生成 MPP 候选的分支、Limit / TopN / Projection / Selection / StreamAgg 的 `Attach2Task` 中的 `MppTask` 分支、代价 v2 的 TiFlash 因子都已移植（§3.6）。缺的是：TiFlash 表扫描变成任务（`convertToTableScan` 的 TiFlash 分支）、`MppTask` 转成根任务、exchange 算子本身、MPP join / MPP agg 的 attach、exchange 的 enforcer、两个只对 TiFlash 生效的后处理（fine-grained shuffle、late materialization）、runtime filter、fragment 切分。
2. **范围**：要移植 87 个 Go 函数、约 2.8k 行 Go 函数体（§3、§8），分布在 DEF.MPP 与 D06.6、D09.0、D09.13、D10.1、D10.2、D10.3、D10.5、D10.9 中；tracker 中归 DEF.MPP 的 277 个函数里，规划器这一半（fragment 的切分、late materialization、runtime filter、`kv/mpp.go` 的名字转换）在本步，其余（MPP 任务的构造与下发、batch coprocessor、MPP 执行器、TiFlash 副本管理）属于第 2 步（#853）。
3. **执行仍然 `blocked`**：在第 2 步之前，计划里只要有读 TiFlash 的 `PhysicalTableReader`，而语句不是不带 ANALYZE 的 `EXPLAIN`，规划结束时就返回 `blocked("DEF.MPP")`（§4）。这样 #868 的 TiKV 重新规划（裁定 R62）照常接住，结果与 Go 相同；不带 ANALYZE 的 `EXPLAIN` 显示与 Go 相同的 MPP 计划。
4. **分 9 个部分**（§5）：MP0 对照工具 → MP1 exchange 算子 → MP2 TiFlash 扫描与根任务、执行边界 → MP3 MPP join、MP4 MPP agg（可并行）→ MP5 fine-grained shuffle 与 late materialization → MP6 runtime filter → MP7 fragment 切分与 ToPB → MP8（随窗口、UnionAll、CTE、Expand 等算子的移植，条件性）。MP5 完成时，第 1 步的完成条件（TPC-H 在有 TiFlash 副本时 `EXPLAIN` 与 Go 相同）对新栈能规划的语句成立；Q7、Q19 还依赖 IndexMerge 路径（D10.7）的一小部分（§7 风险 3）。
5. **两点已由负责人决定（2026-12-07，都选 A）**（§9.1）：`EXPLAIN` 显示 Go 的 MPP 计划、而语句实际按 TiKV 计划执行的过渡状态是否可以接受；第 1 步完成条件统计哪些语句。

## 1. 目标与范围

### 1.1 目标

在表有可用 TiFlash 副本、会话设置为 Go 的默认值（`tidb_isolation_read_engines = 'tikv,tiflash,tidb'`、`tidb_allow_mpp = ON`、`tidb_allow_tiflash_cop = OFF`、`tidb_enforce_mpp = OFF`）时：

- 新栈对 `EXPLAIN <SELECT>`（默认格式、`brief`、`verbose`）输出与 Go v8.5.8 相同的行：算子树、`id`（plan id 的编号）、`estRows`、`task`（`mpp[tiflash]`、`root`）、`access object`、`operator info`（`ExchangeType: …, Compression: …, Hash Cols: …`、`stream_count: N`、`MppVersion: N, data:ExchangeSender_N`、`pushed down filter:…`）。
- 执行仍然停在 MPP 执行的边界（§4），并被 R62 的重新规划接住：结果与 Go 相同，`tools/weekly/tiflash-expected.json` 不退化。
- 非默认设置（`tidb_enforce_mpp = ON`、`tidb_allow_tiflash_cop = ON`、`tidb_isolation_read_engines = 'tiflash'`、各种 MPP hint、`tidb_runtime_filter_mode = LOCAL`、`tidb_opt_three_stage_distinct_agg`、`tiflash_fine_grained_shuffle_stream_count` 等）下的计划由 govec 向量对照（§6.2）。

### 1.2 不在本 spec

| 内容 | Go 位置 | 处理 |
|---|---|---|
| MPP 任务的构造与下发：`GenerateRootMPPTasks` 及 `mppTaskGenerator` 的任务生成、分区裁剪、CTE reader 任务（12 个函数，358 行） | `pkg/planner/core/fragment.go:114-169`、`:177-222`、`:351-529`、`:532-653`；`MPPClient.ConstructMPPTasks` 在 `:593` | 第 2 步（#853）：要 region / store 信息和 `kv.MPPClient`。调用方是执行器（`pkg/executor/internal/mpp/local_mpp_coordinator.go:768`）。本步不调用 |
| MPP 执行器、batch coprocessor、MPP 协调器与重试、TiFlash 计算节点拓扑（`pkg/executor/mpp_gather.go`、`internal/mpp/*`、`mppcoordmanager/*`、`pkg/store/copr/batch_*.go`、`mpp*.go`、`pkg/util/tiflashcompute/*`、`executorBuilder.buildMPPGather` `pkg/executor/builder.go:3743`） | tracker DEF.MPP 行 | 第 2 步 |
| TiFlash 副本管理（`pkg/domain/infosync/tiflash_manager.go` 63 个函数；`pkg/store/helper/helper.go` 的 TiFlash 同步状态） | — | 不在第 1 步；属于 DDL / 放置规则一侧，第 2 步的 spec 决定（现状：`crates/domain/src/infosync.rs:53-69` 的 `go-exception`） |
| TiDB 侧的 Shuffle（`PhysicalShuffle`、`optimizeByShuffle4Window` / `4StreamAgg`） | `pkg/planner/core/plan.go:93-167` | 不是 MPP，归 D09.0 / D10.1 |
| TiFlash 系统表的谓词提取（`TiFlashSystemTableExtractor`） | `pkg/planner/core/memtable_predicate_extractor.go:1474-1516` | D10.11 |
| 代价模型 v1 的 exchange 代价（`PhysicalExchangeReceiver.GetPlanCostVer1`、`accumulateNetSeekCost4MPP`、`collectRowSizeFromMPPPlan`） | `plan_cost_ver1.go:1217-1231`、`task.go:2584-2599`（只被 `plan_cost_ver1.go:285-286` 调用） | 例外 EXC.B（代价模型 v1 不移植） |
| EXPLAIN 时的假想 TiFlash 副本（`hypo_tiflash` hint） | `planbuilder.go:1251-1497` 中一段 | 已有桩 `planbuilder.rs:950`（D10.2），不变 |
| 分区表的 TiFlash 扫描（`partitionTableScanToPBForFlash`） | `plan_to_pb.go:313-347` | 已有桩 `plan_to_pb.rs:315`（D09.12），不变 |
| 向量索引（TiFlash ANN 索引）的属性 | `find_best_task.go:891-1025` 中一段 | 已有桩 `find_best_task.rs:1024`（D10.1），不变 |
| disaggregated TiFlash（存算分离）的执行 | `config.DisaggregatedTiFlash` | 规划器中读这个配置的分支照 Go 移植（默认 false）；执行属于第 2 步 |
| TiFlash 执行摘要（EXPLAIN ANALYZE 的 TiFlash 部分） | `pkg/util/execdetails` TiFlash 部分 | 第 2 步（D12.12 spec §1.2 已写明） |

## 2. Go 的流程（v8.5.8）

| 步骤 | Go 位置 | 说明 |
|---|---|---|
| 访问路径 | `planbuilder.go:1166-1170` `genTiFlashPath`；`:1251-1497` `getPossibleAccessPaths`；`:1499-1543` `filterPathByIsolationRead` | 表有可用副本时加一条 `StoreType = TiFlash` 的表路径；按 `tidb_isolation_read_engines` 过滤；写语句在严格 SQL 模式下去掉 TiFlash（`optimize.go:230-240`） |
| 物理属性 | `exhaust_physical_plans.go` 各 `exhaustPhysicalPlans4*` | 允许 MPP（`IsMPPAllowed`）且算子能下推 TiFlash 时，多一个 `TaskTp = MppTaskType` 的子属性；MPP join 由 `tryToGetMppHashJoin`（`:1913-2103`）给出 broadcast / shuffle 两类候选，`preferMppBCJ`（`:1851-1887`）按 `tidb_broadcast_join_threshold_*` 与 `tidb_prefer_broadcast_join_by_exchange_data_size` 选 |
| TiFlash 扫描变任务 | `find_best_task.go:3025-3188` `convertToTableScan` | `prop.TaskTp == MppTaskType`，或根任务且 TiFlash cop 被禁（默认）时建 `MppTask`（`:3052-3135`）；`addPushedDownSelectionToMppTask`（`:3379-3393`）；否则 TiFlash 的 cop / batchCop 任务（`:3137-3188`，默认被禁） |
| 算子挂到任务上 | `task.go` 各 `Attach2Task` | join：`attach2TaskForTiFlash`（`:491-512`）→ `attach2TaskForMpp`（`:383-489`，两侧分区键类型不同时 `convertPartitionKeysIfNeed` `:296-381` 加 cast 投影）；agg：`attach2TaskForMpp`（`:2323-2456`，1 阶段、2 阶段、3 阶段 distinct、TiDB 侧 final，`convertAvgForMPP` `:1636-1700`、`adjust3StagePhaseAgg` `:2137-2321`）；其余算子的 `MppTask` 分支已移植（§3.6） |
| 属性不满足时加 exchange | `plan.go:39-68` `enforceProperty`；`task.go:2611-2672` `needEnforceExchanger` / `enforceExchanger(Impl)` | 在 MPP 任务上加 `ExchangeSender` + `ExchangeReceiver`（broadcast / hash / pass-through） |
| MPP 任务转根任务 | `task_base.go:175-218` `MppTask.ConvertToRootTaskImpl` | 加 `PassThrough` 的 `ExchangeSender`，外面套 `StoreType = TiFlash` 的 `PhysicalTableReader`；`Init`（`initialize.go:343-356`）中 `adjustReadReqType`（`:307-340`）把读请求类型定为 `MPP` |
| 代价 | `plan_cost_ver2.go:823-849` `PhysicalExchangeReceiver.GetPlanCostVer2`；`:1112-1172` 各任务类型的因子 | MPP 任务用 `tiflash_*` 因子；exchange 的网络代价 |
| 后处理 | `optimizer.go:413-429` `postOptimize` | `handleFineGrainedShuffle`（`:586-604`，→ `setupFineGrainedShuffleInternal` `:805-914`，可能读 TiFlash 节点数与 CPU 核数 `:658-757`）、`tryEnableLateMaterialization`（`:456-465` → `tiflash_selection_late_materialization.go`）、`generateRuntimeFilter`（`:431-445` → `runtime_filter_generator.go`，默认 `tidb_runtime_filter_mode = OFF`，`tidb_vars.go:1670`） |
| EXPLAIN | `common_plans.go:1072-1083` `explainFlatOpInRowFormat` | `task` 列 = `ReadReqType.Name() + "[" + StoreType.Name() + "]"`（`physical_plans.go:129-139`），即 `mpp[tiflash]`；`explain.go:328-336`（`MppVersion: N, data:…`）、`:952-990`（exchange 的 `operator info`）。`ExchangeSender` 的 `tasks: […]` 只在 fragment 生成任务后才有（`fragment.go:424`），普通 EXPLAIN 不会出现 |
| 执行 | `pkg/executor/builder.go:3829-3862` `buildTableReader` | `StoreType = TiFlash`：MPP → `buildMPPGather`（`:3743`），batchCop → batch coprocessor。第 2 步 |

## 3. 范围清单

状态列：**缺** = Rust 中没有 `// go:` 标注；**桩** = 有显式的 `blocked`；**已移植** = 有 `// go:` 标注（L1 或 L2）。块列取 tracker `data/func_blocks.tsv`。函数归属不改（维护者已定 3）：本步移植的其他块的函数，converge 时按各自的块计。

### 3.1 现有的边界桩（`main` `2f91613a`）

tracker `data/stubs.tsv` 中 `DEF.MPP` 6 行，与 TiFlash / MPP 有关的 `D10.1` 6 行、`D10.2` 1 行、`D09.12` 1 行；代码中 `DEF.MPP` 出现 81 处（多数是说明）。本步处理的：

| Rust 位置 | Go | 块 | 本步 |
|---|---|---|---|
| `crates/planner/src/core/find_best_task.rs:2833` `convert_to_table_scan` | `convertToTableScan` 的 TiFlash 分支（`find_best_task.go:3046-3140`） | D10.1 | MP2 删除 |
| `find_best_task.rs:1371` | `PhysicalTableScan.addPushedDownSelectionToMppTask` | D10.1 | MP2 删除 |
| `crates/planner/src/core/task_base.rs:316` | `MppTask.ConvertToRootTaskImpl` | D10.1 | MP2 删除 |
| `crates/planner/src/core/plan.rs:60` `enforce_property` | `MppTask.enforceExchanger` | D10.1 | MP2 删除 |
| `crates/planner/src/core/initialize.rs:426` `adjust_read_req_type` | `adjustReadReqType` 的 `ExchangeSender` 分支 | （说明） | MP2 补上 |
| `crates/planner/src/core/exhaust_physical_plans.rs:2770` `exhaust_physical_plans4_logical_join` | `tryToGetMppHashJoin` | DEF.MPP | MP3 删除 |
| `crates/planner/src/core/task.rs:812` `attach2_task_hash_join` | `PhysicalHashJoin.attach2TaskForTiFlash` | DEF.MPP | MP3 删除 |
| `task_base.rs:614` `leaf_table_scan` | TiFlash cop 任务的表计划中的 `PhysicalHashJoin` | D10.1 | MP3 删除 |
| `task.rs:2038`（`PhysicalHashAgg.Attach2Task`，标注 `task.rs:2001`） | `PhysicalHashAgg.attach2TaskForMpp` | DEF.MPP | MP4 删除 |
| `crates/planner/src/core/optimizer.rs:960` `setup_fine_grained_shuffle` | `setupFineGrainedShuffle` 的 `ExchangeSender` 分支 | （L2 说明） | MP5 改为 L1 |
| `optimizer.rs:724` `predicate_push_down_to_table_scan` | `predicatePushDownToTableScanImpl` | DEF.MPP | MP5 删除 |
| `optimizer.rs:659` `generate_runtime_filter` | `RuntimeFilterGenerator.GenerateRuntimeFilter` | （L2 说明） | MP6 改为 L1 |
| `crates/sessionctx/src/variable/hooks.rs:1398`、`:1425` | `kv.ToExchangeCompressionMode`、`kv.ToMppVersion`（胶水副本，只做合法性检查） | DEF.MPP | MP1 换成正式移植（一型一译） |

保留到第 2 步的：`crates/executor/src/builder.rs:1614`（TiFlash TableReader）、`crates/executor/src/table_reader.rs:477`、`crates/store/src/distsql/mod.rs:82`、`crates/store/src/copr/coprocessor.rs:972`。

### 3.2 exchange 算子（MP1）

| Go 函数 | 位置 | 块 | 状态 |
|---|---|---|---|
| `PhysicalExchangeReceiver`、`PhysicalExchangeSender`（结构） | `physical_plans.go:1864`、`:1990` | D10.1 | 缺 |
| `PhysicalExchangeReceiver.Clone` / `GetExchangeSender` / `MemoryUsage` | `physical_plans.go:1874-1903` | D10.1 | 缺 |
| `PhysicalExchangeSender.Clone` / `MemoryUsage` | `physical_plans.go:2003-2029` | D10.1 | 缺 |
| `PhysicalExchangeSender.Init`、`PhysicalExchangeReceiver.Init` | `initialize.go:431-442` | D09.0 | 缺 |
| `PhysicalExchangeSender.ResolveIndices` / `ResolveIndicesItself` / `ResolveIndicesItselfWithSchema` | `resolve_indices.go:509-532` | D10.9 | 缺 |
| `PhysicalExchangeSender.ExplainInfo`、`PhysicalExchangeReceiver.ExplainInfo` | `explain.go:952-990` | D10.9 | 缺 |
| `PhysicalExchangeReceiver.GetPlanCostVer2` | `plan_cost_ver2.go:823-849` | D10.5 | 缺 |
| `ExchangeCompressionMode.Name`、`ToExchangeCompressionMode`、`ToMppVersion`、`MppVersion.ToInt64` | `pkg/kv/mpp.go:284-302`、`:57-76` | DEF.MPP | 缺（有胶水副本） |

### 3.3 TiFlash 扫描、根任务与 enforcer（MP2）

| Go 函数 | 位置 | 块 | 状态 |
|---|---|---|---|
| `convertToTableScan` 的 TiFlash / MPP 分支 | `find_best_task.go:3046-3140` | D10.2 | 桩（函数 L2） |
| `PhysicalTableScan.addPushedDownSelectionToMppTask` | `find_best_task.go:3379-3393` | D10.2 | 桩 |
| `MppTask.ConvertToRootTaskImpl` | `task_base.go:175-218` | D10.1 | 桩 |
| `collectPartitionInfosFromMPPPlan` | `task.go:2573-2582` | D10.1 | 缺 |
| `MppTask.needEnforceExchanger` / `enforceExchanger` / `enforceExchangerImpl` | `task.go:2611-2672` | D10.1 | 缺 |
| `enforceProperty` 的 MPP 分支 | `plan.go:39-68` | D09.0 | 桩（函数 L2） |
| `PhysicalTableReader.adjustReadReqType` 的 `ExchangeSender` 分支 | `initialize.go:307-340` | D09.0 | 已移植（该分支未补） |

### 3.4 MPP join 与 MPP agg（MP3、MP4）

| Go 函数 | 位置 | 块 | 状态 |
|---|---|---|---|
| `tryToGetMppHashJoin` | `exhaust_physical_plans.go:1913-2103` | D10.3 | 桩 |
| `preferMppBCJ`、`isJoinFitMPPBCJ`、`isJoinChildFitMPPBCJ` | `exhaust_physical_plans.go:1831-1887` | D10.3 | 缺 |
| `calcBroadcastExchangeSize(ByChild)`、`calcHashExchangeSize(ByChild)` | `exhaust_physical_plans.go:1774-1824` | D10.3 | 缺 |
| `PhysicalHashJoin.attach2TaskForTiFlash`、`attach2TaskForMpp` | `task.go:491-512`、`:383-489` | D10.1 | 桩 / 缺 |
| `PhysicalHashJoin.convertPartitionKeysIfNeed`、`needConvert`、`negotiateCommonType` | `task.go:296-381`、`:212-268` | D10.1 | 缺 |
| `PhysicalHashAgg.attach2TaskForMpp`、`attach2TaskForMpp1Phase` | `task.go:2323-2456`、`:2009-2018` | D10.1 | 桩 / 缺 |
| `PhysicalHashAgg.adjust3StagePhaseAgg` | `task.go:2137-2321` | D10.1 | 缺 |
| `basePhysicalAgg.convertAvgForMPP` | `task.go:1636-1700` | D10.1 | 缺 |

### 3.5 TiFlash 后处理、runtime filter、fragment（MP5–MP7）

| Go 函数 | 位置 | 块 | 状态 | 部分 |
|---|---|---|---|---|
| `setupFineGrainedShuffleInternal`、`fineGrainedShuffleHelper.clear` / `updateTarget`、`checkFineGrainedShuffleForJoinAgg`、`inferFineGrainedShuffleStreamCountForWindow`、`setDefaultStreamCount`、`getTiFlashServerMinLogicalCores`、`calculateTiFlashStreamCountUsingMinLogicalCores` | `optimizer.go:647-914` | D09.13 | 缺 | MP5 |
| `GetTiFlashServerInfo`、`GetStoreServerInfo`、`FilterClusterServerInfo`、`FetchClusterServerInfoWithoutPrivilegeCheck`、`getServerInfoByGRPC` | `pkg/infoschema/tables.go:2616-2626`、`:2118-2182`、`:2732-2752`、`:2629-2679`、`:2699-2729` | D06.6 | 缺 | MP5（提前移植，维护者已定 5） |
| `predicatePushDownToTableScanImpl`、`transformColumnsToCode`、`groupByColumnsSortBySelectivity`、`withHeavyCostFunctionForTiFlashPrefetch`、`removeSpecificExprsFromSelection`、`PushedDown` | `tiflash_selection_late_materialization.go:92-290` | DEF.MPP | 缺 | MP5 |
| `NewRuntimeFilter`、`RuntimeFilter.assign` / `ExplainInfo` / `String` / `Clone` | `runtime_filter.go:81-203` | DEF.MPP | 缺 | MP6 |
| `RuntimeFilterGenerator` 的 7 个方法 | `runtime_filter_generator.go:61-249` | DEF.MPP | 缺 | MP6 |
| `Fragment.MemoryUsage` / `init` / `flipCTEReader`、`AllocMPPTaskID`、`AllocMPPQueryID`、`mppTaskGenerator.untwistPlanAndRemoveUnionAll` / `buildFragments` | `fragment.go:71-88`、`:138-148`、`:224-349`、`:432-446` | DEF.MPP | 缺 | MP7 |
| `PhysicalExchangeSender.ToPB`、`PhysicalExchangeReceiver.ToPB`、`PhysicalHashJoin.ToPB` | `plan_to_pb.go:387-498`、`:533-678` | D10.9 | 缺 | MP7 |
| `RuntimeFilter.ToPB`、`RuntimeFilterListToPB`、`ExchangeCompressionMode.ToTipbCompressionMode` | `runtime_filter.go:206-262`、`pkg/kv/mpp.go:305-315` | DEF.MPP | 缺 | MP7 |

### 3.6 已移植、MPP 分支第一次会被走到的函数

这些函数已有 L1 / L2 标注，本步不改代码（除非核对时发现与 Go 不同），但它们的 `MppTask` / TiFlash 分支此前从未运行过，**每个分支都要由 §6 的向量或 TPC-H 覆盖到**，在 plan.md §5 逐个记录覆盖它的测试：

| 组 | Go 函数（位置） | Rust |
|---|---|---|
| 访问路径与提示 | `genTiFlashPath`（`planbuilder.go:1166-1170`）、`filterPathByIsolationRead`（`:1499-1543`）、`isTiKVIndexByName`（`:1196-1202`）、`removeIgnoredPaths`（`:1545-1556`）、`setPreferredStoreType`（`logical_plan_builder.go:593-645`，L2：表 hint 归 D13.3）、`PlanHints.IfPreferTiFlash` / `matchTiKVOrTiFlash`（`pkg/util/hint/hint.go:714-734`） | `planbuilder.rs:780`、`:1244`、`:1345`；`logical_plan_builder.rs:7147`；`hint/hint.rs:416-429` |
| 数据源 | `findBestTask4LogicalDataSource`（`find_best_task.go:1758-2080`）、`skylinePruning`（`:1518-1629`）、`getTaskPlanCost`（`:376-457`）、`derivePathStatsAndTryHeuristics`（`stats.go:569-723`）、`setMppOrBatchCopForTableScan`（`physical_plans.go:264-272`）、`CopTask.getStoreType`（`task.go:85-100`）、`AccessPath.IsTiFlashSimpleTablePath`（`util/path.go:208-210`） | `find_best_task.rs:1726`、`:1407`、`:456`；`stats.rs:810`；`physical_plans.rs:262`；`task.rs:190`；`util/path.rs:221` |
| 枚举 | `exhaustPhysicalPlans4LogicalJoin` 其余部分（`exhaust_physical_plans.go:2117-2211`）、`…4LogicalProjection`（`:2270-2304`）、`…4LogicalSelection`（`:3115-3137`）、`…4LogicalSort`（`:3251-3270`）、`getPhysTopN`（`:2341-2439`）、`getLimitPhysicalPlans`（`:3144-3168`）、`getHashAggs`（`:3028-3087`）、`getStreamAggs`（`:2776-2852`）、`tryToGetMppHashAggs`（`:2881-3017`）、`checkCanPushDownToMPP`（`:2855-2879`）、`choosePartitionKeys`（`:2105-2111`）、`CanPushToCopImpl`（`logicalop/logical_plans_misc.go:160-241`）、`Get(Potential)PartitionKeys`（`logical_join.go:980-988`、`logical_aggregation.go:570-581`）、`hasMPPJoinHints` / `isJoinHintSupportedInMPPMode`（`logical_plan_builder.go:7858-7872`） | `exhaust_physical_plans.rs` 各处；`logicalop/*` |
| attach | `PhysicalLimit.Attach2Task`（`task.go:632-743`）、`PhysicalTopN.Attach2Task`（`:1045-1104`）与 `canPushDownToTiFlash`（`:966-974`）、`PhysicalProjection.Attach2Task`（`:1221-1241`）、`PhysicalSelection.Attach2Task`（`:1287-1295`）、`PhysicalStreamAgg.Attach2Task`（`:1943-1989`）、`basePhysicalAgg.newPartialAggregate`（`:1702-1755`）、`BuildFinalModeAggregation`（`:1377-1630`）、`attachPlan2Task`（`:46-64`）、`MppTask` 的 `Count` / `Copy` / `Plan` / `Invalid` / `ConvertToRootTask` / `MemoryUsage`（`task_base.go:136-172`） | `task.rs:127`、`:511`、`:1120`、`:969`、`:1279`、`:1326`、`:1913`、`:1729`、`:1454`；`task_base.rs:267-300` |
| 代价 | `PhysicalTableScan` / `PhysicalTableReader` / `PhysicalHashJoin` 的 `GetPlanCostVer2`（`plan_cost_ver2.go:142-278`、`:604-653`）、`getTask{CPU,Mem,Scan,Net}FactorVer2`（`:1112-1172`） | `plan_cost_ver2.rs:418`、`:500`、`:713`、`:1699-1759` |
| 后处理与 EXPLAIN | `handleFineGrainedShuffle`（`optimizer.go:586-604`）、`mergeContinuousSelections`（`:390-411`）、`countStarRewriteInternal`（`:508-536`）、`tryEnableLateMaterialization`（`:456-465`）、`canProjectionBeEliminatedStrict`（`rule_eliminate_projection.go:55-95`）、`PhysicalTableReader.ExplainInfo`（`explain.go:328-336`）、`ReadReqType.Name`、`explainFlatOpInRowFormat`（`common_plans.go:1072-1083`）、`basePhysicalAgg.explainInfo`、`PhysicalSort` / `PhysicalSelection` / `PhysicalProjection.ExplainInfo` 中的 `stream_count` | `optimizer.rs`；`rule_eliminate_projection.rs:55`；`explain.rs:347` 等 |
| plan cache | `isPhysicalPlanCacheable` 的 TiFlash 分支（`plan_cacheable_checker.go:584-587`） | #868 中由 R62 的标记代替；本步不变（执行的语句不会带 TiFlash 计划进入 plan cache，§4） |
| 会话变量 | 全部已注册（`crates/sessionctx/src/variable/sysvar_data.rs` 等）：`tidb_allow_mpp`、`tidb_enforce_mpp`、`tidb_allow_tiflash_cop`、`tidb_broadcast_join_threshold_size` / `_count`、`tidb_prefer_broadcast_join_by_exchange_data_size`、`tidb_opt_broadcast_cartesian_join`、`tidb_opt_mpp_outer_join_fixed_build_side`、`mpp_exchange_compression_mode`、`mpp_version`、`tiflash_fine_grained_shuffle_stream_count` / `_batch_size`、`tidb_max_tiflash_threads`、`tidb_opt_enable_late_materialization`、`tidb_runtime_filter_type` / `_mode`、`tidb_opt_three_stage_distinct_agg`、`tidb_opt_tiflash_concurrency_factor`、`tidb_hash_exchange_with_new_collation`、`tidb_opt_enable_mpp_shared_cte_execution`、`tiflash_fastscan`、`tidb_isolation_read_engines`；方法 `IsMPPAllowed` / `IsMPPEnforced` / `IsTiFlashCopBanned` / `ChooseMppVersion` / `ChooseMppExchangeCompressionMode` / `RaiseWarningWhenMPPEnforced`（`session_methods.rs:323-342`、`:980`；`session.rs:825`） | 不改 |

### 3.7 依赖其他算子先移植的部分（MP8，条件性）

| Go 函数 | 位置 | 前提 |
|---|---|---|
| `tryToGetMppWindows`、`PhysicalWindow.attach2TaskForMPP` | `exhaust_physical_plans.go:2591-2696`、`task.go:2502-2516` | 窗口的物理算子（`exhaustPhysicalPlans4LogicalWindow`、`PhysicalWindow.Attach2Task` / `ExplainInfo` / `ToPB`）先移植；它们现在都缺 |
| `PhysicalUnionAll.attach2MppTasks` | `task.go:1243-1260` | `PhysicalUnionAll` 及其 `Attach2Task`、代价先移植 |
| `PhysicalExpand.Attach2Task`、`exhaustPhysicalPlans4LogicalExpand`、`PhysicalHashAgg.attach2TaskForMpp` 中的 grouping sets 分支 | `task.go:1201-1218`、`exhaust_physical_plans.go:2213-2268` | `GROUP BY … WITH ROLLUP`（现为 `blocked-by:D09.4`，`logical_plan_builder.rs:6453`） |
| `PhysicalSequence` / `PhysicalCTEStorage.Attach2Task`、`exhaustPhysicalPlans4LogicalSequence`、`iterateChildPlan4LogicalSequence` | `task.go:2528-2571`、`exhaust_physical_plans.go:3320-3352`、`find_best_task.go:296-352` | CTE（D09.5）；只在 `tidb_opt_enable_mpp_shared_cte_execution = ON`（默认 OFF，`tidb_vars.go:1652`）时用到 |

这些前提完成之前，MPP 分支由那些算子自己的桩覆盖，不另加桩。

## 4. 执行的边界（第 2 步之前）

### 4.1 问题

本步完成后，规划器会给出 Go 的 MPP 计划。执行器构建 `StoreType = TiFlash` 的 `PhysicalTableReader` 时返回 `blocked("DEF.MPP")`（`crates/executor/src/builder.rs:1614`），但这发生在 `Compile` 之后。#868 的 TiKV 重新规划（裁定 R62，D05.3 spec §12）只在 `Compile` 失败时触发。所以如果只移植规划器，TPC-H 中现在靠 R62 在新栈执行的 12 条语句会退回到 1235（fallback 与 strict 都是），每周 `tiflash` 部分变红。

### 4.2 做法（维护者已定 1）

在 `planner.Optimize`（Go `pkg/planner/optimize.go:138-413`，Rust `crates/planner/src/optimize.rs:234` `optimize_stmt`）得到最终计划之后、返回之前，加一个胶水检查：

- 最终计划中有 `StoreType = TiFlash` 的 `PhysicalTableReader`（MPP、batchCop 或 TiFlash cop 都算）；遍历覆盖：`Explain` 的 `TargetPlan`、非严格 `sql_mode` 下 INSERT / UPDATE / DELETE 的 SELECT 子计划、CTE 的 seed 与 recursive 计划、`Apply` 的内外两侧；并且
- 语句**不是**不带 ANALYZE 的 `EXPLAIN`（`StmtCtx.InExplainStmt && !InExplainAnalyzeStmt` 为假；Rust `stmtctx.rs:369-370` 的同名字段），

则返回 `blocked("DEF.MPP", "TiFlash / MPP execution")`，标注 `// glue: stub of the MPP execution, blocked-by:DEF.MPP (…)`。

效果：

| 语句 | Go | 新栈（本步完成后、第 2 步之前） |
|---|---|---|
| `SELECT …`（TiFlash 计划） | MPP 执行 | 检查返回 blocked → R62 用 TiKV 路径重新规划并执行：结果相同 |
| `EXPLAIN SELECT …` | MPP 计划 | MPP 计划，与 Go 相同 |
| `EXPLAIN ANALYZE SELECT …` | MPP 计划 + 运行时统计 | 检查返回 blocked → R62：TiKV 计划 + 运行时统计（R62 已登记的差异） |
| 预处理语句 `EXECUTE` | TiFlash 计划不进 plan cache（`plan_cacheable_checker.go:584-587`） | `EXECUTE` 的缓存步骤在 `optimize_stmt` 内部、本检查之前执行，但 `plan_cacheable_checker` 的 TiFlash 分支先拒绝了该计划，所以不进缓存；检查随后返回 blocked，R62 重新规划后按 #868 的标记不缓存，warning 相同 |
| `tidb_isolation_read_engines` 不含 TiKV、或 `tidb_enforce_mpp = ON` | MPP 执行 | 与现在相同：R62 不重试，fallback 回原型 / strict 报 1235 |
| 规划期间执行的非关联子查询（标量子查询与 `EXISTS`（`handleExistSubquery`）；`EXPLAIN` 时默认也执行：`tidb_opt_enable_non_eval_scalar_subquery` 默认 OFF，`expression_rewriter.go:1106`、`:1400`，`tidb_vars.go:1537`） | 子查询按 MPP 执行 | 子查询的执行器构建返回 blocked（`builder.rs:1614`），错误从 `Compile` 中出来 → R62 重新规划：`EXPLAIN` 显示 TiKV 计划（§7 已知差异 2） |

这个检查是**执行**的边界，不是规划的边界：规划过程（包括代价比较、选择 TiKV 还是 TiFlash）照 Go 走完，Go 选了 TiKV 计划的语句不受影响。第 2 步（#853）删除这个检查，连同 R62 的重新规划一起。

### 4.3 与 R62 的关系

R62 的守卫（`should_replan_without_tiflash`，#868）接受 `DEF.MPP`、`D10.1`、`D10.7` 三个块的 `blocked`，并要求语句考虑过 TiFlash 路径。本检查返回的是 `DEF.MPP`，计划里有 TiFlash 读取时 TiFlash 路径一定通过了隔离读过滤，所以守卫不用改。MP2 删除 `D10.1` 的 TiFlash 扫描桩以后，守卫中的 `D10.1` 不再因 TiFlash 触发；守卫是否收窄，留给第 2 步一起处理（不收窄不影响结果）。

R62 的说明（`docs/testing/rulings.toml` 与 D05.3 spec §12.3）现在写"执行计划、EXPLAIN 与 Go 不同"。MP2 合并后，不带 ANALYZE 的 `EXPLAIN` 与 Go 相同，R62 的说明随 MP2 改为"实际执行的计划、`EXPLAIN ANALYZE`、性能与 Go 不同；`EXPLAIN` 显示 Go 的计划"。这依赖 §9.1 决定 1。

## 5. 分部分交付

依赖顺序：MP0 → MP1 → MP2 →（MP3 ‖ MP4）→ MP5 → MP6 → MP7；MP8 跟随前提。每个部分一个 tidb-rs PR（加 tracker PR：向量、桩登记），函数逐个列在 [functions.tsv](functions.tsv)。行数为 Go 函数体行数。

| 部分 | 内容 | 函数 / Go 行 | 完成条件（测试名） |
|---|---|---|---|
| MP0 | 对照工具：①每周 `tiflash` 部分加 EXPLAIN 比较（§6.1）；② govec 生成器支持带 TiFlash 副本的表（`plan` / `explain` / `findbest` 领域的记录选项），固定 `tiflash_fine_grained_shuffle_stream_count`（§6.2） | 新工具代码 | Go 对 Go 自比较全部一致；`tiflash-expected.json` 加 `explain` 字段，第一次运行记录现状（新栈 EXPLAIN 停在哪个块）；tracker 生成器单测 |
| MP1 | exchange 算子：类型、`Init`、`Clone`、`MemoryUsage`、`ResolveIndices`、`ExplainInfo`、`ExchangeReceiver` 的代价；`pkg/kv/mpp.go` 的名字转换（替换 `hooks.rs` 的两个胶水副本） | 17 / 180 | govec `explain` 领域新记录（手工构造的 exchange 计划的 `operator info`：三种 `ExchangeType`、压缩模式、`Hash Cols`、`stream_count`）、`costver2` 领域新记录（`ExchangeReceiver` 在 MPP 任务下的代价）0 差异；单测 `exchange_sender_clone_is_deep`、`exchange_compression_mode_names` |
| MP2 | TiFlash 扫描变任务、`MppTask` 转根任务、exchange enforcer、`adjustReadReqType` 的 `ExchangeSender` 分支；**同一个 PR** 加 §4 的执行检查，更新 R62 说明 | 6 / 129（加 §3.3 中两处 L2 → L1） | govec `findbest` / `explain` 单表记录（`t` 有 TiFlash 副本：扫描、过滤、投影、TopN、Limit、StreamAgg；`tidb_allow_tiflash_cop = ON` 的 batchCop / cop；`tidb_enforce_mpp = ON`；`read_from_storage(tiflash[t])` hint）0 差异；会话测试 `tiflash_plan_is_explained_but_not_executed`（`EXPLAIN` 给出 `mpp[tiflash]` 计划，同一条 `SELECT` 由 R62 用 TiKV 计划执行，行与列元数据与没有副本时相同）、`explain_analyze_of_a_tiflash_plan_is_planned_again`、`tiflash_subquery_evaluated_during_planning_is_planned_again`（规划期间执行的 TiFlash 子查询在执行器构建处返回的 blocked 不被包装，原样到达 R62 的守卫）；每周 `tiflash` 部分 `not_new_stack` 不升；删除 §3.1 中 MP2 的 4 个桩 |
| MP3 | MPP join：broadcast / shuffle 候选、`preferMppBCJ`、交换数据量估计、`attach2TaskForTiFlash` / `attach2TaskForMpp`、分区键类型协商 | 13 / 564 | govec `findbest` / `explain` join 记录（内 / 外 / semi / anti、笛卡尔积、`broadcast_join` / `shuffle_join` hint、阈值变量、`tidb_prefer_broadcast_join_by_exchange_data_size`、分区键类型不同需要 cast、`tidb_opt_mpp_outer_join_fixed_build_side`）0 差异；单测 `negotiate_common_type_decimal_and_int`（照 Go 单测）；删除 MP3 的 3 个桩 |
| MP4 | MPP agg：1 阶段、2 阶段、3 阶段（distinct）、TiDB 侧 final；`avg` 的改写 | 4 / 394 | govec `findbest` / `explain` agg 记录（`mpp_1phase_agg` / `mpp_2phase_agg` hint、`count(distinct)` 单个 / 多个、`tidb_opt_three_stage_distinct_agg`、`avg`、不能下推的聚合函数）0 差异；删除 `task.rs:2038` 的桩 |
| MP5 | fine-grained shuffle（含 D06.6 的 5 个函数：从 PD 取 TiFlash store、经 diagnostics gRPC 取 CPU 逻辑核数）与 late materialization | 19 / 613 | govec 记录（固定 stream count 时 hash agg / join build / window 的 `stream_count`；late materialization 对各种选择率与重函数的取舍）0 差异；**每周 `tiflash` 部分：Go 计划用 MPP、且新栈能规划的 TPC-H 语句，EXPLAIN 与 Go 相同**（第 1 步完成条件，见 §9.1 决定 2）；PR 正文写 External contract（向 TiFlash 发 diagnostics `server_info`，与 Go 相同） |
| MP6 | runtime filter：生成、分配、`ExplainInfo`；`PhysicalHashJoin.explainInfo`、`PhysicalTableScan.OperatorInfo` 带上 runtime filter（去掉两处 L2 说明，`explain.rs:727`、`:222`） | 12 / 300 | govec `explain` 记录（`tidb_runtime_filter_mode = LOCAL`，`tidb_runtime_filter_type` 为 `IN` / `MIN_MAX` / 两者）0 差异 |
| MP7 | fragment 切分（`buildFragments`、`untwistPlanAndRemoveUnionAll`、`Fragment.init`、`flipCTEReader`、ID 分配）与 MPP 算子的 `ToPB` | 13 / 478 | govec 新领域 `mppfragment`（fragment 的个数、每个 fragment 的 sender / receiver / 表扫描）与 `pushdown_pb` 新记录 0 差异；`GenerateRootMPPTasks` 不在本步（§1.2），不加调用方（不是生产入口，CLAUDE.md 规则 11 的例外按"第 2 步的前置"写进 PR 正文） |
| MP8 | 窗口 / UnionAll / Expand / CTE 的 MPP 分支 | 3 / 139（加 §3.7 的条件部分） | 随前提算子的 PR 一起；govec 对应记录 0 差异 |

MP3 与 MP4 都只依赖 MP2，可以并行。MP2 合并后、MP3 / MP4 之前，join 与聚合的 `DEF.MPP` 规划桩返回的 blocked 同样被 R62 接住，所以中间状态不退化。MP6、MP7 不影响默认设置下的 `EXPLAIN`，可以在 MP5 之后与第 2 步并行。

## 6. 与 Go 比较的方式

### 6.1 真实集群（每周 `tiflash` 部分，MP0）

- 环境：第 0 步的环境（`tools/weekly/run.sh` 的 `tiflash` 部分，1 TiKV + 1 TiFlash，TPC-H SF1，每张表 1 个 TiFlash 副本且 `AVAILABLE = 1`），Go 的默认会话设置。
- 语句：`tools/weekly/tpch/queries.sql` 的 22 条查询，各加 `EXPLAIN `（默认格式；不用 `brief`：Go v8.5.8 上 Q11 的 `EXPLAIN FORMAT='brief'` 报错，见 `tools/weekly/tiflash_tpch.py:110-112`），先执行同一个 setup（Q15 的视图）。
- 比较：`tiflash_tpch.py explain` 把 Go 与 `--new-stack=strict` 的 tidb-rs 的 `EXPLAIN` 结果作为有序列表逐行、逐列比较（列名、每一行整行；`id` 中的 plan id、`task`、`access object`、`operator info` 逐字比较）。不用 `tidb-ab`：它的文件模式不把 `EXPLAIN` 发给 tidb-rs（`tools/ab/src/sql.rs` `classify`）。两边读同一份统计信息，所以 `estRows` 也比较，但允许相对误差 1e-4：MP0 的 Go 对 Go 自比较发现，Go v8.5.8 自己在部分 join 之上的 `estRows` 每次运行在两个值之间变化（Q3、Q7、Q8、Q10，最多相差 2.1e-5，同一个会话内也会变，例如 Q10 `149997.00` / `150000.00`；150000 是 customer 表的行数）。原因未查明：提 upstream-pitfall issue 之前，先在两次运行之间比较 `SHOW STATS_META`，看是否是统计信息增量写回（stats delta flush）改变了行数。比较前两边各先执行一遍全部语句（加载统计信息；否则 Go 第一次会在 `operator info` 中打印 `stats:partial[…allEvicted]`）。新栈停在哪个块取 tidb-rs 的 route trace。
- Go 对 Go 自比较：同一个比较在 Go 的两个会话之间做，必须全部相同（否则比较本身不稳定，每周 `tiflash` 部分为红）。
- 报告：`tiflash_tpch.py report` 每条查询加一列 `explain`（`equal` / `differs` / `blocked:<块>` / `prototype`）；`tiflash-expected.json` 加逐条的 `explain` 与 `explain_equal` 计数，都只升不降（ratchet；排序 `equal` > `differs` > `blocked` > `prototype`），与现有的 `not_new_stack` 同一个文件。

### 6.2 govec 向量

- 领域：`findbest`、`explain`（`plan` 记录）、`costver2`、`pushdown_pb`，新领域 `mppfragment`（MP7）。记录选项加 `"tiflash": [表名…]`：生成器在 Go 的表信息上设 `TiFlashReplica{Count: 1, Available: true}`，Rust 回放在 mock 的 infoschema 上做同样的设置。
- 固定 `tiflash_fine_grained_shuffle_stream_count` 为正数或 -1，使 mock 环境下规划器不去取 TiFlash 节点信息（Go `optimizer.go:586-604`：非 0 时直接用）；取节点信息的路径由 §6.1 覆盖，D06.6 的 5 个函数另有单测（假的 PD store 列表、假的 diagnostics 服务）。
- 计划向量按 VS1 plan §7.1 的规则（去掉 `estRows` 与代价后逐行比较），另外比较 `task` 列与 `operator info`。
- amd64 向量取 tracker CI 的产物（CLAUDE.md 规则 4）。

## 7. 已知差异与风险

**已知差异**（本步完成后、第 2 步之前）：

1. 有 TiFlash 计划的语句实际按 TiKV 计划执行（R62）；`EXPLAIN` 显示 Go 的 MPP 计划，与实际执行的计划不同；`EXPLAIN ANALYZE` 显示 TiKV 计划。见 §9.1 决定 1。
2. 规划期间执行了用 TiFlash 读取的子查询的语句（TPC-H 中的 Q11、Q15、Q22 一类：非关联标量子查询或 `EXISTS` 子查询，`EXPLAIN` 时 Go 默认也执行），`EXPLAIN` 走 R62 重新规划，显示 TiKV 计划，与 Go 不同。第 2 步消除。
3. 计划缓存：执行的语句不会带 TiFlash 计划进入 plan cache（§4.2），与 Go 相同；不另登记。

**风险**：

1. **plan id 的编号**：`EXPLAIN` 的 `id` 列带 plan id。exchange 算子在 `Init` 中分配 id（`initialize.go:431-442`），MPP 候选的枚举顺序、enforcer 何时加 exchange，任何一处与 Go 不同，后面所有算子的编号都会错开。L1 照抄，govec 记录比较 `id` 列（不只比较算子类型）。
2. **fine-grained shuffle 读集群**：默认 `tiflash_fine_grained_shuffle_stream_count = 0`、`tidb_max_tiflash_threads = -1`（`tidb_vars.go:1566`、`:1424`），hash agg 与 join 的 build 侧会经 PD 取 TiFlash store，再经 diagnostics gRPC 取 CPU 逻辑核数（`optimizer.go:699-757`），结果进 `EXPLAIN` 的 `stream_count`。gRPC 失败时 Go 退回默认值、不报错；Rust 的失败处理必须一致，否则 `stream_count` 不同。规划器因此多一次对 TiFlash 的网络调用，与 Go 相同（MP5 的 External contract）。这 5 个函数属于 D06.6（infoschema 内存表与 cluster 表），按宪章第九条 2 提前移植（维护者已定 5）。
3. **Q7、Q19 依赖 IndexMerge 路径（D10.7）**：多出的 TiFlash 路径让 `generateIndexMergePath` 的"有 OR 且不止一条路径"成立，新栈停在 `stats.rs:254` 的 `blocked("D10.7")`（#868 的表格）。这两条的 `EXPLAIN` 相同需要 D10.7 中 `generateIndexMergePath` 走到"没有可用的 index merge"出口的部分。单独开 D10.7 的任务（维护者已定 6），不在本 spec。
4. **新栈不规划的 TPC-H 语句**：Q2、Q4、Q11、Q15–Q18、Q20–Q22 现在因 TiFlash 以外的原因由原型处理（`tiflash-expected.json`：`prototype-rejected`）。它们的 `EXPLAIN` 相同取决于子查询、视图等其他块，不在本步。见 §9.1 决定 2。
5. **map 顺序**：`RuntimeFilterGenerator.columnUniqueIDToRF`（`runtime_filter_generator.go`）是 Go map；遍历顺序如果影响输出，按 M-MAPORDER 处理，plan.md §6 逐处登记（MP6 核对）。
6. **tipb 版本**：Rust 的 tipb（`Cargo.toml:238`，rev `5f9928e`）的 `ExchangeSender` 有 `compression`、`upstream_cte_task_meta`、`same_zone_flag` 字段（`proto/executor.proto` 98-100 行附近），也有 `RuntimeFilter`；MP7 的 `ToPB` 逐字段与 Go 的 tipb 核对。
7. **规划时间**：TiFlash 路径让每个表多一条候选、每个算子多一个 MPP 属性，规划变慢，与 Go 相同；性能门禁（ROADMAP §6 ④）比较的 sysbench 没有 TiFlash 副本，不受影响。

## 8. 规模

| | 函数 | Go 函数体行数 |
|---|--:|--:|
| 本步要移植（MP1–MP8，[functions.tsv](functions.tsv)） | 87 | 2,797 |
| 其中 DEF.MPP 的行 | 32 | 732 |
| 其中其他块（D06.6 5、D09.0 2、D09.13 8、D10.1 21、D10.2 1、D10.3 9、D10.5 1、D10.9 8） | 55 | 2,065 |
| 已移植、需要向量覆盖 MPP 分支的（§3.6） | 约 45 | — |
| 第 2 步（fragment 的任务生成，DEF.MPP） | 12 | 358 |
| tracker 中 DEF.MPP 的其余行（执行、batch cop、副本管理等，第 2 步） | 233 | 4,391 |

估计 Rust 代码约 4–5 千行（含测试），govec 新记录约 1,500 条。MP3、MP5 最大。

## 9. 决定

### 9.1 需要负责人决定（负责人 2026-12-07 已决定：两项都选 A）

**决定 1：第 2 步之前，`EXPLAIN` 显示 Go 的 MPP 计划，而语句实际按 TiKV 计划执行，是否接受？**

背景：MPP 执行（#853）完成之前，有 TiFlash 计划的语句靠 R62 用 TiKV 计划执行（负责人 2026-12-07 已批准，临时）。本步做完后，规划器能给出 Go 的 MPP 计划。

- 选项 A（建议）：不带 ANALYZE 的 `EXPLAIN` 显示 Go 的 MPP 计划（与 Go 相同，正是第 1 步的完成条件）；`SELECT` 与 `EXPLAIN ANALYZE` 仍按 R62 用 TiKV 计划。代价：第 2 步之前，`EXPLAIN` 与实际执行的计划不同（`EXPLAIN ANALYZE` 能看到实际的）。R62 的说明相应改写（§4.3）。
- 选项 B：`EXPLAIN` 也走 R62，显示实际执行的 TiKV 计划，与执行一致。代价：第 1 步的完成条件在第 2 步之前无法在真实集群上验证，只能靠 govec 向量；MPP 计划的问题要到第 2 步才暴露。

**已决定：A**（负责人 2026-12-07）。建议 A 的理由：第 1 步的目标本来就是"EXPLAIN 与 Go 一致"；差异只存在于第 2 步之前、且有 `EXPLAIN ANALYZE` 可看实际计划；结果不受影响。

**决定 2：第 1 步完成条件统计哪些语句？**

背景：ROADMAP §7.1 第 1 步的完成标准是"有 TiFlash 副本时 EXPLAIN 与 Go 一致"。TPC-H 22 条中，10 条（Q2、4、11、15–18、20–22）因 TiFlash 以外的原因由原型处理；Q11、Q15、Q22 的 `EXPLAIN` 还在规划时执行子查询，第 2 步之前做不到相同（§7 已知差异 2）；Q7、Q19 依赖 D10.7 的一小部分（§7 风险 3）。

- 选项 A（建议）：统计"Go 选 TiFlash / MPP、且没有 TiFlash 副本时新栈能规划"的语句（现在是 Q1、3、5、6、7、8、9、10、12、13、14、19 这 12 条），全部相同即完成；Q7、Q19 等 D10.7 的部分合并。其余语句在 `tiflash-expected.json` 中逐条记下停在哪里，随它们自己的块变为相同（ratchet 只升不降）。
- 选项 B：22 条全部相同才算完成。这需要子查询、视图等其他块和第 2 步先做完，第 1 步实际上变成最后完成。

**已决定：A**（负责人 2026-12-07）。

### 9.2 维护者已定

1. **执行边界放在 `planner.Optimize` 的末尾**（§4.2），返回 `blocked("DEF.MPP")`，让 R62 照常接住；执行器构建处的桩（`builder.rs:1614`）保留，作为第二道防线。理由：R62 只在 `Compile` 中重试，放在执行器构建处会让现在靠 R62 执行的语句退回 1235。桩棘轮：MP2 同时删除 `convert_to_table_scan` 的整段桩，新增的检查按 port-block §3 情况 1 计，PR 正文逐条列出。
2. **部分的划分与顺序**按 §5；MP3、MP4 并行；MP6、MP7 可以与第 2 步并行。
3. **函数归属不改**：tracker 的划分规则（`scripts/blocks/rules.py`）不动，本步移植的其他块的函数 converge 时按各自的块计；本 spec 的 [functions.tsv](functions.tsv) 列出每个部分的函数（`--part … --item MPn`），tracker `data/part_funcs.tsv` 照它登记。
4. **fragment 一分为二**：切分（纯计划变换，可以用向量对照）在本步 MP7；任务生成要 region / store 与 `MPPClient`，属于第 2 步。理由：ROADMAP §7.1 把"MPP fragment 构建"列在第 1 步，而切分不依赖执行；`EXPLAIN` 不需要任何 fragment（`ExchangeSender` 的 `tasks` 只在任务生成后才有，`fragment.go:424`）。
5. **提前移植 D06.6 的 5 个函数**（`GetTiFlashServerInfo`、`GetStoreServerInfo`、`FilterClusterServerInfo`、`FetchClusterServerInfoWithoutPrivilegeCheck`、`getServerInfoByGRPC`，约 180 行）：fine-grained shuffle 的 `stream_count` 进 `EXPLAIN`，不移植就无法与 Go 相同（宪章第九条 2："依赖都已就绪的小块或辅助函数提前移植"）。diagnostics gRPC 的客户端用 kvproto 的 `diagnosticspb`（`Cargo.toml:228`）。
6. **Q7、Q19 需要的 D10.7 部分**单独开任务（`generateIndexMergePath` 在没有可用 index merge 时的出口），不并入本块。
7. **govec 中固定 fine-grained shuffle 的 stream count**（§6.2），读集群的路径由真实集群的每周比较覆盖。
8. **R62 的守卫不在本步收窄**（§4.3），第 2 步删除整个重新规划时一起处理。
9. **`kv/mpp.go` 的两个胶水副本**（`hooks.rs:1398`、`:1425`）在 MP1 换成 `pkg/kv/mpp.go` 的正式移植（`// go:` 标注，放在 `tidb-kv`），系统变量的合法性检查改为调用它们（一型一译）。
10. **不移植**：`accumulateNetSeekCost4MPP`、`collectRowSizeFromMPPPlan`（只被代价模型 v1 调用，EXC.B），tracker 中标为不移植并写明理由。

## 本文所用 ID

- DEF.MPP：推迟后于 2026-12-07 纳入实现目标的 TiFlash / MPP 块（ROADMAP §7.1）
- MP0–MP8：本 spec 的第 0–8 部分（§5）
- R62：TiFlash 边界的 TiKV 重新规划这一临时裁定（偏差台账 `docs/testing/rulings.toml`，D05.3 spec §12）
- D05.3：会话；D06.6：infoschema 内存表定义与 cluster 表；D09.0：planbuilder 与计划初始化；D09.1：SELECT 计划构建；D09.4：聚合、窗口与 Expand 的构建；D09.5：集合运算、CTE、Expand；D09.12：分区裁剪；D09.13：优化器驱动与后处理；D10.1：物理算子与 task；D10.2：FindBestTask 与访问路径；D10.3：物理实现的枚举；D10.5：代价模型 v2；D10.7：IndexMerge 路径；D10.9：后处理（resolve indices、plan → pb、EXPLAIN 输出）；D10.11：内存表谓词提取；D12.12：SHOW / EXPLAIN / SET 执行器（EXPLAIN ANALYZE）；D13.1：plan cache；D13.3：hint 与 binding；EXC.B：废弃或非默认路径（含代价模型 v1）
- VS1：第一条纵向切片（其 plan §7.1 定义计划向量的比较规则）
- M-MAPORDER：映射规则"Go map 遍历顺序"（docs/porting/mappings.md）
- #851 / #852 / #853：TiFlash / MPP 的第 0 / 1 / 2 步；#868：R62 的实现 PR
