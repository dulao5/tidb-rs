# D10.3 物理 join：HashJoin / MergeJoin 的枚举、代价与列下标（spec，VS-Join 工作项 VSJ-03）

状态：待评审（VSJ-03，issue #735）。块：D10.3（物理计划枚举）的 join 部分，连带 D10.1（物理 join 算子与 task）、D10.5（代价 v2）、D10.9（`ResolveIndices`）、D09.0（`Init`、`BuildPhysicalJoinSchema`、merge join 的 shuffle）的 join 行，以及 D09.3 第 E 部分（两个 MPP hint 检查）。crate `tidb-planner`。

相关：[VS-Join 计划](../VS-Join/plan.md) §4.1（规则 a / b）、[VS-Join 任务表](../VS-Join/tasks.md) VSJ-03 行、[D09.3 spec](../D09.3-join-build/spec.md)（`LogicalJoin` 的表示，§3.5 第 E 部分）、[D10.1 spec](../D10.1-physical-plans/spec.md)（物理算子与 task 的表示）、[D10.5 spec](../D10.5-cost-model/spec.md)（代价 v2）、[D10.9 spec](../D10.9-postprocess/spec.md)（`ResolveIndices`）、[A3 实例计划缓存](../exceptions/A3-instance-plan-cache/spec.md)（§3.3 可缓存谓词）、[N1 计划表示](../exceptions/N1-plan-representation/spec.md)、[映射规则](../../docs/porting/mappings.md)。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/planner/core/`，另有说明的除外。行号对照参照树 `scripts/tidb-reference.sh`。

## 1. 这个块在 Go 里做什么

逻辑 `LogicalJoin` 在 `FindBestTask` 中经 `LogicalJoin.ExhaustPhysicalPlans`（`operator/logicalop/logical_join.go`）进入 `exhaustPhysicalPlans4LogicalJoin`（`exhaust_physical_plans.go:2117-2211`），枚举满足所需物理属性的物理 join 候选：

1. **MPP hint 冲突**（`:2126-2141`）：join 方法 hint 与 MPP 不兼容时（`isJoinHintSupportedInMPPMode`），有 MPP hint 就告警并清空全部 hint，没有就在强制 MPP 时告警，TiFlash 属性下直接返回空。`prop.MPPPartitionTp == BroadcastType` 时返回空。
2. **MPP**（`:2144-2178`）：`IsMPPAllowed()` 且 join 能下推到 TiFlash 时走 `tryToGetMppHashJoin`（shuffle / broadcast 两种）；否则 shuffle / broadcast hint 无效，告警。TiFlash 属性下到此返回。
3. **hash join**（`getHashJoins`，`:402-460`）：按连接类型枚举两个 build 方向（含 `UseOuterToBuild`，`tidb_opt_enable_hash_join` 与 `HASH_JOIN_BUILD/PROBE`、`NO_HASH_JOIN` hint 过滤）；被 hint 强制时只返回 hash join。
4. **merge join**（非 NAAJ，`GetMergeJoin`，`:170-265`）：对每个与 join key 前缀匹配的子节点顺序属性（`LeftProperties`），按偏移重排 join key（`getNewJoinKeysByOffsets`、`getNewNullEQByOffsets`）、把多余的等值条件挪进其他条件（`moveEqualToOtherConditions`），检查 key 的排序规则（`checkJoinKeyCollation`），建 `PhysicalMergeJoin`；有 `MERGE_JOIN` hint 或不允许 hash join 时追加 `getEnforcedMergeJoin`（`:307-396`，按所需属性强制排序）。
5. **index join**（非 NAAJ，`tryToGetIndexJoin`，`:1649-1689`）：index join / index hash join / index merge join 候选（VSJ-05a）。
6. 合并候选，hint 没起作用时返回 `false`（调用方强制属性后重试）。

另外：

- **代价 v2**（`plan_cost_ver2.go:569-633`）：`PhysicalMergeJoin.GetPlanCostVer2`（两侧代价 + 过滤 + 比较）、`PhysicalHashJoin.GetPlanCostVer2`（build / probe 两侧的过滤、哈希建表与探测、并发、`tidb_mem_quota_query` 超出时的落盘代价）。
- **`Attach2Task`**（`task.go:198-208`、`:515-522`）：两个子 task 转成 root task，join 放在上面；TiFlash 的 hash join 走 `attach2TaskForTiFlash`（MPP）。
- **`ResolveIndices`**（`resolve_indices.go:85-261`）：hash join 按"标记"把输出列对到合并后的子 schema（输出列可以乱序），merge join 按顺序对；semi 类连接的最后一列（匹配标记）不对。
- **merge join 的 shuffle**（`plan.go:169-206`）：`tidb_merge_join_concurrency > 1` 且两个子节点都是 `PhysicalSort` 时插 `PhysicalShuffle`。
- **结构与方法**：`basePhysicalJoin`、`PhysicalHashJoin`、`PhysicalMergeJoin` 的定义、`NewPhysicalHashJoin`、`Init`、`Clone`、`cloneWithSelf`、`cloneForPlanCacheWithSelf`、`ExtractCorrelatedCols`、`MemoryUsage`、`RightIsBuildSide`、`GetJoinType`、`getInnerChildIdx`、`PhysicalJoinImplement`；`BuildPhysicalJoinSchema`（`util.go:217-234`）。

**谁调用**：只有 `FindBestTask`（`find_best_task.go` 的 `enumeratePhysicalPlans4Task` → `attach2Task`、`optimizeByShuffle`）和后处理（`ResolveIndices`）。路由器在 VSJ-07 之前不放开 `JOIN`（计划 §4.1 规则 b），生产路径上 join 语句在新栈中停在下一个 `blocked`（index join、EXPLAIN 或执行器），回退原型。

## 2. 依赖

**已移植**（直接调用）：`LogicalJoin` 的结构与取值方法（`GetJoinKeys`、`GetNAJoinKeys`、`IsNAAJ`、`PreferAny`、`LeftProperties` / `RightProperties`、`CanPushToCop`，D09.3 第 A 部分）；`LogicalJoin.DeriveStats`（VSJ-01 / VSJ-02）；`PhysicalProperty`、`StatsInfo.ScaleByExpectCnt`（D10.10）；`PhysicalSort`、`NominalSort`、task 与 `ConvertToRootTask`（D10.1）；`physicalSchemaProducer` 的 `cloneWithSelf` / `cloneForPlanCacheWithSelf` / `MemoryUsage`（D10.1）；代价 v2 的公式工具（D10.5）；`Column.ResolveIndices`、`MergeSchema`、`ExtractCorColumns`、`NewFunctionInternal`（D08.1 / D08.12）；`collate.GetCollator`、`IsBinCollation`（D04.x）。

**未移植**：

| 依赖 | 所属 | 用在哪里 | 处理 |
|---|---|---|---|
| `tryToGetIndexJoin` 及 `index_join_path.go` | VSJ-05a（D10.3） | 第 5 步 | 边界桩，能证明候选为空时照 Go 返回空（§4.4） |
| `tryToGetMppHashJoin`、`attach2TaskForTiFlash` | `DEF.MPP`（`functions.tsv` 中为 `X`） | 第 2 步、TiFlash hash join 的 `Attach2Task` | 边界桩 |
| `PhysicalShuffle` | D09.0 | merge join 的 shuffle | 边界桩 |
| `PhysicalHashJoin.ExplainInfo`、`PhysicalMergeJoin.ExplainInfo` | VSJ-07（D10.9） | EXPLAIN | 本项不做；在 VSJ-07 放开路由之前补上（§8 第 4 条） |
| `PhysicalHashJoin.ToPB` | `X`（`DEF.MPP`） | TiFlash 下推 | TiKV 协处理器没有 join，不移植（§8 第 5 条） |
| join hint 语法 | D02.2 | `MERGE_JOIN`、`INL_JOIN` 等 hint | 解析器还不解析 hint，生产路径上 `PreferJoinType` 只来自会话变量；govec 直接喂 hint 位 |

## 3. 函数清单与划分

VS-Join `functions.tsv` 中 item 为 VSJ-03 的行：40 个待移植函数（1,016 行），8 个 `X` 行；另把 3 行从 VSJ-05a 移到本项（§3.2），合计移植 43 个。

### 3.1 移植（40 + 3 个）

| Go 文件 | 函数 | Rust 文件 |
|---|---|---|
| `exhaust_physical_plans.go` | `exhaustPhysicalPlans4LogicalJoin`、`getHashJoins`、`getHashJoin`、`shouldSkipHashJoin`、`GetMergeJoin`、`getEnforcedMergeJoin`、`PhysicalMergeJoin.initCompareFuncs`、`PhysicalMergeJoin.tryToGetChildReqProp`、`calcChildExpectedCnt`、`checkJoinKeyCollation`、`findMaxPrefixLen`、`moveEqualToOtherConditions`，以及 §3.2 的 3 个 | `crates/planner/src/core/exhaust_physical_plans.rs` |
| `operator/logicalop/logical_join.go` | `LogicalJoin.ExhaustPhysicalPlans` | `crates/planner/src/logicalop/logical_join.rs` |
| `physical_plans.go` | `basePhysicalJoin` 的 8 个方法、`PhysicalHashJoin` 的 `Clone` / `ExtractCorrelatedCols` / `MemoryUsage` / `RightIsBuildSide`、`PhysicalMergeJoin` 的 `Clone` / `MemoryUsage`、`NewPhysicalHashJoin`，以及三个结构 | `crates/planner/src/core/physical_plans.rs` |
| `initialize.go` | `PhysicalHashJoin.Init`、`PhysicalMergeJoin.Init` | `crates/planner/src/core/initialize.rs` |
| `task.go` | `PhysicalHashJoin.Attach2Task`、`PhysicalMergeJoin.Attach2Task` | `crates/planner/src/core/task.rs` |
| `plan.go` | `optimizeByShuffle4MergeJoin` | `crates/planner/src/core/plan.rs` |
| `util.go` | `BuildPhysicalJoinSchema` | `crates/planner/src/core/util.rs` |
| `plan_cost_ver2.go` | `PhysicalHashJoin.GetPlanCostVer2`、`PhysicalMergeJoin.GetPlanCostVer2` | `crates/planner/src/core/plan_cost_ver2.rs` |
| `resolve_indices.go` | `PhysicalHashJoin.ResolveIndices`、`.ResolveIndicesItself`、`PhysicalMergeJoin.ResolveIndices` | `crates/planner/src/core/resolve_indices.rs` |
| `logical_plan_builder.go`（D09.3 第 E 部分） | `hasMPPJoinHints`、`isJoinHintSupportedInMPPMode` | `crates/planner/src/core/logical_plan_builder.rs` |

`optimizeByShuffle`（已移植，D09.0）改为返回 `Result`，加上 merge join 一支。

### 3.2 从 VSJ-05a 移来的 3 个

`getNewJoinKeysByOffsets`、`getNewNullEQByOffsets`（`exhaust_physical_plans.go:267-305`）被 `GetMergeJoin` 调用，`hasForceIndexJoinFamilyHint`（`:1641-1647`）被 `exhaustPhysicalPlans4LogicalJoin` 调用（计算 `enableRatioPrune`），都不属于 index join 规划本身。没有它们本项的函数无法移植，所以随本项移植，`functions.tsv` 中这 3 行的 item 改为 VSJ-03。

### 3.3 不移植（`X`，8 个）

- `PhysicalHashJoin.CanUseHashJoinV2`：hash join v2（`tidb_hash_join_version = optimized`，v8.5.8 默认 `legacy`）。
- `BuildMergeJoinPlan`：只有测试调用。
- `PhysicalHashJoin.ToPB`：只有 TiFlash（`DEF.MPP`）。
- 5 个 `CloneForPlanCache`（`plan_clone_generated.go`：`PhysicalHashJoin`、`PhysicalMergeJoin`、`PhysicalIndexJoin`、`PhysicalIndexHashJoin`，另有 `BatchPointGetPlan`）：A3 不复制计划，按 A3 spec §3.3 的先例写成"能否缓存"的谓词（§4.6）。

## 4. Go → Rust 的结构映射

### 4.1 结构

- `basePhysicalJoin` → `BasePhysicalJoin`（`sp: PhysicalSchemaProducer` + Go 的全部字段），`PhysicalHashJoin`、`PhysicalMergeJoin` 以字段 `base_join` 嵌入，`Deref` / `DerefMut` 对应 Go 的嵌入（M-SELF）。字段与 Go 一一对应（`Concurrency`、`EqualConditions`、`NAEqualConditions`、`UseOuterToBuild`、`storeTp`、`mppShuffleJoin`；merge join 的 `CompareFuncs`、`Desc`），VSJ-04 的执行器构建直接读这些字段。
- `[]*expression.ScalarFunction` 的 `EqualConditions` / `NAEqualConditions` 写成 `Vec<ExprRef>`，元素都是标量函数（与 `LogicalJoin` 相同）。
- `runtimeFilterList` 不带：运行时过滤只用于 TiFlash MPP join（`DEF.MPP`），tidb-rs 建出的计划上它总是 nil（§8 第 1 条）。
- 计划树按 N1 用 `PhysicalPlanRef`（`Arc`）；`Attach2Task` 的 `SetChildren` 写在 `make_mut_plan` 拿到的独占副本上（M-PLAN）。

### 4.2 枚举

`exhaustPhysicalPlans4LogicalJoin` 逐行移植（L1）。Go 的 `MockOnlyEnableIndexHashJoin` failpoint 只在 Go 测试中启用，不带。`p.PreferJoinType = 0`（hint 冲突时清空）写在 `&mut LogicalJoin` 上，与 Go 改的是同一个逻辑节点。

### 4.3 `ResolveIndices`

hash join 按 Go 的"标记"算法：对合并后的子 schema 逐列找第一个未标记、`UniqueID` 相同的列。Rust 用 `enumerate` 迭代代替下标循环（clippy），顺序相同。出错文本 `Some columns of %v cannot find the reference from its child(ren)` 用 `explain_id` 照 Go 拼。merge join 照 Go 按顺序匹配，不允许乱序。

### 4.4 index join 的边界（规则 a 的提议）

计划 §4.1 规则 a 要求 `logical_join.rs` 的 `exhaust_physical_plans` 整函数桩在 VSJ-03 与 VSJ-05a 都合入时才删除，理由是只合入 VSJ-03 时"所有 join 都会停在 index join 的桩上"。本项把整函数桩换成更窄的边界：`exhaust_physical_plans` 移植完，`tryToGetIndexJoin` 是登记过的 `blocked-by:D10.3` 桩，但在**能从 Go 代码证明 `tryToGetIndexJoin` 返回 `(nil, false)` 且不告警**时照 Go 返回空（`index_join_candidates_provably_empty`）。证明的条件（读自 `tryToGetIndexJoin`、`getIndexJoinByOuterIdx`、`extractIndexJoinInnerChildPattern`、`buildIndexJoinInner2TableScan`、`indexJoinPathBuild`）：

1. 没有任何 index join hint（`INL_JOIN` / `INL_HASH_JOIN` / `INL_MERGE_JOIN` 及其 `NO_` 形式）：这些 hint 在没有候选时也会告警（`handleForceIndexJoinHints`）。
2. 对连接类型允许做外侧的每一侧（`tryToGetIndexJoin` 的 `switch`），`getIndexJoinByOuterIdx` 返回 nil，因为下列之一成立：
   - 所需顺序不全来自外侧子节点，或方向不一致；
   - 内侧子节点不是 DataSource（或在 `tidb_enable_inl_join_inner_multi_pattern` 打开时，不是 Projection / Selection / Aggregation 链下的 DataSource），或 DataSource 偏好 TiFlash；
   - 两个内侧构建器都找不到路径：int handle 不是内侧 join key（`pkMatched`），并且没有任何 common handle 路径或索引路径的列在内侧 join key 中（`matchedKeyCnt <= 0`）。没有 join key 时，任何有列的路径都可能由下推条件给出候选，不算证明。

其余情况（按扫描比例剪枝、匹配路径的区间检查等）留给 VSJ-05a，判定为"不能证明"，停在边界。这一判断只会把可能有候选的情况判成"不能证明"，不会把有候选的情况判成"空"：条件都是 Go 返回 nil 的充分条件。

效果：没有索引、或索引不在 join key 上的 join 能得到与 Go 相同的候选（govec 验证，§7.2）；内侧在 join key 上有索引或 handle 时停在 `blocked-by:D10.3`，与原来整函数桩的效果相同。路由器在 VSJ-07 之前不放开 `JOIN`（规则 b），所以这不改变生产行为。VSJ-05a 移植 `tryToGetIndexJoin` 时删除这个判断与桩。这是对规则 a 的修改提议，列在 §10.2 第 1 条。

### 4.5 `optimizeByShuffle4MergeJoin`

Go 返回 `*PhysicalShuffle`（nil 表示不插）。`PhysicalShuffle` 未移植（D09.0），Rust 返回 `Result<(), Error>`：`Ok(())` 即 Go 的 nil，要建 shuffle 的分支返回 `blocked-by:D09.0`。只在 `tidb_merge_join_concurrency > 1` 且两个子节点都是 `PhysicalSort` 时走到。

### 4.6 实例计划缓存（A3）

join 的 `CloneForPlanCache` 不移植。照 `PhysicalTableReader` 的先例（A3 spec §3.3），`instance_cacheable` 判断 Go 的生成代码是否会成功（只看子节点；`runtimeFilterList` 总是 nil）。`plan_cache_heap_size.rs` 给两个 join 加上遍历分支，`plan_cacheable_checker.rs` 把它们归入不处理的一支（Go 也没有 join 的分支）。`basePhysicalJoin.cloneForPlanCacheWithSelf` 是 VSJ-03 的行，照 Go 移植（L1），目前没有调用方。

### 4.7 并发、内存记账

都不涉及：枚举、代价、`ResolveIndices` 在会话的 task 上同步运行；`MemoryUsage` 只计算大小，不做记账。

## 5. 边界桩

| Rust 位置 | Go 位置 | 类型 | 何时解除 |
|---|---|---|---|
| `exhaust_physical_plans.rs` `try_to_get_index_join`（不能证明为空时） | `exhaust_physical_plans.go:1649` | 临时 `blocked-by:D10.3` | VSJ-05a |
| `exhaust_physical_plans.rs` MPP 一支 | `:2144-2170`（`tryToGetMppHashJoin`） | `blocked-by:DEF.MPP` | 移植 MPP 时（推迟范围） |
| `task.rs` `attach2_task_hash_join` 的 TiFlash 一支 | `task.go:199-201`（`attach2TaskForTiFlash`） | `blocked-by:DEF.MPP` | 移植 MPP 时（推迟范围） |
| `plan.rs` `optimize_by_shuffle4_merge_join` | `plan.go:187-205`（`PhysicalShuffle.Init`） | 临时 `blocked-by:D09.0` | 移植 `PhysicalShuffle` 时 |
| `logical_join.rs` `exhaust_physical_plans` | — | **删除**（原 `blocked-by:D10.3` 整函数桩） | 本项 |

**棘轮**：planner 区域 288 → 291（脚本报告）。删除 1 个整函数桩，新增 4 个。属于 port-block §2 "桩棘轮"的第 1 种情况：同一个 PR 删掉了覆盖这些分支的整函数桩（`LogicalJoin.ExhaustPhysicalPlans`），新代码在每个跟不了的 Go 分支（index join、MPP、TiFlash 的 `Attach2Task`、shuffle）上各标一个。`scripts/stub_ratchet.tsv` 相应调高，净增的 4 个标注在 PR 正文逐条列出。

## 6. 共享修改的审计（N1 §5，映射规则 M-FT / M-SHARE）

| Go 位置 | 内容 | 结论 | 处理 |
|---|---|---|---|
| `exhaust_physical_plans.go:2131` | `p.PreferJoinType = 0` | 写逻辑节点自己 | `&mut LogicalJoin`，照写 |
| `GetMergeJoin` `:205-247` | 新 join 的 key、条件由新切片组成（`getNewJoinKeysByOffsets` 等新建） | S | 照写 |
| `moveEqualToOtherConditions` `:85-134` | `append(p.OtherConditions[:len:len], ...)`（三下标切片，强制复制） | S | 新 `Vec` |
| `getEnforcedMergeJoin` `:353-389` | 同上，`offsets` 重排新切片 | S | 照写 |
| `util.go:217-234` | `BuildPhysicalJoinSchema` 先 `Clone` 列、再改 NOT NULL | S | 新 `Arc<Column>` |
| `task.go:202-204` | `SetChildren` 写 join 自己 | 计划节点 | `make_mut_plan`（M-PLAN） |
| `resolve_indices.go` | 原地改 key、条件、schema 的列下标 | 计划节点 | 在独占的计划上改，key 换成新 `Arc<Column>` |
| `physical_plans.go:1472-1494` | `cloneWithSelf` 用 `CloneExprs` / `CloneCols` 复制 | 表达式不可变 | `Arc::clone`（M-EXPR） |

## 7. 测试计划

### 7.1 Go 单测

`exhaust_physical_plans_test.go` 中 join 相关的用例依赖 `testkit` 建表和 `EXPLAIN`，不手工翻译，改为 govec 记录（§7.2）。

### 7.2 govec

在已有领域上加 join 用例，不新建领域（tracker `govec/domains/`）：

| 领域 | 新增记录 | 内容 |
|---|--:|---|
| `physops` | 1500（op `exhaust_join`） | 随机生成的 join（7 种连接类型、0–3 个等值条件（含 null-eq）、NAAJ 条件、左 / 右 / 其他条件、子节点顺序属性、所需属性（任务类型、期望行数、排序、MPP 分区）、join hint 位、MPP 开关、`tidb_opt_enable_hash_join`、hash join 并发；子节点为 TiKV / TiFlash 的 DataSource 等），比较 `exhaustPhysicalPlans4LogicalJoin` 的全部候选（类型、key、条件、子节点所需属性、`CompareFuncs`、`Desc`、`UseOuterToBuild`、`InnerChildIdx`、统计信息）、`hint_can_work` 与 hint 告警 |
| `costver2` | 600（op `join`） | hash join / merge join 的代价 v2，两侧子节点的代价与行数、并发、落盘 |
| `findbest` | 51（1 条建表记录 + 50 条 join 查询） | 从 SQL 经 `FindBestTask` 到物理计划，比较整个计划树；join 查询起初用 `join_rules` 选项屏蔽 VSJ-01 尚未完全移植的逻辑规则，VSJ-01（join 的逻辑优化方法）合入时已去掉（§10.2 第 3 条） |
| `postprocess` | 726（1 条建表 + 25 条计划 + 100 条缺列 + 600 条 `join_resolve`） | 后处理后的计划（含 `ResolveIndices`）；缺列时的错误；`join_resolve` 直接对随机构造的 hash / merge join 跑 `ResolveIndices` |

回放 0 差异（arm64）。`findbest` 的 `EXPECTED_BLOCKED` 不变（D09.3 6 条）。amd64 向量来自 tracker CI 的产物，不从 arm64 改名。

**覆盖说明**：

- 只在 FindBestTask 中被调用的 `Clone`、`MemoryUsage`、`ExtractCorrelatedCols`、`Attach2Task` 在 `physops` 的覆盖中列为豁免（理由：由本 spec §7.3 的单元测试覆盖，`Attach2Task` 另经 `findbest` / `postprocess` 的 join 记录覆盖）。
- `hasMPPJoinHints`、`isJoinHintSupportedInMPPMode`、两个 `Init` 由 `exhaust_join` 记录走到，不单列。
- **merge join 从 SQL 走不到**：v8.5.8 中 merge join 需要 key 上的索引顺序或 `MERGE_JOIN` hint；Rust 解析器还不解析 hint（D02.2），而带索引的 join 停在 index join 的边界（§4.4）。merge join 由 `physops`、`costver2`、`join_resolve` 覆盖。
- **USING / NATURAL 的查询从 `findbest` 中去掉**：Rust 的 join 构建器在 USING / NATURAL join 上比 Go 多建一个 `Projection`，属于逻辑构建（VSJ-01 / D09.3），不是物理部分的差异；本项不修，作为发现报告（§9 第 1 条）。
- **`postprocess` 中带 join 的计划不跑根节点的 `ToPB`**：Go 的 `PhysicalHashJoin.ToPB`（`X`）先递归子节点，出错文本与 Rust 的默认实现不同；`ToPB` 只有 TiFlash 用，排除。

### 7.3 单元测试

`crates/planner/src/core/physical_join_tests.rs`：

- 没有索引时得到 merge join 与两个方向的 hash join；`MERGE_JOIN` hint 只保留 merge join（含强制的那个）。
- index join 边界：内侧 join key 上有索引时 `blocked-by:D10.3`，索引不在 join key 上时不停；带 `INL_JOIN` hint 时 `blocked-by:D10.3`。
- MPP 允许且子节点有 TiFlash 路径时 `blocked-by:DEF.MPP`。
- 两个 join 的 `Attach2Task`；TiFlash 的 hash join `blocked-by:DEF.MPP`。
- `optimize_by_shuffle4_merge_join`：并发 1、子节点不是排序、两个排序（`blocked-by:D09.0`）。
- `ResolveIndices`：hash join 乱序输出、merge join 有重复列、semi 类连接的匹配列不对、缺列的错误、merge join 乱序出错。
- `BuildPhysicalJoinSchema` 去掉内侧的 NOT NULL。
- `Clone` 不复制 `IsNullEQ`（照 Go）；`MemoryUsage` 照 Go 的计数（§8 第 3 条）；`ExtractCorrelatedCols` 的顺序。

`tests/join_build.rs` 中"`exhaust` 停在 D10.3"的断言删去（已移植）。

## 8. 与 Go 的已知差异

1. **`runtimeFilterList`**（`physical_plans.go:1027` 一类的字段，hash join 的运行时过滤）：不带。只用于 TiFlash MPP join，tidb-rs 的计划上总是 nil，没有可见差异。
2. **`cloneWithSelf` 不复制 `IsNullEQ`**（`physical_plans.go:1472-1494`）：Go 如此，Rust 照抄（克隆出的 join 的 `IsNullEQ` 为空）。克隆只用于计划缓存与 `FindBestTask` 的计划复用，`IsNullEQ` 只在集合运算的 join（D09.5）中非空。照 Go，不是差异。
3. **`basePhysicalJoin.MemoryUsage` 把 `cap(RightNAJoinKeys)` 算两次、不算 `cap(RightJoinKeys)`**（`physical_plans.go:1514-1577`）：Go 的写法如此，照抄；只影响计划缓存的内存估计。
4. **EXPLAIN**：`PhysicalHashJoin` / `PhysicalMergeJoin` 的 `ExplainInfo` 属于 VSJ-07，本项中走默认实现（空字符串）。路由器在 VSJ-07 才放开 `JOIN`（规则 b），生产路径上不会出现 join 的 EXPLAIN 输出。VSJ-07 的完成条件包括这两个函数。
5. **`ToPB`**：`PhysicalHashJoin.ToPB`（`plan_to_pb.go:533`，`X`）不移植，走默认实现报错；TiKV 协处理器没有 join 算子，非 MPP 路径不会调用。
6. **MockOnlyEnableIndexHashJoin failpoint**（`exhaust_physical_plans.go:2119-2124`）：Go 测试用，不带。

## 9. 发现

1. **USING / NATURAL join 多一个 `Projection`**：Rust 的 join 构建（D09.3 第 A 部分）在 USING / NATURAL 上比 Go 多建一个 `Projection`（在 `findbest` 比较中发现）。不是物理部分的问题，交给 VSJ-01 / D09.3 跟进；本项的 govec 中不含这类查询。
2. **屏蔽谓词下推时 inner join 的 ON 条件留在 `Selection` 中**：Go 与 Rust 相同，记录在此以免误读 `findbest` 的 join 记录。
3. merge join 从 SQL 走不到（§7.2）。

## 10. 决定

### 10.1 需要负责人决定

无（本项不引入用户可见的与 Go 不同的行为；生产路径上 join 仍在 VSJ-07 之前回退原型）。

### 10.2 维护者已定（Maya 2026-12-05 确认，含规则 a 的修改）

1. **规则 a 的修改提议（§4.4）**：本项删除 `logical_join.rs` 的整函数桩，把边界收窄到 `tryToGetIndexJoin`，并在能从 Go 代码证明候选为空时照 Go 返回空。理由：规则 a 担心的"所有 join 停在桩上"不会发生（没有索引的 join 照常得到 hash / merge join），而且这样 VSJ-03 的 hash / merge 候选可以经 `findbest` 从 SQL 验证；可能有 index join 候选的 join 仍停在 `blocked-by:D10.3`，与整函数桩的效果相同。若维护者坚持规则 a 原文，恢复整函数桩即可（`LogicalJoin.ExhaustPhysicalPlans` 一处），其余不变。
2. **3 个函数从 VSJ-05a 移到 VSJ-03**（§3.2）。
3. **`findbest` / `postprocess` 的 `join_rules` 选项**：join 查询在 Go 与 Rust 两侧都屏蔽同一组逻辑规则（列裁剪、谓词下推、常量传播、外连接化简、TopN / 聚合下推、谓词化简、半连接改写、去相关），只比较物理部分。这些规则对 join 的部分属于 VSJ-01（join 的逻辑优化方法）。VSJ-01 已在 Go 生成器与 Rust 测试两侧去掉这个选项，join 查询跑全部逻辑规则，向量重新生成。
4. **USING / NATURAL 不进 govec**、**带 join 的计划不跑根节点 `ToPB`**（§7.2）。
5. **`Attach2Task` 等在 `physops` 覆盖中豁免**、`hasMPPJoinHints` / `isJoinHintSupportedInMPPMode` 不单列（§7.2）。
6. **`optimize_by_shuffle4_merge_join` 返回 `Result<(), Error>`**（§4.5）。
7. **A3**：join 的 `CloneForPlanCache` 不移植，只加可缓存谓词（§4.6）。
8. **`LogicalJoin.DeriveStats` 的 L2 说明**补一句：已有统计信息时 Go 原地改共享的 `*StatsInfo`，Rust 换一个新的 `Arc`；读统计信息的地方（join 重排的节点、本项的枚举与代价）都每次重新读 `stats_info()`，不跨 `DeriveStats` 持有旧的 `Arc`，所以差异不可见。

## 本文所用 ID

- A3：实例计划缓存的设计例外
- D02.2：解析器的其余语法（含 hint 语法）
- D04.x：排序规则
- D08.1：表达式框架；D08.12：表达式工具
- D09.0：计划构建公共部分（含 `Init`、`PhysicalShuffle`）
- D09.3：join 构建与逻辑 join 算子（第 E 部分：物理枚举用的 MPP hint 检查）
- D09.5：集合运算、CTE
- D10.1：物理算子定义与 task；D10.3：物理计划枚举（本块的 join 部分）；D10.5：代价模型；D10.9：后处理（`ResolveIndices`、EXPLAIN）；D10.10：物理属性与优化器工具
- DEF.MPP：TiFlash / MPP，推迟的范围
- VSJ-01：join 逻辑优化方法与 join 基数估算；VSJ-02：join 重排；VSJ-03：本项（issue #735）；VSJ-04：HashJoin 执行器；VSJ-05a：index join 计划部分；VSJ-07：join 与 BatchPointGet 的 EXPLAIN、路由器放开 `JOIN`
- N1：计划表示的设计（arena 与 `PlanId`、`Arc` 计划树）
- M-SELF、M-CTX、M-EXPR、M-PLAN、M-FT、M-SHARE、M-IFACE、M-LOCK：`docs/porting/mappings.md` 中的映射规则
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
- S：共享修改审计的结论"新建的或已复制的对象"
- X：不移植（`functions.tsv` 的 `not_ported` 列）
