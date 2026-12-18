# D10.3 物理 join：HashJoin / MergeJoin 的枚举、代价与列下标（spec，VS-Join 工作项 VSJ-03）

状态：待评审（VSJ-03，issue #735；index join 的计划部分见 §11，VSJ-05a，issue #748）。块：D10.3（物理计划枚举）的 join 部分，连带 D10.1（物理 join 算子与 task）、D10.5（代价 v2）、D10.9（`ResolveIndices`）、D09.0（`Init`、`BuildPhysicalJoinSchema`、merge join 的 shuffle）的 join 行，以及 D09.3 第 E 部分（两个 MPP hint 检查）。crate `tidb-planner`。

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

## 11. index join 的计划部分（VS-Join 工作项 VSJ-05a，issue #748）

状态：已实现，待评审。本节补 §1 第 5 步：IndexJoin / IndexHashJoin / IndexMergeJoin 的候选枚举、内侧访问路径与区间、代价 v2、`Attach2Task`、`ResolveIndices`、克隆与内存大小，以及计划缓存的 index join 区间重建。执行器（VSJ-05b）不在本项。

### 11.1 Go 里做什么

`tryToGetIndexJoin`（`exhaust_physical_plans.go:1649-1689`）对连接类型允许做外侧的每一侧调用 `getIndexJoinByOuterIdx`（`:743-788`）：

1. **内侧形态**（`extractIndexJoinInnerChildPattern`，`:861-891`）：内侧必须是 DataSource；`tidb_enable_inl_join_inner_multi_pattern` 打开时，也可以是 DataSource 上的 Selection / Projection / Aggregation 链。
2. **访问路径**：int handle 是内侧 join key 时走 `buildIndexJoinInner2TableScan`（`:898-996`），否则（以及 common handle、索引路径）由 `getBestIndexJoinPathResult`（`index_join_path.go`）对每条路径跑 `indexJoinPathBuild`：哪些 join key 和下推的 eq / in 条件能组成区间，下一列上的比较条件（`ColWithCmpFuncManager`，执行时按外侧行填值），模板区间（`appendTailTemplateRange`），再按 `indexJoinPathCompare` 选最优。index 路径走 `buildIndexJoinInner2IndexScan`（`:998-1056`）。按扫描比例剪枝（`shouldPruneIndexJoinByScanRatio` 等）在其中。
3. **内侧 task**：`constructInnerTableScanTask` / `constructInnerIndexScanTask` 建内侧的 reader，`constructIndexJoinInnerSideTask`（含聚合检查的变体）把 Selection / Projection / Aggregation 套回去。
4. **候选**：`constructIndexJoin`（`:477-604`）、`constructIndexHashJoin`、`constructIndexMergeJoin`（需要内侧保序，比较外侧 key 是否是所需顺序的前缀）。
5. **hint 与变量**：`handleForceIndexJoinHints`（强制 hint，找不到候选时告警）、`handleFilterIndexJoinHints`（`NO_INDEX_*` hint）、`filterIndexJoinBySessionVars`（`tidb_enable_index_merge_join`）。

另外：`getIndexJoinCostVer2`（`plan_cost_ver2.go:655-728`）与三个 `GetPlanCostVer2`；三个 `Attach2Task`（`task.go`，只读外侧 task，内侧计划已建好）；`PhysicalIndexJoin.ResolveIndices`（`resolve_indices.go:263-357`，含 `CompareFilters` 的列下标）；`Clone` / `MemoryUsage`；`rebuildRange` 的 index join 一支（`plan_cache_rebuild.go:77-101`，可变区间按本次执行的参数重建并写进内侧扫描）。`findBestTask` 对内侧子节点所需属性为 nil 的情况直接返回（index join 的内侧自己建计划）。

### 11.2 函数清单与划分

`functions.tsv` 中 item 为 VSJ-05a 的 66 行（2,187 行 Go）：

| 块 | 个数 | 内容 | Rust 文件 |
|---|--:|---|---|
| D09.0 | 3 | 三个 `Init` | `core/initialize.rs` |
| D10.1 | 9 | `Clone`、`MemoryUsage`、`Attach2Task`；`PhysicalTableScan.ResolveCorrelatedColumns`（保留桩，§11.10 第 1 条） | `core/physical_plans.rs`、`core/task.rs` |
| D10.2 | 24 | `index_join_path.go` 全部 23 个函数、`getIndexCandidateForIndexJoin` | `core/index_join_path.rs`、`core/find_best_task.rs` |
| D10.3 | 24 | `exhaust_physical_plans.go` 的 index join 部分；`constructInnerUnionScan` 为桩（§11.4） | `core/exhaust_physical_plans.rs` |
| D10.5 | 5 | 代价 v2 | `core/plan_cost_ver2.rs` |
| D10.9 | 1 | `PhysicalIndexJoin.ResolveIndices` | `core/resolve_indices.rs` |

移植 64 个，桩 2 个。converge：D09.0 3/3、D10.1 8/9（1 桩）、D10.2 24/24、D10.3 23/24（1 桩）、D10.5 5/5、D10.9 1/1。

另外随本项改动的已移植函数：`findBestTask` 的 nil 属性检查（`find_best_task.rs`，原 `child_req_prop` 桩）、`propagateProbeParents` 的 index join 一支（`optimizer.rs`）、`updateRange` 与 `rebuildRange` 的 index join 一支（`plan_cache_rebuild.rs`）、`plan.rs` 中 `optimizeByShuffle` 的 IndexJoin 一支、`plan_cache_heap_size.rs` / `plan_cacheable_checker.rs` 的三个 join 分支（A3）。

### 11.3 Go → Rust 的结构映射

- **区间**：Go 的 `ranger.MutableRanges` 接口（`ranger.Ranges` 或 `*mutableIndexJoinRange`）写成枚举 `IndexJoinRanges { Ranges, Mutable }`（M-IFACE）：`ranger::MutableRanges` trait 的重建拿的是 `dyn PlanContext`，index join 区间的重建需要规划器的上下文（`indexJoinPathBuild`）。
- **三个算子**：`PhysicalIndexJoin` 以 `base_join: BasePhysicalJoin` 嵌入（与 §4.1 相同），`PhysicalIndexHashJoin` / `PhysicalIndexMergeJoin` 以字段 `index_join` 嵌入 `PhysicalIndexJoin`，`Deref` / `DerefMut` 对应 Go 的嵌入（M-SELF）。`innerPlan` 是 `Option<PhysicalPlanRef>`，跟着内侧子节点（Go 的指针就是子节点本身）。
- **`ColWithCmpFuncManager`**：同一路径建出的候选共享一个 `Arc`，与 Go 共享指针相同；`ResolveIndices` 用 `Arc::make_mut` 改计划自己的副本（§11.9 第 7 条）。`compareFuncs` 中 Go 的 nil 函数写成 `None`。`BuildRangesByRow` 的求值状态 `EvalState` 由调用方（执行器）传入（N4 §3.4）；Go 写共享的 `TmpConstant[i]`，这里换成装着新值的新常量。
- **访问路径**：Go 指向 DataSource 路径的 `*util.AccessPath` 写成每条路径复制一次的 `Arc`（`getBestIndexJoinPathResult`）；`indexJoinPathInfo` 只读共享。
- **nil 属性**：`findBestTask` 中内侧的 nil 属性写成 `get_child_req_props` 返回 `None`，结果 task 是 `None`，调用方在该位置放一个占位 task，index join 的 `Attach2Task` 只读外侧 task，不读它。
- **probe parents**：记录父节点的类型与外侧子节点（`ProbeParent`，不持有父节点的 `Arc`，避免环，见优化器 spec D09.13）；Apply 与 index merge reader 的分支随这两个算子。
- **内存记账**：`sc.MemTracker.Consume` 在超额时返回 tracker 的 kill 错误，Go 是 panic（N3 3.4）。`getBestIndexJoinPathResult` 对 `indexJoinPathBuild` 的错误照 Go 记日志后试下一条路径；但 kill / OOM 错误（Go 的 panic）与边界桩的 `blocked` 错误不是 Go 的 error，直接返回，语句中止，与 Go 相同。
- **`nth_plan` 的计数**：内侧子节点的 nil 属性在 Rust 中由调用方统一判断；子节点是 DataSource 时照 `findBestTask4LogicalDataSource`（`find_best_task.go:1762-1765`）先把 plan counter 减一，其他算子照 `findBestTask`（`:512-514`）不减。
- **实例计划缓存（A3）**：三个 join 的 `CloneForPlanCache` 不移植（§3.3），照 A3 spec §3.3 写成 `instance_cacheable` 谓词；Go 没有 `PhysicalIndexMergeJoin.CloneForPlanCache`，提升来的 `PhysicalIndexJoin.CloneForPlanCache` 返回 `*PhysicalIndexJoin`（§11.9 第 8 条）。

### 11.4 边界桩与棘轮

| Rust 位置 | Go 位置 | 类型 | 何时解除 |
|---|---|---|---|
| `exhaust_physical_plans.rs` `construct_inner_union_scan` | `exhaust_physical_plans.go` `constructInnerUnionScan` | 新增 `blocked-by:D09.8` | 移植 UnionScan（D09.8）时；内侧形态里不会出现 UnionScan（`LogicalUnionScan` 未移植），`extractIndexJoinInnerChildPattern` 的这一支走不到 |
| `hint/hint.rs` `restore2_join_hint` | `pkg/util/hint` `Restore2JoinHint` | 新增 `blocked-by:D13.3` | 移植 hint 还原（D13.3）时；只有"index join hint 不能用"的告警需要它 |
| `physical_plans.rs` `resolve_correlated_columns` | `physical_plans.go:1099-1126` | 保留 `blocked-by:D10.1` | 见 §11.10 第 1 条 |
| `find_best_task.rs` `child_req_prop`、`plan.rs` IndexJoin 一支、`plan_cache_rebuild.rs` `update_range`、`exhaust_physical_plans.rs` `try_to_get_index_join` 与 `index_join_candidates_provably_empty`（§4.4） | — | **删除** | 本项 |

**棘轮**：planner 区域 290 → 287（删除 5 个，新增 2 个），`scripts/stub_ratchet.tsv` 相应调低。§4.4 的"能证明为空"判断随边界桩一起删除。

### 11.5 共享修改的审计（N1 §5，映射规则 M-FT / M-SHARE）

| Go 位置 | 内容 | 结论 | 处理 |
|---|---|---|---|
| `resolve_indices.go:301-313` | 原地改 `CompareFilters` 的参数与受影响列的下标，`CompareFilters` 由同一路径的候选共享 | 共享对象 | `Arc::make_mut`，只改本计划的副本（§11.9 第 7 条） |
| `index_join_path.go` `BuildRangesByRow` | 写 `TmpConstant[i].Value` | 执行期、共享 | 换成新常量（§11.3） |
| `exhaust_physical_plans.go` `constructInnerTableScanTask` 等 | 新建扫描、reader、条件 | S | 照写 |
| `plan_cache_rebuild.go:51-75`（`updateRange`） | 写内侧扫描的 `Ranges` / `rangeInfo` | 计划节点 | `make_mut_plan`（M-PLAN） |
| `constructIndexJoin` | key、条件由新切片组成 | S | 新 `Vec` |

### 11.6 govec

tracker 已有领域上加 index join 记录（`govec/domains/findbest.go`、`postprocess.go`），arm64 向量回放 0 差异，amd64 向量来自 tracker CI 的产物：

| 领域 | 新增记录 | 内容 |
|---|--:|---|
| `findbest` | 395（`sys/index_join`：1 条建表 + 78 条查询 × 5 组选项；比 main 多 396 条，另 1 条是新内侧表 `ti5` 的建表） | 5 张内侧表（int 主键加二级索引、聚簇 common handle、前缀 / 唯一 / 复合索引、无符号 int 主键、`ti5` 的三列复合索引与前缀索引）；内连接、左 / 右外连接、semi / anti semi join（`EXISTS` / `IN` / `NOT EXISTS` / `NOT IN` 子查询），下一列上的比较条件（compare filters），常量前缀等值加下一列区间、`IN` 列表，join key 之后的前缀索引列，两侧过滤，按外侧或内侧 key 排序，三表；派生表在 join 与 DataSource 之间留下 Selection / Projection / Aggregation（含 common handle 上的聚合、`DISTINCT`、嵌套聚合）。各组选项都跑 join 的逻辑规则（VSJ-01 去掉了 `JoinRules` 屏蔽）。选项：hash join 开 / 关（`tidb_opt_enable_hash_join`）、`tidb_enable_index_merge_join`、`tidb_enable_inl_join_inner_multi_pattern` 开 / 关、`KeepOrder`。index join 节点比较 outer / inner keys、区间、`KeyOff2IdxOff`、`IdxColLens`、`CompareFilters`、两侧 hash key、代价 v2，index hash join 加 `KeepOuterOrder`，index merge join 加 `KeyOff2KeyOffOrderByIdx`、`NeedOuterSort`、`Desc`、比较函数个数 |
| `postprocess` | 比 main 多 475 条（同一组表与查询 × 2 组选项，另有缺列 0–3 个） | 后处理后的计划（`ResolveIndices`：outer / inner keys、两侧 hash key、`CompareFilters` 的参数与受影响列的下标），缺列时的错误 |

结果：`findbest` 共 2922 条（计划 2264 条、剪枝 420 条），比较的记录全部相同；`sys/index_join` 的计划中 index join 节点 113 个、index hash join 74 个、index merge join 51 个（其余为 hash / merge join 与 33 条错误）。`postprocess` 共 2367 条，比较的记录全部相同。semi / anti semi join 与 `IN` 列表的记录在 Rust 中停在子查询（D09.6）与 `IN`（D08.9）的边界，记入两个领域的 `EXPECTED_BLOCKED`（`findbest` D09.6 +30、D08.9 +20；`postprocess` 各按缺列与计划两类计入），这两个块移植后自动转为比较。

分支验证（变异）：把 `index_join_path.rs` 中下一列区间的分支（`next_col_in_range`）改成不进入，`findbest` / `postprocess` 分别有 29 / 15 条差异；前缀长度分支 5 / 2 条；所有索引列都被覆盖时把剩余过滤条件放回的分支 42 / 18 条，把 `last_col_pos == idx_cols.len()` 改成假时 panic。

**覆盖说明**：

- 不用 hint：Rust 解析器把注释 hint 当作不透明（D02.2），index join 由会话变量选出；hint 路径（强制、过滤、告警）由单元测试覆盖（`restore2_join_hint` 的边界）。
- Go 的 mock 上下文打开 `EnableChunkRPC`（`pkg/util/mock/context.go:687`），行宽按 chunk 编码计算；Rust 的 replay 原来没有设置，本项补上（`findbest` 与 `postprocess` 两处），否则代价差约 269.5。
- Go 的 govec 会话用 `rbSession(rbDefaultOpts)`，打开 `RegardNULLAsPoint` 与 `OptPrefixIndexSingleScan`（`govec/domains/rangerbuild.go:196-210`）；Rust 的 replay 原来没有设置，前缀索引列的 `not(isnull(c))` 因此留在表侧。本项在 `findbest` 与 `postprocess` 两处补上。
- 原来派生表在 Rust 中比 Go 多一个 Projection 的 9 条查询（#752）在合入 VSJ-01 后与 Go 相同，已加回 `sys/index_join`，没有排除的查询（§11.9 第 13 条）。
- `physops` / `costver2` 不加手工构造的 index join 记录：index join 的内侧需要带索引和统计信息的 DataSource，代价由 `findbest` 的 index join 节点比较。两个领域的覆盖中 index join 的函数列为豁免并写明理由。
- **所有索引列都被覆盖、却没有 join key 的出口**（`index_join_path.go` 中 `lastColPos == len(path.IdxCols)` 分支里的 `matchedKeyCnt == 0`，Rust `index_join_path.rs` 同名分支）：VSJ-05a 评审时以为 SQL 走不到。复查 Go 后结论相反，**SQL 能走到**：`tryToGetIndexJoin` 不要求 join 有等值 key，没有 join key 的笛卡尔积 join 也会对内侧的每条索引路径跑 `indexJoinPathBuild`；常量等值条件覆盖内侧二级索引的所有列时就停在这个出口，例如 `SELECT * FROM tj1, ti1 WHERE ti1.a = 1 AND ti1.b = 1`（Go 源码的注释就举了这个例子）。int handle 路径走 `buildIndexJoinInner2TableScan`，不经过这里。VSJ-05b 在 `findbest` 中加了 4 条这种查询（× 5 组选项）。但这些记录的内侧在 Rust 中走 index reader / index lookup，现在停在 D10.2（索引读取的物理计划）的边界，所以这个出口在 Rust 中暂时测不到：把它改成不返回，`findbest` 没有差异（VSJ-05b 用变异验证过）。D10.2 移植后这些记录自动转为比较。
- 规划语句走不到的 6 个函数（`BuildRangesByRow`、`CompareRow`、`Copy`、`MemoryUsage`、`mutableIndexJoinRange.CloneForPlanCache`、`Rebuild`）只由执行器、计划克隆或计划缓存调用，`findbest` 覆盖中列为豁免，由 §11.7 的单元测试覆盖。

### 11.7 单元测试

`crates/planner/src/core/index_join_tests.rs`：

- `ColWithCmpFuncManager`：`appendNewExpr` 对同一受影响列只加一次（比较函数也只一个）、`String` 的完整输出、`Copy` 互相独立且内存大小按容量计算、`CompareRow` 按受影响列的顺序比较、`BuildRangesByRow` 按外侧行求值建区间（空区间与 `(3,10)`）。
- 可变区间：开计划缓存且访问条件含参数时得到 `Mutable`；`CloneForPlanCache` 后换参数 `Rebuild` 只改克隆（区间与 `rangeInfo`），参数为 NULL 时返回 `failed to rebuild range: empty range`；不用计划缓存时是固定区间，`Rebuild` 不变。
- 三个 join 的 `Clone`（内侧计划深复制；index merge join 克隆成 index join，照 Go）与 `MemoryUsage`。
- 计划缓存重建缓存的 index join（`plan_cache_rebuild.go:86-101`）：内侧条件含参数（`t1.c1 = t2.c11 AND t2.c12 > ?`）的缓存计划，换参数后 `rebuildRange` 重建 index join 自己的区间与 `rangeInfo`（`Ranges.Rebuild`），并把新的 `rangeInfo` 写进内侧扫描（`updateRange`）；内侧扫描随后按自己（为空）的访问条件重建成全区间，`rangeInfo` 保留（§11.9 第 12 条）；缓存的计划不变。删掉 `Ranges.Rebuild` 或 `updateRange` 任一调用，这个测试都会失败（已用变异验证）。
- 按扫描比例剪枝（`shouldPruneIndexJoinByScanRatio`，`exhaust_physical_plans.go:815-839`）：非伪统计信息下比例达到阈值时去掉 index join 候选；阈值为 0、index join 探测行数不足 100000、内侧为伪统计信息、内侧实时行数未知时不剪。govec 记录都用伪统计信息，走不到这里，所以由单元测试覆盖（各个判断都用变异验证过）。

`crates/planner/src/core/physical_join_tests.rs`：内侧 int 主键是 join key 时得到 index join 与 index hash join（区间照 Go 为空，§11.9 第 9 条），打开 `tidb_enable_index_merge_join` 时得到 index merge join（`KeyOff2KeyOffOrderByIdx`、`NeedOuterSort`、比较函数）；int 主键不是 join key 时没有 index join；不能用的 `INL_JOIN` hint 停在 `blocked-by:D13.3`。

### 11.8 与 Go 的已知差异

1. **模板区间的排序规则**（`index_join_path.go:790`）：`appendTailTemplateRange` 给每个区间追加 nil collator；Rust 的区间没有 nil collator，用二进制 collator 代替。模板区间的末列是空 datum，执行时由 `BuildRangesByRow` 的结果替换，不参与比较，没有可见差异。
2. **`getColsNDVLowerBoundFromHistColl` 的遍历顺序**（`exhaust_physical_plans.go:1204-1251`）：Go 遍历 `Idx2ColUniqueIDs` map（随机顺序），Rust 的 map 按索引 id 有序，第一个匹配的索引按 id 顺序选出。Go 本身的结果在多个索引都匹配时不确定；只影响剪枝用的 NDV 下界。
3. **内存超额**：`sc.MemTracker.Consume` 超额时 Go panic，Rust 返回 tracker 的错误（N3 3.4）。
4. **`MockOnlyEnableIndexHashJoin` failpoint**（`buildIndexJoinInner2TableScan`）：Go 测试用，不带。

### 11.9 发现（Go 的问题与特殊行为，照 Go 移植）

以下 Go 的问题已登记为 #751（`upstream-pitfall`、`go-bug-kept`），tidb-rs 照 Go 移植。

1. **`ResolveCorrelatedColumns` 往共享的区间切片上追加**（`physical_plans.go:1099-1126`）：见 §11.10 第 1 条。
2. **NDV 下界的 map 遍历顺序不确定**（`exhaust_physical_plans.go:1204-1251`）：§11.8 第 2 条。
3. **`getIndexJoinCostVer2` 读从未设置的 `LeftJoinKeys` / `RightJoinKeys`**（`plan_cost_ver2.go:694`、`:698`）：`constructIndexJoin` 只设置 `OuterJoinKeys` / `InnerJoinKeys`，hash 表代价中的 key 个数总是 0；`LeftConditions` / `RightConditions` 不论 `InnerChildIdx` 都当作 build / probe 的过滤条件（`:666`）。照 Go。
4. **`indexJoinPathTmpInit` 在排序规则推导出错时解引用 nil**（`index_join_path.go:502`）：Go 记一条错误日志后读 nil 结果（panic）；Rust 同样记日志后 panic。
5. **`PhysicalIndexHashJoin.Clone` 克隆两次 base**（`physical_plans.go:1816-1834`）：先克隆 `basePhysicalJoin`，再整体用 `PhysicalIndexJoin.Clone` 的结果覆盖；照 Go（第一次克隆的错误仍先返回）。
6. **模板区间的 nil collator**（`index_join_path.go:790`）：§11.8 第 1 条。
7. **`ResolveIndices` 原地改共享的 `CompareFilters`**（`resolve_indices.go:301-313`）：同一路径的多个候选共享 `CompareFilters`，Go 对其中一个计划解析下标会改到其他候选；最终只有选中的计划被解析，没有可见影响。Rust 改本计划的副本。
8. **`PhysicalIndexMergeJoin` 没有 `Clone`**（`plan_clone_generated.go:336`、`:363` 只有 index join 与 index hash join）：提升来的 `PhysicalIndexJoin.Clone` 返回 `*PhysicalIndexJoin`，index merge join 的字段丢失。照 Go。
9. **int handle 内侧的区间被遮蔽**（`exhaust_physical_plans.go:954`）：`buildIndexJoinInner2TableScan` 在 int handle 分支中用 `:=` 声明新的 `ranges`（整个 int 区间），遮蔽了外层的 `ranges`，所以 index join 拿到的是外层的空 `ranges`（`EXPLAIN` 与执行器靠内侧扫描自己的区间）。照 Go，`findbest` 记录中可见。
10. **`rebuildChildTasks` 遇到 nil 属性**（`find_best_task.go:147-176`）：`nth_plan` 下内侧子节点的 task 为 nil；Rust 用占位 task，index join 的 `Attach2Task` 不读它。
11. **内侧 task 为 nil 时 `constructIndexJoin` panic**（`exhaust_physical_plans.go:590`，`innerTask.Plan()`）：调用方总是先检查内侧 task，走不到。
12. **计划缓存的区间被覆盖**（`plan_cache_rebuild.go:86-101`）：`rebuildRange` 先把可变区间写进内侧扫描（`updateRange`），随后又对子节点递归 `rebuildRange`，内侧扫描按自己的访问条件重建区间，覆盖刚写入的值。照 Go。
13. **（tidb-rs 自己的）派生表多一个 Projection**（#752）：属于逻辑优化，合入 VSJ-01 后已与 Go 相同，查询已加回 govec（§11.6）。
14. **（tidb-rs 自己的）govec replay 缺 `EnableChunkRPC`、`RegardNULLAsPoint`、`OptPrefixIndexSingleScan`**：§11.6，已补。

### 11.10 维护者已定与待决问题

1. **`PhysicalTableScan.ResolveCorrelatedColumns` 保留桩**（`physical_plans.go:1099-1126`）：它在 VSJ-05a 的清单中，但只有执行器（index join 内侧与 Apply 的重建区间）调用，需要 `SubstituteCorCol2Constant`（D08.12）与执行器的求值状态 `EvalState`；Go 的实现还往 `ts.Ranges` 的共享切片上追加（§11.9 第 1 条）。**维护者已定（Maya，2026-12-05）：归 VSJ-05b（执行器）**，本项保留原来的 `blocked-by:D10.1` 桩；`specs/VS-Join/functions.tsv` 中这一行已改为 VSJ-05b。它同时列在第一个垂直切片的 `functions.tsv`（VS1-27，已完成，当时记为桩）中，tracker 的 `part_funcs.tsv` 不允许一个函数属于两个部分，所以本项导入 tracker 时只导入其余 65 个，这一行留在 VS1-27。
2. **hint 路径的验证**：hint 由 D02.2 解析之前，index join hint 的强制 / 过滤 / 告警只有单元测试，没有 govec；D02.2 合入后在 `findbest` 中补带 hint 的记录。维护者已定：本项不等 D02.2，用会话变量覆盖 index join 的选择；hint 的 govec 记录由 VSJ-09（join hint）补。
3. **派生表比 Go 多一个 `Projection`**（逻辑阶段，与 index join 无关）：子集列、聚合函数列和外侧派生表的几种形状下，tidb-rs 的逻辑计划比 Go 多一个 `Projection`。归因见 #752。合入 VSJ-01（#745）后复查：这些查询的计划都与 Go 相同，已加回 `sys/index_join`。

## 12. join 与 BatchPointGet 的 EXPLAIN，路由器放开 JOIN（VS-Join 工作项 VSJ-07，issue #782）

状态：已实现，待评审。第一期验收（plan §6.2，集群上 `tools/ab` 对比）由维护者在合入前运行，本项没有运行。

### 12.1 范围

`specs/VS-Join/functions.tsv` 中 item 为 VSJ-07 的 16 个函数（284 行 Go）：

| 块 | 函数 | Rust 位置 |
|---|---|---|
| D09.3 | `LogicalJoin.ExplainInfo`（`logical_join.go:180`） | `crates/planner/src/logicalop/logical_join.rs`，替换原来的 `blocked-by:D10.9` 桩 |
| D10.8 | `BatchPointGetPlan.ExplainInfo` / `ExplainNormalizedInfo` / `OperatorInfo`（`point_get_plan.go:553-580`） | `crates/planner/src/core/point_get_plan.rs` |
| D10.9 | `BatchPointGetPlan.AccessObject`（`access_object.go`） | `crates/planner/src/core/access_object.rs` |
| D10.9 | `PhysicalHashJoin` / `PhysicalIndexJoin` / `PhysicalMergeJoin` 的 `ExplainInfo`、`ExplainNormalizedInfo`、`explainInfo`，`PhysicalIndexMergeJoin` 的 `ExplainInfo`、`ExplainNormalizedInfo`（`explain.go`） | `crates/planner/src/core/explain.rs`；`physical_plans.rs` 中各 join 的 `PhysicalPlan` 实现把 `explain_info` / `explain_normalized_info` 分派过去（`PhysicalIndexHashJoin` 用嵌入的 `PhysicalIndexJoin` 的方法，Go 的方法提升） |

converge（`--part specs/VS-Join/functions.tsv --item VSJ-07`）：D09.3 1/1、D10.8 3/3、D10.9 12/12。

### 12.2 本项另外接上的部分

1. **EXPLAIN 树的 Build / Probe 标签**：`FlatPhysicalPlan.flattenRecursively`（`flat_plan.go:265-299`）原来只移植了 `PhysicalLocalIndexLookUp` 一支，本项补上 `PhysicalHashJoin`（看 `UseOuterToBuild` 与 `InnerChildIdx`）、`PhysicalMergeJoin`（右外连接时左边是 Build）、`PhysicalIndexJoin` / `PhysicalIndexMergeJoin` / `PhysicalIndexHashJoin`（内侧是 Probe）。`PhysicalApply` 一支随 Apply 移植。没有这一步，join 的子节点没有 `(Build)` / `(Probe)` 后缀，也不按 build 侧在前调整顺序。
2. **`common_plans.rs` 的 `getOperatorInfo`**：BatchPointGet 一支原来是 `blocked-by:D10.9` 桩，现在照 Go 输出 `AccessObject().String()` 与 `OperatorInfo(false)`（`EXPLAIN FORMAT = 'dot'` / `tidb_json` 等用到）。
3. **`executorBuilder.buildHashJoin`**（D12.6，VSJ-04 留下的 `blocked-by:D10.1` 整函数桩）：VSJ-03 已合入物理 `PhysicalHashJoin`，路由器放开 JOIN 后会话层的 hash join 必须能执行，所以本项接上：建两个子执行器，然后照 Go 选 build / probe 侧、算 key 下标与类型（`SetFlag` 与等值条件的排序规则）、每个 probe worker 一个 `joiner`、`HashJoinCtxV1` 与 worker，最后 `new_hash_join_v1_exec`。`tidb_hash_join_version = optimized`（`UseHashJoinV2`）时 Go 还要看 `IsHashJoinV2Supported()` 与 `CanUseHashJoinV2()`，两者都属于 hash join v2（未移植），所以这一支在建子执行器之前停在 `blocked-by:D12.6`。默认值 `legacy` 不受影响。
4. **路由器**（`crates/poc/session/src/router/precheck.rs`，plan §4.1 规则 b）：`single_table()` 换成按 FROM 子句遍历的检查，`JOIN`（内连接、左 / 右外连接、逗号连接、`USING` / `NATURAL`）交给新栈；ON 条件和其他表达式一样过表达式检查（子查询、未移植的函数、用户变量、参数标记照旧拒绝），表名照旧检查 `AS OF`。派生表（`FROM (SELECT ...)`，包括 join 中的派生表）仍然拒绝，归 VSJ-12。新栈还不支持的 join 形态都在打开执行器之前停在 `blocked`（1235），fallback 模式下回退到原型；会话回退测试 `every_fallback_point_restores_the_session` 的 join 用例换成 hash join v2（D12.6）与 index merge join（D12.7）两个边界。

### 12.3 边界桩与棘轮

- 删除：`logical_join.rs` `explain_info`（D10.9）、`common_plans.rs` BatchPointGet 的 EXPLAIN 分支（D10.9）、`builder.rs` `build_hash_join` 整函数桩（D10.1，计 2 处）。
- 新增：`build_hash_join` 中 `UseHashJoinV2` 一支（`blocked-by:D12.6`，hash join v2）。
- 棘轮：executor 108 → 107，planner 279 → 277，合计 454 → 451。

### 12.4 govec

tracker 的 `explain` 领域（`govec/domains/explain.go`）：

- `plan` 新增 join 记录：hash join（等值、笛卡尔积、其他条件、左 / 右外连接）、merge join、index join / index hash join（内侧表、索引回表、Selection），五种格式（row / brief / verbose / dot / tidb_json），以及 redact 与 `IgnoreInlistPlanDigest` 变体；打开 `tidb_enable_index_merge_join` 的 index merge join 记录（row / brief / verbose）。记录显式设置 join 相关的会话变量（`opts.join`：`EnableINLJoinInnerMultiPattern`、`EnableIndexMergeJoin`），因为 `fbSession` 的上下文由多个领域共享。
- 会话测试用的两张表（`sbtest1(id BIGINT NOT NULL PRIMARY KEY, c CHAR(120))`、`t2(a INT, b INT, KEY idx_a (a))`）上的 12 条语句（含 BatchPointGet），row 与 brief 两种格式，来源 `sys/session_join_plan`，会话测试的期望文本直接取自这些记录。
- 新操作 `ljoin`：建出逻辑计划（`PlanBuilder.Build`，ONLY_FULL_GROUP_BY），前序遍历每个 `LogicalJoin` 的 `ExplainInfo`，14 条。
- 覆盖：`plan` 的 GoFuncs 加上本项的 15 个 D10.8 / D10.9 函数，`ljoin` 覆盖 `LogicalJoin.ExplainInfo`；`postprocess_exempt.go`、`fastplan.go`、`selectbuild_exempt.go` 中这些函数的豁免删除。
- arm64 本地生成 371 → 609 条，Rust 回放（`crates/planner/tests/govec_explain.rs`，新增 `ljoin` 与 `opts.join`）0 差异。amd64 向量等 tracker CI 生成后入库。

### 12.5 测试

- 会话测试（`crates/session/src/tests/join_results.rs`，新栈，严格模式）：
  - `joins_return_go_rows_and_columns`：merge join（内连接）、hash join（内连接、左外连接、右外连接、两个点查的笛卡尔积、内侧是表达式的左外连接）、index hash join（外侧索引回表；左外连接；内侧索引回表）、index join、BatchPointGet，比较全部行和结果列的元数据（列名、原列名、表别名、原表名、库名、类型、长度、小数位、flag、字符集）。期望的元数据取自 Go 对同样两张表、同样语句的 `planner.Optimize` 输出（`colNames2ResultFields` 用计划 schema 列的 `RetType`），例如左外连接内侧的 `id` 去掉 NOT NULL（flag 4099 → 4098）。hash join 的输出顺序不固定，join 的行排序后比较；BatchPointGet 按 `IN` 列表去重后的顺序。
  - `explain_of_joins_is_go_text`：上面每条语句的 `EXPLAIN` 与 `EXPLAIN FORMAT = 'brief'`，整行比较 Go 的文本。
- `every_fallback_point_restores_the_session`：join 用例见 §12.2 第 4 条。
- 路由器单测（`crates/poc/session/src/router/tests.rs`）：join 语句改为走新栈；新增拒绝用例：join 中的派生表、ON 中的子查询、ON 中未移植的函数、`AS OF`、用户变量、参数标记。
- 会话测试的模拟 coprocessor 补上 `IntIsNull`（TiKV `int_is_null`），hash join 下推的 `not(isnull(...))` 要用。

### 12.6 与 Go 的已知差异

1. **`PhysicalHashJoin.explainInfo` 不输出 runtime filter**（`explain.go:729-737`）：`runtimeFilterList` 只在 TiFlash MPP 的 hash join 上生成（DEF.MPP），Rust 不带这个字段，等同于 Go 的空列表。
2. **`UseHashJoinV2` 时停在 `blocked`**（§12.2 第 3 条）：已由 hash join v2 spec（`specs/D12.6-hash-join/v2-spec.md`）Part 0 收窄为与 Go 相同的条件——`IsHashJoinV2Supported()`（恒为真）且 `CanUseHashJoinV2()`（已移植）时才停在 `blocked-by:D12.6`，其余 hash join 照 Go 走 v1。v2 执行器移植之前，这些 join 回退，不会给出不同的结果。
3. **分区表的 BatchPointGet**：`AccessObject` 照 Go 读 `PartitionIdxs`；分区裁剪结果不写回计划（D10.8 spec §9 第 1 条），分区表的批量点查本身停在 D06.4，到不了 EXPLAIN。

### 12.7 发现

没有复现到 Go 的错误结果。

### 12.8 待决问题（维护者）

1. `buildHashJoin` 属于 VSJ-04 的函数清单，本项把它的桩接上（§12.2 第 3 条），是否按此归属记录。
2. `flattenRecursively` 属于第一个垂直切片已完成的函数（L2），本项补上 join 分支，标注仍是 L2（Apply 等分支随其算子）。

## 本文所用 ID

- A3：实例计划缓存的设计例外
- D02.2：解析器的其余语法（含 hint 语法）
- D09.8：UnionScan 等其余逻辑算子
- D09.13：优化器驱动（probe parents）
- D10.2：FindBestTask 与访问路径
- D13.3：hint 的还原与告警
- N3：内存记账的设计；N4：表达式求值状态的设计
- VSJ-05b：index join 执行器
- D04.x：排序规则
- D08.1：表达式框架；D08.12：表达式工具
- D09.0：计划构建公共部分（含 `Init`、`PhysicalShuffle`）
- D09.3：join 构建与逻辑 join 算子（第 E 部分：物理枚举用的 MPP hint 检查）
- D09.5：集合运算、CTE
- D10.1：物理算子定义与 task；D10.3：物理计划枚举（本块的 join 部分）；D10.5：代价模型；D10.9：后处理（`ResolveIndices`、EXPLAIN）；D10.10：物理属性与优化器工具
- DEF.MPP：TiFlash / MPP，推迟的范围
- D06.4：分区表；D10.8：点查与批量点查；D12.6：hash join 执行器；D12.7：index join 执行器
- VSJ-12：派生表
- VSJ-01：join 逻辑优化方法与 join 基数估算；VSJ-02：join 重排；VSJ-03：本项（issue #735）；VSJ-04：HashJoin 执行器；VSJ-05a：index join 计划部分；VSJ-07：join 与 BatchPointGet 的 EXPLAIN、路由器放开 `JOIN`
- N1：计划表示的设计（arena 与 `PlanId`、`Arc` 计划树）
- M-SELF、M-CTX、M-EXPR、M-PLAN、M-FT、M-SHARE、M-IFACE、M-LOCK：`docs/porting/mappings.md` 中的映射规则
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
- S：共享修改审计的结论"新建的或已复制的对象"
- X：不移植（`functions.tsv` 的 `not_ported` 列）
