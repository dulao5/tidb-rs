# D09.10 join 重排与外连接消除（spec，VS-Join 工作项 VSJ-02）

状态：待评审（VSJ-02，issue #727）。块：D09.10（join 重排与 join 消除，ROADMAP P3），连带 D09.9 第 2 部分（聚合推过 join、多个 max/min 用 join 连接）与 D00.3 的 `intset`（#718 已移植，本项只做收敛）。crate `tidb-planner`。

相关：[VS-Join 计划](../VS-Join/plan.md) §4.2、[VS-Join 任务表](../VS-Join/tasks.md) VSJ-02 行、[D09.3 spec](../D09.3-join-build/spec.md)（`LogicalJoin` 的表示）、[D09.9 spec](../D09.9-agg-rules/spec.md)（§3.2 第 2 部分、§4.3、§4.4）、[D09.13 spec](../D09.13-optimizer/spec.md)（规则表）、[D00.3 日志 spec](../D00.3-logging/spec.md)（规则 12 日志逐字对齐）、[N1 计划表示](../exceptions/N1-plan-representation/spec.md)（§4 摘出分派、§5 共享修改审计）、[映射规则](../../docs/porting/mappings.md)。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/planner/core/`，另有说明的除外。行号对照参照树 `scripts/tidb-reference.sh`。

## 1. 这个块在 Go 里做什么

两条逻辑改写规则，加 D09.9 第 2 部分的两处 join 改写，都只改写 SELECT 的逻辑计划：

| 规则（`Name()`） | Go 文件 | 作用 |
|---|---|---|
| `JoinReOrderSolver`（`join_reorder`） | `rule_join_reorder.go:265-280`；新框架 `joinorder/{conflict_detector.go, join_order.go, util.go}` | 把相连的 inner / left / right outer join 收成一个 join 组，按代价（子树行数之和）重新决定 join 顺序 |
| `OuterJoinEliminator`（`outer_join_eliminate`） | `rule_join_elimination.go` | 外连接的上层不用内表的列、且内表的 join key 是唯一键（或唯一索引），或者上层只有对重复不敏感的聚合时，去掉外连接，只留外表 |
| `AggregationPushDownSolver` 第 2 部分 | `rule_aggregation_push_down.go:222-364`、`:495-559` | `tidb_opt_agg_push_down = ON` 时把可分解的聚合推到 join 的一侧（eager aggregation） |
| `MaxMinEliminator` 第 2 部分 | `rule_max_min_eliminate.go:49-63`、`:293-328` | 多个 max/min 拆成多个单函数聚合后，用笛卡尔积 inner join 连起来 |

**新框架是 v8.5.8 的默认。** `JoinReOrderSolver.Optimize`（`rule_join_reorder.go:270-280`）在 `tidb_opt_enable_advanced_join_reorder = ON`（默认）时只调用 `joinorder.Optimize(p)` 并返回 `planChanged = false`，不写 trace；`OFF` 时走旧框架（`optimizeRecursive`、`rule_join_reorder_greedy.go` 的贪心、`rule_join_reorder_dp.go` 的 DP、`rule_join_reorder_projection_inline.go` 的投影内联），旧框架整体不移植（§3.3）。

**新框架的流程**（`joinorder/join_order.go`）：

1. `optimizeRecursive`（`:227-276`）：`extractJoinGroup` 从当前节点收 join 组；只有一个顶点时递归优化子节点，带 LEADING hint 时告警 `leading hint is inapplicable, check the join type or the join algorithm hint`；多个顶点时先递归优化每个顶点，再用 `replaceJoinGroupVertexes` 把树里旧的顶点换成优化后的，然后 `optimizeForJoinGroup`。遇到 CTE 直接返回（Rust 还没有 CTE 算子，见 §5）。
2. `extractJoinGroup`（`:89-212`）：`tidb_opt_join_reorder_through_sel = ON` 且条件没有可变副作用时穿过 `Selection`（子组至少两个顶点时，把条件记进 `selConds`，组的根换成这个 Selection）；`STRAIGHT_JOIN`、非 inner/left/right、`tidb_enable_outer_join_reorder = OFF` 的外连接、`tidb_opt_advanced_join_hint = OFF` 时带 join 方法 hint 的 join、等值条件里有 `<=>`、**没有等值条件的外连接**，都当成单个顶点。带 join 方法 hint 时把左右子节点的 hint 记进 `vertexHints`；LEADING hint 指名的派生表不拆开（`IsDerivedTableInLeadingHint`）。`defer` 把本 join 的 LEADING hint 追加到结果组（包括单顶点的返回路径）。
3. `optimizeForJoinGroup`（`:306-334`）：顶点数 `> tidb_opt_join_reorder_threshold`（默认 0）用贪心，否则用 DP；结果的 schema 与原来的根不同时，在上面加一个按原 schema 输出的 `Projection`。
4. 冲突检测（`conflict_detector.go`，CD-C 算法）：`Build`（`:261-284`）先对每个顶点 `RecursiveDeriveStats`，代价 `cumCost` 是顶点子树中各节点行数之和；`buildRecursive`（`:292-354`）自底向上为每个 join 建边：inner join 每个条件一条边（`makeInnerEdge`），非 inner join 一条边（`makeNonInnerEdge`）；`makeEdgeInternal`（`:430-491`）按三张规则表（`:998-1033`）生成冲突规则（全是 inner join 时跳过）。`CheckConnection`（`:585-629`）收集能连接两个节点的所有 inner 边和至多一条非 inner 边；`MakeJoin`（`:673-725`）先建非 inner join，再把 inner 边加成 join 条件（已有非 inner join 时加成它上面的 `Selection`），然后 `RecursiveDeriveStats`，新节点代价 = 新 join 行数 + 两边代价。
5. 贪心（`joinOrderGreedy.optimize`，`:548-629`）：建图 → 按 LEADING hint 先拼出 hint 指定的子树（`buildJoinByHint`）→ 其余节点按代价稳定排序 → `greedyConnectJoinNodes`（`:631-685`）每轮从当前节点出发、选代价最小的可连接节点合并，直到没有进展；第一轮不允许笛卡尔积（`cartesianFactor = 0`），用完边之前还有剩余边时，第二轮允许无等值条件的边（因子钳为 1）。**还有边没用上时放弃重排**（`:603-618`）：打 Warn 日志 `join reorder skipped because not all edges are used`（字段 `rootID`、`nodes`、`totalEdges`、`usedEdges`、`missingEdges`、`missingDetail`、`nodeSets`、`allInnerJoin`），生产路径返回原来的根；`intest.InTest` 时改为报错 `got remaining edges during join reorder`。最后 `makeBushyTree` 两两用笛卡尔积把剩下的节点拼成浓密树。
6. DP（`joinOrderDP`，`:349-464`，只有 `tidb_opt_join_reorder_threshold` 设为不小于顶点数时才走）：按子集枚举，最优计划表 `bestPlan[mask]`；全集计划代价有限且边都用上时直接返回，否则 `buildBushyTreeFromDP`（`:782-829`）从表中挑不相交的完整子集拼浓密树；都不行时告警 `no valid join order found, the original join order will be used` 并返回原根。DP 不支持 LEADING，有 LEADING 时告警 `leading hint is inapplicable for the DP join reorder algorithm`。

**谁调用**：只有优化器驱动。规则表 `optRuleList`（`optimizer.go:78-104`）中外连接消除在谓词下推之后，join 重排在 `SyncWaitStatsLoadPoint` 之后、第二次列裁剪之前。标志位 `FlagEliminateOuterJoin` 由构建器在 LEFT/RIGHT JOIN（`logical_plan_builder.go:838`、`:843`）和 apply（`:5825`）时设置；`FlagJoinReOrder` 在非 LATERAL 的 join（`:746`）和 IN 子查询改写（`expression_rewriter.go:1282`）时设置，`StmtCtx.StraightJoinOrder` 时被 `adjustOptimizationFlags` 清掉（`optimizer.go:313`）。

## 2. 依赖

**已移植**（直接调用）：`LogicalJoin` 的结构、`Init`、`MergeSchema`、`SetPreferredJoinType`、`GetJoinKeys`、`ExtractColGroups`、`getGroupNDVs`、`BuildKeyInfo`、`BuildLogicalJoinSchema`（D09.3 第 A 部分）；`LogicalSelection`、`LogicalProjection`（含 `InjectExpr`）、`LogicalAggregation`、`DataSource`（D09.14 / D09.4）；`BaseLogicalPlan.RecursiveDeriveStats` 与各算子的 `DeriveStats`（D10.6）；`intset.FastIntSet`（#718）；表达式工具 `ExprReferenceSchema`、`ExprFromSchema`、`Schema.RetrieveColumn` / `Equal`、`ScalarFuncs2Exprs`、`IsMutableEffectsExpr`、`NewFunctionInternal`、`Column2Exprs`、`MergeSchema`（D08.1 / D08.12）；`ResetNotNullFlag`（D10.10）；`BuildFinalModeAggregation`（D10.1）；`AggFuncDesc.EvalNullValueInOuterJoin`、`IsAllFirstRow`、`NewAggFuncDesc`（D08.11）；`ExtractTableAlias`（D10.10，L2，见 §4.5）；日志宏 `tidb_base::log_warn!`（D00.3）。

**未移植**：

| 依赖 | 所属 | 用在哪里 | 处理 |
|---|---|---|---|
| `LogicalJoin.DeriveStats`、`cardinality.EstimateFullJoinRowCount` | VSJ-01（D09.3 第 B 部分 / D10.6，#710，并行进行中） | `MakeJoin` 对每个新 join 推导统计信息（`conflict_detector.go:700`） | **与 VSJ-01 重叠**：没有它任何两个以上顶点的重排都会停在 `blocked-by:D10.6`，govec 无法验证。本分支在**单独一个提交**里照 Go 移植这两个函数（L1）；VSJ-01 先合入时丢弃这个提交（维护者已定第 1 条） |
| 谓词下推、列裁剪、外连接转内连接对 join 的部分 | VSJ-01 | 规则表中在本块规则之前运行 | 端到端要等 VSJ-01；govec 从 Go 记录的输入计划开始（§7.2），不依赖它们 |
| `SessionVars.PlannerSelectBlockAsName` | D13.3（hint，派生表的查询块名） | LEADING hint 按派生表别名匹配（`util.go:183-186`、`:263-268`） | 已随 #832 第 3 步接入 `SessionVars`、`PlanBuilder::init`、`build_result_set_node` 与 `extract_table_alias`，原 `blocked-by:D13.3` 已移除（`govec_joinreorder` 3 条派生表 LEADING 记录全部打通，506/506 零差异） |
| LEADING hint 的语法（`ast.LeadingList`） | D02.2（hint 语法） | `PlanHints.LeadingList` | 已随 #832 第 2 步在 `tidb-parser` 移植 |
| `LogicalCTE` | D09.5 | `optimizeRecursive`、`doOptimize` 遇到 CTE 直接返回 | 算子还不存在，计划中不会出现；D09.5 加入 CTE 算子时必须同时在这两处加上判断（写进 D09.5 的完成条件，同 D09.9 spec §5 的做法） |

## 3. 函数清单与划分

VS-Join `functions.tsv` 中 item 为 VSJ-02 的 112 个待移植函数（2,457 行）与 58 个 `X` 行：

### 3.1 移植（112 个）

| Go 文件 | 函数数 | Rust 文件 |
|---|--:|---|
| `joinorder/conflict_detector.go` | 33 | `crates/planner/src/core/joinorder/conflict_detector.rs` |
| `joinorder/join_order.go` | 21 | `crates/planner/src/core/joinorder/join_order.rs` |
| `joinorder/util.go` | 7 | `crates/planner/src/core/joinorder/util.rs` |
| `rule_join_reorder.go`（`JoinReOrderSolver.Name`、`.Optimize`） | 2 | `crates/planner/src/core/rule_join_reorder.rs` |
| `rule_join_elimination.go` | 12 | `crates/planner/src/core/rule_join_elimination.rs` |
| `rule_aggregation_push_down.go`（`decompose`、`tryToPushDownAgg`、`getDefaultValues`、`checkAnyCountAndSum`、`makeNewAgg`、`splitPartialAgg`、`appendAggPushDownAcrossJoinTraceStep`） | 7 | 现有 `rule_aggregation_push_down.rs` |
| `rule_max_min_eliminate.go`（`composeAggsByInnerJoin`、`appendEliminateMultiMinMaxTraceStep`） | 2 | 现有 `rule_max_min_eliminate.rs` |
| `pkg/util/intset/fast_int_set.go` | 28 | `crates/base/src/intset.rs`（#718 已移植，converge 28/28） |

`splitPartialAgg` 的唯一调用方是 UNION 下推（`tryAggPushDownForUnion`，`X`），照 Go 移植，先没有调用方。

### 3.2 另外随本项移植（计入 VSJ-01）

`LogicalJoin.DeriveStats`（`operator/logicalop/logical_join.go:567-622`）与 `EstimateFullJoinRowCount`（`pkg/planner/cardinality/join.go:26-51`），见 §2 与维护者已定第 1 条。

### 3.3 不移植（`X`，58 个）

- 旧 join 重排框架 54 个（`rule_join_reorder.go` 27、`rule_join_reorder_greedy.go` 9、`rule_join_reorder_dp.go` 8、`rule_join_reorder_projection_inline.go` 12，其中投影内联只被旧框架的 `extractJoinGroupImpl` 调用）：只在 `tidb_opt_enable_advanced_join_reorder = OFF` 时运行。`JoinReOrderSolver.Optimize` 的这一支返回 `blocked-by:X`（永久不支持，§5），不静默改走新框架。
- UNION 下推 4 个（`isDecomposableWithUnion`、`pushAggCrossUnion`、`tryAggPushDownForUnion`、`appendAggPushDownAcrossUnionTraceStep`）：随 `VS-SetOp-CTE`。

## 4. Go → Rust 的结构映射

### 4.1 文件、类型与规则对象

- `joinorder` 包对应 `crates/planner/src/core/joinorder/` 模块，三个文件一一对应。`JoinReOrderSolver`、`OuterJoinEliminator` 实现 `LogicalOptRule`，替换 `optimizer.rs` 中的两个 `UnportedRule`（`OUTER_JOIN_ELIMINATOR`、`JOIN_RE_ORDER_SOLVER`）。
- 计划节点照 N1 用 `PlanId`；Go 的类型断言写成 `kind()` + `downcast`。Go 用 plan id（`p.ID()`，`i32`）做键的 map（`vertexMap`、`vertexHints`、`selConds`）照用 plan id，不用 arena 下标。
- `JoinMethodHint{PreferJoinMethod, HintInfo}` → `JoinMethodHint { prefer_join_method: u64, hint_info: Option<Arc<PlanHints>> }`（`uint` 按 M-INT 写 `u64`，与 `LogicalJoin.prefer_join_type` 一致）。

### 4.2 `*Node`、`*edge` 的指针共享（L2，节点表 / 边表）

Go 的冲突检测到处用指针，而且**有依赖共享的写**：

1. **`alignEQConds` 改写节点的计划**（`conflict_detector.go:773`、`:903`）：`checkResult.node1.p, checkResult.node2.p, ... = alignEQConds(...)` 写的是 `*Node`，这个 `*Node` 同时在贪心的 `nodes` 列表（或 DP 的 `bestPlan` 表）里。即使这次建出的 join 最后没被选中，节点的 `p` 已经换成了 `InjectExpr` 加过投影的计划。
2. **`TryCreateCartesianCheckResult` 往检测器里加边**（`:171`）：每次调用都通过 `makeEdge` 把一条空条件的 inner 边追加到 `d.innerEdges`（下标递增）。之后的 `CheckConnection` 会遍历到这些边：两个节点的并集覆盖它的 TES 且两边都相交时，它算作"已连接"的 inner 边（没有等值条件）。贪心第二轮和 DP 都会为没选中的节点对建这种边。
3. `CheckConnectionResult` 中的边、`edge.leftEdges / rightEdges` 都是指针。

Rust：`ConflictDetector` 持有节点表 `nodes: Vec<Node>` 与边表 `edges: Vec<Edge>`，Go 的 `*Node` / `*edge` 写成 `NodeId` / `EdgeId` 下标；`innerEdges` / `nonInnerEdges` 是边下标的列表，顺序与 Go 的追加顺序相同；边的 `idx`（Go 的 `uint64(len(innerEdges)+len(nonInnerEdges))`）照算。第 1 条通过下标写回节点表，所有持有这个下标的地方都看到新计划；第 2 条照样追加。没选中的 join 也照样建（分配 plan id、推导统计信息），留在 arena 里，不影响结果。

### 4.3 `FastIntSet` 的复制（任务要求的审计）

Go 的 `FastIntSet` 是值，含 `small uint64` 和 `large *intsets.Sparse`；赋值复制时两份共享同一个 `*Sparse`（集合元素 ≥ 64 时才有）。Rust 的 `Clone` 复制整个集合（`crates/base/src/intset.rs` 模块文档）。逐处核对 `joinorder/` 中所有复制和修改：

| Go 位置 | 操作 | 是否"复制后修改" | 结论 |
|---|---|---|---|
| `conflict_detector.go:271` | `intset.NewFastIntSet(i)` | 新建 | 无共享 |
| `:302-317`、`:327-353` | `buildRecursive` 返回 `childVertexes` / `leftVertexes`，按值存进边的 `leftVertexes` / `rightVertexes` / `tes` | 之后只读 | 无可见差异 |
| `:351` | `curVertexes = leftVertexes.Union(rightVertexes)` | `Union` 先 `Copy` 再 `UnionWith`（`fast_int_set.go`），结果是新集合 | 无共享 |
| `:442` | `tes: tes.Copy()` | 显式复制 | 无共享 |
| `:448-453` | `e.tes = e.tes.Union(...)` | 新集合赋值，不原地改 | 无共享 |
| `:498-517` | 冲突规则 `from = child.rightVertexes`、`to = ...Intersection(...)` 或 `child.leftVertexes` | 规则只读 | 无可见差异 |
| `:522-531` | `calcSES`：`res = res.Union(node.bitSet)` | 新集合 | 无共享 |
| `:640-669` | `Union`、`Intersection`、`SubsetOf`、`Intersects` | 都不改接收者 | 无共享 |
| `:720` | 新节点 `bitSet = node1.bitSet.Union(node2.bitSet)` | 新集合 | 无共享 |
| `join_order.go:807-821` | `var covered intset.FastIntSet`；`covered.UnionWith(candidate.node.bitSet)` | **唯一的原地修改**。`covered` 是零值的局部变量；`UnionWith` 在 `covered.large == nil` 时先 `toLarge()` 新建自己的 `Sparse`，不会借用 `rhs` 的 | 无共享 |
| `:392`、`:713`、`:735` | `GetSmallUInt64`、`String` | 只读 | 无共享 |

结论：`joinorder/` 中没有"复制后再原地修改、且依赖共享可见"的位置，Rust 用值语义，结果与 Go 相同。另外 DP 最多 62 个顶点、贪心的顶点数通常远小于 64，`large` 很少出现。单元测试用 ≥ 64 个元素的集合跑一遍 `buildBushyTreeFromDP` 的 `covered` 写法与规则检查，固定这一结论（§7.3）。

### 4.4 LEADING hint 的结构

`hint.rs` 中的 `LeadingList` 现在是空枚举（"解析器不解析 hint，总是 nil"）。本块改成 Go 的形状：`LeadingList { items: Vec<LeadingItem> }`，`enum LeadingItem { Table(HintTable), List(LeadingList) }`。Go 的 `Items []interface{}` 只会是 `*ast.HintTable` 或 `*ast.LeadingList`（解析器只产生这两种），所以 `BuildLeadingTreeFromList` 的 `default` 分支（告警 `leading hint contains unexpected element type`，`util.go:157-161`）在 Rust 中不可达：Rust 的 `match` 只有两支，`warn` 回调随之去掉（L2，§8 第 3 条）。三个回调共用调用方的状态（Go 的闭包捕获上下文和冲突检测器），以参数传入。解析器移植 hint 语法（D02.2）时直接产生这个结构。

`CheckAndGenerateLeadingHint` 比较的是 `*PlanHints` 指针（`util.go:50`），Rust 用 `Arc::ptr_eq`。

### 4.5 `PlannerSelectBlockAsName`

`FindAndRemovePlanByAstHint` 第 2 步（`util.go:215-240`）和 `IsDerivedTableInLeadingHint`（`:257-289`）读会话变量 `PlannerSelectBlockAsName`（派生表的查询块名）。Rust 会话变量上没有它。只有在**有 LEADING 列表**时才会走到这两个函数；Go 中查询块偏移 `<= 1` 的顶点不读名字表（第 2 步 `blockOffset > 1`、`IsDerivedTableInLeadingHint` 的 `blockOffset <= 1` 直接返回），Rust 对它们照 Go 处理；偏移 `> 1` 时 Go 要查名字表，Rust 返回 `blocked-by:D13.3`。`ExtractTableAlias` 本身也是 L2（不按名字表把派生表归到外层查询块，D09.3 §5 已登记）。

### 4.6 错误、日志、`intest`

- Go 的 `errors.New` / `errors.Errorf`（`join group has no vertexes`、`unexpected plan type in conflict detector`、`NAEQConditions not supported in conflict detector yet`、`conflicting join edges detected`、`multiple non-inner edges applied between two nodes`、`invalid cumulative cost: ...` 等）→ `tidb_base::errors::new` / `errorf`，文本照抄（M-ERR）。`errors.Errorf("join group has no vertexes, p: %v", p)` 与 `CheckConnection` 的 `nil node` 错误打印指针，Rust 中这两处不可达（顶点列表不为空、节点下标总有效），文本中指针部分无法逐字对齐，见 §8 第 4 条。
- 放弃重排的日志（`join_order.go:605-613`）：`tidb_base::log_warn!("join reorder skipped because not all edges are used", "rootID" => ..., "nodes" => ..., "totalEdges" => ..., "usedEdges" => ..., "missingEdges" => ..., "missingDetail" => ..., "nodeSets" => ..., "allInnerJoin" => ...)`，消息、级别、键名、键序、值的格式照 Go（`zap.Int` → 整数，`zap.String` → 字符串，`zap.Bool` → 布尔）。`missingDetail` 中 `%v` 的 `joinType` 用 `JoinType.String()`，集合用 `FastIntSet.String()`。
- `intest.InTest` 分支（`:614-616`）是 Go 的测试构建才有的行为，Rust 只移植生产分支（返回原来的根）。govec 生成器在 `intest.InTest = false` 下运行（tidb 的 `intest` 包在非测试构建中是常量 false），记录的就是生产路径。
- `NewFunctionInternal`：`alignEQConds` 交换等值条件两边时重建函数（`:742`、`:757`）。Go 在得到非 `*ScalarFunction` 时报 `failed to build swapped eq condition`；第二次（`:757`）不检查直接断言，Rust 在同一位置 `expect`（Go 会 panic）。函数类缺失时按 D09.9 spec §4.4 返回 `blocked`。
- D09.9 第 2 部分：Go 吞掉的 `getDefaultValues` 错误（`rule_aggregation_push_down.go:300-303`）照 D09.9 §4.4（负责人已定）：`blocked` 向上返回，其他错误当作"没有默认值"。

### 4.7 Go 切片别名的审计（M-SHARE）

| Go 位置 | 内容 | 结论 |
|---|---|---|
| `rule_join_elimination.go:235-253`、`:256-258`、`:260-266` | `doOptimize` 把 `parentCols`、`aggCols` 当缓冲区复用（`parentCols[:0]`、`append(parentCols[:0], ...)`、`GetDupAgnosticAggCols` 的 `oldAggCols[:0]`），同一个缓冲区传给 join 的两个子节点；处理左子树时会覆盖缓冲区，右子节点看到的内容可能被改过 | 只有 join 有两个子节点（Rust 中还没有 UNION / Apply）。join 的子节点收到的 `parentCols` 是 join 的整个 schema，其中至少有一列来自另一个子节点，所以 `IsColsAllFromOuterTable` 对 join 的子节点总是 false，`aggCols` 之后也不会被读到；被覆盖的位置换进来的也都是左子树的列，结论不变。**不可见**，Rust 每层用自己的 `Vec` |
| `join_order.go:563`、`:631-685` | 没有 LEADING 时贪心直接排序、改写 `d.groupVertexes` 的底层数组 | 之后读 `groupVertexes` 的只有 `calcSES`，而 `TryCreateCartesianCheckResult` 调它时条件为空、不遍历顶点。**不可见** |
| `util.go:209`、`:238` | `FindAndRemovePlanByAstHint` 用 `append(plans[:i], plans[i+1:]...)` 原地删除；`BuildLeadingTreeFromList` 失败时返回的 `availableGroups` 已被改过 | 调用方先 `slices.Clone`（`join_order.go:517`），失败时用原来的 `nodes`（`:521-524`），被改过的切片不会被用到。**不可见** |
| `join_order.go:872-893` | `makeBushyTree` 中 `cartesianNodes = iterNodes; iterNodes = iterNodes[:0]`，下一轮边读 `cartesianNodes[i]`、`[i+1]` 边往同一数组写第 `i/2` 个 | 写的位置总不大于正在读的位置，读到的都是本轮的值。**不可见**，Rust 每轮用新 `Vec` |
| `conflict_detector.go:353` | `append(leftEdges, append(rightEdges, curEdges...)...)`，子节点返回的切片又被存进边的 `leftEdges` / `rightEdges` | 每个切片只被追加一次，存起来的切片只读自己的长度。**不可见** |

### 4.8 并发、内存记账

都不涉及：规则在会话的 task 上同步运行，没有 goroutine、channel、锁；规划器不对计划节点做内存记账。

## 5. 边界桩

| Rust 位置 | Go 位置 | 类型 | 何时解除 |
|---|---|---|---|
| `JoinReOrderSolver::optimize` 中 `tidb_opt_enable_advanced_join_reorder = OFF` 一支 | `rule_join_reorder.go:274-279` | 永久 `blocked-by:X`（旧框架不移植，§3.3） | 不解除；负责人若要求支持旧框架另行排期 |
| `joinorder::util` 读 `PlannerSelectBlockAsName` 处（有 LEADING 且顶点查询块偏移 `> 1`） | `util.go:183-186`、`:263-268` | **已解除**（#832 第 3 步） | 已随 `SessionVars.planner_select_block_as_name` 移除 |
| `optimizer.rs` 的 `OUTER_JOIN_ELIMINATOR`、`JOIN_RE_ORDER_SOLVER` | — | **删除**（原 `blocked-by:D09.10`） | 本项 |
| `rule_aggregation_push_down.rs` join 一支、`rule_max_min_eliminate.rs` 的 compose | — | **删除**（原 `blocked-by:D09.3`） | 本项 |
| `logical_join.rs` 的 `derive_stats` | — | **删除**（原 `blocked-by:D10.6`，§3.2；与 VSJ-01 重叠的提交） | 本项或 VSJ-01，先合入者 |

**棘轮**：删除 `optimizer.rs` 4 行注释（每个规则 `Optimize`、`Name` 各一行）、`rule_aggregation_push_down.rs` 与 `rule_max_min_eliminate.rs` 各一处（注释 + `blocked()`），`logical_join.rs` 的 `derive_stats` 一处（注释 + `blocked()`）；新增上表前两处（各注释 + `blocked()`）。属于 port-block §3 的第 1 种情况（删掉整函数桩，新代码在跟不了的分支上各标一个），净减少，以脚本实际报告为准。

## 6. 共享修改的审计（N1 §5，映射规则 M-FT / M-SHARE）

| Go 位置 | 内容 | 结论 | 处理 |
|---|---|---|---|
| `conflict_detector.go:773`、`:903` | `alignEQConds` 写回 `*Node.p` | 依赖共享可见性（设计如此） | 节点表下标（§4.2 第 1 条） |
| `:171` | `TryCreateCartesianCheckResult` 往检测器追加边 | 依赖共享可见性 | 边表照样追加（§4.2 第 2 条） |
| `:825-834` | `alignNotNullWithSchema`：类型不同时 `DeepCopy` 新 `FieldType`、`Clone` 新列 | S：Go 先复制 | 照写，新 `Arc<FieldType>` |
| `:862-867` | 克隆 `ScalarFunction` 后改参数 `clone.GetArgs()[i] = arg` | S：改的是克隆；Go 的克隆保留旧的 `hashcode`，Rust 的 `Clone` 也保留 | 照写 |
| `:930-932`、`:926-929` | `newCartesianJoin`：`SetSchema(MergeSchema(...))` 再 `MergeSchema()` | S：`BuildLogicalJoinSchema` 先复制再去掉 NOT NULL | 照写 |
| `:800`、`:914-915` | `join.EqualConditions = alignedEQConds`、`append(join.EqualConditions, ...)` | 新 join | 照写 |
| `join_order.go:326-330` | 补的 `Projection` 用 `originalSchema.Clone()` | S | 照写 |
| `rule_aggregation_push_down.go:235-249` | `decompose` 原地改旧聚合的描述（参数、模式） | 依赖共享可见性（D09.9 §4.3 第 1 条） | 旧聚合 `agg_funcs` 的下标列表（L2，D09.9 已定） |
| `:240-243` | `arg := *col; newFieldType := *arg.RetType; DelFlag(NotNull)` | S | 照写 |
| `:288` | `join.DefaultValues, _ = a.getDefaultValues(agg)`（失败时置 nil） | 写的是 join 自己 | 照写，失败时清空 |
| `:521-523` | `ResetNotNullFlag` 先复制列和类型 | S | 照写 |
| `rule_max_min_eliminate.go:55` | `SetSchema(BuildLogicalJoinSchema(...))` | S | 照写 |

## 7. 测试计划

### 7.1 Go 单测

`joinorder` 包的单测（`conflict_detector_test.go` 等）依赖 `testkit` 建表和 `EXPLAIN`，不手工翻译，改为 govec 记录（§7.2）。`rule_join_reorder_*_test.go` 测的是旧框架，不移植。`TestSingleRuleTraceStep` 中外连接消除 2 个、聚合推过 join 1 个、多个 max/min 1 个的用例并入 govec。

### 7.2 govec

新建领域 `joinreorder`（tracker `govec/domains/joinreorder.go`），写法照 `aggrules`（D09.9 §7.2）：Go 用 v8.5.8 的构建器建逻辑计划，先跑 `pre` 规则（列裁剪、key-info、投影消除、谓词下推等）得到本块规则的**输入计划**并记录，再依次跑本块的规则，记录每一步之后的计划、trace、hint 告警和日志。Rust 按 Go 的 plan id、列 id 重建输入计划，跑同样的规则并比较。这样回放不依赖 VSJ-01 的谓词下推和列裁剪。

- **统计信息**：Go 中顶点的统计信息是冲突检测器 `Build` / `MakeJoin` 时用 `RecursiveDeriveStats` 推导的（输入计划中还没有）。生成器用不带统计句柄的 mock domain（与 `findbest` 相同），DataSource 用伪统计信息；Rust 回放时同样没有统计句柄，各算子（含 DataSource）的 `DeriveStats` 自己推导。每一步之后的计划记录每个节点推导出的行数（`rows`，float64 的位，没推导时为 null），所以 DataSource、Selection、新 join（`LogicalJoin.DeriveStats`、`EstimateFullJoinRowCount`）的行数都与 Go 逐位比较。
- **计划节点**：在 `aggrules` 的基础上增加 Join（类型、五类条件、`reordered`、`cartesian`、`straight`、四个 join 方法偏好、`HintInfo`、`DefaultValues`）和每个节点的输出名（`OutputNames`，LEADING 按表名匹配时读它）。`HintInfo` 记 LEADING 的嵌套结构和一个引用号：同一份 dump 中按先序第一次出现的顺序编号，Rust 重建时同号的 join 共用一个 `Arc<PlanHints>`，输出时同样编号，这样 `CheckAndGenerateLeadingHint` 的指针比较（§4.4）也被比较。
- **记录的参数**：`tidb_opt_enable_advanced_join_reorder`、`tidb_opt_join_reorder_threshold`、`tidb_enable_outer_join_reorder`、`tidb_opt_join_reorder_through_sel`、`tidb_opt_advanced_join_hint`、`tidb_opt_agg_push_down`。LEADING 写在 SQL 里由 Go 解析，记录的是 Go 计划中 join 上的已解析结构，Rust 照样挂上（Rust 解析器还不解析 hint，D02.2）。
- **记录**：每一步之后的计划和 trace；规则追加的告警（`[级别, 文本]`）；规则写的 Warn 及以上日志（生成器在规则运行期间把全局 logger 换成 zap 的 observer，`[级别, 消息, [[键, 值]]]`），Rust 用捕获的 `StructuredLogger` 比较整条。
- **覆盖**（507 条：107 条固定用例 + 400 条随机 2–8 表查询）：inner join 链 / 星形 / 带环、8 表链、笛卡尔积、非等值条件（第二轮）、`<=>`、外连接（有 / 无等值条件、关闭 `tidb_enable_outer_join_reorder`、外连接与 inner join 混合）、`STRAIGHT_JOIN`（`SELECT STRAIGHT_JOIN` 和 `a STRAIGHT_JOIN b`）、穿过 Selection（不跑谓词下推，打开 / 关闭 `tidb_opt_join_reorder_through_sel`，含不确定函数）、LEADING（顺序、嵌套、无效表名、库名、`@sel_1`、别名、DP 下不可用、外连接、只一张表、多个 LEADING、派生表）、join 方法 hint 与 `tidb_opt_advanced_join_hint`、DP（阈值 8）、旧框架（`tidb_opt_enable_advanced_join_reorder = OFF`）；外连接消除（主键、唯一索引、组合唯一键、无键、重复不敏感的聚合、`count`、多层外连接）；聚合推过 inner / left / right join（含默认值）；多个 max/min 用 join 连接。Go 侧用 `go test -coverpkg` 核对，覆盖清单中的函数都被执行到。
- **放弃重排分支**（`join_order.go:603-618`）从 SQL 走不到：每条边的 TES 都能在贪心连接中被满足（Selection 派生的边的 TES 是它下面的全部顶点），v8.5.8 中没有查询能留下用不上的边。govec 中没有这一支的记录（`summarizeEdges` 列入豁免），由 §7.3 的单元测试用手工构造的 join 组钉住日志整条。
- `EXPECTED_BLOCKED` 按 `规则:块` 钉住停在边界的条数：`join_reorder:X` 1 条（旧框架）、`join_reorder:D13.3` 3 条（派生表 LEADING）。
- 回放 0 差异：503 条记录的计划、trace、告警、日志全部与 Go 相同，其余 4 条停在上面的边界。其中 6 条 Go 报错 `failed to construct bushy tree: no valid join edge found`（DP、不跑谓词下推、外连接与笛卡尔积混合），Rust 报同样的错（§9 第 3 条）。

`aggrules` 领域中 D09.9 第 2 部分的豁免删掉（改由 `joinreorder` 覆盖），只留第 3 部分（UNION ALL）和 `splitPartialAgg`（已移植，唯一调用方在第 3 部分）。`aggrules` 中多个 max/min 的 7 条记录在 Go 中输出含 Join（`aggrules` 不序列化 Join，记为 `unsupported`）：Rust 回放检查计划中有 Join、trace 与 Go 相同，并删掉 `max_min_eliminate:D09.3` 的钉住条数；这些计划本身由 `joinreorder` 的 `sys/maxmin` 记录比较。两个回放测试共用计划的重建与输出（`crates/planner/tests/govec_plan/mod.rs`，从 `govec_aggrules.rs` 移出，加上 Join、输出名、行数和 hint）。

**顺带修正的第 1 部分问题**：`MaxMinEliminator.cloneSubPlans` 复制 DataSource 时 Go 用 `Schema.Clone()`，它只复制 `Keys`、不复制 `UniqueKeys`（`expression/schema.go:69-84`）；Rust 原来用 `Schema` 的 `Clone`，连唯一键一起复制。第 1 部分中这一点看不到（多个 max/min 停在 `blocked-by:D09.3`），`composeAggsByInnerJoin` 移植后 govec 比较出差异，改为 `clone_schema()`（`rule_max_min_eliminate.rs` 的 `clone_data_source`）。

### 7.3 单元测试

- 放弃重排的日志：捕获日志记录，**整条**比较消息和全部字段（规则 11）。
- `FastIntSet` 审计（§4.3）：≥ 64 个元素的集合上跑 `covered` 的 `UnionWith` 与冲突规则检查。
- 旧框架分支返回 `blocked`；`PlannerSelectBlockAsName` 边界返回 `blocked-by:D13.3`。
- 规则名与 Go 相同（`isLogicalRuleDisabled` 按名字匹配）。

## 8. 与 Go 的已知差异

1. **节点和边用下标代替指针**（`conflict_detector.go` 全文件），共享写的可见性照 Go（§4.2），没有可见差异。
2. **`PlannerSelectBlockAsName`**（`util.go:183-186`、`:263-268`）：Go 能按派生表别名匹配 LEADING，Rust 在需要读名字表时返回 `blocked-by:D13.3`。生产路径上 Rust 还不能解析 hint，不可达。
3. **`BuildLeadingTreeFromList` 的 `default` 分支**（`util.go:157-161`）：Rust 的 `LeadingItem` 只有两种，这一支（告警 `leading hint contains unexpected element type`）不可达。Go 的解析器也只产生这两种，没有可见差异。
4. **含指针的错误文本**（`join_order.go:238`、`conflict_detector.go:587`）：Go 用 `%v` 打印计划或节点指针；Rust 在这两处不可达（§4.6），文本中的指针部分不对齐。
5. **`intest.InTest` 分支**（`join_order.go:614-616`）：只移植生产分支。
6. Go 吞掉的 `blocked`（D09.9 §8 第 2 条，同样适用于 `getDefaultValues`）。

## 9. Go 本身的疑似问题

1. `tryToPushDownAgg` 先改旧聚合、后放弃（D09.9 spec §9 第 2 条），照 Go 移植。
2. 贪心第二轮的 `TryCreateCartesianCheckResult` 为每个尝试的节点对都在检测器里留下一条空条件的边（§4.2 第 2 条），之后的 `CheckConnection` 会把它们当作已连接。这是 Go 的现有行为，影响的只是选择顺序（代价），不影响结果正确性；照 Go 移植，govec 覆盖。
3. `makeJoinWithDetector`（`join_order.go:838-846`）在两个节点之间既没有边、又不能建笛卡尔积（非 inner 的 join 组）时报错 `failed to construct bushy tree: no valid join edge found`，整条语句失败。govec 中 6 条随机查询走到这里，都是 DP（阈值 8）、**不跑谓词下推**、外连接与逗号连接混合；生产路径上谓词下推总在 join 重排之前运行，是否有生产查询能走到这里未确认。照 Go 移植（同样的错误）。若找到生产中的复现，按 CLAUDE.md 规则 6 提 `upstream-pitfall` issue。

## 10. 决定

### 10.1 需要负责人决定

无（本项不引入用户可见的与 Go 不同的行为；旧框架不移植已由 VS-Join 计划 §4.2 确定）。

### 10.2 维护者已定（Maya 2026-12-05 确认，PR #732）

1. **与 VSJ-01 重叠的 `LogicalJoin.DeriveStats` / `EstimateFullJoinRowCount`**：没有它 join 重排无法运行、govec 无法验证。放在单独一个提交里，PR 正文写明；VSJ-01 先合入时丢弃这个提交，后合入时 VSJ-01 丢弃自己的同名移植。
2. **新框架的 DP 照 Go 移植**：VS-Join 计划 §4.2 写"`tidb_opt_join_reorder_threshold > 0` 进入 DP 时返回 `blocked`"，那一句针对的是旧框架的 DP（`rule_join_reorder_dp.go`，`X`）；新框架的 DP（`joinOrderDP.*`、`buildBushyTreeFromDP`）在 `functions.tsv` 中是待移植的行，v8.5.8 在 `tidb_opt_enable_advanced_join_reorder = ON`（默认）且阈值不小于顶点数时走它。这里按清单移植，未走旧框架；若维护者认为应按计划原文给新框架的 DP 也留桩，改回很简单（`optimizeForJoinGroup` 一处）。
3. **节点表 / 边表**（§4.2）、**LEADING 结构**（§4.4）、**`PlannerSelectBlockAsName` 边界**（§4.5）、**`splitPartialAgg` 先无调用方**（§3.1）。
4. **govec**：新领域 `joinreorder`，伪统计信息下 Go 与 Rust 各自推导、比较每个节点的行数（§7.2）；放弃重排分支没有 govec 记录，由单元测试钉住（§7.2、§7.3）。
5. **`hint_info` 的共享**：Go 的构建器让同一查询块的 join 共用一个 `*PlanHints`；Rust 的 join 构建器（D09.3）现在给每个 join 一份 `Arc`。`CheckAndGenerateLeadingHint` 按指针比较（§4.4），所以两者在"同一查询块多个 join 带 LEADING"时会不同。生产路径上 Rust 还不解析 hint（D02.2 / D13.3），`hint_info` 中没有 LEADING，走不到这里；解析器移植 hint 时要让构建器按查询块共用 `Arc`。govec 从 Go 的计划重建、按引用号共用，已比较 Go 的行为。
6. **"failed to construct bushy tree: no valid join edge found"**：6 条记录（DP、未做谓词下推）中 Go 报这个错，Rust 报同样的错。生产路径总是先做谓词下推，目前没有 SQL 复现，暂不开 `upstream-pitfall` issue；找到 SQL 复现时再开（§9）。

## 本文所用 ID

- D00.3：通用工具（`util/*`，含 `intset`、日志）
- D02.2：解析器的其余语法（含 hint 语法）
- D08.1：表达式框架；D08.11：聚合函数描述；D08.12：表达式工具
- D09.3：join 构建与逻辑 join 算子
- D09.4：聚合、窗口的构建与逻辑算子
- D09.5：集合运算、CTE
- D09.9：聚合相关规则（本项做第 2 部分）
- D09.10：本块，join 重排与 join 消除
- D09.13：优化器驱动与规则框架；D09.14：逻辑算子公共部分
- D10.1：物理算子定义与 task；D10.6：基数估算；D10.10：物理属性与优化器工具
- D13.3：hint 处理
- VSJ-01：VS-Join 的 join 逻辑优化方法与 join 基数估算（issue #710）；VSJ-02：本项（issue #727）
- VS-SetOp-CTE：集合运算与 CTE 的后续切片
- N1：计划表示的设计（arena 与 `PlanId`）
- M-ERR、M-INT、M-FT、M-SHARE、M-PLAN：`docs/porting/mappings.md` 中的映射规则（错误、定宽整数、`FieldType` 共享、长期共享结构、计划表示）
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
- S：共享修改审计的结论"新建的或已复制的对象"（D09.7 报告附录 B）
- X：不移植（`functions.tsv` 的 `not_ported` 列）
