# D09.11 从窗口函数推导 TopN：`windowIsTopN` / `checkPartitionBy`，以及 D09.11 收尾（spec）

状态：实现中（issue #725，2026-12-05）。块：D09.11（TopN / Limit 下推与推导，ROADMAP P3），crate `tidb-planner`。前置：#707 的收尾审计（维护者决定 3(a)：这两个函数单独做一个小任务，做完关闭 D09.11）、#724、tracker#183。相关：[D09.14 spec](../D09.14-logical-operators/spec.md)（D09.11 的第一部分：TopN / Limit 下推，VS1-23）、[D09.13 spec](../D09.13-optimizer/spec.md)（规则表，`DeriveTopNFromWindow` 的规则外壳，VS1-24）、[D09.4 spec](../D09.4-agg-window/spec.md)（`LogicalWindow`，part B）、[N1 计划表示](../exceptions/N1-plan-representation/spec.md)、[映射规则](../../docs/porting/mappings.md)。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/planner/core/`，另有说明的除外。

## 1. 范围

| Go 函数 | 文件 | 之前 | 本任务 |
|---|---|---|---|
| `checkPartitionBy` | `rule_derive_topn_from_window.go:34` | 未移植 | L1 |
| `windowIsTopN` | `rule_derive_topn_from_window.go:65` | 未移植 | L2（只差 nil frame 一处，§4 第 1 条） |
| `LogicalSelection.DeriveTopN` | `operator/logicalop/logical_selection.go:164` | L2：子节点是窗口时返回 `blocked-by:D09.11` | L1，桩删除 |
| `appendDerivedTopNTrace` | `operator/logicalop/logical_selection.go:368` | 已移植（D09.14），没有调用方 | 由 `DeriveTopN` 调用 |

同时做的收尾（维护者在 #707 上的决定，2026-12-04）：

- `LogicalJoin.PushDownTopN` 的边界桩从 `blocked-by:D09.11` 改标为 `blocked-by:D09.3`（join 构建；它的第 B 部分是 VS-Join 的 VSJ-01），与 #724 对 `LogicalJoin.PruneColumns` 的做法相同。函数本身仍归 VS-Join。
- 之后不再有标 D09.11 的桩，tracker 在 `blocks_done.tsv` 中关闭 D09.11。

`DeriveTopNFromWindow.Optimize` / `Name`（VS1-24 已移植）、`BaseLogicalPlan.DeriveTopN`（VS1-23 已移植）不变。

## 2. Go 的行为

规则 `DeriveTopNFromWindow`（规则表中位于谓词下推之后、谓词简化和 TopN 下推之前，`optimizer.go:96`）只调用根节点的 `DeriveTopN`：

1. `BaseLogicalPlan.DeriveTopN`（`operator/logicalop/base_logical_plan.go:163-172`）只在 `tidb_opt_derive_topn = ON`（`AllowDeriveTopN`，默认 OFF）时递归到子节点。
2. `LogicalSelection.DeriveTopN`（`logical_selection.go:164-185`）不看这个变量、也不再递归，只问 `windowIsTopN`。为真时在窗口和它的子节点之间插入一个 `LogicalTopN`：`Count` 是上界，`ByItems` 是窗口的 ORDER BY，`PartitionBy` 是窗口的 PARTITION BY，`Init` 用孙节点的上下文和 query block；然后加一条 trace（`appendDerivedTopNTrace(s, opt)`，传入的是 Selection 本身，所以 trace 写成 "Selection_N top N added below Window_M"）。
3. `windowIsTopN`（`:65-108`）依次检查，任何一步不满足就返回 `(false, 0)`：
   - 子节点是 `LogicalWindow`；
   - Selection 只有一个条件；
   - 条件是 `列 < 常量` 或 `列 <= 常量`（`expression.FindUpperBound`，`<` 时上界减一），常量是 int64，上界大于 0；
   - 窗口只有一个结果列，且就是这个列（`Column.Equal`，按 `UniqueID`）；
   - 窗口的子节点是 `DataSource`；
   - `AllPossibleAccessPaths` 中没有 TiFlash 路径；
   - 最后一个 `&&` 链（`:102-104`）：只有一个窗口函数、名字是 `row_number`、frame 是 `ROWS BETWEEN CURRENT ROW AND CURRENT ROW`、`checkPartitionBy` 为真。
4. `checkPartitionBy`（`:34-55`）：没有 PARTITION BY 时为真；`HandleCols == nil` 时为假；PARTITION BY 列数多于 handle 列数时为假；否则逐列与 handle 列比较（`EqualColumn`），全部相同才为真。没有主键的表，handle 是 `_tidb_rowid`，PARTITION BY 普通列时为假。

## 3. 承载方式

- `windowIsTopN(lp)` 的参数在 Go 是 Selection。Rust 中 `DeriveTopN` 运行时 Selection 从 arena 中摘出（N1 §4 摘出分派），所以 `window_is_top_n(p: &LogicalSelection, ctx: &PlanCtx)` 直接拿 Selection 的引用，子节点、孙节点从 `ctx.arena` 中取（`downcast_ref` 对应 Go 的类型断言，`M-IFACE`）。函数放在 `core/rule_derive_topn_from_window.rs`，与 Go 文件对应；Go 经 `utilfuncp.WindowIsTopN` 绕开包循环，Rust 同一个 crate 内直接调用。
- `LogicalWindow.Frame` 是 `*WindowFrame`，Rust 是 `Option<WindowFrame>`；`Start` / `End` 在 Rust 中也是 `Option`，但 Go 和 Rust 的构建器对非空 frame 总是两者都设置（`logical_plan_builder.go:7107-7116`），所以这里对它们 `expect`。
- `HandleCols.GetCol(i)` 在 Rust 返回 `Option`；`i` 小于 `NumCols()`（前面已检查），所以 `expect`。
- 新建 TopN：`LogicalTopN::init` 按 Go `Init` 的顺序分配 plan id；`set_children` 对应 `SetChildren`；窗口节点在 arena 中用 `get_mut(child).set_children(...)` 改写子节点（窗口不是共享计划，逻辑计划在 arena 中按语句独占，M-PLAN）。
- trace 的两个 id（Selection、窗口）在改写前读出，传给 `append_derived_top_n_trace`，与 Go 在改写后读 `topN.Children()[0]` 得到的是同一个窗口。

## 4. 与 Go 的已知差异

1. **没有 frame 的窗口不是 TopN（裁定 R52，#731，`go-bug-fixed`）。** `windowIsTopN` 在 `rule_derive_topn_from_window.go:103` 读 `child.Frame.Type`，没有判断 `Frame` 是否为 nil。`row_number()` 这类不需要 frame 的函数，`handleDefaultFrame`（`logical_plan_builder.go:7410-7428`）会丢掉 frame，只有 `tidb_enable_pipelined_window_function = ON` 时才在 `:7421` 补上默认的 `ROWS CURRENT ROW` frame；变量为 OFF 时 `buildWindowFunctionFrame`（`:7102-7106`）返回 nil。于是 `tidb_opt_derive_topn = ON` 且 `tidb_enable_pipelined_window_function = OFF` 时，`row_number()` 上的 `rn < N` 让 Go v8.5.8 在规划阶段空指针 panic，`clientConn.Run`（`pkg/server/conn.go:1073`）把 panic 文本作为错误发给客户端并断开连接。在 v8.5.8 的规划器上复现过（#731；govec 中每个这样的 `row_number()` 记录都记为 Go panic）。
   tidb-rs 把 nil frame 当作"不是 TopN"：返回 `(false, 0)`，计划与 Go 在 `tidb_opt_derive_topn = OFF` 时的相同，没有 trace。这是 Go 自己的另一条正确路径，结果行不变。依据宪章第九条 3，维护者在 #725 确认（2026-12-05，选项 (a)；不采用"按默认 frame 推导 TopN"，那是 Go 在这条路径上从不做的计划选择）。偏差台账 `docs/testing/rulings.toml` 登记 R52（`plane = "rows"`：Go 报错并断开连接，tidb-rs 返回结果行），钉住它的测试是 `crates/planner/tests/govec_logicalrules.rs::r52_window_without_frame_is_not_a_top_n`。只有两个非默认设置同时出现时才会走到。
2. **推导出的 TopN 暂时不影响结果。** 窗口计划在物理枚举处停下（`LogicalWindow.ExhaustPhysicalPlans`，`blocked-by:D10.3`，物理计划枚举），含窗口的查询仍然回退。等 D10.3 移植后，推导出的 TopN 才会出现在物理计划里。
3. **TiFlash 访问路径没有向量覆盖。** govec 的 mock 环境里表没有 TiFlash 副本，`AllPossibleAccessPaths` 中没有 TiFlash 路径，这个分支（`:96-100`）只由代码对照保证（L1）。

## 5. 边界桩

- 删除：`logical_selection.rs` `derive_top_n` 中的 `blocked-by:D09.11`（注释和 `blocked()` 调用各一处，棘轮计 2）。
- 改标：`logical_join.rs` `push_down_top_n` 从 `blocked-by:D09.11` 改为 `blocked-by:D09.3`（数量不变）。`crates/planner/tests/join_build.rs` 中钉住块号的断言同步改为 D09.3。
- 新增：无。

## 6. 验证

- **govec**（tracker `govec/domains/logicalrules.go`，回放 `crates/planner/tests/govec_logicalrules.rs`）：记录增加窗口算子（无参数的窗口函数、不带区间偏移的 frame）和规则 `derive_topn_from_window`，按优化器的顺序排在谓词下推之后；记录可以带会话变量 `tidb_opt_derive_topn`、`tidb_enable_pipelined_window_function`。24 个窗口形状 × 4 种变量组合（推导开 / 关 × pipelined 开 / 关），每个跑完整规则链和到推导为止的前缀。形状覆盖：推导出 TopN（无分区、按 int handle 分区、`<` 和 `<=`、非整数常量）；分区不匹配（普通列、列数多于 handle、没有主键的表、非聚簇主键）；非 `row_number`（`rank`、`dense_rank`）；同一窗口两个函数；不是上界的条件（`>`、`< 1`、`<= 0`、`3 > rn`、两个条件、条件不在窗口列上）；窗口的子节点不是 DataSource；查询里写了 frame（`row_number` 忽略它）。Go panic 的步骤按 §4 第 1 条检查（计划不变、没有 trace），条数钉住。
- **向量的现状**：生成器的改动在 tracker#187，CI 生成了 amd64 / arm64 向量（只有 logicalrules 变化，其他 domain 不变），但这次的执行环境下载不了 CI 产物，所以本 PR 里提交的 `logicalrules.jsonl.gz` 还是原来那份，没有窗口记录。对 CI 新向量的回放和 R52 测试（`EXPECTED_R52`，目前是 0）要等 CI 向量提交后才算数，在 #725 上请维护者决定怎么拿到向量；不用本地生成的向量代替 amd64。
- 原有的单元测试 `join_build.rs` 改为断言 D09.3。
- converge（`--block D09.11 --part specs/D09.11-topn-derive/functions.tsv --item D09.11-W`）：2/2。

## 7. 维护者已定

- nil frame 的处理（§4 第 1 条）：维护者依据宪章第九条 3 在 #725 确认，台账 R52，负责人可以推翻。
- `LogicalJoin.PushDownTopN` 桩改标 D09.3，D09.11 关闭（#707、#725）。

## 8. 需要负责人决定

无。

## 本文所用 ID

- D09.3：join 构建与逻辑 join 算子（第 B 部分是 join 的逻辑优化方法）
- D09.4：聚合、窗口的构建与逻辑算子
- D09.11：TopN / Limit 下推，以及从窗口函数推导 TopN
- D09.13：优化器驱动、规则框架
- D09.14：逻辑算子公共部分与其余逻辑算子
- D10.3：物理计划枚举（`ExhaustPhysicalPlans`）
- VS1-23：第一条纵向切片中逻辑算子公共部分与基础逻辑规则的任务
- VS1-24：第一条纵向切片中优化器驱动的任务
- VS-Join：多表 join 的后续切片；VSJ-01 是它的第一个任务（join 的逻辑优化方法）
- R52：偏差台账中本 spec §4 第 1 条的裁定
- N1：计划表示的设计（arena 与 `PlanId`，§4 是摘出分派）
- M-PLAN / M-IFACE：映射规则（逻辑计划放在每条语句的 arena 中 / Go 接口与类型断言的写法）
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
