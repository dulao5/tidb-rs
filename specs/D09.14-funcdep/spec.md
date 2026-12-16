# D09.14 函数依赖（`pkg/planner/funcdep`）与新 `ONLY_FULL_GROUP_BY` 检查（spec）

状态：待评审（`2026-12-16`）。审阅人：Lydia；协调人批准（`CLAUDE.md` Rule 20，跨 `tidb-planner` / `tidb-sessionctx` / 路由开关与外部行为 `#1155`）：待 Maya 确认后开工。关联 issue：`#1155`（Go v8.5.8 实测 panic，`upstream-pitfall` / `go-bug-fixed`，宪章第九条第 3 款）、`#1156`（`fd_graph.go` 次要差异，`upstream-pitfall` / `go-bug-kept`）。所属 crate：`tidb-planner`（另在 `tidb-sessionctx` 增加 1 个会话构建态映射字段，在 `crates/poc/session` 路由白名单同步 1 个已验证会话开关）。相关规范：[D09.14 逻辑算子 spec](../D09.14-logical-operators/spec.md)、[D09.1 SELECT 构建 spec](../D09.1-select-builder/spec.md)、[D09.4 聚合与窗口 spec](../D09.4-agg-window/spec.md)、[N0 crate 分层与边界](../exceptions/N0-crate-layering/spec.md)、[N1 计划表示](../exceptions/N1-plan-representation/spec.md)、[N9 可观测性](../exceptions/N9-observability/spec.md)。

引用：TiDB `v8.5.8`（`8b857efa2`），Go 源码路径相对于 `pkg/`。本任务不新开块（按 `CLAUDE.md` Rule 15 归入现有块收尾），各部分可独立合并并各自完成 tracker 与桩棘轮收口。

---

## 1. 范围与目标

### 1.1 Go v8.5.8 中的功能与调用关系

本 spec 覆盖 Go TiDB `v8.5.8` 中完整的函数依赖图（functional dependency graph）及其全部逻辑算子提取与新 `ONLY_FULL_GROUP_BY` 校验路径：

1. **函数依赖图核心**（`planner/funcdep/fd_graph.go`，在 tracker 中归属 `D09.13` 优化器驱动、规则框架与函数依赖，37 个函数）：
   - 表示并维护严格函数依赖（strict FD，`A --> B`）、宽松函数依赖（lax FD，`A ~~> B`，含 NULL 时不保证唯一，一旦决定因子 `A` 非空即升级为严格 FD）、等价类（`{S} == {S}`）、常量列（`() --> {C}`）与外连接条件函数依赖（`ncEdges`，待 `conditionNC` 非空时激活）。
   - 提供严格/宽松/等价闭包计算、最小决定因子约简、笛卡尔积合并、外连接规则（Rules #1–#5）、`MaxOneRow`、`ProjectCols` 投影与传递闭包保持、表达式哈希码到列 `UniqueID` 注册表，以及跨分支公共等价类提取（`FindCommonEquivClasses`）。
2. **谓词条件提取工具**（`planner/util/funcdep_misc.go`，在 tracker 中归属 `D10.10` 物理属性与优化器工具，已在 `blocks_done.tsv:37` 登记延后至本任务，3 个函数）：
   - `ExtractNotNullFromConds`、`ExtractConstantCols`、`ExtractEquivalenceCols`。
3. **逻辑算子 `ExtractFD` / `FDs` / `SetFDs`**（`planner/core/operator/logicalop/*`，涵盖 `D09.14` 逻辑算子公共部分、`D09.3` join 构建与算子、`D09.4` 聚合与窗口、`D09.5` 集合运算与 CTE，共 13 个方法；另含 `planner/core/stringer.go` 中 `D09.0` 规划器核心基础设施的测试辅助 `FDToString` / `fdToString` 2 个函数）：
   - `BaseLogicalPlan`（`ExtractFD` / `FDs` / `SetFDs`）、`DataSource`、`LogicalSelection`、`LogicalProjection`、`LogicalAggregation`、`LogicalJoin`（`ExtractFD` 及 `Inner`/`Outer`/`Semi` 三个辅助函数）、`LogicalApply`、`LogicalUnionAll`。
   - 其余 11 个已移植逻辑算子（`LogicalLimit`、`LogicalSort`、`LogicalTopN`、`LogicalTableDual`、`LogicalWindow`、`LogicalMaxOneRow`、`LogicalLock`、`LogicalMemTable`、`LogicalShow`、`LogicalCTE`、`LogicalCTETable`）在 Go 中均未重写 `ExtractFD`，直接继承 `BaseLogicalPlan.ExtractFD`。
4. **新 `ONLY_FULL_GROUP_BY` 检查**（`planner/core/logical_plan_builder.go`）：
   - `PlanBuilder.buildProjectionField`（`:1600-1605`）：开启 `tidb_enable_new_only_full_group_by_check` 时，将投影表达式的 `HashCode` 到新分配列 `UniqueID` 的映射写入 `SessionVars.MapHashCode2UniqueID4ExtendedCol`，供下层 `LogicalAggregation.ExtractFD` 复用。
   - `PlanBuilder.buildProjection`（`:1855-1956`）：在 `tidb_enable_new_only_full_group_by_check = ON` 且 `sql_mode` 含 `ONLY_FULL_GROUP_BY` 时，调用 `proj.ExtractFD()`，对 `fds.HasAggBuilt == true` 的投影列执行四条判定规则（无 GROUP BY 的 `ORDER BY` 辅助列、常量列、`GroupByCols`、`ClosureOfStrict(GroupByCols)`），不满足时按有无 GROUP BY 分别返回 `ErrFieldNotInGroupBy`（1055）或 `ErrMixOfGroupFuncAndFields`（8123），并在无 GROUP BY 聚合后延迟执行 `fds.MaxOneRow`，最后重置 `fds.HasAggBuilt = false`。

**调用面核实**：在 Go v8.5.8 整个 `pkg/planner/` 中，没有任何优化器改写规则（`core/rule/*` 或 `cascades/*`）调用 `ExtractFD()` 或 `FDs()`；函数依赖在 v8.5.8 的全部生产调用方就是 `buildProjection` 的新 `ONLY_FULL_GROUP_BY` 检查（以及 `extract_fd_test.go` 的 `FDToString`）。系统变量 `tidb_enable_new_only_full_group_by_check` 默认值为 `OFF`（`false`），开启后可经由会话 `SET @@tidb_enable_new_only_full_group_by_check = ON` 或 `SET_VAR` hint 触发（只读节点的 `SET GLOBAL` 仍统一在 PoC 边界返回 1235）。

### 1.2 明确排除项（Out of Scope）

以下项目不在本 spec 范围内，保持现状不变：

| 项 | 位置 | 原因 |
|---|---|---|
| `build_data_source` 中的 `LogicalUnionScan` | `crates/planner/src/core/logical_plan_builder.rs:8612` | 另行排期（事务写缓冲 / 本地临时表 / 缓存表） |
| `PUSH_DOWN_SEQUENCE_SOLVER` | `crates/planner/src/core/optimizer.rs:123-124` | 另行排期（Sequence 算子） |
| `LogicalLock.exhaust_physical_plans` | `crates/planner/src/logicalop/logical_lock.rs:133` | 另行排期（只读节点 `FOR UPDATE` / `FOR SHARE` 物理算子） |
| `LogicalExpand.ExtractFD` | Go `logicalop/logical_expand.go:178`（`D09.4` 聚合与窗口） | `LogicalExpand` 算子本身尚未在 `tidb-rs` 移植，日后移植时自动继承 `BaseLogicalPlan.ExtractFD` |
| `PlanBuilder.isCreateView` 分支 | Go `logical_plan_builder.go:1855`（`D09.15` DDL 计划） | 只读节点尚未支持 `CREATE VIEW`（已有注释说明） |
| `saveLogicalPlanBuildCtx` / `restoreLogicalPlanBuildCtx` | `crates/planner/src/optimize.rs:624`（`D09.13` 优化器驱动） | 属于 `tidb_opt_enable_alternative_logical_plans` 边界桩，保持不变 |
| PoC 路径功能开发 | `crates/poc/` | 遵循 `CLAUDE.md` Rule 13（PoC 冻结）；仅在 Part 3 沿用 `#541`/`#542` 既定路由同步模式，把 `tidb_enable_new_only_full_group_by_check` 加入 `IGNORED_SYSVARS` 与 `SYNCED_SYSVARS`，使会话级 `SET` 透传到新栈而不触发 1235 或回退到 PoC |

---

## 2. 前置依赖核查（全部就绪）

所有跨模块依赖均已在 `tidb-rs` 现网就绪，无需新增外部依赖或跨层调整（`tidb-base` 层级 0、`tidb-sessionctx` 层级 7、`tidb-planner` 层级 13，符合 `layers.toml`）：

| 依赖项 | `tidb-rs` 现有位置 | 状态 |
|---|---|---|
| `FastIntSet`（`D00.3` 通用工具，28/28 已收口） | `crates/base/src/intset.rs:149-581` | 就绪（涵盖 `funcdep` 用到的全部 20 个方法与 `new_fast_int_set`） |
| `extract_constant_eq_columns_or_scalar` / `extract_equivalence_columns` | `crates/expression/src/util.rs:659,744` | 就绪 |
| `extract_columns` / `extract_cor_columns` / `check_non_deterministic` / `check_func_in_expr` | `crates/expression/src/util.rs:80,629,1543,1557` | 就绪 |
| `Expr::hash_code(&self) -> &[u8]` | `crates/expression/src/expression.rs:472` | 就绪 |
| `is_null_rejected`（返回 `Result<bool, Error>`，`L2` 改写：传播常量折叠中的边界错误） | `crates/planner/src/util/null_misc.rs:110` | 就绪（详见 §4 第 4 条） |
| `extract_correlated_cols4_logical_plan` | `crates/planner/src/util/coreusage.rs:20` | 就绪 |
| `get_latest_index_info` / `is_latest_table_not_resident` | `crates/planner/src/util/domainmisc.rs` | 就绪 |
| `tidb_enable_new_only_full_group_by_check` 系统变量、`SessionVars` 字段、hook 与 `SET_VAR` | `crates/sessionctx/src/variable/{sysvar_data,session_fields,session_hooks,setvar_affect}.rs` | 就绪（默认 `OFF`） |
| `SQLMode::has_only_full_group_by` | `crates/base/src/mysql/` + `logical_plan_builder.rs:2029` | 就绪 |
| `SelectFieldW::{auxiliary_col_in_agg, auxiliary_col_in_order_by}` | `crates/planner/src/core/logical_plan_builder.rs:333,350,353` | 就绪 |
| `ErrFieldNotInGroupBy`（1055）与 `ErrMixOfGroupFuncAndFields`（8123） | `crates/base/src/dbterror/plannererrors.rs` | 就绪 |
| `DataSource::{all_conds, tbl_cols, tbl_cols_by_id, is_for_update_read}`、`LogicalJoin::full_schema`、`Column::{orig_name, virtual_expr}`、`AggFuncDesc::name` | `crates/planner/src/logicalop/*`、`crates/expression/src/{column,aggregation/base_func}.rs` | 就绪 |
| `tidb_base::log_warn!`（`N9` 可观测性日志对齐） | `crates/base/` | 就绪 |

**唯一新增会话状态字段**（随 Part 2 一起加，因为 `LogicalAggregation::extract_fd` 首先读取它）：
- 在 `crates/sessionctx/src/variable/session.rs` 的 `SessionState` 中新增 `pub map_hash_code_to_unique_id_4_extended_col: HashMap<Vec<u8>, isize>`（仅按 key 查找、无需遍历，默认空表，对应 Go `SessionVars.MapHashCode2UniqueID4ExtendedCol`）。
- 在 `crates/planner/src/optimize.rs::reset_for_build` 中调用 `vars.state.map_hash_code_to_unique_id_4_extended_col.clear()`（对应 Go `pkg/planner/optimize.go:817`），并同步更新 `:938-940` 过时注释。

---

## 3. 分 Part 实施计划（按 Go 结构拆分为 3 个可独立合并的 Part）

遵循 `CLAUDE.md` Rule 15（每个 part 独立收尾）与 Rule 19（单个 PR 控制在约 2k 行改动以内），按 Go 架构层次拆为 3 个独立 PR（每个 PR 与 `tidb-rs-tracker` 同名分支成对提交，先推 `tidb-rs` 再推 `tidb-rs-tracker`）：

### 3.1 总览表

| Part | 名称与范围 | 新移植 Go 函数数 | 消除 `stubs.tsv` 条目 | 消除 `stub_ratchet` 标记（`planner` 基线） | 预计改动量 | 验收方式 |
|---|---|--:|--:|---|---|---|
| **Part 1（`FD1`）** | `pkg/planner/funcdep` 核心图数据结构与算法 | 37（`D09.13`） | 0 | 0（`194 -> 194`） | ~1.5k 行（不含向量） | 单元测试（移植自 `fd_graph_test.go`）+ 新建 `funcdep` govec 领域（`arm64` + `amd64` 0 差异） |
| **Part 2（`FD2`）** | `funcdep_misc` + 全量逻辑算子 `ExtractFD` / `FDs` / `SetFDs` + `FDToString` | 18（`D10.10` 3、`D09.14` 6、`D09.3` 5、`D09.4` 1、`D09.5` 1、`D09.0` 2） | **10** | **11**（`194 -> 183`） | ~1.2k 行（不含向量） | 单元测试（含更新 `join_build.rs`）+ `extract_fd` govec 差分向量（逐算子比对 `FDToString`，`arm64` + `amd64` 0 差异） |
| **Part 3（`FD3`）** | `logical_plan_builder` 新 `ONLY_FULL_GROUP_BY` 检查 + 会话开关路由同步 + 严格 E2E 验收 | 0（补全 2 个已有函数的桩分支） | **2** | **2**（`183 -> 181`） | ~0.5k 行 | 单元测试 + 独立 `tiup playground v8.5.8` 严格 E2E 与 Go v8.5.8 逐条比对（含 1055 / 8123 精确错误文案） |
| **合计** | — | **55** | **12** | **13**（`194 -> 181`） | — | 消除全部 12 处 D09.14 FD 桩（仅余 3 个排除项 / 4 个标记），`0` 新增桩 |

> 说明：`crates/planner/src/logicalop/base_logical_plan.rs:499-500` 在同一桩函数 `fds` 上写有两条 `// glue: stub ... blocked-by:D09.14` 注释（分别对应 `BaseLogicalPlan.SetFDs` 和 `BaseLogicalPlan.FDs`），因此 `data/stubs.tsv` 记为 1 条、`scripts/check_stub_ratchet.py` 记为 2 个标记。上表同时列出两套精确口径，避免评审与 CI 计数偏差。

---

### 3.2 Part 1（`FD1`）：函数依赖图核心（`crates/planner/src/funcdep/`）

**目标文件**：
- `crates/planner/src/funcdep/mod.rs`
- `crates/planner/src/funcdep/fd_graph.rs`（含单元测试 `#[cfg(test)] mod tests`，移植自 `fd_graph_test.go`）
- `crates/planner/src/lib.rs`（导出 `pub mod funcdep;`）
- `crates/planner/tests/govec_funcdep.rs`（回放 `funcdep` 领域向量）

**完整 Go 函数清单（37 个，全部归属 `D09.13`，0 例外）**：
- 数据结构：`fdEdge`（内部）、`FDSet`（公开）、`ArgOpts`（公开）。
- `FDSet` 方法（30 个）：
  - 闭包与判定：`ClosureOfStrict`、`closureOfStrict`、`ClosureOfLax`、`closureOfLax`、`closureOfEquivalence`、`InClosure`、`ReduceCols`
  - 添加与维护：`AddStrictFunctionalDependency`、`AddLaxFunctionalDependency`、`AddNCFunctionalDependency`、`addFunctionalDependency`、`addEquivalence`、`AddEquivalence`、`AddEquivalenceUnion`、`AddConstants`
  - 属性查询：`ConstantCols`、`EquivalenceCols`、`FindPrimaryKey`、`AllCols`、`String`、`RegisterUniqueID`、`IsHashCodeRegistered`
  - 算子变换：`MakeNotNull`、`MakeNullable`、`MakeCartesianProduct`、`MakeOuterJoin`、`AddFrom`、`MaxOneRow`、`ProjectCols`、`makeEquivMap`
- `fdEdge` 方法（6 个）：`implies`、`removeColumnsFromSide`、`isConstant`、`isEquivalence`、`removeColumnsToSide`、`String`。
- 自由函数（1 个）：`FindCommonEquivClasses`。

**Stub 消除数**：`0`（基础模块，不新增任何桩）。

**验证与 E2E**：
- 单元测试：完整移植 `pkg/planner/funcdep/fd_graph_test.go` 的全部用例，并补充边界用例（`MakeOuterJoin` Rules #1–#5、`ProjectCols` 传递闭包展开与 `ncEdges` 投影、`MaxOneRow`、`AddFrom` 覆盖 `HasAggBuilt`、`MakeNotNull` 激活 `ncEdges` 并连锁升级 lax FD、`RegisterUniqueID` 重复/空串告警）。
- govec 差分测试：在 `tidb-rs-tracker` 新增 `funcdep` 领域生成器，对 Go v8.5.8 真实 `funcdep.FDSet` 执行确定性操作序列（覆盖全部 37 个函数），逐操作记录 `FDSet.String()`、`ConstantCols`、`NotNullCols`、`GroupByCols`、`HasAggBuilt`、`ClosureOfStrict`、`ClosureOfLax`、`InClosure`、`ReduceCols`、`FindPrimaryKey`、`AllCols`、`FindCommonEquivClasses`，在 `arm64` 与 `amd64` 上 0 差异回放。
- SQL E2E：本 Part 尚不接入逻辑算子或查询构建器，无 SQL 级 E2E 用例。

---

### 3.3 Part 2（`FD2`）：条件提取工具与全量逻辑算子 `ExtractFD`

**目标文件**：
- `crates/sessionctx/src/variable/session.rs`（`SessionState` 新增 `map_hash_code_to_unique_id_4_extended_col`）
- `crates/planner/src/optimize.rs`（`reset_for_build` 清空该映射并更新 `:938-940` 注释）
- `crates/planner/src/util/funcdep_misc.rs`（+ `crates/planner/src/util/mod.rs` 导出）
- `crates/planner/src/base.rs`（`LogicalPlan` trait 增加 `extract_fd` / `fds` / `set_fds`，`logical_dispatch!` 增加自由函数 `base::extract_fd`）
- `crates/planner/src/logicalop/{base_logical_plan,logical_datasource,logical_selection,logical_projection,logical_aggregation,logical_join,logical_apply,logical_union_all}.rs`（注意保留 `data_source_boundary` / `selection_boundary` / `projection_boundary` 给尚存的其他桩使用，仅删各自的 `ExtractFD` 桩注释；更新 `logical_aggregation.rs:9` 过时模块注释）
- `crates/planner/src/core/stringer.rs`（移植 `FDToString` / `fdToString` 辅助函数）
- `crates/planner/tests/join_build.rs`（更新 `:707-708` 原先断言 `extract_fd()` 返回 `blocked("D09.14")` 的测试为真实 FD 断言）
- `specs/VS-Join/functions.tsv:737-740,1185`（同步把 `LogicalJoin.ExtractFD*` 与 `LogicalApply.ExtractFD` 5 行从 `X:D09.14` 更新为已移植状态）

**完整 Go 函数清单（18 个，0 例外）**：

| Go 文件 | Go 函数 | tracker 块 | 消除桩（`stubs.tsv` / ratchet） |
|---|---|---|---|
| `planner/util/funcdep_misc.go` | `ExtractNotNullFromConds`、`ExtractConstantCols`、`ExtractEquivalenceCols` | `D10.10`（物理属性与优化器工具） | 0 / 0 |
| `logicalop/base_logical_plan.go` | `BaseLogicalPlan.ExtractFD`、`BaseLogicalPlan.FDs`、`BaseLogicalPlan.SetFDs` | `D09.14`（逻辑算子公共部分） | 2 / 3（`:277`, `:499`, `:500`） |
| `logicalop/logical_datasource.go` | `DataSource.ExtractFD` | `D09.14` | 1 / 1（`:544` `data_source_boundary` 上方注释） |
| `logicalop/logical_selection.go` | `LogicalSelection.ExtractFD` | `D09.14` | 1 / 1（`:63` `selection_boundary` 上方注释） |
| `logicalop/logical_projection.go` | `LogicalProjection.ExtractFD` | `D09.14` | 1 / 1（`:228` `projection_boundary` 上方注释） |
| `logicalop/logical_aggregation.go` | `LogicalAggregation.ExtractFD` | `D09.4`（聚合与窗口） | 1 / 1（`:151`） |
| `logicalop/logical_join.go` | `LogicalJoin.ExtractFD`、`ExtractFDForSemiJoin`、`ExtractFDForInnerJoin`、`ExtractFDForOuterJoin` | `D09.3`（join 构建与算子） | 4 / 4（`:342`, `:357`, `:367`, `:377`） |
| `logicalop/logical_apply.go` | `LogicalApply.ExtractFD` | `D09.3` | 0 / 0（补齐，避免关联子查询静默继承错误 FD） |
| `logicalop/logical_union_all.go` | `LogicalUnionAll.ExtractFD` | `D09.5`（集合运算与 CTE） | 0 / 0（补齐，避免 `UNION ALL` 静默继承错误 FD） |
| `planner/core/stringer.go` | `FDToString`、`fdToString` | `D09.0`（规划器核心基础设施） | 0 / 0（FD 链路比对工具） |

**Stub 消除数**：消除 **10 条 `stubs.tsv` / 11 个 `stub_ratchet` 标记**（`planner`: `194 -> 183`）。

**验证与 E2E**：
- 单元测试：覆盖所有 8 个重写 `ExtractFD` 的算子及默认继承算子（`Limit`/`Sort`/`TopN`/`TableDual`/`Window`），验证 `DataSource` 整数主键 / 组合主键 / `UNIQUE NOT NULL` / 可空 `UNIQUE` / 生成列 / `AllConds` / `get_latest_index_info` 的 `N0`（crate 分层与共享边界）同步缓存未命中传播、`LogicalSelection` over `LogicalJoin.FullSchema`、`LogicalProjection` 常量/列等价/标量函数/非确定函数（注册 `-1`）、`LogicalAggregation` 有无 GROUP BY 及复用 `MapHashCode2UniqueID4ExtendedCol`、`LogicalJoin`（Inner/LeftOuter/RightOuter/Semi/Anti）、`LogicalApply` 关联列合成等值谓词、`LogicalUnionAll` 公共等价类与非空交集。
- govec 差分测试：在 `funcdep` 领域中增加逻辑计划级向量（参考 `pkg/planner/funcdep/extract_fd_test.go` 的 `TestFDSet_ExtractFD`、`TestFDSet_ExtractFDForApplyAndUnion`、`TestFDSet_MakeOuterJoin` 全部 SQL 形状），用 Go v8.5.8 构建逻辑计划并运行 `ExtractFD()`，导出逻辑计划树与 `FDToString` / 各算子 `FDSet.String()` / `NotNullCols` / `GroupByCols` / `HasAggBuilt`，由 Rust 在 `PlanArena` 重建后运行 `base::extract_fd` 并逐项比对（`arm64` + `amd64` 0 差异）。
- SQL E2E：本 Part 尚未接入 `buildProjection` 入口（默认 `OFF` 行为零变动；`ON` 仍命中 Part 3 的 `blocked("D09.14")`），无需单独跑 playground SQL 对比。

---

### 3.4 Part 3（`FD3`）：新 `ONLY_FULL_GROUP_BY` 检查（`logical_plan_builder.rs`）与严格 E2E

**目标文件**：
- `crates/planner/src/core/logical_plan_builder.rs`：
  - `build_projection_field`（`:1870-1878`）：移除 `blocked("D09.14")` 桩，写入 `ctx.vars.state.map_hash_code_to_unique_id_4_extended_col.insert(expr.hash_code().to_vec(), new_col.unique_id as isize)`，保留 `:1878` `new_col.collation_info.set_coercibility(expr.coercibility())` 无条件执行。
  - `build_projection`（`:2028-2040`）：移除 `blocked("D09.14")` 桩与 2 条 `log-skip` 注释，移植 Go `logical_plan_builder.go:1855-1956` 完整检查逻辑（含 `tidb_base::log_warn!`、`ErrFieldNotInGroupBy` 1055、`ErrMixOfGroupFuncAndFields` 8123、`fds.max_one_row(...)`、`fds.has_agg_built = false` 及 `#1155` panic 修复）。
- `crates/poc/session/src/lib.rs`（`IGNORED_SYSVARS`）与 `crates/poc/session/src/router/sync.rs`（`SYNCED_SYSVARS`）：按 `#541`/`#542` 既定开关同步模式加入 `"tidb_enable_new_only_full_group_by_check"`，使客户端 `SET @@tidb_enable_new_only_full_group_by_check = ON/OFF` 同步至新会话而不报 1235 或回退 PoC（PoC 自身不新增任何功能）。
- `docs/testing/rulings.toml`：登记 `#1155` 的 `divergence` 裁定（需在 Maya 于 `#1155` 确认、Lydia 评审无异议后写入，按宪章第九条第 3 款以 `approver = "pending-owner"` 提交并在当日汇总报备负责人，与现网 `R83`–`R86` 一致）。

**Stub 消除数**：消除 **2 条 `stubs.tsv` / 2 个 `stub_ratchet` 标记**（`planner`: `183 -> 181`），并移除 2 条 `log-skip` 注释。至此本任务范围内全部 **12 条 `stubs.tsv` / 13 个 ratchet 标记**清零。

**严格 E2E 验收用例矩阵（在独立 `tiup playground v8.5.8 --kv.binpath "$(tools/tikv-patched.sh)"` 上与 Go TiDB v8.5.8 逐条比对）**：

所有用例均在 `SET @@tidb_enable_new_only_full_group_by_check = ON` 下与 Go v8.5.8 对比**结果行、错误码、SQLSTATE 与完整错误文本**，同时回归 `OFF` 模式确认零退化（除 `#1155` 裁定项外要求 100% 字节级一致）：

| 类别 | 用例 SQL | 预期结果（Go v8.5.8 `ON`） |
|---|---|---|
| 基础 1055 报错 | `SELECT id, a FROM t1 GROUP BY a` | `ERROR 1055 (42000)`: `Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.id' ...` |
| 主键严格 FD 通过 | `SELECT id, a, b FROM t1 GROUP BY id` | 通过，返回行一致 |
| 无 GROUP BY 8123 报错 | `SELECT a, COUNT(*) FROM t1` | `ERROR 8123 (HY000)`: `In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'test.t1.a'; this is incompatible with sql_mode=only_full_group_by` |
| 无 GROUP BY 常量/常量列通过 | `SELECT 1, a, a + 1, COUNT(*) FROM t1 WHERE a = 10` | 通过，返回行一致 |
| 无 GROUP BY 标量非常量报错 | `SELECT a + 1, COUNT(*) FROM t1` | `ERROR 8123 (HY000)`，列名 `'test.t1.a'` |
| 可空 UNIQUE 报错（lax FD 不够） | `SELECT u, a FROM t1 GROUP BY u` | `ERROR 1055 (42000)`，列名 `'test.t1.a'` |
| 可空 UNIQUE + `IS NOT NULL` 升级通过 | `SELECT u, a FROM t1 WHERE u IS NOT NULL GROUP BY u` | 通过（旧检查 `OFF` 报错，新检查 `ON` 通过） |
| 非空 UNIQUE 通过 | `SELECT un, a FROM t1 GROUP BY un` | 通过 |
| `WHERE` 等价类传递通过 | `SELECT a, b FROM t1 WHERE a = b GROUP BY a` | 通过 |
| 生成列 1 级/多级传递通过 | `SELECT a, g FROM t1 GROUP BY a`（`g AS (a+1)`） | 通过 |
| GROUP BY 标量表达式 + 扩展列映射 | `SELECT a + 1, COUNT(*) FROM t1 GROUP BY a + 1` | 通过（覆盖 `MapHashCode2UniqueID4ExtendedCol`） |
| `ANY_VALUE` 豁免 | `SELECT ANY_VALUE(id), a FROM t1 GROUP BY a` | 通过 |
| `ORDER BY` 辅助列（有 GROUP BY）报错 | `SELECT a FROM t1 GROUP BY a ORDER BY b` | `ERROR 1055 (42000)`，`Expression #2 of SELECT list ... 'test.t1.b'`（与旧检查不同，须精确匹配新检查） |
| `ORDER BY` 辅助列（无 GROUP BY）通过 | `SELECT COUNT(*) FROM t1 ORDER BY a` | 通过（Rule #1：`Only1Zero && AuxiliaryColInOrderBy`） |
| `LEFT JOIN` 外表主键通过 | `SELECT t1.id, t1.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a GROUP BY t1.id` | 通过 |
| `LEFT JOIN` 内表非空主键通过 | `SELECT t2.id, t2.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a GROUP BY t2.id` | 通过（Rule 2 保留非空严格 FD） |
| `LEFT JOIN` 内表可空 UNIQUE 报错 / 加 `IS NOT NULL` 通过 | `SELECT t2.u, t2.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a [WHERE t2.u IS NOT NULL] GROUP BY t2.u` | 无 `WHERE` 报 1055；有 `WHERE` 通过 |
| `LEFT JOIN` Rule 5 `InnerIsFalse` 通过 | `SELECT t1.id, t2.a FROM t1 LEFT JOIN t2 ON FALSE GROUP BY t1.id` | 通过（旧检查 `OFF` 报错，新检查 `ON` 通过） |
| `LEFT JOIN` Rule 5 内表等价保持 Go 行为 | `SELECT t1.id, t2.a, t2.b FROM t1 LEFT JOIN t2 ON t2.a = t2.b GROUP BY t1.id, t2.a` | `ERROR 1055`（`#1156` `go-bug-kept`） |
| `JOIN ... USING` + `WHERE`（`FullSchema`） | `SELECT a, b FROM t1 JOIN t2 USING (id, a, b) WHERE a = 10 GROUP BY id` | 通过 |
| `SEMI JOIN`（`IN` 子查询）与 `Apply`（`EXISTS` 关联子查询） | `SELECT t1.id, t1.a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.a = t1.a) GROUP BY t1.id` | 通过 |
| `UNION ALL` 子查询公共等价类通过 | `SELECT x.a, x.b FROM (SELECT a, b FROM t1 WHERE a = b UNION ALL SELECT a, b FROM t2 WHERE a = b) x GROUP BY x.a` | 通过 |
| 派生表内层聚合后重置 `HasAggBuilt` | `SELECT x.a, t2.b FROM (SELECT a, COUNT(*) c FROM t1 GROUP BY a) x JOIN t2 ON x.a = t2.a` | 通过 |
| `HAVING` 聚合通过与非聚合列报错 | `SELECT a FROM t1 GROUP BY a HAVING COUNT(b) > 0`；`SELECT a, b FROM t1 GROUP BY a HAVING b > 0` | 前者通过；后者 `ERROR 1055`（列名 `'test.t1.b'`） |
| `SET_VAR` hint 触发与 `sql_mode` 关闭 | `SELECT /*+ SET_VAR(tidb_enable_new_only_full_group_by_check=ON) */ u, a FROM t1 WHERE u IS NOT NULL GROUP BY u`；`SET sql_mode=''` | 均通过 |
| 非确定函数 0 列（`#1155` 宪章第九条第 3 款） | `SELECT a, RAND() FROM t1 GROUP BY a`；`SELECT RAND(), COUNT(*) FROM t1`；`SELECT a, UUID() FROM t1 GROUP BY a`；`SELECT a, 1 + RAND() FROM t1 GROUP BY a` | Go v8.5.8 `ON` panic（1105）；`tidb-rs` 按 `#1155` 方案 A 正常返回结果行（与 Go `OFF` 及 MySQL 一致） |
| 非确定函数含列（`#1155` 边界） | `SELECT a, RAND(a) FROM t1 GROUP BY a`；`SELECT a, RAND(b) FROM t1 GROUP BY a` | 按 `#1155` 方案 A，两者均返 `ERROR 1055`（匹配 Go `ON`） |

> 注：`GROUP BY ... WITH ROLLUP` 当前在 `tidb-planner` 的 `build_select`（`logical_plan_builder.rs:7902-7907`）即因 `buildExpand`（`D09.4`）返回 `blocked` 且路由 `precheck.rs:188-192` 会先回退 PoC，不会进入 `build_projection`，因此不列入本矩阵。

---

## 4. Go → Rust 关键设计与映射说明

1. **哈希码表键类型（`Vec<u8>` 替代 Go `string`）**：
   - Go 的 `expr.HashCode()` 返回二进制 `[]byte`（不保证合法 UTF-8），Go 用 `string(hashCode)` 作为 `map[string]int` 的键。
   - Rust 中 `Expr::hash_code(&self) -> &[u8]`，因此：
     - `FDSet::hash_code_to_unique_id` 统一使用 `BTreeMap<Vec<u8>, isize>`（在 `MakeOuterJoin` / `AddFrom` / `ExtractFDForInnerJoin` 中需要遍历合并，使用有序表满足 `M-MAPORDER` 映射规则——Go map 随机遍历在 Rust 中取确定顺序）。
     - `SessionState::map_hash_code_to_unique_id_4_extended_col` 使用 `HashMap<Vec<u8>, isize>`（仅按 key 查找/插入/清空，不遍历）。
   - `FDSet::register_unique_id(&mut self, hash_code: &[u8], unique_id: isize)` 与 `is_hash_code_registered(&self, hash_code: &[u8]) -> (isize, bool)` 直接接受 `&[u8]` 切片查找，避免查询路径多余分配；`isize` 与 `FastIntSet` 元素类型完全对齐。
2. **`FastIntSet` 所有权语义**：
   - Go 的 `FastIntSet` 值拷贝会共享底层 `*intsets.Sparse`，而 `crates/base/src/intset.rs` 的 `Clone` 深拷贝 `Sparse`（等同 Go 的 `Copy()`）。在 `fd_graph.rs` 中全部按值/显式克隆操作，语义清晰且无隐式别名污染。
3. **`LogicalPlan::extract_fd` 与 arena 分发（遵循 `N1` 计划表示与 `M-PLAN` 映射规则——Go 计划接口方法在 Rust 中通过 arena + `PlanId` 分发）**：
   - 在 `BaseLogicalPlan` 新增 `pub fd_set: Option<FDSet>` 字段。
   - 在 `LogicalPlan` trait（`crates/planner/src/base.rs`）新增三个方法，并在 `base.rs` 按现有 `build_key_info` / `prune_columns` 的 `logical_dispatch!` 模式新增自由函数 `pub fn extract_fd(ctx: &mut PlanCtx<'_>, id: PlanId) -> Result<FDSet, Error>`（`take` → 调用 → `put`，彻底避免递归借用冲突）：
     - `fn fds(&self) -> Option<&FDSet>`（默认委托 `self.base().fds()`）
     - `fn set_fds(&mut self, fd: FDSet)`（默认委托 `self.base_mut().set_fds(fd)`）
     - `fn extract_fd(&mut self, ctx: &mut PlanCtx<'_>, this: PlanId) -> Result<FDSet, Error>`（默认调用 `base_logical_plan::extract_fd`）
   - 溯源标记规范（满足 `scripts/check_one_translation.py` 唯一翻译检查）：`// go: BaseLogicalPlan.{ExtractFD,FDs,SetFDs}` 仅标注在 `logicalop/base_logical_plan.rs`；`base.rs` 中的 trait 默认方法与分发函数统一标 `// glue: dispatch`；`logical_join.rs` / `logical_aggregation.rs` 等已有固有方法沿用 `// go:` 标在固有方法上、`impl LogicalPlan` 内标 `// glue: dispatch`。
   - `LogicalApply`（内嵌 `pub join: LogicalJoin`）须在 `impl LogicalPlan for LogicalApply` 中显式重写 `extract_fd`，将自身的 `this: PlanId` 转发给 `self.join.extract_fd_for_{inner,outer,semi}_join(ctx, this, &eq_cond)`，并经由 `self.join` 读取子计划与 schema。
   - `build_projection` 处：先克隆 `let exprs = proj.exprs.clone()`，将 `proj` 通过 `let proj_id = ctx.arena.alloc(Box::new(proj))` 放入 arena，再调用 `let mut fds = crate::base::extract_fd(ctx, proj_id)?`；检查不通过直接返回 `Err`（arena 随语句丢弃）。检查通过后，在本地 `fds` 上执行 `fds.max_one_row(projection_unique_ids)`（如 `Only1Zero`）与 `fds.has_agg_built = false`，再显式调用 `ctx.arena.get_mut(proj_id).set_fds(fds)` 写回 `proj` 节点的 `fd_set`（注意这是写回 `FDSet`，而非 `BaseLogicalPlan.max_one_row: bool` 字段），最后直接返回 `Ok((proj_id, exprs, old_len))` 不再二次 `alloc`。
4. **错误传播的 `L2`（结构性改写）适配**：
   - `null_misc::is_null_rejected` 在 `tidb-rs` 中返回 `Result<bool, Error>`（传播常量折叠中的 `blocked` 错误），因此 `funcdep_misc::extract_not_null_from_conds` 返回 `Result<FastIntSet, Error>`（`L2`），由 `DataSource` / `LogicalSelection` / `LogicalProjection` / `LogicalAggregation` / `LogicalJoin` 五类调用方用 `?` 向上传播。
   - `LogicalApply::extract_fd` 调用 `new_function_internal`（`ast::EQ`）同样返回 `Result<ExprRef, Error>`，经 `extract_fd` 的 `Result<FDSet, Error>` 自然传播。
   - `DataSource::extract_fd` 严格沿用 `DataSource::build_key_info`（`crates/planner/src/logicalop/logical_datasource.rs:475-501`）的 `N0` 同步缓存未命中约定（`L2`）：调用 `domainmisc::get_latest_index_info` 遇到 `is_latest_table_not_resident`、`blocked_by` 或 `is_incompatible_metadata` 时向上返回 `Err(err)`（由 `tidb-session` 异步预热表元数据后重试规划）；其余错误（如单测/govec 无 domain 时的 `domain not found for ctx`）则与 Go `:470-473` 一致，缓存已构建的 `fds` 并返回 `Ok(fds)`。
5. **`DataSource::extract_fd` 索引列解析与 `LogicalSelection` / `LogicalAggregation` / `LogicalProjection` 细节**：
   - **在线 DDL 列偏移安全**：`tidb-rs` 的 `build_data_source`（`logical_plan_builder.rs:8373`）仅把 `StatePublic` 列收入 `ds.tbl_cols`，而 `table_info.columns` 可能含非 public 列。因此 `DataSource::extract_fd` 解析索引列时通过 `ref_col.id` 查 `self.tbl_cols_by_id` 获取 `UniqueID`（与 `build_key_info_misc.rs:64-65` 一致），避免直接用 `self.tbl_cols[idx_col.offset]` 产生错位或越界。
   - **`LogicalSelection::extract_fd`**（`logical_selection.go:259-270`）：`outputColsUniqueIDs` 在 `children[0]` 为 `LogicalJoin` 且 `full_schema.is_some()` 时取 `join.full_schema.columns`，而 `extract_not_null_from_conds` 仍按 Go 传 `self.schema(&ctx.arena)`（`p.Schema()`，而非 `FullSchema`）。
   - **`LogicalAggregation::extract_fd`**（`logical_aggregation.go:468`）：Go `aggDes.Name != "firstrow"` 对应 `agg_des.name != "firstrow"`；无 GROUP BY 时写入哨兵 `0`。
   - **`LogicalProjection::extract_fd`**（`logical_projection.go:479-484`）：遇到非确定标量函数时先查询 `is_hash_code_registered`（未命中返回 `(-1, false)`），按 Go 跳过建边并在未命中时注册 `(hash_code, -1)`（不把未命中写成 `0`，从而避免与 `LogicalAggregation` 的 `0` 哨兵冲突）。
6. **消除子算子 `FDSet` 指针别名（`LogicalJoin::extract_fd_for_*`）**：
   - Go 的 `LogicalJoin.ExtractFDFor{Semi,Inner,Outer}Join` 直接写 `fds := leftFD` / `outerFD` 并原地修改子算子缓存的 `*FDSet`（`logical_join.go:802,822,857,950`）。
   - Rust 按值返回 `FDSet`，在 `LogicalJoin` 内部修改自己的 `fds` 并缓存在 join 节点上，不再副作用式篡改左/外子节点的 `fd_set`。对外行为等价的核心原因是：任何 SQL 路径都不会对同一个 join 节点二次调用 `ExtractFD()`（从而不会重读被 Go 副作用修改后的左/外子节点 `fdSet`），同时 `FDToString`（`stringer.go:60-83`）在 `LogicalJoin` 处终止，且优化器无其他规则回读子节点 `FDs()`。
7. **确定性顺序（`M-MAPORDER` 映射规则）**：
   - `LogicalApply::extract_fd` 对 `correlatedCols` 去重时使用保持首次出现顺序的 `Vec` + `HashSet<i64>`（或 `BTreeMap<i64, _>`）替代 Go 的 `map[int64]*CorrelatedColumn` 随机遍历。
   - `FDSet::hash_code_to_unique_id` 采用 `BTreeMap<Vec<u8>, isize>`，保证合并与冲突告警顺序完全确定。
8. **日志对齐（`N9` 可观测性）**：
   - 全部 7 处 `logutil.BgLogger().Warn(...)` 均按原文使用 `tidb_base::log_warn!` 移植：`fd_graph.go:862,933,1200,1218,1223` 与 `logical_plan_builder.go:1880,1945`（同时删除 `logical_plan_builder.rs:2032-2033` 原有的 2 条 `log-skip`）。

---

## 5. 与 Go v8.5.8 的已知差异与上游问题

### 5.1 宪章第九条第 3 款：可复现的 Go v8.5.8 运行时 panic（`#1155`，`go-bug-fixed`）

- **Go 位置**：`pkg/planner/core/operator/logicalop/logical_projection.go:479-484` + `pkg/planner/core/logical_plan_builder.go:1878-1910`。
- **现象与复现**（已在本地 Go TiDB v8.5.8 `--store=unistore` 实测，原始输出见 `#1155`）：
  - 在 `tidb_enable_new_only_full_group_by_check = ON` 下，`SELECT a, RAND() FROM t1 GROUP BY a`、`SELECT RAND(), COUNT(*) FROM t1`、`SELECT a, UUID() FROM t1 GROUP BY a`、`SELECT a, 1 + RAND() FROM t1 GROUP BY a` 均在 Go v8.5.8 上直接触发运行时 panic：`ERROR 1105 (HY000): runtime error: index out of range [0] with length 0`。
  - 同一查询在 Go 默认旧检查（`OFF`）和 MySQL 8.0 上均正常执行并返回结果行。
- **根因**：`LogicalProjection.ExtractFD` 遇到非确定标量函数时跳过建边并注册哨兵 `-1`；`buildProjection` 查出 `-1` 后四条规则均不通过，直接取 `baseCols := expression.ExtractColumns(expr); errShowCol := baseCols[0]`，当表达式不含列引用时越界 panic。
- **建议做法（方案 A，严格符合宪章第九条第 3 款）**：
  - `LogicalProjection::extract_fd` 仍按 Go 注册 `-1`（保持 `FDSet` 与 govec 100% 一致）。
  - 在 `PlanBuilder::build_projection` 报错路径中，若 `base_cols.is_empty()`（即 0 列非确定标量函数），直接 `continue` 放行，不再越界 panic。
  - 含列引用的非确定函数（如 `RAND(a)` / `RAND() + a`）在 Go `ON` 下不 panic，返回 `ERROR 1055`，方案 A 保持与 Go `ON` 一致（将偏差严格收窄到可复现 panic，不超出第九条第 3 款边界）。
  - *备选方案 B*：在 `scalar_unique_id == -1` 时逐列检查 `base_cols` 是否全部在 `ConstantCols` / `GroupByCols` / `strictClosure` 中（同时放行 `RAND()` 与 `RAND(a)`，仍拒绝 `RAND(b)`）。由于 `RAND(a)` 在 Go `ON` 上不 panic，若选用方案 B 需负责人审批；本 spec 默认推荐方案 A。
- **裁定流程**：待协调人（Maya）在 `#1155` 确认复现成立且属第九条第 3 款、评审人（Lydia）无异议后，于 Part 3 在 `docs/testing/rulings.toml` 登记 `approver = "pending-owner"` 裁定并随每日汇总报备负责人。

### 5.2 照 Go 移植的上游问题（`#1156`，`go-bug-kept`）

以下三处 `pkg/planner/funcdep/fd_graph.go` 的 Go 实现缺陷不造成 panic、安全问题或错误结果行，按宪章第九条第 2 款照 Go 1:1 移植并由 `funcdep` govec 向量钉住，已在 `#1156` 登记技术债：

1. **`MakeOuterJoin` Rule 5 静默丢弃等价边**（`fd_graph.go:843,848`）：调用 `addFunctionalDependency` 添加 `from == to` 的等价边，命中 `:245` `to.SubsetOf(from)` 直接返回。已在 Go v8.5.8 实测 `SELECT t1.id, t2.a, t2.b FROM t1 LEFT JOIN t2 ON t2.a = t2.b GROUP BY t1.id, t2.a` 报 `ERROR 1055`（`ON`/`OFF` 一致）。
2. **`addFunctionalDependency` 将 lax FD 合并为 strict FD**（`fd_graph.go:284-290`）：`else if fd.strict && !fd.equiv && fd.from.Equals(from)` 未检查 `newFD.strict`，导致已有 `A --> B` 时加入 `A ~~> D` 被合并成严格边 `A --> BD`。
3. **`ProjectCols` 残留未投影的 `ncEdges`**（`fd_graph.go:1138-1141`）：`!nc.conditionNC.Intersects(cols)` 时直接 `continue` 而未从切片删除；另 `:1051-1055` 对等价边求交可能留下 `()==()` / `(a)==(a)`。

### 5.3 仅内部实现差异（无用户可见行为变化）

| 差异点 | Go 位置 | Rust 做法 | 原因与影响 |
|---|---|---|---|
| `LogicalUnionAll.ExtractFD` 哈希表初始化 | `logical_union_all.go:201`（`&fd.FDSet{}`，`HashCodeToUniqueID == nil`） | `FDSet::default()`（初始化空 `BTreeMap`） | 消除潜在 nil-map panic 风险；实测 Go v8.5.8 SQL 路径无可见差异 |
| `LogicalJoin.ExtractFDFor*` 子算子 `FDSet` 别名 | `logical_join.go:802,822,857,950`（原地写子节点指针） | 值拷贝，仅缓存于 join 节点 | 避免跨节点副作用；`FDToString` 与规划器均不回读子节点 `FDs()` |
| `DataSource.ExtractFD` 缓存重算判定 | `logical_datasource.go:441`（`ds.FDs() == nil \|\| ds.AllConds != nil`） | `self.base.fds().is_none() \|\| !self.all_conds.is_empty()` | Rust `Vec` 不区分 `nil` 与空切片；`all_conds` 为空时重算结果与缓存完全等价 |
| `DataSource.ExtractFD` 传播 `N0` 缓存未命中错误 | `logical_datasource.go:470-473`（吞掉 `err` 返回部分 `fds`） | 传播 `ErrLatestTableNotResident` / `blocked_by` / `incompatible_metadata`，其余匹配 Go | 与 `DataSource::build_key_info` 一致的 `N0`（crate 分层与共享边界）同步约定（`L2` 结构性改写） |
| `DataSource.ExtractFD` 索引列按 `ColumnInfo.id` 查找 | `logical_datasource.go:496`（`ds.TblCols[idxCol.Offset]`） | 按 `ref_col.id` 查 `self.tbl_cols_by_id` | 防止在线 DDL 含非 `StatePublic` 列时与 `ds.tbl_cols` 下标错位（`StatePublic` 全表与 Go 完全一致） |

---

## 6. 维护者已定（宪章第九条第 2、3 款）

- **不新开块，拆为 3 个可独立合并的 Part**（`FD1` 核心图 → `FD2` `funcdep_misc` + 全量算子 `ExtractFD` → `FD3` 新 `ONLY_FULL_GROUP_BY` + 开关同步 + E2E），每 Part 均在约 2k 行内并独立完成 `tidb-rs` + `tidb-rs-tracker` 收尾。
- **在 Part 2 一并移植 `LogicalApply.ExtractFD`（`D09.3`）与 `LogicalUnionAll.ExtractFD`（`D09.5`）**，共约 60 行，避免两类已移植算子在开启新检查时静默继承错误 FD（遵守 `CLAUDE.md` Rule 3 无静默回退）。
- **在 Part 3 将 `tidb_enable_new_only_full_group_by_check` 加入 `IGNORED_SYSVARS` + `SYNCED_SYSVARS`**（沿用 `#541`/`#542` 开关同步惯例，不在 PoC 实现任何新逻辑）。
- **`FDSet::hash_code_to_unique_id` 采用 `BTreeMap<Vec<u8>, isize>`、`SessionState::map_hash_code_to_unique_id_4_extended_col` 采用 `HashMap<Vec<u8>, isize>`**、`FDSet` 采用值语义不别名子算子、`DataSource::extract_fd` 沿用 `N0` 缓存未命中错误传播与 `tbl_cols_by_id` 查找。
- **`#1156` 中的 3 处 `fd_graph.go` 非 panic 缺陷照 Go 1:1 移植**并由 govec 钉住。
- **`#1155` 的 0 列非确定标量函数（`RAND()`、`UUID()`、`1 + RAND()`）panic 按宪章第九条第 3 款采用方案 A 修复**（待 Maya 在 `#1155` 确认、Lydia 评审无异议后随 Part 3 登记裁定）。

## 7. 需要负责人决定（宪章第九条第 1 款）

**无。**

（注：若协调人或评审人在 `#1155` 评审中认为应同时放行 `RAND(a)` / `RAND() + a` 即选用方案 B，则因该子项在 Go v8.5.8 上为 `ERROR 1055` 而非 panic，届时再单独提请负责人决定。）
