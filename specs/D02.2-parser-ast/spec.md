# D02.2 parser 的 AST 缺口：块 spec

状态：维护者起草（2026-12-18），第 1 片随 PR 提交。

## 1. 背景

tracker 中登记为 `blocked-by:D02.2` 的边界桩有 25 个（`data/stubs.tsv`）。它们的共同原因是"Rust 的 parser / AST 没有建模 Go parser 建出的某个东西"，规划器碰到时只能停在边界。按项目经验，先确认每个桩能否被只读 SELECT 路径上的 SQL 触发，再决定是否移植。

可达性的判断方法：在 `crates/parser/grammar/tidb_typed.y` 中，从 `SelectStmt`、`SetOprStmt`、`SubSelect` 出发求语法闭包，列出闭包内仍是占位动作（`ph(...)`）的产生式。闭包内只剩 `TableSampleOpt`、`SELECT ... INTO OUTFILE` 的字段/行选项和两个 `Item` / `String` 类型的空产生式；`CastType`、`TableRefs` / `JoinTable` / `TableFactor`、`IndexHint`、`ByItem` 以及所有 `Expr` 类型的非终结符在闭包内都已手工移植。

## 2. 25 个桩的分类

| 桩（文件 / 符号） | 只读 SELECT 可达？ | Go 的行为 | 处理 |
|---|---|---|---|
| `logical_plan_builder.rs` `enter`（`itemTransformer` / `gbyResolver` / `aggOrderByResolver`） | **可达**：`PREPARE s FROM 'SELECT ... ORDER BY ?'`（以及 `GROUP BY ?`、`GROUP_CONCAT(... ORDER BY ?)`、窗口 `ORDER BY ?`） | 顶层 `?` 换成 `ast.PositionExpr{P: ?}`，按参数值取选择列 | **第 1 片（本 PR）** |
| `preprocess.rs` `enter`、`logical_plan_builder.rs` `build_data_source`（TABLESAMPLE） | **可达**：`SELECT * FROM t TABLESAMPLE REGIONS()` | 解析 `ast.TableSample`，建 `TableSampleInfo`，执行器 `TableSampleExecutor`（只支持 REGIONS） | 后续片：parser AST + 规划 + 执行器，约 1–1.5k 行 |
| `optimizer.rs` `do_optimize`、`logical_optimize`、`physical_optimize`（优化器 trace 分支） | **可达**：`EXPLAIN FORMAT = 'cost_trace' SELECT ...` 打开 `EnableOptimizeTrace` | `pkg/util/tracing` 的 `OptimizeTracer`、各算子的 `BuildPlanTrace` | 后续片；原因不是 parser，块号应改为优化器 trace（D09.13 或新块），约 0.6–1k 行 |
| `optimizer.rs` `do_optimize_plan`、`refine_ce_trace`；`optimize.rs` `optimize`、`optimize_stmt_with_binding`（debug trace / CE trace） | 不可达：只由 `PLAN REPLAYER` / `TRACE PLAN` 打开 | — | 随 PLAN REPLAYER / TRACE 语句 |
| `expression_rewriter.rs` `cast_target_type` | 不可达：`CAST` / `CONVERT` 只用 `CastType`，已全部手工移植；`FieldType.unported` 只来自列定义（DDL） | — | 防御性检查，留到列定义语法移植 |
| `expression_rewriter.rs` `leave`（`Expr::Unported`） | 不可达：`Expr` 占位只在 DDL / DML 产生式（`SignedLiteral`、`NowSymOptionFraction`、`DefaultOrExpression`、`MaxValueOrExpression`、`ProcedureCall`） | — | 写路径 / DDL |
| `logical_plan_builder.rs` `build_result_set_node`（FROM 占位） | 不可达：SELECT 闭包内 `ResultSetNode` 没有占位 | — | 写路径 / DDL |
| `logical_plan_builder.rs` `build_join`（没有左侧） | 不可达：`TableRefs` / `JoinTable` 总是设置左侧 | — | 防御性检查 |
| `point_get_plan.rs` `index_is_available_by_hints` | 不可达：注释式 hint 已在 AST 中并已处理；`IndexHint.unported` 语法从不设置 | — | 登记说明已过时；可在清理片中删除 |
| `plan_cache_utils.rs` `generate_plan_cache_stmt_with_ast_bytes` | 不可达（只读）：PREPARE 非 SELECT 语句；标记数校验是 Go 没有的防御检查（#356） | — | 写路径 |
| `plan_cacheable_checker.rs` `is_ast_cacheable`、`unported` | 不可达：INSERT / UPDATE / DELETE 与占位节点 | — | 写路径 |
| `preprocess.rs` `alias_checker_enter`（DELETE）、`erase_last_semicolon`（`SetText`）、`has_auto_convert_warning`（`ColumnDef`） | 不可达 | — | 写路径 / DDL |
| `select.rs` `drop`（`ResetContextOfStmt` 的未移植语句） | 不可达：`Stmt::Unported` 只有 DML / DDL / ADMIN 等 | — | 写路径 / DDL |
| `glue.rs` `is_read_only`、`session.rs` `validate_statement_in_txn`、`stmtctx.rs` `get_stmt_label` | 不可达：只对 `Stmt::Unported`（含 IMPORT INTO） | — | 写路径 / DDL |

## 3. 第 1 片：参数化位置项（`ORDER BY ?` 等）

### 3.1 Go 的行为（v8.5.8）

- `pkg/parser/ast/expressions.go` `PositionExpr{N int; P ExprNode}`：parser 只设 `N`（`ByItem` 中的整数字面量），`Accept` 会访问 `P`，`Restore` 只写 `N`。
- `expression.ConstructPositionExpr(p)` 返回 `&ast.PositionExpr{P: p}`；`PosFromPositionExpr` 在 `P != nil` 时用 `ParamMarkerExpression` + `GetIntFromConstant` 取位置。
- `itemTransformer.Enter`（`buildSortWithCheck`、`buildByItemsForWindow`）：顶层 `?` 换成 `PositionExpr`，写回 `item.Expr`。它的 `Leave` 返回 `false`，所以非顶层的 `?` 不会被替换。
- `gbyResolver.Enter` / `aggOrderByResolver.Enter`：顶层 `?` 且 `getUintFromNode` 得到非 NULL 的整数时换成 `PositionExpr`，跳过子节点，随后 `Leave` 的 `PositionExpr` 分支按位置取选择列 / 参数。
- `expressionRewriter.positionToScalarFunc`：`P != nil` 时读栈顶常量（`P` 的改写结果）；NULL 时保留该常量直接返回；取值出错或越界时报 `ErrUnknownColumn("?", 子句)`。

### 3.2 Rust 的做法

- `ast::Expr::Position(Box<ast::PositionExpr>)`，`PositionExpr { n, p: Option<Expr> }`（L1）；grammar 的 `ByItem` 只设 `n`。restore、`ExpressionDeepEqual`、各遍历器按 Go 的 `Accept` 访问 `p`。
- `ConstructPositionExpr`（L2）：`P` 持有参数标记的副本（偏移与序号）。Go 共享同一个 `*ParamMarkerExpr` 指针；PREPARE 编号之后序号不再变化，副本读到的是同一个参数。
- AST 是共享且只读的（D09.1 §3）：`itemTransformer` 返回新节点，调用方用 `VisitExpr::Local` 改写它，而不是写回 `item.Expr`；`gbyResolver` / `aggOrderByResolver` 的 `Enter` 返回新的 `PositionExpr`，遍历随即调用 `Leave` 的位置分支（`leave_position`）。位置为 NULL 时返回原来的 `?`：它的改写结果与 Go 改写 `PositionExpr{P: ?}` 相同（`positionToScalarFunc` 在 NULL 时把参数常量留在栈上）。
- 删除的桩：`itemTransformer.Enter`、`gbyResolver.Enter`、`aggOrderByResolver.Enter` 的 `blocked-by:D02.2`（tracker 中一行 `logical_plan_builder.rs enter`），以及 `positionToScalarFunc` 的 L2 限制。棘轮 planner 162 → 159。

### 3.3 测试

- govec `selectbuild` 新增 `sys/ps` 记录（tracker 同名分支）：14 条预处理语句，各在 `ONLY_FULL_GROUP_BY` 开 / 关下按 PREPARE（无参数值）与 EXECUTE（每组参数）构建，共 126 条：计划、错误（1054 `'?'`、`Unknown column 'N' in 'group statement'`、1055、1056）与 Go 逐项一致。回放的表达式上下文改为与 `core.MockContext` 相同的"不使用计划缓存"状态（参数常量不带 `ParamMarker` 引用），已有记录不受影响。
- 单元测试 `prepare_builds_parameterized_positions`：PREPARE 这四类语句不再停在边界，且计划缓存按 Go 的原因跳过（`'order by ?'` / `'group by ?'`）。
- `pos_from_position_expr_literal_and_param` 改用 `ast::PositionExpr`。

### 3.4 与 Go 的已知差异

1. Go 把 `PositionExpr` 写回 `ORDER BY` 的 `item.Expr`（`logical_plan_builder.go:2411`、窗口的 `:6973`），之后对同一 AST 的 `Restore` 会把该项写成 `0`（`PositionExpr.Restore` 只写 `N`）。Rust 不修改 AST，restore 仍写 `?`。目前只读路径上没有在构建计划之后再 restore 预处理语句 AST 的地方（绑定匹配用的是 PREPARE 时的规范化文本）；若以后出现，需要在这里重新评估。
2. `ast.PositionExpr` 中 `P` 不是 `*driver.ParamMarkerExpr` 时，Go 的类型断言 panic（只有 `ConstructPositionExpr` 设 `P`，不会发生）；Rust 为 `unreachable!`。

## 4. 后续片（建议顺序）

1. **TABLESAMPLE REGIONS**：parser 的 `TableSampleOpt` / `TableSample` AST（L1），预处理检查，`buildDataSource` 的 `TableSampleInfo`，执行器 `TableSampleExecutor`（`pkg/executor/sample.go`）。
2. **EXPLAIN FORMAT = 'cost_trace'**：优化器 trace（`pkg/util/tracing` 与 `BuildPlanTrace`）；先在 tracker 中把这 3 个桩改到正确的块。
3. **清理**：`index_is_available_by_hints` 的过时说明与死检查、`cast_target_type` 和 `build_join` 的防御检查改为注释说明的不可达分支（或在列定义语法移植后删除）。
4. 其余桩随写路径 / DDL / PLAN REPLAYER / TRACE 阶段处理（Rule 15 的 phase-deferred）。
