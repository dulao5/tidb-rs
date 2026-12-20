# D02.2 parser 运行时与 AST 缺口：块 spec

状态：2026-12-18 维护者起草（切片 1 参数化位置项、切片 2 `TABLESAMPLE REGIONS` 已合入）；2026-12-20 对剩余 **22 条 `D02.2` 边界桩（33 处棘轮命中 + 6 处未计入棘轮的跨行 `blocked("D02.2", ...)` 调用）** 完成全量 SQL 可达性审计与收尾切片设计（基线 `tidb-rs@f7749c3b`、`tidb-rs-tracker@488bb0b`，对照 Go TiDB v8.5.8）。待评审后按切片实施。

---

## 1. 背景与审计方法

tracker 中 `D02.2`（parser 运行时：lexer、语法动作、hint parser、format）在 `data/blocks.tsv` 已标记 `DONE`，但 `data/stubs.tsv` 仍遗留 **22 条 `blocked-by:D02.2` 边界桩**（对应 `scripts/check_stub_ratchet.py --list` 的 **33 处**单行匹配；另有 **6 处跨行 `blocked(\n"D02.2", ...)` 调用**因单行正则未计入棘轮，一并纳入本次边界桩清零；`crates/planner/src/hint/hint_query_block.rs:132` 仅是文档注释，不计入桩）。切片 1（`ORDER BY ?` 等参数化位置项，`#1222`）与切片 2（`TABLESAMPLE REGIONS`，见同目录 `tablesample.md`、`#1250`）合入后，原 spec 中的 25 桩已降至 22 桩。

本次审计不再只检查 `SelectStmt` / `SetOprStmt` / `SubSelect`，而是对当前只读阶段路由器（`crates/poc/session/src/router/mod.rs`、`precheck.rs`）准入的**全部语句入口**做全量核查：

1. **语法闭包检查**（`crates/parser/grammar/tidb_typed.y`，693 个非终结符）：
   - `SelectStmt` / `SetOprStmt` / `SubSelect` 闭包（199 个非终结符）：除 `SELECT ... INTO OUTFILE` 选项（`precheck.rs:197` 与 `plan_cache_utils.rs:729` 已显式拒绝）及 2 个无用占位（`OptInteger#0`、`OptionalBraces#0/#1`）外，**0 个 `ph()` 占位规则**；`CastType`、`TableRefs` / `JoinTable` / `TableFactor`、`IndexHint`、`ByItem`、`WithClause`、`WindowSpec`、`TableSampleOpt`、`SelectLockOpt` 及全部表达式均已手工移植。
   - 其余已准入根规则：`ExecuteStmt` / `DeallocateStmt` / `UseStmt` / `CommitStmt` / `RollbackStmt` / `BeginTransactionStmt` / `CreateIndexStmt` / `DropIndexStmt` 均为 0 个 `ph()`；`ShowStmt` 仅 `SHOW PROFILE` 与 `SHOW PLACEMENT FOR ...` 为 `ph()`；`SetStmt` 仅 `SET PASSWORD` / `SET CONFIG` / `SET RESOURCE GROUP` 为 `ph()`；`AdminStmt` 除已移植的 6 种 `ADMIN SHOW DDL* / BDR ROLE` 外为 `ph()`；`TraceStmt`（101 处）与 `PlanReplayerStmt`（441 处）为 `ph()`。
   - 全文件 `unported:` 赋值仅 3 处（`WithClause` L3016、`IndexHint` L3215、`SelectLockInfo` L3384），**全部恒为 `None`**；全文件 14 处 `Join { ... }` 构造**全部设置 `left: Some(...)`**；`ResultSetNode` / `SetOprNode` / `Join` / `IndexHint` 类型均无任何 `ph()` 产生式；`FieldType` 占位（`BlobType` / `TextType` / `Type`）与 `Expr` 占位（`DefaultOrExpression*`、`MaxValueOrExpression*`、`NowSymOptionFraction*`、`NextValueForSequenceParentheses`、`ProcedureCall`、`SignedLiteral`）仅出现在 DDL / DML / `CALL` 产生式。
   - 全文件 5 处 `paramMarker` 产生式（`LimitOption` L3272、`OptLeadLagInfo` L3121、`SimpleExpr` L2332、`WindowFrameBound` L3083、`WindowFrameStart` L3072）对照 Go 各节点 `Accept` 核查：`plan_cacheable_checker::Walker::stmt`（`plan_cacheable_checker.rs:345-360`）已遍历 `Stmt::Admin.where_`（L357-359），**仅漏遍历 2 处 Go `Accept` 实际访问的子表达式**：`Stmt::Begin.as_of.ts_expr`（Go `misc.go:642-657`，`ast.rs:1127`）与 `Stmt::CreateIndex.index_part_specifications[i].expr`（Go `ddl.go:330-343, 1902-1917`，`ast.rs:1019`）。相反，Go 的 `KillStmt.Accept`（`misc.go:1051-1058`）与 `IndexOption.Accept`（`ddl.go:841-848`）**刻意不访问子节点**，因此 `KillStmt.expr` 与 `IndexOption.condition` **不应**被 `Walker` 遍历（详见 §5）。
2. **既有测试与周报基线检查**：
   - `tools/weekly/slowlog-expected.json` 与 `tools/ab/prototype-not-supported.txt`：**0 处**命中 `D02.2`。
   - `crates/planner/tests/govec_explain.rs:1202`：固定了 `("D02.2", 8)`（均为 `EXPLAIN [ANALYZE] FORMAT = 'cost_trace'`，命中 `optimizer.rs:1344`）与 `("D10.9", 2)`（快路径 `PointGet`/`BatchPointGet` 的 `cost_trace`，命中 `point_get_plan.rs:1408`）。
   - `crates/planner/tests/govec_plancache.rs:63`：固定了 `("D02.2", 16)`（16 条 DML `insert`/`update`/`delete` 记录命中 `plan_cacheable_checker.rs:59`）。
   - `crates/session/src/tests.rs:972, 1086-1090`：2 个单元测试断言 `D02.2`（L972 直接调用 `reset_context_of_stmt` 测 `CREATE TABLE`；L1086 调用 `execute_stmt(unported(), "INSERT ...")`，绕过 `reset_context_of_stmt` 后在 `session.rs:4891` → `stmtctx.rs:2533` `get_stmt_label` 命中 `D02.2`）。

---

## 2. 全部 22 个 `D02.2` 桩（33 处棘轮 + 6 处跨行调用）的可达性矩阵与处置结论

> 术语首现说明：`D05.4` = stale read 事务与 `AS OF`（P3）；`D09.0` = planbuilder 骨架与 preprocess（P3，`VS1-10` 为其垂直切片 1 预处理部分）；`D09.13` = 优化器驱动与规则框架（P3）；`D09.15` = DML 写路径计划构建（X 阶段延后）；`D09.17` = DDL / ANALYZE / IMPORT / BRIE 计划构建（X，Go 侧承担）；`D10.8` = 点查快路径（P3）；`D10.9` = 后处理与 EXPLAIN 输出（P3）；`D12.12` = SHOW / SET / EXPLAIN ANALYZE / PREPARE / 游标执行器（P3）；`D13.2` = SQL Binding（P5）；`D14.0` = 执行统计与跟踪基础结构（P3）；`D14.2` = 可观测性（slow log / stmt summary / topsql / trace，P5）；`N11 D8` = 只读节点拒绝写/锁读并返回 MySQL 错误 1792 的协议约定；`L1` = 按 Go 原结构逐字段/逐行为移植的保真等级；`L2` = 在明确记录的边界内允许与 Go 存在有限差异的保真等级；`X` = 永久不移植 / Go 侧承担。

### 2.1 `data/stubs.tsv` 的 22 条登记项（33 处棘轮命中）

| # | `stubs.tsv` 文件 :: 符号 | 棘轮位置（`file:line`） | 计数 | 只读 SQL 可达？精确触发 SQL 或不可达证明 | Go v8.5.8 行为与归属 | 切片与处置 |
|---|---|---|---:|---|---|---|
| 1 | `crates/planner/src/core/optimizer.rs` :: `do_optimize` | `optimizer.rs:479, 480` | 2 | **可达**：`EXPLAIN FORMAT = 'cost_trace' SELECT 1`（及 `EXPLAIN ANALYZE FORMAT = 'cost_trace' ...`）。`planbuilder.rs:853-856` 会开启 `enable_optimize_trace`。原注释只提 `TRACE PLAN`，已失准。 | `doOptimize`（`D09.13`）结束时 `OptimizeTracer.RecordFinalPlan` | **切片 3**：实现 `cost_trace` 链路并移除桩 |
| 2 | `crates/planner/src/core/optimizer.rs` :: `logical_optimize` | `optimizer.rs:1335, 1344, 1345` | 3 | **部分可达**：L1344-1345（`enable_optimize_trace`）**可达**，同上 `EXPLAIN FORMAT = 'cost_trace' SELECT ...`（`govec_explain.rs` 8 条向量命中）；L1335（及跨行调用 L1337，`enable_optimizer_debug_trace`）**不可达**，Go 中仅由 `PLAN REPLAYER`（`session.go:2054,2063`）与 `TRACE PLAN TARGET='debug'`（`executor/trace.go:138`）开启。 | `logicalOptimize`（`D09.13`）记录规则前后计划；debug trace 属 trace/replayer | **切片 3** 移除 L1344-1345；**切片 6** 将 L1335/L1337 改挂 `D14.2` |
| 3 | `crates/planner/src/core/optimizer.rs` :: `physical_optimize` | `optimizer.rs:1398, 1416, 1417` | 3 | **部分可达**：L1416-1417（`enable_optimize_trace`）**可达**，同上 `EXPLAIN FORMAT = 'cost_trace' SELECT ...`；L1398（及跨行调用 L1400，`enable_optimizer_debug_trace`）**不可达**（同 #2）。 | `physicalOptimize`（`D09.13`）记录物理候选与最终计划；debug trace 同 #2 | **切片 3** 移除 L1416-1417；**切片 6** 将 L1398/L1400 改挂 `D14.2` |
| 4 | `crates/planner/src/core/plan_cache_utils.rs` :: `generate_plan_cache_stmt_with_ast_bytes` | `plan_cache_utils.rs:746, 747, 754` | 3 | **两条分支均可达**（文本协议 `PREPARE`，`router/mod.rs:1176` 仅过滤 `@var` 不拦截字面量 SQL）：<br>① L754：`PREPARE s FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP ?'`（`Walker::stmt` 漏遍历 `BeginStmt.as_of.ts_expr`；另 `CREATE INDEX i ON t((a+?))` 也漏遍历 `IndexPartSpecification.expr`；而 `KILL ABS(?)`、`CREATE INDEX i ON t(a) WHERE b=?` 在 Go 中本就为 0 参数，受 L753 误拦）；<br>② L746-747：`PREPARE s FROM 'ADMIN SHOW DDL'`（及 `ADMIN SHOW DDL JOBS/QUERIES/BDR ROLE`、`KILL 1`、`SET SESSION_STATES '{}'`、`CREATE INDEX i ON t(a) TYPE HYPO` / `DROP HYPO INDEX i ON t`，以及未入 AST 的 `DO 1` / `SHOW PROFILE` 等）。 | `plan_cache_utils.go:94-105`：仅 DDL 含被 `Accept` 访问到的 `?` 报 `ErrPrepareDDL`（8116），仅 `ImportInto`/`LoadData`/`Prepare`/`Execute`/`Deallocate`/`NonTransactionalDML`/`SELECT INTO` 报 `ErrUnsupportedPs`，其余放行至 `Preprocess` + `Build` | **切片 4**：按 Go `Accept` 补齐 2 处表达式遍历、放行已入 AST 的 5 类语句并补齐 L846-875 下游 `Build` 分发；L754 豁免 `Kill`/`CreateIndex` 并改为内部不变量错，L747 `Stmt::Unported` 改挂 `D09.15`（注明混合归属，去掉 L746 重复 `blocked-by:` 注释） |
| 5 | `crates/planner/src/core/point_get_plan.rs` :: `index_is_available_by_hints` | `point_get_plan.rs:2401` | 1 | **不可达（死代码 + 注释过时）**：注释式 hint（`/*+ USE_INDEX(...) */`）已进入 AST 并在同函数 L2412-2420 处理；`tidb_typed.y:3215` 恒设 `IndexHint.unported: None`。 | `indexIsAvailableByHints`（`D10.8`） | **切片 5**：直接删除死检查与过时注释，`// go:` 升为 `L1` |
| 6 | `crates/planner/src/core/logical_plan_builder.rs` :: `build_join` | `logical_plan_builder.rs:1116, 1117` | 2 | **不可达**：全语法 14 处 `Join { ... }` 构造均设 `left: Some(...)`，且 `precheck.rs:410` 拒绝 `None`。 | Go `Join.Left` 永不为空 | **切片 5**：改为内部不变量错误（`Error::plain`），移除 `D02.2` 桩 |
| 7 | `crates/planner/src/core/logical_plan_builder.rs` :: `build_result_set_node` | `logical_plan_builder.rs:927` | 1 | **不可达**：全语法无任何 `ResultSetNode` 类型的 `ph()` 规则，且 `precheck.rs:435, 442` 拒绝 `ResultSetNode::Unported`。 | `PlanBuilder.buildResultSetNode` | **切片 5**：改为内部不变量错误（`Error::plain`），移除 `D02.2` 桩 |
| 8 | `crates/planner/src/core/expression_rewriter.rs` :: `cast_target_type` | `expression_rewriter.rs:1031` | 1 | **不可达**：`CastType` 在 `tidb_typed.y` 中无任何 `ph()` 规则；`FieldType.unported` 仅由 DDL 列定义（`BlobType`/`TextType`/`Type`）通过 `FromNode` 设置。 | `ast.FuncCastExpr.Tp` | **切片 5**：改为内部不变量错误（`Error::plain`），移除 `D02.2` 桩 |
| 9 | `crates/planner/src/core/optimizer.rs` :: `do_optimize_plan` | `optimizer.rs:529`（跨行调用 L531） | 1 | **不可达**：`enable_optimizer_debug_trace` 仅由 `PLAN REPLAYER` 与 `TRACE PLAN TARGET='debug'` 开启，当前代码库无任何设置点。 | `DoOptimize`（debug trace） | **切片 6**：改挂 `D14.2`（与 `tracker#355` 将 `TRACE` 归入 `D14.2` 一致，避免阻塞 P3 `D09.13`） |
| 10 | `crates/planner/src/core/optimizer.rs` :: `refine_ce_trace` | `optimizer.rs:541`（跨行调用 L544） | 1 | **不可达**：`enable_optimizer_ce_trace` 在 Go 中仅由 `TRACE PLAN TARGET='estimation'`（`executor/trace.go:109`）开启，当前代码库无任何设置点。 | `refineCETrace`（CE trace） | **切片 6**：改挂 `D14.2` |
| 11 | `crates/planner/src/optimize.rs` :: `optimize` | `optimize.rs:872`（跨行调用 L874） | 1 | **不可达**：同 #9（`enable_optimizer_debug_trace`）。 | `optimize`（debug trace） | **切片 6**：改挂 `D14.2` |
| 12 | `crates/planner/src/optimize.rs` :: `optimize_stmt_with_binding` | `optimize.rs:278`（跨行调用 L280） | 1 | **不可达**：同 #9（`enable_optimizer_debug_trace`）。 | `Optimize`（debug trace） | **切片 6**：改挂 `D14.2` |
| 13 | `crates/planner/src/core/preprocess.rs` :: `erase_last_semicolon` | `preprocess.rs:1232, 1234` | 2 | **不可达**：仓库内 0 调用方；Go 中仅 `preprocess.go:342-352`（`CREATE/DROP BINDING`）调用（`erase_last_semicolon_in_sql` 已在 L1239 移植）。该函数登记在 `part_funcs.tsv`（`D09.0/VS1-10`）和 `preprocess_exempt.go`，须保留函数体。 | `EraseLastSemicolon`（仅 SQL binding 使用） | **切片 6**：保留函数，改挂 `D13.2`（SQL binding） |
| 14 | `crates/planner/src/core/preprocess.rs` :: `alias_checker_enter` | `preprocess.rs:1288, 1290` | 2 | **不可达**：仓库内 0 调用方；Go 中仅 `preprocess.go:603-605`（`DELETE` 语句）调用。同 #13 登记在 `part_funcs.tsv` / `preprocess_exempt.go`，须保留函数体。 | `aliasChecker.Enter`（仅 `DeleteStmt`） | **切片 6**：保留函数，改挂 `D09.15`（DML 写路径） |
| 15 | `crates/planner/src/core/preprocess.rs` :: `has_auto_convert_warning` | `preprocess.rs:1321, 1323` | 2 | **不可达**：仓库内 0 调用方；Go 中仅 `preprocess.go:946`（DDL `ast.ColumnDef`）调用。同 #13 须保留函数体。 | `preprocessor.hasAutoConvertWarning`（仅 DDL `ColumnDef`） | **切片 6**：保留函数，改挂 `D09.17`（DDL 计划） |
| 16 | `crates/planner/src/core/plan_cacheable_checker.rs` :: `is_ast_cacheable` | `plan_cacheable_checker.rs:59` | 1 | **不可达（只读路径）**：DML `PREPARE` 在 `plan_cache_utils.rs:673` 走 `unported_dml_label` 快路径，不调用 `is_ast_cacheable`；`COM_QUERY` 不调用。仅 `govec_plancache.rs:63` 的 16 条 DML 向量触发。 | `IsASTCacheable` 的 `INSERT/UPDATE/DELETE` 分支 | **切片 6**：改挂 `D09.15`，同步更新 `govec_plancache.rs:63` 的 `EXPECTED_BLOCKED` |
| 17 | `crates/planner/src/core/plan_cacheable_checker.rs` :: `unported` | `plan_cacheable_checker.rs:291` | 1 | **不可达**：仅对 `Set`/`Show`/`WindowSpec`/`SelectLockInfo`/`SetOprNode`/`ResultSetNode`/`Expr` 的 `Unported` 变体触发；已准入只读语句均不产出这些变体。 | `ast.Visitor` 占位保护 | **切片 6**：改挂 `D09.15` |
| 18 | `crates/planner/src/core/expression_rewriter.rs` :: `leave` | `expression_rewriter.rs:1768` | 1 | **不可达**：`Expr::Unported` 仅由 DDL / DML / `CALL` 产生式（`DefaultOrExpression*`、`MaxValueOrExpression*`、`NowSymOptionFraction*`、`NextValueForSequenceParentheses`、`ProcedureCall`、`SignedLiteral`）构造。 | `expressionRewriter.Leave` 占位保护 | **切片 6**：改挂 `D09.15` |
| 19 | `crates/executor/src/select.rs` :: `drop`（实为 `reset_context_of_stmt`） | `select.rs:982`（跨行调用 L985） | 1 | **不可达（经由 `Router`）**：`candidate_with_detail`（`router/mod.rs:1155-1193`）仅放行已类型化语句和 `is_prepare_only_dml`（后者在 `select.rs:971` 已绕过）；`admin_flush_plan_cache` / `SetSessionStates` 均为类型化节点。仅 `session/src/tests.rs:972` 单测直接触发。 | `ResetContextOfStmt` 的 DML/DDL/LOAD/IMPORT/SPLIT 及少量非 DML 未入 AST 语句 | **切片 6**：改挂 `D09.15`（临时桩，注明混合归属），同步更新 `session/src/tests.rs:972` |
| 20 | `crates/session/src/glue.rs` :: `is_read_only` | `glue.rs:27`（注释 L21；实际调用在 `optimize.rs:114-117`） | 1 | **不可达**：`tidb_planner::optimize::is_read_only` 对全部 **17** 个已类型化 `Stmt`（`ast.rs:905-934`，含 `Admin`）均已处理，仅对 `Stmt::Unported` 返回 blocked；`Session` 中仅 `is_prepare_only_dml` 持 `Stmt::Unported`，不会经由 `StmtInfo::is_read_only`。 | `plannercore.IsReadOnly` / `ast.IsReadOnly` | **切片 6**：将 `glue.rs:21, 27` 与实际调用点 `optimize.rs:114-117` 一并改挂 `D09.15`（临时桩，注明混合归属） |
| 21 | `crates/session/src/session.rs` :: `validate_statement_in_txn` | `session.rs:5968` | 1 | **不可达**：函数体从未调用 `blocked(...)`（对 `Insert`/`Replace`/`Update`/`Delete`/`LoadData` 和锁读已按 `N11 D8` 报 1792），仅注释提及 Go `ast.ImportIntoStmt`。 | `session.validateStatementInTxn`（`IMPORT INTO` 永远由 Go 侧承担） | **切片 6**：改挂 `D09.17`（DDL / `IMPORT INTO`） |
| 22 | `crates/sessionctx/src/stmtctx.rs` :: `get_stmt_label` | `stmtctx.rs:2532`（注 L2528、跨行调用 L2534） | 1 | **不可达（经由 `Router`）**：`tidb_parser::ast::get_stmt_label`（`ast.rs:506-531`）已覆盖全部 **17** 个已类型化 `Stmt` 变体，仅对 `Stmt::Unported` 返回 `None`；路由器准入路径均不传入 `Stmt::Unported`。仅 `session/src/tests.rs:1086-1090` 单测直接触发。 | `stmtctx.GetStmtLabel` / `ast.GetStmtLabel` | **切片 6**：改挂 `D09.15`（临时桩，注明混合归属），同步更新 `session/src/tests.rs:1089-1090` |

### 2.2 未计入棘轮的 6 处跨行 `blocked("D02.2", ...)` 调用（一并清零）

`scripts/check_one_translation.py:68` 的 `BLOCKED_RE` 按单行匹配，以下 6 处跨行 `blocked(\n "D02.2", ...)` 未出现在棘轮计数中，但运行时仍携带 `"D02.2"` 标签，随切片 5 / 6 一并清除：

| 位置（`file:line`） | 所在函数与触发条件 | 处置 |
|---|---|---|
| `crates/planner/src/optimize.rs:114-117` | `ast_is_read_only` 的 `Stmt::Unported(_)` 分支（即表 2.1 #20 的实际执行点） | **切片 6**：与 `glue.rs:21, 27` 同步改挂 `D09.15`（注明混合归属） |
| `crates/planner/src/optimize.rs:160-163` | `set_opr_node_is_read_only` 的 `SetOprNode::Unported(_)` 分支（全语法无 `SetOprNode` 的 `ph()` 产生式） | **切片 5**：改为内部不变量错误（`Error::plain`） |
| `crates/planner/src/core/logical_plan_builder.rs:2862-2863, 2984-2985, 3016-3017, 9954-9955` | `SetOprNode::Unported(_)` 4 处匹配分支（同上，全语法不可达） | **切片 5**：改为内部不变量错误（`Error::plain`） |

### 2.3 非桩的 `D02.2` 代码注释 / L2 说明（不在本次边界桩清零范围内）

本次收尾目标是**清零全部 `D02.2` 边界桩**（`data/stubs.tsv` 22 → 0、棘轮 33 → 0、跨行 `blocked("D02.2", ...)` 6 → 0），不宣称删除仓库内所有含 `D02.2` 字样的非桩注释。当前剩余的主要非桩 `D02.2` 引用分类如下：
- **真实 L2 差异（非边界桩）**：
  - `crates/session/src/txnmanager.rs:254, 262, 275`：`txnManager.OnStmtStart` 事务事件名缺少 `ast.Node.OriginalText`（仅影响追踪事件文本，不阻断 SQL；归属后续可观测性 `D14.2` / parser `OriginalText` 扩展）。
  - `crates/planner/src/core/preprocess.rs:621`：`resolveShowStmt` L2 说明（`ShowStmt.User` / `CurrentUser`；待涉及 `SHOW ... FOR USER` 变体时补齐）。
  - `crates/sessionctx/src/variable/hooks.rs:290-292`：`InitConnect` 校验仍走 PoC 解析入口（归属后续 PoC 退役 / `D05.x`）。
- **设计说明与历史 glue 注释**：`crates/expression/src/util.rs:2268` 与 `logical_plan_builder.rs` / `plan_cacheable_checker.rs` 中"Rust AST 无统一 `ast.Visitor`"的胶水注释、`crates/session/src/sessionexpr.rs:16`（hint parser 注释）、`crates/session/src/tidb.rs:42`、`crates/session/src/session.rs:4730`、`crates/poc/session/src/plan_cache.rs:286`。
- **已过时注释（可在切片 5/6 顺手清理）**：`crates/session/src/session.rs:4560-4561` 与 `crates/poc/session/src/router/mod.rs:475, 478` 仍写着"没有 ADMIN AST"，`ADMIN SHOW` 已于 `#1330` 入 AST，顺手更新注释即可。

**边界桩汇总**：22 条 `stubs.tsv` 项（33 处棘轮命中：切片 3 `-6`、切片 4 `-3`、切片 5 `-5`、切片 6 `-19`，合计 `-33`）及 6 处跨行 `blocked("D02.2", ...)` 调用按上述切片全部清零（`D02.2` 边界桩 **22 → 0**，棘轮 **33 → 0**，运行时 `blocked("D02.2", ...)` **0**），同时切片 3 顺带清除 `point_get_plan.rs:1411` 的 1 处 `D10.9` 桩。所有不可达桩均落位到既有具名块（`D14.2` / `D13.2` / `D09.15` / `D09.17`，均为仓库已有块，不新增块、不扩大 `X` 范围决定）；按 `CLAUDE.md` Rule 15，`D09.15` 与 `D09.17` 属于写路径 / DDL 阶段延后块，不计入只读阶段的 15 块 WIP 上限。

---

## 3. 已完成切片回顾

### 3.1 切片 1：参数化位置项（`ORDER BY ?` 等，已合入 `#1222`）

- **Go 行为（v8.5.8）**：`pkg/parser/ast/expressions.go` `PositionExpr{N int; P ExprNode}`、`expression.ConstructPositionExpr`、`itemTransformer.Enter` / `gbyResolver.Enter` / `aggOrderByResolver.Enter` 将顶层 `?` 转为 `PositionExpr{P: ?}`，`expressionRewriter.positionToScalarFunc` 在 `P != nil` 时读取常量并在越界/非法时报 `ErrUnknownColumn("?", 子句)`。
- **Rust 实现**：`ast::Expr::Position(Box<ast::PositionExpr>)`（`L1`）；因 AST 共享只读，`itemTransformer` / `gbyResolver` / `aggOrderByResolver` 返回新节点并走 `VisitExpr::Local`；移除了 `logical_plan_builder.rs enter` 桩（棘轮 planner 162 → 159），补齐 `govec selectbuild` 126 条 `sys/ps` 向量（0 diff）。
- **已知差异**：(1) Go 会把 `PositionExpr` 写回 `ORDER BY` 的 `item.Expr`（`logical_plan_builder.go:2411, 6973`），之后再 `Restore` 会输出 `0`，Rust 不修改 AST 仍恢复为 `?`；(2) `P` 非 `*driver.ParamMarkerExpr` 时 Go 类型断言 panic，Rust 为 `unreachable!`。

### 3.2 切片 2：`TABLESAMPLE REGIONS`（已合入 `#1250`、`tracker#332`）

详见同目录 `tablesample.md`：移植了 `ast::TableSample`、`preprocess.go` REGIONS 校验、`TableSampleInfo`、`PhysicalTableSample` 及 `TableSampleExecutor`（17/17 聚合，移除 `preprocess.rs enter` 与 `logical_plan_builder.rs build_data_source` 2 条 `D02.2` 桩及 `D12.1` 执行器桩）。

---

## 4. 切片 3：`EXPLAIN FORMAT = 'cost_trace'`（优先级最高，约 170–250 行）

### 4.1 为什么最高优且直接在本 spec 下完成

原 spec 曾建议先把这 3 个桩改挂到优化器 trace 块（`D09.13`），再另开切片实现。但本次核查发现 90% 基础设施已在库中，直接接线仅需约 170–250 行，就能一口气清掉当前挂在 `D02.2` 的 3 条桩（6 处棘轮）+ `D10.9` 的 1 条桩并解锁 `govec_explain.rs:1202` 全部 **10 条 `cost_trace` 向量**（8 条 `D02.2` + 2 条 `D10.9`），比"先改挂 `D09.13` → 再另开 `D09.13` spec/PR"更省流程且一步到位。

已有基础设施：
- `crates/execdetails/src/tracing/opt_trace.rs`（`D14.0`）：`PlanTrace`、`OptimizeTracer`、`LogicalOptimizeTracer`、`PhysicalOptimizeTracer`、`CandidatePlanTrace`、`PhysicalPlanCostDetail`、`to_flatten_plan_trace` 已完整移植。
- `crates/planner/src/util/optimizetrace.rs`（`D09.13`）：`LogicalOptimizeOp`、`PhysicalOptimizeOp`、`PlanCostOption::with_optimize_tracer` 已完整移植。
- `crates/planner/src/util/costusage.rs`：`CostTrace` 与 `CostFlagTrace` 已完整移植（`trace_cost` 在 L98-116 已实现，且 `common_plans.rs:1114` 已驱动 `plan_cost_ver2.rs` 的 `CostFlagTrace` 路径）。
- `build_plan_trace`：`baseimpl.rs:142`、`logicalop/base_logical_plan.rs:79`、`physicalop/base_physical_plan.rs:185`、`core/physical_plans.rs:373, 572, 915, 1088` 已移植；`PointGetPlan::explain_info`（`point_get_plan.rs:227`）与 `BatchPointGetPlan::explain_info`（`point_get_plan.rs:734`）已移植。
- `crates/planner/src/core/common_plans.rs:1598, 1766, 1969, 2002, 2006, 2077-2085`：`ExplainFormatCostTrace` 表头与 `costFormula` 渲染已移植。
- `crates/planner/src/core/planbuilder.rs:853-868`：`EXPLAIN FORMAT = 'cost_trace'` 自动设置并恢复 `stmt_ctx.enable_optimize_trace` 已移植。

### 4.2 Go v8.5.8 行为链路

1. `pkg/planner/core/planbuilder.go:5894-5900`：当 `Explain.Format` 忽略大小写等于 `"cost_trace"` 时置 `StmtCtx.EnableOptimizeTrace = true`（`defer` 恢复）。
2. `pkg/planner/core/optimizer.go:999-1008, 1018, 1040`（`logicalOptimize`）：构造 `OptimizeTracer` + `LogicalOptimizeTracer`，挂到 `opt`，每条规则前调 `opt.AppendBeforeRuleOptimize(i, rule.Name(), logic.BuildPlanTrace)`，结束后调 `opt.RecordFinalLogicalPlan(logic.BuildPlanTrace)`。
3. `pkg/planner/core/optimizer.go:1067-1083`（`physicalOptimize`）：构造 `PhysicalOptimizeTracer`，挂到 `opt`，无错退出时调 `tracer.RecordFinalPlanTrace(plan.BuildPlanTrace())` 并写入 `stmtCtx.OptimizeTracer.Physical`。
4. `pkg/planner/core/find_best_task.go:395,399,403,429,447,455,459-502`：`getPlanCost` 传入 `NewDefaultPlanCostOption().WithOptimizeTracer(pop)`，激活 `CostFlagTrace`（`opt_tracer.go:151`），使 `BasePhysicalPlan.GetPlanCostVer2` 缓存带 `CostTrace` 的代价；同时 `appendCandidate4PhysicalOptimizeOp` 与 `appendPlanCostDetail4PhysicalOptimizeOp` 记录候选计划和代价明细。
5. `pkg/planner/core/point_get_plan.go:962-967`（`TryFastPlan`）：若 `EnableOptimizeTrace` 且命中快路径，按需初始化 `OptimizeTracer` 并调 `SetFastPlan(p.BuildPlanTrace())`。
6. `pkg/planner/core/optimizer.go:301-303`（`doOptimize`）：写入 `OptimizeTracer.RecordFinalPlan(finalPlan.BuildPlanTrace())`。
7. `pkg/executor/select.go:978`（`ResetContextOfStmt`）：每条语句重置 `sc.OptimizeTracer = nil`。
8. `pkg/planner/core/common_plans.go:1212-1216`：渲染 `cost_trace` 时从各物理算子缓存的 `PlanCostVer2.GetTrace().GetFormula()` 读取代价公式。

### 4.3 Rust 设计与改动点

1. **`crates/sessionctx/src/stmtctx.rs`**（`tidb-sessionctx` 已依赖 `tidb-execdetails`）：在 `StatementContext` 新增 `pub optimize_tracer: Option<Arc<Mutex<OptimizeTracer>>>`，默认 `None`，在 `crates/executor/src/select.rs:775`（`reset_context_of_stmt`）清空。
2. **`crates/planner/src/core/optimizer.rs`**：
   - `logical_optimize`（L1342-1365）：移除 L1344-1345 `blocked("D02.2", ...)`，构造 `OptimizeTracer` 与 `LogicalOptimizeTracer`（初始化 `steps: Some(Vec::new())`）。因 `base_logical_plan::build_plan_trace` 返回 `Result<PlanTrace, Error>` 而 `append_before_rule_optimize` / `record_final_logical_plan`（`optimizetrace.rs:52, 86`）接受 `impl FnOnce() -> PlanTrace`，在调用前先判 `!opt.tracer_is_nil()`，用 `let trace = base_logical_plan::build_plan_trace(ctx, logic)?;` 向上传播错误再传入闭包（替代现有 `Default::default` 占位）。
   - `physical_optimize`（L1415-1418）：移除 L1416-1417 `blocked("D02.2", ...)`，构造 `PhysicalOptimizeTracer`（显式初始化 `candidates: Some(HashMap::new())`、`physical_plan_cost_details: Some(HashMap::new())`，避免 `opt_trace.rs:416-419` 在 `candidates == None` 时 panic），挂入 `PhysicalOptimizeOp`，成功返回前调 `record_final_plan_trace` 并写回 `stmt_ctx.optimize_tracer`。
   - `do_optimize`（L477-481）：移除 L479-480 `blocked("D02.2", ...)`，调用 `record_final_plan`。
3. **`crates/planner/src/core/find_best_task.rs`**：
   - `get_task_plan_cost`（L512-526）：传递 `.with_optimize_tracer(Some(pop.clone()))`，触发 `CostFlagTrace`。
   - 实现 `append_candidate4_physical_optimize_op`（L596，补齐 `lp: PlanId` 参数，同步更新 `append_candidate`（L4479/4484）及全部 10 处调用点——4 处直接调用 + 6 处经由 `append_candidate`，含 `PhysicalIndex{,Hash,Merge}Join` 内表）和 `append_plan_cost_detail4_physical_optimize_op`（L611）。保持与 Go 一致的父候选先入表顺序（`physical_plans.rs:4336` 和 `base_physical_plan.rs:392` 依赖父候选已在 `tracer.candidates` 中）。
4. **`crates/planner/src/core/point_get_plan.rs:1408-1416`**：移除 `blocked("D10.9", ...)`，按需初始化 `stmt_ctx.optimize_tracer` 并写入 `set_fast_plan(p.build_plan_trace(ctx))`。
5. **路由与测试**：
   - `crates/poc/session/src/router/precheck.rs:26` 已按 `Stmt::Explain` 无条件放行 `EXPLAIN [ANALYZE] FORMAT = 'cost_trace' <SELECT | SetOpr>`，无需改路由准入。
   - `crates/planner/tests/govec_explain.rs:1198-1211`：移除 `("D02.2", 8)` 与 `("D10.9", 2)`，10 条 `cost_trace` 向量全量 0 diff 通过；检查 `govec_fastplan.rs:560`（`trace: true` 记录）。
   - 新增 `tidb-session` / `poc-session` 端到端测试（`EXPLAIN FORMAT = 'cost_trace' SELECT ...`、`EXPLAIN ANALYZE FORMAT = 'cost_trace' ...`、点查快路径 `cost_trace`，含 `Strict` 模式及 live 对照 Go v8.5.8）。
   - 棘轮：planner 净 `-7`（`D02.2` -6、`D10.9` -1，其中 `point_get_plan.rs:1411` 因 L1412 跨行计 1 处）；同步更新 tracker `data/stubs.tsv`。

---

## 5. 切片 4：`PREPARE` 补齐（对齐 Go `Accept` 遍历、已入 AST 语句放行与构建分发，约 100–140 行）

### 5.1 触发 SQL 与 Go v8.5.8 行为（已 live 对照 Go v8.5.8 确认）

对照 Go `pkg/planner/core/plan_cache_utils.go:87-105` 及各 AST 节点的 `Accept` 方法：
1. **`paramStmt.Accept(&extractor)` 仅收集各节点 `Accept` 实际访问的参数标记**：
   - `BeginStmt.Accept`（`pkg/parser/ast/misc.go:642-657`）访问 `n.AsOf`（进而访问 `TsExpr`）。当前 `Walker::stmt`（`plan_cacheable_checker.rs:360`）走 `_ =>`，导致 `PREPARE s FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP ?'` 在 `plan_cache_utils.rs:754` 报 `blocked-by:D02.2`。
   - `CreateIndexStmt.Accept`（`pkg/parser/ast/ddl.go:1902-1917`）访问 `Table` 与 `IndexPartSpecifications[i].Accept`（`ddl.go:330-343`，访问 `n.Expr`），因此 `PREPARE s FROM 'CREATE INDEX i ON t((a + ?))'` 在 Go 上提取 1 个参数并报 `ErrPrepareDDL`（8116）。当前 `Walker::stmt`（L355）只访问了 `c.table`，漏掉了 `IndexPartSpecification.expr`。
   - **不得多遍历的 2 处**：
     - `KillStmt.Accept`（`pkg/parser/ast/misc.go:1051-1058`）**不访问任何子节点**（`KILL ?` 在 Go 与 rs 上均报 1064 语法错；`PREPARE s FROM 'KILL ABS(?)'` 在 Go live 上成功且为 **0 个参数**；若遍历 `Kill.expr` 会导致 rs 变成 1 个参数，`EXECUTE ... USING` 参数个数与 Go 冲突）。
     - `IndexOption.Accept`（`pkg/parser/ast/ddl.go:841-848`）**不访问 `Condition`**（`PREPARE s FROM 'CREATE INDEX i ON t(a) WHERE b = ?'` 在 Go live 上成功并带 `"skip prepared plan-cache: not a SELECT/UPDATE/INSERT/DELETE/SET statement"` warning，且为 **0 个参数**，**不报 8116**）。
   - **对 `plan_cache_utils.rs:753`（`#356` 参数计数校验）的影响**：由于 `KILL ABS(?)` 与 `CREATE INDEX ... WHERE b = ?` 的 `?` 会被词法/语法计入 `parsed_param_markers = 1`，而按 Go `Accept` 规则 `extractor.markers.len() == 0`，L753 的计数校验**必须豁免 `Stmt::Kill` 与带 `IndexOption.condition` 的 `Stmt::CreateIndex`**，否则会误拦这两条在 Go 上合法的 `PREPARE`。
2. **`if _, ok := paramStmt.(ast.DDLNode); ok && len(extractor.markers) > 0 { return ErrPrepareDDL }`**：
   - `Stmt::CreateIndex`（虚拟索引语法为 `CREATE INDEX i ON t(a) TYPE HYPO`，`parser.y:6768`）与 `Stmt::DropIndex`（含 `DROP HYPO INDEX`）已进入 `ast::Stmt`，应按 Go 规则对含被访问 `?` 的情况报 `ErrPrepareDDL`（8116），无 `?` 时进入下游构建。
3. **`switch` 语句白名单与下游构建分发**：
   - Go 仅对 `ImportIntoStmt`、`LoadDataStmt`、`PrepareStmt`、`ExecuteStmt`、`DeallocateStmt`、`NonTransactionalDMLStmt` 及带 `SelectIntoOpt` 的 `SelectStmt` 返回 `ErrUnsupportedPs`（1295）；其余语句（包括 `ADMIN SHOW DDL*`、`ADMIN SHOW BDR ROLE`、`KILL`、`SET SESSION_STATES`）均进入 `Preprocess` + `Build`。
   - 当前两处缺口：① `plan_cache_utils.rs:736-748` 遗漏 `Stmt::Admin`、`Stmt::Kill`、`Stmt::SetSessionStates`、`Stmt::CreateIndex`、`Stmt::DropIndex`，触发 `blocked-by:D02.2`；② `plan_cache_utils.rs:846-875` 下游构建只特判了 `Explain`/`Begin`/`Commit`/`Rollback`/`Kill`/`Use`/`Set`/`Show(TableNextRowId)`，其余跌落到 `PlanBuilder::build`（`planbuilder.rs:610` 报 `blocked("D12.12", ...)`），缺少 `optimize.rs:792-828` 的 `build_set_session_states` / `build_ddl` / `build_admin`（`tp != AdminShowDDLJobs`）分发。
4. **`PREPARE s FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP ?'` 的 Go 行为与边界**：
   - 在 Go v8.5.8 live 上，该语句在 **`PREPARE` 阶段即报错 `8135 invalid as of timestamp: as of timestamp cannot be NULL`**（`Preprocess` 在 `InPrepare` 期间执行 `staleRead` 对 `BeginStmt.AsOf` 求值）。
   - 当前 `tidb-rs` 尚未把 `START TRANSACTION ... AS OF` 的预处理/计划接入 `D05.4`（`plan_cache_utils.rs:847-848` → `planbuilder.rs:744-755` 返回 `blocked("D05.4", "START TRANSACTION ... AS OF")`）。**本切片范围限定为修复 `D02.2` 的 AST 遍历缺口**（使 `PREPARE` 不再停在 `D02.2`、正确提取 `markers.len() == 1` 并交给 `D05.4` 路径）；将 `START TRANSACTION ... AS OF TIMESTAMP ?` 在 `PREPARE` 阶段推进至返回 Go 的 `8135` 保留在 **`D05.4`**（并在 §8.3 登记已知差异），避免跨块耦合 `D05.4` 事务状态机。

### 5.2 Rust 设计与改动点

1. **`crates/planner/src/core/plan_cacheable_checker.rs`**：严格对齐 Go `Accept`，在 `Walker::stmt` 中仅补齐 2 处表达式遍历：
   - `Stmt::Begin(b)`：若 `b.as_of` 为 `Some(as_of)`，遍历 `as_of.ts_expr`（与 `TableName.as_of` 一致）；
   - `Stmt::CreateIndex(ci)`：在现有 `ci.table` 遍历之后，补遍历 `ci.index_part_specifications[i].expr`。
   - **显式不遍历** `Stmt::Kill.expr`（Go `KillStmt.Accept` 不访问子节点）与 `CreateIndexStmt.index_option.condition`（Go `IndexOption.Accept` 不访问 `Condition`），并在代码注释标明 Go `file:line`。*(已核实 `Stmt::Admin.where_` 在 L357-359 已遍历。)*
2. **`crates/planner/src/core/plan_cache_utils.rs:724-759` 与 `846-875`**：
   - 在 L727-748：对 `Stmt::CreateIndex(_)` / `Stmt::DropIndex(_)`，若 `!extractor.markers.is_empty()` 返回 `ErrPrepareDDL.clone()`，否则放行；显式放行 `Stmt::Admin(_)`、`Stmt::Kill(_)`、`Stmt::SetSessionStates(_)`；将 `_ =>` 收窄为 `Stmt::Unported(_) =>`，改挂 `blocked("D09.15", ...)`（注：此处为混合归属临时桩，以 DML/DDL 写路径为主，另含少量未入 AST 的非 DML 如 `DO 1`/`SHOW PROFILE`，后续对应语句入 AST 时直接增加分支即可），并移除 L746 注释中重复的 `blocked-by:` 字样。
   - 在 L753-759（`#356` 参数个数一致性防线）：对 `Stmt::Kill(_)` 以及 `Stmt::CreateIndex(ci)`（当 `ci.index_option.as_ref().and_then(|o| o.condition.as_ref()).is_some()` 时）跳过计数校验以匹配 Go `Accept` 的 0 参数行为；其余全部已类型化 `Stmt` 的 5 处 `paramMarker` 产生式均已覆盖（`Stmt::Unported` 已在 L747 返回），改为 `Error::plain("internal: parameter marker walk count mismatch")`，移除 `blocked-by:D02.2`。
   - 在 L846-875：镜像 `optimize.rs:792-828` 的语句构建分发——`Stmt::SetSessionStates` 走 `build_set_session_states`；`Stmt::CreateIndex(ci)` / `Stmt::DropIndex(di)` 按 `is_hypo` 走 `build_ddl`（非虚拟索引无 `?` 时在 `planbuilder.rs:980` 按既有约定返回 `ErrNotSupportedYet("non-hypothetical DDL statement")`，Fallback 回退 PoC / Strict 报 1235）；`Stmt::Admin(a)` 当 `a.tp != AdminShowDDLJobs` 走 `build_admin`。
3. **验证**：
   - `tidb-planner` 单测：
     - `PREPARE s FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP ?'`：提取 `markers.len() == 1`，推进到 `D05.4`（不再报 `D02.2`）；
     - `PREPARE s FROM 'KILL ABS(?)'`：成功且 `param_count == 0`（匹配 Go）；
     - `PREPARE s FROM 'CREATE INDEX i ON t(a) TYPE HYPO'`（成功、`param_count == 0`）、`'CREATE INDEX i ON t((a + ?)) TYPE HYPO'`（报 `ErrPrepareDDL` 8116）、`'CREATE INDEX i ON t(a) TYPE HYPO WHERE b = ?'`（成功、`param_count == 0` + 计划缓存 warning，匹配 Go）；非虚拟索引 `'CREATE INDEX i ON t(a) WHERE b = ?'` 不报 8116 也不报 `D02.2`（下游 `planbuilder.rs:980` 按既有约定报 `ErrNotSupportedYet`）；
     - `PREPARE s FROM 'DROP HYPO INDEX i ON t'`、`'ADMIN SHOW DDL'`、`'ADMIN SHOW DDL JOBS WHERE job_id = ?'`、`'ADMIN SHOW BDR ROLE'`、`'SET SESSION_STATES ''{}'''`。
   - `tidb-session` 端到端测试：`PREPARE` + `EXECUTE` `ADMIN SHOW DDL` / `ADMIN SHOW BDR ROLE`、`PREPARE` `KILL ABS(?)`、`PREPARE` `CREATE INDEX i ON t(a) TYPE HYPO` 与 `DROP HYPO INDEX`（注：`poc-session` 中 `precheck.rs:307-313` 的 `admin_precheck` 对 `allow_params == true` 返回 `Reason::Kind`，故 `EXECUTE` 经由路由器时 `ADMIN` 仍回退 PoC，本切片不扩大路由器准入范围）。
   - 棘轮：planner 净 `-2`（`D02.2` -3、`D09.15` +1，前提是删除 L746 注释里的重复 `blocked-by:`）。

---

## 6. 切片 5：死检查与过时防御桩清理（约 50 行）

清理 4 条 `stubs.tsv` 登记桩（`-5` 处棘轮命中）及 5 处未计入棘轮的 `SetOprNode::Unported` 跨行调用——均经全语法闭包证实**绝对不可达**：

1. **`crates/planner/src/core/point_get_plan.rs:2390-2402`**（`index_is_available_by_hints`）：删除 `if idx_hints.iter().any(|h| h.unported.is_some())` 死检查和过时文档注释（注释式 hint 已在 L2412-2420 实现，语法从不设置 `IndexHint.unported`），`// go: indexIsAvailableByHints` 升为 `L1`（`-1` 棘轮）。
2. **`crates/planner/src/core/logical_plan_builder.rs:1116-1117`**（`build_join`）：全语法 14 处 `Join` 均设 `left: Some(...)`，将 `blocked("D02.2", ...)` 改为 `Error::plain("internal: Join node missing left side")`（`-2` 棘轮）。
3. **`crates/planner/src/core/logical_plan_builder.rs:927-928`**（`build_result_set_node`）：全语法无 `ResultSetNode::Unported` 产生式，将 `blocked("D02.2", ...)` 改为 `Error::plain("internal: unported ResultSetNode in SELECT")`（`-1` 棘轮）。
4. **`crates/planner/src/core/expression_rewriter.rs:1031`**（`cast_target_type`）：`CastType` 全语法已手工移植，`FieldType.unported` 永不出现在 `FuncCastExpr`，改为 `Error::plain(format!("internal: unported CAST target type {kind}"))`（`-1` 棘轮）。
5. **5 处跨行 `SetOprNode::Unported` 调用**：`crates/planner/src/optimize.rs:160-163`（`set_opr_node_is_read_only`）与 `crates/planner/src/core/logical_plan_builder.rs:2862-2863, 2984-2985, 3016-3017, 9954-9955`——全语法无 `SetOprNode` 占位规则，统一改为 `Error::plain("internal: unported SetOprNode")`（棘轮 0 变化，清除所有跨行 `SetOprNode` 的 `"D02.2"` 残留）。

*(注：切片 5 与切片 6 体量均很小，实施时可合并为一个清理/改标 PR，总变更 < 200 行，同时可顺手更新 `session.rs:4560-4561` 与 `router/mod.rs:475, 478` 过时的"无 ADMIN AST"注释。)*

---

## 7. 切片 6：剩余 14 条不可达 `D02.2` 桩改挂真实归属块（配对 tracker PR）

全部 14 条（19 处棘轮命中 + 配对跨行调用）均为只读阶段不可达，且其真正阻断原因并非 parser AST 缺口（而是 trace/replayer、SQL binding、DML 写路径或 DDL/IMPORT）：

| 目标块 | 桩条目（`file::symbol`，含需同步改标的注释行与调用行） | 棘轮变化 | 配套测试更新与说明 |
|---|---|---:|---|
| **`D14.2`**（可观测性 / CE trace，P5） | `optimizer.rs::refine_ce_trace`（L541/544） | `D02.2` -1, `D14.2` +1 | 归属 Nora `D14.2 O-4b-2`（`TRACE PLAN TARGET='estimation'`，见 `specs/D14.2-stmtsummary/trace-spec.md` §2.3） |
| **`D14.3`**（可观测性后续 / debug trace，P5） | `optimizer.rs::do_optimize_plan`（L529/531）、`optimizer.rs::logical_optimize`（L1335/1337）、`optimizer.rs::physical_optimize`（L1398/1400）、`optimize.rs::optimize`（L872/874）、`optimize.rs::optimize_stmt_with_binding`（L278/280） | `D02.2` -5, `D14.3` +5 | 负责人批准 `trace-spec.md` §2.3 Option P2（`PLAN REPLAYER` / `TRACE PLAN TARGET='debug'` 统一挂 `D14.3`） |
| **`D13.2`**（SQL binding，P5） | `preprocess.rs::erase_last_semicolon`（L1232, L1234） | `D02.2` -2, `D13.2` +2 | 保留函数体（`part_funcs.tsv` / `preprocess_exempt.go` 仍指向它） |
| **`D09.15`**（DML 写路径为主的临时桩，X 阶段延后） | `plan_cacheable_checker.rs::is_ast_cacheable`（L59）、`plan_cacheable_checker.rs::unported`（L291）、`preprocess.rs::alias_checker_enter`（L1288, L1290）、`expression_rewriter.rs::leave`（L1768）、`executor/src/select.rs::drop`（L982/985）、`session/src/glue.rs::is_read_only`（L21, L27 及实际调用 `planner/src/optimize.rs:114-117`）、`sessionctx/src/stmtctx.rs::get_stmt_label`（L2528, L2532, L2534） | `D02.2` -8, `D09.15` +8 | 更新 `govec_plancache.rs:63`（`D02.2` → `D09.15`）与 `session/src/tests.rs:972, 1089-1090`。注：`Stmt::Unported` 分支（`select.rs:982`、`optimize.rs:114`、`glue.rs:27`、`stmtctx.rs:2532` 及切片 4 的 `plan_cache_utils.rs:747`）以 DML 写路径为主，同时也涵盖尚未入 AST 的少量非 DML 语句（如 `DO 1`/`SHOW PROFILE`），登记为 `temporary` 桩（非永久 `X`），后续任一语句入 AST 时直接增补匹配分支即可 |
| **`D09.17`**（DDL / `IMPORT INTO`，X） | `preprocess.rs::has_auto_convert_warning`（L1321, L1323）、`session/src/session.rs::validate_statement_in_txn`（L5968） | `D02.2` -3, `D09.17` +3 | 保留 `has_auto_convert_warning` 函数体 |

完成后需在同名分支提交配对 `tidb-rs-tracker` PR，运行 `scripts/blocks/parts.py scan --write` 更新 `data/stubs.tsv` 与 `reports/parts.md`（验证 `D02.2` 边界桩数为 **0**）。

---

## 8. 实施顺序、WIP 约束与验证门禁

1. **开块前置条件（Rule 15）**：本 spec 经评审合入、且 `D12.12` 正式关块释放 WIP 名额后，再按顺序开切片 3 → 切片 4 → 切片 5+6（合并或分两片）。
2. **每片统一验证**：
   - `cargo fmt --check $(tools/first-party.sh)`
   - 全部 8 个 `scripts/check_*.py`（含 `check_stub_ratchet.py`）+ `scripts/prototype_not_supported.py --check`
   - `cargo clippy --no-deps --all-targets --locked`（受影响 crates，`-- -D warnings`）
   - 切片 3：`govec_explain`（含 10 条 `cost_trace` 向量 0 diff）、`govec_fastplan`、以及本地 `tidb-server` v8.5.8 live 对照
   - 切片 4：`tidb-planner` `plan_cache_tests`、`tidb-session` 回归及 live 对照
   - 切片 5/6：`govec_plancache`、`tidb-session`、`tidb-planner`、配对 tracker `parts.py check/scan` + `govec` `TestBlockCoverage|TestRehomedListedInTasks`
3. **与 Go 的已知差异（新增项）**：
   - `plan_cache_utils.rs:753` 的参数标记数量一致性检查为 Rust 独有的防御不变量（`#356`），Go 无对应校验；在 `Walker` 严格按 Go `Accept` 覆盖全部 17 个已类型化 `Stmt` 后，对 Go 刻意不访问子表达式的 `Stmt::Kill` 与带 `IndexOption.condition` 的 `Stmt::CreateIndex` 跳过该检查，其余仅作内部不变量兜底，不再输出 `blocked-by:D02.2`。
   - `PREPARE s FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP ?'` 在 Go v8.5.8 live 上于 PREPARE 阶段报 `8135 invalid as of timestamp: as of timestamp cannot be NULL`；切片 4 修复 `D02.2` 遍历缺口后该语句推进到既有 `D05.4` 桩（`planbuilder.rs:744-755`），补齐 `8135` 行为仍归属 `D05.4`。
   - `preprocess.rs` 中的 `erase_last_semicolon` / `alias_checker_enter` / `has_auto_convert_warning` 因已纳入 `D09.0/VS1-10` 清单与豁免表，保留桩函数并改挂真实归属块，不删除符号。
