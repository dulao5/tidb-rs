# D12.12 文本协议 `PREPARE` / `EXECUTE ... USING` / `DEALLOCATE` 与用户变量（新栈）：spec

状态：待评审（2026-12-08，仅 spec PR；待 Lucky 评审通过后再起实现 PR）。基线：Go TiDB v8.5.8（`8b857efa2`）。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)（第一条 Go v8.5.8 是规格、第四条 3 边界桩、第五条 不支持就报错、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 3 边界桩、5 ID 定义、6 上游缺陷记录、8 defer 顺序、9 共享计划不可变、11 生产调用方、12 日志逐字对等、13 原型冻结、15 WIP 上限）、[N1 spec](../exceptions/N1-plan-expr-repr/spec.md)（计划树表示）、[N2 spec](../exceptions/N2-session-split/spec.md)（执行器不持有会话）、[N13 spec](../exceptions/N13-shared-metadata/spec.md)（共享元数据只读）、[A3 spec](../exceptions/A3-plan-cache/spec.md)（实例级计划缓存）、[VS1 计划](../VS1-vertical-slice/plan.md) §4.3–§4.7（路由器与检查点）。任务表：[tasks.md](tasks.md)。

---

## 0. 结论先行

1. **实测规模（`tidb-rs-tracker/data/rs_integration_reason.tsv` 与 Go v8.5.8 `tests/integrationtest/t/` 普查）**：
   - 在每周 `integrationtest`（`--new-stack=fallback`）中，文本协议预处理语句 `ExecuteStmt#N statements (read-only prototype)` 是当前头号剩余 `unsupported` 来源之一：**679** 条语句 / **27** 个测试文件；用户变量 `user variables` 另有 **33** 条语句 / **8** 个文件；仅 `planner/core/tests/prepare/prepare` 单文件即有 **131** 条 `unsupported` 与 **135** 条 `b_set_rejected`（因 `SET @var = ...` 在原型侧返回 `1235`）。
   - 全套件 `tests/integrationtest/t/` 实际 SQL 形态分布：`PREPARE` **299** 条（字面量 `FROM '...'` **298** 条、`FROM @var` **1** 条）、`EXECUTE` **708** 条（带 `USING` **500** 条、不带 `USING` **208** 条）、`DEALLOCATE PREPARE` **15** 条、`SET @var` **336** 条（多变量赋值 **105** 条、`:=` **15** 条、右侧标量子查询 **3** 条、右侧 `@@sysvar` **9** 条、混合左侧 `@var`+`@@sysvar` **0** 条）、`SELECT ... @var` **88** 条。
2. **当前新栈缺口**：
   - 二进制协议预处理主链路（`COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`、`PrepareExec`、`GeneratePlanCacheStmtWithAST`、`GetPreparedStmt`、实例级计划缓存 A3、`preprocessor.resolveExecuteStmt`、`UserVars`、`SessionVars::set_string_user_var`）已在新栈就绪；
   - 文本协议还缺两条打通线：(a) 用户变量求值与赋值（`D00.1`/`D05.3` `OptPropSessionVars`、`D08.9` 49 个 `GetVar`/`SetVar` 标量与向量化函数、`D09.2` `rewriteUserVariable`、`D09.16`/`D12.12` 纯用户变量 `SET @var`）；(b) 文本协议 `PREPARE`/`EXECUTE ... USING`/`DEALLOCATE` 语法、计划、参数求值与执行器（`D02.1`/`D02.2` `PrepareStmt`/`DeallocateStmt`、`D09.16` `buildPrepare`/`buildExecute`、`D10.1` `isGetVarBinaryLiteral`、`D13.1` `SetParameterValuesIntoSCtx`/`parseParamTypes`、`D12.12` `PrepareExec` `Executor` 接入/`DeallocateExec`、`session` 预热与 `Router` 放行）。
3. **两步垂直切片方案（`PREPARE1` + `PREPARE2`）**：
   - **`PREPARE1`（用户变量表达式 + `SET @var`）**：先补齐 `OptPropSessionVars`（移除 `D05.3` 桩）、49 个 `D08.9` `GetVar`/`SetVar` 函数、`rewriteUserVariable`（移除 `D09.2` 桩）、纯用户变量 `SET @var`（`PlanBuilder.buildSet` + `common_plans::Set` + `SetExecutor`）、`Stmt::Set` AST walker 与 `#929` `stmt_has_subquery` 接入（使 `SET @v = (SELECT ...)` 随 `#929` 直接走通）及路由器放行（纯用户变量 `SET @var` 与 `SELECT`/`EXPLAIN`/`SHOW` 中的 `@var`，但**保持子查询体内 `@a := ...` 拦截**以防与 `#929`/SIEVE/TiFlash 重试冲突，见 §1.6）。合计 **52** 个分块跟踪新增函数（**804** 行 Go）+ **4** 个已完成块补齐函数（`D00.1` `expropt/sessionvars.go`，**22** 行 Go），总计 **826** 行 Go；桩棘轮按 crate 净变：`session` `-1`、`planner` `0`（移除 `expression_rewriter.rs:1546` 1 条、于 `PlanBuilder::build_set` 为系统变量赋值保留 1 条 `blocked("D12.12", ...)`）、`executor` `0`，总计净减 **1** 桩；可独立验证、独立合入，立即解锁 **33** 条 `SELECT @var` 与 **336** 条纯用户变量 `SET @var`（含 3 条右侧标量子查询，消除 `prepare` 测试中的 `b_set_rejected`）。
   - **`PREPARE2`（文本协议 `PREPARE ... FROM` / `EXECUTE ... USING` / `DEALLOCATE PREPARE`）**：在 `PREPARE1` 之上补齐 `PrepareStmt`/`DeallocateStmt` 语法与 AST、文本参数 `EXECUTE ... USING @var`（含 `isGetVarBinaryLiteral`、`SetParameterValuesIntoSCtx` 与 `parseParamTypes` 升级）、`PrepareExec`/`DeallocateExec` 无延迟执行、会话表预热与 SIEVE/read-TS 重试、`QueryString` 继承与路由器放行。合计 **6** 个分块跟踪新增函数（**94** 行 Go：`D09.16` 2、`D10.1` 1、`D12.12` 3）+ **2** 个 `D02.1` `Restore` 函数（**21** 行 Go）+ 3 条语法产生式，总计 **115** 行 Go（另不移植无生产调用方的 `ExecuteExec.{Next,Build}` 与 `executorBuilder.buildExecute`，见 §1.5）；桩棘轮净减 **4** 桩（`planner` `planbuilder.rs:666-667` `-2`、`executor` `compiler.rs:47-48` `-2`；若顺带消除 `plan_cache_utils.rs:772,791` 与 `session/src/glue.rs:126,146` 重复 `get_stmt_label` 则再净减 **4** 桩）；一次性解锁 **679** 条 `ExecuteStmt#N`（27 个文件）与全量 `PREPARE`（299 条）/`DEALLOCATE`（15 条）。
   - **WIP 预算**：当前仅 5 个块处于 `in-progress`（`D07.4`、`D08.6`、`D08.9`、`D10.1`、`D12.12`，上限 15），两切片所用分块跟踪块均在现有 WIP 集合或随 PR 直接标 `done` 合并，不增加长期 WIP。
4. **范围边界（明确不纳入本 spec）**：
   - 系统变量 `SET <sysvar> = ...`（含 `SET @@sql_mode = @old_sql_mode` 等少数右侧引用 `@var` 的系统变量赋值，全套件仅 10 处）继续走原型 + 路由器同步链路，不改变系统变量既有行为；
   - 写路径语句（`INSERT`/`UPDATE`/`DELETE`/`REPLACE`/`DDL`/`LOAD DATA`/`IMPORT INTO`）在 `tidb-rs` 只读节点维持 `blocked-by:D02.2` / `X`（宪章第五条），不做写路径兼容；
   - **子查询体内的用户变量赋值 `@a := ...`**（如 `SELECT EXISTS(SELECT @a := @a + 1), EXISTS(SELECT 1 FROM t)` 或 `SET @v = (SELECT @a := ...)`）：因 `#929` 的懒加载 read-TS 重试、SIEVE-miss 重试与 TiFlash 重规划均会重跑规划期 `EvalSubqueryFirstRow`，放行会导致 `@a` 重复递增；`PREPARE1` 维持路由器对子查询体内 `SetVar` 的拦截（见 §1.6）。
5. **需要负责人决定的事项（宪章第九条核对）**：**无**。所有行为严格按 Go v8.5.8 源码与实机探针（`--store=unistore`）逐条对齐，不引入新例外，也不跳过任何 Go 语义（见 §5）。

---

## 1. Go v8.5.8 行为逐层核对（源码 + 实机探针验证）

下列全部边界行为均已对照 Go TiDB v8.5.8（`8b857efa2`）源码并在本地 `tidb-server --store=unistore` 实机验证。

### 1.1 语法与 AST（`D02.1` / `D02.2`）

1. **产生式与字段**（`pkg/parser/parser.y:9154-9220`、`pkg/parser/ast/misc.go:482-593`）：
   - `PreparedStmt`: `PREPARE Identifier FROM PrepareSQL` -> `PrepareStmt { Name: string, SQLText: string, SQLVar: *VariableExpr }`。
     - `PrepareSQL`: `stringLit`（在 `tidb_typed.y:3050` 中通过 `tok_text($lexer, &$1)` 获取经词法器去引号、反转义并转 UTF-8 后的 `String`，而非原始字节切片）或 `UserVariable`。
   - `ExecuteStmt`: `EXECUTE Identifier [USING UserVariableList]` -> `ExecuteStmt`（`crates/parser` 已实现语法与 `Restore`）。
   - `DeallocateStmt`: `(DEALLOCATE | DROP) PREPARE Identifier` -> `DeallocateStmt { Name: string }`（支持 `DROP PREPARE` 同义词）。
   - 同时替换 `crates/session/src/session.rs:3758-3769`（`prepare_stmt_node`）中的 `PreparedStmt#0` 临时占位节点为正式 `Stmt::Prepare`。
   - `EXPLAIN EXECUTE ...` 在 Go 语法中直接报 `ERROR 1064`（语法不支持，Rust 保持一致）。
   - `SET @v = DEFAULT` 在 Go 语法中直接报 `ERROR 1064`（`crates/parser` 已一致）。
2. **`Restore` 与 `GetStmtLabel`**（`pkg/parser/ast/misc.go:491-548`、`pkg/parser/ast/ast.go:153-243`）：
   - `PrepareStmt.Restore`（`misc.go:491-506`，16 行）：`PREPARE <Name> FROM <SQLText | SQLVar>`；与 Go `:495-505` 一致，仅当 `SQLText != ""` 输出字符串，否则若 `SQLVar != nil` 还原变量，二者皆空（如 `PREPARE s FROM ''`）返回错误。
   - `DeallocateStmt.Restore`（`misc.go:534-538`，5 行）：`DEALLOCATE PREPARE <Name>`（即便原句写作 `DROP PREPARE` 亦还原为 `DEALLOCATE PREPARE`）。
   - `ast.GetStmtLabel`（`crates/parser/src/ast.rs:489-511`）：`PrepareStmt` -> `"Prepare"`，`DeallocateStmt` -> `"Deallocate"`，`ExecuteStmt` -> `"Execute"`，`SetStmt` -> `"Set"`，`SetOprStmt` -> `"other"`。同时将 `crates/session/src/glue.rs:127` 与 `crates/planner/src/core/plan_cache_utils.rs:773` 中重复的本地 `get_stmt_label` 统一委派至 `tidb_sessionctx::stmtctx::get_stmt_label`（`crates/sessionctx/src/stmtctx.rs:2410`）。
3. **大小写语义（实机验证）**：
   - **预处理语句名大小写敏感**：`PREPARE S1 FROM 'SELECT 1'` 后，`EXECUTE s1` 与 `DEALLOCATE PREPARE s1` 均返回 `ERROR 8111 (HY000): Prepared statement not found`，仅 `EXECUTE S1` / `DEALLOCATE PREPARE S1` 成功（Go `PreparedStmtNameToID` 以原始 `Name` 字符串作键，不做 `strings.ToLower`）。
   - **用户变量名大小写不敏感**：`@x` 与 `@X` 始终按 `strings.ToLower` 归一化后读写 `UserVars`。

### 1.2 用户变量表达式求值（`D00.1` / `D05.2` / `D05.3` / `D08.9`）

1. **`OptPropSessionVars` 与 `SetStringUserVar`**（`pkg/expression/expropt/sessionvars.go:32-58`、`pkg/sessionctx/variable/session.go:2575-2583`）：
   - `builtinSet*VarSig` 通过 `expropt.SessionVarsPropReader` 声明 `RequiredOptionalEvalProps() = OptPropSessionVars.AsPropKeySet()`，并在求值时调用 `GetSessionVars(ctx)` 写入 `UserVars`。
   - `SessionVars::set_string_user_var(&self, name: &str, str_val: &[u8], collation: &str)` 已于 `crates/sessionctx/src/variable/session_methods.rs:508-523` 按 L1 移植完成（3 参数签名，与 Go `session.go:2575` 一致）。注意标量与向量化排序规则来源差异：标量 `builtinSetStringVarSig.evalString`（`builtin_other.go:958`）传入 `datum.Collation()`，而向量化 `builtinSetStringVarSig.vecEvalString`（`builtin_other_vec.go:188,196`）取 `sessionVars.GetCharsetInfo()` 的连接 `collation` 构造 `NewCollationStringDatum`。
2. **`setVarFunctionClass` 与 5 类 `builtinSet*VarSig`**（`pkg/expression/builtin_other.go:894-1100`、`pkg/expression/builtin_other_vec.go:161-323`）：
   - 签名选择（`setVarFunctionClass.getFunction:894-926`）：按 `args[1].GetType(evalCtx).EvalType()` 分派——`ETInt` -> `builtinSetIntVarSig`、`ETReal` -> `builtinSetRealVarSig`、`ETDecimal` -> `builtinSetDecimalVarSig`、`ETDatetime` -> `builtinSetTimeVarSig`，其余（含 **`ETTimestamp`**、`ETDuration`、`ETJson` 及 `ETString`，见 `builtin_other.go:899`）统一强转为 `ETString` -> `builtinSetStringVarSig`。
   - 返回类型构造（`builtin_other.go:902-906`）：调用 `newBaseBuiltinFuncWithTp(ctx, c.funcName, args, argTp, types.ETString, argTp)`（经 `newReturnFieldTypeForBaseBuiltinFunc` 生成标准返回 `FieldType`），再调用 `bf.tp.SetFlenUnderLimit(args[1].GetType(evalCtx).GetFlen())` 同步长度（不直接拷贝 `args[1]` 的 `Flag`/`Decimal`）。
   - **`NULL` 不覆盖（关键实机验证行为）**：所有 5 个 `builtinSet*VarSig.eval*`（`:939-1099`）及 4 个 `vecEval*`（`builtin_other_vec.go:190-322`）在 `args[0]` 或 `args[1]` 为 `NULL` 时直接返回 `isNull = true`，**不调用 `SetUserVarVal` 也不调用 `UnsetUserVar`**！实机验证：`SET @u3 = 5; SELECT @u3 := NULL; SELECT @u3;` 返回 **`5`**（而 `SET @u3 = NULL` 调用 `UnsetUserVar`，返回 `NULL`）。
   - `builtinSetTimeVarSig.evalTime`（`:1094`）：求值错误经 `handleInvalidTimeError(ctx, err)` 处理（非严格模式下按 Go 规则降级为 warning + `NULL`）。
   - 向量化方法：Go `builtin_other_vec.go` 为 `SetString`/`SetInt`/`SetReal`/`SetDecimal` 4 类实现了 `vectorized() = true` 与 `vecEval*`，`SetTime` 未实现（继承 `vectorized() = false`）。
3. **`BuildGetVarFunction`、`convertReadonlyVarToConst` 与 5 类 `builtinGet*VarSig`**（`pkg/expression/builtin_other.go:1103-1390`、`pkg/expression/builtin_other_vec.go:333-474`）：
   - `crates/expression/src/scalar_function.rs:906-911` 当前对 `ast_func::GetVar` 硬编码返回未移植错误，需改为直接转调 `build_get_var_function(ctx, Arc::clone(&args[0]), ret_type)`。
   - `BuildGetVarFunction` 按传入 `retType.EvalType()` 选择 `getInt`/`getDecimal`/`getReal`/`getTime`/默认 `getString` 5 个 `functionClass`（`ETTimestamp`/`ETDuration`/`ETJson`/`TypeNull` 等均落入 `getStringVarFunctionClass`），构建 `ScalarFunction(ast.GetVar)` 后调用 `convertReadonlyVarToConst`。
   - `convertReadonlyVarToConst`（`:1133-1157`）：当 `args[0]` 为无 `DeferredExpr` 的常量且 `ctx.IsReadonlyUserVar(varName)` 为真时，立即求值折叠为 `Constant`；**若原 `UserVars` 中该值的 `Kind() == KindBinaryLiteral`，则把折叠结果转为 `KindBinaryLiteral`**（`:1148-1151`），保留十六进制字面量在算术上下文中的数值语义（如 `SET @b = 0x6162; SELECT @b + 0;` 返回 `24930`）。
   - 各类型读取细节（严格区分直接读取与类型转换）：
     - `builtinGetIntVarSig.evalInt`（`:1254`）与 `builtinGetTimeVarSig.evalTime`（`:1387`）：变量存在时直接返回 `v.GetInt64()` / `v.GetMysqlTime()`（不做类型转换）；
     - `builtinGetStringVarSig.evalString`（`:1210`）、`builtinGetRealVarSig.evalReal`（`:1293`）、`builtinGetDecimalVarSig.evalDecimal`（`:1336`）：变量存在时分别调用 `v.ToString()` / `v.ToFloat64(typeCtx)` / `v.ToDecimal(typeCtx)` 并传播错误；
     - 变量不存在均返回 `isNull = true`。
     - 向量化方法：`GetString`/`GetInt`/`GetReal`/`GetDecimal` 4 类实现 `vectorized() = true` 与 `vecEval*`，`GetTime` 继承 `vectorized() = false`。
   - 串行保护：`ProjectionExec::open`（`crates/executor/src/projection.rs:424`）与 `chunk_executor::vectorizable` 已内置 `has_get_set_var_func` 检查，强制 `SELECT @a := @a + 1 FROM t` 串行逐行求值；`LogicalSelection` / `LogicalProjection` / `LogicalAggregation` 已内置 `has_get_set_var_func` / `expr_has_set_var_or_sleep` 防止下推或裁剪；`expr-pushdown` 不下推 `GetVar`/`SetVar` 到 TiKV。

### 1.3 表达式重写与预处理（`D09.0` / `D09.2`）

1. **`expressionRewriter.rewriteUserVariable`**（`pkg/planner/core/expression_rewriter.go:1754-1795`）：
   - 先对 `v.Name` 做 `strings.ToLower`；
   - **写分支（`v.Value != nil`，表达式内赋值 `@a := expr`）**（`:1756-1779`）：
     - `ctxStack` 顶部为重写后的右值表达式 `rhs`；
     - 通过 `evalCtx.GetOptionalPropSet().Contains(exprctx.OptPropSessionVars)` 与 `expropt.SessionVarsPropReader{}.GetSessionVars(evalCtx)` 获取规划期会话变量视图（若上下文未提供 `OptPropSessionVars` 则报错）；
     - 构造 `NewFunction(ast.SetVar, rhs.GetType(evalCtx), nameConst, rhs)`；
     - 将生成的 `SetVar` 返回类型记入 `sessionVars.SetUserVarType(name, tp)`（因此在**规划/重写期** `EvalContext` 必须已注册 `SessionVarsPropProvider` 且 `ExprSessionVars` 暴露 `set_user_var_type`）。
   - **读分支（`v.Value == nil`，读取 `@a`）**（`:1780-1794`）：
     - 从 `evalCtx.GetUserVarsReader().GetUserVarType(name)` 获取 `FieldType`；
     - 若变量尚未设置（`!ok`），按 Go `:1785-1786` 构造 `types.NewFieldType(mysql.TypeVarString)` 并设 **`tp.SetFlen(mysql.MaxFieldVarCharLength)`（`65535`，`pkg/parser/mysql/const.go:258`）**（不在此处手工填连接字符集/排序规则，后续由 `getStringVarFunctionClass.getFunction` 与 `getRetTp()` 自动补齐）；
     - 调用 `NewFunction(ast.GetVar, tp, nameConst)` -> `BuildGetVarFunction`（对 `TypeNull` 用户变量，`getStringVarFunctionClass.getFunction` 沿用 `c.tp.GetFlen()` 并由 `getRetTp()` 补齐默认字符集/排序规则）。
2. **`Preprocessor` 只读用户变量判定与 AST Walker 补齐**（`pkg/planner/core/preprocess.go:150-153, 396-412`）：
   - `crates/planner/src/core/preprocess.rs:426-440` 已移植 `vars_readonly` / `vars_mutable` 收集与 `SetSkipPlanCache("read-only variables are used")`，且 `Compiler::compile` 已调用 `sctx.set_readonly_user_var_map(ret.readonly_user_vars)`。
   - 对 `Stmt::Execute`，`stmt_tp` 为 `TYPE_OTHER`（非 `TYPE_SELECT`），因此 `EXECUTE s USING @a` 中的 `@a` **不会**进入 `vars_readonly`，`b.rewrite` 必然生成 `ScalarFunction(GetVar)` 而非折叠为常量——与 Go `isGetVarBinaryLiteral` 和 `parseParamTypes` 前提严格一致。
   - **补齐两处 AST Walker 的 `Stmt::Set`（及 `Stmt::Prepare`/`Stmt::Deallocate`）分支**：
     - `crates/planner/src/core/plan_cacheable_checker.rs:296-336`（`Walker::stmt`，服务 `ParamMarkerExtractor`、`set_param_marker_orders`、`statement_table_names`、`CacheableChecker`）与 `crates/planner/src/core/preprocess.rs:1377-1391`（`Walker::stmt`）目前均未遍历 `Stmt::Set`；
     - 在 `PREPARE1` 中为两处 Walker 增加 `Stmt::Set` 分支（顺序遍历每个 `VariableAssignment.value`），保证：(a) 独立 `SET @a = ?` 经 `Preprocessor` 正确报语法错；(b) `PREPARE s FROM 'SET @a = ?'` 的 `?` 被 `ParamMarkerExtractor` 正确编号；(c) `SET @a = (SELECT ... FROM t)` 能通过 `statement_table_names` 预热表 `t`。在 `PREPARE2` 中同步补齐 `Stmt::Prepare`（遍历 `sql_var`）与 `Stmt::Deallocate` 分支。

### 1.4 计划构建与计划缓存衔接（`D09.16` / `D10.1` / `D13.1`）

1. **`PlanBuilder.buildSet` 与 `common_plans::Set`**（`pkg/planner/core/planbuilder.go:736-795`、`common_plans.go:255-259`）：
   - 构造 `common_plans::Set { base, schema: empty, output_names: empty, var_assigns: Vec<VarAssignment> }`，实现 `PhysicalPlan`（新增 `PhysicalKind::Set`），在 `optimize.rs:700-754`（`build_and_optimize_with_builder`）增加 `Stmt::Set` 直通分支（与 `Simple`/`ShowNextRowID`/`Explain` 一致，直接返回 `OptimizedPlan::Physical(Arc::new(set_plan))`），并在 `is_physical_plan_cacheable`（`plan_cacheable_checker.rs:710`）中返回 `false`。
   - 对每个 `ast::VariableAssignment`：
     - **系统变量边界桩放在 `PlanBuilder::build_set`**：若 `vars.is_system`，在 `PlanBuilder::build_set` 中直接返回 `Err(blocked("D12.12", "SET system variable"))`（处于 `planner` crate，与移除 `expression_rewriter.rs:1546` 对冲，满足 per-crate 桩棘轮约束，且早于执行器 `open`）；
     - 若 `!vars.is_system`（用户变量）：
       - 若右值为无表限定符的 `ast::Expr::Column(cn)`（`cn.name.table.l.is_empty()`，例如 `SET @a = hello_ident`），按 Go `:753-757` 用当前 `(charset, collation)` 转为字符串字面量 `ValueExpr(cn.name.name.o)`（实机已验证）；
       - 以单行 `LogicalTableDual { RowCount: 1 }` 为输入调用 `b.rewrite(vars.Value, mockTablePlan, None, true)`；
       - 若 `possiblePlan` 非 `LogicalTableDual`（右值含子查询，如 `SET @a = (SELECT ...)`），按 Go `:768-782` 调用 `do_optimize` + `ctx.eval_subquery_first_row`（`#929` 合并后该回调在生产路径生效；`PREPARE1` 将 `Stmt::Set` 加入 `compiler::stmt_has_subquery` 并让 `Stmt::Set` 经过同一编译重试循环，确保子查询读取语句快照，见 §1.5）并将首行首列转为 `Constant`。
2. **`PlanBuilder.buildPrepare` 与 `common_plans::Prepare`**（`pkg/planner/core/planbuilder.go:1607-1626`、`common_plans.go:214-219`）：
   - 构造 `common_plans::Prepare { base, schema: empty, output_names: empty, name, sql_text }`（实现 `PhysicalPlan`，新增 `PhysicalKind::Prepare`，`optimize.rs` 直通返回，`is_physical_plan_cacheable == false`）。
   - 若 `v.SQLVar != nil`（`PREPARE s FROM @var`）：按 `strings.ToLower(v.SQLVar.Name)` 查 `vars.GetUserVarVal`；若不存在则设 `SQLText = "NULL"`；若存在则调用 `val.ToString()`，若 `ToString()` 返回错误则按 Go `:1615-1618` 追加 warning 并设 `SQLText = "NULL"`（实机已验证 unset/`NULL` -> `1064 ... near "NULL"`，数值 `123` -> `1064 ... near "123"`）；
   - 否则直接取 `SQLText = v.SQLText`。
3. **`PlanBuilder.Build` 的 `DeallocateStmt` 分支与 `common_plans::Deallocate`**（`pkg/planner/core/planbuilder.go:563-564`、`common_plans.go:248-252`）：
   - 直接返回 `common_plans::Deallocate { base, schema: empty, output_names: empty, name: x.Name }`（实现 `PhysicalPlan`，新增 `PhysicalKind::Deallocate`，`optimize.rs` 直通返回，`is_physical_plan_cacheable == false`）。
4. **`PlanBuilder.buildExecute`、`isGetVarBinaryLiteral`、`SetParameterValuesIntoSCtx` 与 `parseParamTypes`**（`planbuilder.go:657-676`、`common_plans.go:234-245`、`plan_cache.go:61-82`、`plan_cache_utils.go:778-796`）：
   - `Execute.params` 由 `Vec<Datum>` 升级为与 Go 一致的 `Vec<ExprRef>`（二进制协议参数由 `Datum` 包装为 `Constant` 表达式，文本协议 `USING @v1, @v2` 逐项调用 `b.rewrite(expr, nil, nil, true)` 得到 `ScalarFunction(GetVar)`）。
   - 移除 `planbuilder.rs:666-667` 的 `blocked("D09.2", "b.rewrite of EXECUTE ... USING")` 桩与 `compiler.rs:47-48` 的 `check_execute_using` 桩。
   - `set_parameter_values_into_sctx`（`plan_cache.rs:59`）：入参升级为 `&[ExprRef]` + `&dyn EvalContext`，逐项对 `ExprRef` 求值；若 `is_get_var_binary_literal(vars, eval_ctx, param)` 为真（`param` 是 `GetVar` 且对应用户变量 `Datum` 为 `KindBinaryLiteral`），按 Go `plan_cache.go:73-79` 将求值结果转换回 `KindBinaryLiteral`（实机已验证 `SET @bi = 0x6162; PREPARE s FROM 'SELECT ? + 0, HEX(?)'; EXECUTE s USING @bi, @bi;` -> `24930, 6162`）。
   - `parse_param_types`（`plan_cache_utils.rs:1411`）：入参升级为 `&[ExprRef]` + `&dyn EvalContext`；对 `Constant`（二进制协议）沿用类型推导；对 `ScalarFunction(GetVar)`（文本协议）按 Go `plan_cache_utils.go:788-793` 用 `args[0].string_with_ctx(ectx, RedactLogDisable)`（遵循 Go `Datum.TruncatedStringify()`，超 64 字节带 `...(len:N)` 截断）取名并查 `vars.get_user_var_type(name)`（未设置返回 `TypeNull`），与 Go 实例级计划缓存键及 `checkTypesCompatibility4PC` 逐字段一致。
5. **`GeneratePlanCacheStmtWithAST` 允许与拒绝的语句集合**（`pkg/planner/core/plan_cache_utils.go:98-180`、`crates/planner/src/core/plan_cache_utils.rs:561-574, 652-680`）：
   - `Stmt::Prepare(_)` / `Stmt::Execute(_)` / `Stmt::Deallocate(_)` 与带 `SELECT ... INTO` 的 `Stmt::Select` 一律返回 `ErrUnsupportedPs`（`1295: This command is not supported in the prepared statement protocol yet`，实机已验证嵌套 `PREPARE` 返回 `1295`）。
   - 允许新栈已支持的只读语句进入 `GeneratePlanCacheStmtWithAST`：`Stmt::Select`、`Stmt::SetOpr`、`Stmt::Begin`、`Stmt::Commit`、`Stmt::Rollback`、`Stmt::Use`、`Stmt::Show`、`Stmt::Explain`（实机验证 `PREPARE s FROM 'EXPLAIN SELECT ...'` 与 `PREPARE s FROM 'SHOW TABLES'` 均在 Go v8.5.8 正常工作），以及纯用户变量 `Stmt::Set`。
   - **同步补齐 `plan_cache_utils.rs:652-674` 的构建分派**：对 `Stmt::Explain(ex)` 且 `!matches!(ex.stmt, Stmt::Show(_))` 显式调用 `dest_builder.build_explain`（`Stmt::Show` 与 `Stmt::Explain(Stmt::Show)` 走 `dest_builder.build_show`），对 `Stmt::Set(s)` 显式调用 `dest_builder.build_set`，避免落入 `planbuilder.rs:497-501` 的兜底桩。
   - `Stmt::Unported`（含写路径 DML/DDL）保持 `blocked("D02.2", ...)`。

### 1.5 执行器、无延迟执行、可观测性与会话预热（`D12.12` / `D12.0` / `D05.3`）

1. **`SetExecutor`**（`pkg/executor/set.go:55-110`、`pkg/executor/builder.go:985-993`）：
   - `executorBuilder.buildSet`：构造 `SetExecutor`（因系统变量已在 `PlanBuilder::build_set` 拦截，此处 `var_assigns` 均为用户变量，不新增 `executor` 桩）。
   - `SetExecutor.Next`（`:90-103`）：标记 `done = true`（仅执行一次）；按声明顺序**从左到右**逐个求值（实机验证 `SET @a = 1, @b = @a + 5` 得到 `@a = 1, @b = 6`）：
     - 若 `val.IsNull()`：调用 `vars.unset_user_var(&name)`；
     - 否则：先将 `name` 转为小写（`to_lower`），`vars.set_user_var_val(&name, val)` 并 `vars.set_user_var_type(&name, expr.ret_type().clone())`。
     - 同一条 `SET` 语句内后一项表达式求值立即看到前一项写入的 `UserVars`——因为 `SessionView.user_vars` 与 `SessionVars.state.user_vars` 共享同一个 `Arc<UserVars>`（`N2 §3.1`）。
     - 在 `PlanBuilder::build_set` 规划阶段，`SET @a = 1, @b = @a + 5` 若执行前 `@a` 未定义，`rewriteUserVariable` 对 `@a` 建出 `GetVar("a")`（不会触发 `convertReadonlyVarToConst`，因为 `stmt_tp != TYPE_SELECT`）；到 `SetExecutor.Next` 执行时先写 `@a = 1`，随后 `@b = @a + 5` 中的 `GetVar("a")` 实时读出 `"1"` 并加 `5` 得 `6`（`govec` 直接校验多变量赋值序列）。
2. **`PrepareExec` 与 `DeallocateExec`**（`pkg/executor/prepared.go:71-165, 205-228`、`pkg/executor/builder.go:765-773, 847-855`）：
   - `PrepareExec` 实现 `Executor` trait（空 `Schema`，`open` 为空操作，`as_prepare_mut` + `next_with_sctx` 参照 `SimpleExec` 遵循 `N2`）：
     - `executorBuilder.buildPrepare` 用 `new_prepare_exec_bytes(plan.sql_text.into_bytes(), false).with_name(&plan.name)` 构造 `PrepareExec`（`need_reset = false`，因外层 `ExecuteStmt` 已调用 `reset_context_of_stmt` 且 `SQLText` 已由外层解析器解码为 UTF-8，与 Go `prepared.go:97-105` 一致）。
     - 同名重复 `PREPARE` 触发 `max_prepared_stmt_count`（`ERROR 1461`）时的 Go 既有覆盖行为见 §5.1（追踪议题 `dulao5/tidb-rs#934`）。
   - `DeallocateExec.Next`（`pkg/executor/prepared.go:205-228`、`builder.go:765-773`）：
     - 空 `Schema`，`as_deallocate_mut` + `next_with_sctx`；
     - 按 Go `prepared.go:206-226` 逐行实现：**先查 `vars.state.prepared_stmt_name_to_id.get(&self.name)`**（原始大小写），未找到返回 `ErrStmtNotFound`（`8111`）；找到 `id` 后**直接查 `vars.state.prepared_stmts.get(&id)`**（不经过 `get_prepared_stmt_by_name`，因后者在 `id` 缺失时返回 `8111` 而非 Go 的 `1105`），缺失或类型不匹配返回 `errors.Errorf("invalid PlanCacheStmt type")`（`1105`）；
     - 随后调用 `vars.state.prepared_stmt_name_to_id.remove(&self.name)`，若开启预处理计划缓存且未设 `IgnorePreparedCacheCloseStmt` 则清理该语句的计划缓存键，最后**直接调用 `vars.remove_prepared_stmt(id)` 立即移除**（注意：Go `DeallocateExec.Next` **不**走二进制 `COM_STMT_CLOSE` 的 `DropPreparedStmt` 事务延迟清理，即使在显式事务内也是立即删除）。
   - **关于 `ExecuteExec.{Next,Build}` 与 `executorBuilder.buildExecute`（`CLAUDE.md` 规则 11）**：
     - 在 Go（`pkg/executor/adapter.go:676-684`）与 Rust（`crates/executor/src/adapter.rs:760-771, 877-878`）中，`ExecStmt::inherit_context_from_execute_stmt` 在进入 `ExecStmt::build_executor` 之前就已将 `execute_plan.plan` 解包至 `self.plan`，因此 `executorBuilder.buildExecute`、`ExecuteExec.Next`、`ExecuteExec.Build` 在生产路径上完全不可达、无生产调用方。遵循 `CLAUDE.md` 规则 11（无生产调用方的代码不算 done），本切片**不移植**这 3 个不可达函数，保持 `inherit_context_from_execute_stmt` 既有解包路径。
3. **无延迟执行与悲观事务兼容**（`crates/executor/src/adapter.rs:790-845`）：
   - `ExecStmt::handle_no_delay` 当前仅放行 `is_simple`，其余空 `Schema` 执行器在悲观事务中会命中 `blocked("X", "DML in a pessimistic transaction")`。须将非写无延迟执行器判定扩展为 `is_simple || is_prepare || is_deallocate || is_set`（实机已验证 `BEGIN; SET @txv = 1; PREPARE ...; EXECUTE ...; DEALLOCATE ...; COMMIT;` 在显式事务中全部正常执行）。
   - `ExecStmt::handle_no_delay_executor` 增加 `as_prepare_mut` / `as_deallocate_mut` / `as_set_mut` 分派，调用对应的 `next_with_sctx(sctx)`。
   - **`PrepareExec` 命中 `Blocked` 时的 `executor_opened` 处理（避免误报路由器 bug）**：
     - `PrepareExec` 在 `open` 阶段无任何 I/O 或会话变更，其内层 SQL 的解析与规划在 `PrepareExec::next_with_sctx` 内进行。若 `PrepareExec::next_with_sctx` 在写入 `prepared_stmt_name_to_id`/`prepared_stmts` 之前返回 `Blocked(...)`（例如 `PREPARE s FROM 'INSERT INTO t VALUES (1)'`），零数据已读、零状态已改；`ExecStmt::exec_inner` 对该未提交即 `Blocked` 的 `PrepareExec` 复位 `self.executor_opened = false`，使 `Router` 干净地走标准 `Blocked` 路径（`fallback` 退回原型返回 `1235`，`strict` 直接返回 `1235`），绝不触发误报 `"VS1 router bug: blocked after the new stack's executors opened"`。
4. **`QueryString`、慢日志与 `ResetContextOfStmt`**（`adapter.rs:762`、`select.rs:841`）：
   - `Execute` 计划增加 `stmt_text: String` 字段（来自外层 `ExecuteStmt` 的原始文本，二进制 `COM_STMT_EXECUTE` 为空字符串）；`ExecStmt::inherit_context_from_execute_stmt` 调用 `sctx.set_query_string(execute_plan.stmt_text)`，与 Go `adapter.go:647` 一致。
   - `ResetContextOfStmt`：`PrepareStmt`、`DeallocateStmt`、`SetStmt` 均走 Go `select.go:1182` 的 `default` 分支；`ExecuteStmt` 展开内层准备语句并复用其 `NormalizedSQL`/`SQLDigest`/`StmtText`，`crates/executor/src/select.rs:731-816` 已完整实现；慢日志对 `PREPARE`/`DEALLOCATE` 记录 `Txn_start_ts: 0`, `Prepared: false`, `Result_rows: 0`, `Succ: true`，对 `EXECUTE` 命中 PointGet 快速路径与实例级计划缓存的行为已在本地实机核对一致。
5. **会话表预热、`#929` 编译重试与 `EvalSubqueryFirstRow` 接入（`crates/session/src/session.rs`、`crates/executor/src/compiler.rs`）**：
   - **`Stmt::Set` 接入 `#929` `EvalSubqueryFirstRow` 与编译重试循环（`PREPARE1`）**：
     - `#929` 合并后，`EvalSubqueryFirstRow` 仅在 `compiler::stmt_may_eval_subquery` 返回 `true` 时挂载，而 `stmt_has_subquery` 当前没有 `Stmt::Set` 分支。`PREPARE1` 须为 `stmt_has_subquery` 补齐 `Stmt::Set` 分支（递归检查每项 `VariableAssignment.value` 是否含子查询），并确认 `Stmt::Set` 走同一套编译重试循环（`#929` 的懒加载 read-TS 重试与 SIEVE-miss 重试），使 `SET @v = (SELECT COUNT(*) FROM t)` 在 `REPEATABLE READ` 事务与自动提交下均正确读取语句/事务快照，且不因缺少回调而失败。
   - **会话表预热与文本 `PREPARE` 重试（`PREPARE2`）**：
     - `load_stmt_tables` 新增 `ast::Stmt::Prepare(prep)` 分支：解析内层 SQL（若为 `SQLVar` 则先从 `sctx.vars.state.user_vars` 读值），提取其中引用的表名一并预热；解析失败则留给后续 `PrepareExec::next_with_sctx` 按 Go 顺序报错。
     - 同步更新 `load_stmt_tables` 中的 `is_show` 判定（`session.rs:301-305`）：当 `Stmt::Execute` 包装已准备的 `SHOW` / `EXPLAIN SHOW` 或 `Stmt::Prepare` 包装 `SHOW` 时一并置位 `is_show = true`。
     - **并发 DDL 下的 SIEVE-miss 与 read-TS 重试**：二进制 `Session::prepare_stmt_bytes` 在 `handle_sieve_miss_retry` 循环内运行 `PrepareExec::next`（`session.rs:3556-3579`）；文本 `PREPARE` 在 `Session::execute_stmt_started` 中运行 `run_stmt` -> `PrepareExec::next_with_sctx` 时，对 `Stmt::Prepare` 同样接入有界 `handle_sieve_miss_retry`，并对 `PREPARE s FROM 'SET @v = (SELECT ...)'`（以及已返回 `true` 的 `EXECUTE`）确认 `EvalSubqueryFirstRow` 回调与 read-TS 重试循环均正确挂载，与二进制 `COM_STMT_PREPARE` / `#929` 行为一致。

### 1.6 路由器放行与回退语义（`crates/poc/session/src/router/`）

1. **`precheck.rs`**：
   - **子查询体内保持拦截 `SetVar`（`PREPARE1`，与 `#929` 对齐）**：移除 `Expr::Variable(v) if !v.is_system => Err("variable")` 全面拦截时，`Walker` 须维护 `in_subquery: bool` 状态：
     - 读取 `@var`（`v.value.is_none()`）在任意位置放行；
     - 赋值 `@var := expr`（`v.value.is_some()`）仅在**外层**查询列表/`WHERE`/`HAVING`/`ORDER BY`（执行期求值，位于全部规划重试之后）放行，并递归预检 `expr`；
     - **任何子查询体内（`in_subquery == true`，包括 `SET @v = (SELECT ...)` 内的子查询）出现 `@var := expr` 必须继续返回拦截错误（`Err("setvar in subquery")`）**！因为非相关子查询在规划期通过 `EvalSubqueryFirstRow` 执行，而 `#929` 的懒加载 read-TS 重试（双子查询中先执行 dual 子查询再遇 KV 子查询触发重试）、SIEVE-miss 重试和 TiFlash 重规划都会重跑规划，放行会导致 `SELECT EXISTS(SELECT @a := @a + 1), EXISTS(SELECT 1 FROM t)` 对 `@a` 递增两次（Go 仅递增一次）。`PREPARE1` 必须保持 `#929` 新增的路由器守卫测试（子查询内 `@a := @a + 1`、`sleep(0)`、`nextval` 留在原型）全绿。
   - **收窄 `#929` 的 `@@tidb_current_ts` 预检条件**：为 `#929` 新增的 `tidb_current_ts` 变量名预检补上 `v.is_system &&`，避免用户变量 `@tidb_current_ts` 被误判为系统变量而踢出新栈。
   - 新增 `set_precheck(set)`：仅当 `set.variables.iter().all(|v| !v.is_system)` 时放行到新栈，并对每个赋值的 `value` 做表达式预检（同样对子查询体内的 `@a := ...` 保持拦截）；任何包含系统变量的 `Stmt::Set` 仍返回 `Err(Reason::Kind)` 走原型 + 同步，确保 `SET <sysvar>` 零退化。
   - 在 `PREPARE2` 中新增 `prepare_precheck`、`execute_precheck`（预检 `using_vars`）、`deallocate_precheck`；`Router::candidate` 放行 `Stmt::Prepare`、`Stmt::Execute`、`Stmt::Deallocate` 以及纯用户变量 `Stmt::Set`。
   - `Router::ast_stmt_type` 补齐 `Stmt::Prepare` / `Stmt::Execute` / `Stmt::Deallocate` 指标分类。
2. **原型边界与检查点恢复**：
   - 原型不支持 `PREPARE` / `EXECUTE` / `DEALLOCATE` / `SET @var` / `@var`（全部返回 `1235`）。
   - `StmtCheckpoint`（`crates/session/src/checkpoint.rs:54`）与 `SessionState::checkpoint_copy`（`crates/sessionctx/src/variable/session.rs:218,299-326`）已完整保存并恢复 `UserVars`（含 `values` 与 `types` 映射，`uservars.rs:76-91`）、`prepared_stmts` 与 `prepared_stmt_name_to_id`，确保 `Blocked` 回退后会话状态零污染。
   - `router/mod.rs` 中的 `is_read_only_txn_write_or_lock` 已支持展开 `Stmt::Execute` 检查内层语句是否为写/加锁读（`crates/session/src/session.rs:3886`）。

---

## 2. Go → Rust 架构映射与 N2 约束

### 2.1 `OptPropSessionVars` 的 `N2` 窄接口设计（替代 `D05.3` 边界桩）

Go 中 `expropt.SessionVarsPropReader.GetSessionVars(ctx)` 返回 `*variable.SessionVars`，同时服务**求值期**（`builtinSet*VarSig` 写入 `UserVars`、读连接排序规则）与**规划/重写期**（`expressionRewriter.rewriteUserVariable` 写入 `UserVars.SetUserVarType`）。在 Rust `N2` 架构下，执行器 worker 与 `EvalContext` 必须 `Send + Sync` 且不能持有 `&mut SessionVars`：

1. **扩展已有 `ExprSessionVars` trait**（`crates/sessionctx/src/variable/expr_vars.rs:27`，D05.2 PR E 已引入并经评审）：
   - 追加 `Send + Sync` supertrait 约束；
   - 新增 2 个只读/内部同步方法：
     - `fn get_charset_info(&self) -> (String, String)`（供 `builtinSetStringVarSig.vecEvalString` 读连接排序规则）；
     - `fn set_string_user_var(&self, name: &str, str_val: &[u8], collation: &str)`（对应 `SessionVars::set_string_user_var`，供 `builtinSetStringVarSig.evalString` 调用）；
   - `user_vars(&self) -> Arc<UserVars>` 已存在，调用方可直接通过 `sv.user_vars().set_user_var_val(...)` 与 `sv.user_vars().set_user_var_type(...)` 完成规划期类型记录与求值期写入；所有可变状态均内部同步（`Arc<UserVars>` 带 `RwLock`，`last_insert_id` 为原子量），完全满足 `&self` + `Send + Sync`。
2. **`crates/sessionctx/src/expropt/sessionvars.rs`（`D00.1`）**：
   - 移植 `SessionVarsPropProvider`（持有 `Arc<dyn ExprSessionVars>` 或闭包）、`new_session_vars_provider`、`SessionVarsPropProvider::desc`、`SessionVarsPropReader::required_optional_eval_props`、`SessionVarsPropReader::get_session_vars`（返回 `Result<Arc<dyn ExprSessionVars>, Error>`）。
   - 同时支持在 `exprstatic::EvalContext` 测试与规划期上下文中按需注册 `SessionVarsPropProvider`（供 `crates/planner/tests/govec_rewrite.rs`、`rewrite_ast_expr_with_plan_ctx` 与 `govec` 表达式测试无需完整 `Session` 即可覆盖 `rewriteUserVariable` 与 `SetVar`）。
3. **`crates/session/src/sessionexpr.rs`（`D05.3`）**：
   - 将 `session_vars` 从 `FIXED_PROPS` 中移出，删除 `BlockedPropProvider(OptPropSessionVars, "D05.3", ...)` 边界桩（`session` `-1` 桩）；
   - `SessionView` 已有 `user_vars: Arc<UserVars>`、`charset_info: (String, String)`，补齐其 `ExprSessionVars` 实现（快照 `prev_last_insert_id` / `prev_affected_rows` 与可写 `last_insert_id` 句柄），在 `new_eval_context` 中按会话视图构造 `SessionVarsPropProvider` 注册到 `ctx.set_optional_prop(...)`——覆盖**规划期**（`Session::get_plan_ctx` -> `SessionView`）与**求值期**全部路径。

### 2.2 模块与 crate 边界核对（`layers.toml`）

| 改动点 | 目标 crate | 依赖方向核对 |
|---|---|---|
| `PrepareStmt` / `DeallocateStmt` AST、`Restore`、`tidb_typed.y`、`GetStmtLabel` | `tidb-parser` | 无新增依赖 |
| `ExprSessionVars` 扩展、`expropt/sessionvars.rs` | `tidb-sessionctx` | 无新增依赖 |
| `GetVar`/`SetVar` 49 个 builtin 函数、`BuildGetVarFunction`、`convertReadonlyVarToConst`、`scalar_function.rs` `GetVar` 分派、`VarAssignment` | `tidb-expression` | 仅依赖 `tidb-sessionctx`（已有） |
| `rewriteUserVariable`、`Prepare`/`Deallocate`/`Set` 计划（`PhysicalPlan`/`PhysicalKind`）、`buildPrepare`/`buildExecute`/`buildSet`、`isGetVarBinaryLiteral`、`SetParameterValuesIntoSCtx`/`parseParamTypes`、`GeneratePlanCacheStmtWithAST`、`Stmt::Set`/`Prepare`/`Deallocate` AST walkers | `tidb-planner` | 仅依赖 `tidb-expression`/`tidb-sessionctx`（已有） |
| `PrepareExec` `Executor` 接入、`DeallocateExec`、`SetExecutor`、`executorBuilder`、`adapter.rs`、`compiler.rs` | `tidb-executor` | 仅依赖 `tidb-planner`/`tidb-expression`（已有） |
| `SessionView` `ExprSessionVars`、`OptPropSessionVars` 注册、`load_stmt_tables`、文本 `PREPARE` SIEVE 重试、`prepare_stmt_node`、`glue.rs` | `tidb-session` | 无新增依赖 |
| `precheck.rs`、`router/mod.rs` | `tidb-poc-session` | 无新增依赖 |

---

## 3. 函数清单与边界桩变化

### 3.1 `PREPARE1`（用户变量 + `SET @var`）

- **分块跟踪新增函数（52 个，804 行 Go，注册于 `tidb-rs-tracker` `block_parts.tsv` + `part_funcs.tsv`，part 名 `PREPARE1`）**：
  - **`D08.9`（49 个，679 行 Go）**：
    - `pkg/expression/builtin_other.go`（33 个）：
      - `setVarFunctionClass.getFunction`
      - `builtinSet{String,Real,Decimal,Int,Time}VarSig.{Clone,RequiredOptionalEvalProps,eval*}`（15 个）
      - `BuildGetVarFunction`、`convertReadonlyVarToConst`（2 个）
      - `get{String,Int,Real,Decimal,Time}VarFunctionClass.getFunction`（5 个）
      - `builtinGet{String,Int,Real,Decimal,Time}VarSig.{Clone,eval*}`（10 个）
    - `pkg/expression/builtin_other_vec.go`（16 个）：
      - `builtinSet{String,Int,Real,Decimal}VarSig.{vectorized,vecEval*}`（8 个）
      - `builtinGet{String,Int,Real,Decimal}VarSig.{vectorized,vecEval*}`（8 个）
  - **`D09.16`（1 个，60 行 Go）**：`pkg/planner/core/planbuilder.go` `PlanBuilder.buildSet`
  - **`D12.12`（2 个，65 行 Go）**：`pkg/executor/builder.go` `executorBuilder.buildSet`（9 行）、`pkg/executor/set.go` `SetExecutor.Next`（56 行）
- **已完成块补齐（4 个，22 行 Go，标 `// go:`，记入 `block_parts.tsv` evidence）**：
  - `D00.1`（4 个，22 行 Go）：`pkg/expression/expropt/sessionvars.go` `NewSessionVarsProvider`、`SessionVarsPropProvider.Desc`、`SessionVarsPropReader.{RequiredOptionalEvalProps,GetSessionVars}`
  - （注：`D05.2` `SessionVars.SetStringUserVar` 已移植于 `crates/sessionctx/src/variable/session_methods.rs:508-523`，不重复计入新增。）
- **已有登记函数升级与桩棘轮变化（按 crate 核对）**：
  - `D05.3`（`sessionexpr`）`crates/session/src/sessionexpr.rs:403`：移除 `OptPropSessionVars` 桩 -> **`session` `-1`**；
  - `D09.2`（`VS1-22`）`crates/planner/src/core/expression_rewriter.rs:1546`：移除 `rewriteUserVariable` 桩 -> **`planner` `-1`**；
  - `PlanBuilder::build_set` 为系统变量赋值（`vars.is_system`）放置 1 条 `blocked("D12.12", "SET system variable")` -> **`planner` `+1`**（`planner` 净变 `0`，`executor` 净变 `0`）；
  - **`PREPARE1` 桩棘轮总净变：`-1`（`session`: `-1`, `planner`: `0`, `executor`: `0`）**。

### 3.2 `PREPARE2`（文本协议 `PREPARE` / `EXECUTE ... USING` / `DEALLOCATE`）

- **分块跟踪新增函数（6 个，94 行 Go，注册于 `tidb-rs-tracker` `block_parts.tsv` + `part_funcs.tsv`，part 名 `PREPARE2`）**：
  - **`D09.16`（2 个，40 行 Go）**：`pkg/planner/core/planbuilder.go` `PlanBuilder.buildPrepare`（20 行）、`PlanBuilder.buildExecute`（20 行）
  - **`D10.1`（1 个，12 行 Go）**：`pkg/planner/core/common_plans.go` `isGetVarBinaryLiteral`
  - **`D12.12`（3 个，42 行 Go）**：`pkg/executor/builder.go` `executorBuilder.{buildPrepare,buildDeallocate}`（9 + 9 行）、`pkg/executor/prepared.go` `DeallocateExec.Next`（24 行）
  - （注：`executorBuilder.buildExecute`、`ExecuteExec.Next`、`ExecuteExec.Build` 无生产调用方，依 `CLAUDE.md` 规则 11 不移植。）
- **已完成块补齐（`D02.1` / `D02.2`）**：
  - `pkg/parser/ast/misc.go`：`PrepareStmt.Restore`（16 行）、`DeallocateStmt.Restore`（5 行），合计 **21** 行 Go；
  - `crates/parser/grammar/tidb_typed.y`：替换 `PreparedStmt#0`、`PrepareSQL#0`、`DeallocateStmt#0` 3 条占位符产生式。
- **已有登记函数升级与桩棘轮变化（按 crate 核对）**：
  - `D13.1`（`VS1-15`）：`SetParameterValuesIntoSCtx`、`parseParamTypes`、`GeneratePlanCacheStmtWithAST`（升级支持文本协议 `GetVar` 参数、`isGetVarBinaryLiteral`、`SHOW`/`EXPLAIN`/`SET` 与嵌套 `PREPARE`/`EXECUTE`/`DEALLOCATE` 返回 `1295`）；
  - `D12.12`（`VS1-15`）：`PrepareExec` 实现 `Executor` trait 接入无延迟执行；
  - 移除 `crates/planner/src/core/planbuilder.rs:666-667` -> **`planner` `-2`**；
  - 移除 `crates/executor/src/compiler.rs:47-48` -> **`executor` `-2`**；
  - 若同步将 `crates/planner/src/core/plan_cache_utils.rs:772,791` 与 `crates/session/src/glue.rs:126,146` 委派至 `tidb_sessionctx::stmtctx::get_stmt_label` -> 额外 **`planner` `-2`、`session` `-2`**；
  - **`PREPARE2` 桩棘轮总净变：`-4`（若含 `get_stmt_label` 去重则为 `-8`）**。

---

## 4. `govec` 与验证计划

1. **`PREPARE1` 验证**：
   - **`govec` 向量**：
     - 扩展 `expr` / `rewrite` 域覆盖全部 5 种类型（`Int`/`Real`/`Decimal`/`String`/`Time`）的 `GetVar`/`SetVar` 标量与向量化求值、`ETTimestamp`/`ETDuration` 落入 `SetStringVarSig`、`builtinSetTimeVarSig` 非严格模式 `handleInvalidTimeError`、`SELECT @x := NULL` 不覆盖、`convertReadonlyVarToConst`（含 `0x6162` 二进制字面量）、`GetInt`/`GetTime` 直接读取 vs `GetString`/`GetReal`/`GetDecimal` 转换、未定义变量 `GetVar` 默认 `Flen = 65535`、大小写不敏感读写；
     - 扩展 `basicexec`（或新增 `prepare` 域）验证 `SET @a = 1, @b = @a + 5`、`SET @a = NULL` 清除、`SET @a = bare_ident`、`SET @a = @@sql_mode`、`SELECT @acc := @acc + a FROM t ORDER BY id` 串行求值，确保 arm64 与 amd64（tracker CI）均 **0 diff**。
   - **单元、路由与回滚测试**：
     - `OptPropSessionVars` 规划期 + 求值期 provider 测试、`StmtCheckpoint` 恢复 `UserVars`（含 `values` 与 `types`）测试；
     - 纯用户变量 `SET @var` 走新栈而 `SET <sysvar>` 保持走原型同步、`@tidb_current_ts` 用户变量不被误拦、子查询体内 `@a := @a + 1`（含 `SET @v = (SELECT @a := ...)`）保持拦截且 `#929` 路由器守卫测试全绿、`SET @a = ?` 语法报错测试；
     - **用户变量写入阻断回滚测试**：(a) `fallback` 模式下 `SELECT @a := @a + 1 ...` 命中 `Blocked`（含 `open` 之后触发边界桩的场景与规划期写入 `UserVarType` 后阻断回退的场景）时 `@a` 保持原值与原类型不变；(b) `SET @a = 1, @b = <blocked expr>` 命中 `Blocked` 时 `@a` 不被提前写入。
   - **真集群快照测试**：本地 patched TiKV 混合集群验证在显式 `REPEATABLE READ` 事务中执行 `SET @v = (SELECT COUNT(*) FROM t)` 时读取事务快照、不可见另一会话随后提交的 `INSERT`，与 Go v8.5.8 行为一致。
2. **`PREPARE2` 验证**：
   - **`govec` 向量**：
     - `parser` 域新增 `PREPARE ... FROM '...'`、`PREPARE ... FROM @var`、`EXECUTE ... USING ...`、`DEALLOCATE PREPARE`、`DROP PREPARE` 的解析与 `Restore` 向量；
     - `prepare` / `plancache` 域覆盖：大小写敏感语句名（`8111`）、参数个数不匹配（`8112`）、`PREPARE FROM @var`（已设/未设/`NULL`/数值）、多语句拒绝（`8115`）、嵌套 `PREPARE`/`EXECUTE`/`DEALLOCATE`（`1295`）、`USING` 中 `0x6162` 二进制字面量保持、`USING` 未定义变量求值为 `NULL`、同名重复 `PREPARE` 泄漏计数与达到 `max_prepared_stmt_count` 触发 `1461` 及后续 `DEALLOCATE` 报 `1105`（`#934` 向量）、重复 `DEALLOCATE`（`8111`）、事务内立即 `DEALLOCATE`、`PREPARE` 内含 `EXPLAIN`/`SHOW`/`SET @a = ?`/`SET @v = (SELECT ...)`、实例级计划缓存命中与 `parseParamTypes`（含超 64 字节名截断与类型变化重编译）。
   - **真集群端到端与 `ab integrationtest`**：
     - 本地 patched TiKV + Go TiDB v8.5.8 混合集群验证：`BEGIN; SET @v = 1; PREPARE ...; EXECUTE ... USING @v; DEALLOCATE PREPARE ...; COMMIT;`、慢日志 `QueryString`/`Prepared`/`Plan_from_cache`、并发 DDL 触发文本 `PREPARE` SIEVE-miss 重试、以及 `PREPARE s FROM 'INSERT ...'` 干净返回 `1235` 无 `"VS1 router bug"` 错误日志；
     - 运行 `ab integrationtest` 对比 `planner/core/tests/prepare/prepare` 及全部 27 个含 `ExecuteStmt#N` 的集成测试文件，在 PR 正文报告实测 `unsupported → match` 与 `b_set_rejected → match` 增量（验收门槛见 `tasks.md`）。

---

## 5. 已知行为说明与宪章第九条核对

1. **同名重复 `PREPARE` 泄漏旧语句 ID 并在达到 `max_prepared_stmt_count` 时触发 `1461` / `1105`（`dulao5/tidb-rs#934`，`upstream-pitfall` + `go-bug-kept`）**：
   - **根因（语句泄漏）**：Go `pkg/executor/prepared.go:149-163` 在重复 `PREPARE s1` 时分配新 ID 并直接覆盖 `PreparedStmtNameToID["s1"] = id`，**从未将旧 ID 从 `PreparedStmts` 中删除**（Go 中唯一删除者是 `prepared.go:207-226` 的 `DeallocateExec.Next`）。因此每次同名重 `PREPARE` 都会永久泄漏一条预处理语句（及其计划缓存项）直至会话关闭，且每个泄漏条目都计入 `max_prepared_stmt_count`（`pkg/sessionctx/variable/session.go:2798-2810`）。这正是实机探针中仅使用 3 个语句名就触发 `1461` 的根因（MySQL 会隐式释放同名旧语句并成功）。
   - **衍生症状（`1105`）**：因 `PrepareExec.Next` 在调用 `AddPreparedStmt` 之前就覆盖了 `PreparedStmtNameToID[name]`，当 `AddPreparedStmt` 报 `1461` 拒绝新 ID 后，映射表指向不存在的新 ID，后续 `DEALLOCATE PREPARE <name>` 在 `prepared.go:211-215` 报 `1105: invalid PlanCacheStmt type`。
   - 依宪章第一条与第九条 3（资源计数与泄漏行为保持 Go 对等），`crates/executor/src/prepared.rs:151-163` 与 `DeallocateExec.Next` 维持 Go v8.5.8 L1 对齐，已登记 `dulao5/tidb-rs#934`（`go-bug-kept`）并在 §4.2 增加连续 `N` 次同名 `PREPARE` 计数/报错回归向量。
2. **`SET <sysvar> = @uservar`（全套件 10 处）**：
   - 因系统变量 `SET` 仍由路由器送往原型并同步，而原型不支持读取新栈用户变量，这 10 处语句在 `B2` 阶段继续由原型返回 `1235`（符合宪章第五条），待后续系统变量 `SetExecutor.setSysVariable` 迁入新栈后自然解决。
3. **`SET @v = (SELECT ...)`（全套件 3 处）与 `#929` 衔接**：
   - `#929`（`EvalSubqueryFirstRow` + 懒加载 read-TS 重试）合入后，`SET @v = (SELECT ...)` 在 `PREPARE1` 中**直接可用**（而非保持 `blocked-by:D09.6`）：通过将 `Stmt::Set` 纳入 `stmt_has_subquery` 并走同一编译重试循环，保证子查询正确读取语句/事务快照；仅当子查询体内自身含 `@a := ...` 时由路由器拦截（§1.6）。
4. **只读节点 DML `PREPARE`（`INSERT` / `REPLACE` / `UPDATE` / `DELETE`）将表/列与写权限校验延迟至 `EXECUTE`（`dulao5/tidb-rs#978`、`dulao5/tidb-rs#979`、`R66`）**：
   - 为使启动阶段预先 `COM_STMT_PREPARE` 全量语句的基准/驱动（例如 `tiup bench tpcc --weight 0,0,50,0,50`）能对只读节点正常建连并运行只读事务，只读节点在 `COM_STMT_PREPARE`、文本协议 `PREPARE` 与 `SET SESSION_STATES` 会话状态恢复中接受已通过完整 Go 语法解析的 `INSERT` / `REPLACE` / `UPDATE` / `DELETE` 语句作为活动预处理语句，返回与 Go v8.5.8 一致的线协议元数据（`column_count = 0`，`param_count` 取自语法解析器 `param_markers` 且按 `u16::MAX` 校验 `ErrPsManyParam`），并在 `EXECUTE` 阶段拒绝执行（只读事务内返回 Go 的 `1792`，事务外返回 `1235`）。
   - **与 Go v8.5.8 的已知错误行为差异（`R66`）**：由于只读节点尚未移植 DML AST 及 `Preprocess` / `buildInsert` / `buildUpdate` / `buildDelete`（范围 `X`），若语法合法的 DML 在 `PREPARE` 或 `SET SESSION_STATES` 恢复时引用了不存在的表/列或缺少写权限，不会像 Go 那样在准备/恢复阶段报 `1146` / `1054` / `1142`，而是延迟到 `EXECUTE` 阶段返回 `1235`（或只读事务内 `1792`）。已登记为偏离裁定 `R66`（`docs/testing/rulings.toml`，`plane = "error"`），跟踪项见 `dulao5/tidb-rs#979`；同处代码注释见 `crates/planner/src/core/plan_cache_utils.rs::generate_plan_cache_stmt_with_ast_bytes`。
   - **对照（`SELECT ... FOR UPDATE` / `FOR SHARE`）**：加锁读的 `PREPARE` 通过已移植的 `LogicalLock` / `buildSelectLock`（`D09.14`）走完整 Go 预处理与逻辑计划构建，表/列/权限与列元数据与 Go v8.5.8 完全一致，仅在 `EXECUTE` 时返回 `1235`（或只读事务内 `1792`）。
5. **宪章第九条核对**：
   - 上述第 4 项（`dulao5/tidb-rs#979`，`docs/testing/rulings.toml` `R66`）属于错误行为偏离（Go 在 `PREPARE` / `SET SESSION_STATES` 报 `1146`/`1054`/`1142`，`tidb-rs` 延迟至 `EXECUTE` 报 `1235`/`1792`），已获负责人批准（2026-12-09，Raft card `29d9f2f6`，`"Yes, record as a ruling"`），并登记为偏离裁定 `R66`。除此之外无其他需要负责人决定的事项。

---

## 所用 ID 定义

- **B2**：两周计划中的文本协议 `PREPARE ... FROM` / `EXECUTE ... USING` 新栈实现项。
- **PREPARE1**：B2 第一垂直切片（用户变量表达式 `GetVar`/`SetVar`、`OptPropSessionVars` 与纯用户变量 `SET @var`）。
- **PREPARE2**：B2 第二垂直切片（文本协议 `PREPARE ... FROM` / `EXECUTE ... USING` / `DEALLOCATE PREPARE`）。
- **D00.1**：跨块接口与可选求值属性（含 `pkg/expression/expropt/sessionvars.go`）。
- **D02.1 / D02.2**：SQL 解析器 AST、`Restore` 与语法动作。
- **D05.2 / D05.3**：会话变量（`UserVars`、`SessionVars`）与会话主流程 / `sessionexpr`。
- **D08.9**：控制流、信息、杂项与用户变量表达式函数（`GetVar` / `SetVar`）。
- **D09.0 / D09.2 / D09.6 / D09.16**：规划器预处理、表达式重写、子查询求值、非关系语句计划构建（`SET`/`PREPARE`/`EXECUTE`/`DEALLOCATE`）。
- **D10.1**：通用计划节点与辅助函数（`common_plans.go`）。
- **D12.0 / D12.12**：执行器核心框架与杂项/只读语句执行器（`SetExecutor`、`PrepareExec`、`DeallocateExec`）。
- **D13.1 / A3**：预处理计划缓存与实例级计划缓存架构例外（`specs/exceptions/A3-plan-cache/spec.md`）。
- **L1**：逐行等价移植等级（与 Go 源码语义和错误码完全对齐）。
- **N1 / N2 / N13**：计划树表示、执行器与会话分离、共享元数据只读架构例外。
- **VS1 / VS1-15 / VS1-22**：第一条垂直切片及其预处理计划缓存、表达式重写子项。
- **X**：只读节点范围外（写路径 DML、DDL、ANALYZE 等由 Go TiDB 承担）。
