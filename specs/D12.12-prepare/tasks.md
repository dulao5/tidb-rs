# D12.12 文本协议 `PREPARE` / `EXECUTE ... USING` / `DEALLOCATE` 与用户变量：tasks

状态截至 2026-12-08：[spec.md](spec.md) 评审中（仅 spec PR，待 Lucky 确认切片与设计后开工实现）。

**通用完成条件**：本切片范围内函数 `converge.py` 100%；边界桩在 tracker `data/stubs.tsv` 登记，桩棘轮按 crate 规则更新；govec 向量在 arm64 与 amd64（来自 tracker CI）均 0 diff；CI 全绿；PR 正文写明本切片语句数增量（`unsupported → match` / `b_set_rejected → match`）、`PoC replaced:`、`External contract`、引用 Go 文件与文末 ID 定义；由 Lucky 评审、Maya 合并。

| # | 任务 | 块 | integrationtest 语句数 | Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---:|---|---|---|---|
| PREPARE1 | 用户变量表达式与纯用户变量 `SET @var`：`OptPropSessionVars`（`N2` 窄接口去桩，覆盖规划期与求值期）、49 个 `D08.9` `GetVar`/`SetVar`（标量 + 向量化）、`rewriteUserVariable`（去桩）、`PlanBuilder.buildSet` + `common_plans::Set` + `SetExecutor`、`Stmt::Set` AST walker 与 `#929` `stmt_has_subquery` / 重试循环接入、路由器放行（子查询体内保持拦截 `@a := ...`、`@@tidb_current_ts` 限 `is_system`） | D00.1、D05.3、D08.9、D09.2、D09.16、D12.12 | 33（`SELECT @var` / 8 文件）+ 336（纯用户变量 `SET @var`，含 3 条右侧标量子查询） | 826（分块跟踪 52 函数 804 行 + `D00.1` 4 函数 22 行；`D05.2` `SetStringUserVar` 已移植不重复计入） | `#929`（`EvalSubqueryFirstRow`） | none（原型对 `@var` 与 `SET @var` 均返回 `1235`；`SET <sysvar>` 保持走原型同步） | `D08.9`(49) + `D09.16`(1) + `D12.12`(2) 共 52 个分块函数 + `D00.1`(4) `converge` 100%；桩棘轮净减 1（`session` `-1`、`planner` `0`、`executor` `0`）；govec `expr`/`rewrite`/`basicexec`（或 `prepare`）arm64/amd64 0 diff；`#929` 子查询内 `SetVar` 守卫测试全绿；`fallback` 下 `SELECT @a := @a + 1 ...` 与 `SET @a = 1, @b = <blocked>` 阻断后 `@a` 回滚不变；真集群 RR 事务下 `SET @v = (SELECT COUNT(*) FROM t)` 读取事务快照；实跑 `ab integrationtest` 目标：`planner/core/tests/prepare/prepare`（预期 `b_set_rejected` 由 135 大幅下降至接近 0）及 8 个含 `user variables` 文件（预期 `unsupported → match` 增量 ≈ 33，扣除依赖未移植语法/函数的行并在 PR 报告实测数字） | 未开始 |
| PREPARE2 | 文本协议 `PREPARE ... FROM` / `EXECUTE ... USING` / `DEALLOCATE PREPARE`：`PrepareStmt`/`DeallocateStmt` 语法与 `Restore`、`PlanBuilder.{buildPrepare,buildExecute}`、`isGetVarBinaryLiteral`、`SetParameterValuesIntoSCtx`/`parseParamTypes`/`GeneratePlanCacheStmtWithAST`、`PrepareExec` `Executor` 接入、`DeallocateExec`（立即移除）、`handle_no_delay` 悲观事务与 `QueryString`、`load_stmt_tables` 预热与 SIEVE/read-TS 重试、路由器放行 | D02.1、D02.2、D09.16、D10.1、D12.12、D13.1 | 679（`ExecuteStmt#N` / 27 文件）+ 299 `PREPARE` + 15 `DEALLOCATE` | 115（分块跟踪 6 函数 94 行 + `D02.1` 2 函数 21 行，另含 3 条语法动作与 `D13.1`/`D12.12` 升级；不移植无生产调用方的 `ExecuteExec.{Next,Build}`/`buildExecute`） | PREPARE1 | none（原型对 `PREPARE`/`EXECUTE`/`DEALLOCATE` 均返回 `1235`） | `D09.16`(2) + `D10.1`(1) + `D12.12`(3) 共 6 个分块函数 + `D02.1`(2) `converge` 100%；桩棘轮净减 4（`planner` `-2`、`executor` `-2`；含 `get_stmt_label` 去重共净减 8）；govec `parser`/`prepare`/`plancache` arm64/amd64 0 diff（含连续 `N` 次同名 `PREPARE` 泄漏计数与 `1461`/`1105` `#934` 向量）；本地 patched TiKV 混合集群端到端验证通过；实跑 `ab integrationtest` 目标：`planner/core/tests/prepare/prepare`（预期 `unsupported` 131 大部分转为 `match`）及全部 27 个含 `ExecuteStmt#N` 文件（预期 679 条中剔除内层含未移植语句/DML 后全部 `unsupported → match`，在 PR 正文逐文件报告实测前后对照） | 未开始 |

---

## 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)。
