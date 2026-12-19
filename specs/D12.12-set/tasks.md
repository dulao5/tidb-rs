# D12.12 系统变量 `SET` 与其余简单语句：tasks

状态截至 2026-12-19：[spec.md](spec.md) 已合并（#1220）；SET1 已完成（tidb-rs#1237）；SET2 已完成（`diana/d1212-set2`）；SET3 暂缓。

**通用完成条件**：本切片函数 `converge.py` 100%；边界桩在 tracker `data/stubs.tsv` 登记，桩棘轮不升；govec `basicexec` `set_sys_var` 在 arm64 与 amd64（tracker CI 产物）均 0 diff；CI 全绿；PR 正文写 `PoC replaced:`、`External contract`、语句数增量与文末 ID 定义；维护者用 `tools/ab` 做端到端对照后合并。

| # | 任务 | 块 | integrationtest 语句数 | 依赖 | 替换原型 | 完成条件 | 状态 |
|---|---|---|---:|---|---|---|---|
| SET1 | `SetExecutor.Next`（`SET NAMES/CHARSET` 与系统变量分支）、`setSysVariable` 会话分支、`setCharset`、`getVarValue`、`SetNamesVariables`/`SetCharsetVariables`；`PlanBuilder.buildSet` 放行会话变量，`set_stmt_unported` 计划期拒绝 GLOBAL/旧式实例作用域/stale-read 四变量；路由器放行原型能照办的变量、`SET NAMES/CHARSET`、`SET TRANSACTION`；新→原型反向同步（执行前后快照比较，钩子在 `try_new_core`，覆盖 COM_QUERY / 文本 EXECUTE / COM_STMT_EXECUTE）；原型不适格护栏基础机制与全部原型入口检查点 | D12.12、D09.16、D05.1 | 约 1314（今天已由原型执行成功，改由新栈执行） | 本 spec | 第 0 步通过时原型对这些变量的 `SET` 执行 | 上述函数 converge 100%；路由器单测改期望（单独提交）；stale-read 四变量在 strict / fallback 均为 `1235`；`SET collation_connection`、`SET tx_isolation`、部分失败（查询与预处理两种入口）后两侧值逐项相等；护栏测试 | 完成（tidb-rs#1237、tracker#326：converge 3/3，govec `set_sys_var` 41 条 arm64/amd64 0 diff；另将 `tidb_opt_partial_ordered_index_for_topn` 列入原型能照办的变量） |
| SET2 | 其余会话变量放行；护栏判据扩展为"新会话值 ≠ 编译期默认值"（回退时计算） | D12.12 | 1390（`b_set_rejected` → 成功） | SET1 | 第 0 步通过时原型对其余变量的 `1235`（正向同步、`diverged`、`pending_defaults` 保留） | 护栏测试：设置原型不能照办的变量或全局值非默认时，回退语句返回 `1235` | 完成（`diana/d1212-set2`：放行全部会话变量；护栏动态核对全部非同步、非 noop、可写会话变量，兼容 TiKV bootstrap `GlobalSystemVariableInitialValue` 6 项写路径初始值与 `USE` 同步的 `collation_database`/`character_set_database`；`build_set` 桩拆分为 stale-read `D05.4` 与 `SET GLOBAL`/实例作用域 `X` 并移交 `loadSnapshotInfoSchemaIfNeeded`×2 至 `D05.4`） |
| SET3 | `SET GLOBAL`：持久化变量沿用 #58（不支持）；11 个实例作用域变量在此之前留在原型 + 正向同步 | D12.12 | — | — | — | — | 暂缓 |

不在本表：stale-read 四变量（D05.4 staleread spec SR4–SR6）；ACL / FLUSH / BRIE / LOCK TABLES（阶段延后）；`SET ROLE`（D04.1）；系统会话池（SHOW / infoschema 切片）。

---

## 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)。
