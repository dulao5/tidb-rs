# D12.12 系统变量 `SET` 与其余简单语句：tasks

状态截至 2026-12-18：[spec.md](spec.md) 评审中（仅 spec PR；评审通过后起 SET1 实现 PR）。

**通用完成条件**：本切片函数 `converge.py` 100%；边界桩在 tracker `data/stubs.tsv` 登记，桩棘轮不升；govec `basicexec` `set_sys_var` 在 arm64 与 amd64（tracker CI 产物）均 0 diff；CI 全绿；PR 正文写 `PoC replaced:`、`External contract`、语句数增量与文末 ID 定义；维护者用 `tools/ab` 做端到端对照后合并。

| # | 任务 | 块 | integrationtest 语句数 | 依赖 | 替换原型 | 完成条件 | 状态 |
|---|---|---|---:|---|---|---|---|
| SET1 | `SetExecutor.Next`（`SET NAMES/CHARSET` 与系统变量分支）、`setSysVariable` 会话分支、`setCharset`、`getVarValue`、`SetNamesVariables`/`SetCharsetVariables`；`PlanBuilder.buildSet` 放行会话变量，`set_stmt_unported` 计划期拒绝 GLOBAL/旧式实例作用域/stale-read 四变量；路由器放行原型能照办的变量、`SET NAMES/CHARSET`、`SET TRANSACTION`；新→原型反向同步 | D12.12、D09.16、D05.1 | 约 1314（今天已由原型执行成功，改由新栈执行） | 本 spec | 原型对这些变量的 `SET` 执行与 `sync_set` 对应分支 | 上述函数 converge 100%；路由器单测改期望；stale-read 四变量在 strict / fallback 均为 `1235`；反向同步后两侧值逐项相等 | 未开始（执行器/规划器草稿已在本地分支 `maya/sysvar-set-impl`） |
| SET2 | 其余会话变量放行；"原型不适格"回退护栏 | D12.12 | 1390（`b_set_rejected` → 成功） | SET1 | 原型 `check_set` 会话分支、`diverged` / `pending_defaults` | 护栏测试：设置原型不能照办的变量后，回退语句返回 `1235` | 未开始 |
| SET3 | `SET GLOBAL`（实例作用域；持久化变量按 spec §7.1 负责人决定） | D12.12、D05.3 | ≤ 373 | SET2、§7.1 | 原型 `SET GLOBAL` 分支；原型 `SET` 整体删除 | 按决定 | 待负责人决定 |

不在本表：stale-read 四变量（D05.4 staleread spec SR4–SR6）；ACL / FLUSH / BRIE / LOCK TABLES（阶段延后）；`SET ROLE`（D04.1）；系统会话池（SHOW / infoschema 切片）。

---

## 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)。
