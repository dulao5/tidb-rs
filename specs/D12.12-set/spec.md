# D12.12 系统变量 `SET` 与其余简单语句移出原型（新栈）：spec

状态：待评审（2026-12-18，仅 spec PR；评审通过后再起 SET1 实现 PR）。2026-12-18 补入维护者决定（§7）：`SET GLOBAL` 维持不支持、SET3 暂不做；反向同步钩子按规则 13 允许。基线：Go TiDB v8.5.8（`8b857efa2`）。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)（第一条 Go v8.5.8 是规格、第四条 3 边界桩、第五条 不支持就报错、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 3 边界桩、11 生产调用方、13 原型冻结、15 WIP 上限、20 spec 由谁写）、[D12.12-prepare spec](../D12.12-prepare/spec.md)（用户变量 `SET @var` 已在新栈，PREPARE1）、[D05.1 spec](../D05.1-sysvar/spec.md)、[D05.2 spec](../D05.2-sessionvars/spec.md)、[D06.5 spec](../D06.5-domain/spec.md) §8（集群全局变量缓存）、[VS1 计划](../VS1-vertical-slice/plan.md) §4.1（原型与新会话的状态同步）。任务表：[tasks.md](tasks.md)。

---

## 0. 结论先行

1. **现状**：用户变量 `SET @var` 已在新栈（PREPARE1）。系统变量 `SET x = ...` / `SET @@session.x` / `SET NAMES` / `SET CHARACTER SET` / `SET GLOBAL` / `SET TRANSACTION` 全部走 **原型执行 + 路由器同步**（`crates/poc/session/src/router/sync.rs`）：原型校验并写入它自己的 `SessionVars`，路由器再把值写进新会话。原型只接受 60 个"它能照办或与结果无关"的变量（`SYNCED_SYSVARS`）和 noop 变量，其余一律 `1235`。
2. **可达性（已核对，"先确认 SQL 能到新栈再移植"）**：
   - 路由器 `set_precheck`（`router/precheck.rs:315`）对任何 `is_system` / `SET NAMES` / `SET CHARSET` 返回 `Reason::Kind`，**在 `fallback` 与 `strict` 两种模式下都交给原型执行**（`Reason::Kind` 不是 `Blocked`，`strict` 也不拦）。
   - `COM_SHADOW_EXEC` **到不了**：`crates/server/src/conn.rs:2735` 对非读语句直接返回 `shadow:unsupported`（实测 `SET div_precision_increment = 7` 得到 `non-read statement is not allowed in COM_SHADOW_EXEC`）。
   - 文本/二进制 `PREPARE 'SET @@x = ?'` 经 `check_prepared_inner_stmt` 同样走 `set_precheck`，也到不了。
   - **结论**：只移植 `SetExecutor.setSysVariable` 而不改路由器，新代码没有生产调用方（规则 11）。所以 SET1 必须同时包含**路由器放行与新→原型反向同步**，这属于跨模块的架构决定，先过 spec。
3. **规模（Go v8.5.8 `tests/integrationtest/t/` 246 个文件普查）**：

   | 形态 | 语句 | 文件 | 今天的去向 |
   |---|---:|---:|---|
   | 会话级 `SET x`（变量在 `SYNCED_SYSVARS` 或 noop） | 1226 | 112 | 原型执行 + 同步，成功 |
   | 会话级 `SET x`（其他变量，约 130 个，如 `tidb_cost_model_version`、`tidb_enable_non_prepared_plan_cache`、`tidb_max_chunk_size`） | 1390 | 134 | 原型 `1235`（`b_set_rejected`） |
   | `SET GLOBAL` / `@@global.` | 373 | 42 | 原型：11 个实例级变量执行 hook，其余 `1235` |
   | `SET NAMES` / `SET CHARACTER SET` | 69 | 15 | 原型执行 + 同步（原型只认部分字符集） |
   | `SET [SESSION] TRANSACTION ...` | 19 | 2 | 原型 |
   | `tidb_snapshot` / `tx_read_ts` | 2 | 1 | 原型 `1235` |
   | `SET PASSWORD` / `ROLE` / `DEFAULT ROLE` / `RESOURCE GROUP` / `CONFIG` | 约 50 | 10 | 语法占位（`ph(...)`），写路径/ACL |

   tracker 最近一次 integrationtest 汇总（`data/rs_run.tsv`，2026-10-30，用户变量 SET 移植之前）记 `b_set_rejected` **2599** 条 / 141 个文件；其中用户变量部分已由 PREPARE1 消除，剩余主体就是上表第二行的 1390 条。被拒的 `SET` 还会让同文件后续读语句在 B 侧以错误的会话设置执行，形成连带的 `mismatch`/`unsupported`。
4. **切片**（每片非测试代码 ≤ 约 1k 行，见 §4）：SET1 会话级 SET 走新栈（原型能照办的变量 + `SET NAMES/CHARSET` + `SET TRANSACTION`）→ SET2 其余会话级变量 + 原型回退护栏 → SET3 `SET GLOBAL` → 删除原型 SET 与正向同步。`tidb_snapshot`、`tx_read_ts`、`tidb_read_staleness`、`tidb_enable_external_ts_read` 归 stale-read 切片（D05.4 staleread spec SR4–SR6），本 spec 只留接口。
5. **需要负责人决定的事项**：无。`SET GLOBAL` 持久化变量维持负责人 #58 的决定（不支持，tidb-rs 不写 `mysql.global_variables`），SET3 暂不做（维护者 2026-12-18，见 §7）。

---

## 1. Go v8.5.8 函数清单

| Go 函数 | 位置 | 内容 | tidb-rs 现状 |
|---|---|---|---|
| `PlanBuilder.buildSet` | `pkg/planner/core/planbuilder.go:736` | 每个赋值：`IsGlobal` 时加 `SYSTEM_VARIABLES_ADMIN` visitInfo；SEM 下隐藏变量加 `RESTRICTED_VARIABLES_ADMIN`；无表名的列名转字符串常量；`b.rewrite`；子查询求首行；`ExtendValue`（`SET NAMES ... COLLATE`） | 已移植（PREPARE1），但系统变量和 `SET NAMES/CHARSET` 返回 `blocked("D12.12")`（`planbuilder.rs:563`） |
| `executorBuilder.buildSet` | `pkg/executor/builder.go:985` | 构造 `SetExecutor` | 已移植 |
| `SetExecutor.Next` | `pkg/executor/set.go:55` | 按顺序处理：`SET NAMES/CHARSET` → `setCharset`；用户变量；系统变量 → `setSysVariable`；遇错即返回，之前的赋值保留 | 只移植了用户变量分支（`crates/executor/src/set.rs`） |
| `SetExecutor.setSysVariable` | `set.go:112-255` | 未知变量 `1193`（已删除变量静默接受）；`RequireDynamicPrivileges`；noop 警告 `ErrSettingNoopVariable`；旧式实例作用域（`tidb_enable_legacy_instance_scope`）转 GLOBAL 并警告 `ErrInstanceScope`；**GLOBAL 分支**：`getVarValue` → `GlobalVarsAccessor.SetGlobalSysVar` → 审计插件 `OnGlobalVariableEvent` → `log.Info("set global var")` → `tidb_service_scope` 写 disttask 元数据；**会话分支**：`getVarValue` → 事务内 `tx_isolation_one_shot` / `tx_read_ts` / staleness 事务内 `tidb_snapshot` 报 `1568` → `SetSystemVar` → 新快照 ts 时 `ValidateSnapshotReadTS` + `gcutil.ValidateSnapshot`（失败回滚旧 ts）→ `loadSnapshotInfoSchemaIfNeeded` → `log.Debug("set session var")` | 未移植 |
| `SetExecutor.setCharset` | `set.go:257-302` | 无 collation 时取 `default_collation_for_utf8mb4` 或字符集默认 collation；有 collation 时校验字符集匹配（`1253`）；`SET NAMES` 写 `SetNamesVariables` + `collation_connection`；`SET CHARSET` 写 `SetCharsetVariables`，连接字符集/排序规则取**全局** `character_set_database` / `collation_database` | 未移植（原型有手写胶水 `router/sync.rs`） |
| `SetExecutor.getVarValue` | `set.go:304-329` | `DEFAULT`：GLOBAL 取 `GlobalSystemVariableInitialValue`，会话取 `GetGlobalSystemVar`；否则求值、`NULL` → `""`、`Datum.ToString()` | 未移植（原型 `sync::value_text` 只处理字面量） |
| `SetExecutor.loadSnapshotInfoSchemaIfNeeded` / `loadSnapshotInfoSchemaIfNeeded` | `set.go:331-355` | `tidb_snapshot` / `tx_read_ts` 时加载快照 InfoSchema | 未移植，归 stale-read |
| `variable.SetNamesVariables` / `SetCharsetVariables` | `pkg/sessionctx/variable/sysvar.go:3775,3782` | 变量名列表 | 未移植（原型有副本） |
| `session.SetGlobalSysVar` | `pkg/session/session.go:1336` | 校验 → `SetGlobalFromHook` → 实例作用域直接返回 → `NotifyGlobalConfigChange` → `replaceGlobalVariablesTableValue` | tidb-rs 胶水 `SessionVars::set_global_sys_var`（`sessionctx/src/variable/session.rs:841`）：实例作用域执行 hook，其余返回 `1235`（负责人 #58 选项 (a)） |
| `session.replaceGlobalVariablesTableValue` | `session.go:1285` | 内部 SQL `REPLACE INTO mysql.global_variables` → `Domain.NotifyUpdateSysVarCache(true)` | 未移植（写路径） |
| `Domain.NotifyUpdateSysVarCache` | `pkg/domain/domain.go:3065` | 在 etcd `/tidb/sysvars` 写空值通知其他节点，并同步重建本地缓存 | tidb-rs 只**订阅**该键（`crates/poc/domain/src/sysvar_loader.rs`），不写 |
| `PlanBuilder.buildSimple` | `planbuilder.go:3848` | `USE` 已在新栈（VS2-09）；`FLUSH`（3852）、`GRANT`/ACL（3869）、`BRIE`（3878）等 | 其余为 `blocked("D12.12", "the Simple plan of this statement")` |

`SessionVars.SetSystemVar`、`SysVar.Validate`、全部 `SetSession` hook（D05.2，tracker `data/sysvar_hooks.tsv` 444 行全部归 D05.2 且无未移植桩）、`GetGlobalSystemVar`（读集群 `mysql.global_variables` 缓存，D06.5 §8）、`GlobalSystemVariableInitialValue`、`removed.IsRemovedSysVar` 都已在新栈，SET1 只需移植上表 `set.go` 的四个函数和两个名单。

## 2. 原型 + 同步现在怎么做

1. 路由器第 0 步：新会话尚未载入集群全局变量（`globals_ready`）前，语句全部留在原型。
2. `SET` 到原型：`PocState::set`（`crates/poc/session/src/lib.rs:1976`）逐个赋值 `check_set` → `write_vars`，写进原型自己的 `default_vars: SessionVars`，并单独维护 `charset` / `collation` / `results_charset` 与 `session_values`（重载全局变量后重放）。原型拒绝它不能照办的变量（`1235 setting system variable 'x'`），拒绝 `PAD_CHAR_TO_FULL_LENGTH`，`SET GLOBAL` 只放行 11 个实例级变量（`supports_global_instance_set`）。
3. 路由器 `run_poc_stmt` 之后 `sync::sync_set`：对已执行的赋值，把原型的结果写进新会话（`SessionVars::set_system_var`）。新会话拒绝原型接受的值时记为 **diverged**，之后语句留在原型直到再次 `SET` 拉齐；`DEFAULT` 在全局变量未载入时记 `pending_defaults`。
4. `USE` 的方向已经反过来：新栈执行，`sync_new_db_to_poc` 把库名写回原型（`router/mod.rs:1231`）。这正是本 spec 要给系统变量照搬的模式。

## 3. 设计（SET1 / SET2）

### 3.1 新栈执行器与计划（移植部分）

- `SetExecutor.Next` 补全 `SET NAMES/CHARSET` 与系统变量分支（L1）；`setSysVariable` 会话分支、`setCharset`、`getVarValue` 按 Go 移植。`RequireDynamicPrivileges` 只有扩展注册的变量才有，tidb-rs 不注册扩展变量，标 L2 说明。SEM 不在本节点启用（与 `rewriteSystemVariable` 已有的 L2 一致）。
- `PlanBuilder.buildSet` 在计划期（执行器打开之前）对下列赋值返回 `blocked("D12.12", ...)`，保证语句在 `fallback` 下回原型、在 `strict` 下返回 `1235`，且不会"执行到一半再被拦"：
  1. `SET GLOBAL` 与旧式实例作用域（`tidb_enable_legacy_instance_scope = ON` 时对实例作用域变量的非 GLOBAL `SET`，Go 在 `set.go:139-144` 把它改为 GLOBAL）——SET3 之前；
  2. stale-read 四个变量：`tidb_snapshot`、`tx_read_ts`（含 `SET TRANSACTION READ ONLY AS OF`）、`tidb_read_staleness`、`tidb_enable_external_ts_read`——归 stale-read 切片（见 §5.4）。
  这一判断放在一个函数 `set_stmt_unported(vars, assignment)` 里，路由器的 `set_precheck` 也调用同一个函数，规划器与路由器不会各写一份名单。
- 单条 `SET` 中只要有一个赋值被拒，整条语句在打开执行器前被拒，不会出现"新栈执行了前半、原型执行后半"。

### 3.2 路由器放行与新→原型反向同步（SET1 的生产调用路径）

1. `set_precheck`：系统变量赋值不再一律 `Reason::Kind`；`set_stmt_unported` 为 `None` 且（SET1）变量属于原型能照办的集合（`sync::is_synced`：`SYNCED_SYSVARS` 或 noop）、或是 `SET NAMES` / `SET CHARSET` / `SET TRANSACTION` 时放行到新栈。
2. 新栈执行成功（或执行了前 k 个赋值后出错——Go 保留已执行的赋值）后，路由器把新会话中**这些变量的结果值**写回原型：新增 `PocEngine::set_session_values_from_new(values, charset, collation, results_charset)`，原型实现为对 `default_vars` 调 `SetSystemVarWithoutValidation`、更新 `charset` / `collation` / `results_charset` 并记 `session_values`（与 `set_db_from_new` 同一类"移除原型部件的代码"，符合规则 13）。新会话是唯一的事实来源，`diverged` 对这些变量不再产生。
3. `SET autocommit = 1` 结束事务、`SET TRANSACTION` 的一次性隔离级别：新会话自身的 `finish_stmt` / `auto_commit_after_stmt` 已移植；路由器沿用 `finish_new` 把一次性隔离级别交给原型（已有）。
4. 测试：路由器现有约 75 个发送系统变量 `SET` 的单测需要逐个改期望（引擎从 `poc` 变 `new`），这是 SET1 的主要工作量之一。

### 3.3 其余会话变量与原型回退护栏（SET2）

放行全部会话变量后，新会话可以持有原型不能照办的设置（如 `tidb_cost_model_version = 1`、`tidb_max_chunk_size = 32`）。之后若某条语句回退到原型，原型会**忽略**这些设置执行——这是一个结果正确性风险。SET2 引入"原型不适格"集合：新栈成功设置了一个不在 `is_synced` 中的变量、且值不等于该会话的全局值时，把变量记入集合；集合非空时，任何回退到原型的语句（`Reason::Kind` / `Reason::Ast` / `Blocked` 回退）改为返回 `1235 blocked-by:D12.12`（"会话设置了原型无法照办的变量 x"）。变量被 `SET x = DEFAULT` 或回到全局值时移出集合。这与 diverged（新会话缺值 → 留在原型）方向相反，可以共用一处判断。

## 4. 切片

| 切片 | 范围 | 非测试代码估计 | 解锁 integrationtest 语句（估计） | 替换的原型部件 |
|---|---|---:|---|---|
| SET1 | §3.1 全部移植 + §3.2 路由器放行（原型能照办的变量、`SET NAMES/CHARSET`、`SET TRANSACTION`）+ 反向同步 | 约 600（执行器约 220、规划器约 60、路由器与原型反向同步约 300） | 1226 + 69 + 19 条语句改由新栈执行（今天已经成功，结果不变）；计数上 strict 模式下这 1300 余条语句从"原型执行"变为"新栈执行" | 原型 `SET` 对这些变量的执行与 `sync::sync_set` 中对应分支（SET2 后可整体删除） |
| SET2 | 其余会话变量放行 + §3.3 回退护栏 | 约 300 | 1390 条 `b_set_rejected` → 成功；134 个文件中后续读语句不再以错误会话设置执行（连带的 mismatch 实测后在 PR 报告） | 原型 `check_set` 的会话变量分支与 `diverged` / `pending_defaults`（删除） |
| SET3（暂不做） | `SET GLOBAL`：持久化变量维持 #58 不支持；实例作用域变量何时移出原型另行排期 | — | — | 在 SET3 之前原型保留 `SET GLOBAL` 分支（`supports_global_instance_set`） |
| stale-read（不在本 spec） | `tidb_snapshot`、`tx_read_ts`、`tidb_read_staleness`、`tidb_enable_external_ts_read` | — | 由 D05.4 staleread spec SR4–SR6 负责 | — |

**其余简单语句（`buildSimple` 桩）**：`USE` 已在新栈。`GRANT`/`REVOKE`/`CREATE|DROP|ALTER|RENAME USER`/`CREATE|DROP ROLE`/`SET PASSWORD`/`SET [DEFAULT] ROLE`（合计约 990 条）、`FLUSH`（8 条，多为 `FLUSH PRIVILEGES` / 统计信息）、`BRIE`、`LOCK/UNLOCK TABLES` 都是写路径或集群级动作，在只读阶段属于**阶段延后**（规则 15），不放进本 spec 的切片；`buildSimple` 桩保持并把说明改为"写路径 / ACL，阶段延后"。`SET ROLE` 改变本会话的活动角色、是读路径可达的，但依赖权限模块 D04.1 的角色图，单独登记到 D04.1。执行器的系统会话池 `get_sys_session` / `release_sys_session` 的 Go 调用方是 `SHOW` / `ADMIN` / `GRANT` / infoschema，与 `SET` 无关（Go 的 `SET GLOBAL` 走 `session.SetGlobalSysVar` 自己的内部 SQL），归 SHOW 与 infoschema 读取器的后续切片，本 spec 不处理。

## 5. 风险

1. **`SET GLOBAL` 是写路径，且是集群级效果**。Go 的做法：`SetGlobalSysVar` 先校验、执行 `SetGlobal` hook（改本进程的全局原子量），实例作用域变量到此为止（不持久化、只影响本节点）；其余变量执行内部事务 `REPLACE INTO mysql.global_variables`，再在 etcd 键 `/tidb/sysvars` 写一个空值，所有 TiDB 节点（包括 tidb-rs，`sysvar_loader` 已订阅）收到后重建 sysvar 缓存，带 `GlobalConfigName` 的变量还经 `NotifyGlobalConfigChange` 推给 TiKV/PD 全局配置。因此在混合集群中：
   - 只要 tidb-rs **不写**（今天的做法，选项 a），Go 节点上的 `SET GLOBAL` 照常写表 + 通知，tidb-rs 读到同一份值，两边一致；tidb-rs 上的 `SET GLOBAL` 持久化变量返回 `1235`，用户需在 Go 节点执行。
   - 若 tidb-rs 也写（选项 b），必须逐字复现 Go 的内部 SQL、事务来源标签（`InternalTxnSysVar`）、etcd 通知与 `GlobalConfigName` 推送，否则其他 Go 节点收不到更新、值在节点间分叉；这还需要写事务能力（D02.2 写路径未开），超出只读阶段。
   - 实例作用域变量（`tidb_general_log` 等）在 Go 中本来就只影响本节点，tidb-rs 执行 hook 不影响 Go 节点，一致性无问题；但只有 hook 的效果被 tidb-rs 实际消费的变量才能接受（原型已按此列 11 个），否则是"接受后静默忽略"，违反宪章第五条。
2. **原型回退忽略会话设置**（§3.3）：SET2 之前，只放行原型能照办的变量，避免这一风险；SET2 必须带护栏才能放行其余变量。
3. **反向同步遗漏**：原型读 `charset` / `collation` / `results_charset` 三个独立字段和 `default_vars`；SET1 的反向同步必须覆盖二者，并在 `COM_RESET_CONNECTION` / 全局变量重载（`session_values` 重放）后仍一致。SET1 的测试逐项比较两侧值。
4. **stale-read 四个变量**（协调人 2026-12-18 要求）：`tidb_snapshot`、`tidb_read_staleness`、`tx_read_ts`、`tidb_enable_external_ts_read` 的会话 `SET` 属于 stale-read spec（PR #1219，`specs/D05.4-sessiontxn/staleread-spec.md` SR4–SR6）。本 spec 不实现它们的语义，但：
   - 预留的接口就是 `set_stmt_unported`：stale-read 切片只需从该函数的名单中删掉对应变量（并补上 `set.go:198-247` 的快照校验与 `loadSnapshotInfoSchemaIfNeeded`），路由器与规划器自动放行，不需要再改路由；
   - 在那之前，这四个变量的 `SET` 在新栈计划期返回 `blocked("D12.12")`：`strict` 下得到与今天原型相同的 `1235`，`fallback` 下回原型、由原型返回 `1235`（`tidb_snapshot` / `tidb_read_staleness` / `tx_read_ts` 在原型的 `FENCED_SYSVARS` 中，`tidb_enable_external_ts_read` 不在 `SYNCED_SYSVARS` 中，同样 `1235`），**不会被静默接受**。SET1 的测试逐个断言这一点（含 `SET TRANSACTION READ ONLY AS OF`）。
5. **`SET NAMES` 字符集**：原型只接受部分字符集（`prototype_charset`）；新栈接受 Go 的全部字符集。SET1 放行 `SET NAMES` 后，若回退到原型的语句遇到原型不支持的连接字符集，原型须拒绝而不是按 utf8 处理——SET1 对反向同步后原型不支持的字符集同样记入 §3.3 的"原型不适格"集合（这一小部分护栏提前到 SET1）。

## 6. 已知差异

1. 系统变量的值在 D05 移植中是 `String`（UTF-8）。`SET x = 0xFF...` 这类含非法 UTF-8 字节的值，`getVarValue` 转成文本时非法字节变为 U+FFFD（Go 保留原字节）。只影响错误信息里回显的值（如 `1231 Variable 'x' can't be set to the value of '...'`），不影响任何能成功设置的值（所有系统变量的合法值都是 ASCII）。对应 Go `set.go:318-328`。

## 7. 决定

### 7.1 需要负责人决定

无。原先列出的 `SET GLOBAL` 持久化变量问题已有负责人决定 #58（只读阶段不支持），维护者 2026-12-18 确认沿用，见 §7.2。

### 7.2 维护者已定

- （2026-12-18）`SET GLOBAL` 维持负责人 #58 的决定：持久化变量返回 `1235`，tidb-rs **不写** `mysql.global_variables`、不写 etcd `/tidb/sysvars`；SET3 暂不在范围内。混合集群中全局变量只由 Go 节点写，tidb-rs 经 `sysvar_loader` 读取，两侧一致（§5.1 选项 a）。
- （2026-12-18）§3.2 的新→原型反向同步钩子（`PocEngine` 新方法与原型侧实现）按规则 13 允许：它是"移除原型职责的代码"（原型不再执行会话级 `SET`，只接收结果），与 `USE` 的 `set_db_from_new` 同一模式。
- SET1 中 `SET` 部分失败的处理：Go `SetExecutor.Next` 遇错即返回、之前的赋值保留（`set.go:55-110`）；新栈照此执行，路由器把新会话中**所有**被该语句触及的变量（无论成功与否）的当前值回写原型，两侧不会分叉。
- 切片 SET1→SET2→SET3 的顺序与范围；stale-read 四个变量归 D05.4 staleread spec。
- 计划期边界函数 `set_stmt_unported` 由规划器与路由器共用。
- 新会话是会话变量的唯一事实来源，原型只接收反向同步；原型的 `SET` 执行代码在 SET2 后删除会话分支，SET3 后整体删除。
- `buildSimple` 中 ACL / FLUSH / BRIE / LOCK TABLES 记为阶段延后；系统会话池归 SHOW / infoschema 切片。
- govec：在 tracker `basicexec` 领域新增 `set_sys_var` op（输入 SQL 序列，输出每条的错误、警告与指定系统变量的会话值），覆盖 `setSysVariable` / `setCharset` / `getVarValue`，并把这三个函数从该领域的豁免表移出。

---

## 所用 ID 定义

- D12.12：执行器中"其余语句"（SHOW、SET、PREPARE、简单语句等）的块。
- D05.1 / D05.2：系统变量定义与校验 / 会话变量与 `SetSession` hook。
- D05.4：会话事务（含 stale read）。
- D06.5：domain（含集群全局变量缓存）。
- D04.1：权限。
- D02.2：写路径 DML/DDL 语法与执行。
- PREPARE1：用户变量与 `SET @var` 移植切片（`specs/D12.12-prepare`）。
- VS2-09：新栈事务语句与 `USE` 切片。
- SET1 / SET2 / SET3：本 spec 的切片。
- SR4–SR6：stale-read spec 的切片。
- #58：负责人关于 `SET GLOBAL` 只读阶段"不支持"的决定。
