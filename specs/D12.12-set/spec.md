# D12.12 系统变量 `SET` 与其余简单语句移出原型（新栈）：spec

状态：待评审（2026-12-18，仅 spec PR；评审通过后再起 SET1 实现 PR）。2026-12-18 补入维护者决定（§7）与 Lucky 评审意见（§3 反向同步快照比较、钩子位置、护栏机制与检查点、第 0 步下保留正向同步、SET2 护栏判据）。基线：Go TiDB v8.5.8（`8b857efa2`）。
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
4. **切片**（每片非测试代码 ≤ 约 1k 行，见 §4）：SET1 会话级 SET 走新栈（原型能照办的变量 + `SET NAMES/CHARSET` + `SET TRANSACTION`）+ 反向同步 + 原型不适格护栏的基础机制 → SET2 其余会话级变量 + 护栏判据扩展到全部变量。`SET GLOBAL`（SET3）暂不做。正向同步、`diverged`、`pending_defaults` 与原型的 `SET` 执行在第 0 步不通过的状态下仍然需要，**不会删除**（§3.2）。`tidb_snapshot`、`tx_read_ts`、`tidb_read_staleness`、`tidb_enable_external_ts_read` 归 stale-read 切片（D05.4 staleread spec SR4–SR6），本 spec 只留接口。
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

- `SetExecutor.Next` 补全 `SET NAMES/CHARSET` 与系统变量分支（L1）；`setSysVariable` 会话分支、`setCharset`、`getVarValue` 按 Go 移植。`RequireDynamicPrivileges` 只有扩展注册的变量才有，tidb-rs 不注册扩展变量，标 L2 说明。开启安全增强模式（SEM）时，被隐藏的变量需要 `RESTRICTED_VARIABLES_ADMIN`，与 Go 相同（见 [D04.1](../D04.1-privilege/spec.md) §8）。
- 计划期边界函数 `set_stmt_unported(assignment)`（`planbuilder.rs`，规划器与路由器共用同一个函数）对下列赋值返回拒绝理由；规划器据此返回 `blocked("D12.12", ...)`，保证语句在执行器打开之前被拒，不会"执行到一半再被拦"：
  1. `SET GLOBAL`，以及**任何**实例作用域变量的赋值（不看 `tidb_enable_legacy_instance_scope`）。Go 在 `set.go:139-144` 按该开关把非 GLOBAL 的实例作用域赋值改成 GLOBAL；同一条语句若先改开关、再改实例作用域变量，Go 按赋值顺序生效，而路由与计划期只能看到语句之前的开关值。为避免这一顺序问题，凡实例作用域变量一律不放行（它们的 `SET GLOBAL` 也要留在原型，见 §7.2），路由与计划期结论与开关无关；
  2. stale-read 四个变量：`tidb_snapshot`、`tx_read_ts`（含 `SET TRANSACTION READ ONLY AS OF`）、`tidb_read_staleness`、`tidb_enable_external_ts_read`——归 stale-read 切片（见 §5.4）。
- 单条 `SET` 中只要有一个赋值被拒，整条语句不放行到新栈，不会出现"新栈执行了前半、原型执行后半"。

### 3.2 路由器放行（SET1）

`set_precheck`（`router/precheck.rs`）对每个赋值：

1. 用户变量：照旧；
2. `set_stmt_unported` 有理由 → `Reason::Kind`（整条留在原型，行为与今天相同：原型执行实例作用域的 11 个 `SET GLOBAL`，其余返回 `1235`）；
3. 系统变量：SET1 只放行**原型能照办**的变量——`sync::is_synced`（`SYNCED_SYSVARS` 或 noop）、已删除变量（Go 静默接受）、未知变量（Go 返回 `1193`，不改状态）；其余变量留给 SET2（今天原型返回 `1235`，不变）；
4. `SET NAMES` / `SET CHARACTER SET`：放行；
5. 预处理语句里的 `SET`（`PREPARE s FROM 'SET @@x = ?'`、`COM_STMT_PREPARE`）同样放行（`check_prepared_inner_stmt` 调同一个 `set_precheck`），它在文本 `EXECUTE` 与 `COM_STMT_EXECUTE` 中由新栈执行；反向同步对这些入口同样生效（§3.3 的钩子位置不区分入口）。

`set_precheck` 只在路由器第 0 步（`session_condition`、`schema_check`）通过之后才被调用。第 0 步不通过时（全局变量未载入或载入失败、原型持有事务、打开的游标、`tidb_snapshot` / `tidb_read_staleness` / `tx_read_ts` 已设置、存在 diverged 变量、schema 版本不一致），`SET` 照旧由原型执行，新会话经**正向同步**（`sync::sync_set`）得到结果。因此正向同步、`diverged`、`pending_defaults` 在 SET1、SET2 之后都保留；"新会话是唯一事实来源、不再产生 diverged"只在第 0 步通过的语句上成立。

### 3.3 新→原型反向同步（SET1）

1. **钩子位置**：`Router::try_new_core`——它是 `COM_QUERY`（缓冲与流式）、文本 `EXECUTE`、`COM_STMT_EXECUTE`（缓冲与流式）在新栈执行的唯一入口。若本次执行的语句是 `SET`（`COM_QUERY` 的 `Stmt::Set`；`EXECUTE` / `COM_STMT_EXECUTE` 则看新会话中预处理语句的 AST 是否为 `Stmt::Set`），执行前取快照，执行后在所有调用 `finish_new` 的出口（成功、语句报错、打开执行器后出现的 `Blocked`、事务内 `Blocked`）都比较快照并回写；只有"执行器打开前 `Blocked`、会话已恢复"的出口不回写（新会话未改变）。
2. **快照内容**：新会话中原型会读到的全部会话变量——`SYNCED_SYSVARS` 全部 60 个与全部 noop 变量的当前存储值（`SessionVars.systems`，即 `get_system_var`；不用 getter，`timestamp` 的 getter 读时钟），以及原型三个独立字段对应的值（`character_set_client` → `charset`、`collation_connection` → `collation`、`character_set_results` → `results_charset`）。比较执行前后，**所有变化的变量**都回写，不只是语句里写到名字的变量：Go 的 `SetSession` hook 会写别的变量（`collation_connection` 写 `character_set_connection`，`sysvar.go:1844`；`character_set_*` 写对应的 `collation_*`，`sysvar.go:1748/1808/1861/1912/1920`；`tx_isolation` / `transaction_isolation` 等别名经 `SetSessionFromHook` 一起写），快照比较自然覆盖。部分失败（`SET a = 1, b = <bad>`，Go 保留 `a`，`set.go:55-110`）同样由快照比较得到 `a` 的变化并回写。`tx_isolation_one_shot` 由已有的 `finish_new` → `set_isolation_one_shot` 传给原型，不在快照中。
3. **原型侧**：新增 `PocEngine::set_session_values_from_new(changed)`（规则 13：移除原型职责的代码，与 `set_db_from_new` 同一模式，维护者 2026-12-18 已同意）。原型对每个变量调 `SetSystemVarWithoutValidation` 写入 `default_vars`，按 `SET NAMES` 的方式更新 `charset` / `collation` / `results_charset`，并记入 `session_values`（以便全局变量重载与 `COM_RESET_CONNECTION` 后重放）。返回原型**照办不了**的变量名：写入失败的，以及值超出原型能力的（`sql_mode` 含 `PAD_CHAR_TO_FULL_LENGTH`；`character_set_client` / `character_set_connection` / `character_set_results` 不是原型支持的字符集 `prototype_charset`）。
4. **原型不适格护栏的基础机制（SET1）**：路由器保存一个"原型不适格"变量集合：反向同步返回的变量加入集合；之后某次反向同步成功写入同一变量（且值原型能照办）时移出；原型自己执行的 `SET` 写到该变量（正向同步，原型接受的值即原型能照办的值，含别名与 `SET NAMES` / `SET CHARACTER SET` 写到的字符集变量）时也移出；`SET SESSION_STATES` 成功后（`reset_after_set_session_states`）清空。集合非空时，任何本应由原型执行的语句返回 `1235 blocked-by:D12.12`（"会话设置了原型无法照办的变量 x"），而不是让原型带着过期或不支持的设置静默执行。例外：`SET` 语句本身与 `SHOW WARNINGS` / `SHOW ERRORS` 仍可走原型（前者是用户把会话改回可用状态的手段，后者只返回上一条语句的警告）。
5. **护栏检查点**（所有原型执行入口，逐一列出）：
   - `Router::run_poc_stmt`：`COM_QUERY` 的路由到原型与新栈 `Blocked` 后回退；
   - `ExecParams::run_poc` 的全部调用点：`COM_STMT_EXECUTE` / 文本 `EXECUTE` 中原型拥有或回退到原型的预处理语句；
   - 不检查：`COM_STMT_PREPARE` 在原型侧的 `prepare`（只解析与登记，不读数据，执行时再检查）；`COM_FIELD_LIST`（由新栈回答，`server_driver.rs` `field_list`）；第 0 步"全局变量未载入"时的原型执行（那时新会话还没有自己的值，集合必为空）。

### 3.4 其余会话变量与护栏判据（SET2）

放行全部会话变量后，新会话可以持有原型不能照办的设置。原型对 `is_synced` 以外的变量**根本不读会话值**，它的实际行为相当于该变量的**编译期默认值**。因此 SET2 的护栏判据是：对每个不在 `is_synced`、不是 noop 的会话变量，**新会话当前值 ≠ 编译期默认值**即原型不适格。这一判据：

- 在回退发生时计算（或缓存到下一次 `SET` / 全局变量重载），不维护增删逻辑；
- 同时覆盖来自全局表的值、`COM_RESET_CONNECTION` 之后的值和 `SET x = DEFAULT`；
- 也补上**今天已经存在的缺口**：Go 节点执行 `SET GLOBAL tidb_cost_model_version = 1` 后，tidb-rs 新会话的值是 1，但回退到原型的语句按默认值 2 执行，结果可能静默不同。SET2 上线后这类回退改为 `1235`。
- 检查点与 §3.3 第 5 条相同。
- 实现细节（SET2）：只核对可写会话变量（排除 `read_only`、`ScopeInstance` 以及已有独立 `stale_read_refusal` 护栏的四项 stale-read 变量）；对 Go `bootstrap.go:3767` 在新 TiKV 集群写入 `GlobalSystemVariableInitialValue` 与 `SysVar.Value` 不同的 6 项纯写路径变量（`tidb_enable_async_commit`、`tidb_enable_1pc`、`tidb_row_format_version`、`tidb_txn_assertion_level`、`tidb_enable_mutation_checker`、`tidb_pessimistic_txn_fair_locking`），同时接受两项初始默认值，避免新集群误拦；对 `USE <db>` 已通过 `sync_new_db_to_poc` / `sync_db` 同步给原型的 `collation_database` / `character_set_database`，仅当其与原型当前 `collation_database` 不一致（如显式 `SET collation_database`）时触发护栏。

## 4. 切片

| 切片 | 范围 | 非测试代码估计 | 解锁 integrationtest 语句（估计） | 替换的原型部件 |
|---|---|---:|---|---|
| SET1 | §3.1 全部移植 + §3.2 路由器放行（原型能照办的变量、`SET NAMES/CHARSET`、`SET TRANSACTION`，含预处理语句中的 `SET`）+ §3.3 反向同步与护栏基础机制 | 约 700（执行器约 220、规划器约 60、路由器与原型约 400；路由器约 75 个单测的期望修改单独一个提交，不计入） | 1226 + 69 + 19 条语句改由新栈执行（今天已经成功，结果不变）；计数上 strict 模式下这 1300 余条语句从"原型执行"变为"新栈执行" | 第 0 步通过时原型对这些变量的 `SET` 执行（原型代码保留，供第 0 步不通过时使用） |
| SET2 | 其余会话变量放行 + §3.4 护栏判据 | 约 300 | 1390 条 `b_set_rejected` → 成功；134 个文件中后续读语句不再以错误会话设置执行（连带的 mismatch 实测后在 PR 报告） | 第 0 步通过时原型对其余变量的 `1235`；正向同步、`diverged`、`pending_defaults` 保留（§3.2） |
| SET3（暂不做） | `SET GLOBAL`：持久化变量维持 #58 不支持；实例作用域变量何时移出原型另行排期 | — | — | 在 SET3 之前原型保留 `SET GLOBAL` 分支（`supports_global_instance_set`） |
| stale-read（不在本 spec） | `tidb_snapshot`、`tx_read_ts`、`tidb_read_staleness`、`tidb_enable_external_ts_read` | — | 由 D05.4 staleread spec SR4–SR6 负责 | — |

**其余简单语句（`buildSimple` 桩）**：`USE` 已在新栈。`GRANT`/`REVOKE`/`CREATE|DROP|ALTER|RENAME USER`/`CREATE|DROP ROLE`/`SET PASSWORD`/`SET [DEFAULT] ROLE`（合计约 990 条）、`FLUSH`（8 条，多为 `FLUSH PRIVILEGES` / 统计信息）、`BRIE`、`LOCK/UNLOCK TABLES` 都是写路径或集群级动作，在只读阶段属于**阶段延后**（规则 15），不放进本 spec 的切片；`buildSimple` 桩保持并把说明改为"写路径 / ACL，阶段延后"。`SET ROLE` 改变本会话的活动角色、是读路径可达的，但依赖权限模块 D04.1 的角色图，单独登记到 D04.1。执行器的系统会话池 `get_sys_session` / `release_sys_session` 的 Go 调用方是 `SHOW` / `ADMIN` / `GRANT` / infoschema，与 `SET` 无关（Go 的 `SET GLOBAL` 走 `session.SetGlobalSysVar` 自己的内部 SQL），归 SHOW 与 infoschema 读取器的后续切片，本 spec 不处理。

## 5. 风险

1. **`SET GLOBAL` 是写路径，且是集群级效果**。Go 的做法：`SetGlobalSysVar` 先校验、执行 `SetGlobal` hook（改本进程的全局原子量），实例作用域变量到此为止（不持久化、只影响本节点）；其余变量执行内部事务 `REPLACE INTO mysql.global_variables`，再在 etcd 键 `/tidb/sysvars` 写一个空值，所有 TiDB 节点（包括 tidb-rs，`sysvar_loader` 已订阅）收到后重建 sysvar 缓存，带 `GlobalConfigName` 的变量还经 `NotifyGlobalConfigChange` 推给 TiKV/PD 全局配置。因此在混合集群中：
   - 只要 tidb-rs **不写**（今天的做法，选项 a），Go 节点上的 `SET GLOBAL` 照常写表 + 通知，tidb-rs 读到同一份值，两边一致；tidb-rs 上的 `SET GLOBAL` 持久化变量返回 `1235`，用户需在 Go 节点执行。
   - 若 tidb-rs 也写（选项 b），必须逐字复现 Go 的内部 SQL、事务来源标签（`InternalTxnSysVar`）、etcd 通知与 `GlobalConfigName` 推送，否则其他 Go 节点收不到更新、值在节点间分叉；这还需要写事务能力（D02.2 写路径未开），超出只读阶段。
   - 实例作用域变量（`tidb_general_log` 等）在 Go 中本来就只影响本节点，tidb-rs 执行 hook 不影响 Go 节点，一致性无问题；但只有 hook 的效果被 tidb-rs 实际消费的变量才能接受（原型已按此列 11 个），否则是"接受后静默忽略"，违反宪章第五条。
2. **原型回退忽略会话设置**（§3.3、§3.4）：SET1 只放行原型能照办的变量，且反向同步失败或值超出原型能力时由护栏拒绝回退；SET2 把判据扩展到全部变量（新会话值 ≠ 编译期默认值），并顺带补上今天已有的"全局值 ≠ 默认值"缺口。
3. **反向同步遗漏**：hook 会写语句之外的变量，所以用执行前后快照比较（§3.3）；原型读 `charset` / `collation` / `results_charset` 三个独立字段和 `default_vars`，二者都回写并记入 `session_values`。SET1 测试包括 `SET collation_connection = ...`、`SET tx_isolation = ...`、`SET a = 1, b = <bad>`（普通查询与预处理语句两种入口），逐项比较两侧值。
4. **stale-read 四个变量**（协调人 2026-12-18 要求）：`tidb_snapshot`、`tidb_read_staleness`、`tx_read_ts`、`tidb_enable_external_ts_read` 的会话 `SET` 属于 stale-read spec（PR #1219，`specs/D05.4-sessiontxn/staleread-spec.md` SR4–SR6）。本 spec 不实现它们的语义，但：
   - 预留的接口就是 `set_stmt_unported`：stale-read 切片从该函数的名单中删掉对应变量（并补上 `set.go:198-247` 的快照校验与 `loadSnapshotInfoSchemaIfNeeded`）即可让规划器构建它们；路由器方面，SET2 之后 `set_precheck` 放行全部会话变量，无需再改，若 stale-read 切片先于 SET2 落地，则把这四个变量加入 SET1 的放行名单（`set_precheck` 中一处）；它们设置后由第 0 步 `session_condition` 决定后续语句去向，这部分由 stale-read spec 负责；
   - 在那之前，这四个变量的 `SET` 不放行到新栈；即使到达新栈（直接调用会话），计划期也返回 `blocked("D12.12")`：`strict` 下得到与今天原型相同的 `1235`，`fallback` 下回原型、由原型返回 `1235`（`tidb_snapshot` / `tidb_read_staleness` / `tx_read_ts` 在原型的 `FENCED_SYSVARS` 中，`tidb_enable_external_ts_read` 不在 `SYNCED_SYSVARS` 中，同样 `1235`），**不会被静默接受**。SET1 的测试逐个断言这一点（含 `SET TRANSACTION READ ONLY AS OF`，以及 strict 模式下的 `SET @@session.tidb_enable_external_ts_read = ON`，#1219 §6.4 提到的情形）。
5. **`SET NAMES` 字符集**：原型只支持部分字符集（`prototype_charset`）；新栈接受 Go 的全部字符集。SET1 放行后，原型不支持的字符集由 §3.3 第 3、4 条的护栏处理（回退返回 `1235`），不会按 utf8 静默执行。

## 6. 已知差异

1. 系统变量的值在 D05 移植中是 `String`（UTF-8）。`SET x = 0xFF...` 这类含非法 UTF-8 字节的值，`getVarValue` 转成文本时非法字节变为 U+FFFD（Go 保留原字节）。只影响错误信息里回显的值（如 `1231 Variable 'x' can't be set to the value of '...'`），不影响任何能成功设置的值（所有系统变量的合法值都是 ASCII）。对应 Go `set.go:318-328`。

## 7. 决定

### 7.1 需要负责人决定

无。

### 7.2 维护者已定

- `SET GLOBAL` 沿用负责人决定 #58 的选项 (a)：持久化变量返回 `1235`，tidb-rs **不写** `mysql.global_variables`、不写 etcd `/tidb/sysvars`；只有负责人重新打开 #58 时才考虑选项 (b)。SET3 暂缓。混合集群中全局变量只由 Go 节点写，tidb-rs 经 `sysvar_loader` 读取，两侧一致（§5.1）。
- 原型已支持的 11 个实例作用域 `SET GLOBAL`（`supports_global_instance_set`）在 SET3 之前继续由原型执行并正向同步；连同第 0 步不通过时的会话 `SET`（§3.2），原型的 `SET` 执行代码在 SET1、SET2 之后仍保留，不能"整体删除"。
- §3.3 的新→原型反向同步钩子按规则 13 允许：它是"移除原型职责的代码"（第 0 步通过时原型不再执行会话级 `SET`，只接收结果），与 `USE` 的 `set_db_from_new` 同一模式（维护者 2026-12-18）。
- `SET` 部分失败：Go `SetExecutor.Next` 遇错即返回、之前的赋值保留（`set.go:55-110`）；新栈照此执行，反向同步用快照比较，两侧不会分叉。
- 切片 SET1→SET2 的顺序与范围；stale-read 四个变量归 D05.4 staleread spec。
- 计划期边界函数 `set_stmt_unported` 由规划器与路由器共用；实例作用域变量一律不放行（§3.1）。
- `buildSimple` 中 ACL / FLUSH / BRIE / LOCK TABLES 记为阶段延后；系统会话池归 SHOW / infoschema 切片。
- 路由器约 75 个单测的期望修改放在 SET1 PR 中、单独一个提交，不计入约 1k 行非测试代码的上限。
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
