# D05.3 会话执行主流程收口规格（Close-out Spec）

状态：草案待评审（2026-12-23，Tier-2 规格，评审 Lucky）。
块：`D05.3`（`pkg/session` + `pkg/session/metrics`，`data/func_blocks.tsv` 登记 325 函数），主承载 crate `tidb-session`（N0 rank 15）。
前置文档：[D05.3 主规格](spec.md)（§0–§12，已合入 VS1-14 / VS1-14b / VS1-14m / VS1-20 / VS2-09 / sessionexpr / TRY-DETACH）、[D05.3 tasks](tasks.md)、[D03.1 spec](../D03.1-server/spec.md)、[D04.1 spec](../D04.1-privilege/spec.md)、[N2](../exceptions/N2-session-context/spec.md)、[N11](../exceptions/N11-cluster-readts/spec.md)、ADR 0010。

---

## 1. 当前基线与全量 325 函数核盘

基于 `tidb-rs` `main`（`43c96b50`）与 `tidb-rs-tracker` `main`（`943847f`），直接复用 `tidb-rs-tracker/scripts/blocks/check_blocks_done_converge.py` 全仓库扫描 `crates/**/*.rs` 与 Go TiDB **v8.5.8**（`8b857efa`）源码，得到 `D05.3` 全部 325 函数的精确基线：

| 类别 | 数量 | 分布明细 |
|---|---:|---|
| 已匹配（`// go:`） | **119** | `crates/session/src/` 117 个 + `crates/domain/src/domain.rs:1438`（`InitMDLVariable`）1 个 + `crates/poc/session/src/router/newstack.rs:132`（`session.GetGlobalSysVar`）1 个 |
| 既有登记桩（`accounted`） | **4** | `metrics.go` 2 个（`InitMetricsVars`、`init`，`stub D14.1`，已过时因 `D14.1` 已结案）；`session.go` 2 个（`session.GetTableCtx` `stub X`、`session.validateStatementInTxn` `stub D09.17`） |
| 已覆盖文件内缺失（`missing_funcs`） | **176** | `session.go` 124、`txn.go` 30、`tidb.go` 17、`txnmanager.go` 5 |
| 未覆盖文件（`missing_files` = 3） | **26** | `nontransactional.go` 19、`advisory_locks.go` 6、`contextimpl.go` 1 |
| **合计** | **325** | `119 + 4 + 176 + 26 = 325`（0 重叠、0 遗漏） |

同时核查跨 crate 的 `blocked-by:D05.3` 桩与 `converge.py` 异常项：
- `crates/planner/src/core/plan.rs:39` `as_sctx`（`blocked-by:D05.3`）：全仓 **0 调用点**（VS1-10 遗留死代码）。
- `crates/session/src/sessionexpr.rs:872` `OptPropAdvisoryLock`（`blocked-by:D05.3`）：对应 `GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK`（写路径，见 §2.2）与 `RELEASE_LOCK`/`RELEASE_ALL_LOCKS`（会话内存只读语义，见 §2.1(4)）。
- `crates/server/src/driver_tidb.rs:1761`：`// go: session.Parse L2` 写在 `//! go-file: pkg/server/driver_tidb.go` 文件内，导致 `converge.py` 报 `EXTRA` 错误。

---

## 2. 剩余函数 SQL 可达性与真实缺口核查

按“**先验证 SQL 在只读节点上是否真实可达，绝不为不可达路径补空壳桩**”原则，对剩余 `206` 个未匹配函数（`4` 既有桩 + `176` 已覆盖文件缺失 + `26` 未覆盖文件）逐一对照 Go v8.5.8 源码与当前 `tidb-rs` 代码核查后，划分如下：

### 2.1 真实 SQL 可达缺口与可观测性补齐（纳入本轮收口：28 个函数）

本轮仅移植/归位 **28 个**在只读节点上确实由 SQL、MySQL 协议或指标链路触发的函数（其中 17 个在 `crates/session` / `crates/server` / `crates/executor` 已有主体实现，其余 11 个修复已核实的真实行为/指标缺口，含 `SetGlobalSysVar` 实例级变量与 `ReleaseAdvisoryLock`/`ReleaseAllAdvisoryLocks`）：

#### （1）`session.Parse` / `session.ParseSQL` 的 3 项真实行为缺口（`session.go:1387, 1572`）
当前 MySQL 协议解析写在 `crates/server/src/driver_tidb.rs:1762` (`TiDBContext::parse_bytes`)，核查 `conn.rs` 确认 `load_common_global_variables_if_needed()` 从未在 `parse_bytes` 之前调用（仅在 `driver_tidb.rs:1007` 的 `SetSessionStates` 路径调用），对照 Go `pkg/session/session.go:1387-1408, 1572-1608` 核实存在 **3 处真实缺口**：
1. **首条语句未先加载全局 `sql_mode`**：Go `session.Parse`（`:1578`）在调 `ParseSQL` 前先调 `loadCommonGlobalVariablesIfNeeded()`，确保新连接首条语句按集群 `@@global.sql_mode`（如 `ANSI_QUOTES`、`PIPES_AS_CONCAT`、`NO_BACKSLASH_ESCAPES`）解析；当前 `driver_tidb.rs:1764` 直接读 `vars_mut().parse_options(true)`，首条语句会落回默认 `sql_mode`。
2. **未上报解析耗时指标**：`crates/metrics/src/lib.rs:620-629, 1151, 1638` 定义了带 `sql_type` 标签的 `PARSE_DURATION` 但仅实例化 `PARSE_GENERAL`（无 `PARSE_INTERNAL`），且生产路径从未调用 `parse_duration`。
3. **语法错未回滚待定事务且缺少脱敏日志**：Go `session.Parse`（`:1584-1590`）在解析失败时调用 `rollbackOnError` 并在 `!InRestrictedSQL` 时记录脱敏 `WARN "parse SQL failed"`；当前 `driver_tidb.rs:1768-1775` 未调 `rollback_on_error()`。

**设计（严守分层，避免 `tidb-session` → `tidb-server` 逆向依赖）**：
- `QueryStmt` 位于 `tidb-server`（rank 16 > `tidb-session` rank 15），因此将 `parse_sql`（`// go: session.ParseSQL L2`，且按 Go `session.go:1394-1396` 在 `is_internal()` 时清除 `ModeNoBackslashEscapes`）与 `parse_bytes`（`// go: session.Parse L2`）下沉至 `crates/session/src/session.rs` 的 `Session` 方法，返回 `tidb-session` 自有类型 `(tidb_parser::ParseOutput, Encoding)`；
- `Session::parse_bytes` 按 Go 顺序先调 `load_common_global_variables_if_needed()`：**加载失败时在解析之前直接返回错误且不执行回滚**（与 Go `session.go:1578-1580` 逐行一致）；加载成功后再调 `parse_sql`，**仅在解析失败时**调 `rollback_on_error()` + 非受限 SQL 下脱敏 `WARN "parse SQL failed"` + `stmt_ctx.append_error`（Go `session.go:1584-1590`）；解析成功后更新 `vars.duration_parse` 并调用新增的 `tidb_metrics::parse_duration_scoped(dur, is_internal)`（在 `crates/metrics/src/lib.rs` 补齐 `PARSE_INTERNAL`）；
- **Parser warning 时机**：`Session::parse_bytes` 保持把 parser warnings 返回给调用方而**不**在 `execute_stmt` 前写入 `StmtCtx`（因 `ResetContextOfStmt` 会在语句开始时清空 warnings，`conn.rs:2968-2971` 在 `execute_stmt` 后追加、`conn.rs:2552` `use_db_bytes` 丢弃 `_warns`，避免重复或被抹除）；
- `TiDBContext::parse_bytes` 委托给 `Session::parse_bytes`，保留 `last_parsed_sql_bytes`（`driver_tidb.rs:912,1785`）、`parser_warning`（`:2221`）与 `QueryStmt` 包装，并消除 `driver_tidb.rs:1761` 的 `converge.py` `EXTRA` 报错。

#### （2）`session.LastInsertID` 回退语义缺口（`session.go:355`）
Go `session.go:355-360` 返回 `StmtCtx.LastInsertID > 0 ? LastInsertID : InsertID`；当前 `crates/server/src/driver_tidb.rs:1382` 仅返回 `last_insert_id()`。在 `Session` 暴露 `pub fn last_insert_id(&self) -> u64`（`// go: session.LastInsertID L1`），由 `TiDBContext::last_insert_id` 委托。

#### （3）`session.SetGlobalSysVar` 实例级（`INSTANCE`）系统变量写路径放行（`session.go:1336`）
Go `session.SetGlobalSysVar`（`session.go:1336-1353`）在 `sv.HasInstanceScope()` 时于持久化到 `mysql.global_variables` **之前**即返回 `nil`，仅执行本地实例的 `SetGlobalFromHook`（如 `SET GLOBAL tidb_general_log = 1`、`tidb_slow_log_threshold`、`tidb_enable_slow_log`、`tidb_expensive_query_time_threshold` 等），属于只读节点 SQL 可达且无任何存储写入的路径。`crates/sessionctx/src/variable/session.rs:886` 的 `SessionVars::set_global_sys_var` 已按负责人 `#58` 选项 (a) 实现了该分支，但新栈 `set_stmt_unported`（`planbuilder.rs:502`）与 `SetExecutor::set_sys_variable`（`set.rs:189`）此前一刀切拒绝了所有 `SET GLOBAL` 与实例作用域赋值。

**设计（Slice C1）**：
- 在 `SessionContext`（`crates/executor/src/glue.rs`）提供带默认实现的 `set_global_sys_var`，在 `crates/session/src/session.rs` 的 `SessionCore` / `Session` 实现并标注 `// go: session.SetGlobalSysVar L2 (INSTANCE scope; persisting to mysql.global_variables is write path, owner #58(a))`；
- 更新 `set_stmt_unported`（`crates/planner/src/core/planbuilder.rs:491`）：放行 `sv.has_instance_scope()`（包括 `SET GLOBAL <instance_var>` 及 `tidb_enable_legacy_instance_scope` 兼容语法），**继续拒绝**所有非实例作用域的 `SET GLOBAL`（持久化写入 `mysql.global_variables` 仍为 `X`）；
- 在 `PlanBuilder::build_set`（`planbuilder.rs:621`）对 `var.is_global` 补齐 Go `planbuilder.go:739-742` 的 `SYSTEM_VARIABLES_ADMIN`（`SUPER or SYSTEM_VARIABLES_ADMIN`）动态权限 `visitInfo`，防止无权用户修改实例级变量；
- 在 `SetExecutor::set_sys_variable`（`crates/executor/src/set.rs:154`）按 Go `set.go:139-168` 补齐 `enable_legacy_instance_scope` 下的 `ErrInstanceScope` 告警与 `is_global` 实例作用域路径（调 `get_var_value(..., Some(&sys_var))` 与 `sctx.set_global_sys_var(name, &val_str)` 并记录 info 日志；非实例 `is_global` 仍触发 `refused_by_planner`；DXF `TiDBServiceScope` 的 `InitMetaSession` 与 Audit 插件属只读节点省略项）；
- **核查 `SetGlobalSysVarOnly`（`session.go:1359`）**：逐一扫描 Go v8.5.8 `pkg/sessionctx/variable/*.go` 全部 **27** 个 `ScopeInstance` 变量，确认 **0 个声明了 `Aliases`**（仅有 `tx_read_only`/`transaction_read_only`、`tidb_prep_plan_cache_size`/`tidb_session_plan_cache_size`、`tx_isolation`/`transaction_isolation` 这 3 对 `ScopeGlobal | ScopeSession` 变量有 `Aliases`），且另外两处调用点（`validate_password.length`、`tidb_super_read_only`）均非 `ScopeInstance`。因此没有任何实例级别名路径会进入 `SetGlobalSysVarOnly`，`SetGlobalSysVarOnly` 继续留在 `X6`。

#### （4）`session.ReleaseAdvisoryLock` / `session.ReleaseAllAdvisoryLocks` 只读语义（`session.go:1717, 1734`）
Go 中两者仅读写当前会话内存中的 `advisoryLocks` 映射，不访问存储：`RELEASE_LOCK(name)` 在本会话未持锁时返回 `0`（`builtin_miscellaneous.go:325-329`），`RELEASE_ALL_LOCKS()` 返回释放计数 `0`。由于 `GET_LOCK` 为 `X`，`tidb-rs` 会话永远不持锁，Go 对两者的精确结果恒为 `false` / `0`。

**设计（Slice C1）**：
- 在 `crates/session/src/session.rs` 移植 `SessionCore::release_advisory_lock`（`// go: session.ReleaseAdvisoryLock L2 (always-empty advisory lock map: GET_LOCK is write-path X)`）返回 `false` 与 `SessionCore::release_all_advisory_locks`（`// go: session.ReleaseAllAdvisoryLocks L2 (always-empty advisory lock map: GET_LOCK is write-path X)`）返回 `0`，暴露在 `Session` 上，并在 `Session::close`（亦覆盖 `COM_RESET_CONNECTION` 的 `handle_reset_connection` → `old_ctx.close()`）调用 `release_all_advisory_locks()`（对齐 Go `session.go:2727`）；
- 将 `crates/sessionctx/src/expropt/advisory_lock.rs` 中 `AdvisoryLockContext::is_used_advisory_lock` 返回类型由 `u64` 调整为 `Result<u64, Error>`（同步更新 `builtin_miscellaneous.rs` 的 `IS_FREE_LOCK`/`IS_USED_LOCK` 及 2 个单测 mock），使 `OptPropAdvisoryLock`（`sessionexpr.rs:871`）不再使用整块 `BlockedPropProvider`，改为提供只读 `AdvisoryLockPropProvider`（`ReadOnlyAdvisoryLockCtx`）：
  - `get_advisory_lock` 与 `is_used_advisory_lock`（`GET_LOCK` / `IS_FREE_LOCK` / `IS_USED_LOCK`）返回 `1235`（`blocked("X", ...)`）；
  - `release_advisory_lock` 与 `release_all_advisory_locks`（`RELEASE_LOCK` / `RELEASE_ALL_LOCKS`）分别委托上述方法返回 `false` / `0`（SQL 结果均为 `0`）。
- 同步更新 `docs/compatibility.md`，仅将 `GET_LOCK`、`IS_FREE_LOCK`、`IS_USED_LOCK` 列为只读不支持边界。

#### （5）`pkg/session/metrics/metrics.go` 过时 `D14.1` 桩清理（2 函数）
`D14.1` 在 `data/blocks.tsv` 已为 `DONE`，`tidb_session_*` 向量均已在 `crates/metrics/src/lib.rs` 定义。对齐 `crates/server/src/metrics.rs:12,40` 的 **`L1`** 做法：在 `crates/metrics/src/lib.rs` 新增 `init_session_metrics_vars()`（补齐强制初始化 `PARSE_INTERNAL` 与 `TRANSACTION_DURATION` 全部子句柄，连同既有的 `PARSE_GENERAL`/`COMPILE_GENERAL`/`EXECUTE_GENERAL`/`TXN_OPTIMISTIC_*`/`STATEMENT_PER_TRANSACTION_CHILDREN`），将 `crates/session/src/metrics.rs` 的 `init_metrics_vars()`（`L1`）与 `init()`（`L2`）从空 `blocked-by:D14.1` 桩改为委托 `tidb_metrics::init_session_metrics_vars()`，并在服务启动时调用。

#### （6）已有只读实现归位与 `// go:` 对齐（16 函数）
下列函数均已有真实运行代码与测试，但分散在 `driver_tidb.rs` / `show.rs` / `sessionexpr.rs` 或标为 `glue:` / `go-part:`：

| Go 文件与符号 | Go 行号 | 现行实现位置 | 收口做法 | SQL / 协议可达路径 |
|---|---:|---|---|---|
| `session.go` `StmtHistory.Count` | 171 | `crates/session/src/tidb.rs:29`（`glue:`） | 改为 `// go: pkg/session/session.go StmtHistory.Count L1` | `checkStmtLimit` |
| `session.go` `session.IsDDLOwner` | 302 | `crates/session/src/sessionexpr.rs:883`（`glue:`） | `SessionCore::is_ddl_owner`（`// go: session.IsDDLOwner L2`，只读节点常返 `false`/走测试 hook） | `SELECT TIDB_IS_DDL_OWNER()`、`OptPropDDLOwnerInfo` |
| `session.go` `session.SetTLSState` | 378 | `crates/server/src/driver_tidb.rs:877`（直写字段） | `Session::set_tls_state`（`L1`），`driver_tidb` 委托 | `SHOW STATUS LIKE 'Ssl_%'`、X509 认证 |
| `session.go` `session.SetCompressionAlgorithm` | 385 | `crates/server/src/driver_tidb.rs:1681`（直写字段） | `Session::set_compression_algorithm`（`L1`），`driver_tidb` 委托 | MySQL 协议压缩、`SHOW STATUS LIKE 'Compression%'` |
| `session.go` `session.SetCompressionLevel` | 389 | `crates/server/src/driver_tidb.rs:1676`（直写字段） | `Session::set_compression_level`（`L1`），`driver_tidb` 委托 | MySQL 协议压缩 |
| `session.go` `session.SetPort` | 4478 | `crates/server/src/driver_tidb.rs:1671`（直写字段） | `Session::set_port`（`L1`），`driver_tidb` 委托 | `INFORMATION_SCHEMA.PROCESSLIST`、`SessionVars.Port` |
| `session.go` `GetDBNames` | 4964 | `crates/server/src/driver_tidb.rs:1932`（`glue:`） | 移至 `crates/session/src/session.rs` `pub fn get_db_names(vars: &SessionVars) -> Vec<String>`（`L1`），`driver_tidb` 委托 | `status.record-db-label` 指标 |
| `session.go` `session.getOomAlarmVariablesInfo` | 1510 | `crates/session/src/session.rs:3134`（内联） | 抽为 `SessionCore::get_oom_alarm_variables_info`（`L1`） | `set_process_info` / OOM 告警信息 |
| `session.go` `session.recordOnTransactionExecution` | 4369 | `crates/session/src/session.rs:2290`（内联） | 抽为 `SessionCore::record_on_transaction_execution`（`L2`） | `COMMIT` / 自动提交耗时与语句数指标 |
| `session.go` `session.ExecRestrictedSQL` | 1970 | `crates/session/src/session.rs:4440`（`go-part:`） | 升为 `// go: session.ExecRestrictedSQL L2 (N2 isolated internal session via InternalSessionSqlExecutor)`，顺手修正注释行号引用（`session.go:1970`） | `INSPECTION_RESULT`、`SHOW IMPORT JOBS` 等内部查询 |
| `session.go` `session.GetPlanCtx` | 2768 | `crates/session/src/session.rs:3771-3780`（现挂 `// go: pkg/session/txn.go session.HasDirtyContent`） | 将 `has_dirty_content` 抽为独立辅助函数保留 `// go: pkg/session/txn.go session.HasDirtyContent L2`（**避免丢掉 119 基线内的 `HasDirtyContent`**），在 `build_session_plan_ctx` 标 `// go: session.GetPlanCtx L2 (N2)` | 所有 `Compile` / `Optimize` 语句 |
| `session.go` `session.GetRangerCtx` | 2853 | `crates/session/src/session.rs:3450`（`glue:`） | 标 `// go: session.GetRangerCtx L2 (N2)` | 索引范围构建 |
| `session.go` `session.EncodeSessionStates` | 4665 | `crates/executor/src/show.rs:1768`（`glue:`） | 在 `SessionContext`（`crates/executor/src/glue.rs`）提供带默认实现的 `encode_session_states`（避免改动 `crates/executor` 中 14 个测试 mock），由 `SessionCore::encode_session_states`（`// go: session.EncodeSessionStates L2`）覆写并供 `show.rs::collect_show_session_states` 调用；`prepared_stmts` 与 `create_session_token` 留在 `show.rs:1808-1854`（`TiDBContext` 侧二进制 `param_types` 仍归 `D12.12`；开启安全增强模式（SEM）时的检查与 Go 相同，见权限检查规格 [D04.1](../D04.1-privilege/spec.md) §8） | `SHOW SESSION_STATES` |
| `txn.go` `LazyTxn.pending` | 226 | `crates/session/src/txn.rs:267`（`glue:`） | 改为 `// go: LazyTxn.pending L1` | `finishStmt`、`LazyTxn.GoString` |
| `txn.go` `LazyTxn.validOrPending` | 230 | `crates/session/src/txn.rs:273`（`glue:`） | 改为 `// go: LazyTxn.validOrPending L1` | 事务状态检查 |
| `txn.go` `LazyTxn.changePendingToValid` | 281 | `crates/session/src/txn.rs:324`（`go-part:`） | 改为 `// go: LazyTxn.changePendingToValid L2 (no staging buffer or fair locking: write path)` | 延迟取 TSO 后激活事务 |

#### （7）4 个认证方法下沉至 `Session`（Slice C2，4 函数）
`crates/session/Cargo.toml:26` 已依赖 `tidb-privilege`。当前 `crates/server/src/driver_tidb.rs:1537-1668` 已完整实现并通过全部认证/TLS/`COM_CHANGE_USER` 集成测试的 4 个协议无关方法：
- `session.MatchIdentity`（`session.go:3241`）
- `session.AuthPluginForUser`（`session.go:2902`）
- `session.Auth`（`session.go:2914`）
- `session.AuthWithoutVerification`（`session.go:3259`）

在 Slice C2 下沉到 `crates/session/src/session.rs` 的 `Session` 上（接收 `Option<&Arc<PrivilegeHandle>>`，保持现有 fail-closed、TLS/X509、资源组与默认角色加载逻辑逐字不变），`TiDBContext` 改为一行委托，既消除 `driver_tidb` 与 `Session` 的职责错位，又使 `converge.py --block D05.3` 直接命中 `L2`（不移植写路径 `failedLoginTracking` / `passwordLocking`，见 §2.2）。

> **重要提醒（`check_one_translation.py` + `crates/poc` 冻结）**：`session.GetGlobalSysVar` 已在冻结的 `crates/poc/session/src/router/newstack.rs:132` 标注 `// go: pkg/session/session.go session.GetGlobalSysVar L2`，且 `check_blocks_done_converge.py` 已将其计入 119 个已匹配函数。**不得**在 `crates/session/src/session.rs` 重复添加 `// go: session.GetGlobalSysVar`（会触发 `check_one_translation.py` 重复翻译失败）；`SessionVars::global_vars_accessor` 已在运行路径提供实时全局系统变量读取。

---

### 2.2 明确不纳入 D05.3 的两个跨边界项（禁止伪造假桩）

1. **Advisory Locks 写路径部分（`GET_LOCK` / `IS_FREE_LOCK` / `IS_USED_LOCK`，8 函数）**：
   - 实查 Go v8.5.8 `pkg/session/advisory_locks.go:25-109` 与 `session.go:1670-1711`：TiDB 的 `GetLock` **与** `IsUsedLock`（`IS_FREE_LOCK` 底层亦调 `IsUsedLock`，且在任意错误时返回 `1`）均通过内部会话执行 `BEGIN PESSIMISTIC; INSERT INTO mysql.advisory_locks (lock_name) VALUES (%?)` 实现跨节点分布式悲观锁，**100% 依赖 TiKV 写路径**。
   - 若在只读节点用节点本地内存表“模拟”，会与 Go TiDB 节点持有的 `mysql.advisory_locks` 悲观锁完全脱节（例如 Go 节点已持锁而 `tidb-rs` 误报 `IS_FREE_LOCK() = 1`），属于严重数据正确性错误。
   - **处置**：将 `advisory_locks.go`（6）与 `session.go`（2：`GetAdvisoryLock`、`IsUsedAdvisoryLock`）共 **8 函数重划至 `X`**；而 `ReleaseAdvisoryLock` / `ReleaseAllAdvisoryLocks` 仅读会话内存并在未持锁时恒返 `false` / `0`，纳入 Slice C1 作为 `L2` 移植（见 §2.1(4)）。`OptPropAdvisoryLock`（`sessionexpr.rs:871`）提供只读 `AdvisoryLockPropProvider`，仅对 `GET_LOCK` / `IS_FREE_LOCK` / `IS_USED_LOCK` 返回 `1235`（`blocked-by:X`），并同步更新 `docs/compatibility.md`。
2. **`TIDB_DECODE_SQL_DIGESTS`（`crates/session/src/sessionexpr.rs:1181` `sqlExecutorProp`，跟踪 issue `dulao5/tidb-rs#1526`）**：
   - 该函数归属 **`D00.1` / `D00.3`**（非 `D05.3`），当前 `builtin_info.rs:1708` 在同步 `evalString` 内调用 `SQLExecutor::exec_restricted_sql` 查询 `CLUSTER_STATEMENTS_SUMMARY`。
   - 直接在同步表达式求值中 `block_on` 异步 `InternalSessionSqlExecutor` 在 `--runtime-topology no-steal`（单 worker）下会死锁。本项不属于 `D05.3`，已开立独立跟踪 issue **`dulao5/tidb-rs#1526`**（*TIDB_DECODE_SQL_DIGESTS: async prefetch / non-blocking SQLExecutor under no-steal*），并在 `crates/session/src/sessionexpr.rs:1181` 桩注释中链接 `#1526`、保持 `blocked-by:D00.3`，防止 `D05.3` 结案后遗漏。

---

## 3. 剩余 178 个永久不移植/他块函数精确清单

全部 **178** 个函数均经 Go v8.5.8 源码与全仓调用点核查，**无任何只读节点 SQL 可达实现需求**。在 Slice C2 随 `tidb-rs-tracker` 同步更新 `data/func_blocks.tsv`（**1 个 → `DEF.MPP`，177 个 → `X`**），对齐 `D04.1`（`#401`/`#402`）与 `D06.4` 收口惯例：

| 分类 | 数量 | 目标块 | 精确文件与符号清单 | 不移植依据 |
|---|---:|---|---|---|
| **M1. MPP / TiFlash** | **1** | `DEF.MPP` | `session.go`: `session.GetMPPClient` (`L974`) | 仅 TiFlash MPP 协调器使用，属 `DEF.MPP` |
| **X1. Advisory Locks（写路径）** | **8** | `X` | `advisory_locks.go` 全文件（6：`advisoryLock.{IncrReferences, DecrReferences, ReferenceCount, Close, GetLock, IsUsedLock}`）；`session.go`（2：`session.{GetAdvisoryLock, IsUsedAdvisoryLock}`） | Go 实现依赖 `BEGIN PESSIMISTIC; INSERT INTO mysql.advisory_locks`（见 §2.2；`ReleaseAdvisoryLock`/`ReleaseAllAdvisoryLocks` 已移入 Slice C1） |
| **X2. Non-Transactional DML（写路径）** | **19** | `X` | `nontransactional.go` 全文件（19：`job.String`, `HandleNonTransactionalDML`, `checkConstraintWithShardColumn`, `checkUpdateShardColumn`, `checkConstraint`, `checkTableRef`, `checkReadClauses`, `runJobs`, `doOneJob`, `buildShardJobs`, `appendNewJob`, `buildSelectSQL`, `selectShardColumn`, `collectTableSourcesInJoin`, `selectShardColumnFromTheOnlyTable`, `selectShardColumnByGivenName`, `selectShardColumnAutomatically`, `buildDryRunResults`, `buildExecuteResults`） | `BATCH ON ... LIMIT ... DELETE/UPDATE/INSERT` 纯 DML 写路径（`D03.1` 已在 `driver_tidb.rs:967` 显式省略） |
| **X3. 表锁 `LOCK TABLES`（写/DDL）** | **7** | `X` | `session.go`（7：`session.{AddTableLock, ReleaseTableLocks, ReleaseTableLockByTableIDs, CheckTableLocked, GetAllTableLocks, HasLockedTables, ReleaseAllTableLocks}`） | `LOCK TABLES` / `UNLOCK TABLES` 属 DDL 写路径，只读节点无锁表会话 |
| **X4. 登录失败写锁与 Sandbox 模式** | **13** | `X` | `session.go`（10：`authSuccessClearCount`, `verifyAccountAutoLock`, `authFailedTracking`, `autolockAction`, `session.passwordLocking`, `failedLoginTrackingBegin`, `failedLoginTrackingCommit`, `failedLoginTrackingRollback`, `getFailedLoginUserAttributes`, `userAutoAccountLocked`；3：`session.{InSandBoxMode, EnableSandBoxMode, DisableSandBoxMode}`） | 已按 `D03.1-D1(a)`、`D04.1` 结案（`data/blocks_done.tsv`）与 `D04.1 §6`（`driver_tidb.rs:967`）裁定不移植（`failedLoginTracking` 写 `mysql.user`，只读节点密码过期直接拒连 `1862` 不进 sandbox） |
| **X5. Bootstrap / DDL 建表 / Go 全局 `domainMap`** | **45** | `X` | `session.go`（35：`init`, `session.sysSessionPool`, `createSessionFunc`, `createSessionWithDomainFunc`, `drainRecordSet`, `CreateSession`, `CreateSessionWithOpt`, `loadCollationParameter`, `splitAndScatterTable`, `InitDDLJobTables`, `createAndSplitTables`, `InitMDLTable`, `InitMDLVariableForBootstrap`, `InitTiDBSchemaCacheSize`, `InitMDLVariableForUpgrade`, `BootstrapSession`, `BootstrapSession4DistExecution`, `bootstrapSessionImpl`, `GetDomain`, `GetOrCreateDomainWithFilter`, `getStartMode`, `runInBootstrapSession`, `createSessions`, `createSessions4DistExecution`, `createSessionsImpl`, `createSession`, `createSession4DistExecution`, `createSessionWithOpt`, `attachStatsCollector`, `detachStatsCollector`, `CreateSessionWithDomain`, `mustGetStoreBootstrapVersion`, `getStoreBootstrapVersionWithCache`, `finishBootstrap`, `GetStartTSFromSession`）；`tidb.go`（10：`domainMap.{Get, GetOrCreateWithFilter, getWithFilter, Delete}`, `setStoreBootstrapped`, `unsetStoreBootstrapped`, `SetSchemaLease`, `SetStatsLease`, `SetPlanReplayerGCLease`, `GetPlanReplayerGCLease`） | 集群初始化/升级建系统表归 Go TiDB；Rust 以显式 `Domain::open` / `Session::build`（N2）取代 Go 全局 `domainMap` 单例与 `sysSessionPool`（注：`InitMDLVariable` 已在 `crates/domain/src/domain.rs:1438` 匹配，留在 `D05.3`） |
| **X6. 写事务 / 暂存缓冲 / 悲观锁 / 写重试 / 全局变量持久化写** | **48** | `X` | `session.go`（20：`StmtHistory.Add`, `cachedTableRenewLease.{start, stop, commitTSCheck}`, `session.handleAssertionFailure`, `session.commitTxnWithTemporaryData`, `session.tryReplaceWriteConflictError`, `addTableNameInTableIDField`, `session.updateStatsDeltaToCollector`, `session.isTxnRetryableError`, `session.retry`, `session.SetGlobalSysVarOnly`, `session.hasFileTransInConn`, `session.GetTableCtx`, `session.validateStatementInTxn`, `session.checkPlacementPolicyBeforeCommit`, `session.GetTxnWriteThroughputSLI`, `session.SetMemoryFootprintChangeHook`, `session.usePipelinedDmlOrWarn`, `session.GetCommitWaitGroup`）；`tidb.go`（2：`isLoadDataLocal`, `shouldCheckConnectionAliveBeforeCommit`）；`txn.go`（21：`LazyTxn.{GetTableInfo, CacheTableInfo, initStmtBuf, countHint, flushStmtBuf, cleanupStmtBuf, Mem, SetMemoryFootprintChangeHook, MemHookSet, RollbackMemDBToCheckpoint, LockKeys, LockKeysFunc, StartFairLocking, RetryFairLocking, CancelFairLocking, DoneFairLocking, IsInFairLockingMode, KeysNeedToLock}`, `KeyNeedToLock`, `session.StmtCommit`, `session.StmtRollback`）；`txnmanager.go`（5：`txnManager.{GetStmtForUpdateTS, GetSnapshotWithStmtForUpdateTS, OnPessimisticStmtStart, OnPessimisticStmtEnd, SetOptionsBeforeCommit}`） | N11 D8 只读节点边界（与主规格 §1.3 一致）：无写事务提交/重试/MemDB/悲观锁/LOAD DATA/非实例 `SET GLOBAL` 持久化/IMPORT INTO（`D09.17` 整块为 `X`）；`SetGlobalSysVar` 已移入 Slice C1，全部 27 个 `ScopeInstance` 变量均无 `Aliases` 故 `SetGlobalSysVarOnly` 留 `X`；`finishStmt` 中 `StmtCommit`/`StmtRollback` 仅在 `!readOnly` 写路径分支调用 |
| **X7. Go 胶水 / N2 / ADR 0010 / 遥测 / 扩展 / 索引统计 / A3** | **23** | `X` | `contextimpl.go` 全文件（1：`newPlanContextImpl`）；`session.go`（21：`session.UpdateColStatsUsage`, `session.ExecuteInternal`, `session.Execute`, `session.ParseWithParams`, `session.GetExtensions`, `session.SetExtensions`, `session.ExecRestrictedStmt`, `session.useCurrentSession`, `session.getInternalSession`, `session.withRestrictedSQLExecutor`, `session.ExecuteInternalStmt`, `session.GetSQLExecutor`, `session.GetRestrictedSQLExecutor`, `ExecStmtVarKeyType.String`, `session.rebuildFromPrepareCache`, `session.SetSessionStatesHandler`, `session.ReportUsageStats`, `session.updateTelemetryMetric`, `session.GetBuiltinFunctionUsage`, `session.BuiltinFunctionUsageInc`, `session.NewStmtIndexUsageCollector`）；`tidb.go`（1：`Parse`） | N2 直接构造 `SessionPlanCtx`（无 Go 强制类型转换包装）；ADR 0010 §4.2 会话接受 AST（不含字符串版 `Execute`/`tidb.Parse`）；Go `ExecuteInternal`/`ParseWithParams`/内部受限 SQL 辅助链在 Go 中用于 bootstrap/advisory_locks/failedLoginTracking/DDL/privilege/runaway/importinto/ttl/extension/tikvhandler，Rust 只读路径统一由 `InternalSessionSqlExecutor` 或直接 KV 读取器承接；扩展框架属 `#448`（`X`）；`indexusage`/`UpdateColStatsUsage`/遥测均为 `X`；`rebuildFromPrepareCache` 属 `EXC.A3`（`session.rs:6743`） |
| **X8. Go 测试工具与 Mock Failpoint** | **14** | `X` | `session.go`（4：`ParseWithParams4Test`, `ExecRestrictedStmt4Test`, `CreateSession4Test`, `CreateSession4TestWithOpt`）；`tidb.go`（4：`ResetStoreForWithTiKVTest`, `DisableStats4Test`, `GetRows4Test`, `ResultSetToStringSlice`）；`txn.go`（6：`enableMockAutoIncIDRetry`, `mockAutoIncIDRetry`, `needMockAutoRandIDRetry`, `decreaseMockAutoRandIDRetryCount`, `ResetMockAutoRandIDRetryCount`, `txnFailFuture.Wait`） | Go testkit 专用或写重试 failpoint mock，不移植 |
| **合计** | **178** | — | `1 DEF.MPP + 177 X = 178` | 与 `119（已有）+ 24（C1）+ 4（C2）= 147` 相加恰好 **325 / 325** |

---

## 4. 既有桩与 P1 继承项清零计划

### 4.1 全仓 `blocked-by:D05.3` 及块内桩处置
| 位置 | 当前标注 | 收口处置 | 归属切片 |
|---|---|---|---|
| `crates/planner/src/core/plan.rs:39` `as_sctx` | `blocked-by:D05.3` | **删除死代码**（全仓 0 调用点），同步从 `data/stubs.tsv` 移除 | Slice C1 |
| `crates/session/src/sessionexpr.rs:872` `OptPropAdvisoryLock` | `blocked-by:D05.3` | 改为正式 `AdvisoryLockPropProvider`（`ReadOnlyAdvisoryLockCtx`：`release_*` 返回 `false`/`0`，仅 `get_advisory_lock`/`is_used_advisory_lock` 返回 `blocked-by:X` `1235`），同步更新 `crates/session/src/tests.rs:3963`、`data/stubs.tsv` 与 `docs/compatibility.md`（仅列 `GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK`） | Slice C1 |
| `crates/session/src/sessionexpr.rs:1181` `sqlExecutorProp` | `blocked-by:D00.3` | 保持 `blocked-by:D00.3`，在注释中补充跟踪 issue 链接 `dulao5/tidb-rs#1526` | Slice C1 |
| `crates/session/src/metrics.rs:6,9` `InitMetricsVars`/`init` | `blocked-by:D14.1` | 改为正式实现（委托 `tidb_metrics::init_session_metrics_vars()`），消除 2 个过时桩 | Slice C1 |
| `crates/session/src/session.rs:7710` `validateStatementInTxn` | `blocked-by:D09.17` | 改标 **`blocked-by:X`**（`D09.17` 整块已为 `X`；只读事务 `1792` 校验本身已完整生效） | Slice C1 |
| `crates/session/src/session.rs:3469` `GetTableCtx` | `blocked-by:X` | 保持 `blocked-by:X`（`D06.4` 已确认读路径 `Table::allocators` 无需 `MutateContext`） | 不变 |

### 4.2 `specs/D05.3-session/tasks.md` 历史 P1 继承项核销
核实 `tasks.md` 全部 4 项 P1 继承条目均已落地：
- `P1-1`（`pkg/expression/sessionexpr/sessionctx.go`）：已标 `[x]`（`crates/session/src/sessionexpr.rs`）。
- `P1-2`（`pkg/expression/expropt/sessionvars.go`）：已于 `PREPARE1` 落地在 `crates/sessionctx/src/expropt/sessionvars.rs`。
- `P1-3`（`pkg/planner/util/debugtrace/base.go` 4 函数）：全部 4 个函数已在 `crates/sessionctx/src/debugtrace.rs:442-493` 标注 `// go:` 落地。
- `P1-4`（`pkg/session/cursor/tracker.go` 8 函数）：全部 8 个函数已于 `TRY-DETACH`（`#1332`）在 `crates/sessionctx/src/cursor.rs:49-130` 标注 `// go:` 落地并接入 `Session::get_cursor_tracker` 与 `ProcessInfo.cursor_tracker`。

### 4.3 `tidb-rs-tracker` `govec` 豁免引用清理（Slice C2 同步）
`D05.3` 写入 `data/blocks_done.tsv` 后，`tidb-rs-tracker` 的 `TestBlockCoverage` 会检查是否仍有豁免理由把 `D05.3` 当作未完成块：
- `govec/domains/sessionvars_pending.go:10-11`（`toSession`：`pkg/session/cursor` 已在 `crates/sessionctx/src/cursor.rs` 移植，更新说明去掉未完成块引用）
- `govec/domains/ctx2b_pending.go:48-49`（`toSessionVars`：已在 `PREPARE1` 移植，更新说明去掉未完成块引用）
- （注：`govec/coverage_test.go:121` 为固定单测夹具，其 `done` 映射不含 `D05.3`，不受结案影响。）

---

## 5. 推荐切片划分（2 个小 PR，每 PR ≤ ~450 非测试行）

| 切片 | 目标分支（示例） | 预计体量 | 范围 | 收口计数 |
|---|---|---:|---|---|
| **Slice C1** | `nora/d053-c1-session-parity` | ~350–450 行（不含测试） | ① `Session::parse_bytes` / `parse_sql`（首次解析前加载全局 `sql_mode`、`parse_duration` 指标、`rollback_on_error` + 脱敏日志，消除 `driver_tidb.rs:1761` `EXTRA`）；② `Session::last_insert_id`（补齐 `InsertID` 回退）；③ `Session::set_global_sys_var`（`INSTANCE` 作用域变量 `SET GLOBAL` 路由、`SYSTEM_VARIABLES_ADMIN` 权限校验、legacy instance scope 告警，非实例 `SET GLOBAL` 保持 `X`）；④ `Session::release_advisory_lock` / `release_all_advisory_locks` + 只读 `AdvisoryLockPropProvider`（`RELEASE_LOCK`/`RELEASE_ALL_LOCKS` 返回 `0`，`GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK` 返回 `1235` `blocked-by:X`）并在 `Session::close` 调用；⑤ `crates/session/src/metrics.rs` 清理 2 个 `D14.1` 桩并接入启动预热；⑥ 归位 `SetTLSState` / `SetCompression{Algorithm,Level}` / `SetPort` / `IsDDLOwner` / `GetDBNames` / `EncodeSessionStates` / `getOomAlarmVariablesInfo` / `recordOnTransactionExecution` 并对齐 `GetPlanCtx` / `GetRangerCtx` / `ExecRestrictedSQL` / `StmtHistory.Count` / `LazyTxn.{pending,validOrPending,changePendingToValid}` 的 `// go:`；⑦ 删除死桩 `as_sctx`，重标 `validateStatementInTxn` 为 `X`，在 `sessionexpr.rs:1181` 链接 `#1526`，更新 `docs/compatibility.md` 与 tracker `block_parts.tsv`/`part_funcs.tsv`/`stubs.tsv` | `+24` 函数（`143/325`），`blocked-by:D05.3` 桩清零（`0`） |
| **Slice C2** | `nora/d053-c2-auth-and-closeout` | ~180–250 行（不含测试） | ① 将 `driver_tidb.rs:1537-1668` 的 4 个协议无关认证方法（`MatchIdentity` / `AuthPluginForUser` / `Auth` / `AuthWithoutVerification`）下沉至 `crates/session/src/session.rs` 并由 `TiDBContext` 委托；② 配套 `tidb-rs-tracker` PR：将 §3 的 178 个函数重划至 `DEF.MPP`（1）与 `X`（177），清理 `govec` 中过时的 `D05.3` pending 引用，登记 `C2` 并在 `data/blocks_done.tsv` 写入 `D05.3	147/147`，通过 `check_blocks_done_converge.py`（`0 missing_files / 0 missing_funcs / 0 own_stubs`） | `+4` 函数，**`D05.3` 整块结案 `147/147`** |

---

## 6. 测试与验证计划

1. **Slice C1 回归与行为单测（含 Rule 17 修复前失败/修复后通过实证）**：
   - **首次解析加载全局 `sql_mode` 回归测试**：新 `Session` 未曾调用 `load_common_global_variables_if_needed()`，全局 `sql_mode = ANSI_QUOTES` 时直接解析 `SELECT "a" FROM t`——修复前按默认模式把 `"a"` 当字符串字面量，修复后按标识符解析（与 Go v8.5.8 逐字一致）；同时验证加载出错时不触发回滚且在解析前直接返回错误。
   - **解析耗时指标与语法错回滚测试**：`Session::parse_bytes` 成功后 `tidb_session_parse_duration_seconds` 计数递增且 `vars.duration_parse > 0`；语法错时挂起事务被 `rollback_on_error()` 回滚且 `stmt_ctx` 记录错误。
   - **`Session::last_insert_id`**：验证 `LastInsertID > 0` 优先返回 `LastInsertID`，`LastInsertID == 0` 时回退 `InsertID`。
   - **`SET GLOBAL` 实例作用域变量测试（R1）**：验证 `SET GLOBAL tidb_general_log = 1` / `SET GLOBAL tidb_slow_log_threshold = ...` 在具权会话中走 `SetExecutor` → `SessionCore::set_global_sys_var` 生效（且无权会话被 `SYSTEM_VARIABLES_ADMIN` 拒绝），同时验证非实例 `SET GLOBAL`（如 `SET GLOBAL max_allowed_packet = ...`）仍被拒绝为 `X`。
   - **Advisory Lock 读写边界测试（R2）**：验证 `RELEASE_LOCK('k')` 与 `RELEASE_ALL_LOCKS()` 返回 `0`，而 `GET_LOCK('k', 0)` / `IS_FREE_LOCK('k')` / `IS_USED_LOCK('k')` 返回 `1235`（`blocked-by:X`）。
   - **`Session::encode_session_states` & `SHOW SESSION_STATES`**：既有 `SHOW SESSION_STATES` / `SET SESSION_STATES` 回归全绿。
   - **静态与仓库检查**：`cargo fmt`、`cargo test --locked -p tidb-metrics -p tidb-sessionctx -p tidb-expression -p tidb-planner -p tidb-executor -p tidb-session -p tidb-server`、`cargo clippy --no-deps --all-targets --locked --keep-going ... -- -D warnings`、全部 8 个 `scripts/check_*.py`（重点确认 `check_one_translation.py` 0 新增重复、`check_stub_ratchet.py` 严格下降）及 `scripts/prototype_not_supported.py --check`。
2. **Slice C2 验证与 E2E**：
   - 全量 `tidb-session` 与 `tidb-server`（含全部 `auth*`、`tls*`、`change_user`、`conn*` 集成测试）通过。
   - 独立 `tiup playground v8.5.8 --kv.binpath "$(tools/tikv-patched.sh)"` 实机对照 Go v8.5.8 验证：新连接首条语句响应集群 `@@global.sql_mode`、`SET GLOBAL tidb_slow_log_threshold`、`RELEASE_LOCK`/`RELEASE_ALL_LOCKS` 返回 `0`、`GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK` 返回 `1235`、`SHOW SESSION_STATES` / `SET SESSION_STATES`、`LAST_INSERT_ID(42)` 及认证握手（`mysql_native_password` / `caching_sha2_password`）。
   - `tidb-rs-tracker` 运行 `python3 scripts/blocks/check_blocks_done_converge.py ../tidb-rs` 与 `go test ./...`（`TestBlockCoverage`），确认 `D05.3` `0 missing_files / 0 missing_funcs / 0 own_stubs`。

---

## 7. 需评审确认点（均无新增用户可见违例）

本次收口不引入任何需要负责人新裁定的用户可见行为偏离（`GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK` 与只读节点 N11 D8 写路径禁令一致；`RELEASE_LOCK`/`RELEASE_ALL_LOCKS` 与 `SET GLOBAL <instance_var>` 对齐 Go v8.5.8 行为；Password auto-lock / Sandbox 沿用已批准的 `D03.1-D1(a)` 与 `D04.1 §6`）。以下 3 项工程方案请评审（Lucky）确认：

1. **切片数**：采用 **2 个小 PR（Slice C1 + Slice C2）** 还是合并为 1 个 PR（总非测试增量约 550–700 行）？推荐拆为 C1/C2 两个小 PR，风险隔离且各自 ≤ 450 行。
2. **`Auth` 4 函数归属**：Slice C2 将 `MatchIdentity` / `AuthPluginForUser` / `Auth` / `AuthWithoutVerification` 从 `crates/server/src/driver_tidb.rs` 下沉至 `crates/session/src/session.rs` 并由 `TiDBContext` 委托（推荐，符合 Go 分层且可直接在 `crates/session` 内收敛），还是保留在 `driver_tidb.rs` 仅加跨文件 `// go: pkg/session/session.go ...`？
3. **`TIDB_DECODE_SQL_DIGESTS`（`sqlExecutorProp`，`blocked-by:D00.3`，跟踪 issue `#1526`）**：确认不混入 `D05.3`，由 `#1526` / `D00.3` 独立跟踪（避免在同步表达式求值中引入 `no-steal` 阻塞风险）。

---

## 8. 自审与评审修订记录（Rule 20）

- **初版自审**：由独立 `pro` 只读子代理对照 Go TiDB v8.5.8（`8b857efa`）、`tidb-rs` 源码及 `tidb-rs-tracker` 台账完成全量自审并收口全部 7 项发现（含 `HasDirtyContent` 保留、`parse_bytes` 严守分层 + `PARSE_INTERNAL` + `is_internal()` 清除 `ModeNoBackslashEscapes` + parser warning 时机、`metrics.rs` `L1` 模式、`encode_session_states` 默认实现等）。
- **评审修订（Lucky #1525 意见收口）**：
  - **R1**：将 `session.SetGlobalSysVar` 从 `X6` 移入 Slice C1（放行 `HasInstanceScope()` 变量，补齐 `PlanBuilder::build_set` `SYSTEM_VARIABLES_ADMIN` 权限校验与 `SetExecutor` 路由，非实例 `SET GLOBAL` 保持 `X`）；核实 Go v8.5.8 全部 27 个 `ScopeInstance` 变量均无 `Aliases`，确认 `SetGlobalSysVarOnly` 保留在 `X6`；
  - **R2**：将 `session.ReleaseAdvisoryLock` 与 `session.ReleaseAllAdvisoryLocks` 从 `X1` 移入 Slice C1（`L2` 恒返 `false`/`0` 并在 `Session::close` 调用），`OptPropAdvisoryLock` 改为只读 `AdvisoryLockPropProvider`（`is_used_advisory_lock` 改返 `Result<u64, Error>` 以对 `GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK` 返 `1235`），`docs/compatibility.md` 仅列上述 3 个函数；
  - **S1**：开立 `dulao5/tidb-rs#1526` 跟踪 `TIDB_DECODE_SQL_DIGESTS`，在 §2.2 与 `sessionexpr.rs:1181` 双向链接并保持 `blocked-by:D00.3`；
  - **措辞修正**：§2.1(1) 明确 `loadCommonGlobalVariablesIfNeeded` 出错时在解析前直接返回且不回滚，仅解析失败时执行 `rollback_on_error()` 与脱敏 `WARN` 日志；
  - **更新计数**：`325 = 119（已有）+ 24（C1）+ 4（C2）+ 1（DEF.MPP）+ 177（X）`，结案目标 `147/147`。
