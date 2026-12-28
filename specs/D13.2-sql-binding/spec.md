# D13.2 SQL binding（spec）

状态：**规格已按负责人拍板定稿（`1B + 2A + 3A + 4A + 5A + 6B`），尚未开块**（tracker 中暂未打开 `D13.2`；写切片开块时需同步重分类 `pkg/executor/bind.go` 的 9 个 `SQLBindExec.*` 函数，见 §2.3）。块：`D13.2`（`P5`，domain `D13 Plan Cache、绑定、Hint`），目标 crate：`tidb-planner`（rank 13，主归属，见 `layers.toml:157-164`），跨层协同 `tidb-metrics`（rank 0）、`tidb-parser`（rank 1）、`tidb-sessionctx`（rank 7）、`tidb-systable`（rank 8）、`tidb-observe`（rank 8）、`tidb-domain`（rank 12）、`tidb-executor`（rank 14）、`tidb-session`（rank 15）、`tidb-server`（rank 16）以及 legacy `poc-domain` / `poc-session`（`tikv-client` 直写适配与路由）。基线：`main@8a12952b`（已合入 `#832` 全局只读 binding 匹配与 `D12.12 SHOW6b` 全局展示能力）。

相关规格：[D13.1 Plan Cache](../D13.1-plancache/spec.md)、[A3 实例级 Plan Cache](../exceptions/A3-plan-cache/spec.md)、[D02.2 parser AST](../D02.2-parser-ast/spec.md)、[D12.12 SHOW](../D12.12-show/spec.md)、[D14.2 statements summary](../D14.2-stmtsummary/spec.md)。

---

## 1. SQL 可达性、已锁定决策与混合集群一致性设计

### 1.1 SQL 语句与运行期入口全量矩阵

下表覆盖 Go TiDB v8.5.8 与当前 Rust `main@8a12952b` 中所有触及 SQL binding 的语句、系统变量、状态变量、协议迁移入口与后台循环。

| 类别 | 语句 / 入口 | Go v8.5.8 位置 | Rust 解析器状态 | Router / 执行路径现状 | 已定归属（`1B+2A+3A+4A+5A+6B`） |
|---|---|---|---|---|---|
| 编译期匹配 | `SELECT` / `SetOpr` / `EXPLAIN <query>` / 预处理 `EXECUTE` | `pkg/planner/optimize.go:260-369`、`pkg/bindinfo/binding_match.go:42-95` | 完整 AST（DML 仍为 `Stmt::Unported`） | 新栈原生匹配并应用 **global** binding（`crates/planner/src/optimize.rs:476-573`、`crates/planner/src/bindinfo.rs:145-281`）；未匹配 **session** binding | **tidb-rs 原生执行**（S1 清零 `binding_boundary` / 6B，S2 补 session 优先） |
| 开关与状态变量 | `tidb_use_plan_baselines`（默认 ON）、`tidb_opt_enable_fuzzy_binding`（默认 OFF）、`@@last_plan_from_binding`（只读）、`tidb_mem_quota_binding_cache`（默认 64 MB）、`tidb_load_binding_timeout`（默认 200 ms）、`tidb_capture_plan_baselines`（默认 OFF）、`tidb_evolve_plan_baselines`（默认 OFF） | `pkg/sessionctx/variable/sysvar.go`、`pkg/sessionctx/variable/tidb_vars.go:258,1479` | 完整 | `crates/sessionctx/src/variable/sysvar_data.rs:265,293,393,457,723,725`、`session_fields.rs:457,494,497,545,548,736`、`session_hooks.rs:101,201,202,2583`、`session_hooks_global.rs:248,575`、`session_hooks_b2.rs:614`；`router/last_stmt.rs:60-61,177,191,214,219` 已同步 `@@last_plan_from_binding`。缺口：`sg_tidb_mem_quota_binding_cache` 只写原子量，未联动缓存容量上限 | **tidb-rs 原生**（S1 补容量联动，S6 接 `tidb_capture_plan_baselines`） |
| 只读查询 | `SHOW [GLOBAL] BINDINGS`（注：Go v8.5.8 `pkg/parser/parser.y:11965-11971` **无 `SHOW_BUILTIN` 语法**；`builtin` 仅用于内部锁行 `builtin_pseudo_sql_for_bind_lock`） | `pkg/executor/show.go:263-264,332-382` | `ShowStmtType::Bindings`（`crates/parser/src/ast.rs:1419`、`crates/parser/grammar/tidb_typed.y:3911`） | `precheck::show_precheck`（`crates/poc/session/src/router/precheck.rs:246-307`）放行至新栈；`executor/src/builder.rs:1902-1951` 调 `sctx.get_all_global_bindings()`（当前 `domain.rs:2396-2405` 每次全量重扫 `mysql.bind_info`，S1 改为读缓存对齐 Go `show.go:338`）并预解析表名；`show.rs:642-680` 按 `VisibleChecker` 过滤 `SelectPriv`（已由 `router/tests.rs:6252` 覆盖） | **tidb-rs 原生执行**（S1 改读缓存 + 修正 `builder.rs:1947` 误报 `D12.15`） |
| 只读查询 | `SHOW [SESSION] BINDINGS` | `pkg/executor/show.go:334-336` | `ShowStmtType::Bindings`（`global_scope = false`） | 放行至新栈（`router/tests.rs:6250-6251`），但 `show.rs:643-645` **硬编码返回空集** | **决策 2A**：S2 接真实 session bindings |
| 只读查询 | `SHOW BINDING_CACHE STATUS` | `pkg/executor/show.go:265-266,384-412` | `ShowStmtType::BindingCacheStatus`（`crates/parser/src/ast.rs:1420`、`restore.rs:1635`） | 已由 `D12.12 SHOW6b` 接通新栈（`builder.rs:2092-2112`、`show.rs:2763-2774`、`domain.rs:2468-2478`、`router/tests.rs:6269`、`session/src/tests/sbtest_results.rs:8330-8345`）；内存占用由 `show.rs:2919-2946` 现算 | **决策 4A**：S1 补 LRU 配额与增量 `mem_usage` |
| 状态变量 | `SHOW [SESSION] STATUS LIKE 'last_plan_binding_update_time'` | `pkg/bindinfo/global_handle.go:175,737-750`（`ScopeSession`） | 完整 | `crates/sessionctx/src/variable/statusvar.rs:67` 已有 `register_statistics`，但 `BindInfoCache` / `Domain` 未注册 provider，当前查不到该变量 | **tidb-rs 原生**（S1 注册） |
| 会话迁移 | `SHOW SESSION_STATES` / `SET SESSION_STATES`（`bindings` 字段） | `pkg/bindinfo/session_handle.go:124-195`、`pkg/session/session.go:4027-4029` | 完整（`SessionStates.bindings`：`crates/sessionctx/src/sessionstates.rs:120,147,358,673-675`） | `encode`（`show.rs:1722-1754`）从未填 `states.bindings`；`decode`（`driver_tidb.rs:1012-1014`、`session.rs:5777-5779`）调 stub `check_session_bindings_for_decode`：空/`null`/`[]` 放行，非空报 `1235 blocked-by:D13.2` | **决策 2A**：S2 完整异步原子编解码（含旧格式兼容） |
| Session 绑定 DDL | `CREATE [SESSION] BINDING ...`、`DROP [SESSION] BINDING ...`（含 `FOR ...`、`FOR ... USING ...`、`USING ...`、`FROM HISTORY`、`FOR SQL DIGEST`） | `pkg/parser/parser.y:14239-14351`、`pkg/planner/core/planbuilder.go:797-837,1013-1078`、`pkg/executor/bind.go:66-96,126-159` | **占位符**：`CreateBindingStmt#0..#2`、`DropBindingStmt#0..#2`（`crates/parser/grammar/tidb_typed.y:4640-4656`） | `router/mod.rs:1196` 命中 `_ => Err(Reason::Kind)`，落入 PoC（PoC 无 binding 实现） | **决策 2A + 1B**：S5 类型化并本地执行（`FROM HISTORY` 在 S6 接解码辅助，受 `cluster_statements_summary` 扫描现状约束，见 §1.4.4） |
| Global 绑定 DDL | `CREATE GLOBAL BINDING ...`、`DROP GLOBAL BINDING ...` | 同上（`GlobalScope = true`） | 同上占位符 | 同上，落入 PoC；`optimize.rs:654` 仅在 `allow_in_read_only_mode` 白名单内识别字符串 `"CreateBindingStmt"` / `"DropBindingStmt"` | **决策 1B**：S4 直写 KV 悲观事务引擎 + S5 语法与 `SQLBindExec` 原生执行（DML binding 因 DML AST 尚未移植显式报 `blocked("D09.15", ...)`） |
| 绑定启停 DDL | `SET BINDING [ENABLED\|DISABLED] FOR ...`（已核实 Go v8.5.8 `pkg/parser/parser.y:14353-14393` **无 `GlobalScope`，只作用于 GLOBAL**，无 `SET SESSION BINDING`） | `pkg/parser/parser.y:14353-14393`、`pkg/planner/core/planbuilder.go:839-873`、`pkg/executor/bind.go:98-124` | **占位符**：`SetBindingStmt#0..#2`（`tidb_typed.y:4658-4661`） | `router/mod.rs:1196` 命中 `Reason::Kind`，落入 PoC | **决策 1B**：S4 悲观锁更新 `status`/`update_time`/`time_index` + S5 语法与 `SQLBindExec` 原生执行 |
| 运维命令 | `ADMIN RELOAD BINDINGS` | `pkg/parser/parser.y:11404-11409`、`pkg/planner/core/planbuilder.go:1728-1729`（提前 return，**绕过第 1750 行 `SuperPriv` 检查**）、`pkg/executor/bind.go:169-171`（调 `LoadFromStorageToCache(true)`） | **占位符**：`AdminStmt#25`（`tidb_typed.y:3771`） | `router/mod.rs:1196` 命中 `Reason::Kind`，落入 PoC | **决策 3A**：S3 复用 `AdminStmt#28` 先例本地全量刷新 `BindInfoCache` |
| 运维/写命令 | `ADMIN FLUSH BINDINGS`、`ADMIN CAPTURE BINDINGS`、`ADMIN EVOLVE BINDINGS` | `pkg/parser/parser.y:11386-11403`、`pkg/planner/core/planbuilder.go:1717-1727`（均提前 return，**无 `SuperPriv` 检查**）、`pkg/executor/bind.go:48-53,161-167` | **占位符**：`AdminStmt#22..#24`（`tidb_typed.y:3768-3770`） | `router/mod.rs:1196` 命中 `Reason::Kind`，落入 PoC | **决策 1B**：S5 接 `FLUSH`（调 S4 `FlushGlobalBindings`）与 `EVOLVE`（对齐 Go v8.5.8 默认报 GA 错误 / `return nil`），S6 接 `CAPTURE`（调 `CaptureBaselines`） |
| 后台循环 | `mysql.bind_info` 周期加载、invalid 回收、auto-capture、GC 物理删除 | `pkg/domain/domain.go:2167-2230`、`pkg/bindinfo/capture.go:86-202` | 不涉及 SQL | `crates/domain/src/domain.rs:2153,2482-2514` 已起 `load_bind_info_loop`（默认 3s 全表直读 KV）；无 invalid 回写、无 capture、无 GC | **决策 1B**：S4 加 `DropInvalidGlobalBinding`（每节点幂等）与 `GCGlobalBinding`（严格受 `is_bindinfo_owner()` 门控，默认 `false` 遵守 `N11` §4.1）；S6 加 `CaptureBaselines`（每节点，依赖 `LockBindInfoSQL`） |

### 1.2 `#832` 与 `D12.12 SHOW6b` 已落地基线审计

当前仓库已具备可用且有测试覆盖的**全局只读 SQL binding** 主链路：

1. **归一化与表名收集（`tidb-parser`）**：
   - `crates/parser/src/bind_norm.rs:23-69` 实现 `normalize_stmt_for_binding`（支持 `SELECT`、`SetOpr`、`EXPLAIN SELECT/SetOpr`，`EXPLAIN SetOpr` 按 Go `norm/normalize.go:90-105` 切片；不支持 DML 节点）。
   - `crates/parser/src/bind_norm.rs:74-88` 实现 `collect_table_names` 与 fail-closed 的 `collect_table_names_checked`（跳过 `*ast.TableName` 子节点以忽略 `AS OF TIMESTAMP` 子查询，见 `crates/parser/tests/binding_norm.rs:17,50,75`）。
   - `crates/parser/src/digester.rs:75,136` 已实现 `normalize_digest_for_binding` / `normalize_for_binding_bytes`（`IN (?)` → `IN (...)`、`IN (ROW(...))` → `IN (...)`）。
   - `crates/parser/src/restore.rs:2262` 支持 `restore_with_default_db` / `restore_without_db`。
2. **共享数据结构与接口反转（`tidb-sessionctx`）**：
   - `crates/sessionctx/src/context.rs:57-124` 定义 `SqlBindingEntry`（含 `invalid: AtomicBool` 与 `compiled_hints: OnceLock<...>`）、`SqlBindingLookup`（`None` / `CacheNotLoaded` / `Candidates`）、`CompiledBindingError`。
   - `crates/sessionctx/src/context.rs:189-203` 在 `DomainAccessor` 上提供 `has_any_enabled_sql_binding` 与 `sql_binding_candidates`。
3. **直读 KV 加载与内存快照（`tidb-domain`）**：
   - `crates/domain/src/bind_info.rs:160-373,464-625` 实现 `BindInfoSnapshot::from_rows`、`BindInfoCache`、`load_bind_info_snapshot_with_loc`（直读 TiKV，跳过 `builtin_pseudo_sql_for_bind_lock` 及 `source/status == "builtin"`，按 `(update_time, create_time)` 归并，`"using"` 归一化为 `"enabled"`，`default_db` 转小写，以 `SnapshotFingerprint` 避免稳态重编译 `HintsSet`）。
   - `crates/domain/src/domain.rs:2153,2366-2514,3745-3765` 启动期 best-effort 首轮加载、锁存首次 `bind_info_time_zone`、`load_bind_info_loop` 周期刷新、以及 `CacheNotLoaded` 检查。已有 8 个测试（`crates/domain/tests/bind_info.rs:171,321,333,409,454,486,548,651`）。
4. **Hint 编译、匹配与优化器接入（`tidb-planner`）**：
   - `crates/planner/src/bindinfo.rs:53-281` 实现 `prepare_entry_hints`、`fuzzy_match_binding_table_name`、`match_sql_binding`（`leastWildcards` 优先级、尊重 `tidb_opt_enable_fuzzy_binding`、`exact_fallback` 保护）、`match_sql_binding_for_plan_cache`。
   - `crates/planner/src/optimize.rs:261-267,476-573` 接入 `optimize_stmt_plan`（`try_fast_plan` 之后、`advise_txn_warmup`/`try_add_extra_limit` 之前匹配；应用后无条件 `bind_hint(..., &origin_hints)` 还原 AST；`blocked`/retry sentinel 时调 `revert_set_var_hints` 不泄漏 `SET_VAR`；失败时仅内存 `mark_invalid()` 并发 `"no plan generated from bindings"`）。已有 12 个测试（`crates/planner/tests/sql_binding.rs` 9 个、`binding_fallback.rs` 3 个）。
5. **只读展示（`tidb-executor` + `tidb-session`）**：
   - `SHOW GLOBAL BINDINGS` 与 `SHOW BINDING_CACHE STATUS` 均已在新栈跑通（`crates/executor/src/show.rs:642-680,2763-2774,2919-2946`、`crates/executor/src/builder.rs:1902-1951,2092-2112`、`crates/session/src/session.rs:3360-3371,3523-3536`）。
6. **1B 写路径可复用基础设施核查（关键事实）**：
   - **`tidb-store` 的 `TikvTxn` 当前为只读**：`crates/store/src/driver/tikv.rs:543-649` 硬编码 `is_read_only() == true`，`commit()` / `rollback()` 仅关闭本地状态且无 `put`/`delete`/`lock_keys`。**但**底层锁定的 `tikv-client`（`client-rust` rev `64abb9e`，`Cargo.toml`）**已具备完整的悲观事务 API**：`TransactionClient::begin_pessimistic()`（`transaction/client.rs:235`）、`TransactionOptions::new_pessimistic()`（`transaction/transaction.rs:1892`）、`lock_keys()`（`:760`，内部调 `pessimistic_lock` 获取 `for_update_ts` 并推进事务 `for_update_ts` `:1075-1280`）、`get_for_update()`（`:299`）、`put()`（`:613`）、`insert()`（`:644`）、`delete()`（`:680`）、`commit()`（`:799`，带 `min_commit_ts >= max(start_ts, for_update_ts) + 1` `:2220-2233`）、`rollback()`（`:873`）；且 `KVStore::client()`（`crates/store/src/driver/tikv.rs:138`）已暴露 `&Arc<TransactionClient>`。
   - **系统表直写先例与行/索引编解码已就绪**：`crates/systable/`（`D06.7`，rank 8）已有 `RowIdAllocator`（`autoid.rs:77`）共享 `m/DB:<db_id>/TID:<table_id>` 计数器；`crates/poc/domain/src/systable_io.rs:40-243`（`TikvSysTables`）演示了 `TableInfo` JSON 校验 + 直写 TiKV 模式（注：其当前仅用乐观事务，且仅在 `examples/systable_cli.rs` 接线，未接入 `tidb-server`）。`crates/tablecodec/src/tablecodec.rs` 已具备 `encode_row` / `encode_old_row`（`:417,440`）、`encode_row_key_with_handle`（`:154`）、`gen_index_key`（`:1340`，含 `truncate_index_values` `:1430` 支持 `original_sql(700), default_db(68)` 前缀截断）、`gen_index_value_portal`（`:1703`）。
   - **Owner 选举硬约束（`N11` §4.1）**：`crates/domain/src/domain.rs:124-128,1956-1970` 强制断言 `enable_owner_election == false`，违反时 `Domain::init` 直接报错。因此 `GCGlobalBinding` 在未修订 `N11` §4.1 并显式启用 `/tidb/bindinfo/owner` 选举前不会主动竞选 owner（混部集群中由 Go TiDB 独占执行 GC）。
   - **Statement Summary 现状（`D14.2` 已落地 v1）**：`crates/observe/src/stmtsummary/statement_summary.rs:124,143,147,148,153,224` 已保存 `normalized_sql`、`sample_sql`、`charset`、`collation`、`plan_hint`、`auth_users`，可直接支撑 `GetMoreThanCntBindableStmt`（S6）。持久化 v2（`GlobalStmtSummary`）仍延后至 `D14.3`（`crates/observe/src/stmtsummary/v2.rs:1-48` 在 `stmt_summary_enable_persistent == true` 时 `enabled()` 返回 `false`）。`crates/infoschema/src/memtables.rs:3050-3052` 仅登记了 `cluster_statements_summary` / `_history` 表名，跨集群远端扫描尚未接通。

**审计发现的 7 项与 Go v8.5.8 的精确差异 / 缺口（S1–S6 逐项清零）：**

1. **无 session binding 支持**：`match_sql_binding` 未查询 session handle，`SHOW SESSION BINDINGS` 恒空，`SET SESSION_STATES` 非空 `bindings` 报 `1235`，`SHOW SESSION_STATES` 不编码 `bindings`（S2 清零）。
2. **无 `tidb_mem_quota_binding_cache` LRU 淘汰与按 digest 回表**：`BindInfoCache` 不淘汰条目，`sg_tidb_mem_quota_binding_cache` 不联动缓存容量；`fuzzyBindingCache.loadFromStore`、`LoadBindingsFromStorage` 未实现（S1 清零）。
3. **无 `last_plan_binding_update_time` 状态变量与 5 个 Prometheus 指标**：`crates/domain/src/domain.rs` 未调 `statusvar::register_statistics`；`crates/metrics/src/` 无 Go `pkg/metrics/bindinfo.go:21-58` 的 5 个指标（S1 清零）。
4. **`from_rows` 归并键与 `sql_digest` 来源略异**：Rust `crates/domain/src/bind_info.rs:184-199` 优先取存储列 `row.sql_digest` 并按 `(effective_digest, row.bind_sql)` 归并；Go `pkg/bindinfo/global_handle.go:573` 始终用 `parser.DigestNormalized(binding.OriginalSQL)` 作为 cache key，且 `pkg/bindinfo/binding.go:79-85` `isSame` 优先比较 `b.ID == rb.ID`（均非空时），否则回退 `b.BindSQL == rb.BindSQL`（S1 对齐）。
5. **`SHOW GLOBAL BINDINGS` 遇到未移植 AST（如 DML binding）时误报 `D12.15`**：`crates/executor/src/builder.rs:1942-1948` 返回 `None` 且未设置 `self.err`，落入 `builder.rs:686-692` 报 `blocked("D12.15", "unported SHOW statement (cluster/placement)")`，而非 `D02.2`/`X`（S1 修复）。
6. **`SHOW GLOBAL BINDINGS` 每次强制全量重扫 `mysql.bind_info`**（`crates/domain/src/domain.rs:2396-2405`）：偏离 Go（`pkg/executor/show.go:338` 读内存缓存），高并发 `SHOW` 放大 KV 扫描，且在决策 4A LRU 淘汰下会与缓存内容不一致（S1 改读 `BindInfoCache::all_bindings()` 缓存，同时消除 `SHOW BINDING_CACHE STATUS` 在 `builder.rs:2095` 的二次重扫）。
7. **写路径与 `ADMIN` 命令未接通**：`ADMIN RELOAD BINDINGS`（S3）、`mysql.bind_info` 悲观写引擎与 invalid-drop/GC/flush（S4）、绑定 DDL / `SET BINDING` / `ADMIN` 执行（S5）、auto-capture 与黑名单（S6）均按已定决策 `1B + 3A` 分片落地。

（注：`stmt.plan_digest` 跨绑定陈旧经核实属于 Go v8.5.8 固有行为，见 §3.3 #1 `go-bug-kept`。）

### 1.3 已锁定的 6 项架构决策（`1B + 2A + 3A + 4A + 5A + 6B`）

| # | 决策主题 | 已定方案 | 核心要点 |
|---|---|---|---|
| **1** | 全局绑定写路径与后台写任务 | **已定 1B（原生移植）** | 在 `tidb-rs` 原生实现 `CREATE/DROP GLOBAL BINDING`、`SET BINDING [ENABLED\|DISABLED]`、`ADMIN FLUSH/CAPTURE/EVOLVE BINDINGS` 及后台 `DropInvalidGlobalBinding` / `GCGlobalBinding`（严格 owner 门控）/ `CaptureBaselines`；写存储采用**专用控制面直接 KV 悲观事务**（复用 `tikv-client` `begin_pessimistic` + `LockBindInfoSQL` 锁行 + `tablecodec` 双二级索引原子维护），**不**打开 `TikvTxn` 通用 DML 写能力，详细协议见 §1.4。注：计划失败的全局 binding 暂只保留节点内存 `mark_invalid()`，不从 `optimize_stmt_plan` 入队写持久 `deleted`（`go-gap` `#1406`，待 binding 相关 planner 路径清零 `blocked-by` 桩且有 Go 错误码对照测试后再恢复入队；混部集群由 Go 节点继续清理无效绑定）。 |
| **2** | Session 级 SQL Binding | **已定 2A（完整）** | 纯内存 `SessionBindingHandle`，S2 先接 `SHOW SESSION BINDINGS` 与 `SESSION_STATES.bindings`（含 `getHintsForSQL` + `paramMarkerChecker.{Enter,Leave}` 异步原子预校验），S5 接 `CREATE/DROP [SESSION] BINDING` DDL（`SET BINDING` 在 Go v8.5.8 仅支持 GLOBAL，归 S4/S5 全局路径）。 |
| **3** | `ADMIN RELOAD BINDINGS` | **已定 3A** | S3 复用 `AdminStmt#28`（`ADMIN FLUSH PLAN_CACHE`，`crates/poc/session/src/router/mod.rs:479-497,1648`）先例路由新栈，调用 `Domain::reload_bind_info().await`（对齐 Go `planbuilder.go:1728-1729` 无额外 `SuperPriv` 检查；对齐 `bind.go:169-171` 做全量刷新）。 |
| **4** | LRU 配额与按 digest 回表 | **已定 4A** | S1 实现 `tidb_mem_quota_binding_cache` LRU 淘汰、`SetGlobal` 容量联动、`evicted: AtomicBool` 零开销守卫、`fuzzy2SQLDigests`、在 `session.rs:5119` 前按 `tidb_load_binding_timeout` 异步预回表（singleflight + 失败仅告警）、`last_plan_binding_update_time` 与 5 个指标。 |
| **5** | 全局缓存同步策略 | **已定 5A** | 保留 `#832` 直接 KV 全量扫描 + `SnapshotFingerprint` 去重（免去读路径时钟偏差与 `time_index` 回表复杂度；注：**写路径**仍按 §1.4 严格维护 `sql_index` 与 `time_index`，以保证混部 Go TiDB 的增量 `USE INDEX (time_index)` 同步与锁行定位完全正确）。 |
| **6** | `binding_boundary` stub | **已定 6B** | S1 严格对齐 Go v8.5.8（`binding_match.go:62-64,86-88`）：`CacheNotLoaded` 静默返回 `Ok(None)`（无需 `rulings.toml` ruling）；`unported_ast` 按根因拆归 `D09.15`（未移植 DML AST）与 `D02.2`（未移植 SELECT AST）；彻底删除 `binding_boundary`。 |

#### 决策 2A 异步原子校验细节（S2）

- Go `session_handle.go:164-170` 对每条反序列化记录调用 `prepareHints(sctx, &record)`（`binding.go:134-184`）；当 `!isFuzzy` 且 `paramMarkerChecker` 未发现占位符（`binding.go:160-169`、`global_handle.go:679-689`）时，调用 `getHintsForSQL(sctx, binding.BindSQL)`（`global_handle.go:579-606`），暂闭 `UsePlanBaselines` 后执行 `EXPLAIN FORMAT='hint' <bind_sql>` 校验表存在性、权限与 hint 合法性。
- Rust 调用链：`Session::decode_session_states`（`crates/session/src/session.rs:5772`）保持同步签名，避免破坏 `crates/session/src/tests.rs:10255` 等单测；S2 在 `Session` 上新增异步入口 `prepare_session_bindings_for_decode(&mut self, bindings_json: &str) -> Result<Vec<SessionBindingEntry>, Error>`，由 `TiDBContext::execute_stmt_inner`（`crates/server/src/driver_tidb.rs:1012`）在 `self.decode_session_states(&states).await?`（`:1015`）**之前** `await` 调用。
- 内部执行 `EXPLAIN FORMAT='hint' <bind_sql>` 时保存并恢复 `vars.use_plan_baselines`（置 `false`）、`vars.in_restricted_sql`（置 `true`），**保持会话当前 `current_db` 不变**（对齐 Go `global_handle.go:579-606`，不临时覆写为 `record.Db`），并隔离 `stmt_ctx` / `last_executed_plan`。
- **原子性**：全部记录先在本地 `Vec<SessionBindingEntry>` 校验完毕，仅在 `driver_tidb.rs:1015`（prepared statements）与 `:1016`（`SessionVars`）均成功后整体提交写入 `SessionBindingHandle`；任一记录失败则整条 `SET SESSION_STATES` 失败且不修改现有会话状态（严格强于 Go `session_handle.go:164-170` 在循环内逐条 `appendSessionBinding` 的做法）。
- **DML / 未移植 AST**：解码遇到 DML binding 时显式返回 `blocked("D09.15", ...)`（未移植 DML AST 归属块，与 `data/stubs.tsv` 一致），遇到未移植 SELECT AST 返回 `blocked("D02.2", ...)`，**严禁静默丢弃**。

#### 决策 4A 异步回表细节（S1）

- Go `fuzzyBindingCache` 在 LRU 淘汰后保留 `fuzzy2SQLDigests` / `sql2FuzzyDigest` 映射（`pkg/bindinfo/binding_cache.go:219-220`）；`loadFromStore`（`:156-188`）经 `LoadBindingsFromStorage`（`global_handle.go:753-775`，`singleflight` + `LoadBindingTimeout`）执行 `WHERE sql_digest = '%s'`（`:782`）回表，失败/超时仅 `WARN` 并追加 `"loading binding from storage takes ..."` warning（`:160-162`）。
- Rust 在 `BindInfoCache` 增加 `evicted: AtomicBool`（未发生淘汰时恒为 `false`，常见路径零开销）与 `fuzzy2SQLDigests`（LRU 淘汰时不删映射）。在 `Session::execute_stmt_started`（`crates/session/src/session.rs:5119`）调用同步 `compiler.compile_retryable_with_raw_span` **之前**，若 `vars.use_plan_baselines && domain.bind_info_cache().has_evicted()`：复用 `PlanCacheStmt.binding_info`（`crates/planner/src/core/plan_cache_utils.rs:303`）或调用 `normalize_stmt_for_binding` 得到 `fuzzy_digest`，查 `missing_sql_digests(fuzzy_digest)`；有 miss 时 `await` `Domain::load_bindings_from_storage(&sql_digest)`（per-digest singleflight + `tokio::time::timeout(Duration::from_millis(vars.load_binding_timeout))`，`0` 值做保护避免零超时误报），超时/出错仅记 `WARN` 不中断查询，成功后写入 LRU 并追加与 Go 一致的 warning。同步 `&dyn DomainAccessor` 内绝不发生阻塞 I/O（保持 `scripts/check_async_blocking.py` 全绿）。

### 1.4 混合集群并发写入一致性与后台任务防冲突设计（决策 1B 核心）

本节针对 **Go TiDB v8.5.8 与 `tidb-rs` 节点共存于同一 TiKV 集群、同时读写 `mysql.bind_info`** 的场景，逐项锁定表结构、锁与事务协议、后台任务归属以及写路径错误/权限一致性。

#### 1.4.1 `mysql.bind_info` 与 `mysql.capture_plan_baselines_blacklist` 精确表结构

核实 Go v8.5.8 `pkg/session/bootstrap.go:294-308,394-400,2278-2288`：

- **`mysql.bind_info`**（无显式主键，使用隐式 `_tidb_rowid`，`ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`）：
  - 列：`original_sql TEXT NOT NULL`、`bind_sql TEXT NOT NULL`、`default_db TEXT NOT NULL`、`status TEXT NOT NULL`、`create_time TIMESTAMP(3) NOT NULL`、`update_time TIMESTAMP(3) NOT NULL`、`charset TEXT NOT NULL`、`collation TEXT NOT NULL`、`source VARCHAR(10) NOT NULL DEFAULT 'unknown'`、`sql_digest VARCHAR(64)`（可空）、`plan_digest VARCHAR(64)`（可空）。
  - **2 个非唯一二级索引（均须在写入时原子维护！）**：
    1. `sql_index(original_sql(N1), default_db(N2))` — 前缀长度索引，新集群为 `(700, 68)`（`bootstrap.go:306`），从旧版本升级的集群为 `(1024, 1024)`（`bootstrap.go:1997`）；**前缀长度必须动态取自 `IndexInfo.columns[i].length`，禁止硬编码**，供 `CreateGlobalBinding` 的 `UPDATE ... WHERE original_sql = ...` 与锁行查找加速。
    2. `time_index(update_time)` — 供 Go `LoadFromStorageToCache(false)` 的 `USE INDEX (time_index) WHERE update_time > '...' ORDER BY update_time, create_time`（`global_handle.go:210,217-219`）增量同步使用。
  - **内建锁行**（`bootstrap.go:2283-2288`）：启动时插入 `original_sql = 'builtin_pseudo_sql_for_bind_lock'`、`bind_sql = 'builtin_pseudo_sql_for_bind_lock'`、`default_db = 'mysql'`、`status = 'builtin'`、`create_time = update_time = '0000-00-00 00:00:00'`、`charset = collation = ''`、`source = 'builtin'`。
- **`mysql.capture_plan_baselines_blacklist`**（`bootstrap.go:394-400`，供 S6 只读加载）：
  - 列：`id BIGINT(64) AUTO_INCREMENT PRIMARY KEY`、`filter_type VARCHAR(32) NOT NULL`、`filter_value VARCHAR(32) NOT NULL`、`KEY idx(filter_type)`。

#### 1.4.2 直接 KV 悲观事务与 `LockBindInfoSQL` 并发串行化协议

Go TiDB 通过 `callWithSCtx(true, ...)`（`global_handle.go:704-734`）在 `BEGIN PESSIMISTIC` 事务内首句执行 `lockBindInfoTable(sctx)`（`:459-463`），即 `LockBindInfoSQL = "UPDATE mysql.bind_info SET source= 'builtin' WHERE original_sql= 'builtin_pseudo_sql_for_bind_lock'"`（`:143`），以对内建锁行的悲观行锁串行化全集群所有全局绑定变更。

`tidb-rs` 在 **S4** 采用**专用控制面 `BindInfoStore` / `BindInfoWriteTxn` 抽象**（在 `tidb-domain` 定义 trait，由 `poc-domain` / `tidb-store` 持有 `Arc<tikv_client::TransactionClient>` 实现，遵循 `D06.7` `tidb-systable` + `systable_io.rs` 与 `D06.4` `state_remote.rs` 先例，**不**把 `TikvTxn` 变为通用可写事务），每笔全局绑定写事务严格按以下步骤执行：

1. **动态解析 `TableInfo` 与形状校验（绝不硬编码 ID 或前缀长度）**：
   - 从 `InfoCache` 读取当前最新 `mysql.bind_info` 的 `TableInfo`（若缺失或 schema 校验失败则 fail-closed 报错）。校验：非 clustered（`!pk_is_handle && !is_common_handle`）、无分区、`shard_row_id_bits == 0`、11 列处于 `StatePublic`、且存在 `sql_index`（接受新集群 `(700, 68)` 或旧升级集群 `(1024, 1024)` 等任意合法 `IndexInfo` 前缀长度）与 `time_index` 两个 `StatePublic` 非唯一二级索引。记录事务开始时的 `TableInfo` JSON（提交前对齐 `systable_io.rs:132-153` 复核未发生 schema 变更，否则回滚报错/重试）。
2. **开启 TiKV 悲观事务、锁死 `LockBindInfoSQL` 内建锁行、并在锁后执行最新当前读（Current Read）**：
   - Go 在悲观事务中执行每条 `UPDATE ... WHERE original_sql = ?` / `WHERE sql_digest = ?` / `DELETE` 时都执行**当前读（读取 `for_update_ts` 最新已提交视图）并悲观锁住每条被修改的 record key**。而在 `tikv-client` 中，`Transaction::get` / `scan` 始终按事务 **`start_ts`** 读取，即使调过 `lock_keys` 也不会推进 `scan` 快照！若只按 `start_ts` 扫描，后到事务 B 在等锁期间无法看到先到事务 A 新插入的行 `R_A`，最终留下两条 `enabled` 记录或触发写冲突。为此 `tidb-rs` 必须严格执行四步协议：
     - **(a) 锁内建锁行**：调用 `client.begin_pessimistic().await`（`tikv-client` `transaction/client.rs:235`）；通过 `sql_index` 前缀 `original_sql = 'builtin_pseudo_sql_for_bind_lock'`（必要时兜底核查表记录）收集全部匹配的锁行 record key `t{tid}_r{rowid}`（常规 1 行，BR 同步后可能多行，见 `global_handle.go:148-151`）。**若找不到任何内建锁行，立即回滚并报错（禁止无锁写入；此项刻意 fail-closed 差异记于 §6.1）**。调用 `txn.lock_keys(lock_record_keys).await`（`transaction/transaction.rs:760`）向 TiKV 申请与 Go `LockBindInfoSQL` 完全相同的悲观锁。
     - **(b) 获锁后取新鲜 PD TSO `ts_r` 做当前读扫描**：在 `lock_keys(lock_record_keys)` **返回成功之后**，调用 `let ts_r = client.current_timestamp().await?`（`crates/store/src/driver/tikv.rs:176`），在 `ts_r` 上构造只读快照 `snap`（`KVStore::get_snapshot(ts_r)` / `client.snapshot(ts_r, TransactionOptions::new_pessimistic())`）发现全部候选行：`CreateGlobalBinding` 按 `sql_index` 扫描 `original_sql` 前缀再核对完整 `original_sql`；`dropGlobalBinding` / `DropInvalidGlobalBinding` / `SetGlobalBindingStatus` 因 `sql_digest` 无索引做表记录扫描；`GCGlobalBinding` 按 `time_index` 扫描 `update_time < now - 10 * Lease` 再过滤 `status == 'deleted'`。
       - **为何在 Async Commit / 1PC 开启时同样成立**：前一个持锁者 A（无论 Go 还是 Rust）只有在提交完成并释放内建锁行的悲观锁之后，B 的 `lock_keys(lock_record_keys)` 才会返回。无论是标准 2PC 还是 Async Commit / 1PC，TiKV 的锁释放都发生在 A 的 `commit_ts` 确定之后（Async Commit 下 `commit_ts` 由 `max(min_commit_ts)` 确定且受 PD 线性化时钟约束，且锁行释放前 commit RPC 已完成或正在按已定 `commit_ts` 异步清理）；因此 B 在获锁后从 PD 新取的线性化时间戳 `ts_r` 必然满足 `ts_r > commit_ts(A)`，且即便 A 的某个非锁行二级键尚处于异步清理窗口，`snap` 在 `ts_r` 读取时 TiKV `ResolveLock` 会按 `min_commit_ts` 解析并暴露 A 的已提交写入，确保 B 100% 看到 A 的全部变更。
     - **(c) 悲观锁住所有待修改/待删除的目标 record key**：对步骤 (b) 筛出的全部待 `UPDATE` / `DELETE` 行，调用 `txn.lock_keys(target_record_keys).await?`（或 `get_for_update`）把每条目标 record key 纳入悲观锁（对齐 Go `UPDATE` / `DELETE` 行为）。这一步推进 `txn` 的 `for_update_ts >= ts_r`，使后续 prewrite 冲突检查以 `for_update_ts` 而非陈旧 `start_ts` 为准，彻底消除“已持锁却撞上 A 刚改过行的 write conflict”。与 TiDB 一致，非唯一二级索引键（`sql_index` / `time_index`）无需加悲观锁。
     - **(d) 冲突/重试与超时**：遇 `ErrLockWaitTimeout`（`crates/store/src/driver/error.rs:58`）按 Go 行为返回锁等待超时错误；遇可重试 TiKV 键冲突/region 错误（有限重试并整笔重启）或 `InfoSchema` 变更则回滚；失败路径必须显式 `txn.rollback().await` 释放全部悲观锁。
3. **原子维护记录键 + 全部二级索引键（行/索引字节级对齐）**：
   - **Record key 与值**：`encode_row_key_with_handle(tid, &Handle::Int(IntHandle(rowid)))`（`tablecodec.rs:154`）与 `encode_row`（`:417`；`RowEncodingConfig::default()` 与 Go `sysSessionPool` 一致写 row format 1，`crates/systable/src/replace.rs:29-33`，Go 与 Rust 对 v1/v2 均可解码，S7 用 govec 字节级核对）。
   - **`sql_index` 键/值**：调用 `gen_index_key(&utc(), &tbl, sql_idx, tid, &mut [orig_sql_datum, default_db_datum], Some(&handle), None)`（`tablecodec.rs:1340`），内部 `truncate_index_values`（`:1430`）按 `sql_idx.columns[i].length` 动态截断（兼容 `(700, 68)` 与旧集群 `(1024, 1024)`）；非唯一索引值由 `gen_index_value_portal`（`:1703`）编码（v0 非 distinct int handle 为单字节 **`'0'`（`0x30`）**，见 `crates/tablecodec/src/tablecodec.rs:1929-1931`）。
   - **`time_index` 键/值**：调用 `gen_index_key(&utc(), &tbl, time_idx, tid, &mut [update_time_datum], Some(&handle), None)` 与 `gen_index_value_portal`。
   - **操作原语对应**：
     - `INSERT`：写 `record` + `sql_index` + `time_index`（3 个 key 同一悲观事务提交，`insert` 设 `presume_not_exists`）。
     - `UPDATE`（变更 `status` / `update_time`）：**写新 `record` + `DELETE` 旧 `time_index` 键 + `PUT` 新 `time_index` 键**（`original_sql` / `default_db` 未变，`sql_index` 不变；若某行 `update_time` 数值意外相同仍以事务语义覆盖）。
     - `DELETE`（仅 `GCGlobalBinding` 物理删除）：**`DELETE` `record` + `DELETE` `sql_index` + `DELETE` `time_index`**。
4. **`_tidb_rowid` 分配（杜绝与 Go 冲突）**：
   - 复用 `tidb-systable::autoid::RowIdAllocator`（`crates/systable/src/autoid.rs:77`），读写与 Go 完全相同的 TiKV meta 计数器 `m / DB:<mysql_db_id> / TID:<bind_info_tid>`（独立乐观 meta 事务重试，对齐 `systable_io.rs:191-242`），保证 Go 与 `tidb-rs` 分配的 `_tidb_rowid` 范围永不重叠。
5. **`update_time` / `create_time` UTC `TIMESTAMP(3)` 语义与时钟偏差说明**：
   - 核实 Go `pkg/session/session.go:1207`：`sysSessionPool` 会话设 `CommonGlobalLoaded = true`，不加载全局 `time_zone` 而保持进程 `time.Local`；`global_handle.go:301,361,426` 用 `types.NewTime(types.FromGoTime(time.Now()), mysql.TypeTimestamp, 3)` 以 `now.String()` 写入 `TIMESTAMP(3)`，TiDB 写入 TiKV 时统一换算为 **UTC** 编码（`time_index` 亦为 UTC 编码）。因此 `tidb-rs` 使用 `SystemTime::now()` 转 UTC `TIMESTAMP(3)` 并以 `utc()` 传入 `encode_row` / `gen_index_key`，在**任何**宿主时区下与 Go TiDB 写入的 TiKV 字节完全一致！
   - Go 读侧 `global_handle.go:202-210` 已带 `timeLagTolerance = 10 * time.Second`（回退 10s 查 `time_index`），可容忍跨节点轻微 NTP 偏差。**注意遗留风险**：Go 写侧 `UPDATE ... WHERE update_time < %?`（`:309,:364,:429`）若两节点时钟偏差超出几毫秒，后写节点的 `now` 可能不大于先写节点的 `update_time` 而跳过更新；按对齐原则默认保持 Go 的 UTC `TIMESTAMP(3)` 与 `< updateTs` 条件，并在 S7 混部测试中明确覆盖 NTP 同步前提（另见 §6.1）。
   - 同时需复核 `crates/domain/src/domain.rs:2366-2377`：`bind_info_time_zone_location()` 当前优先取 `global_var("time_zone")`，而 Go `sysSessionPool` 实际使用 `time.Local`；因 `TIMESTAMP(3)` 在 TiKV 内本就是 UTC，S4 须确保读写路径均以 UTC instant 处理 `update_time`/`create_time`（显示层仅在 `SHOW` 时按会话时区或与 Go `global_handle.go:565-566` 对齐）。
6. **精确行替换 / 软删墓碑 / 物理 GC 语义（逐行核实 Go `global_handle.go`）**：
   - **`CreateGlobalBinding`（`global_handle.go:277-350`）**：先 `prepareHints(sctx, binding)`；锁表后对每条 binding：① 执行等价 `UPDATE mysql.bind_info SET status = 'deleted', update_time = now WHERE original_sql = %? AND update_time < now`（**注意 Go 按 `original_sql` 匹配且不带 `status != 'deleted'` 过滤，与 `dropGlobalBinding` 按 `sql_digest` 不同**）；② 再 `INSERT` 新行（`default_db = strings.ToLower(binding.Db)`，`create_time = update_time = now`）；提交后立即调 `LoadFromStorageToCache(false)`。
   - **`dropGlobalBinding` / `DropGlobalBinding`（`:353-395`）**：若 `sqlDigests` 为空报 `"sql digest is empty"`；锁表后对每个 `sqlDigest` **软删除**（非物理 `DELETE`！）：等价 `UPDATE mysql.bind_info SET status = 'deleted', update_time = now WHERE sql_digest = %? AND update_time < now AND status != 'deleted'`，累加 `affectedRows` 并更新 `time_index` 使 Go 节点的增量同步能看到 `'deleted'` 墓碑并淘汰缓存；提交后调 `LoadFromStorageToCache(false)`。
   - **`SetGlobalBindingStatus`（`:398-434`）**：`newStatus == "disabled"` 时匹配 `oldStatus IN ('using', 'enabled')`；`newStatus == "enabled"` 时匹配 `oldStatus IN ('disabled', 'disabled')`；锁表后更新 `status = newStatus, update_time = now`（条件 `sql_digest = %? AND update_time < now AND status IN (...)`）并维护 `time_index`；提交后调 `LoadFromStorageToCache(false)`。（**注：Go v8.5.8 固有缺陷见 §1.4.4**。）
   - **`GCGlobalBinding`（`:437-451`）**：锁表后**物理 `DELETE`** 满足 `status = 'deleted' AND update_time < now - 10 * Lease`（默认 `Lease = 3s`，即 30s 前的墓碑）的行及其 `sql_index` / `time_index` 键，确保全集群所有节点的增量同步均已消费墓碑后再回收。

#### 1.4.3 混合集群后台任务归属与防双跑矩阵

核实 Go v8.5.8 `pkg/domain/domain.go:2167-2230`（`LoadBindInfoLoop` 与 `globalBindHandleWorkerLoop`）：

| 后台任务 | 触发周期 | Go v8.5.8 是否 Owner-Only | `tidb-rs` 行为（混部 Go + rs） | 并发/双跑安全性分析 |
|---|---|---|---|---|
| `LoadFromStorageToCache(false)` | 每 `bind_info_lease`（默认 `3s`） | **否（每节点）**（`domain.go:2209`） | **每节点**（已有 `domain.rs:2482-2514`） | 纯只读快照扫描，天然无冲突 |
| `DropInvalidGlobalBinding()` | 每 `bind_info_lease`（默认 `3s`） | **否（每节点）**（`domain.go:2213`） | **每节点**（S4 新增） | 各节点仅排空自己的本地 `invalidBindingCache`，经 `LockBindInfoSQL` 悲观锁执行 `UPDATE ... SET status='deleted' WHERE sql_digest=? AND status!='deleted'`，跨节点**完全幂等** |
| `CaptureBaselines()` | 每 `bind_info_lease`，仅当全局 `tidb_capture_plan_baselines == ON` | **否（每节点）**（`domain.go:2215-2218`） | **每节点**（S6 新增，读本地 v1 `StmtSummaryByDigestMap`） | 每节点仅捕获自身流量的热 SQL；写入前查本地缓存跳过 `HasAvailableBinding`，写入经 `LockBindInfoSQL` 串行化。极端并发下若 Go 与 rs 同时捕获同一 `original_sql`，后者在锁内把前者软删再插入自身版本，数据与索引始终一致无损坏 |
| `GCGlobalBinding()` | 每 `100 * bind_info_lease`（默认 `300s`） | **是（Owner-Only）**（`domain.go:2179,2219-2226`；独立 etcd owner `/tidb/bindinfo/owner`，**非** DDL owner） | **严格受 `is_bindinfo_owner()` 门控**（S4 新增） | `crates/domain/src/domain.rs:124-128,1956-1970`（`N11` §4.1）硬断言 `enable_owner_election == false`，因此 `tidb-rs` 的 `is_bindinfo_owner()` **默认恒为 `false`**。混部 Go+rs 集群中只有持有 `/tidb/bindinfo/owner` 的 Go 节点运行 GC，**绝不双跑**。Go 下线后纯 `tidb-rs` 集群接入 `/tidb/bindinfo/owner`（`bindinfo.OwnerKey` / `Prompt = "bindinfo"`，放开 `N11` §4.1 后 Go 与 rs 同键竞选仍保单 owner）的后续工作已登记为 **`#1373`** |

#### 1.4.4 写路径错误码、Warning 与权限检查对齐（Go v8.5.8 逐行核实）

| 语句 | 权限检查（`planbuilder.go`） | 错误 / Warning / 边界行为（Go v8.5.8 实测代码） | `tidb-rs` 对齐约定 |
|---|---|---|---|
| `CREATE [GLOBAL\|SESSION] BINDING FOR ... USING ...` / `USING ...` | **`mysql.SuperPriv`**（`planbuilder.go:1076`） | 先调 `checkHintedSQL`（`:875-892,1054`）：若 `hintsStr == ""` 且 `len(warns) > 0`，将 `warns[0]` 升级为错误；再调 `prepareHints(sctx, binding)`（`binding.go:134-184`）：对非模糊无参绑定执行 `EXPLAIN FORMAT='hint' <bind_sql>`，表不存在/无权限/语法错均直接报错；DML binding 在 `tidb-rs` 因 DML AST 尚未移植显式报 `blocked("D09.15", ...)` | 完整对齐；`erase_last_semicolon` stub 在 S5 清零 |
| `CREATE [GLOBAL\|SESSION] BINDING FROM HISTORY USING PLAN DIGEST ...` | **`mysql.SuperPriv`**（`planbuilder.go:1039`） | 空列表报 `"plan digest is empty"`（`:1019`）；查不到记录报 `"can't find any records for '<pd>' in statement summary"`（`:903`）或 `"can't find any plans for '<pd>'"`（`:968`）；重复 `sql_digest` 发 warning 跳过（`:988-990`）；不完整 hint 发 warning（`:994-997`） | S6 移植 `GetBindableStmtFromCluster` 与构造逻辑；因 `information_schema.cluster_statements_summary` 远端扫描尚未接通（`memtables.rs:3050-3052`），暂显式报 `blocked("D12.13", ...)` |
| `DROP [GLOBAL\|SESSION] BINDING ...` | **`mysql.SuperPriv`**（`planbuilder.go:835`） | 空 digest：global 检查 `len == 0` 报 `"sql digest is empty"`（`global_handle.go:386-388`、`planbuilder.go:822-824`）；session 检查 `slices.Contains(sqlDigests, "")` 报 `"sql digest is empty"`（`session_handle.go:103-105`）。**删除不存在的 binding 不报错**：`affectedRows = 0, err = nil`（`global_handle.go:362-375`、`bind.go:75-77,93-95`） | 完整对齐（含 `AffectedRows`） |
| `SET BINDING [ENABLED\|DISABLED] FOR ...`（仅 GLOBAL） | **`mysql.SuperPriv`**（`planbuilder.go:871`） | 空 digest 报 `"sql digest is empty"`（`:860`）；修改不存在/同状态/`deleted` 行不报错，更新 0 行。**【Go v8.5.8 固有 bug】**：`global_handle.go:398-434` 中命名返回值 `ok bool` **从未被赋值为 `true`**，导致 `SQLBindExec.setBindingStatus`（`bind.go:104-106`）与 `setBindingStatusByDigest`（`:119-121`）在 `err == nil` 时**总是**追加 warning `"There are no bindings can be set the status. Please check the SQL text"` | **已定 `go-bug-kept`**（仅影响 warning，非致命，按负责人 v8.5.8 锚点原则照搬 always-warn，无需 ruling；S5/S7 单测钉住） |
| `ADMIN FLUSH BINDINGS` | **无 `SuperPriv`**（`planbuilder.go:1717-1718` 提前 return，绕过 `:1750`） | 调 `FlushGlobalBindings()`（`global_handle.go:699-702`）：`DropInvalidGlobalBinding()` + `LoadFromStorageToCache(false)` | 完整对齐（S5） |
| `ADMIN CAPTURE BINDINGS` | **无 `SuperPriv`**（`planbuilder.go:1719-1720` 提前 return） | 调 `CaptureBaselines()`（`bind.go:165-167`），内部失败仅打 log 不向 SQL 返回错误 | 完整对齐（S6；若 `stmt_summary_enable_persistent == true` 则因 v2 属 `D14.3` 捕获为空并打 debug/warn） |
| `ADMIN EVOLVE BINDINGS` | **无 `SuperPriv`**（`planbuilder.go:1721-1727` 提前 return） | `config.CheckTableBeforeDrop`（`pkg/config/config.go:120` 默认 `false`）为 `false` 时报错 `"Cannot enable baseline evolution feature, it is not generally available now"`；即使为 `true`，`SQLBindExec.Next`（`bind.go:52-53`）也是 `return nil // not support yet` | 完整对齐（S5） |
| `ADMIN RELOAD BINDINGS` | **无 `SuperPriv`**（`planbuilder.go:1728-1729` 提前 return） | 调 `LoadFromStorageToCache(true)`（`bind.go:169-171`，全量刷新缓存） | 完整对齐（S3，复用 S1 全量快照刷新） |

---

## 2. 107 个 D13.2 函数的完整清单、现状盘点与非 D13.2 胶水边界

清单来源：`/home/admin/src/tidb-rs-tracker/data/func_blocks.tsv` 中全部 `$5 == "D13.2"` 记录（精确 **107** 条，覆盖 10 个 Go 文件）。

### 2.1 处置汇总（已定方案：`1B + 2A + 3A + 4A + 5A + 6B`）

| 处置 | 数量 | 说明 |
|---|---:|---|
| `Port-Done`（基线已移植） | 19 | `#832` 已实现（部分在 S2 扩充 session 路径、S3 接 `ADMIN RELOAD`） |
| `Port-S1`（Slice 1） | 40 | `Binding` 辅助、LRU 缓存与配额（4A）、`last_plan_binding_update_time`、指标与去重统一 |
| `Port-S2`（Slice 2） | 13 | `session_handle.go` 纯内存句柄（10）+ `getHintsForSQL` + `paramMarkerChecker.{Enter,Leave}`（3，2A） |
| `Port-S4`（Slice 4） | 12 | `global_handle.go` 写/锁/软删/GC/invalid 队列/flush（1B 直接 KV 悲观事务） |
| `Port-S6`（Slice 6） | 8 | `capture.go`（5）+ `GenerateBindingSQL`（1）+ `stmtsummary`（2） |
| `Inlined`（已内联/机制替换） | 14 | 原 10 项（`sync.Pool`、`context.Value` key、option closure、`BindLogger` 等）+ `captureFilter.Leave` + `callWithSCtx`/`exec`/`execRows`（直读/直写 KV `BindInfoStore` 替代 Go `sPool` 内部 SQL 封装） |
| `N/A`（仅 Go 测试用） | 1 | `globalBindingHandle.Clear` |
| `X`（107 函数内） | 0 | 1B 后原 24 个 `X` 全部转为 `Port-S4`（12）+ `Port-S6`（8）+ `Inlined`（4）；外部阻断（DML AST、`D14.3` v2 stmtsummary、`D12.13` 远端 cluster 表、`N11` §4.1 GC owner）单独标明于 §1.4 与 §2.3 |
| **合计** | **107** | **19 + 40 + 13 + 12 + 8 + 14 + 1 = 107** |

### 2.2 逐文件全量 107 函数明细表

#### `pkg/bindinfo/binding.go`（11 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 1 | `Binding.isSame` | 79 | 部分（`domain/src/bind_info.rs:191` 按 `(effective_digest, bind_sql)`） | `Port-S1` | S1 | 有 compiled ID 时按 ID 比对，否则回退 `bind_sql` |
| 2 | `Binding.IsBindingEnabled` | 88 | 已移植（`sessionctx/src/context.rs:97`） | `Port-Done` | 基线 | 含 `!self.invalid` 内存失效语义 |
| 3 | `Binding.IsBindingAvailable` | 95 | 缺失 | `Port-S1` | S1 | `SqlBindingEntry::is_binding_available` |
| 4 | `Binding.SinceUpdateTime` | 100 | 缺失 | `Port-S1` | S1 | 补齐辅助方法 |
| 5 | `Bindings.Copy` | 112 | 缺失 | `Port-S1` | S1 | 绑定切片复制辅助 |
| 6 | `HasAvailableBinding` | 120 | 缺失 | `Port-S1` | S1 | 供合并、capture 与测试复用 |
| 7 | `prepareHints` | 134 | 部分（`planner/src/bindinfo.rs:53` 跳过 `EXPLAIN` 校验） | `Port-Done` | 基线 | S2 `DecodeSessionStates` 与 S5 `CreateGlobalBinding`/`CreateSessionBinding` 经 #76/#78/#79 校验 |
| 8 | `merge` | 187 | 部分（内联于 `domain/src/bind_info.rs:173-199`） | `Port-S1` | S1 | 抽离为独立可单测函数 |
| 9 | `removeDeletedBindings` | 214 | 部分（内联于 `domain/src/bind_info.rs:204-207`） | `Port-S1` | S1 | 抽离为独立可单测函数 |
| 10 | `Bindings.size` | 225 | 已内联（`executor/src/show.rs:2919`） | `Port-S1` | S1 | 与 `Binding.size` 一起下沉 `tidb-domain` |
| 11 | `Binding.size` | 234 | 已内联（`executor/src/show.rs:2936-2943`） | `Port-S1` | S1 | 下沉为统一公式（`GO_TYPES_TIME_SIZE = 8`） |

#### `pkg/bindinfo/binding_cache.go`（23 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 12 | `newFuzzyBindingCache` | 79 | 部分（`BindInfoSnapshot`） | `Port-S1` | S1 | S1/S2 统一结构（session 传 `None` loader） |
| 13 | `fuzzyBindingCache.shouldMetric` | 88 | 缺失 | `Port-S1` | S1 | 区分 global 与 session 缓存是否上报指标 |
| 14 | `fuzzyBindingCache.FuzzyMatchingBinding` | 92 | 部分（`candidates` + `planner/src/bindinfo.rs:145`） | `Port-S1` | S1 | 补 Hit/Miss 指标与 LRU miss 语义 |
| 15 | `fuzzyBindingCache.getFromMemory` | 111 | 部分（`planner/src/bindinfo.rs:211-250`） | `Port-Done` | 基线 | S2 接入 session 路径复用同一匹配逻辑 |
| 16 | `fuzzyBindingCache.loadFromStore` | 156 | 缺失 | `Port-S1` | S1 | 仅 LRU 淘汰 miss 时异步预回表（决策 4A） |
| 17 | `fuzzyBindingCache.SetBinding` | 190 | 部分（`domain/src/bind_info.rs:336-347`） | `Port-S1` | S1 | 维护 `fuzzy2SQLDigests` / `sql2FuzzyDigest` |
| 18 | `fuzzyBindingCache.RemoveBinding` | 224 | 缺失 | `Port-S1` | S1 | 同步清理 fuzzy 映射 |
| 19 | `fuzzyBindingCache.Copy` | 243 | 缺失 | `Port-S1` | S1 | 容量感知拷贝（决策 4A） |
| 20 | `bindingCacheKey.Hash` | 302 | 已内联 | `Inlined` | - | Rust 直接以 `String` 为 map key |
| 21 | `calcBindCacheKVMem` | 306 | 已移植（`executor/src/show.rs:2919`） | `Port-S1` | S1 | 下沉 `tidb-domain/src/bind_info.rs` 供淘汰与 SHOW 共用 |
| 22 | `newBindCache` | 312 | 部分（`domain/src/bind_info.rs:472`） | `Port-S1` | S1 | 初始化容量取 `MemQuotaBindingCache` |
| 23 | `bindingCache.get` | 328 | 缺失 | `Port-S1` | S1 | LRU 内部查询 |
| 24 | `bindingCache.set` | 340 | 缺失 | `Port-S1` | S1 | LRU 内部插入、淘汰循环与超配额告警 |
| 25 | `bindingCache.delete` | 367 | 缺失 | `Port-S1` | S1 | LRU 内部删除并扣减 `mem_usage` |
| 26 | `bindingCache.GetBinding` | 381 | 部分（`exact_entries`） | `Port-S1` | S1 | 按 `sql_digest` 查询并更新 LRU |
| 27 | `bindingCache.GetAllBindings` | 390 | 部分（`domain/src/bind_info.rs:391`） | `Port-S1` | S1 | 返回缓存内所有绑定（决策 4A） |
| 28 | `bindingCache.SetBinding` | 403 | 缺失 | `Port-S1` | S1 | 线程安全插入与淘汰 |
| 29 | `bindingCache.RemoveBinding` | 413 | 缺失 | `Port-S1` | S1 | 线程安全删除 |
| 30 | `bindingCache.SetMemCapacity` | 421 | 缺失 | `Port-S1` | S1 | 联动 `tidb_mem_quota_binding_cache` `SetGlobal` |
| 31 | `bindingCache.GetMemUsage` | 430 | 部分（`show.rs:2102` 现算） | `Port-S1` | S1 | 维护增量 `mem_usage` |
| 32 | `bindingCache.GetMemCapacity` | 438 | 部分（`domain.rs:2471` 读原子量） | `Port-S1` | S1 | 从 `BindInfoCache` 读取当前容量 |
| 33 | `bindingCache.CopyBindingCache` | 446 | 缺失 | `Port-S1` | S1 | 拷贝 LRU 缓存（决策 4A） |
| 34 | `bindingCache.Size` | 465 | 部分（`domain/src/bind_info.rs:377`） | `Port-S1` | S1 | 返回缓存 key/条目数 |

#### `pkg/bindinfo/binding_match.go`（9 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 35 | `MatchSQLBindingForPlanCache` | 42 | 已移植（`planner/src/bindinfo.rs:268`） | `Port-Done` | 基线 | 接入 `new_plan_cache_key`（`plan_cache_utils.rs:1479`） |
| 36 | `MatchSQLBinding` | 52 | 已移植（仅 global，`planner/src/bindinfo.rs:145`） | `Port-Done` | 基线 | S2 增加 session 优先 |
| 37 | `matchSQLBinding` | 56 | 已移植（仅 global，`planner/src/bindinfo.rs:145`） | `Port-Done` | 基线 | S2 增加 session 优先 |
| 38 | `fuzzyMatchBindingTableName` | 97 | 已移植（`planner/src/bindinfo.rs:102`、`domain/src/bind_info.rs:633`） | `Port-Done` | 基线 | S1 可去重 `domain` 侧重复实现 |
| 39 | `isFuzzyBinding` | 119 | 已内联（`domain/src/bind_info.rs:251,282`） | `Port-Done` | 基线 | 检查 `schema == "*"` |
| 40 | `CollectTableNames` | 137 | 已移植（`parser/src/bind_norm.rs:74`） | `Port-Done` | 基线 | 另提供 `collect_table_names_checked`（`:85`） |
| 41 | `newCollectTableName` | 157 | 已内联 | `Inlined` | - | 无 `sync.Pool`，栈上 `Vec::new()` |
| 42 | `tableNameCollector.Enter` | 164 | 已移植（`parser/src/bind_norm.rs:90,97`） | `Port-Done` | 基线 | `TableName` 跳过子节点（忽略 `AS OF` 子查询） |
| 43 | `tableNameCollector.Leave` | 173 | 已内联 | `Inlined` | - | 递归遍历无需 `Leave` 回调 |

#### `pkg/bindinfo/capture.go`（6 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 44 | `captureFilter.Enter` | 41 | 未移植 | `Port-S6` | S6 | 黑名单表名匹配（决策 1B） |
| 45 | `captureFilter.Leave` | 59 | 未移植 | `Inlined` | - | Go 仅 `return in, true`，递归遍历无需 `Leave` 回调（同 #43） |
| 46 | `captureFilter.isEmpty` | 63 | 未移植 | `Port-S6` | S6 | 空过滤快速短路 |
| 47 | `ParseCaptureTableFilter` | 68 | 未移植 | `Port-S6` | S6 | 禁 `!`/`@` 通配符并解析 `schema.table` 过滤 |
| 48 | `globalBindingHandle.extractCaptureFilterFromStorage` | 86 | 未移植 | `Port-S6` | S6 | 直读 KV 扫 `mysql.capture_plan_baselines_blacklist` |
| 49 | `globalBindingHandle.CaptureBaselines` | 136 | 未移植 | `Port-S6` | S6 | 调 v1 `GetMoreThanCntBindableStmt` + S4 `CreateGlobalBinding`（每节点，依赖 `LockBindInfoSQL`） |

#### `pkg/bindinfo/global_handle.go`（37 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 50 | `NewGlobalBindingHandle` | 155 | 部分（`domain/src/bind_info.rs:472`、`domain.rs:500`） | `Port-Done` | 基线 | S4 挂载 `BindInfoStore` 与 `invalid_bindings` |
| 51 | `globalBindingHandle.getCache` | 161 | 已内联 | `Inlined` | - | `Domain::bind_info_cache()`（`domain.rs:2327`） |
| 52 | `globalBindingHandle.setCache` | 165 | 已内联 | `Inlined` | - | `BindInfoCache::store`（`bind_info.rs:491`） |
| 53 | `globalBindingHandle.Reset` | 171 | 部分（`BindInfoCache::new`） | `Port-S1` | S1 | 补 `statusvar::register_statistics` 注册 |
| 54 | `globalBindingHandle.getLastUpdateTime` | 178 | 缺失 | `Port-S1` | S1 | 供 `Stats` 读取 |
| 55 | `globalBindingHandle.setLastUpdateTime` | 182 | 缺失 | `Port-S1` | S1 | `store` 新快照时更新最大 `update_time` |
| 56 | `globalBindingHandle.LoadFromStorageToCache` | 187 | 已移植（全量快照，`bind_info.rs:571`、`domain.rs:2381`） | `Port-Done` | 基线 | 决策 5A；S3 接 `ADMIN RELOAD BINDINGS`；S4 写后调刷新 |
| 57 | `globalBindingHandle.CreateGlobalBinding` | 277 | 未移植 | `Port-S4` | S4 | 直写 KV 悲观事务 + `LockBindInfoSQL` + `sql_index`/`time_index` + `RowIdAllocator`（§1.4.2） |
| 58 | `globalBindingHandle.dropGlobalBinding` | 353 | 未移植 | `Port-S4` | S4 | 软删 `status='deleted'` + 更新 `update_time` 与 `time_index` |
| 59 | `globalBindingHandle.DropGlobalBinding` | 385 | 未移植 | `Port-S4` | S4 | 空切片校验 + `dropGlobalBinding` + 刷新缓存 |
| 60 | `globalBindingHandle.SetGlobalBindingStatus` | 398 | 未移植 | `Port-S4` | S4 | 更新 `status`/`update_time`/`time_index`（注意 Go `ok` 恒 `false` bug，§1.4.4） |
| 61 | `globalBindingHandle.GCGlobalBinding` | 437 | 未移植 | `Port-S4` | S4 | 物理删 `status='deleted' AND update_time < now - 10*Lease` + 双索引；严格受 `is_bindinfo_owner()` 门控（§1.4.3） |
| 62 | `lockBindInfoTable` | 459 | 未移植 | `Port-S4` | S4 | `txn.lock_keys` 锁死 `builtin_pseudo_sql_for_bind_lock` record key(s)（§1.4.2） |
| 63 | `newInvalidBindingCache` | 471 | 未移植 | `Port-S4` | S4 | 每节点待回收 invalid 队列 |
| 64 | `invalidBindingCache.add` | 477 | 未移植 | `Port-S4` | S4 | 记录失败绑定供后台软删 |
| 65 | `invalidBindingCache.getAll` | 483 | 未移植 | `Port-S4` | S4 | 读取全部待软删条目 |
| 66 | `invalidBindingCache.reset` | 493 | 未移植 | `Port-S4` | S4 | 清空待软删队列 |
| 67 | `globalBindingHandle.DropInvalidGlobalBinding` | 500 | 未移植 | `Port-S4` | S4 | 排空队列后调 `dropGlobalBinding` + 刷新缓存（每节点幂等） |
| 68 | `globalBindingHandle.AddInvalidGlobalBinding` | 517 | 部分（`sessionctx/src/context.rs:105` `mark_invalid`） | `Port-Done` | 基线 | S4 同时入队 `invalidBindingCache` 以便后台软删回写 |
| 69 | `globalBindingHandle.Size` | 522 | 已移植（`bind_info.rs:377` `enabled_count`） | `Port-Done` | 基线 | S1 对齐 LRU 条目数 |
| 70 | `globalBindingHandle.MatchGlobalBinding` | 528 | 已移植（`bind_info.rs:523` + `planner/src/bindinfo.rs:145`） | `Port-Done` | 基线 | - |
| 71 | `globalBindingHandle.GetAllGlobalBindings` | 533 | 已移植（`bind_info.rs:517`、`domain.rs:2400`） | `Port-Done` | 基线 | 按 `(update_time, create_time)` 降序；S1 改读缓存 |
| 72 | `globalBindingHandle.SetBindingCacheCapacity` | 539 | 缺失 | `Port-S1` | S1 | 联动 `MemQuotaBindingCache`（决策 4A） |
| 73 | `globalBindingHandle.GetMemUsage` | 544 | 部分（`show.rs:2102` 现算） | `Port-S1` | S1 | 暴露给 `BindInfoCache`（决策 4A） |
| 74 | `globalBindingHandle.GetMemCapacity` | 549 | 部分（`domain.rs:2471`） | `Port-S1` | S1 | 暴露给 `BindInfoCache`（决策 4A） |
| 75 | `newBinding` | 554 | 已移植（`bind_info.rs:226-349`） | `Port-Done` | 基线 | `using` → `enabled`、lowercase `db` |
| 76 | `getHintsForSQL` | 579 | 未移植 | `Port-S2` | S2 | `DecodeSessionStates` / S5 `Create*Binding` 异步 `EXPLAIN FORMAT='hint'` 校验 |
| 77 | `GenerateBindingSQL` | 609 | 未移植 | `Port-S6` | S6 | 支持 `SELECT`/`SetOpr`；DML AST 未移植时跳过并返回 `""` |
| 78 | `paramMarkerChecker.Enter` | 679 | 未移植 | `Port-S2` | S2 | `prepareHints(sctx!=nil)` 与 `GenerateBindingSQL` 共用 |
| 79 | `paramMarkerChecker.Leave` | 687 | 未移植 | `Port-S2` | S2 | 同上 |
| 80 | `globalBindingHandle.Clear` | 692 | 未移植 | `N/A` | - | Go 注释标明仅测试用，Rust 直接重建对象 |
| 81 | `globalBindingHandle.FlushGlobalBindings` | 699 | 未移植 | `Port-S4` | S4 | `DropInvalidGlobalBinding()` + `LoadFromStorageToCache(false)` |
| 82 | `globalBindingHandle.callWithSCtx` | 704 | 未移植 | `Inlined` | - | Go 内部会话池封装；Rust 由 `BindInfoStore` 直接执行 KV 快照/悲观事务替代 |
| 83 | `globalBindingHandle.GetScope` | 741 | 缺失 | `Port-S1` | S1 | 实现 `statusvar::Statistics::get_scope`（`ScopeSession`） |
| 84 | `globalBindingHandle.Stats` | 746 | 缺失 | `Port-S1` | S1 | 返回 `last_plan_binding_update_time` |
| 85 | `globalBindingHandle.LoadBindingsFromStorage` | 753 | 缺失 | `Port-S1` | S1 | 按 `sql_digest` 回表 + `load_binding_timeout`（决策 4A） |
| 86 | `globalBindingHandle.loadBindingsFromStorageInternal` | 777 | 缺失 | `Port-S1` | S1 | 直读 KV 过滤 `sql_digest`（决策 4A） |

#### `pkg/bindinfo/session_handle.go`（11 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 87 | `NewSessionBindingHandle` | 62 | 缺失 | `Port-S2` | S2 | 会话初始化创建（决策 2A） |
| 88 | `sessionBindingHandle.appendSessionBinding` | 70 | 缺失 | `Port-S2` | S2 | 写入 session 内存缓存并记 warn |
| 89 | `sessionBindingHandle.CreateSessionBinding` | 79 | 缺失 | `Port-S2` | S2 | 内存创建/覆盖（S5 接 DDL） |
| 90 | `sessionBindingHandle.DropSessionBinding` | 102 | 缺失 | `Port-S2` | S2 | 按 `sql_digest` 删除（S5 接 DDL） |
| 91 | `sessionBindingHandle.MatchSessionBinding` | 113 | 缺失 | `Port-S2` | S2 | `match_sql_binding` 优先查 session |
| 92 | `sessionBindingHandle.GetAllSessionBindings` | 119 | 缺失 | `Port-S2` | S2 | 供 `SHOW [SESSION] BINDINGS` |
| 93 | `sessionBindingHandle.EncodeSessionStates` | 124 | 缺失 | `Port-S2` | S2 | `SHOW SESSION_STATES` 序列化 `bindings` |
| 94 | `sessionBindingHandle.DecodeSessionStates` | 138 | stub（`sessionstates.rs:754`） | `Port-S2` | S2 | 清零 `check_session_bindings_for_decode` |
| 95 | `sessionBindingHandle.decodeOldStyleSessionStates` | 176 | 缺失 | `Port-S2` | S2 | 兼容 v8.0.0 前 `{OriginalSQL,Db,Bindings}` 格式 |
| 96 | `sessionBindingHandle.Close` | 198 | 缺失 | `Port-S2` | S2 | `Session::close`（`session.rs:4788`）释放 |
| 97 | `sessionBindInfoKeyType.String` | 204 | 缺失 | `Inlined` | - | Go `context.Value` key 类型（Rust 为字段） |

#### `pkg/bindinfo/util.go`（2 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 98 | `exec` | 28 | 未移植 | `Inlined` | - | Go `ExecuteInternal` 封装；Rust 由 `BindInfoStore` 直读/直写 KV 与 `Session::execute_stmt`（`getHintsForSQL`）替代 |
| 99 | `execRows` | 34 | 未移植 | `Inlined` | - | Go `ExecRestrictedSQL` 封装；Rust 由 `BindInfoStore` 直读 KV 替代 |

#### `pkg/bindinfo/internal/logutil/logutil.go`（1 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 100 | `BindLogger` | 23 | 已内联 | `Inlined` | - | Rust 直接使用 `tidb_base::log_warn!` |

#### `pkg/bindinfo/norm/normalize.go`（5 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 101 | `WithFuzz` | 33 | 已内联 | `Inlined` | - | Rust 改为 `fuzzy: bool` 参数 |
| 102 | `WithSpecifiedDB` | 40 | 已内联 | `Inlined` | - | Rust 改为 `default_db: &str` 参数 |
| 103 | `NormalizeStmtForBinding` | 49 | 已移植（`parser/src/bind_norm.rs:23`） | `Port-Done` | 基线 | - |
| 104 | `normalizeStmt` | 62 | 已移植（`parser/src/bind_norm.rs:23-69`） | `Port-Done` | 基线 | 注：不支持 DML 节点（AST 仍为 `Stmt::Unported`） |
| 105 | `eraseLastSemicolon` | 122 | 已内联 | `Inlined` | - | Rust AST restore 不含尾分号 |

#### `pkg/util/stmtsummary/statement_summary.go`（2 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 106 | `stmtSummaryByDigestMap.GetMoreThanCntBindableStmt` | 417 | 未移植 | `Port-S6` | S6 | 接 `crates/observe/src/stmtsummary/statement_summary.rs` 本地 v1 map（v2 持久化属 `D14.3`） |
| 107 | `GetBindableStmtFromCluster` | 537 | 未移植 | `Port-S6` | S6 | 纯解码辅助（`cluster_statements_summary` 远端扫描属 `D12.13`，尚未接通） |

### 2.3 非 D13.2 关联函数（端到端接线与 Tracker 重分类边界）

以下函数出现在 `data/func_blocks.tsv` 的其他块中，**不计入上述 107 个 D13.2 函数**，但决策 `1B` 会触及它们：

| Go 文件 | 函数 | Tracker 当前所属块 | 与 1B 方案的关系 |
|---|---|---|---|
| `pkg/executor/bind.go:39-171` | `SQLBindExec.{Next,createSQLBind,dropSQLBind,dropSQLBindByDigest,setBindingStatus,setBindingStatusByDigest,flushBindings,captureBindings,reloadBindings}`（9 个） | **`X`** | **开 S4/S5 切片时需在 tracker PR 中将这 9 个函数由 `X` 重分类入 `D13.2`**，全部在 S5（`reloadBindings` 复用 S3，`captureBindings` 在 S6 接通）实现 |
| `pkg/executor/show.go:332,384` | `ShowExec.fetchShowBind`、`ShowExec.fetchShowBindingCacheStatus`（2 个） | `D12.12` | 已在新栈移植（`crates/executor/src/show.rs:642,2764`）；S2 仅补 `fetch_show_bind` 的 `!global_scope` 分支 |
| `pkg/executor/builder.go:5475` | `executorBuilder.buildSQLBindExec` | `D12.14` | S5 接入 `SQLBindExec` 构建（`CREATE/DROP/SET/ADMIN`） |
| `pkg/planner/core/planbuilder.go:797,839,950,1013,1043` | `buildDropBindPlan`、`buildSetBindingStatusPlan`、`constructSQLBindOPFromPlanDigest`、`buildCreateBindPlanFromPlanDigest`、`buildCreateBindPlan`（5 个） | `D09.16` | S5 接入 `buildCreateBindPlan` / `buildDropBindPlan` / `buildSetBindingStatusPlan`（含 `SuperPriv` 与 `checkHintedSQL`）；S6 接入 `constructSQLBindOPFromPlanDigest` / `buildCreateBindPlanFromPlanDigest`（依赖 `D12.13` cluster stmtsummary 扫描） |
| `pkg/domain/domain.go:2167,2189` | `Domain.LoadBindInfoLoop`、`Domain.globalBindHandleWorkerLoop`（2 个） | `D06.5` | 只读周期加载已落地（`domain.rs:2482`）；S4 扩 `DropInvalidGlobalBinding` 与 owner 门控 `GCGlobalBinding`，S6 扩 `CaptureBaselines` |
| `pkg/parser/ast/misc.go:2109-2288` | `{Create,Drop,Set}BindingStmt.{Restore,Accept}`（6 个） | `D02.1` | 当前为 `Stmt::Unported` 占位符；S5 全部类型化 |
| `pkg/planner/core/preprocess.go:463,471` | `EraseLastSemicolon`、`EraseLastSemicolonInSQL`（2 个） | `D09.0` | `erase_last_semicolon_in_sql` 已移植（`preprocess.rs:1238`）；`erase_last_semicolon` 为 §4 stub，随 S5 清零 |

---

## 3. 与 Plan Cache（D13.1）的交互分析

### 3.1 `NewPlanCacheKey` 编码方式与失效机制

已逐行核对 Go v8.5.8（`pkg/planner/core/plan_cache.go:194-335`、`pkg/planner/core/plan_cache_utils.go:257-340`、`pkg/planner/optimize.go:244-369`）与 Rust（`crates/planner/src/core/plan_cache.rs:379-676`、`crates/planner/src/core/plan_cache_utils.rs:1450-1656`、`crates/planner/src/optimize.rs:454-622`）：

1. **绑定匹配发生在缓存查找之前**：
   - `get_plan_from_plan_cache_with_privs`（`plan_cache.rs:422-438`）→ `new_plan_cache_key`（`plan_cache_utils.rs:1474-1487`）→ `match_sql_binding_for_plan_cache`（`bindinfo.rs:268-281`）。
   - 若匹配到的 binding 含 `IGNORE_PLAN_CACHE` hint，立即返回 `(binding, false, "ignore plan cache by binding")`，调用 `set_skip_plan_cache` 跳过查找与写入缓存，随后在 `generate_new_plan_with_privs` → `optimize_stmt_plan` 中正常应用 binding 并置 `vars.found_in_binding = true`。
   - 否则将匹配到的 **`bind_sql` 原文**写入 `cache_key`（Rust `plan_cache_utils.rs:1560` 用 `key.push_str(&binding)` 长度前缀写入；Go `plan_cache_utils.go:333` 直接追加字节）。
   - `tidb_use_plan_baselines` 关闭时 `match_sql_binding_for_plan_cache` 返回 `""`，与开启且命中绑定时的非空 `bind_sql` 天然区分。
2. **无显式缓存失效（No Explicit Invalidation）**：
   - 全局 binding 新增/修改/禁用/删除（本地写完即调用 `LoadFromStorageToCache(false)` 刷新本节点缓存，其他节点在 `bind_info_lease` 后刷新）或 session binding 新增/删除时，Go 与 Rust **均不主动清空 Plan Cache**；下一次 `EXECUTE` 算出新的 `bind_sql`（或 `""`）自然 miss。
3. **`BindingMatchInfo` 缓存安全性**：
   - `PlanCacheStmt.binding_info`（`plan_cache_utils.rs:303`、Go `plan_cache_utils.go:576`）仅缓存 `fuzzy_digest` 与 `table_names`，仅取决于不可变的 `stmt.prepared_ast.stmt`，不会陈旧。
4. **非预处理 Plan Cache（`tidb_enable_non_prepared_plan_cache`）**：
   - Go（`pkg/planner/optimize.go:295-297`）与 Rust（`crates/planner/src/optimize.rs:495-499`）在 `use_binding == true` 时**均显式跳过**（Rust 中该特性本身属 `EXC.A3` 永久桩）。
5. **Session 优先于 Global（S2 补齐）**：
   - Go `pkg/bindinfo/binding_match.go:82-92` 中 session binding **无条件优先于** global binding（即使通配符更多）。S2 接入后 `new_plan_cache_key` 自动将赢出的 session `bind_sql` 编入 `cache_key`。

### 3.2 命中 vs 未命中时的可观测字段对照

| 字段 / 副作用 | Go 缓存命中 (`plan_cache.go:265-288`) | Rust 缓存命中 (`plan_cache.rs:517-574`) | Go / Rust 缓存未命中 (`optimize.go:351-365` / `optimize.rs:528-547`) |
|---|---|---|---|
| `vars.found_in_binding`（`@@last_plan_from_binding`） | `!bindSQL.empty()` → `true` | `!bind_sql.is_empty()` → `true` | `true`（仅在 binding 优化成功时） |
| `stmt_ctx.bind_sql` | **未设置**（`""`） | **未设置**（`""`） | 设为 `bind_sql` |
| `stmt_ctx.stmt_hints` | 复制 `cachedVal.stmtHints` | 复制 `cached_val.stmt_hints` | 设为 binding 的 `cur_stmt_hints` |
| `"Using the bindSQL: ..."` Note / ExtraNote | 不发出 | 不发出 | 发出（`in_verbose_explain` 入 Note，否则入 ExtraNote） |
| `"The system ignores the hints..."` Warning | 不发出 | 不发出 | 查询自带 table hint 时发出 |
| `origin_hints` AST 还原 | 未修改 AST | 未修改 AST | 无条件还原（避免污染后续 retry / `EXECUTE`） |
| `optimize_stmt` 传入 `info` | `nil`（重算一次） | `None`（`optimize.rs:613`，重算一次） | 同左 |

### 3.3 审计发现的交互缺陷与 Go v8.5.8 固有怪癖

1. **【Go v8.5.8 固有行为 — 照搬并记测试（`go-bug-kept`）】`stmt.plan_digest` 跨绑定陈旧**（Go `pkg/planner/core/plan_cache.go:285,317`；Rust `crates/planner/src/core/plan_cache.rs:559-561`）：
   - 单会话与 A3 实例计划缓存场景下，cache hit 直接复用 `stmt.plan_digest` 而非 `cached_val.plan_digest`；**不在 S1 修复**，在 **S7** 用回归测试钉住。
2. **【缺陷 — S1 修复】`SHOW GLOBAL BINDINGS` 遇未移植 AST 误落入 `D12.15`**（`crates/executor/src/builder.rs:1942-1948,686-692`）：显式设置 `self.err = Some(blocked("D09.15", ...))`（未移植 DML AST）或 `blocked("D02.2", ...)`（未移植 SELECT AST）。
3. **【Go v8.5.8 固有怪癖 — 照搬并记测试】预处理 `PointGet` fast plan 与 binding 顺序**（Go `pkg/planner/optimize.go:250-262`、Rust `crates/planner/src/optimize.rs:462-485`）：`try_fast_plan` 在 `match_sql_binding` 之前运行，miss 时缓存 `PointGet` 至 `key(..., bind_sql)` 而不置 `found_in_binding`，后续 hit 却置 `found_in_binding = true`；在 **S7** 钉住。
4. **【S4 变化点】失败 binding 的 `invalid` 语义**：决策 1B 后，失败的全局 binding 除在内存 `mark_invalid()` 外，同时调用 `AddInvalidGlobalBinding` 入队 `invalidBindingCache`；后台 `DropInvalidGlobalBinding`（每 `bind_info_lease`）或 `ADMIN FLUSH BINDINGS` 经 `LockBindInfoSQL` 将 `mysql.bind_info` 软删为 `'deleted'` 并刷新缓存（与 Go `optimize.go:839-851`、`global_handle.go:500-514` 对齐；不复刻 Go 在 `ScopeGlobal` 下误调 `DropSessionBinding` 的无关小缺陷）。
5. **【文档小瑕疵 — S1 清理】**：`crates/planner/src/core/plan_cache_utils.rs:1466-1468` 重复了一行注释，在 S1 删除。

---

## 4. 现有 3 个 D13.2 Stubs 的归属与清零方案

来源：`/home/admin/src/tidb-rs-tracker/data/stubs.tsv`。

| # | 文件与符号 | 当前行为 | 归属决策 / 切片 | 清零条件 |
|---:|---|---|---|---|
| 1 | `crates/planner/src/bindinfo.rs:binding_boundary`（`:131-133`） | 对 `CacheNotLoaded`、`unported_ast` 与不可归一化 bindable 语句返回 `blocked("D13.2", ...)` | **决策 6B（已定，S1）** | ① `CacheNotLoaded` 静默返回 `Ok(None)`（无需 `rulings.toml` ruling；同步更新 `crates/planner/tests/binding_fallback.rs`）；② `unported_ast` 按根因拆归 `D09.15`（未移植 DML AST）与 `D02.2`（未移植 SELECT AST）；③ **彻底删除 `binding_boundary` 与其 `stubs.tsv` 条目**。 |
| 2 | `crates/planner/src/core/preprocess.rs:erase_last_semicolon`（`:1232-1234`） | 恒返回 `blocked("D13.2", "EraseLastSemicolon (SQL binding)")`；`:1238` 的 `erase_last_semicolon_in_sql` 已移植 | **决策 2A + 1B（S5）** | `CreateBindingStmt` / `DropBindingStmt` / `SetBindingStmt` 类型化并在 `preprocess.rs` 接入 Go `pkg/planner/core/preprocess.go:338-356` 逻辑时，替换为真实去尾分号实现并清零 stub。 |
| 3 | `crates/sessionctx/src/sessionstates.rs:check_session_bindings_for_decode`（`:754-774`） | 空串 / `null` / `[]` 返回 `Ok(())`；非空 JSON 数组返回 `1235 blocked-by:D13.2`（被 `driver_tidb.rs:1012` 与 `session.rs:5777` 调用） | **决策 2A（S2）** | S2 实现 `SessionBindingHandle` `DecodeSessionStates`（含 Go v8.0.0 旧格式兼容）与 `EncodeSessionStates` 后，改由 `driver_tidb.rs:1012` 异步原子预校验写入，**彻底删除该函数与其 `stubs.tsv` 条目**，更新 `crates/server/tests/session_states.rs:355-356`。 |

---

## 5. Crate 分层（N0）、可变性（N13）与 PR 切片计划

### 5.1 N0 Crate 分层与接口反转设计

依据 `layers.toml`（不新增 crate、不修改 rank、不引入循环依赖）：

| Rank | Crate | D13.2 职责 |
|---:|---|---|
| 0 | `tidb-metrics` | （S1）新增 5 个绑定缓存指标（对齐 `pkg/metrics/bindinfo.go:21-58`） |
| 1 | `tidb-parser` | （已有）`bind_norm.rs`、`digester.rs`、`restore.rs`；（S5）类型化 `CreateBindingStmt#0..#2`、`DropBindingStmt#0..#2`、`SetBindingStmt#0..#2` |
| 7 | `tidb-sessionctx` | （已有）`SqlBindingEntry`、`SqlBindingLookup`、`DomainAccessor`、`SessionStates.bindings`、`statusvar::register_statistics`；（S2）新增 `SessionBindingStore` 纯元数据容器/反转接口 |
| 8 | `tidb-systable` | （已有）`autoid::RowIdAllocator`（S4 复用分配 `mysql.bind_info` `_tidb_rowid`，共享 TiKV meta 计数器） |
| 8 | `tidb-observe` | （S6）在 `stmtsummary/statement_summary.rs` 实现本地 v1 `get_more_than_cnt_bindable_stmt` |
| 12 | `tidb-domain` | （已有）`bind_info.rs`、`domain.rs`；（S1）`Binding` 辅助、`calc_bind_cache_kv_mem` 下沉、LRU + `evicted: AtomicBool` + `fuzzy2SQLDigests`、`last_update_time` + `statusvar::Statistics`、按 `sql_digest` 回表 + singleflight、`SHOW GLOBAL BINDINGS` 改读缓存；（S4）定义 `BindInfoStore` / `BindInfoWriteTxn` trait、纯编码与事务编排（`LockBindInfoSQL`、`sql_index` + `time_index` 原子更新、`Create/Drop/SetStatus/GC/InvalidCache/Flush`）、`DropInvalidGlobalBinding` 与 owner 门控 `GCGlobalBinding` 循环；（S6）`capture_plan_baselines_blacklist` 直读 KV + `CaptureBaselines` 调度 |
| 13 | `tidb-planner` | （已有）`bindinfo.rs`、`optimize.rs`、`core/plan_cache*.rs`；（S1）清重复注释、删 `binding_boundary`（6B）；（S2）`SessionBindingHandle`（`prepareHints` + `paramMarkerChecker` + `MatchSessionBinding` + `Encode/DecodeSessionStates`），`match_sql_binding` 接 session 优先；（S5）`preprocess::erase_last_semicolon`、`checkHintedSQL`、`buildCreateBindPlan` / `buildDropBindPlan` / `buildSetBindingStatusPlan`；（S6）`GenerateBindingSQL`、`GetBindableStmtFromCluster` 接线 |
| 14 | `tidb-executor` | （已有）`show.rs`、`builder.rs`；（S1）修 `builder.rs:1947` 误报 `D12.15`；（S2）`fetch_show_bind` `!global_scope` 与 `collect_show_session_states` 编码 `bindings`；（S5）`SQLBindExec` 与 `builder.rs` 接线；（S6）`ADMIN CAPTURE BINDINGS` 与 `FROM HISTORY` 接线 |
| 15 | `tidb-session` | （S1）`get_all_global_bindings` 改读缓存、`execute_stmt_started`（`:5119` 前）异步预回表；（S2）持有 `SessionBindingHandle`、`Session::close` 释放、异步 `prepare_session_bindings_for_decode`；（S3）`admin_reload_bindings`；（S5/S6）`CREATE/DROP/SET/ADMIN` 与 `BindInfoStore` 注入 |
| 16 | `tidb-server` | （S2）`driver_tidb.rs:1012` 异步预校验后原子提交 session bindings；（S4）在启动处将 `poc-domain` 的 `TikvBindInfoStore`（或 `tidb-store` 适配）注入 `Domain` |
| legacy | `poc-domain` / `poc-session` | （S4）`poc-domain` 基于 `Arc<tikv_client::TransactionClient>` 实现 `BindInfoStore`（`begin_pessimistic` + `lock_keys` + `run_meta_txn` 分配 `_tidb_rowid`，遵循 `systable_io.rs` 分层先例，不修改 `TikvTxn` 只读契约）；（S3/S5/S6）`poc-session` `router/mod.rs` 路由 `AdminStmt#25`、`Create/Drop/SetBindingStmt`、`AdminStmt#22..#24` 至新栈 |

注：依赖方向严格满足 `rank(dep) < rank(caller)`；`tidb-domain`（rank 12）不直接依赖 `tikv-client` 或 `tidb-store`（保持纯 `tidb-kv` + trait 反转，由 `tidb-server`/`poc-domain` 在最外层注入实现）。

### 5.2 N13 内部可变性审查

`scripts/check_model_mutability.py` 检查范围（`SCOPE`）为 `crates/model/src`、`crates/parser/src/types/field_type.rs`、`crates/statistics/src`：
- 本块（含 1B 全部写切片 S4–S6）**不修改**上述任一路径中的共享元数据结构；
- `SqlBindingEntry` 的 `invalid: AtomicBool` 与 `compiled_hints: OnceLock<...>`、`BindInfoCache` 与 `invalidBindingCache` 的锁/原子量均在 `SCOPE` 之外；
- `SessionBindingHandle` 为会话私有状态。

### 5.3 PR 切片计划（7 片，每片 `<= ~1.5k` 行，可并行推进）

```mermaid
flowchart LR
  S1["S1: 全局读缓存/LRU/指标/SHOW/6B (~600-900行)"]
  S2["S2: SessionBindingHandle + SESSION_STATES (~800-1100行)"]
  S3["S3: ADMIN RELOAD BINDINGS (~150-250行)"]
  S4["S4: BindInfoStore 悲观写引擎 + 后台任务 (~1100-1450行)"]
  S5["S5: Binding DDL/SET/ADMIN Parser+Plan+Exec (~1000-1400行)"]
  S6["S6: CaptureBaselines + 黑名单 + FROM HISTORY (~700-1000行)"]
  S7["S7: govec + 混部 Go/rs 并发读写 E2E (~500-800行)"]
  S1 --> S3
  S1 --> S4
  S2 --> S5
  S4 --> S5
  S4 --> S6
  S5 --> S6
  S3 --> S7
  S6 --> S7
```

1. **Slice 1 — 全局绑定读缓存对齐、LRU/回表（4A）、可观测性与 `6B` 清零（无依赖，预计 ~600–900 行）**
   - 范围：`Binding` 辅助（`isSame`、`IsBindingAvailable`、`SinceUpdateTime`、`Copy`、`size`、`HasAvailableBinding`、`merge`、`removeDeletedBindings`）；`calcBindCacheKVMem` 下沉 `tidb-domain`；4A LRU 淘汰 + `evicted: AtomicBool` + `fuzzy2SQLDigests` + `SetGlobal` 联动 + `session.rs:5119` 前异步预回表（singleflight + `load_binding_timeout`）；注册 `statusvar::register_statistics`（`last_plan_binding_update_time`）；5 个指标；`SHOW GLOBAL BINDINGS` 改读缓存（更新 `glue.rs:316-324` 与 `crates/domain/tests/bind_info.rs:713-727`）；修 `builder.rs:1947` 误报 `D12.15`；清重复注释；按 **6B** 静默跳过 `CacheNotLoaded`、拆分 `unported_ast` 并**清零 `binding_boundary` stub**。
   - 验收：LRU 淘汰与容量动态调整、首条语句预回表命中且超时不中断查询、`SHOW STATUS LIKE 'last_plan_binding_update_time'`、`SHOW BINDING_CACHE STATUS` `in_cache < in_table`、`SHOW GLOBAL BINDINGS` 零 KV 扫描、DML 报错归属、`binding_fallback.rs` 6B 断言。

2. **Slice 2 — `SessionBindingHandle`、`SHOW SESSION BINDINGS` 与 `SESSION_STATES`（无依赖，可与 S1 并行，预计 ~800–1,100 行）**
   - 范围：`tidb-sessionctx` 反转类型 + `tidb-planner` `SessionBindingHandle`（**13** 个函数：10 个 `session_handle.go` 函数 + `getHintsForSQL` + `paramMarkerChecker.{Enter,Leave}`，含 v8.0.0 旧 JSON 兼容）；`match_sql_binding` 接 session 优先；`Session::close` 释放；`SHOW SESSION BINDINGS` 接线；`SHOW/SET SESSION_STATES` 异步原子预校验（`driver_tidb.rs:1012` 在 `:1015` 前 `await`，保持 `current_db` 不变，隔离 `in_restricted_sql` / `stmt_ctx` / `last_executed_plan`，DML 报 `blocked("D09.15", ...)`、未移植 SELECT AST 报 `blocked("D02.2", ...)`）；**清零 `check_session_bindings_for_decode` stub**。
   - 验收：session 覆盖 global（通配符更多亦优先）、`SHOW SESSION BINDINGS` 权限过滤、新旧 JSON 往返、坏绑定报错且不改现有会话状态/prepared stmts/bindings、DML/未移植 SELECT 显式报错。

3. **Slice 3 — `ADMIN RELOAD BINDINGS` 本地刷新路由（依赖 S1，预计 ~150–250 行）**
   - 范围：`crates/parser/tests/placeholder_labels.rs` 钉住 `AdminStmt#25`；`poc-session` 路由仿照 `AdminStmt#28`；调 `Domain::reload_bind_info().await`（无额外 `SuperPriv` 检查，对齐 Go `planbuilder.go:1728-1729` 与 `bind.go:169-171`）。
   - 验收：router `off`/`fallback`/`strict` 单测、不等 3s lease 立即生效。

4. **Slice 4 — 全局绑定直接 KV 悲观写引擎与后台写任务（依赖 S1，1B 核心，预计 ~1,100–1,450 行）**
   - 范围：在 `tidb-domain` 定义 `BindInfoStore` / `BindInfoWriteTxn` trait 并实现动态 `TableInfo` 形状校验（前缀长度取自 `IndexInfo`，兼容 `(700, 68)` 与 `(1024, 1024)`）、`LockBindInfoSQL` 悲观锁 + **获锁后新鲜 PD TSO `ts_r` 当前读扫描 + 锁定全部待改目标 record key**、`record` + `sql_index` + `time_index` 原子编码维护、UTC `TIMESTAMP(3)` 语义与 **12** 个 `Port-S4` 函数（`CreateGlobalBinding`、`dropGlobalBinding`、`DropGlobalBinding`、`SetGlobalBindingStatus`、`GCGlobalBinding`、`lockBindInfoTable`、`invalidBindingCache` 4 函数、`DropInvalidGlobalBinding`、`FlushGlobalBindings`）；`poc-domain` 实现基于 `Arc<tikv_client::TransactionClient>` 的 `TikvBindInfoStore`（`begin_pessimistic` + `lock_keys` + `current_timestamp` 当前读快照 + `RowIdAllocator` meta 事务，**保持 `TikvTxn` 只读**）；`tidb-server` 注入；`Domain::load_bind_info_loop` 接入每节点幂等 `DropInvalidGlobalBinding` 与严格 `is_bindinfo_owner()` 门控的 `GCGlobalBinding`（遵守 `N11` §4.1 默认 `false`，纯 rs 集群选举后续追踪 **`#1373`**）。同步在 tracker PR 中说明 `pkg/executor/bind.go` 重分类计划。
   - 验收：**rs+rs 并发 `CREATE GLOBAL BINDING` 同一 SQL 交错测试（B 等锁期间 A 提交新行，验证最终仅剩精确 1 条 `enabled` 记录且零写冲突）**、`record` + `sql_index`（分别覆盖 `(700, 68)` 与 `(1024, 1024)` 动态前缀截断及 v0 `'0'` / `0x30` 索引值）+ `time_index`（`UPDATE` 删除旧键）一致性、缺锁行 fail-closed、schema 变更回滚、`RowIdAllocator` 共享计数器无冲突、软删 10-lease 前不被 GC / 10-lease 后仅 owner GC、`is_bindinfo_owner() == false` 绝不运行 GC（代码注释引用 `#1373`）、`AddInvalidGlobalBinding` → `DropInvalidGlobalBinding` 软删闭环。

5. **Slice 5 — Binding DDL / `SET BINDING` / `ADMIN` Parser + PlanBuilder + `SQLBindExec`（依赖 S2 + S4 + `D02.1`/`D09.16`，预计 ~1,000–1,400 行）**
   - 范围：tracker 将 `pkg/executor/bind.go` 9 个函数由 `X` 重分类入 `D13.2`；`tidb-parser` 类型化 `CreateBindingStmt#0..#2`、`DropBindingStmt#0..#2`、`SetBindingStmt#0..#2` 并钉住 `AdminStmt#22..#25`；`preprocess.rs` 实现并**清零 stub `erase_last_semicolon`**；`planbuilder` 实现 `buildCreateBindPlan`、`buildDropBindPlan`、`buildSetBindingStatusPlan`（`SuperPriv` + `checkHintedSQL`）及 `AdminFlushBindings` / `AdminEvolveBindings`（`CheckTableBeforeDrop` 默认 `false` 报错，否则 `return nil`）；`SQLBindExec` 接线 `CREATE/DROP [GLOBAL|SESSION]`、`SET BINDING [ENABLED|DISABLED]`（按 `go-bug-kept` 照搬 always-warn）、`ADMIN FLUSH/EVOLVE/RELOAD`；`poc-session` 路由至新栈；DML binding 显式报 `blocked("D09.15", ...)`。
   - 验收：parser round-trip、权限测试（`CREATE/DROP/SET` 缺 `SuperPriv` 拒绝，`ADMIN FLUSH/CAPTURE/EVOLVE/RELOAD` 无 `SuperPriv` 放行）、错误与 warning 对齐（空 digest、删不存在返回 0 行不报错、`checkHintedSQL` 无效 hint 升级报错、`ADMIN EVOLVE` 报未 GA、`SetGlobalBindingStatus` always-warn `go-bug-kept` 钉死）、`erase_last_semicolon` 清零。

6. **Slice 6 — 自动捕获 `CaptureBaselines`、黑名单、`ADMIN CAPTURE` 与 `FROM HISTORY` 解码（依赖 S4 + S5，预计 ~700–1,000 行）**
   - 范围：**8** 个 `Port-S6` 函数（`capture.go` 5 函数 + `GenerateBindingSQL` + `GetMoreThanCntBindableStmt` + `GetBindableStmtFromCluster`）；`tidb-observe` v1 `StmtSummaryByDigestMap` 查询；直读 KV 扫描 `mysql.capture_plan_baselines_blacklist`（`table`/`user`/`frequency`，禁 `!`/`@`）；`Domain::load_bind_info_loop` 在全局 `tidb_capture_plan_baselines == ON` 时每节点每 `bind_info_lease` 调 `CaptureBaselines`；接通 `ADMIN CAPTURE BINDINGS`（`AdminStmt#23`）；`CreateBindingStmt#2`（`FROM HISTORY`）接线解码逻辑并在 `cluster_statements_summary` 远端扫描未就绪时显式报 `blocked("D12.13", ...)`。
   - 验收：黑名单 `table`/`user`/`frequency` 与非法 `!`/`@` 过滤单测、本地 v1 stmtsummary 捕获生成 `SELECT` binding 并跳过已有 `HasAvailableBinding`、`stmt_summary_enable_persistent == true` 时安全空跑、`GenerateBindingSQL` 对 DML 跳过不 panic、`ADMIN CAPTURE BINDINGS` 端到端测试。

7. **Slice 7 — govec 向量回归与混合集群 Go+rs 并发读写端到端测试（依赖 S1–S6，预计 ~500–800 行）**
   - 范围：govec 向量覆盖 `NormalizeStmtForBinding`、`fuzzyMatchBindingTableName`、`merge`/`removeDeletedBindings`/`Binding.isSame`/`Binding.size`/`calcBindCacheKVMem`、**`mysql.bind_info` record + `sql_index`（含 `(700, 68)` / `(1024, 1024)` 与 `'0'` / `0x30` 索引值）+ `time_index` 与 Go 字节级对照**、`GenerateBindingSQL`、`ParseCaptureTableFilter`；钉住 `stmt.plan_digest` 跨绑定陈旧（§3.3 #1 `go-bug-kept`）、`PointGet` fast-plan 怪癖（§3.3 #3）与 `SetGlobalBindingStatus` always-warn（§1.4.4 `go-bug-kept`）；混部 E2E：① Go 写 ↔ rs 读（`SHOW GLOBAL BINDINGS` / `ADMIN RELOAD`）；② **rs 写 ↔ Go 读**（验证 Go 增量 `USE INDEX (time_index) WHERE update_time > ...` 立即/周期看到 rs 的 `INSERT`/`UPDATE`/`DELETE` 墓碑）；③ **Go+rs 并发 `CREATE GLOBAL BINDING` 同一 SQL**（验证 `LockBindInfoSQL` + `ts_r` 当前读 + 目标 record key 加锁后，最终仅留精确 1 条 `enabled` 行、无丢更新、无 `_tidb_rowid` 冲突、无写冲突）；④ Go 持 `/tidb/bindinfo/owner` 时 rs 绝不执行 `GCGlobalBinding`；⑤ `SESSION_STATES` 迁移与 `CaptureBaselines` 并发捕获幂等性。

---

## 6. 风险、已知差异与验证命令

### 6.1 风险与已知差异

1. **同步热路径禁止阻塞 I/O**：决策 4A 的 `loadFromStore` 必须走 `Session::execute_stmt_started`（`session.rs:5119` 前）异步预回表路径（`evicted: AtomicBool` 守卫 + `tokio::time::timeout(load_binding_timeout)`），严禁在 `match_sql_binding` / `&dyn DomainAccessor` 内阻塞 KV。
2. **混合集群时钟偏差（NTP）**：`update_time` 均按 UTC `TIMESTAMP(3)` 写入；Go 读侧带 `10s` `timeLagTolerance`（`global_handle.go:202`），但 Go 与 `tidb-rs` 写侧的 `WHERE update_time < now` 条件依赖各节点时钟基本同步（ms 级），混部部署须开启 NTP/chrony。
3. **`GCGlobalBinding` 与 `N11` §4.1 边界（后续追踪 `#1373`）**：只要 `tidb-rs` 保持 `enable_owner_election == false`（`domain.rs:1956-1970`），`is_bindinfo_owner()` 恒为 `false`，`GCGlobalBinding` 永不在 `tidb-rs` 上触发，混部绝不双跑。Go TiDB 退役后纯 `tidb-rs` 集群接入 `/tidb/bindinfo/owner`（`bindinfo.OwnerKey` / `Prompt = "bindinfo"`，与 Go 同键竞选仍保单 owner）的后续工作已建单 **`#1373`**。
4. **`SetGlobalBindingStatus` 的 Go v8.5.8 `ok` always-`false` 缺陷（已定 `go-bug-kept`）**：仅影响 warning（非致命），按负责人 v8.5.8 锚点原则照搬 always-warn（无需 ruling），并在 S5/S7 用单测钉住。
5. **缺失内建锁行时的刻意 fail-closed 差异**：`mysql.bind_info` 损坏导致查不到 `builtin_pseudo_sql_for_bind_lock` 行时，Go 的 `UPDATE` 匹配 0 行后继续无锁写入，而 `tidb-rs` 显式回滚并报错（仅损坏表可达，避免静默无锁写坏索引）。
6. **外部依赖暂未打通的能力**：① DML（`INSERT`/`UPDATE`/`DELETE`）binding 因 DML AST 仍为 `Stmt::Unported` 显式报 `blocked("D09.15", ...)`（`SHOW [GLOBAL] BINDINGS` 除外：它只需要表名做 `visibleChecker` 的 SELECT 权限检查，`collect_table_names_checked` 从占位节点的子节点收集表名，遇到不认识的节点仍报错；表名与 Go v8.5.8 AST 的对照见 `crates/parser/tests/dml_table_names.rs`）；② `tidb_stmt_summary_enable_persistent = ON` 时 `stmtsummary v2` 属 `D14.3`（`CaptureBaselines` 返回空）；③ `CREATE BINDING FROM HISTORY` 依赖 `D12.13` 跨集群 `cluster_statements_summary` 扫描（就绪前显式报 `blocked("D12.13", ...)`）。
7. **Placeholder 标签脆弱性**：S3 钉住 `AdminStmt#25`，S5 钉住 `AdminStmt#22..#24` 与 `{Create,Drop,Set}BindingStmt#0..#2`（`crates/parser/tests/placeholder_labels.rs`）。
8. **S1 消除 `SHOW GLOBAL BINDINGS` 全量扫描开销**：改为读 `BindInfoCache::all_bindings()` 缓存，显式刷新交 S3 `ADMIN RELOAD BINDINGS`。

### 6.2 各切片通用验证命令

```bash
# 仓库约束检查（每片必跑）
for s in scripts/check_*.py; do python3 "$s"; done

# 基线测试（S1-S7 增量扩展）
cargo test -p tidb-parser --test binding_norm
cargo test -p tidb-domain --test bind_info
cargo test -p tidb-planner --test sql_binding --test binding_fallback
cargo test -p tidb-server --test session_states
```
