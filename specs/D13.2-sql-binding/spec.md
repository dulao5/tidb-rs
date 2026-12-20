# D13.2 SQL binding（spec）

状态：**仅规格设计，尚未开块**（遵守只读/混部边界与开块前置约定；tracker 中暂未打开 `D13.2`）。块：`D13.2`（`P5`，domain `D13 Plan Cache、绑定、Hint`），目标 crate：`tidb-planner`（rank 13，主归属，见 `layers.toml:157-164`），跨层协同 `tidb-parser`（rank 1）、`tidb-sessionctx`（rank 7）、`tidb-domain`（rank 12）、`tidb-executor`（rank 14）、`tidb-session`（rank 15）、`tidb-server`（rank 16）与 `tidb-metrics`（rank 0）。基线：`main@8a12952b`（已合入 `#832` 全局只读 binding 匹配与 `D12.12 SHOW6b` 全局展示能力）。

相关规格：[D13.1 Plan Cache](../D13.1-plancache/spec.md)、[A3 实例级 Plan Cache](../exceptions/A3-plan-cache/spec.md)、[D02.2 parser AST](../D02.2-parser-ast/spec.md)、[D12.12 SHOW](../D12.12-show/spec.md)、[D14.2 statements summary](../D14.2-stmtsummary/spec.md)。

---

## 1. SQL 可达性先行（Reachability 与只读 / 混部边界）

### 1.1 SQL 语句与运行期入口全量矩阵

下表覆盖 Go TiDB v8.5.8 与当前 Rust `main@8a12952b` 中所有触及 SQL binding 的语句、系统变量、状态变量、协议迁移入口与后台循环。

| 类别 | 语句 / 入口 | Go v8.5.8 位置 | Rust 解析器状态 | Router / 执行路径现状 | 推荐混部归属 |
|---|---|---|---|---|---|
| 编译期匹配 | `SELECT` / `SetOpr` / `EXPLAIN <query>` / 预处理 `EXECUTE` | `pkg/planner/optimize.go:260-369`、`pkg/bindinfo/binding_match.go:42-95` | 完整 AST（DML 仍为 `Stmt::Unported`） | 新栈原生匹配并应用 **global** binding（`crates/planner/src/optimize.rs:476-573`、`crates/planner/src/bindinfo.rs:145-281`）；未匹配 **session** binding | **tidb-rs 原生执行**（S2 补 session 优先） |
| 开关与状态变量 | `tidb_use_plan_baselines`（默认 ON）、`tidb_opt_enable_fuzzy_binding`（默认 OFF）、`@@last_plan_from_binding`（只读）、`tidb_mem_quota_binding_cache`（默认 64 MB）、`tidb_load_binding_timeout`（默认 200 ms）、`tidb_capture_plan_baselines`（默认 OFF）、`tidb_evolve_plan_baselines`（默认 OFF） | `pkg/sessionctx/variable/sysvar.go`、`pkg/sessionctx/variable/tidb_vars.go:258,1479` | 完整 | `crates/sessionctx/src/variable/sysvar_data.rs:265,293,393,457,723,725`、`session_fields.rs:457,494,497,545,548,736`、`session_hooks.rs:101,201,202,2583`、`session_hooks_global.rs:248,575`、`session_hooks_b2.rs:614`；`router/last_stmt.rs:60-61,177,191,214,219` 已同步 `@@last_plan_from_binding`。缺口：`sg_tidb_mem_quota_binding_cache` 只写原子量，未联动缓存容量上限 | **tidb-rs 原生**（S1 补容量联动） |
| 只读查询 | `SHOW [GLOBAL] BINDINGS`（注：Go v8.5.8 `pkg/parser/parser.y:11965-11971` **无 `SHOW_BUILTIN` 语法**；`builtin` 仅用于内部锁行 `builtin_pseudo_sql_for_bind_lock`） | `pkg/executor/show.go:263-264,332-382` | `ShowStmtType::Bindings`（`crates/parser/src/ast.rs:1419`、`crates/parser/grammar/tidb_typed.y:3911`） | `precheck::show_precheck`（`crates/poc/session/src/router/precheck.rs:246-307`）放行至新栈；`executor/src/builder.rs:1902-1951` 调 `sctx.get_all_global_bindings()`（当前 `domain.rs:2396-2405` 每次全量重扫 `mysql.bind_info`，S1 改为读缓存对齐 Go `show.go:338`）并预解析表名；`show.rs:642-680` 按 `VisibleChecker` 过滤 `SelectPriv`（已由 `router/tests.rs:6252` 覆盖） | **tidb-rs 原生执行**（S1 改读缓存 + 修正 `builder.rs:1947` 误报 `D12.15`） |
| 只读查询 | `SHOW [SESSION] BINDINGS` | `pkg/executor/show.go:334-336` | `ShowStmtType::Bindings`（`global_scope = false`） | 放行至新栈（`router/tests.rs:6250-6251`），但 `show.rs:643-645` **硬编码返回空集** | **决策 2A**：S2 接真实 session bindings |
| 只读查询 | `SHOW BINDING_CACHE STATUS` | `pkg/executor/show.go:265-266,384-412` | `ShowStmtType::BindingCacheStatus`（`crates/parser/src/ast.rs:1420`、`restore.rs:1635`） | 已由 `D12.12 SHOW6b` 接通新栈（`builder.rs:2092-2112`、`show.rs:2763-2774`、`domain.rs:2468-2478`、`router/tests.rs:6269`、`session/src/tests/sbtest_results.rs:8330-8345`）；内存占用由 `show.rs:2919-2946` 现算 | **tidb-rs 原生执行**（决策 4A 在 S1 补 LRU 配额） |
| 状态变量 | `SHOW [SESSION] STATUS LIKE 'last_plan_binding_update_time'` | `pkg/bindinfo/global_handle.go:175,737-750`（`ScopeSession`） | 完整 | `crates/sessionctx/src/variable/statusvar.rs:67` 已有 `register_statistics`，但 `BindInfoCache` / `Domain` 未注册 provider，当前查不到该变量 | **tidb-rs 原生**（S1 注册） |
| 会话迁移 | `SHOW SESSION_STATES` / `SET SESSION_STATES`（`bindings` 字段） | `pkg/bindinfo/session_handle.go:124-195`、`pkg/session/session.go:4027-4029` | 完整（`SessionStates.bindings`：`crates/sessionctx/src/sessionstates.rs:120,147,358,673-675`） | `encode`（`show.rs:1722-1754`）从未填 `states.bindings`；`decode`（`driver_tidb.rs:1012-1014`、`session.rs:5777-5779`）调 stub `check_session_bindings_for_decode`：空/`null`/`[]` 放行，非空报 `1235 blocked-by:D13.2` | **决策 2A**：S2 完整编解码（含旧格式兼容） |
| Session 绑定 DDL | `CREATE [SESSION] BINDING ...`、`DROP [SESSION] BINDING ...`（含 `FOR ...`、`FOR ... USING ...`、`USING ...`、`FROM HISTORY`、`FOR SQL DIGEST`） | `pkg/parser/parser.y:14239-14351`、`pkg/planner/core/planbuilder.go:797-837,1013-1078`、`pkg/executor/bind.go:66-96,126-159` | **占位符**：`CreateBindingStmt#0..#2`、`DropBindingStmt#0..#2`（`crates/parser/grammar/tidb_typed.y:4640-4656`） | `router/mod.rs:1196` 命中 `_ => Err(Reason::Kind)`，落入 PoC（PoC 无 binding 实现） | **决策 2A**：S4 类型化并本地执行 session 分支（`FROM HISTORY` 依赖 cluster stmtsummary，归 `X`） |
| Global 绑定 DDL | `CREATE GLOBAL BINDING ...`、`DROP GLOBAL BINDING ...` | 同上（`GlobalScope = true`） | 同上占位符 | 同上，落入 PoC；`optimize.rs:654` 仅在 `allow_in_read_only_mode` 白名单内识别字符串 `"CreateBindingStmt"` / `"DropBindingStmt"` | **决策 1A**：永久 `X`（混部路由 Go TiDB） |
| 绑定启停 DDL | `SET BINDING [ENABLED\|DISABLED] FOR ...`（已核实 Go v8.5.8 `pkg/parser/parser.y:14353-14393` **无 `GlobalScope`，只作用于 GLOBAL**，无 `SET SESSION BINDING`） | `pkg/parser/parser.y:14353-14393`、`pkg/planner/core/planbuilder.go:839-873`、`pkg/executor/bind.go:98-124` | **占位符**：`SetBindingStmt#0..#2`（`tidb_typed.y:4658-4661`） | `router/mod.rs:1196` 命中 `Reason::Kind`，落入 PoC | **决策 1A**：永久 `X`（混部路由 Go TiDB） |
| 运维命令 | `ADMIN RELOAD BINDINGS` | `pkg/parser/parser.y:11404-11409`、`pkg/planner/core/planbuilder.go:1728-1729`（注：提前 return，**绕过第 1750 行 `SuperPriv` 检查**）、`pkg/executor/bind.go:169-171` | **占位符**：`AdminStmt#25`（`tidb_typed.y:3771`） | `router/mod.rs:1196` 命中 `Reason::Kind`，落入 PoC | **决策 3A**：S3 复用 `AdminStmt#28` 先例本地刷新 `BindInfoCache` |
| 运维/写命令 | `ADMIN FLUSH BINDINGS`、`ADMIN CAPTURE BINDINGS`、`ADMIN EVOLVE BINDINGS` | `pkg/parser/parser.y:11386-11403`、`pkg/planner/core/planbuilder.go:1717-1727`、`pkg/executor/bind.go:48-53,161-167` | **占位符**：`AdminStmt#22..#24`（`tidb_typed.y:3768-3770`） | `router/mod.rs:1196` 命中 `Reason::Kind`，落入 PoC | **决策 1A**：永久 `X`（混部路由 Go TiDB） |
| 后台循环 | `mysql.bind_info` 周期加载、invalid 回收、auto-capture、GC 物理删除 | `pkg/domain/domain.go:2167-2230`、`pkg/bindinfo/capture.go:86-202` | 不涉及 SQL | `crates/domain/src/domain.rs:2083,2148-2156,2482-2514` 已起 `load_bind_info_loop`（默认 3s 全表直读 KV）；无 invalid 回写、无 capture、无 GC | **读循环保留**；写任务（invalid-drop / capture / GC）永久 `X`（决策 1A） |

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
   - `crates/domain/src/domain.rs:2083,2148-2156,2366-2514,3744-3765` 启动期 best-effort 首轮加载、锁存首次 `bind_info_time_zone`、`load_bind_info_loop` 周期刷新、以及 `CacheNotLoaded` fail-closed 检查。已有 8 个测试（`crates/domain/tests/bind_info.rs:171,321,333,409,454,486,548,651`）。
4. **Hint 编译、匹配与优化器接入（`tidb-planner`）**：
   - `crates/planner/src/bindinfo.rs:53-281` 实现 `prepare_entry_hints`、`fuzzy_match_binding_table_name`、`match_sql_binding`（`leastWildcards` 优先级、尊重 `tidb_opt_enable_fuzzy_binding`、`exact_fallback` 保护）、`match_sql_binding_for_plan_cache`。
   - `crates/planner/src/optimize.rs:261-267,476-573` 接入 `optimize_stmt_plan`（`try_fast_plan` 之后、`advise_txn_warmup`/`try_add_extra_limit` 之前匹配；应用后无条件 `bind_hint(..., &origin_hints)` 还原 AST；`blocked`/retry sentinel 时调 `revert_set_var_hints` 不泄漏 `SET_VAR`；失败时仅内存 `mark_invalid()` 并发 `"no plan generated from bindings"`）。已有 12 个测试（`crates/planner/tests/sql_binding.rs` 9 个、`binding_fallback.rs` 3 个）。
5. **只读展示（`tidb-executor` + `tidb-session`）**：
   - `SHOW GLOBAL BINDINGS` 与 `SHOW BINDING_CACHE STATUS` 均已在新栈跑通（`crates/executor/src/show.rs:642-680,2763-2774,2919-2946`、`crates/executor/src/builder.rs:1902-1951,2092-2112`、`crates/session/src/session.rs:3360-3371,3523-3536`）。

**审计发现的 7 项与 Go v8.5.8 的精确差异 / 缺口：**

1. **无 session binding 支持**：`match_sql_binding` 未查询 session handle，`SHOW SESSION BINDINGS` 恒空，`SET SESSION_STATES` 非空 `bindings` 报 `1235`，`SHOW SESSION_STATES` 不编码 `bindings`。
2. **无 `tidb_mem_quota_binding_cache` LRU 淘汰与按 digest 回表**：`BindInfoCache` 不淘汰条目，`sg_tidb_mem_quota_binding_cache` 不联动缓存容量；`fuzzyBindingCache.loadFromStore`、`LoadBindingsFromStorage` 未实现。
3. **无 `last_plan_binding_update_time` 状态变量与 5 个 Prometheus 指标**：`crates/domain/src/domain.rs` 未调 `statusvar::register_statistics`；`crates/metrics/src/` 无 Go `pkg/metrics/bindinfo.go:21-58` 的 5 个指标。
4. **`from_rows` 归并键与 `sql_digest` 来源略异**：Rust `crates/domain/src/bind_info.rs:184-199` 优先取存储列 `row.sql_digest` 并按 `(effective_digest, row.bind_sql)` 归并；Go `pkg/bindinfo/global_handle.go:573` 始终用 `parser.DigestNormalized(binding.OriginalSQL)` 作为 cache key，且 `pkg/bindinfo/binding.go:79-85` `isSame` 优先比较 `b.ID == rb.ID`（均非空时），否则回退 `b.BindSQL == rb.BindSQL`。
5. **`SHOW GLOBAL BINDINGS` 遇到未移植 AST（如 DML binding）时误报 `D12.15`**：`crates/executor/src/builder.rs:1942-1948` 返回 `None` 且未设置 `self.err`，落入 `builder.rs:686-692` 报 `blocked("D12.15", "unported SHOW statement (cluster/placement)")`，而非 `D02.2`/`D13.2`（`fallback` 下仍正常回退，但 `strict` 错误码归属不准）。
6. **`SHOW GLOBAL BINDINGS` 每次强制全量重扫 `mysql.bind_info`**（`crates/domain/src/domain.rs:2396-2405`）：偏离 Go（`pkg/executor/show.go:338` 读内存缓存，最多滞后 3s），高并发 `SHOW` 会放大 KV 扫描，且在决策 4A LRU 淘汰下会与缓存内容不一致；**S1 明确改为读 `BindInfoCache::all_bindings()` 缓存**（显式刷新交给 Slice 3 `ADMIN RELOAD BINDINGS`；同时消除 `SHOW BINDING_CACHE STATUS` 在 `builder.rs:2095` 的二次重扫）。
7. **`ADMIN RELOAD BINDINGS` 未接通本地刷新**：落入 PoC。

（注：原列为差异 #8 的 `stmt.plan_digest` 跨绑定陈旧经核实属于 Go v8.5.8 固有行为，见 §3.3 #1 `go-bug-kept`。）

### 1.3 需负责人拍板的 6 项架构边界决策

#### 决策 1：全局绑定写路径与后台写任务（`CREATE/DROP GLOBAL BINDING`、`SET BINDING`、`ADMIN FLUSH/CAPTURE/EVOLVE`、capture/GC/invalid-drop）

- **Option A（推荐）：永久标记 `X`（只读节点架构边界），由混部 Go TiDB 写入 `mysql.bind_info`，tidb-rs 只读同步消费。**
  - 依据：写 `mysql.bind_info` 依赖 `BEGIN PESSIMISTIC` + `LockBindInfoSQL` 锁行事务、`UPDATE`/`DELETE` DML 写路径、etcd owner（`GCGlobalBinding`）、以及 `mysql.capture_plan_baselines_blacklist` + `stmtsummary v2`（`D14.2` 未做）。tracker 中 `pkg/executor/bind.go` 的 9 个 `SQLBindExec.*` 函数已全部标记为 `X`。
  - 代价：混部集群内全局绑定 DDL 必须经路由/代理发往 Go TiDB；`invalid` 绑定仅在 tidb-rs 内存中失效，不回写 `mysql.bind_info`。
  - 对 107 函数计数影响：`capture.go`（6）、`util.go`（2）、`statement_summary.go`（2）及 `global_handle.go` 中 **14** 个写/锁/内部 SQL/invalid 队列函数共 **24 个**归 `X`（`getHintsForSQL` 与 `paramMarkerChecker.{Enter,Leave}` 因 `DecodeSessionStates` 校验已归 `Port-S2`，见 §2.1）。
- **Option B：在 tidb-rs 原生实现 `mysql.bind_info` 写入与后台 capture/GC。**
  - 代价：违背只读节点边界，强依赖 D05.4 写事务、D09.16/D12.14 写执行器、etcd owner 选举，并需重开 `pkg/executor/bind.go` 的 9 个 `X` 函数。

#### 决策 2：Session 级 SQL Binding（`SessionBindingHandle`、`SHOW SESSION BINDINGS`、`SESSION_STATES.bindings`、`CREATE/DROP [SESSION] BINDING`）

- **Option A（推荐）：在 tidb-rs 本地完整移植纯内存 `SessionBindingHandle`，先接 `SESSION_STATES` 与 `SHOW SESSION BINDINGS`（Slice 2），再按需接 `CREATE/DROP [SESSION] BINDING` DDL（Slice 4，注：`SET BINDING` 在 Go v8.5.8 仅支持 GLOBAL，仍归决策 1A）。**
  - 依据：零 KV 写入、会话隔离；彻底解除 TiProxy 连接迁移的 `1235 blocked-by:D13.2` 阻断；清零 `check_session_bindings_for_decode` 与（含 Slice 4 时）`erase_last_semicolon` 两个 stub；补齐 `MatchSQLBinding`「session 优先于 global」的语义对齐。
  - 变体 **A-lite**：若暂不想改动 `tidb-parser` 生成代码，可仅合入 Slice 2（10 个 `session_handle.go` 函数 + `getHintsForSQL` / `paramMarkerChecker.{Enter,Leave}` 3 个校验函数 + `SHOW SESSION BINDINGS` + `SESSION_STATES` 往返），将 `CREATE/DROP [SESSION] BINDING` DDL（Slice 4）延后至 `D02.1`/`D09.16` 联动。
  - **`DecodeSessionStates` 执行 `getHintsForSQL` 的具体异步路径与原子性**：
    - Go `session_handle.go:164-170` 对每条反序列化记录调用 `prepareHints(sctx, &record)`（`binding.go:134-184`）；当 `!isFuzzy` 且 `paramMarkerChecker` 未发现占位符（`binding.go:160-169`、`global_handle.go:679-689`）时，调用 `getHintsForSQL(sctx, binding.BindSQL)`（`global_handle.go:579-606`），在暂闭 `UsePlanBaselines` 后执行 `EXPLAIN FORMAT='hint' <bind_sql>` 校验表存在性、权限与 hint 合法性。
    - 核实当前 Rust 调用链：`Session::decode_session_states`（`crates/session/src/session.rs:5772`）目前是同步 `pub fn`，而 `TiDBContext::execute_stmt_inner`（`crates/server/src/driver_tidb.rs:999`）、`TiDBContext::decode_session_states`（`driver_tidb.rs:1234`）以及 `Session::execute_stmt`（`session.rs:4809`）均为 `async fn`。因此 S2 在 `Session` 上新增异步入口 `prepare_session_bindings_for_decode(&mut self, bindings_json: &str) -> Result<Vec<SessionBindingEntry>, Error>`（保持 `Session::decode_session_states` 同步签名，不破坏 `crates/session/src/tests.rs:10255` 等单测），由 `driver_tidb.rs:1012` 在 `self.decode_session_states(&states).await?`（`:1015`）**之前** `await` 调用。
    - 内部执行 `EXPLAIN FORMAT='hint' <bind_sql>` 时保存并恢复 `vars.use_plan_baselines`（置 `false`）、`vars.in_restricted_sql`（置 `true` 以隔离审计）、`vars.current_db`（临时设为 `record.Db`），并隔离 `stmt_ctx` / `last_executed_plan` 以免污染外层 `SET SESSION_STATES` 状态。
    - **原子性保证**：全部记录在本地 `Vec<SessionBindingEntry>` 中校验通过后，仅在 `driver_tidb.rs:1015`（prepared statements）与 `:1016`（`SessionVars`）均成功后才整体提交写入 `SessionBindingHandle`。任一记录校验失败（表不存在、无权限、不支持的 hint 等）均令整条 `SET SESSION_STATES` 失败，不修改现有 session bindings、prepared statements 或会话变量（对齐 `crates/sessionctx/src/sessionstates.rs:472` `*self = out` 原子替换语义，且严格强于 Go `session_handle.go:164-170` 在循环内逐条 `appendSessionBinding` 的做法）。
  - **S2 中 DML / 未移植 AST 的 session binding 处理**：Go 允许 `UPDATE`/`DELETE`/`INSERT` session binding，但 `tidb-rs` 将 DML 解析为 `Stmt::Unported`，无法 `EXPLAIN` 也无法归一化。S2 在解码 `SET SESSION_STATES` 遇到此类记录时 **必须显式报错**：写路径 DML 返回 `blocked("X", ...)`，未移植 SELECT AST 返回 `blocked("D02.2", ...)`，且不修改会话状态——**严禁静默丢弃任何 binding**。
  - 对 107 函数计数影响：`session_handle.go` 中 **10 个** + `global_handle.go` 中 `getHintsForSQL`（#76）与 `paramMarkerChecker.{Enter,Leave}`（#78, #79）**3 个** = **13 个**归 `Port-S2`（另 `sessionBindInfoKeyType.String` 归 `Inlined`；`X`: 27 → 24）。
- **Option B：Session binding 不移植，继续交 Go TiDB / PoC，非空 `SessionStates.bindings` 持续返回 `1235 blocked-by:D13.2`。**
  - 代价：曾在 Go TiDB 上建过 session binding 的会话无法经 TiProxy 迁入 tidb-rs；`check_session_bindings_for_decode` stub 无法清零；`Port-S2` 13 个函数改为暂缓/延后。

#### 决策 3：`ADMIN RELOAD BINDINGS`（`AdminStmt#25`）

- **Option A（推荐）：在 tidb-rs 本地执行，复用 `AdminStmt#28`（`ADMIN FLUSH PLAN_CACHE`，`crates/poc/session/src/router/mod.rs:479-497,1648`）先例，直接调 `Domain::reload_bind_info().await`。**
  - 依据：纯本节点内存缓存刷新，无 KV 写入；与 Go `pkg/planner/core/planbuilder.go:1728-1729` 一致（提前 return，无额外 `SuperPriv` 校验）；可立即生效而不必等待 3s `bind_info_lease`。
  - 对 107 函数计数影响：不增加新函数（复用基线 `LoadFromStorageToCache` 的 `Domain::reload_bind_info`）。
- **Option B：继续命中 `Reason::Kind` 交 PoC（不支持/报错）。**
  - 代价：运维修改 `mysql.bind_info` 后无法立即刷新 tidb-rs 匹配缓存（`SHOW GLOBAL BINDINGS` 虽会刷新，但语义不直观）。

#### 决策 4：`SHOW BINDING_CACHE STATUS` 与 `tidb_mem_quota_binding_cache` LRU 淘汰

- **Option A（推荐）：保留现有 `SHOW BINDING_CACHE STATUS`，并在 `BindInfoCache` 中补齐 `tidb_mem_quota_binding_cache` LRU 淘汰、`SetGlobal` 容量联动、`loadFromStore`（按 `sql_digest` 直扫 KV）、`last_plan_binding_update_time` 状态变量与 5 个指标。**
  - 依据：防止极端规模 `mysql.bind_info` 撑爆节点内存；保证 `bindings_in_cache <= bindings_in_table`、`memory_usage <= memory_quota` 与 Go 对齐。
  - **具体异步回表路径（保证首条语句命中且不阻塞 tokio worker）**：
    - Go 的 `fuzzyBindingCache` 在 LRU 淘汰后保留 `fuzzy2SQLDigests` / `sql2FuzzyDigest` 映射（`pkg/bindinfo/binding_cache.go:219-220`）；`getFromMemory`（`:120-150`）遍历 `fuzzy2SQLDigests[fuzzyDigest]` 并调用 `bindingCache.GetBinding(sqlDigest)`，返回 `nil` 时将 `sqlDigest` 加入 `missingSQLDigest`；`loadFromStore`（`:156-188`）随后通过 `LoadBindingsFromStorage`（`global_handle.go:753-775`，`singleflight` + `time.After(LoadBindingTimeout)`）执行 `WHERE sql_digest = '%s'`（`global_handle.go:782`）回表，失败/超时仅 `WARN` 并继续（不中断用户查询），结束后追加 `"loading binding from storage takes ..."` warning（`:160-162`）。
    - 在 Rust 中，`BindInfoCache` 新增 `evicted: AtomicBool`（全量行能放入 `tidb_mem_quota_binding_cache` 时恒为 `false`，**常见未淘汰路径零额外开销**）及与 Go 同构的 `fuzzy2SQLDigests`（LRU 淘汰时不删除映射）。
    - 核实全部在线编译入口：`optimize_stmt_for_explain`（`crates/planner/src/optimize.rs:261-266`）已关闭 binding；`optimize_stmt`（`crates/executor/src/compiler.rs:125`）与 `get_plan_from_plan_cache_with_privs`（`crates/planner/src/optimize.rs:996`）均经由 `Compiler::compile_retryable_with_raw_span`，其在 `tidb-session` 中唯一异步调用点为 `Session::execute_stmt_started`（`crates/session/src/session.rs:5018-5128`，第 `5119` 行，位于 `load_stmt_tables` `:5056` 之后）。
    - 因此，在 `session.rs:5119` 调用同步 `compiler.compile_retryable_with_raw_span` **之前**，若 `vars.use_plan_baselines && domain.bind_info_cache().has_evicted()`：
      1. 复用 `get_prepared_stmt`（`session.rs:5032`）取得 `PlanCacheStmt.binding_info`（`crates/planner/src/core/plan_cache_utils.rs:303`）中的 `(fuzzy_digest, table_names)`（未缓存或非 `EXECUTE` 的 `SELECT`/`SetOpr`/`EXPLAIN <query>` 调用 `normalize_stmt_for_binding` 计算）；
      2. 无阻塞查询 `BindInfoCache::missing_sql_digests(fuzzy_digest)` 检查 `fuzzy2SQLDigests[fuzzy_digest]` 中被淘汰的 `sql_digest`；
      3. 若存在 miss，在进入同步 `get_plan_from_plan_cache_with_privs` / `optimize_stmt_plan` **之前** `await` `Domain::load_bindings_from_storage(&sql_digest)`（per-digest inflight 合并对齐 Go `syncBindingSingleflight` at `global_handle.go:759`），外包 `tokio::time::timeout(Duration::from_millis(vars.load_binding_timeout), ...)`（默认 200 ms，`crates/sessionctx/src/variable/session_fields.rs:457,1073`；`0` 值做保护避免零超时误报），超时或出错仅记 `WARN` 不中断查询，将成功回表的条目归并去删后写入 LRU 缓存，并在结束时追加与 Go 一致的 `"loading binding from storage takes ..."` warning。
    - 效果：(a) **首条语句**即使用回表后的 binding（与 Go 行为严格一致）；(b) 同步 `&dyn DomainAccessor` 内绝不发生阻塞 I/O（`scripts/check_async_blocking.py` 保持全绿）；(c) `fuzzy2SQLDigests` 给出精确的 `sql_digest`（注：需与 §1.2 缺口 4 同步对齐 Go `global_handle.go:573` 的 `DigestNormalized(OriginalSQL)` 与 `:782` 存储列 `sql_digest`）。
  - 对 107 函数计数影响：`Port-S1` = **40 个**（§2.1）。
- **Option B：保留 `#832` 无淘汰全量不可变快照（仅补 `last_plan_binding_update_time`、`Binding` 辅助方法与 5 个指标，LRU/回表方法标 `N/A`）。**
  - 依据：生产 `mysql.bind_info` 通常为 KB–MB 级（远小于默认 64 MB），全量 `Arc<BindInfoSnapshot>` 原子替换无锁竞争，且天然免疫 Go 自己承认的 `fuzzy2SQLDigests` 淘汰不一致问题（`pkg/bindinfo/binding_cache.go:219-220`）。
  - **明确的用户可见差异（需裁定）**：无 LRU 淘汰，因此仅当 `tidb_mem_quota_binding_cache` 被设置为小于 `mysql.bind_info` 内存占用时，`SHOW BINDING_CACHE STATUS` 的 `bindings_in_cache` / `memory_usage` 与 cache-miss 超时告警会偏离 Go v8.5.8；**若选 4B，必须在 `docs/testing/rulings.toml` 中登记显式 ruling**。
  - 对 107 函数计数影响：**23 个**函数从 `Port-S1` 转为 `N/A`（`binding_cache.go` 中 18 个 LRU/copy/loadFromStore 函数 + `global_handle.go` 中 `GetMemCapacity`、`GetMemUsage`、`SetBindingCacheCapacity`、`LoadBindingsFromStorage`、`loadBindingsFromStorageInternal` 共 5 个，详见 §2.1 备选计数）。

#### 决策 5：全局缓存同步策略（全量扫描快照 vs `time_index` 增量扫描）

- **Option A（推荐）：保留 `#832` 直接 KV 全量扫描 + `SnapshotFingerprint` 去重。**
  - 依据：绕开 Go `update_time` 时钟偏差（Go `global_handle.go:196-210` 不得不加 10s `timeLagTolerance`）；无需维护 `time_index` 二级索引编码与回表；稳态下 `fingerprint` 未变则复用原 `Arc<BindInfoSnapshot>` 与已编译 `HintsSet`。
- **Option B：按 Go `global_handle.go:210-219` 实现 `time_index` 增量扫描。**
  - 代价：仅在 `mysql.bind_info` 达到数万行以上时才有带宽收益，引入时钟偏差窗口与二级索引解码复杂度。

#### 决策 6：`crates/planner/src/bindinfo.rs:binding_boundary`（`CacheNotLoaded` 与 `unported_ast`）

- **Option A（推荐）：保留 `CacheNotLoaded` 作为永久运行期 fail-closed 护栏（从 `stubs.tsv` 的 `temporary` 迁出或改为明确护栏语义）；将 `unported_ast` 按根因拆分为 `D02.2`（未移植 SELECT AST）与 `X`（DML 绑定不会在只读节点执行）。**
  - 依据：避免启动窗口或首轮加载失败时静默忽略全局绑定、产生错误执行计划。
  - **明确的用户可见差异（需裁定）**：启动窗口内首轮 `mysql.bind_info` 加载完成前返回 `CacheNotLoaded` 错误，与 Go v8.5.8（`pkg/bindinfo/binding_match.go:62-64,86-88` 静默跳过 binding 并正常返回查询结果）存在**用户可见行为差异**；因此选择 **6A** 必须在 `docs/testing/rulings.toml` 登记显式 ruling（而 **6B** 无需 ruling 即可对齐 Go，并可选叠加启动加载屏障）。
- **Option B：严格对齐 Go v8.5.8，在 `CacheNotLoaded` 时静默返回 `Ok(None)` 并删除 `binding_boundary`（无需 ruling）。**
  - 代价：首轮 `mysql.bind_info` 加载未完成或暂败期间可能静默绕过绑定（除非同步把 `server.rs:986` 风格的启动前等待扩到 `bind_info`）。

---

## 2. 107 个 D13.2 函数的完整清单、现状盘点与非 D13.2 胶水边界

清单来源：`/home/admin/src/tidb-rs-tracker/data/func_blocks.tsv` 中全部 `$5 == "D13.2"` 记录（精确 **107** 条，覆盖 10 个 Go 文件）。

### 2.1 处置汇总（推荐方案：决策 1A + 2A + 4A）

| 处置 | 数量 | 说明 |
|---|---:|---|
| `Port-Done`（基线已移植） | 19 | `#832` 已实现（部分将在 S2 扩充 session 路径、S3 接 `ADMIN RELOAD`） |
| `Port-S1`（Slice 1） | 40 | `Binding` 辅助、LRU 缓存与配额（4A）、`last_plan_binding_update_time`、指标与去重统一 |
| `Port-S2`（Slice 2） | 13 | `session_handle.go` 纯内存句柄（10）+ `getHintsForSQL` + `paramMarkerChecker.{Enter,Leave}`（3，2A） |
| `Inlined`（已内联/语言差异） | 10 | `sync.Pool`、`context.Value` key、option closure、`BindLogger` 等 |
| `X`（永久写路径/后台任务） | 24 | `capture.go`、`util.go`、write/lock/GC/invalid-drop、capture/history summary（1A） |
| `N/A`（仅 Go 测试用） | 1 | `globalBindingHandle.Clear` |
| **合计** | **107** | **19 + 40 + 13 + 10 + 24 + 1 = 107** |

**备选决策对计数的精确影响：**
- 若选 **决策 2B**（不做 session binding）：`Port-S2` 13 个转为 `Deferred`/`X`（`Port-S2`: 13 → 0）。
- 若选 **决策 4B**（不做 LRU 淘汰与按 digest 回表）：`binding_cache.go` 中 18 个（`CopyBindingCache`、`GetAllBindings`、`GetBinding`、`GetMemCapacity`、`GetMemUsage`、`RemoveBinding`、`SetBinding`、`SetMemCapacity`、`Size`、`delete`、`get`、`set`、`fuzzyBindingCache.Copy`、`RemoveBinding`、`SetBinding`、`loadFromStore`、`newBindCache`、`newFuzzyBindingCache`）+ `global_handle.go` 中 5 个（`GetMemCapacity`、`GetMemUsage`、`SetBindingCacheCapacity`、`LoadBindingsFromStorage`、`loadBindingsFromStorageInternal`）共 **23 个**由 `Port-S1` 转为 `N/A`（`Port-S1`: 40 → 17，`N/A`: 1 → 24；仅保留 `Binding` 辅助 9 + `calcBindCacheKVMem` + `FuzzyMatchingBinding` 指标 + `shouldMetric` + `Reset/GetScope/Stats/getLastUpdateTime/setLastUpdateTime` 5 = 17）。

### 2.2 逐文件全量 107 函数明细表

#### `pkg/bindinfo/binding.go`（11 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 1 | `Binding.isSame` | 79 | 部分（`domain/src/bind_info.rs:191` 按 `(effective_digest, bind_sql)`） | `Port-S1` | S1 | 有 compiled ID 时按 ID 比对，否则回退 `bind_sql` |
| 2 | `Binding.IsBindingEnabled` | 88 | 已移植（`sessionctx/src/context.rs:97`） | `Port-Done` | 基线 | 含 `!self.invalid` 只读节点内存失效语义 |
| 3 | `Binding.IsBindingAvailable` | 95 | 缺失 | `Port-S1` | S1 | `SqlBindingEntry::is_binding_available` |
| 4 | `Binding.SinceUpdateTime` | 100 | 缺失 | `Port-S1` | S1 | 补齐辅助方法 |
| 5 | `Bindings.Copy` | 112 | 缺失 | `Port-S1` | S1 | 绑定切片复制辅助 |
| 6 | `HasAvailableBinding` | 120 | 缺失 | `Port-S1` | S1 | 供合并与测试复用 |
| 7 | `prepareHints` | 134 | 部分（`planner/src/bindinfo.rs:53` 跳过 `EXPLAIN` 校验） | `Port-Done` | 基线 | S2 `DecodeSessionStates` 调用 `prepareHints(sctx!=nil)`，非模糊无参绑定经 #76/#78/#79 校验（决策 2A） |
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
| 16 | `fuzzyBindingCache.loadFromStore` | 156 | 缺失 | `Port-S1` | S1 | 仅 LRU 淘汰 miss 时回表（决策 4A，注意 async 边界） |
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
| 38 | `fuzzyMatchBindingTableName` | 97 | 已移植（`planner/src/bindinfo.rs:102`、`domain/src/bind_info.rs:633`） | `Port-Done` | 基线 | 注：S1 可去重 `domain` 侧重复实现 |
| 39 | `isFuzzyBinding` | 119 | 已内联（`domain/src/bind_info.rs:251,282`） | `Port-Done` | 基线 | 检查 `schema == "*"` |
| 40 | `CollectTableNames` | 137 | 已移植（`parser/src/bind_norm.rs:74`） | `Port-Done` | 基线 | 另提供 `collect_table_names_checked`（`:85`） |
| 41 | `newCollectTableName` | 157 | 已内联 | `Inlined` | - | 无 `sync.Pool`，栈上 `Vec::new()` |
| 42 | `tableNameCollector.Enter` | 164 | 已移植（`parser/src/bind_norm.rs:90,97`） | `Port-Done` | 基线 | `TableName` 跳过子节点（忽略 `AS OF` 子查询） |
| 43 | `tableNameCollector.Leave` | 173 | 已内联 | `Inlined` | - | 递归遍历无需 `Leave` 回调 |

#### `pkg/bindinfo/capture.go`（6 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 44 | `captureFilter.Enter` | 41 | 未移植 | `X` | - | 后台 auto-capture 写路径（决策 1A） |
| 45 | `captureFilter.Leave` | 59 | 未移植 | `X` | - | 同上 |
| 46 | `captureFilter.isEmpty` | 63 | 未移植 | `X` | - | 同上 |
| 47 | `ParseCaptureTableFilter` | 68 | 未移植 | `X` | - | 同上 |
| 48 | `globalBindingHandle.extractCaptureFilterFromStorage` | 86 | 未移植 | `X` | - | 仅用于 `CaptureBaselines`（决策 1A） |
| 49 | `globalBindingHandle.CaptureBaselines` | 136 | 未移植 | `X` | - | 写 `mysql.bind_info` + 依赖 `stmtsummary v2`（决策 1A） |

#### `pkg/bindinfo/global_handle.go`（37 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 50 | `NewGlobalBindingHandle` | 155 | 部分（`domain/src/bind_info.rs:472`、`domain.rs:500`） | `Port-Done` | 基线 | 只读 `BindInfoCache` |
| 51 | `globalBindingHandle.getCache` | 161 | 已内联 | `Inlined` | - | `Domain::bind_info_cache()`（`domain.rs:2327`） |
| 52 | `globalBindingHandle.setCache` | 165 | 已内联 | `Inlined` | - | `BindInfoCache::store`（`bind_info.rs:491`） |
| 53 | `globalBindingHandle.Reset` | 171 | 部分（`BindInfoCache::new`） | `Port-S1` | S1 | 补 `statusvar::register_statistics` 注册 |
| 54 | `globalBindingHandle.getLastUpdateTime` | 178 | 缺失 | `Port-S1` | S1 | 供 `Stats` 读取 |
| 55 | `globalBindingHandle.setLastUpdateTime` | 182 | 缺失 | `Port-S1` | S1 | `store` 新快照时更新最大 `update_time` |
| 56 | `globalBindingHandle.LoadFromStorageToCache` | 187 | 已移植（全量快照，`bind_info.rs:571`、`domain.rs:2381`） | `Port-Done` | 基线 | 决策 5A；S3 接 `ADMIN RELOAD BINDINGS` |
| 57 | `globalBindingHandle.CreateGlobalBinding` | 277 | 未移植 | `X` | - | 写 `mysql.bind_info` + 悲观锁（决策 1A） |
| 58 | `globalBindingHandle.dropGlobalBinding` | 353 | 未移植 | `X` | - | 写 `mysql.bind_info` 内部实现（决策 1A） |
| 59 | `globalBindingHandle.DropGlobalBinding` | 385 | 未移植 | `X` | - | 写 `mysql.bind_info`（决策 1A） |
| 60 | `globalBindingHandle.SetGlobalBindingStatus` | 398 | 未移植 | `X` | - | `UPDATE mysql.bind_info`（决策 1A） |
| 61 | `globalBindingHandle.GCGlobalBinding` | 437 | 未移植 | `X` | - | etcd owner 物理 `DELETE`（决策 1A） |
| 62 | `lockBindInfoTable` | 459 | 未移植 | `X` | - | `LockBindInfoSQL` 悲观锁（决策 1A） |
| 63 | `newInvalidBindingCache` | 471 | 未移植 | `X` | - | 仅后台回写删表（只读节点用 `entry.invalid`） |
| 64 | `invalidBindingCache.add` | 477 | 未移植 | `X` | - | 同上 |
| 65 | `invalidBindingCache.getAll` | 483 | 未移植 | `X` | - | 同上 |
| 66 | `invalidBindingCache.reset` | 493 | 未移植 | `X` | - | 同上 |
| 67 | `globalBindingHandle.DropInvalidGlobalBinding` | 500 | 未移植 | `X` | - | 后台软删 `mysql.bind_info`（决策 1A） |
| 68 | `globalBindingHandle.AddInvalidGlobalBinding` | 517 | 部分（`sessionctx/src/context.rs:105` `mark_invalid`） | `Port-Done` | 基线 | 只读节点仅内存标记，不写表 |
| 69 | `globalBindingHandle.Size` | 522 | 已移植（`bind_info.rs:377` `enabled_count`） | `Port-Done` | 基线 | S1 对齐 LRU 条目数 |
| 70 | `globalBindingHandle.MatchGlobalBinding` | 528 | 已移植（`bind_info.rs:523` + `planner/src/bindinfo.rs:145`） | `Port-Done` | 基线 | - |
| 71 | `globalBindingHandle.GetAllGlobalBindings` | 533 | 已移植（`bind_info.rs:517`、`domain.rs:2400`） | `Port-Done` | 基线 | 按 `(update_time, create_time)` 降序 |
| 72 | `globalBindingHandle.SetBindingCacheCapacity` | 539 | 缺失 | `Port-S1` | S1 | 联动 `MemQuotaBindingCache`（决策 4A） |
| 73 | `globalBindingHandle.GetMemUsage` | 544 | 部分（`show.rs:2102` 现算） | `Port-S1` | S1 | 暴露给 `BindInfoCache`（决策 4A） |
| 74 | `globalBindingHandle.GetMemCapacity` | 549 | 部分（`domain.rs:2471`） | `Port-S1` | S1 | 暴露给 `BindInfoCache`（决策 4A） |
| 75 | `newBinding` | 554 | 已移植（`bind_info.rs:226-349`） | `Port-Done` | 基线 | `using` → `enabled`、lowercase `db` |
| 76 | `getHintsForSQL` | 579 | 未移植 | `Port-S2` | S2 | `DecodeSessionStates` → `prepareHints(sctx!=nil)` 异步 `EXPLAIN FORMAT='hint'` 校验（决策 2A） |
| 77 | `GenerateBindingSQL` | 609 | 未移植 | `X` | - | 仅 capture/evolve 写路径调用（决策 1A） |
| 78 | `paramMarkerChecker.Enter` | 679 | 未移植 | `Port-S2` | S2 | `prepareHints(sctx!=nil)` 跳过带占位符绑定（决策 2A；`GenerateBindingSQL` 仍归 `X`） |
| 79 | `paramMarkerChecker.Leave` | 687 | 未移植 | `Port-S2` | S2 | 同上 |
| 80 | `globalBindingHandle.Clear` | 692 | 未移植 | `N/A` | - | Go 注释标明仅测试用，Rust 直接重建对象 |
| 81 | `globalBindingHandle.FlushGlobalBindings` | 699 | 未移植 | `X` | - | `ADMIN FLUSH BINDINGS` 写路径（决策 1A） |
| 82 | `globalBindingHandle.callWithSCtx` | 704 | 未移植 | `X` | - | Go 内部会话池执行 SQL（Rust 直读 KV） |
| 83 | `globalBindingHandle.GetScope` | 741 | 缺失 | `Port-S1` | S1 | 实现 `statusvar::Statistics::get_scope`（`ScopeSession`） |
| 84 | `globalBindingHandle.Stats` | 746 | 缺失 | `Port-S1` | S1 | 返回 `last_plan_binding_update_time` |
| 85 | `globalBindingHandle.LoadBindingsFromStorage` | 753 | 缺失 | `Port-S1` | S1 | 按 `sql_digest` 回表 + `load_binding_timeout`（决策 4A） |
| 86 | `globalBindingHandle.loadBindingsFromStorageInternal` | 777 | 缺失 | `Port-S1` | S1 | 直读 KV 过滤 `sql_digest`（决策 4A） |

#### `pkg/bindinfo/session_handle.go`（11 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 87 | `NewSessionBindingHandle` | 62 | 缺失 | `Port-S2` | S2 | 会话初始化创建（决策 2A） |
| 88 | `sessionBindingHandle.appendSessionBinding` | 70 | 缺失 | `Port-S2` | S2 | 写入 session 内存缓存并记 warn |
| 89 | `sessionBindingHandle.CreateSessionBinding` | 79 | 缺失 | `Port-S2` | S2 | 内存创建/覆盖（S4 接 DDL） |
| 90 | `sessionBindingHandle.DropSessionBinding` | 102 | 缺失 | `Port-S2` | S2 | 按 `sql_digest` 删除（S4 接 DDL） |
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
| 98 | `exec` | 28 | 未移植 | `X` | - | Go `ExecuteInternal` 封装（Rust 直读 KV） |
| 99 | `execRows` | 34 | 未移植 | `X` | - | Go `ExecRestrictedSQL` 封装（Rust 直读 KV） |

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
| 104 | `normalizeStmt` | 62 | 已移植（`parser/src/bind_norm.rs:23-69`） | `Port-Done` | 基线 | 注：不支持 DML 节点（只读节点） |
| 105 | `eraseLastSemicolon` | 122 | 已内联 | `Inlined` | - | Rust AST restore 不含尾分号 |

#### `pkg/util/stmtsummary/statement_summary.go`（2 个）

| # | Go 符号 | Go 行号 | 当前 Rust 现状 | 处置 | 切片 | 备注 |
|---:|---|---:|---|---|---|---|
| 106 | `stmtSummaryByDigestMap.GetMoreThanCntBindableStmt` | 417 | 未移植 | `X` | - | 仅用于后台 `CaptureBaselines`（决策 1A） |
| 107 | `GetBindableStmtFromCluster` | 537 | 未移植 | `X` | - | 仅用于 `CREATE BINDING FROM HISTORY`（决策 1A） |

### 2.3 非 D13.2 关联函数（端到端接线边界）

以下函数出现在 `data/func_blocks.tsv` 的其他块中，**不计入上述 107 个 D13.2 函数**，仅列明协作边界：

| Go 文件 | 函数 | Tracker 所属块 | 现状与 D13.2 关系 |
|---|---|---|---|
| `pkg/executor/bind.go:39-171` | `SQLBindExec.{Next,createSQLBind,dropSQLBind,dropSQLBindByDigest,setBindingStatus,setBindingStatusByDigest,flushBindings,captureBindings,reloadBindings}`（9 个） | `X` | 全局写路径永久 `X`（决策 1A）；若选 2A 完整版（S4），仅新增 session-only 分支胶水；S3 通过 `Domain::reload_bind_info` 复用 `ADMIN RELOAD BINDINGS` |
| `pkg/executor/show.go:332,384` | `ShowExec.fetchShowBind`、`ShowExec.fetchShowBindingCacheStatus`（2 个） | `D12.12` | 已在新栈移植（`crates/executor/src/show.rs:642,2764`）；S2 仅补 `fetch_show_bind` 的 `!global_scope` 分支 |
| `pkg/executor/builder.go:5475` | `executorBuilder.buildSQLBindExec` | `D12.14` | S4 session DDL 可选接入 |
| `pkg/planner/core/planbuilder.go:797,839,950,1013,1043` | `buildDropBindPlan`、`buildSetBindingStatusPlan`、`constructSQLBindOPFromPlanDigest`、`buildCreateBindPlanFromPlanDigest`、`buildCreateBindPlan`（5 个） | `D09.16` | S4 仅需 `buildCreateBindPlan` / `buildDropBindPlan` 的 session 分支；其余属全局写路径或 `FROM HISTORY` |
| `pkg/domain/domain.go:2167,2189` | `Domain.LoadBindInfoLoop`、`Domain.globalBindHandleWorkerLoop`（2 个） | `D06.5` | 只读周期加载已落地（`domain.rs:2482`）；invalid-drop / capture / GC 属决策 1A `X` |
| `pkg/parser/ast/misc.go:2109-2288` | `{Create,Drop,Set}BindingStmt.{Restore,Accept}`（6 个） | `D02.1` | 当前为 `Stmt::Unported` 占位符；S4 仅需类型化 `CreateBindingStmt` / `DropBindingStmt` |
| `pkg/planner/core/preprocess.go:463,471` | `EraseLastSemicolon`、`EraseLastSemicolonInSQL`（2 个） | `D09.0` | `erase_last_semicolon_in_sql` 已移植（`preprocess.rs:1238`）；`erase_last_semicolon` 为 §4 stub，随 S4 清零 |

---

## 3. 与 Plan Cache（D13.1）的交互分析

### 3.1 `NewPlanCacheKey` 编码方式与失效机制

已逐行核对 Go v8.5.8（`pkg/planner/core/plan_cache.go:194-335`、`pkg/planner/core/plan_cache_utils.go:257-340`、`pkg/planner/optimize.go:244-369`）与 Rust（`crates/planner/src/core/plan_cache.rs:379-676`、`crates/planner/src/core/plan_cache_utils.rs:1450-1656`、`crates/planner/src/optimize.rs:454-622`）：

1. **绑定匹配发生在缓存查找之前**：
   - `get_plan_from_plan_cache_with_privs`（`plan_cache.rs:422-438`）→ `new_plan_cache_key`（`plan_cache_utils.rs:1474-1487`）→ `match_sql_binding_for_plan_cache`（`bindinfo.rs:268-281`）。
   - 若匹配到的 binding 含 `IGNORE_PLAN_CACHE` hint，立即返回 `(binding, false, "ignore plan cache by binding")`，调用 `set_skip_plan_cache` 跳过查找与写入缓存，随后在 `generate_new_plan_with_privs` → `optimize_stmt_plan` 中正常应用 binding 并置 `vars.found_in_binding = true`。
   - 否则将匹配到的 **`bind_sql` 原文**写入 `cache_key`（Rust `plan_cache_utils.rs:1560` 用 `key.push_str(&binding)` 长度前缀写入，避免与相邻字段碰撞；Go `plan_cache_utils.go:333` 直接追加字节）。
   - 注：`tidb_use_plan_baselines` 本身不单独写入 key，因为关闭时 `match_sql_binding_for_plan_cache` 返回 `""`，与开启且命中绑定时的非空 `bind_sql` 天然区分。
2. **无显式缓存失效（No Explicit Invalidation）**：
   - 全局 binding 新增/修改/禁用/删除（待 `BindInfoCache` 刷新后）或 session binding 新增/删除时，Go 与 Rust **均不主动清空 Plan Cache**；下一次 `EXECUTE` 在 `new_plan_cache_key` 算出新的 `bind_sql`（或 `""`），自然 miss 并重新优化写入新 key，旧 key 随 LRU 淘汰。
3. **`BindingMatchInfo` 缓存安全性**：
   - `PlanCacheStmt.binding_info`（`plan_cache_utils.rs:303`、Go `plan_cache_utils.go:576`）仅缓存 `fuzzy_digest` 与 `table_names`，两者只取决于不可变的 `stmt.prepared_ast.stmt`，与 `mysql.bind_info`、`session` binding 或 `current_db` 无关，不会陈旧。
   - Rust `bindinfo.rs:191` 每次用当前 `current_db_lower` 重算 `exact_digest` 仅用于 `exact_fallback` fail-closed 保护。
4. **非预处理 Plan Cache（`tidb_enable_non_prepared_plan_cache`）**：
   - Go（`pkg/planner/optimize.go:295-297`）与 Rust（`crates/planner/src/optimize.rs:495-499`）在 `use_binding == true` 时**均显式跳过**非预处理 plan cache（保留 `// TODO: support binding`；且 Rust 中非预处理 plan cache 本身属于 `EXC.A3` 永久桩）。
5. **Session 优先于 Global（S2 需补齐）**：
   - Go `pkg/bindinfo/binding_match.go:82-92` 中 session binding **无条件优先于** global binding（即使 session binding 通配符更多）。S2 接入后，`new_plan_cache_key` 会自动把赢出的 session `bind_sql` 编入 `cache_key`，因此新增/删除 session binding 会自然切换缓存键。

### 3.2 命中 vs 未命中时的可观测字段对照

| 字段 / 副作用 | Go 缓存命中 (`plan_cache.go:265-288`) | Rust 缓存命中 (`plan_cache.rs:517-574`) | Go / Rust 缓存未命中 (`optimize.go:351-365` / `optimize.rs:528-547`) |
|---|---|---|---|
| `vars.found_in_binding`（下一条语句 `@@last_plan_from_binding`） | `!bindSQL.empty()` → `true` | `!bind_sql.is_empty()` → `true` | `true`（仅在binding优化成功时） |
| `stmt_ctx.bind_sql` | **未设置**（`""`） | **未设置**（`""`） | 设为 `bind_sql` |
| `stmt_ctx.stmt_hints` | 复制 `cachedVal.stmtHints` | 复制 `cached_val.stmt_hints` | 设为 binding 的 `cur_stmt_hints` |
| `"Using the bindSQL: ..."` Note / ExtraNote | 不发出 | 不发出 | 发出（`in_verbose_explain` 入 Note，否则入 ExtraNote） |
| `"The system ignores the hints..."` Warning | 不发出 | 不发出 | 查询自带 table hint 时发出 |
| `origin_hints` AST 还原 | 未修改 AST | 未修改 AST | 无条件还原（避免污染后续 retry / `EXECUTE`） |
| `optimize_stmt` 传入 `info` | `nil`（重算一次） | `None`（`optimize.rs:613`，重算一次） | 同左（若 `stmt.stmt_cacheable == false`，跳过 `new_plan_cache_key` 后仅算这一次） |

### 3.3 审计发现的交互缺陷与 Go v8.5.8 固有怪癖

1. **【Go v8.5.8 固有行为 — 照搬并记测试（`go-bug-kept`）】`stmt.plan_digest` 跨绑定陈旧**（Go `pkg/planner/core/plan_cache.go:285,317`；Rust `crates/planner/src/core/plan_cache.rs:559-561`）：
   - **单会话场景（Go v8.5.8 本身如此）**：`generateNewPlan`（`plan_cache.go:317`）在 cache miss 时把最新生成的计划摘要写入 `stmt.NormalizedPlan` / `stmt.PlanDigest`；`getPlanFromPlanCache`（`plan_cache.go:285`）在 cache hit 时直接 `stmtCtx.SetPlanDigest(stmt.NormalizedPlan, stmt.PlanDigest)` 而非取 `cachedVal` 上的摘要。因此同一 prepared 语句若先后在两个已缓存的绑定键之间切换（例如先以 `key(..., "")` 缓存 `P_orig`，后新增/开启绑定 `B` 在 `key(..., B)` miss 覆写 `stmt.PlanDigest = P_bound`，再禁用/删除 `B` 命中旧 `key(..., "")`），Go 会继续上报陈旧的 `P_bound`。
   - **A3 实例计划缓存场景**：Session 1 先在无 binding 时生成 `P_orig`（`stmt.plan_digest = Some(P_orig)`）；随后 Session 2 在绑定 `B` 下将 `P_bound` 放入共享 `InstancePlanCacheImpl`（`key(..., B)`）；再由 Session 1 执行命中 `key(..., B)` 时，`plan_cache.rs:559-561` 看到 `stmt.plan_digest.is_some()`，仍上报旧的 `P_orig`（而非 `cached_val.plan_digest`）。
   - **处置**：`plan_digest` 仅用于可观测性、非致命；按仓库 v8.5.8 锚点原则，**不在 S1 修复**，保持 Rust 现有匹配行为并在 **Slice 5** 补回归测试钉住（`go-bug-kept`）。
2. **【缺陷 — S1 修复】`SHOW GLOBAL BINDINGS` 遇未移植 AST 误落入 `D12.15`**（`crates/executor/src/builder.rs:1942-1948,686-692`）：
   - `collect_table_names_checked` 返回 `None` 时 `build_show` 未设置 `self.err` 直接返回 `None`，导致外层误报 `blocked("D12.15", "unported SHOW statement (cluster/placement)")`。应显式设置 `self.err = Some(blocked("D02.2", ...))`（或按 DML 绑定归 `X`/`D13.2`）。
3. **【Go v8.5.8 固有怪癖 — 照搬并记测试】预处理 `PointGet` fast plan 与 binding 顺序**：
   - Go（`pkg/planner/optimize.go:250-262`）与 Rust（`crates/planner/src/optimize.rs:462-485`）均在 `match_sql_binding` **之前**执行 `try_fast_plan`。因此对 `SELECT c FROM t WHERE id = ?`：若存在匹配 binding，`new_plan_cache_key` 会将 `bind_sql` 写入 key；miss 时 `try_fast_plan` 提前返回 `PointGet`（不应用 binding、不置 `found_in_binding`）并缓存进 `key(..., bind_sql)`；后续 hit 时 `adjust_cached_plan` 却因 `!bind_sql.is_empty()` 置 `vars.found_in_binding = true`。本行为与 Go v8.5.8 一致，需在 S5 用单测钉住。
4. **【已核实差异 — 仅记录】失败 binding 的 `invalid` 语义与缓存键**：
   - 当某 binding `B` 在 `optimize_stmt_plan` 中优化失败：Rust 调 `matched.entry.mark_invalid()`（修改 `Arc<SqlBindingEntry>` 上的 `AtomicBool`，立即在全局快照内生效，不写 `mysql.bind_info`），并发 `"no plan generated from bindings"` 后用 `origin_stmt_hints` 规划并把 `P_orig` 存入 `key(..., B)`；下一轮 `EXECUTE` 因 `entry.is_binding_enabled() == false` 返回 `""`，miss 后在 `key(..., "")` 缓存 `P_orig`。Go 则在值拷贝上置 `Invalid`（`pkg/planner/optimize.go:340`），通过 `handleInvalidBinding`（`optimize.go:839-851`）先无条件调 `DropSessionBinding`（即使 `level == ScopeGlobal` 的微小 Go 缺陷），再异步 `AddInvalidGlobalBinding` → `DropInvalidGlobalBinding` 软删存储行。
5. **【文档小瑕疵 — S1 清理】**：`crates/planner/src/core/plan_cache_utils.rs:1466-1468` 的 doc 注释重复了一行 `"when mysql.bind_info has an enabled binding matching the prepared"`，可在 S1 顺手删除。

---

## 4. 现有 3 个 D13.2 Stubs 的归属与清零方案

来源：`/home/admin/src/tidb-rs-tracker/data/stubs.tsv`。

| # | 文件与符号 | 当前行为 | 归属决策 / 切片 | 清零条件 |
|---:|---|---|---|---|
| 1 | `crates/planner/src/bindinfo.rs:binding_boundary`（`:131-133`） | 对 `CacheNotLoaded`（`mysql.bind_info` 存在但首轮加载未完成）、`unported_ast`（匹配到的 binding 含未移植 AST）与不可归一化 bindable 语句返回 `blocked("D13.2", ...)` | 决策 6A（S1） | **不静默吞掉 `CacheNotLoaded`**：Go（`binding_match.go:62-64,86-88`）未初始化时静默跳过并返回查询结果，因此保留 `CacheNotLoaded` 属于**用户可见行为差异，选 6A 需在 `docs/testing/rulings.toml` 登记显式 ruling**（选 6B 无需 ruling）。S1 中：① 若选 6A 保留永久运行期护栏，将 `CacheNotLoaded` 从 `stubs.tsv` 的 `temporary` 迁出（或转为独立护栏错误/标注）；② 将 `unported_ast` 细分为 `D02.2`（未移植 SELECT AST）与 `X`（DML 绑定）。仅当选决策 6B 或启动前强门禁完成首轮加载后，才可彻底删除该函数。 |
| 2 | `crates/planner/src/core/preprocess.rs:erase_last_semicolon`（`:1232-1234`） | 恒返回 `blocked("D13.2", "EraseLastSemicolon (SQL binding)")`；同文件 `:1238` 的 `erase_last_semicolon_in_sql` 已移植 | 决策 2A 完整版（S4） | 当 `CreateBindingStmt` / `DropBindingStmt` 类型化并在 `preprocess.rs` 接入 Go `pkg/planner/core/preprocess.go:338-356` 逻辑时，替换为真实去尾分号实现并清零 stub。（注：Rust AST 节点通过字节区间存原文，需确认 `EraseLastSemicolon` 作用于 `orig_sql`/`bind_sql` 切片并返回 trimmed `&str` 或更新 span。）若选决策 2B 或 2A-lite，暂保留该 stub。 |
| 3 | `crates/sessionctx/src/sessionstates.rs:check_session_bindings_for_decode`（`:754-774`） | 空串 / `null` / `[]` 返回 `Ok(())`；非空 JSON 数组返回 `1235 blocked-by:D13.2`（被 `driver_tidb.rs:1012` 与 `session.rs:5777` 调用） | 决策 2A（S2） | S2 在 `SessionBindingHandle` 实现 `DecodeSessionStates`（含 Go v8.0.0 旧格式兼容）与 `EncodeSessionStates` 后，在 `driver_tidb.rs:1012` / `session.rs:5777` 改为先校验并解码写入 session handle，**彻底删除 `check_session_bindings_for_decode` 与其 `stubs.tsv` 条目**，更新 `crates/server/tests/session_states.rs:355-356` 从断言 `1235` 改为断言往返生效。 |

---

## 5. Crate 分层（N0）、可变性（N13）与 PR 切片计划

### 5.1 N0 Crate 分层与接口反转设计

依据 `layers.toml`（不新增 crate、不修改 rank、不引入循环依赖）：

| Rank | Crate | D13.2 职责 |
|---:|---|---|
| 0 | `tidb-metrics` | （S1）新增 `BindingCacheHitCounter`、`BindingCacheMissCounter`、`BindingCacheMemUsage`、`BindingCacheMemLimit`、`BindingCacheNumBindings`（对齐 `pkg/metrics/bindinfo.go:21-58`） |
| 1 | `tidb-parser` | （已有）`bind_norm.rs`、`digester.rs`、`restore.rs`；（S4 可选）类型化 `CreateBindingStmt` / `DropBindingStmt` |
| 7 | `tidb-sessionctx` | （已有）`SqlBindingEntry`、`SqlBindingLookup`、`DomainAccessor`、`SessionStates.bindings`、`statusvar::register_statistics`；（S2）新增 `SessionBindingStore` 纯元数据容器或 trait（存放 `SqlBindingEntry` 映射，**不依赖 `tidb-planner`**，与 `DomainAccessor` / `InstancePlanCache` 同款类型擦除反转） |
| 12 | `tidb-domain` | （已有）`bind_info.rs`、`domain.rs`；（S1）补齐 `Binding` 辅助、`calc_bind_cache_kv_mem` 下沉、LRU 容量与淘汰 + `evicted: AtomicBool` + `fuzzy2SQLDigests` + `missing_sql_digests`（4A）、`last_update_time` 与 `statusvar::Statistics` 注册、按 `sql_digest` KV 回表 + singleflight（4A）、`SHOW GLOBAL BINDINGS` 改读缓存（对齐 Go `show.go:338`） |
| 13 | `tidb-planner` | （已有）`bindinfo.rs`、`optimize.rs`、`core/plan_cache*.rs`；（S1）清理 `plan_cache_utils.rs:1466-1468` 重复注释（`stmt.plan_digest` 按 §3.3 #1 `go-bug-kept` 保留不动）；（S2）实现 `SessionBindingHandle`（`prepareHints` + `paramMarkerChecker.{Enter,Leave}` + `MatchSessionBinding` + `Encode/DecodeSessionStates`），`match_sql_binding` 接 session 优先；（S4）`preprocess::erase_last_semicolon` 与 session DDL plan builder |
| 14 | `tidb-executor` | （已有）`show.rs`、`builder.rs`；（S1）修 `builder.rs:1947` 误报 `D12.15`、更新 `glue.rs:316-324` `get_all_global_bindings` 缓存读契约注释；（S2）`fetch_show_bind` 接 `!global_scope` 与 `collect_show_session_states` 接 `bindings` 编码；（S4）session DDL 执行器 |
| 15 | `tidb-session` | （已有）`get_all_global_bindings`、`fetch_binding_cache_status`、`domain_accessor`；（S1）`get_all_global_bindings` 改读缓存（消除 `SHOW GLOBAL BINDINGS` 与 `SHOW BINDING_CACHE STATUS` 重复 KV 扫）；`execute_stmt_started`（`session.rs:5119` 前）接入 4A 异步预回表（`has_evicted()` 守卫 + `tokio::time::timeout(load_binding_timeout)`）；（S2）构造并持有 `SessionBindingHandle`、`Session::close` 释放、新增异步 `prepare_session_bindings_for_decode` 执行 `getHintsForSQL`（`EXPLAIN FORMAT='hint'` with `use_plan_baselines = false`）；（S3）`admin_reload_bindings` 调 `Domain::reload_bind_info().await` |
| 16 | `tidb-server` | （S2）`driver_tidb.rs:1010-1017` 在 `:1015` 之前 `await` 调用 `prepare_session_bindings_for_decode`，待 `:1015` 与 `:1016` 全部成功后原子提交 validated entries 到 `SessionBindingHandle` |
| legacy | `poc-session` | （S3）`router/mod.rs` 识别 `AdminStmt#25` 复用 `AdminStmt#28` 先例路由新栈；（S4）路由 session 绑定 DDL 到新栈，global 与 `SetBindingStmt` 保持走 PoC/Go |

注：已核对 `crates/sessionctx/Cargo.toml`、`crates/domain/Cargo.toml`、`crates/planner/Cargo.toml`、`crates/executor/Cargo.toml`，上述方向严格满足 `rank(dep) < rank(caller)`。

### 5.2 N13 内部可变性审查

`scripts/check_model_mutability.py` 检查范围（`SCOPE`）为 `crates/model/src`、`crates/parser/src/types/field_type.rs`、`crates/statistics/src`：
- 本块 **不修改**上述任一路径中的共享元数据结构；
- `SqlBindingEntry` 的 `invalid: AtomicBool` 与 `compiled_hints: OnceLock<...>` 位于 `crates/sessionctx/src/context.rs:86,88`，`BindInfoCache` 的 `RwLock` / `AtomicBool` 位于 `crates/domain/src/bind_info.rs:465-466`，不在 `SCOPE` 内，且均属于只读共享缓存自身状态（非 schema/stats 模型对象）；
- S2 新增的 `SessionBindingHandle` 属于会话私有状态，无跨会话共享可变元数据。

### 5.3 PR 切片计划

```mermaid
flowchart LR
  S1["Slice 1: 全局读缓存/LRU/指标/SHOW修复 (~600-900行)"]
  S2["Slice 2: SessionBindingHandle + SESSION_STATES (~800-1100行)"]
  S3["Slice 3: ADMIN RELOAD BINDINGS (~150-250行)"]
  S4["Slice 4(可选): CREATE/DROP SESSION BINDING DDL (~900-1400行)"]
  S5["Slice 5: govec + 端到端混部回归 (~400-600行)"]
  S1 --> S3
  S1 --> S5
  S2 --> S4
  S2 --> S5
  S3 --> S5
  S4 --> S5
```

1. **Slice 1 — 全局绑定读缓存对齐、可观测性与 `SHOW` 修复（无依赖，预计 ~600–900 行）**
   - 范围：`Binding` 辅助函数（`isSame`、`IsBindingAvailable`、`SinceUpdateTime`、`Copy`、`size`、`HasAvailableBinding`、`merge`、`removeDeletedBindings`）；`calcBindCacheKVMem` 下沉 `tidb-domain`；决策 4A 下的 LRU 容量与淘汰 + `evicted: AtomicBool` + `fuzzy2SQLDigests`（淘汰时保留映射）+ `SetGlobal` 联动 + `session.rs:5119` 前的异步预回表（复用 `PlanCacheStmt.binding_info`，`tokio::time::timeout(load_binding_timeout)` + singleflight + 失败仅告警 + `"loading binding from storage takes ..."` warning，不阻塞 `&dyn DomainAccessor`）；注册 `statusvar::register_statistics`（`last_plan_binding_update_time`）；`tidb-metrics` 5 个绑定缓存指标；`SHOW GLOBAL BINDINGS` 改读 `BindInfoCache::all_bindings()` 缓存（对齐 Go `show.go:338`，同时更新 `crates/executor/src/glue.rs:316-324` 注释及直接调用 `reload_and_list_global_bindings()` 的测试 `crates/domain/tests/bind_info.rs:713-727`）；修 `crates/executor/src/builder.rs:1947` 误报 `D12.15`；清理 `plan_cache_utils.rs:1466-1468` 重复注释；按决策 6A/6B 处理 `binding_boundary`（选 6A 须先在 `rulings.toml` 登记）。**不含** `stmt.plan_digest` 修改（§3.3 #1 为 `go-bug-kept`）。
   - 验收：`tidb-domain` LRU 淘汰与容量动态调整单测、LRU miss 在 `execute_stmt_started` 预回表使**首条语句**命中绑定且 `load_binding_timeout` 超时不中断查询单测、`SHOW STATUS LIKE 'last_plan_binding_update_time'` 单测、`SHOW BINDING_CACHE STATUS` `in_cache < in_table` 单测、`SHOW GLOBAL BINDINGS` 读缓存不触发 KV 扫描单测与 DML 绑定报错归属测试。

2. **Slice 2 — Session Binding 内存句柄、`SHOW SESSION BINDINGS` 与 `SESSION_STATES` 编解码（无依赖，可与 S1 并行，需决策 2A，预计 ~800–1,100 行）**
   - 范围：`tidb-sessionctx` 反转类型 + `tidb-planner::bindinfo` `SessionBindingHandle`（**13** 个函数：10 个 `session_handle.go` 函数 + `getHintsForSQL` + `paramMarkerChecker.{Enter,Leave}`，支持 Go v8.0.0 新旧 JSON 格式）；`match_sql_binding` 接「session 优先于 global」；`Session::close` 调用 `close()`；`ShowExec::fetch_show_bind` 接 `!global_scope`；`collect_show_session_states` 编码 `bindings`；`tidb-session` 新增异步 `prepare_session_bindings_for_decode`（非模糊无参绑定执行 `EXPLAIN FORMAT='hint' <bind_sql>`，`use_plan_baselines = false`，隔离 `current_db` / `in_restricted_sql` / `stmt_ctx`），由 `driver_tidb.rs:1012` 在 `:1015` 之前调用并在 `:1015`/`:1016` 全部成功后原子提交至 `SessionBindingHandle`，**任一记录失败均令整条 `SET SESSION_STATES` 原子回退/不修改现有会话状态**；遇到 DML binding 返回 `blocked("X", ...)`，遇到未移植 SELECT AST 返回 `blocked("D02.2", ...)`（**严禁静默丢弃**）；**清零 stub `check_session_bindings_for_decode`**。
   - 验收：session 覆盖 global（含通配符更多者仍优先）、`SHOW SESSION BINDINGS` 权限过滤、`SHOW/SET SESSION_STATES` 新旧 JSON 往返、`CREATE` → `EXECUTE` 命中/未命中 `found_in_binding` 与 `BindSQL` 验证、**解码指向已删除/不存在表的 session binding 返回与 Go 完全一致的错误且不修改现有会话状态/prepared stmts/bindings**、**解码 DML session binding 返回带标签的 `blocked("X", ...)` 错误（未移植 SELECT AST 返回 `blocked("D02.2", ...)`）且不修改会话状态**。

3. **Slice 3 — `ADMIN RELOAD BINDINGS` 本地刷新路由（依赖 S1，可按需独立先行，需决策 3A，预计 ~150–250 行）**
   - 范围：在 `crates/parser/tests/placeholder_labels.rs` 钉住 `AdminStmt#25`；`crates/poc/session/src/router/mod.rs` 仿照 `AdminStmt#28` 路由新栈；`tidb-session` 执行 `Domain::reload_bind_info().await`（对齐 Go `planbuilder.go:1728-1729` 无额外 `SuperPriv` 检查）；`AdminStmt#22..#24` 保持走 PoC/Go。
   - 验收：router 单测验证 `off`/`fallback`/`strict` 三种模式、`mysql.bind_info` 写入后不等 3s lease 立即生效。

4. **Slice 4（可选）— `CREATE/DROP [SESSION] BINDING` DDL 语法类型化与执行（依赖 S2 + `D02.1`/`D09.16` 协作，需决策 2A 完整版，预计 ~900–1,400 行）**
   - 范围：`tidb-parser` 类型化 `CreateBindingStmt` / `DropBindingStmt`（`#0/#1/#2` + `GlobalScope`）；`preprocess.rs` 实现并**清零 stub `erase_last_semicolon`**；仅对 `!global_scope`（排除 `FROM HISTORY`）落地 session DDL，对 `global_scope == true` 与 `SetBindingStmt` 保持归 `X` / 交 Go TiDB。
   - 验收：parser round-trip 测试、session `CREATE/DROP` 端到端测试、确认 `GLOBAL` 与 `SET BINDING` 不误落新栈。

5. **Slice 5 — govec 向量回归与混部端到端测试（依赖 S1–S2，可选 S3–S4，预计 ~400–600 行）**
   - 范围：补齐 `NormalizeStmtForBinding`、`fuzzyMatchBindingTableName`、`merge` / `removeDeletedBindings` / `Binding.isSame` / `Binding.size` / `calcBindCacheKVMem` govec 向量；钉住 `stmt.plan_digest` 跨绑定陈旧行为（§3.3 #1 `go-bug-kept`：单会话与 A3 实例缓存场景）与 `PointGet` fast-plan 怪癖（§3.3 #3）；混部验收脚本清单（Go TiDB 写 `mysql.bind_info` → tidb-rs 自动/手动 reload 生效、`SHOW GLOBAL BINDINGS`、`SHOW BINDING_CACHE STATUS`、Go 创建 session binding 后经 TiProxy `SESSION_STATES` 迁入 tidb-rs 执行）。

---

## 6. 风险、已知差异与验证命令

### 6.1 风险与已知差异

1. **只读节点同步热路径禁止阻塞 I/O**：决策 4A 的 `loadFromStore` 必须走 §1.3 决策 4A 定义的 `Session::execute_stmt_started`（`crates/session/src/session.rs:5119` 前）异步预回表路径（`evicted: AtomicBool` 快速守卫 + `tokio::time::timeout(load_binding_timeout)`），不得在 `match_sql_binding` / `&dyn DomainAccessor` 同步调用栈内阻塞 KV 扫描，以免违反 `scripts/check_async_blocking.py` 或卡住 tokio worker。若 `load_binding_timeout` 超时则记 WARN 并跳过该 digest，不阻断用户查询。
2. **Placeholder 标签脆弱性**：Slice 3 依赖 `AdminStmt#25` 占位符，与 `AdminStmt#28` 同款风险——语法重新生成可能重新编号，因此必须在 `crates/parser/tests/placeholder_labels.rs` 中钉死断言。
3. **`invalid` 绑定语义**：只读节点不回写 `mysql.bind_info`，因此在某个 tidb-rs 节点被内存标为 `invalid` 的坏绑定，其他节点仍会尝试一次后各自标 `invalid`，直到行变更或 Go 端删除。
4. **`SHOW GLOBAL BINDINGS` 全量扫描开销（S1 消除）**：当前 `domain.rs:2396-2405` 每次执行均调用 `reload_bind_info()`；S1 改为读 `BindInfoCache::all_bindings()` 缓存（与 Go `pkg/executor/show.go:338` 一致，同时消除 `SHOW BINDING_CACHE STATUS` 在 `builder.rs:2095` 的二次重扫），显式立即刷新留给 Slice 3 的 `ADMIN RELOAD BINDINGS`。

### 6.2 各切片通用验证命令

```bash
# 仓库约束检查（每片必跑）
for s in scripts/check_*.py; do python3 "$s"; done

# 基线测试（S1/S2/S3/S5 增量扩展）
cargo test -p tidb-parser --test binding_norm
cargo test -p tidb-domain --test bind_info
cargo test -p tidb-planner --test sql_binding --test binding_fallback
cargo test -p tidb-server --test session_states
```
