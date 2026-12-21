# D13.1 / A3 第 4 阶段：非预处理计划缓存（Non-Prepared Plan Cache，spec）

状态：**已确认（2026-12-21，按负责人授权与维护者 Maya §6 决策修订，含 §6 第 3 项 Decision A / `R111` / `#1393`，待 PR-1/PR-2 实施）**（2026-12-21 起草）。所属块：D13.1（`plan_cacheable_checker.go`、`plan_cache_param.go`）与 D09.13（`pkg/planner/optimize.go:72`），跨层协同 `tidb-parser`（D02.2，只读参数化 Restore）、`tidb-metrics`（D14.1，non-prepared 计数）、`tidb-executor`（`ResetContextOfStmt` 的 `set_always_warn_skip_cache`）与 `tidb-session`（端到端测试）。基线：`tidb-rs` 当前工作树（`#1380` 后）与 Go TiDB **`v8.5.8`**（`8b857efa2`）。

相关规格：[A3 实例级 Plan Cache spec](../exceptions/A3-plan-cache/spec.md)（§1.3、§6 决定 10、§7 第 4 阶段）、[D13.1 spec](spec.md)、[D13.2 SQL binding spec](../D13.2-sql-binding/spec.md)、[D04.1 权限 spec](../D04.1-privilege/spec.md)（R29–R32）、[compatibility.md](../../docs/compatibility.md)（Plan cache 一节，台账 R14–R16、R18、R48、R56、R111）。

---

## 0. 总结与 A3 / D13.1 的关系

### 0.1 为什么要撤销 `EXC.A3` 中的非预处理子集

1. **原决策早已包含第 4 阶段**：[A3 spec](../exceptions/A3-plan-cache/spec.md) §1.3 与 §6 决定 10（负责人 2026-11-23 于 `#305` 确认）已明确将非预处理计划缓存（`tidb_enable_non_prepared_plan_cache`，Go 默认 `OFF`）纳入 A3 范围作为**第 4 阶段**，复用共享的 `InstancePlanCache`（`lookupPlanCache` / `adjustCachedPlan` / `generateNewPlan` / `rebuildPlan4CachedPlan`）。
2. **D13.1 收尾误标为永久豁免**：D13.1 收尾时（`tidb-rs-tracker/data/blocks_done.tsv:52` 与 `data/stubs.tsv:83,88,90,123`），将 20 个非预处理函数（`plan_cache_param.go` 11 个 + `plan_cacheable_checker.go` 9 个）及 `getPlanFromNonPreparedPlanCache`（D09.13）和 `checkTableCacheable` 的 `isNonPrep` 分支统一标记为永久 `EXC.A3`；随后 `#1380` 将 `get_plan_from_non_prepared_plan_cache` 由返回 `1235` 改为静默未命中（`Ok(())`，`crates/planner/src/optimize.rs:216-239`），避免混合集群开启该变量后报错。
3. **真实负载需求**：Colopl 等线上只读负载会在开启 `tidb_enable_non_prepared_plan_cache = ON` 时发送大量字面量 SQL（例如对 cached table 的宽表查询）。静默未命中导致每次查询都完整走逻辑构建与物理优化，无法复用共享的 `InstancePlanCache`。

### 0.2 本 spec 撤销与保留的边界

本 spec **仅撤销 `EXC.A3` 中的非预处理计划缓存子集**，对应 `tidb-rs-tracker/data/stubs.tsv` 的 4 条边界桩（落地后移除）及 `blocks_done.tsv:52` 的函数计数更新：

| tracker 文件 | 位置 / 条目 | 撤销后去向 |
|---|---|---|
| `stubs.tsv:83` | `crates/planner/src/core/plan_cache.rs` `parameterize_ast` | 移除（实现 `plan_cache_param.go` 11 个函数对应的 L1/L2 语义，见 §1） |
| `stubs.tsv:88` | `crates/planner/src/core/plan_cacheable_checker.rs` `check_table_cacheable` | 移除（补齐 `is_non_prep` 分支） |
| `stubs.tsv:90` | `crates/planner/src/core/plan_cacheable_checker.rs` `non_prepared_plan_cacheable_with_ctx` | 移除（实现 `plan_cacheable_checker.go` 9 个函数） |
| `stubs.tsv:123` | `crates/planner/src/optimize.rs` `get_plan_from_non_prepared_plan_cache` | 移除（D09.13 接入端到端调用链） |
| `blocks_done.tsv:52` | `D13.1` 计数 | 落地后由 `58/100` 更新为 `78/100`（增加 `plan_cache_param.go` 11 个 + `plan_cacheable_checker.go` 9 个），同时记录 `D09.13` `getPlanFromNonPreparedPlanCache` 及 `D02.2`/`D14.1` 协同支持 |

**继续保留在 `EXC.A3`（本 spec 不撤销）的范围**：

- 会话级 LRU 缓存 `plan_cache_lru.go`（16 个函数）；
- 被分片哈希表替换的 `instancePlanCache` / `PlanCacheValue` 内部方法（5 个函数）及 `CloneForPlanCache`（27 个算子克隆，由 `instance_cacheable()` 与路径复制替代）；
- 预处理去重缓存 `tidb_enable_cache_prepare_stmt`（A3 spec §1.4）；
- Go 仅用于测试的空上下文辅助函数 `Cacheable`（1 个函数，`plan_cacheable_checker.go:45`）。

因此 D13.1 在第 4 阶段完成后保留的永久 `EXC.A3` 函数为 `16 + 5 + 1 = 22/100`。

**与 Go 的额外正确性偏离（`R111` / `#1393`，Constitution Art. 9.3 `go-bug-fixed`）**：经 2026-12-21 实测复现 Go v8.5.8 在同会话切换 `sql_mode = 'ANSI_QUOTES'` 下返回错误行并缓存错误计划，维护者（Maya）修订 §6 第 3 项为 Decision A——`SessionVars.non_prepared_plan_cache_stmts` 的键由 Go 的仅 `paramSQL` 升级为复合键 `(paramSQL, sql_mode, charset_client, charset_connection, collation_connection)`（详见 §2.3.2、§4 PR-1、§5.2 第 15 条、§6 第 3 项与 `docs/testing/rulings.toml` `R111`）。

---

## 1. 范围与精确 Go 函数清单

Go TiDB `v8.5.8` 路径均相对于仓库根目录（`pkg/...`）。

### 1.1 本期必须移植 / 映射的 21 个 Go 函数

| # | 所属块 | Go 文件与行号 | Go 函数 | Rust 映射层级与落点 |
|---|---|---|---|---|
| 1 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:216` | `NonPreparedPlanCacheableWithCtx` | L1：`crates/planner/src/core/plan_cacheable_checker.rs`（含 `non_prep` unsupported metric；DML `Stmt::Unported` 返回 `(false, ...)`，见 §2.3.4） |
| 2 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:306` | `isSelectStmtNonPrepCacheableFastCheck` | L1：同上 |
| 3 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:331` | `nonPreparedPlanCacheableTableHints` | L1：同上（仅允许 `set_var`、`resource_group`） |
| 4 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:344` | `extractTableNames` | L1：同上（最多 2 张表，2-way join） |
| 5 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:398` | `nonPreparedPlanCacheableChecker.reset` | L2：同上（Rust 不使用 `sync.Pool`，每次构造轻量栈上结构体） |
| 6 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:410` | `nonPreparedPlanCacheableChecker.Enter` | L1：同上（使用专用只读递归遍历，不复用模糊的 `CNode::Other`，见 §2.3.1） |
| 7 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:515` | `nonPreparedPlanCacheableChecker.Leave` | L1：同上 |
| 8 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:522` | `nonPreparedPlanCacheableChecker.isFilterNode` | L1：同上 |
| 9 | D13.1 | `pkg/planner/core/plan_cacheable_checker.go:530` | `getColType` | L2：同上（`tbl.schema` 为空时回退 `vars.current_db`，并透传 `blocked` / `incompatible_metadata`，见 §2.3.2） |
| 10 | D13.1 | `pkg/planner/core/plan_cache_param.go:57` | `paramReplacer.Enter` | L2：合并进只读 `restore_for_non_prep_plan_cache`（不原地改写 AST，见 §2.3.1） |
| 11 | D13.1 | `pkg/planner/core/plan_cache_param.go:85` | `paramReplacer.Leave` | L2：同上 |
| 12 | D13.1 | `pkg/planner/core/plan_cache_param.go:89` | `paramReplacer.Reset` | L2：同上（无 `sync.Pool`） |
| 13 | D13.1 | `pkg/planner/core/plan_cache_param.go:96` | `GetParamSQLFromAST` | L2：`crates/planner/src/core/plan_cache_param.rs`（或 `plan_cache.rs`）调用 `restore_for_non_prep_plan_cache`，返回 `(Vec<u8>, Vec<Datum>)` |
| 14 | D13.1 | `pkg/planner/core/plan_cache_param.go:114` | `ParameterizeAST` | L2：由 `restore_for_non_prep_plan_cache` 单遍只读完成 |
| 15 | D13.1 | `pkg/planner/core/plan_cache_param.go:136` | `paramRestorer.Enter` | L2（省略）：Go 为还原原地修改的 AST 而二次遍历；Rust `&Stmt` 全程只读，无还原需求（§2.3.1） |
| 16 | D13.1 | `pkg/planner/core/plan_cache_param.go:153` | `paramRestorer.Leave` | L2（省略）：同上 |
| 17 | D13.1 | `pkg/planner/core/plan_cache_param.go:157` | `paramRestorer.Reset` | L2（省略）：同上 |
| 18 | D13.1 | `pkg/planner/core/plan_cache_param.go:163` | `RestoreASTWithParams` | L2（省略）：同上 |
| 19 | D13.1 | `pkg/planner/core/plan_cache_param.go:175` | `Params2Expressions` | L1：使用 `tidb_types::field_type::infer_param_type_from_datum`（`crates/types/src/field_type.rs:208`）构造 `Arc<Expr::Constant>` |
| 20 | D13.1 | `pkg/planner/core/plan_cache_param.go:192` | `ParseParameterizedSQL` | L2：复用 `tidb_parser::parse_bytes`（`crates/parser/src/lib.rs:463`），传入会话当前 `ParseOptions`（`sql_mode`、`window_functions`、`charset_*`/`collation_*`），校验 `stmts.len() == 1` |
| 21 | D09.13 | `pkg/planner/optimize.go:72` | `getPlanFromNonPreparedPlanCache` | L1/L2：`crates/planner/src/optimize.rs:216`（替换静默未命中桩） |

### 1.2 配套分支、Restore 标志与观测点

| 位置（Go v8.5.8） | 符号 / 分支 | Rust 对应位置与改动 |
|---|---|---|
| `pkg/planner/core/plan_cacheable_checker.go:702-709` | `checkTableCacheable` 的 `if isNonPrep` 分支 | `crates/planner/src/core/plan_cacheable_checker.rs:1038-1043`（替换 `blocked("EXC.A3", ...)`，见 §2.3.5） |
| `pkg/parser/format/format.go:241,348` | `RestoreForNonPrepPlanCache` / `HasRestoreForNonPrepPlanCache` | `crates/parser/src/restore.rs`（新增只读入口 `restore_for_non_prep_plan_cache`） |
| `pkg/parser/ast/dml.go:1355,1367,2442` | `SelectField.OriginalText()`、`From.OriginalText()`、`InsertStmt.Columns[i].OriginalText()` | `SelectField.text: Option<Span>`（`crates/parser/src/ast.rs:1709`）按原 SQL 切片输出；`From` 在 Go `parser.y` 无 `SetText`（§2.3.1）；`InsertStmt` 在只读节点为 `Stmt::Unported` |
| `pkg/executor/select.go:1243` | `sc.SetAlwaysWarnSkipCache(sc.InExplainStmt && sc.ExplainFormat == "plan_cache")` | `crates/executor/src/select.rs:1057`（目前仅留注释，需接通） |
| `pkg/planner/core/metrics/metrics.go:48,50,51,60-78` | `nonPreparedPlanCacheHitCounter`、`nonPreparedPlanCacheMissCounter`、`nonPreparedPlanCacheUnsupportedCounter` 与 `GetPlanCacheHitCounter(true)` / `GetPlanCacheMissCounter(true)` / `GetNonPrepPlanCacheUnsupportedCounter()` | `crates/metrics/src/lib.rs:466-469,1126-1131,1732-1739`（标签序列已预注册，只需补 `LazyLock<IntCounter>` 与 3 个辅助函数）及 `crates/planner/src/core/plan_cache.rs:556-558,618-620` |

---

## 2. 与现有 Prepared / Instance Plan Cache 的复用架构

### 2.1 端到端调用链

```text
optimize_stmt (optimize.rs:250)
 └─ optimize_stmt_with_binding (optimize.rs:273)
     ├─ optimize_stmt_body (optimize.rs:391)
     │   ├─ parse_stmt_hints + set_var_hints (optimize.rs:404-421)
     │   ├─ strict-mode non-read-only TiFlash 临时移除 (optimize.rs:424-434)
     │   └─ optimize_stmt_plan(..., domain_is) (optimize.rs:457, 需新增 domain_is 参数)
     │       ├─ 1. try_fast_plan (optimize.rs:465-475; 对齐 Go optimize.go:250 早于 :295;
     │       │      SELECT ... FOR UPDATE 因 !stmt_has_select_lock 跳过此步)
     │       ├─ 2. match_sql_binding (optimize.rs:480-489)
     │       ├─ 3. advise_txn_warmup (optimize.rs:491-493)
     │       ├─ 4. try_add_extra_limit (optimize.rs:497; sql_select_limit 写入 SelectStmt.limit)
     │       └─ 5. if enable_non_prepared_plan_cache && !use_binding (optimize.rs:500)
     │              └─ get_plan_from_non_prepared_plan_cache (optimize.rs:216; Go optimize.go:72)
     │                  ├─ early bypass guards (已移植, optimize.rs:217-235)
     │                  ├─ non_prepared_plan_cacheable_with_ctx (checker.rs)
     │                  │   └─ false → 若 !is_explain && in_explain_stmt && format==plan_cache
     │                  │              追加 "skip non-prepared plan-cache: <reason>"，返回未命中
     │                  ├─ restore_for_non_prep_plan_cache (GetParamSQLFromAST, 只读)
     │                  │   └─ (param_sql: Vec<u8>, param_vals: Vec<Datum>)
     │                  ├─ param_exprs = params_to_expressions(&param_vals)
     │                  ├─ cached = vars.get_non_prepared_plan_cache_stmt(&param_sql, sql_mode, charset_client, charset_connection, collation_connection)
     │                  │   (lazy_text.rs:213-218 需升级为复合键, R111/#1393; LRU 上限 session_plan_cache_size, 默认 100)
     │                  ├─ if None (会话参数化 AST 缓存未命中):
     │                  │   ├─ parse_parameterized_sql(&param_sql, &parse_opts)
     │                  │   │   └─ Err → append_warning(err)，返回未命中 (optimize.go:107-111)
     │                  │   ├─ set_parameter_values_into_sctx(vars, eval_ctx, true, &param_exprs)
     │                  │   │   (已移植, plan_cache.rs:113-140)
     │                  │   ├─ generate_plan_cache_stmt_with_ast_bytes(..., false, &param_sql, ...)
     │                  │   │   (已移植, plan_cache_utils.rs:659)
     │                  │   └─ vars.add_non_prepared_plan_cache_stmt(&param_sql, sql_mode, charset_client, charset_connection, collation_connection, Arc::new(Mutex::new(stmt)))
     │                  │       (lazy_text.rs:204-209 需升级为复合键, R111/#1393)
     │                  ├─ get_plan_from_plan_cache_with_privs(&parts, vars, true, is, domain_is, &mut stmt, &param_exprs, ...)
     │                  │   (已移植, plan_cache.rs:379)
     │                  │   ├─ plan_cache_preprocess (MDL + schema/revision 检查)
     │                  │   ├─ tracker.set_cache_type(SessionNonPrepared) (plan_cache.rs:407)
     │                  │   ├─ new_plan_cache_key (含 parse_sql_mode/parse_charset_*/stmt_db/binding/stats/limit)
     │                  │   ├─ lookup_plan_cache → InstancePlanCacheImpl::get
     │                  │   ├─ 命中: adjust_cached_plan → check_prepared_priv_with_cached
     │                  │   │        → rebuild_plan4_cached_plan (路径复制)
     │                  │   │        → found_in_plan_cache = true + non-prepared hit metric
     │                  │   └─ 未命中: generate_new_plan_with_privs
     │                  │            → non-prepared miss metric
     │                  │            → optimize_ast_node_with_visit_infos (in_prepared_plan_building=true)
     │                  │            → is_plan_cacheable → InstancePlanCacheImpl::put
     │                  └─ 命中/返回前: vars.stmt_ctx_mut().tables = get_db_table_info(&stmt.visit_infos)
     └─ optimize_stmt_on_success (optimize.rs:305,329-343; RESOURCE_GROUP + set_var_hints)
```

> **重要实现点**：目前 `optimize_stmt_plan`（`crates/planner/src/optimize.rs:457-464`）尚未接收 `domain_is: Option<&dyn InfoSchemaLookup>`（仅 `optimize_exec_stmt` 在 `:400` 接收）。接线时需将 `domain_is` 透传进 `optimize_stmt_plan` 与 `get_plan_from_non_prepared_plan_cache`，否则 `plan_cache_preprocess` 步骤 3 的 MDL 检查和 `new_plan_cache_key` 在 RC / `ForUpdateRead` 下获取最新 `schema_meta_version` 会缺失 `domain_is`。

### 2.2 已有基础设施与本期新增清单

| 组件 | 状态 | 位置 | 说明 |
|---|---|---|---|
| `prepare_cacheability` 的 `!is_prep_stmt` 分支 | **已有** | `crates/planner/src/core/plan_cache_utils.rs:239-250` | 非预处理且开关 ON 时直接返回 `cacheable = true, reason = ""` |
| `PlanCacheTracker` `SessionNonPrepared` | **已有** | `crates/base/src/contextutil.rs:457,542-558` | `always_warn_skip_cache == true` 时发出 `skip non-prepared plan-cache: <reason>` |
| `ExplainFormatPlanCache` | **已有** | `crates/planner/src/core/common_plans.rs:1692,1764,1904` | `EXPLAIN FORMAT='plan_cache'` 列定义与格式分发 |
| `SessionVars.non_prepared_plan_cache_stmts` | **已有（需升级键）** | `crates/sessionctx/src/variable/lazy_text.rs:204-218`、`session_methods.rs:202`、`session.rs:214,265,629` | 上限 `session_plan_cache_size`（默认 100，`sysvar_data.rs:399`）；按 `R111` / `#1393` 将键由 `PlanCacheStmtKey(Vec<u8>)` 升级为复合键 `(paramSQL, sql_mode, charset_client, charset_connection, collation_connection)`（保持 `prepare_stmt_dedup_cache` 不受影响） |
| `PlanCacheParamList::for_non_prep_cache` | **已有** | `crates/sessionctx/src/variable/plan_cache_params.rs:13,39-42,57-59` | 为 `true` 时 `string()` 返回空串，避免慢日志/摘要泄露非预处理字面量 |
| `set_parameter_values_into_sctx` | **已有** | `crates/planner/src/core/plan_cache.rs:113-140` | 已接收 `is_non_prep: bool` |
| `get_plan_from_plan_cache_with_privs` | **已有** | `crates/planner/src/core/plan_cache.rs:379-474` | 已接收 `is_non_prepared: bool` 并调用 `InstancePlanCacheImpl` 与路径复制 `rebuild_plan4_cached_plan` |
| `value_expr_datum` / `infer_param_type_from_datum` | **已有** | `crates/planner/src/core/point_get_plan.rs:2695`、`crates/types/src/field_type.rs:208` | 直接复用，避免重复实现字面量转换和参数类型推断 |
| `is_system_schema` | **已有** | `crates/planner/src/core/collect_column_stats_usage.rs:82` | 复用 Go `filter.IsSystemSchema` 移植 |
| 系统变量与默认覆盖 | **已有** | `crates/sessionctx/src/variable/sysvar_data.rs:389-399`、`session_hooks.rs:97-99,1263-1274`、`setvar_affect.rs:98` | `tidb_enable_non_prepared_plan_cache`（OFF）、`tidb_enable_non_prepared_plan_cache_for_dml`（OFF）、`tidb_session_plan_cache_size`（100） |
| `tidb-metrics` 序列预注册 | **已有** | `crates/metrics/src/lib.rs:1126-1131` | `"non-prepared"` 与 `"non-prepared-unsupported"` 已注册；**缺** `LazyLock<IntCounter>` 与 helper 函数 |
| 只读参数化 Restore（`restore_for_non_prep_plan_cache`） | **新增** | `crates/parser/src/restore.rs` | 单遍遍历 `&Stmt`，输出 `(Vec<u8>, Vec<ValueExpr>)` |
| `non_prepared_plan_cacheable_with_ctx` + `check_table_cacheable` `is_non_prep` | **新增** | `crates/planner/src/core/plan_cacheable_checker.rs` | 替换两个 `EXC.A3` 桩 |
| `plan_cache_param` 辅助 + `optimize.rs` 接线 | **新增** | `crates/planner/src/core/plan_cache.rs`、`optimize.rs` | 替换 `parameterize_ast` 与 `get_plan_from_non_prepared_plan_cache` 桩，并透传 `domain_is` |
| `ResetContextOfStmt` `set_always_warn_skip_cache` | **新增** | `crates/executor/src/select.rs:1057` | 对齐 Go `pkg/executor/select.go:1243` |
| `plan_cache_hit/miss_non_prepared*` 计数调用 | **新增** | `crates/metrics/src/lib.rs`、`crates/planner/src/core/plan_cache.rs:556-558,618-620` | 补齐 `is_non_prepared == true` 分支 |

### 2.3 Rust 专属不变式与关键坑点

#### 2.3.1 只读 AST 参数化（`restore_for_non_prep_plan_cache`）

- Go 的 `ParameterizeAST`（`plan_cache_param.go:114-129`）会原地将 `*driver.ValueExpr` 替换为 `*driver.ParamMarkerExpr`，Restore 后再靠 `RestoreASTWithParams` / `paramRestorer`（`:131-172`）二次遍历还原。
- Rust `crates/parser/src/restore.rs` 只借用 `&Stmt`（不可变）。因此改为**单遍只读** `restore_for_non_prep_plan_cache(stmt: &Stmt, raw_sql: &[u8], client_enc: Encoding, default_db: &str) -> Result<(Vec<u8>, Vec<&ValueExpr>), String>`，边 Restore 边将遇到的字面量输出为 `?` 并收集 `&ValueExpr`：
  - `paramRestorer` / `RestoreASTWithParams` 属于 Go 原地变异的补偿代码，在 Rust 下无需实现（标 L2 省略）。
  - **跳过参数化的子树**（对齐 `paramReplacer.Enter`，`plan_cache_param.go:59-74`）：`SelectField`、`GroupByClause`、`Limit`、`OrderByClause` 原样输出字面量、不收集参数；对于 `date_format`、`str_to_date`、`time_format`、`from_unixtime` 四个函数，仅参数化第一个参数（`if let Some(first) = f.args.first()`，避免空参数 panic），第 2 个及后续格式参数原样输出。
  - **`SelectField.text` 原文保留**（对齐 `dml.go:1355`、`plan_cache_param_test.go:66-78`）：`SelectField.text: Option<Span>`（`crates/parser/src/ast.rs:1709`）是指向 `raw_sql` 的字节区间。当 `text` 存在且区间落在 `raw_sql` 内时，直接原样写出对应字节（如 `a + 'a b c'+"x" as 'xxx'`），确保 `SELECT a + 1 FROM t` 等表达式列名与 Go 逐字节一致。若 `raw_sql` 为空（如未设 `raw_sql` 的单测），回退到正常 Restore 该字段。
  - **`FROM` 子句常量会被参数化**：已核实 Go `pkg/parser/parser.y` 中**没有任何地方**对 `TableRefsClause` 调用 `SetText`（`parser.y:10379-10424` 的 `rs.SetText` 全是 `SubSelect` 分支），因此 `dml.go:1367` 的 `n.From.OriginalText()` 实际恒为空，`JOIN ... ON` 条件中的常量**会**被参数化。Rust 必须同样对 `from.table_refs` 执行参数化 Restore。
  - **Restore 标志位与关键字大小写**：Go `plan_cache_param.go:44` 使用 `RestoreForNonPrepPlanCache | RestoreStringWithoutCharset | RestoreStringSingleQuotes | RestoreNameBackQuotes`——**不包含** `RestoreKeyWordUppercase` 或 `RestoreKeyWordLowercase`！因此语法关键字字面量（`"SELECT "`、`" FROM "`、`" WHERE "`、`" AND "`、`" LIMIT "` 等）照字面输出大写，而 `FuncCallExpr.fn_name.o`（如 `date_format`）必须**保留原始大小写**（对齐 `plan_cache_param_test.go:87`：`SELECT * FROM \`t\` WHERE \`a\`<date_format(?, '%Y-%m-%d')`）。注意 `crates/parser/src/restore.rs:743` 现有 `keyword_ctx` 在 `raw = false` 时会调用 `to_uppercase()`，新入口不可直接复用该大写分支。
  - **参数序号不变式**：`restore_for_non_prep_plan_cache` 按 SQL 文本从左到右输出 `?` 并同步 push `ValueExpr`，因此 `param_vals` 下标顺序必然等于后续 `parse_bytes` 得到的 `?` 字节偏移顺序（`ParamMarkerExtractor` 排序后的 `order`）。且 `NonPreparedPlanCacheableWithCtx` 的默认分支已拒绝任何含 `?` 的原始语句（`plan_cacheable_checker.go:509-510`），不会出现原有 `?` 与新建 `?` 混淆。
  - **专用遍历器**：`crates/planner/src/core/plan_cacheable_checker.rs:109-123` 的 `CNode` 将多数节点合并为 `CNode::Other`，且 `Walker::select`（`:459`）跳过 `table_hints`。而 Go `nonPreparedPlanCacheableChecker.Enter`（`:415-511`）采用**严格白名单**（例如 `UnaryOperationExpr`、`IsNullExpr`、`FuncCastExpr`、`CaseExpr`、`AsOfClause`、`ParamMarkerExpr` 等一律返回 `"query has some unsupported Node"`），并会在 `SelectField` / `Limit` / `FuncCallExpr` 中累计 `constCnt` 并检查 `NULL` / `BIT` / `HEX` / `_charset`。因此 `non_prepared_plan_cacheable_with_ctx` 应使用**专用只读递归遍历**（遵循 Go `SelectStmt.Accept` `dml.go:1512-1623` 与 `TableName.Accept` `dml.go:435-455` 顺序），避免改动 `CNode` 影响 prepared 路径。

#### 2.3.2 未限定 `TableName.schema`（`USE db1` vs `USE db2`）与会话上下文变化

- Go 的 `Preprocess` 会原地回填 `TableName.Schema`，因此 `GetParamSQLFromAST` 生成的 `paramSQL` 自带 `` `db1`.`t` `` / `` `db2`.`t` ``。
- Rust 的 `Preprocessor` 只读 `&Stmt`、将解析结果写入 `resolve_ctx`。因此必须做好两件事：
  1. `get_col_type`（`plan_cacheable_checker.go:530`）：当 `tbl.schema.o.is_empty()` 时回退使用 `vars.current_db`；遇 `blocked_by(&err).is_some()` 或 `is_incompatible_metadata(&err)` 必须原样返回 `Err`，禁止静默当作 `"some column is not found in table schema"`。
  2. `restore_for_non_prep_plan_cache`：对未限定 schema 的 `TableName`（`schema.o.is_empty()`）且 `default_db = vars.current_db` 非空时，输出 `` `<default_db>`.`<table>` ``，防止 `USE db1; SELECT * FROM t WHERE a=1` 与 `USE db2; SELECT * FROM t WHERE a=1` 在 `SessionVars.non_prepared_plan_cache_stmts` 与 `InstancePlanCache` 中发生跨库碰撞。若 `vars.current_db` 为空，保持未限定表名（`check_table_cacheable` 返回 `"find table .t failed: ..."` 并回退常规优化报错 `1046`，与 Go 一致）。
- **`sql_mode` / `charset` 变化（Decision A，`R111` / `#1393`，Constitution Art. 9.3 `go-bug-fixed`，见 §6 决策 3）**：Go v8.5.8（`8b857efa2`）存在**错误行缺陷**——`SelectStmt.Restore`（`pkg/parser/ast/dml.go:1355-1356`）在 `RestoreForNonPrepPlanCache` 下原样输出 `field.OriginalText()`，而 `SessionVars.nonPreparedPlanCacheStmts`（`pkg/sessionctx/variable/session.go:2743-2764`，第 `:2754,2762` 行）**仅**以 `paramSQL` 作为 LRU key 且不在 `SET sql_mode` 时失效。因此在 Go v8.5.8（`tidb-server -store=unistore` 实测复现，并由 Maya 在 `.251` 独立确认）中，对于绕过 `TryFastPlan`（`PointGet`）的查询，同会话切换 `sql_mode = 'ANSI_QUOTES'` 会产出相同的 `paramSQL`（``SELECT "a" FROM `test`.`t` WHERE ...``），命中按 `sql_mode = ''` 解析的旧 `PlanCacheStmt`，导致 **`PK_GT`**（`SELECT "a" FROM t_pk WHERE id > 0`）与 **`NOPK_EQ`**（`SELECT "a" FROM t_nopk WHERE id = 1`）在 `tidb_enable_non_prepared_plan_cache = ON` 时返回字面量 `'a'` 而非列 `a` 的值 `42`/`99`，甚至把该错误计划写入缓存（`ANSI_QUOTES = ON` 下第二次执行 `@@last_plan_from_cache = 1`；而 `tidb_enable_non_prepared_plan_cache = OFF` 返回 `42`/`99`）。对照：Go v8.5.8 下 `PK_EQ`（`SELECT "a" FROM t_pk WHERE id = 1`）未触发仅仅是因为 `ANSI_QUOTES = ON` 将 `"a"` 解析为 `ColumnNameExpr`，在进入 `getPlanFromNonPreparedPlanCache` 前先命中了 `TryFastPlan`（`buildSchemaFromFields`，`pkg/planner/core/point_get_plan.go:1774`）；`WHERE_AQ`（`SELECT id, a FROM t_nopk WHERE "a" = 42`）从 AST Restore `WHERE` 子句，因此 `paramSQL` 不同。**`tidb-rs` 规则**：将 `SessionVars.non_prepared_plan_cache_stmts` 改为复合键 **`(paramSQL, sql_mode, charset_client, charset_connection, collation_connection)`**（与 Go `PrepareDedupCacheKey`，`session.go:2766-2776` 同原则），使 `sql_mode` 或字符集/排序规则变更时构造新的 `PlanCacheStmt` 并返回正确结果。下游 `InstancePlanCache` 的 `PlanCacheKey` 仍编码上述四者（`plan_cache_utils.rs:364-373,1549-1555`）。**用户可见说明**：仅 Go 在此场景返回错误行；此时 `tidb-rs` 的 `@@last_plan_from_cache` 也可能与 Go 不同（因为 `tidb-rs` 为新 `sql_mode` 重新构造 `PlanCacheStmt`，而不复用/缓存旧 AST 的错误计划）。四组 `ANSI_QUOTES` 端到端验收见 §5.2 第 15 条。
- **显式限定表名 + 切换 `current_db`**：对于 ``SELECT * FROM `other`.`t` WHERE a = 1``，`paramSQL` 在 `USE db1` 与 `USE db2` 下相同，Go 复用首次创建的 `PlanCacheStmt`（其 `stmt_db` 为 `db1`），行为与 Go 一致。

#### 2.3.3 权限检查（R29–R32）

1. 首次创建 `PlanCacheStmt`：`generate_plan_cache_stmt_with_ast_bytes` 调用 `check_prepared_priv`（`plan_cache_utils.rs:1024-1029`）。
2. `InstancePlanCache` **命中**：`adjust_cached_plan` 调用 `check_prepared_priv_with_cached`（`plan_cache.rs:527-533`），使用当前会话实时 `PrivilegeManager` 与 `active_roles` 复查 `visit_infos` / `definer_visit_infos`。
3. `InstancePlanCache` **未命中**：`generate_new_plan_with_privs` 调用 `optimize_ast_node_with_visit_infos`（走 `check_privilege`）并刷新 `stmt.visit_infos` 与 `cached.visit_infos`。
4. **`stmt_ctx.tables` 回填**：非预处理路径不经过 `build_logical_plan`（`optimize.rs:1049`），因此在 `get_plan_from_non_prepared_plan_cache` 命中返回前必须写入 `ctx.vars.stmt_ctx_mut().tables = get_db_table_info(&cached_stmt.visit_infos)`（对齐 `optimize_exec_stmt`，`optimize.rs:990,1010-1012`）。
5. **表不存在（R31）**：`check_table_cacheable` 查表失败时返回 `Ok((false, "find table ... failed: ..."))`（`plan_cacheable_checker.rs:990-998`），`non_prepared_plan_cacheable_with_ctx` 随之返回 `(false, ...)` 并回退常规优化，确保 R31 的 `1142` vs `1146` 语义不受影响。

#### 2.3.4 只读节点 DML 与 `tidb_enable_non_prepared_plan_cache_for_dml`

- 写 DML（`INSERT` / `UPDATE` / `DELETE`）在只读节点 AST 中为 `Stmt::Unported`（`D09.15`）：`non_prepared_plan_cacheable_with_ctx` 命中 `default` 分支返回 `(false, "not a SELECT/UPDATE/INSERT/DELETE statement")`（或 `for_dml = OFF` 时 `"not a SELECT statement"`）并正常回退到 `D09.15` / `1792` 处理，绝不报错 `EXC.A3`。**`EXPLAIN FORMAT='plan_cache'` 可见差异**：当 `tidb_enable_non_prepared_plan_cache_for_dml = ON` 时，上述写 DML 会发出跳过原因 `"not a SELECT/UPDATE/INSERT/DELETE statement"`，而非 Go 的 DML 专用原因或缓存行为（仅在 `EXPLAIN FORMAT='plan_cache'` 中可见）；已记录于 [compatibility.md](../../docs/compatibility.md)（Plan cache 一节）。
- `SELECT ... FOR UPDATE` / `FOR SHARE`（`lock_info.is_some()`）：在 `optimize.rs:466` 已因 `!stmt_has_select_lock` 跳过 `try_fast_plan`。当 `tidb_enable_non_prepared_plan_cache_for_dml = OFF`（默认）时按 Go `plan_cacheable_checker.go:218-221` 返回 `(false, "not a SELECT statement")`；当 `ON` 时允许进入缓存检查（若含表锁定 `lock_info.tables` 则照 Go `dml.go:1612-1620` 遍历）。

#### 2.3.5 `check_table_cacheable` 的 `is_non_prep` 分支

替换 `crates/planner/src/core/plan_cacheable_checker.rs:1038-1043`：

- `if tb.is_view()` → `Ok((false, "queries that access views are not supported".to_owned()))`（Go `:703-705`）。
- 调 `schema.full_table_by_name(&table_schema, &name)?`（透传 `blocked` / `incompatible_metadata`）：若 `Some(t)` 且 `!t.type_().is_normal_table()`，返回 `Ok((false, "queries that access in-memory tables".to_owned()))`（Go `:706-708`）。
  - 已核实 `crates/infoschema/src/tables/cache.rs:1006-1008` 的 cached table 委托 `self.common.type_()` 返回 `NormalTable`（`tables/mod.rs:258-260`），因此 Colopl 的 cached table（如 `QuestMaster`）可通过该检查。
  - 若 mock `InfoSchemaLookup` 返回 `None`（`mock_table_from_meta` 无法构造），保守返回 `"queries that access in-memory tables"` 或仅在 `Some(t)` 时校验；单测 mock 应返回正常 `TableRef`。
- **`session_plan_cache_size` 与 `size == 0` 行为（已定，照 Go）**：`tidb_session_plan_cache_size` 合法范围为 `1..=100000`（默认 `100`，`sysvar_data.rs:399`）；`add_non_prepared_plan_cache_stmt`（`lazy_text.rs:204-209`）**保持 Go 的 panic-on-0 行为**，不做静默跳过。底层 `SessionVarsFields::default()`（`session_fields.rs:1172`，由 `SessionVars::new` 在 `crates/sessionctx/src/variable/session.rs:605-611` 调用）中 `session_plan_cache_size` 为 `0`，真实会话经 `load_common_global_variables_if_needed`（`crates/session/src/session.rs:1839-1854`）应用默认值 `100`。因此会话初始化以及所有行使非预处理计划缓存的单测辅助函数**必须**将 `session_plan_cache_size` 初始化为系统变量默认值 `100`（不得依赖未加载 sysvar 的裸 `SessionVars::new`）。

#### 2.3.6 Stale Read、`EXPLAIN FORMAT='plan_cache'`、SQL Binding、`sql_select_limit`、Hints、`PlanCacheParams`、Flush 与非 UTF-8

- **Stale Read**：语句内 `AS OF TIMESTAMP` 对应的 `AsOfClause` 不在 `nonPreparedPlanCacheableChecker.Enter` 白名单中，会被拒绝并回退常规优化；会话级 `tidb_read_staleness` / `tx_read_ts` 照常经 `plan_cache_preprocess` 步骤 4 与 `snapshot_ts_evaluator` 协同。
- **`EXPLAIN FORMAT='plan_cache'`**：
  1. `crates/executor/src/select.rs:1057` 需接通 `sc.plan_cache_tracker.set_always_warn_skip_cache(sc.in_explain_stmt && sc.explain_format == ExplainFormatPlanCache)`（对齐 Go `pkg/executor/select.go:1243`），否则 `is_plan_cacheable` / `new_plan_cache_key` 阶段跳过时不会发出 `skip non-prepared plan-cache: <reason>`。
  2. `get_plan_from_non_prepared_plan_cache` 中 `non_prepared_plan_cacheable_with_ctx` 返回 `false` 时，若 `!is_explain && stmt_ctx.in_explain_stmt && stmt_ctx.explain_format == ExplainFormatPlanCache`，追加 `skip non-prepared plan-cache: <reason>`（对齐 Go `optimize.go:87-89`）。
- **SQL Bindings**：`optimize.rs:500` 的 `!use_binding` 保持不变（对齐 Go `optimize.go:297` `TODO: support binding`）。
- **`sql_select_limit`（`try_add_extra_limit`）**：`optimize.rs:497` 在进入非预处理缓存之前修改 `SelectStmt.limit`；`restore_for_non_prep_plan_cache` 跳过 `Limit` 节点，使不同 `sql_select_limit` 生成不同 `paramSQL`（且 `vars.select_limit` 也进 `PlanCacheKey`，`plan_cache_utils.rs:1558`）。当 `tidb_enable_plan_cache_for_param_limit = OFF` 时，含 `Limit` 的语句在 `checker.Enter`（`:421-426`）被拒绝。
- **`SET_VAR` / `RESOURCE_GROUP` hints**：`non_prepared_plan_cacheable_table_hints` 放行 `set_var` 与 `resource_group`。命中缓存时 `adjust_cached_plan` 恢复 `cached_val.stmt_hints`，随后由 `optimize_stmt_on_success`（`optimize.rs:329-343`）统一执行。注意当前 `RESOURCE_GROUP` 在 `optimize.rs:331-338` 仍 fail-closed 返回 `blocked-by:D15.2`（执行期约束不在本 spec 改变，但在 checker 阶段对齐 Go 放行）。
- **`SessionVars.plan_cache_params` 生命周期**：
  - `ResetContextOfStmt`（`crates/executor/src/select.rs:1023`）在每条语句开始时 `reset()`。
  - 若 `parse_parameterized_sql` 失败（`optimize.go:107-111`），尚未调用 `set_parameter_values_into_sctx`，直接追加 warning 并回退常规优化，`plan_cache_params` 保持干净。
  - `set_parameter_values_into_sctx(..., true, ...)` 设 `for_non_prep_cache = true`，因此 `PlanCacheParamList::string()` 返回空串，慢日志与摘要不泄露非预处理字面量。
  - 若 `generate_plan_cache_stmt_with_ast_bytes` 返回错误，语句直接失败（不回退），不会残留脏参数给后续优化。
- **`@@last_plan_from_cache` 与 `ADMIN FLUSH INSTANCE PLAN_CACHE`**：复用 `vars.found_in_plan_cache`（`select.rs:1064-1065`）；`ADMIN FLUSH INSTANCE PLAN_CACHE` 调 `delete_all` 清空 `InstancePlanCacheImpl` 并递增 `flush_gen`，会话的 `non_prepared_plan_cache_stmts` 保留参数化 `PlanCacheStmt` 并在下次查询时重新优化放入 `InstancePlanCacheImpl`。
- **非 UTF-8（`latin1` / `gbk`）原始字节**：`restore_for_non_prep_plan_cache` 直接产出 `Vec<u8>`（`SelectField.text` 按 `raw_sql` 切片或 `client_enc` 规则处理，`Datum::RawBytes` 与 `Str` 保持字节语义），直接传入 `tidb_parser::parse_bytes` 与 `generate_plan_cache_stmt_with_ast_bytes` 的 `param_sql_bytes`。`SessionVars.get/add_non_prepared_plan_cache_stmt`（`lazy_text.rs:204,213`）当前接收 `&[u8]`，PR-1 将按 `R111` / `#1393` 升级为复合键 `(param_sql: &[u8], sql_mode, charset_client, charset_connection, collation_connection)`（长度前缀编码字节序列，避免跨编码碰撞）；`stmt_text` 用 `go_utf8_replace_per_byte` / `String::from_utf8_lossy` 构造供摘要使用。

#### 2.3.7 Metrics（`tidb-metrics`）

- 序列已在 `crates/metrics/src/lib.rs:1126-1131` 预注册：
  - `tidb_server_plan_cache_total{type="non-prepared"}`
  - `tidb_server_plan_cache_miss_total{type="non-prepared"}`
  - `tidb_server_plan_cache_miss_total{type="non-prepared-unsupported"}`
- 需在 `crates/metrics/src/lib.rs` 仿照 `PLAN_CACHE_HIT_PREPARED` / `PLAN_CACHE_MISS_PREPARED`（`:466-469,1732-1739`）新增 3 个 `LazyLock<IntCounter>` 与公开函数：
  - `plan_cache_hit_non_prepared()`（在 `plan_cache.rs:556-558` 的 `else` 分支调用）
  - `plan_cache_miss_non_prepared()`（在 `plan_cache.rs:618-620` 的 `else` 分支调用）
  - `plan_cache_miss_non_prepared_unsupported()`（在 `non_prepared_plan_cacheable_with_ctx` 返回 `false` 且进入过 checker walk 时调用，严格对齐 Go `plan_cacheable_checker.go:295-298`）

#### 2.3.8 实例级 vs 会话级差异（A3 R14）

因为 `tidb-rs` 只有共享的 `InstancePlanCacheImpl`（默认 `ON`）：

- 当 `tidb_enable_non_prepared_plan_cache = ON` 时，**新会话的第一条字面量查询即可报告 `@@last_plan_from_cache = 1`**（命中其他会话缓存的计划，与 Go 在 `tidb_enable_instance_plan_cache = ON` 时的行为一致；相对于 Go 默认 `OFF` 会话级缓存的跨会话差异已由 A3 决定 10 与 `R14` 覆盖，无需新开 ruling，见 §6 决策 2）。
- 当 `tidb_enable_instance_plan_cache = OFF` 时，不缓存任何计划（`@@last_plan_from_cache = 0`，对齐 A3 决定 2 / R14）。
- `tidb_session_plan_cache_size` 仍按 Go `session.go:2752` 约束每会话的 `non_prepared_plan_cache_stmts` LRU 容量（存放参数化 `PlanCacheStmt`，不是物理计划本身）。

---

## 3. 性能考量与预期收益

- **典型受益场景**：宽表非预处理字面量查询（例如 147 列 cached table `QuestMaster` 的 `SELECT * FROM QuestMaster WHERE locationId = <lit>`，不命中 `try_fast_plan` 的范围/非唯一索引查询）。
  - **未缓存路径**：每次查询需完整执行 `Preprocess` → `PlanBuilder.build`（展开 147 列 schema、改写表达式）→ `DoOptimize`（参考估算约 `~368 us` 级别，实际数值待 PR-2 后由宽表基准实测确认）。
  - **命中路径**：`non_prepared_plan_cacheable_with_ctx`（单次只读 AST 遍历）→ `restore_for_non_prep_plan_cache`（单遍只读序列化，无 AST 二次还原）→ `non_prepared_plan_cache_stmts` LRU 命中（跳过 `parse_bytes` 与 `generate_plan_cache_stmt_with_ast_bytes`）→ `InstancePlanCacheImpl::get`（分片读锁 + `Arc::clone`）→ `rebuild_plan4_cached_plan`（仅路径复制改写节点，同参数 0 复制）。估算命中路径约 `~15–25 us` 级别（**估算值，需 PR-2 落地后用基准实测**）。
- **明确不在本期范围的优化**：跳过完整 AST 解析与 Restore 的词法级快速参数化（lexer-level fast parameterization）不在初始 L1/L2 移植范围内，按 [A3 spec](../exceptions/A3-plan-cache/spec.md) §7 第 4 阶段原则，先完整落地并测量，再依据火焰图与 p50/p99 决定是否需要快速路径。

---

## 4. 实施拆解（PR 切片计划）

建议拆为 2 个独立、可审阅的小 PR（每个 PR 非测试代码控制在 `≤ ~800` 行）：

### PR-1：参数化、会话复合键、可缓存检查与 Metrics（`tidb-parser` + `tidb-sessionctx` + `tidb-metrics` + `tidb-planner` 核心）

- `tidb-parser`：`crates/parser/src/restore.rs` 新增单遍只读 `restore_for_non_prep_plan_cache`（保留 `SelectField.text`、默认库限定 `TableName`、保留函数名原始大小写、跳过 4 类子树与日期格式第 2+ 参数、返回 `Vec<u8>` + `Vec<&ValueExpr>`）。
- `tidb-sessionctx`：`crates/sessionctx/src/variable/lazy_text.rs`（`SessionVars::{get,add}_non_prepared_plan_cache_stmt`）与 `session_methods.rs:202` / `session.rs:214,265` 按 `R111` / `#1393` 将 `non_prepared_plan_cache_stmts` 键由 `PlanCacheStmtKey(Vec<u8>)` 升级为复合键 `(param_sql, sql_mode, charset_client, charset_connection, collation_connection)`（可采用长度前缀编码 `PlanCacheStmtKey` 或独立键类型，保持 `prepare_stmt_dedup_cache` 不受影响）。
- `tidb-metrics`：`crates/metrics/src/lib.rs` 新增 3 个 `LazyLock<IntCounter>` 与 `plan_cache_hit_non_prepared` / `plan_cache_miss_non_prepared` / `plan_cache_miss_non_prepared_unsupported`。
- `tidb-planner`：
  - `crates/planner/src/core/plan_cacheable_checker.rs`：实现 `non_prepared_plan_cacheable_with_ctx` 及其 8 个内部函数 + 专用只读 AST 遍历器，补齐 `check_table_cacheable` 的 `is_non_prep` 分支（移除 `EXC.A3` 桩）。
  - `crates/planner/src/core/plan_cache.rs`：实现 `get_param_sql_from_ast`、`params_to_expressions`、`parse_parameterized_sql`（替换 `parameterize_ast` 桩），并在 `adjust_cached_plan` / `generate_new_plan_with_privs` 补上 `is_non_prepared == true` 的 hit/miss metric。
- 测试：Go `TestParameterize`、`TestNonPreparedPlanCacheable`、`TestGetParamSQLFromASTConcurrently` 对应单测与 `govec` 用例。

### PR-2：优化器接线、`EXPLAIN FORMAT='plan_cache'`、E2E 与 Tracker 收尾

- `crates/planner/src/optimize.rs`：向 `optimize_stmt_plan` 透传 `domain_is`，将 `get_plan_from_non_prepared_plan_cache` 从静默未命中桩改为完整实现（含 `EXPLAIN FORMAT='plan_cache'` warning、`stmt_ctx.tables` 回填、`ParseParameterizedSQL` 失败 warning 回退）。
- `crates/executor/src/select.rs:1057`：接通 `sc.plan_cache_tracker.set_always_warn_skip_cache(sc.in_explain_stmt && sc.explain_format == ExplainFormatPlanCache)`。
- 更新原有静默未命中回归测试（`crates/planner/src/optimize.rs:1280`、`crates/session/src/tests/sbtest_results.rs:3122,3152`），新增 §5 全部端到端测试与宽表字面量基准。
- 同步更新 `docs/testing/rulings.toml`（为 `R111` 补上新建 E2E 测试的 `test = "..."`）与 `tidb-rs-tracker`：`data/stubs.tsv` 移除 4 条 `EXC.A3` 桩，`data/blocks_done.tsv:52` 将 `D13.1` 更新为 `78/100`；更新 `docs/compatibility.md` 与 `specs/exceptions/A3-plan-cache/spec.md`、`specs/D13.1-plancache/spec.md` 的完成状态。

---

## 5. 测试与验收标准

### 5.1 单元测试与 `govec` 对照

- **参数化对照**（移植 Go `pkg/planner/core/plan_cache_param_test.go:29-121` `TestParameterize`）：覆盖 `<`/`=`/`>`、字符串字面量、`SelectField` 原文（含单双引号混用与别名）、`LIMIT 10` / `LIMIT 10, 20`、`date_format('2020-02-02', '%Y-%m-%d')` 保留函数名小写与第 2 参数、带 `#` 的表名、以及 `JOIN ... ON` 常量参数化与未限定表名按 `default_db` 限定。
- **并发安全**：移植 `TestGetParamSQLFromASTConcurrently`（`plan_cache_param_test.go:123`），验证只读参数化并发无数据竞争。
- **可缓存性对照**（移植 Go `pkg/planner/core/plan_cacheable_checker_test.go:360-465` `TestNonPreparedPlanCacheable` 与 `plan_cache_test.go:1089-1150` `TestNonPreparedPlanExplainWarning`）：覆盖 `supported`（单表/2-way join/distinct/group by/order by/limit/generated column/partitioned table/`set_var`/`resource_group`）与 `unsupported`（`having`、其他 hint、子查询、DML、`FOR UPDATE`、`json`/`enum`/`set`/`bit` 列过滤、`memTable`、`view`、`NULL` 常量、`BIT`/`HEX`/下划线字符集、超过 `max_param_limit`、超过 2 张表、系统库、`AS OF`）。

### 5.2 `tidb-session` 端到端验收

1. **基础命中与 `@@last_plan_from_cache`**：同一语句换不同字面量参数，第 1 次 `0`、第 2 次 `1`，结果与关闭缓存完全一致；`try_fast_plan` 命中的单行点查仍保持 `0`（对齐 Go）。
2. **`EXPLAIN FORMAT='plan_cache'`**：不支持原因发出 `Warning 1105 skip non-prepared plan-cache: <reason>`（含 `non_prepared_plan_cacheable_with_ctx` 拒绝、`is_plan_cacheable` 如 `TableDual` 拒绝两类来源）；普通 `EXPLAIN` / `brief` / `row` / `verbose` 绕过非预处理缓存。
3. **跨库隔离（`USE db1` / `USE db2`）**：同名表 `t` 在两库不同 schema/数据下交替执行 `SELECT * FROM t WHERE a = 1`，验证 `paramSQL` 分别含 `` `db1`.`t` `` 与 `` `db2`.`t` ``，不串库、结果正确。
4. **DDL / schema 变更失效**：建表→执行缓存命中→`ALTER TABLE` 变更表结构→再次执行不命中旧计划、返回新列且随后重新命中。
5. **`ADMIN FLUSH INSTANCE PLAN_CACHE`**：清空 `InstancePlanCacheImpl` 后，下一次非预处理查询 `@@last_plan_from_cache = 0`，再次执行恢复为 `1`。
6. **权限强制（R29–R32）**：缓存命中后 `REVOKE` 权限再执行报 `1142` / `1143`；对不存在的表查询仍遵循 R31（无 `SELECT` 权限报 `1142` 而非 `1146`）。
7. **`sql_select_limit`**：不同 `sql_select_limit` 下分别缓存与返回正确行数；`tidb_enable_plan_cache_for_param_limit = OFF` 时跳过缓存。
8. **`SET_VAR` / `RESOURCE_GROUP` hints**：`SET_VAR` 命中缓存后仍正确生效并在语句结束恢复（对齐 Go `TestNonPreparedPlanSupportsSetVar`，`plan_cache_test.go:1828`）；`RESOURCE_GROUP` 通过 checker 判定但执行期维持现有 `D15.2` fail-closed（`optimize.rs:331-338`）。
9. **`FOR UPDATE` 与 `for_dml` 开关**：`for_dml = OFF` 时 `SELECT ... FOR UPDATE` 不缓存（`"not a SELECT statement"`）；`for_dml = ON` 时可缓存并命中（且绕过 `try_fast_plan`）。
10. **跨会话命中与 `tidb_enable_instance_plan_cache = OFF`**：会话 A 缓存后会话 B 首条同类字面量查询 `@@last_plan_from_cache = 1`；关闭 `tidb_enable_instance_plan_cache` 后恒为 `0`。
11. **`ParseParameterizedSQL` 失败回退**：构造无法再解析的参数化输出（或单测钩子）验证发出 warning、不污染 `plan_cache_params`、正常回退执行。
12. **非 UTF-8 `latin1` / `gbk` 字面量与表达式列名**：验证 `SelectField.text` 切片及 `RawBytes` 不乱码、不跨编码碰撞。
13. **Metrics 断言**：验证 `tidb_server_plan_cache_total{type="non-prepared"}`、`tidb_server_plan_cache_miss_total{type="non-prepared"}` 与 `tidb_server_plan_cache_miss_total{type="non-prepared-unsupported"}` 增量正确。
14. **宽表字面量基准**：新增宽表（如 147 列）non-prepared 模式基准对比（`enable_non_prepared_plan_cache = OFF` vs `ON`），记录冷/热路径 p50/p99 与分配次数。
15. **同会话切换 `ANSI_QUOTES`（覆盖 `R111` / `#1393` 的 4 组用例）**：在同一会话内开启 `tidb_enable_non_prepared_plan_cache = ON`，先在 `sql_mode = ''` 下执行并缓存，再切换 `SET sql_mode = 'ANSI_QUOTES'` 后重复执行（至少运行两次并校验 `@@last_plan_from_cache`），覆盖以下 4 组查询：
    - **`PK_EQ`**：`SELECT "a" FROM t_pk WHERE id = 1` — `ANSI_QUOTES = ON` 下走 `TryFastPlan` 路径，返回 `42` 且 `@@last_plan_from_cache = 0`；
    - **`PK_GT`**：`SELECT "a" FROM t_pk WHERE id > 0` — 绕过 `TryFastPlan`，在 `ANSI_QUOTES = ON` 下必须返回列值 `42, 99`（而非 Go v8.5.8 误命中的 `'a'`），验证 `R111` / `#1393` 修复；
    - **`NOPK_EQ`**：`SELECT "a" FROM t_nopk WHERE id = 1` — 绕过 `TryFastPlan`，在 `ANSI_QUOTES = ON` 下必须返回列值 `42`（而非 Go v8.5.8 误命中的 `'a'`），验证 `R111` / `#1393` 修复；
    - **`WHERE_AQ`**：`SELECT id, a FROM t_nopk WHERE "a" = 42` — `WHERE` 子句由 AST Restore 生成，`paramSQL` 不同，返回 `(1, 42)`。

---

## 6. 决策记录（已确认）

1. **正式撤销 4 条非预处理 `EXC.A3` 桩并保留其余 22 个函数**：负责人（Owner）已于 `2026-12-21`（`04:03Z`）批准撤销非预处理 `EXC.A3` 豁免并推进移植；维护者（Maya）于 `2026-12-21` 确认仅撤销 `tidb-rs-tracker/data/stubs.tsv:83,88,90,123` 这 4 条非预处理桩、其余 22 个函数（会话级 LRU 16 + `instancePlanCache`/`PlanCacheValue` 内部方法 5 + `Cacheable` 测试辅助 1）继续保留在 `EXC.A3` 符合上述负责人授权。PR-2 合入后将 `D13.1` 计数由 `58/100` 更新为 `78/100`。
2. **复用 `InstancePlanCacheImpl` 与 `R14` 口径（不新开 ruling）**：已由 [A3 spec](../exceptions/A3-plan-cache/spec.md) 决定 10 与台账 `R14`（负责人 `2026-11-23` 批准）覆盖；维护者（Maya）于 `2026-12-21` 确认无需新开 ruling 编号。用户可见语义：开启 `tidb_enable_non_prepared_plan_cache = ON` 时，**新会话的第一条字面量查询即可报告 `@@last_plan_from_cache = 1`**（命中其他会话缓存的计划）；`tidb_enable_instance_plan_cache = OFF` 时禁用缓存（恒为 `0`）；`tidb_session_plan_cache_size` 仍约束每会话的参数化 AST LRU（`non_prepared_plan_cache_stmts`）。`for_dml = ON` 下只读节点写 DML 在 `EXPLAIN FORMAT='plan_cache'` 中的跳过原因见 §2.3.4 与 [compatibility.md](../../docs/compatibility.md)。
3. **Decision A：`non_prepared_plan_cache_stmts` LRU 键使用复合键（`R111` / `#1393`，Constitution Art. 9.3 `go-bug-fixed`）**：2026-12-21 经 Go TiDB v8.5.8（`8b857efa2`）实测复现 `PK_GT` / `NOPK_EQ` 错误行缺陷（并由 Maya 在 `.251` 独立确认）后，维护者（Maya）于 `2026-12-21` 撤销原“仅用 `paramSQL`”暂定结论并确认 **Decision A**（登记为 `docs/testing/rulings.toml` **`R111`**、GitHub issue **`#1393`**、Art. 9.3 `go-bug-fixed`，待审阅者 Lucky 在 `#1391` 确认）：`SessionVars.non_prepared_plan_cache_stmts` 改为复合键 `(paramSQL, sql_mode, charset_client, charset_connection, collation_connection)`（与 Go `PrepareDedupCacheKey`，`session.go:2766-2776` 同原则）。原“只要 `sql_mode` 改变语义，`paramSQL` 必不同”的前提在 `SelectStmt.Restore` 原样输出 `field.OriginalText()`（`dml.go:1355-1356`）且查询绕过 `TryFastPlan` 时不成立（详见 §2.3.2）。用户可见差异：仅 Go 返回错误行（`'a'`）；此场景下 `tidb-rs` 的 `@@last_plan_from_cache` 也可能与 Go 不同。配套的 4 组 `ANSI_QUOTES` 端到端验收见 §5.2 第 15 条；PR-2 落地测试后补写 `R111` 的 `test = "..."`。
