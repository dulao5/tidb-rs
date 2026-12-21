# D13.1 / A3 第 4 阶段：非预处理计划缓存（Non-Prepared Plan Cache，spec）

状态：**草案，待评审与负责人确认**（2026-12-21 起草）。所属块：D13.1（`plan_cacheable_checker.go`、`plan_cache_param.go`）与 D09.13（`pkg/planner/optimize.go:72`），跨层协同 `tidb-parser`（D02.2，只读参数化 Restore）、`tidb-metrics`（D14.1，non-prepared 计数）、`tidb-executor`（`ResetContextOfStmt` 的 `set_always_warn_skip_cache`）与 `tidb-session`（端到端测试）。基线：`tidb-rs` 当前工作树（`#1380` 后）与 Go TiDB **`v8.5.8`**（`8b857efa2`）。

相关规格：[A3 实例级 Plan Cache spec](../exceptions/A3-plan-cache/spec.md)（§1.3、§6 决定 10、§7 第 4 阶段）、[D13.1 spec](spec.md)、[D13.2 SQL binding spec](../D13.2-sql-binding/spec.md)、[D04.1 权限 spec](../D04.1-privilege/spec.md)（R29–R32）、[compatibility.md](../../docs/compatibility.md)（Plan cache 一节，台账 R14–R16、R18、R48、R56）。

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
     │                  ├─ cached = vars.get_non_prepared_plan_cache_stmt(&param_sql)
     │                  │   (已移植, lazy_text.rs:213-218; LRU 上限 session_plan_cache_size, 默认 100)
     │                  ├─ if None (会话参数化 AST 缓存未命中):
     │                  │   ├─ parse_parameterized_sql(&param_sql, &parse_opts)
     │                  │   │   └─ Err → append_warning(err)，返回未命中 (optimize.go:107-111)
     │                  │   ├─ set_parameter_values_into_sctx(vars, eval_ctx, true, &param_exprs)
     │                  │   │   (已移植, plan_cache.rs:113-140)
     │                  │   ├─ generate_plan_cache_stmt_with_ast_bytes(..., false, &param_sql, ...)
     │                  │   │   (已移植, plan_cache_utils.rs:659)
     │                  │   └─ vars.add_non_prepared_plan_cache_stmt(&param_sql, Arc::new(Mutex::new(stmt)))
     │                  │       (已移植, lazy_text.rs:204-209)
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
| `SessionVars.non_prepared_plan_cache_stmts` | **已有** | `crates/sessionctx/src/variable/lazy_text.rs:204-218`、`session.rs:214,629` | 键类型为 `PlanCacheStmtKey(Vec<u8>)`，上限 `session_plan_cache_size`（默认 100，`sysvar_data.rs:399`） |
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
- **`sql_mode` / `charset` 变化**：Go `SessionVars.nonPreparedPlanCacheStmts`（`pkg/sessionctx/variable/session.go:2743-2764`）**仅**以 `paramSQL` 为 key（不像 `PrepareDedupCacheKey` `:2772-2776` 包含 charset/collation/currentDB/sqlMode）。在 `tidb-rs` 中，`PlanCacheStmt` 额外记录 `parse_sql_mode`、`parse_charset_client`、`parse_charset_connection`、`parse_collation_connection`（`plan_cache_utils.rs:364-373`），且 `new_plan_cache_key`（`:1549-1555`）将四者全部编码进 `PlanCacheKey`，因此即使同会话修改了 `sql_mode` / 字符集导致命中旧 `PlanCacheStmt`，`InstancePlanCache` 也不会跨会话或跨模式串用计划（是否进一步把 `sql_mode`/charset 加入会话 `non_prepared_plan_cache_stmts` key，见 §6 待确认项）。
- **显式限定表名 + 切换 `current_db`**：对于 ``SELECT * FROM `other`.`t` WHERE a = 1``，`paramSQL` 在 `USE db1` 与 `USE db2` 下相同，Go 复用首次创建的 `PlanCacheStmt`（其 `stmt_db` 为 `db1`），行为与 Go 一致。

#### 2.3.3 权限检查（R29–R32）

1. 首次创建 `PlanCacheStmt`：`generate_plan_cache_stmt_with_ast_bytes` 调用 `check_prepared_priv`（`plan_cache_utils.rs:1024-1029`）。
2. `InstancePlanCache` **命中**：`adjust_cached_plan` 调用 `check_prepared_priv_with_cached`（`plan_cache.rs:527-533`），使用当前会话实时 `PrivilegeManager` 与 `active_roles` 复查 `visit_infos` / `definer_visit_infos`。
3. `InstancePlanCache` **未命中**：`generate_new_plan_with_privs` 调用 `optimize_ast_node_with_visit_infos`（走 `check_privilege`）并刷新 `stmt.visit_infos` 与 `cached.visit_infos`。
4. **`stmt_ctx.tables` 回填**：非预处理路径不经过 `build_logical_plan`（`optimize.rs:1049`），因此在 `get_plan_from_non_prepared_plan_cache` 命中返回前必须写入 `ctx.vars.stmt_ctx_mut().tables = get_db_table_info(&cached_stmt.visit_infos)`（对齐 `optimize_exec_stmt`，`optimize.rs:990,1010-1012`）。
5. **表不存在（R31）**：`check_table_cacheable` 查表失败时返回 `Ok((false, "find table ... failed: ..."))`（`plan_cacheable_checker.rs:990-998`），`non_prepared_plan_cacheable_with_ctx` 随之返回 `(false, ...)` 并回退常规优化，确保 R31 的 `1142` vs `1146` 语义不受影响。

#### 2.3.4 只读节点 DML 与 `tidb_enable_non_prepared_plan_cache_for_dml`

- 写 DML（`INSERT` / `UPDATE` / `DELETE`）在只读节点 AST 中为 `Stmt::Unported`（`D09.15`）：`non_prepared_plan_cacheable_with_ctx` 命中 `default` 分支返回 `(false, "not a SELECT/UPDATE/INSERT/DELETE statement")`（或 `for_dml = OFF` 时 `"not a SELECT statement"`）并正常回退到 `D09.15` / `1792` 处理，绝不报错 `EXC.A3`。
- `SELECT ... FOR UPDATE` / `FOR SHARE`（`lock_info.is_some()`）：在 `optimize.rs:466` 已因 `!stmt_has_select_lock` 跳过 `try_fast_plan`。当 `tidb_enable_non_prepared_plan_cache_for_dml = OFF`（默认）时按 Go `plan_cacheable_checker.go:218-221` 返回 `(false, "not a SELECT statement")`；当 `ON` 时允许进入缓存检查（若含表锁定 `lock_info.tables` 则照 Go `dml.go:1612-1620` 遍历）。

#### 2.3.5 `check_table_cacheable` 的 `is_non_prep` 分支

替换 `crates/planner/src/core/plan_cacheable_checker.rs:1038-1043`：

- `if tb.is_view()` → `Ok((false, "queries that access views are not supported".to_owned()))`（Go `:703-705`）。
- 调 `schema.full_table_by_name(&table_schema, &name)?`（透传 `blocked` / `incompatible_metadata`）：若 `Some(t)` 且 `!t.type_().is_normal_table()`，返回 `Ok((false, "queries that access in-memory tables".to_owned()))`（Go `:706-708`）。
  - 已核实 `crates/infoschema/src/tables/cache.rs:1006-1008` 的 cached table 委托 `self.common.type_()` 返回 `NormalTable`（`tables/mod.rs:258-260`），因此 Colopl 的 cached table（如 `QuestMaster`）可通过该检查。
  - 若 mock `InfoSchemaLookup` 返回 `None`（`mock_table_from_meta` 无法构造），保守返回 `"queries that access in-memory tables"` 或仅在 `Some(t)` 时校验；单测 mock 应返回正常 `TableRef`。
- **注意 `session_plan_cache_size`**：`sysvar_data.rs:399` 最小值是 `1`、默认 `100`；但 `SessionVars::default()` 中 `session_plan_cache_size: 0`（`session_fields.rs:1172`），且 `add_non_prepared_plan_cache_stmt`（`lazy_text.rs:204-209`）在 `size == 0` 时会如 Go 般 panic。接线前应确认单测及新会话初始化均已加载默认值 `100`（或在 `size == 0` 时防御性地跳过放入并记 debug 日志？不改变合法 sysvar 范围 `1..=100000` 的行为）。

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
- **非 UTF-8（`latin1` / `gbk`）原始字节**：`restore_for_non_prep_plan_cache` 直接产出 `Vec<u8>`（`SelectField.text` 按 `raw_sql` 切片或 `client_enc` 规则处理，`Datum::RawBytes` 与 `Str` 保持字节语义），直接传入 `tidb_parser::parse_bytes` 与 `generate_plan_cache_stmt_with_ast_bytes` 的 `param_sql_bytes`。`SessionVars.get/add_non_prepared_plan_cache_stmt` 本身已接收 `&[u8]`（`lazy_text.rs:204,213`），`stmt_text` 用 `go_utf8_replace_per_byte` / `String::from_utf8_lossy` 构造供摘要使用。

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

- 当 `tidb_enable_non_prepared_plan_cache = ON` 时，新会话的第一条字面量查询可以直接命中其他会话放入的计划（`@@last_plan_from_cache = 1`，与 Go 在 `tidb_enable_instance_plan_cache = ON` 时的行为完全一致；相对于 Go 默认 `OFF` 会话级缓存的跨会话差异已在 R14 记录）。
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

### PR-1：参数化、可缓存检查与 Metrics（`tidb-parser` + `tidb-metrics` + `tidb-planner` 核心）

- `tidb-parser`：`crates/parser/src/restore.rs` 新增单遍只读 `restore_for_non_prep_plan_cache`（保留 `SelectField.text`、默认库限定 `TableName`、保留函数名原始大小写、跳过 4 类子树与日期格式第 2+ 参数、返回 `Vec<u8>` + `Vec<&ValueExpr>`）。
- `tidb-metrics`：`crates/metrics/src/lib.rs` 新增 3 个 `LazyLock<IntCounter>` 与 `plan_cache_hit_non_prepared` / `plan_cache_miss_non_prepared` / `plan_cache_miss_non_prepared_unsupported`。
- `tidb-planner`：
  - `crates/planner/src/core/plan_cacheable_checker.rs`：实现 `non_prepared_plan_cacheable_with_ctx` 及其 8 个内部函数 + 专用只读 AST 遍历器，补齐 `check_table_cacheable` 的 `is_non_prep` 分支（移除 `EXC.A3` 桩）。
  - `crates/planner/src/core/plan_cache.rs`：实现 `get_param_sql_from_ast`、`params_to_expressions`、`parse_parameterized_sql`（替换 `parameterize_ast` 桩），并在 `adjust_cached_plan` / `generate_new_plan_with_privs` 补上 `is_non_prepared == true` 的 hit/miss metric。
- 测试：Go `TestParameterize`、`TestNonPreparedPlanCacheable`、`TestGetParamSQLFromASTConcurrently` 对应单测与 `govec` 用例。

### PR-2：优化器接线、`EXPLAIN FORMAT='plan_cache'`、E2E 与 Tracker 收尾

- `crates/planner/src/optimize.rs`：向 `optimize_stmt_plan` 透传 `domain_is`，将 `get_plan_from_non_prepared_plan_cache` 从静默未命中桩改为完整实现（含 `EXPLAIN FORMAT='plan_cache'` warning、`stmt_ctx.tables` 回填、`ParseParameterizedSQL` 失败 warning 回退）。
- `crates/executor/src/select.rs:1057`：接通 `sc.plan_cache_tracker.set_always_warn_skip_cache(sc.in_explain_stmt && sc.explain_format == ExplainFormatPlanCache)`。
- 更新原有静默未命中回归测试（`crates/planner/src/optimize.rs:1280`、`crates/session/src/tests/sbtest_results.rs:3122,3152`），新增 §5 全部端到端测试与宽表字面量基准。
- 同步更新 `tidb-rs-tracker`：`data/stubs.tsv` 移除 4 条 `EXC.A3` 桩，`data/blocks_done.tsv:52` 将 `D13.1` 更新为 `78/100`；更新 `docs/compatibility.md` 与 `specs/exceptions/A3-plan-cache/spec.md`、`specs/D13.1-plancache/spec.md` 的完成状态。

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

---

## 6. 待确认项 / 需负责人拍板项

1. **正式撤销 4 条非预处理 `EXC.A3` 桩**：确认按 [A3 spec](../exceptions/A3-plan-cache/spec.md) 决定 10 撤销 `tidb-rs-tracker/data/stubs.tsv:83,88,90,123` 中的非预处理计划缓存桩，并在 PR-2 合入后将 `D13.1` 计数由 `58/100` 更新为 `78/100`（其余 22 个函数继续保持 `EXC.A3`）。
2. **`R14` 与 `docs/compatibility.md` 口径确认**：非预处理计划缓存在开启时复用 `InstancePlanCacheImpl`（跨会话首条命中，`tidb_enable_instance_plan_cache = OFF` 时不缓存，`tidb_session_plan_cache_size` 继续约束会话参数化 AST LRU），语义上已为 A3 决定 10 + 台账 `R14` 所覆盖；请确认无需新开 ruling 编号。
3. **同会话切换 `sql_mode` / `charset` 时的会话 AST LRU 键**（§2.3.2）：当前拟**照 Go**（`session.go:2743-2764`）仅以 `paramSQL` 作为 `non_prepared_plan_cache_stmts` 的 key（`InstancePlanCache` key 已含 `parse_sql_mode` / `parse_charset_*`，不会跨会话污染）；若负责人希望同时避免同会话 `PIPES_AS_CONCAT` 等模式切换后复用旧 AST，可改为类似 `PrepareDedupCacheKey`（`session.go:2772`）的复合 key。
