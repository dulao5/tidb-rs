# D14.3 Part 3：`TRACE [FORMAT='row'|'json'|'log']` 与 `TRACE PLAN TARGET='debug'` —— 规格说明

> **状态**：**Part 3 规格草案**（2026-12-21，已完成 `pro` 模型独立对抗自审并修正全部 2 项 Blocker、7 项 Important 与全部 Nit，待 Lydia 评审与 Maya 批准；Part 1 Top SQL 151/151 已合入 `#1410` + `tracker#376`；Part 2 Statements Summary v2 106/106 收官 PR `#1433` + `tracker#381` 评审中）。
> **基线**：Go TiDB v8.5.8（`tidb@v1.1.0-beta.0.20260827064614-8b857efa2036`、`parser@v0.0.0-20260827064614-8b857efa2036`、`client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb`、`appdash@v0.0.0-20190731080439-ebfcffb1b5c0`、`basictracer-go@v1.0.0`）、`dulao5/tidb-rs` `main`（`700df9f6`）与 `dulao5/tidb-rs-tracker` `main`（`9cc4ab9` + `#381`）。
> **前置规格**：[`specs/D14.2-stmtsummary/trace-spec.md`](../D14.2-stmtsummary/trace-spec.md)（负责人 2026-12-20 07:10Z 批准 **1A/2A**：将执行期 `TRACE` 按方案 C2 + T-A、将 `TRACE PLAN TARGET='debug'` 按方案 P2 统一延后至 `D14.3`）。

---

## 1. 背景与收官目标

在 Part 1（`topsql`，151/264）已合入、Part 2（`stmtsummary-v2`，106/264，`#1433` + `tracker#381` 评审中）完成后，`D14.3` 全块仅余 **7 个 Go 函数**（全部位于 `pkg/executor/trace.go`）与 **7 个临时边界桩**（1 个在 `crates/executor/src/trace.rs`，6 个在 `crates/planner/`）。

> **合入顺序前提**：`main`（`700df9f6`）上 `crates/executor/src/stmtsummary.rs::stmt_summary_v2_blocked` 仍待 `#1433` 合入消除；`TR-4` 关块 `D14.3`（0 残桩、264/264）以 `#1433` + `tracker#381` 合入为前置。

本 Part 3 完成以下两项能力后，`D14.3` 将达到 **264/264（100%）收敛、0 个 `D14.3` 残桩**，正式关块迁入 `data/blocks_done.tsv`（全仓开放块数 WIP `-1`）：

1. **Part A：`TRACE PLAN TARGET = 'debug' <stmt>`** — 收敛 `TraceExec.nextOptimizerDebugPlanTrace`（1 函数）并清零 `crates/planner/` 全部 **6 个** `D14.3` 桩。
2. **Part B：`TRACE [FORMAT = 'row' | 'json' | 'log'] <stmt>`** — 按已批准的**方案 C2（轻量请求级 `SpanRecorder`）**收敛 `pkg/executor/trace.go` 其余 **6 个**执行期函数，并清零 `crates/executor/src/trace.rs::trace_deferred_to_d143`（最后 **1 个** `D14.3` 桩）。

---

## 2. SQL 可达性审计与范围边界（Go v8.5.8 源码 + 实机探针）

按协调人要求，在进入设计前逐一核实全部 7 个 `D14.3` 函数、7 个 `D14.3` 桩及相关辅助文件在 Go TiDB v8.5.8 中的 SQL 实际入口，并对**不可达项**显式排除而不实现。

### 2.1 全部 7 个 `D14.3` 函数与 7 个 `D14.3` 桩：100% SQL 可达

| 项 | Go 源码位置 / Rust 桩位置 | SQL 实际入口链（Go TiDB v8.5.8） | 实机 Go v8.5.8 探针验证 | 处置 |
|---|---|---|---|---|
| `TraceExec.nextOptimizerDebugPlanTrace` | `pkg/executor/trace.go:135` | `TRACE PLAN TARGET = 'debug' <stmt>` → `parser.y:5493-5503` → `PlanBuilder.buildTrace:5800-5804`（列 `Debug_trace`）→ `TraceExec.Next:90-91` | `SELECT * FROM t WHERE a = 10` 输出 5373B JSON；`WHERE id = 1` 输出 `[{"github.com/pingcap/tidb/pkg/planner.Optimize":null}]`；`SELECT 1` 输出 407B JSON（非法 target 仍报 `"trace plan target should only be 'estimation'"` 而不暴露 `'debug'`） | **实现（Part A）** |
| 6 个 `planner` `D14.3` 桩 | `cardinality/trace.rs::check_no_trace`<br>`core/optimizer.rs::{do_optimize_plan, logical_optimize, physical_optimize}`<br>`optimize.rs::{optimize, optimize_stmt_with_binding}` | 均由 `nextOptimizerDebugPlanTrace` 置 `stmtCtx.EnableOptimizerDebugTrace = true` 后调用 `core.OptimizeAstNode` 直接触达 | 上述 `SELECT * FROM t WHERE a = 10` 探针依次经过 `Optimize` → `optimize` → `DoOptimize` → `logicalOptimize` → `physicalOptimize` → `getStatsTable` → `cardinality` 全链路 | **实现并清零（Part A）** |
| `TraceExec.nextRowJSON` + `dfsTree` | `pkg/executor/trace.go:229, 321` | `TRACE <stmt>` / `TRACE FORMAT = 'row' <stmt>` / `TRACE FORMAT = 'json' <stmt>` → `parser.y:5464-5484` → `PlanBuilder.buildTrace:5812-5824` → `TraceExec.Next:101-102` | `TRACE SELECT * FROM t WHERE a = 10` 返回 16 行 ASCII 树 `(operation, startTS, duration)`；`FORMAT='json'` 返回按 4096B 拆行的 `[]*appdash.Trace` JSON | **实现（Part B）** |
| `TraceExec.nextTraceLog` + `generateLogResult` | `pkg/executor/trace.go:215, 364` | `TRACE FORMAT = 'log' <stmt>` → `PlanBuilder.buildTrace:5825-5832` → `executorBuilder.buildTrace:1326-1337`（外包 `SortExec` 按第 0 列 `time` 排序）→ `TraceExec.Next:99-100` | `TRACE FORMAT='log' SELECT * FROM t WHERE a = 10` 返回 22 行 `(time, event, tags, spanName)`，按时间戳升序排列 | **实现（Part B）** |
| `TraceExec.executeChild` + `drainRecordSet` | `pkg/executor/trace.go:272, 299` | 由 `nextRowJSON`（`:235`）与 `nextTraceLog`（`:221`）共同调用，执行内层语句并排空 `RecordSet` | 探针日志包含 `execute done, ReturnRow: 2, ModifyRow: 0` 与 `execute done, modify row: 0` | **实现（Part B）** |
| `crates/executor/src/trace.rs::trace_deferred_to_d143` | `crates/executor/src/trace.rs:29` | 阻断上述两类 SQL 的统一边界桩 | Part A + Part B 落地后彻底移除 | **清零（Part B）** |

### 2.2 不可达 / 非 SQL `TRACE` 函数排查与归类处置（不实现）

| Go 文件与符号 | 数量 | 当前块归属 | 不可达 / 排除证据（Go v8.5.8 源码） | 处置 |
|---|---:|---|---|---|
| `pkg/util/tracing/util.go`: `CallbackRecorder.RecordSpan`, `NewRecordedTrace`, `noopSpan`, `SpanFromContext`, `ChildSpanFromContxt` | 5 | `D14.0`（已豁免） | **零生产调用方**，仅 `pkg/util/tracing/util_test.go:30-115` 调用（`TraceExec.CollectedSpans` 字段在 `trace.go:58` 定义但从未读写） | **维持 `D14.0` 豁免，不实现** |
| `pkg/util/tracing/util.go`: `StartRegionWithNewRootSpan` | 1 | `D14.0`（已豁免） | 仅在 `pkg/server/conn.go:1328` 当 `cfg.OpenTracing.Enable == true`（外部 Jaeger 导出）时调用，非 SQL `TRACE` 路径 | **维持 `D14.0` 豁免，不实现** |
| `pkg/util/tracing/util.go`: `TraceInfoFromContext`, `ContextWithTraceInfo` | 2 | `D14.0`（已豁免） | 仅用于 `runtime/trace` logger 字段、DDL job trace 与 TiKV `SourceStmt.{ConnectionId, SessionAlias}` 注入，不参与 SQL `TRACE` 输出 | **维持 `D14.0` 豁免，不实现** |
| `pkg/util/tracing/util.go`: `StartRegion`, `StartRegionEx`, `Region.End` | 3 | `D14.0`（已豁免） | SQL `TRACE` 实际依赖的核心语义；维持 `D14.0` 既有豁免记录不变，在 `crates/execdetails/src/tracing/util.rs` 以方案 C2 轻量 `SpanRecorder` 实现等价接口 | **方案 C2 实现（不改动已关闭的 `D14.0`）** |
| `pkg/planner/core/debugtrace.go`: `DebugTraceReceivedCommand` (`:77`), `(*binaryParamInfo).MarshalJSON` (`:57`) | 2 | `D09.0` | 仅由 `pkg/session/session.go:2069` 在 `sessVars.InPlanReplayer` 或 `PLAN REPLAYER CAPTURE` 命中时调用；`TraceExec.nextOptimizerDebugPlanTrace` 直调 `core.OptimizeAstNode`，**SQL `TRACE PLAN TARGET='debug'` 永不触达** | **不实现**（留给后续 `PLAN REPLAYER` 或 `D09.0` 审视） |
| `pkg/planner/core/debugtrace.go`: `stabilizeGetStatsTblInfo` (`:208`) | 1 | `D09.0` | 仅在 Go failpoint `DebugTraceStableStatsTbl` 下调用（纯单测稳定性辅助） | **不实现** |
| 写路径 / DDL / autoid 的 `StartRegion*`（11 处）与 `Eventf`（1 处） | 12 处 | 写路径（`X`） | `executor/write.go:95`, `insert.go:60,128,157`, `insert_common.go:1217`, `table/tables/{tables,index}.go`, `table/table.go`, `meta/autoid/autoid*.go` — 均属只读节点不承接的写路径 | **排除（`X`）** |

> **关于 HOLD 块的合规确认**：本 Part 3 涉及的全部新增代码均属于 `D14.3`（及 `D00.1` / `D09.0` / `D10.6` / `D11.1` 共享辅助，其中 `D11.1` 在 `blocks_done.tsv` 原就将 `debugtrace` 7 函数列为后续补齐项，`StatsLoadedStatus::status_to_string()` 已在 `crates/statistics/src/histogram.rs:1035` 就绪），**完全不触碰、不登记、不标注 `D06.6` / `D10.11` / `D11.2` 三个 HOLD 块**。

---

## 3. Part A 设计：`TRACE PLAN TARGET = 'debug' <stmt>`

### 3.1 `StatementContext` 与 `crates/sessionctx/src/debugtrace.rs` 基础设施

`crates/sessionctx/src/debugtrace.rs` 已移植 `OptimizerDebugTraceRoot` 的核心数据结构与 JSON 编码（`MarshalJSON`、`ctx_marshal_json`、`append_step_to_current_context`、`append_step_with_name_to_current_context`、`encode_json_common` 及 arena 内部 `enter_context` / `leave_context` / `record_any_values_with_names`，对齐 `pkg/planner/util/debugtrace/base.go` 的 `escapeHTML=false` + 尾随 `\n` + `NaN`/`±Inf` 错误回退编码规则）。

本 Part 补齐与 `StatementContext` 的接线：

1. **`crates/sessionctx/src/stmtctx.rs`**：
   - 在 `StatementContext` 新增字段（紧邻已有的 `optimizer_ce_trace`）：
     ```rust
     pub optimizer_debug_trace: Option<Arc<parking_lot::Mutex<Option<OptimizerDebugTraceRoot>>>>,
     ```
     （与 `optimizer_ce_trace` 保持完全一致的模式，保证 `&StatementContext` 不可变借用下可延迟初始化与追加步骤，零额外可变借用传染）。
   - `StatementContext::reset` 与 `crates/executor/src/select.rs::reset_context_of_stmt` 同步重置 `enable_optimizer_debug_trace = false` 且 `optimizer_debug_trace = None`，防止跨语句残留。
2. **`crates/sessionctx/src/debugtrace.rs`**：
   - 新增 4 个基于 `&StatementContext` 的包装函数 + RAII 守卫（对齐 Go `base.go:97-159`）：
     - `get_or_init_debug_trace_root(sc: &StatementContext) -> Option<Arc<Mutex<Option<OptimizerDebugTraceRoot>>>>`（若槽位存在且内部为 `None` 则初始化 `OptimizerDebugTraceRoot::new()`）。
     - `enter_context_common(sc: &StatementContext, func_name: &str) -> DebugTraceGuard<'_>`：调用 `enter_context(func_name)` 并返回 RAII 守卫，**`Drop` 自动调用 `leave_context_common(sc)`**，保证 Rust 早退 `?` 或 panic 时严格对齐 Go `defer debugtrace.LeaveContextCommon(sctx)`，绝不泄漏上下文栈层。
     - `leave_context_common(sc: &StatementContext)`。
     - `record_any_values_with_names(sc: &StatementContext, vals: Vec<TraceValue>)` 与便捷辅助 `append_step_to_current_context(sc, step)` / `append_step_with_name_to_current_context(sc, step, name)`。
   - **热路径零开销**：所有调用点先检查 `if sc.enable_optimizer_debug_trace`，默认 `false` 时仅一次 bool 读、零锁零分配。

### 3.2 四层埋点与辅助函数清单

#### 3.2.1 `crates/statistics`（7 函数 + 14 埋点）

- **依赖约束**：`tidb-statistics` 依赖 `tidb-sessionctx`（不依赖 `tidb-planner`），统计层直接通过 `Option<&StatementContext>`（或已有 `&SessionVars` 参数的 `.stmt_ctx()`）写入 `OptimizerDebugTraceRoot`。
- 新增 `crates/statistics/src/debugtrace.rs` 移植 `pkg/statistics/debugtrace.go` 全部 **7 个**函数，并严格对齐以下 Go 序列化细节：
  - `trace_cm_sketch_info`（`traceCMSketchInfo`）
  - `trace_col_stats`（`traceColStats`）与 `trace_idx_stats`（`traceIdxStats`）：
    - **重要细节（`HistogramSize` 与 `TopNSize`）**：Go `debugtrace.go:88-96, 116-124` 对 `TopN == nil` 输出 `TopNSize: -1`（已有 `Option<TopN>` 可精确区分），对 `Histogram.Buckets == nil` 输出 `HistogramSize: -1` 而空切片输出 `0`。Rust `Histogram.buckets` 当前为 `Vec<Bucket>`（`crates/statistics/src/histogram.rs:132`），在 `stats_loaded_status` 处于 evicted / uninitialized 且 `buckets.is_empty()`（或按 Go `Histogram.Len() == 0 && !stats_loaded_status.is_full_loaded()` 规则，并在 `TR-1` 核对 Go `NewHistogram` 构造处 `Buckets` 何时为 `nil` vs `make(..., 0)`，必要时以 `Option<Vec<Bucket>>` 或显式 `buckets_allocated` 精确区分 `-1` vs `0`）确保与 Go `HistogramSize` 一致。
    - `LoadingStatus` 直接复用已移植的 `StatsLoadedStatus::status_to_string()`（`crates/statistics/src/histogram.rs:1035`）。
  - `trace_stats_tbl`（`TraceStatsTbl`）：**`Columns` 与 `Indices` 必须按列/索引 ID 升序排序**（对齐 Go `slices.Sort`，`debugtrace.go:155, 170`），保证确定性 JSON 输出。
  - `debug_trace_locate_bucket`（`debugTraceLocateBucket`：`"Locate value in buckets"` → `{Value, BucketIdx, Exceed, InBucket, MatchLastValue}`）
  - `debug_trace_buckets`（`DebugTraceBuckets`：`"Related Buckets in Histogram"` → `[]{Index, Count, Repeat}`）
  - `debug_trace_topn_range`（`debugTraceTopNRange`：`"Related TopN Range"` → `{FirstEncoded, LastEncoded, Count, FirstIdx, LastIdx}`）：**当 `end_idx <= start_idx` 时直接早退不记录**，且 `LastIdx = end_idx - 1`（`debugtrace.go:253-259`）；`FirstEncoded` / `LastEncoded` 为 Go `[]byte`，须用 `tidb_base::gostd::json::base64_std_encode` 编码为标准 base64 字符串（空 `None` 编码为 `null`）。
- 14 处埋点接入：
  - `column.rs::column_stats_is_invalid`（已有 `Option<&SessionVars>`，1 处）
  - `index.rs::index_stats_is_invalid`（已有 `&SessionVars`，1 处）与 `index.rs::query_bytes`（新增 `query_bytes_with_trace(..., sc: Option<&StatementContext>)`，旧签名透传 `None`，1 处）
  - `histogram.rs::{equal_row_count, locate_bucket, less_row_count_with_bkt_idx}`（提供 `*_with_trace(..., sc: Option<&StatementContext>)` 保持现有调用与 govec 签名兼容，5 处）+ `out_of_range_row_count`（已有 `&SessionVars`，1 处）
  - `cmsketch.rs::{query_hash_value, query_top_n, between_count}`（提供 `*_with_trace(..., sc: Option<&StatementContext>)`，5 处）

#### 3.2.2 `crates/planner/src/core/debugtrace.rs`（6 可达函数）

移植 `pkg/planner/core/debugtrace.go` 全部 **6 个** SQL 可达函数（其余 3 个见 §2.2 排除）：
- `binding_hint_json`（`bindingHint.MarshalJSON`：`{"Trying Hint": ...}` / `{"Best Hint": ...}`）
- `debug_trace_try_binding`（`DebugTraceTryBinding`）
- `debug_trace_best_binding`（`DebugTraceBestBinding`）
- `debug_trace_get_stats_tbl`（`debugTraceGetStatsTbl`：`getStatsTblInfo` 全部 9 字段 + 调用 `tidb_statistics::debugtrace::trace_stats_tbl`）
- `convert_access_path_for_debug_trace`（`convertAccessPathForDebugTrace`，递归处理 `partial_index_paths`）：
  - **字段 `omitempty` 对齐**（`pkg/planner/core/debugtrace.go:229-237`）：`IndexName` 与 `PartialPaths` 带 `json:",omitempty"`，为空时**省略键**（不得输出 `""` / `[]` / `null`）；`AccessConditions`、`IndexFilters`、`TableFilters` 无 `omitempty`，始终输出（空为 `[]`，对齐 `exprs_to_strings_for_display`）。
- `debug_trace_access_paths`（`debugTraceAccessPaths`：`"Access paths"` 数组）

#### 3.2.3 `crates/planner/src/cardinality/`（4 函数 + 23 埋点，清零 `check_no_trace` 桩）

- 在 `crates/planner/src/cardinality/trace.rs`：
  - 移植 4 个函数：`debug_trace_get_row_count_input`、`debug_trace_start_estimate_range`（`LowValueEncoded` / `HighValueEncoded` 为 Go `[]byte` → 标准 base64 或 `null`，对齐 `cardinality/trace.go:254-255`）、`DebugTraceAddRowCountType::as_str`（`"Unknown"` / `"Impossible"` / `"Unique point"` / `"Point"` / `"Range"` / `"Small range in ver1 stats"`）、`debug_trace_end_estimate_range`。
  - **删除 `check_no_trace`**（移除 `blocked("D14.3", ...)` 桩 #1 及 `row_count_column.rs:45,113`、`row_count_index.rs:60`、`selectivity.rs:78` 的拦截调用）。
- 在 `row_count_column.rs`（6 处）、`row_count_index.rs`（6 处）、`selectivity.rs`（11 处，给 `out_of_range_eq_selectivity` 补传 `sctx: &PlanCtx<'_>`）接入 RAII `enter_context_common` 与记录调用，并向 `tidb_statistics` 传递 `Some(sc)`。

#### 3.2.4 `crates/planner/src/{optimize.rs, core/*.rs}`（18 埋点，清零 5 个 planner `D14.3` 桩）

- **移除 5 处 `blocked("D14.3", ...)` 桩**：
  - `crates/planner/src/optimize.rs::optimize_stmt_with_binding`（`:373-380`）→ 接入 `Optimize` 上下文、绑定匹配 `RecordAnyValuesWithNames`、`DebugTraceTryBinding`、`DebugTraceBestBinding`（4 处）
  - `crates/planner/src/optimize.rs::optimize`（`:1053-1059`）→ 接入 `optimize` 上下文（1 处）
  - `crates/planner/src/core/optimizer.rs::{do_optimize_plan, logical_optimize, physical_optimize}`（`:528, :1358, :1451`）→ 分别接入 `DoOptimize`、`logicalOptimize`、`physicalOptimize` 上下文（3 处）
- 接入其余 10 处核心优化埋点：
  - `core/logical_plan_builder.rs::get_stats_table`（`EnterContext` + `debug_trace_get_stats_tbl`）
  - `core/stats.rs::{derive_stats4_data_source (+ debug_trace_access_paths), fill_index_path, derive_index_path_stats, derive_table_path_stats, derive_stats_by_filter, derive_path_stats_and_try_heuristics}`（7 处）
  - `core/indexmerge_path.rs::generate_index_merge_path`（1 处）
  - `core/plan_cache.rs::set_parameter_values_into_sctx`（1 处，记录 `"Parameter datums for EXECUTE"`）

#### 3.2.5 全部 35 个 Go `EnterContextCommon` 精确上下文名（对齐 `runtime.Caller(1)`）

为与 Go v8.5.8 输出的 JSON 键名逐字一致，全部 35 处 `enter_context_common` 显式传入对应的 Go 完整符号名：

- `pkg/planner`（2）：`github.com/pingcap/tidb/pkg/planner.{Optimize, optimize}`
- `pkg/planner/core`（11）：`github.com/pingcap/tidb/pkg/planner/core.{DoOptimize, logicalOptimize, physicalOptimize, getStatsTable, deriveStats4DataSource, fillIndexPath, deriveIndexPathStats, deriveTablePathStats, deriveStatsByFilter, derivePathStatsAndTryHeuristics, generateIndexMergePath}`
- `pkg/planner/cardinality`（13）：`github.com/pingcap/tidb/pkg/planner/cardinality.{GetRowCountByColumnRanges, GetRowCountByIntColumnRanges, equalRowCountOnColumn, GetColumnRowCount, GetRowCountByIndexRanges, getIndexRowCountForStatsV1, getIndexRowCountForStatsV2, equalRowCountOnIndex, expBackoffEstimation, Selectivity, getEqualCondSelectivity, outOfRangeEQSelectivity, crossValidationSelectivity}`
- `pkg/statistics`（9）：`github.com/pingcap/tidb/pkg/statistics.(*Histogram).{EqualRowCount, LessRowCountWithBktIdx, OutOfRangeRowCount}`、`github.com/pingcap/tidb/pkg/statistics.{IndexStatsIsInvalid, ColumnStatsIsInvalid}`、`github.com/pingcap/tidb/pkg/statistics.(*Index).QueryBytes`、`github.com/pingcap/tidb/pkg/statistics.(*CMSketch).queryHashValue`、`github.com/pingcap/tidb/pkg/statistics.(*TopN).{QueryTopN, BetweenCount}`

### 3.3 `executorBuilder::build_trace` 与 `TraceExec`（`TARGET='debug'`）

- 沿用 `TARGET='estimation'` 的成熟模式（`crates/executor/src/builder.rs:2295-2345`）：
  1. 在 `executorBuilder::build_trace` 中识别 `v.optimizer_trace && v.optimizer_trace_target == TRACE_PLAN_TARGET_DEBUG`（因外层在 `Session::run_stmt` 的 `needs_inner_compile_retry` 循环内，自动享有异步统计加载与子查询求值重试）。
  2. 保存原 `enable_optimizer_debug_trace` 与 `optimizer_debug_trace` 槽位（比 Go 仅保存 bool 更安全，避免嵌套污染外层）；置 `enable_optimizer_debug_trace = true` 并放入新槽位 `Some(Arc::new(Mutex::new(None)))`。
  3. 调用 `tidb_planner::optimize::optimize_ast_node(...)`。
  4. 无论成功或出错，恢复 `enable_optimizer_debug_trace` 与旧 `optimizer_debug_trace`；若优化成功，从新槽位取出 `OptimizerDebugTraceRoot` 调用 `.marshal_json().into_bytes()`（若为 `None` 则输出 `b"null\n"`，对齐 Go `json.NewEncoder.Encode(nil)`）。
  5. 构造 `TraceExec::new(base, TracePayload::DebugTraceJson(bytes))`；`TraceExec::next` 在首次调用时 `chk.append_bytes(0, bytes)` 并置 `exhausted = true`（`// go: TraceExec.nextOptimizerDebugPlanTrace L2`）。
- **Plan Cache 对齐**：`crates/planner/src/optimize.rs:236-237` 的 `get_plan_from_non_prepared_plan_cache` 已对齐 Go `pkg/planner/optimize.go:77`（仅跳过 `enable_optimizer_ce_trace || enable_optimize_trace`，不跳过 `enable_optimizer_debug_trace`），无需改动。

---

## 4. Part B 设计：`TRACE [FORMAT = 'row' | 'json' | 'log'] <stmt>`

### 4.1 采集层：方案 C2 轻量请求级 `SpanRecorder`（`crates/execdetails/src/tracing/util.rs`）

按负责人已批准的方案 C2，在 `crates/execdetails/src/tracing/util.rs` 实现零全局锁、**零新增第三方 crate 依赖**的请求级 span 采集器（`crates/execdetails/Cargo.toml` 仅依赖 `tidb-base` 与 `tipb`：锁用 `std::sync::Mutex`，64 位非零 `trace_id` 通过 `std::collections::hash_map::RandomState::new().build_hasher()` 生成，时间与 JSON/Base64 全部复用 `tidb-base::gostd` 已有实现：`gostd::time::duration_string`、`gostd::time::from_system_time`、`gostd::time::local`、`Time::append_format_rfc3339_nano`、`gostd::json::base64_std_encode`、`gostd::json::append_string_opts`）：

```rust
pub struct SpanRecorder {
    trace_id: u64,
    next_span_id: AtomicU64,
    trace_exec_details: bool,
    spans: std::sync::Mutex<Vec<RawSpan>>,
}

#[derive(Clone)]
pub struct SpanHandle {
    recorder: Arc<SpanRecorder>,
    span_id: u64,
    active: Arc<std::sync::Mutex<ActiveSpanState>>,
}

pub struct RawSpan {
    pub trace_id: u64,
    pub span_id: u64,
    pub parent_span_id: u64,
    pub operation: String,
    pub start: SystemTime,
    pub duration: Duration,
    pub tags: Vec<(String, String)>,        // sorted by key on formatting (Go fmt.Sprintf("%v", map))
    pub logs: Vec<SpanLogRecord>,
}

pub struct SpanLogRecord {
    pub timestamp: SystemTime,
    pub fields: Vec<(String, String)>,      // e.g. ("event", msg) or ("sql", text)
}
```

核心 API 与语义（对标 Go `pkg/util/tracing/util.go` + `logutil.Eventf` + `basictracer-go@v1.0.0` + `client-go`）：
- `SpanRecorder::new_root(operation: &str, trace_exec_details: bool) -> (Arc<SpanRecorder>, RegionGuard)`：生成 64 位非零 `trace_id` 与根 `span_id`（`parent_span_id = 0`），开始 `"trace"` 根 span。
- `SpanHandle::start_region(op: &str) -> RegionGuard`（对应 `tracing.StartRegion`）：创建子 span，**`Drop` 自动计算 `duration` 并提交 `RawSpan` 至 `SpanRecorder`**；`RegionGuard::handle()` 提供子 `SpanHandle` 以透传给下游（对应 `tracing.StartRegionEx`）。
- `SpanHandle::event(&self, msg: impl Into<String>)`（对应 `logutil.Eventf`）与 `SpanHandle::log_kv(&self, key: &str, val: impl Into<String>)`（对应 `r.Span.LogKV`）：
  - **对齐 `basictracer-go@v1.0.0/span.go:103-116, 200-220` 的 `MaxLogsPerSpan = 100` 环形缓冲语义**：前 49 条顺序保留，第 50..100 槽作环形缓冲保留最新日志，结束 span 时若发生丢弃则在中间槽写入 `("event", "dropped Span logs")` + `("dropped_log_count", "<n>")`。
- `SpanHandle::record_synthetic_span(&self, op: &str, start: SystemTime, duration: Duration, tags: Vec<(String, String)>) -> u64`：写入事后合成的历史起止时间 span（用于 `tikv.*` 子树与 `limitExec.Close > 1ms`），返回新 `span_id` 以便挂载嵌套子 span。
- `SpanRecorder::finish_and_take(&self) -> Vec<RawSpan>`：提取全部已完成 span，供 `TraceExec` 格式化。
- **防 OOM 保护**：单次 `TRACE` 设保护上限 `MAX_SPANS_PER_TRACE = 65_536`（超限时静默丢弃后续 span，避免百万行循环 `Next()` 撑爆内存；对正常查询不可见）。

### 4.2 上下文传递（`ExecCtx` + `tidb_kv::Context` + `ClientRustBackoffer` + `SessionCore`）

- **`crates/executor/src/exec.rs::ExecCtx`**：新增 `pub trace_span: Option<SpanHandle>`（`Clone + Send + Sync`），`with_trace_span(&self, span: SpanHandle) -> ExecCtx` 创建子上下文；`ExecCtx::kv_context()` 自动将 `self.trace_span` 透传到 `tidb_kv::Context`。
- **`crates/kv/src/context.rs::Context`**：新增 `trace_span: Option<SpanHandle>` 与 `with_trace_span` / `trace_span()`（`tidb-kv` 已依赖 `tidb-execdetails`，非 `TRACE` 路径始终为 `None`）。
- **`crates/store/src/copr/client_rust.rs::ClientRustBackoffer`**：新增 `trace_span: Option<SpanHandle>`（与 `kill_cancel` / `exec_details` 同一透传模式；通过 `Variables` / `kv::Context` 注入），并确保 `RegionGuard`/`SpanHandle` **不进入被 pin 的 `send_req_ctx` 异步 future 内部状态**，继续通过 `client_rust.rs:652-675` 的 `MAX_FUTURE_BYTES` 守卫测试。
- **`crates/session/src/session.rs`（`SessionCore`）**：持有 `active_trace_span: Option<SpanHandle>`，进入 `execute_stmt` / `run_stmt` / `Compiler::compile` / `ExecStmt::exec` / `ExecCtx` 构建时派生子 span 并透传，退出时恢复。

### 4.3 N2 架构下 `Session::run_stmt` 驱动内层执行（`executeChild` + `drainRecordSet`）

在 `tidb-rs`（N2 架构）中，`Executor::next(&mut self, ctx: &ExecCtx, chk: &mut Chunk)` 不持有 `&mut Session`，`SessionContext` 也不暴露 `SQLExecutor`。同时 `Trace` 物理计划（`crates/planner/src/core/common_plans.rs:632`，`tidb-planner` 已依赖 `tidb-execdetails`）已携带 `stmt_node`、`format`、`optimizer_trace`。

因此在 `crates/session/src/session.rs::run_stmt`（直接拥有 `&mut Session`）做完整、可重入安全的拦截：

1. **内层 SQL 起始偏移（`crates/parser/grammar/tidb_typed.y` + `ast::TraceStmt`）**：
   - 在 `tidb_typed.y` 中使 `TraceableStmt` 返回 `(Stmt, usize)`（记录内层语句首 token 的精确起始字节偏移，避免 `$span` 起点落在 `TRACE` 关键字或夹带空白/注释，精确对齐 Go `parser.startOffset(&yyS[yypt])` `parser.y:5472-5473`），写入 `ast::TraceStmt.inner_start_offset` 并传至 `common_plans::Trace`，使内层 `execute_stmt_with_raw_span` 切片出精确的 `inner_text` 并保持 AST `Span` 相对 `outer_raw_span_bytes` 偏移有效。
   - 在 `crates/planner/src/core/common_plans.rs::Trace` 新增字段：
     ```rust
     pub runtime_trace: Arc<parking_lot::Mutex<Option<Vec<tidb_execdetails::tracing::util::RawSpan>>>>,
     ```
2. **`run_stmt` 识别范围与外层重试解耦**：
   - 同时检查 `s.plan` 与 `s.execute_plan.as_ref().and_then(|e| e.plan.as_ref())` 是否为 `Trace` 且 `!trace.optimizer_trace`（覆盖直接执行与 `PREPARE`/`EXECUTE` 路径）。
   - 对 `!trace.optimizer_trace`，**跳过外层 `needs_inner_compile_retry` 循环**（因为内层 `execute_child` 会完整走 `se.execute_stmt_with_raw_span` 自带的重试循环，且内层 `stmt_node` 只消费一次）。
   - 若 `executorBuilder::build_trace` 收到 `!v.optimizer_trace` 但 `runtime_trace` 为 `None`（防御性边界，Go `parser.y:12451` 的 `ExplainableStmt` 不含 `TraceStmt`，`EXPLAIN [ANALYZE] TRACE` 本身即为语法错误），明确返回错误 `"runtime trace spans not collected"` 而不 panic。
3. **完整的会话状态保存与恢复（镜像 `execute_explain_hint` `crates/session/src/session.rs:5949-6021`）**：
   - 在调用内层 `se.execute_stmt_with_raw_span` 前，保存并隔离以下全部会话状态，结束后无条件恢复（无论成功、普通错误还是 `blocked` 早退）：
     - `stmt_ctx`（先从内层 `stmt_ctx` 读出 `affected_rows` 记录 `execute done, modify row: {n}` 后再恢复外层 `stmt_ctx`，且先回滚内层 `set_var_hint_restore`）；
     - `vars.in_restricted_sql`（置 `true`，对齐 Go `trace.go:276-280`）；
     - `se.core.active_trace_span`（置 `Some(root_handle.clone())`）与 `internal_request_source`（置 `tidb_kv::option::InternalTxnTrace` = `"Trace"`，`crates/kv/src/option.rs:228`）；
     - `external_read` 报告槽位（避免内层 `begin_stmt()` / `finalize_external_read_report` 污染外层 `TRACE` 指标）；
     - `vars.mem_root` / `disk_root` / `killer` 绑定状态；
     - `subquery_eval_state`、`stats_load_async_wait`、`stats_load_waited_items`、`nonexistent_domain_tables`、`subquery_read_ts`；
     - `vars.start_time`、`sctx.start_time`、`current_plan`、`last_executed_plan`、`ProcessInfo`、`last_found_rows`、`found_in_binding`、`prev_found_in_binding`、`found_in_plan_cache`、`prev_found_in_plan_cache`、`use_plan_baselines`。
   - **显式事务内行为（`BEGIN; TRACE SELECT ...; COMMIT;`）**：`rollback_on_error` 与 `auto_commit_after_stmt` 均受 `!vars.in_txn()` 保护，不会提前提交或回滚外层显式事务；内层 `OnStmtEnd` 结束后恢复外层上下文（在单测与 E2E 中显式覆盖显式事务内的 `TRACE`）。
4. **`execute_child` + `drain_record_set` 语义与 `blocked` 透传**：
   - 抽取具名辅助 `execute_child`（`// go: pkg/executor/trace.go TraceExec.executeChild L2`）与 `drain_record_set`（`// go: pkg/executor/trace.go drainRecordSet L2`，`check_one_translation.py:21-22` 支持跨文件显式路径标注；其余 5 个 `trace.go` 标注全部留在 `crates/executor/src/trace.rs`）。
   - **Router 回退保护**：若内层 `execute_stmt_with_raw_span` 或 `rs.next` 返回 `tidb_base::blocked::blocked_by(&err).is_some()`，必须先调用 `let _ = rs.close(se).await;`（防止 `se.running` 泄漏）并恢复全部会话状态，然后直接返回 `Err(err)`，使 `auto` 模式 router 无损回退、`strict` 模式明确报 `ErrUnsupported`。
   - **普通 SQL 运行期错误（对齐 Go `trace.go:283-289, 305-311`）**：提取 MySQL 错误码 `err_code`，向 `root_handle` 记录 `event("execute with error({err_code}): {err}")`，继续正常产出 trace 结果。
   - 正常排空 `rs` 后记录 `event("execute done, ReturnRow: {row_count}, ModifyRow: {affected_rows}")`，调用 `rs.close(se).await`，再记录 `event("execute done, modify row: {affected_rows}")`（对齐 Go `trace.go:296`），随后恢复外层 `stmt_ctx`、结束根 span `"trace"`，将 `recorder.finish_and_take()` 填入 `trace.runtime_trace`。
5. **构建 `TraceExec` / `SortExec`**：正常执行 `s.exec(&mut se.core)` → `executorBuilder::build_trace` 取出 `runtime_trace` 构造 `TraceExec::new(base, TracePayload::RuntimeTrace { format, spans })`；当 `format == "log"` 时，通过 `new_sort_exec_of`（`crates/executor/src/builder.rs:3306`）外包 `SortExec`（按第 0 列 `time: TypeTimestamp` 升序排列，对齐 Go `pkg/executor/builder.go:1326-1337`）。

### 4.4 读路径 Span & Event 埋点清单与 `tikv.*` 合成 Span

#### 4.4.1 TiDB 读路径埋点（对齐 Go 31 处 `StartRegion*` + 7 处 `Eventf`）

| 模块 | Span 名 / Event 格式 | 对应 Go 位置 | 接入位置（`tidb-rs`） |
|---|---|---|---|
| `session` | `session.ExecuteStmt`, `session.runStmt` (+ `LogKV("sql", origin_text)`), `session.CommitTxn`, `session.RollbackTxn`, `session.doCommitWithRetry`, `ParseSQL`, `session.Execute`, `session.ExecuteInternal` (+ `Eventf("execute: %s")`), `isolation.newOracleFuture` | `session.go:800,928,953,1388,1527,1549,2020,2303`; `isolation/base.go:644` | `crates/session/src/session.rs`（TR-4 核对 `execute_stmt` / `run_stmt` / `execute_internal` / oracle future 精确落点） |
| `compiler` / `planner` | `executor.Compile`, `planner.Preprocess`, `planner.Optimize`（退出时记录，对齐 Go `defer StartRegion(...).End()`） | `compiler.go:46`, `preprocess.go:128`, `optimize.go:140` | `crates/executor/src/compiler.rs`, `crates/planner/src/{core/preprocess.rs, optimize.rs}` |
| `executor` | `ExecStmt.PointGet` (+ `LogKV("sql", origin_text)`), `executor.handleNoDelayExecutor`, `<ExecType>.Next`（使用 Go 类型名如 `*executor.PointGetExecutor.Next` / `*executor.TableReaderExecutor.Next` / `*executor.IndexLookUpExecutor.Next`）, `executor.EvalSubQuery`, `limitExec.Close`（仅 Close > 1ms 合成）, `TableReaderExecutor.Open`, `TableSampleExecutor.Open`, `UnionScanExec.Open`, `buildMem{Index,Table,IndexLookUp,IndexMerge}Reader`, `mem{Index,Table,IndexMerge}Reader.getMemRows`; `Eventf("table scan table: %s, range: %v")` | `adapter.go:341,1034`, `internal/exec/executor.go:452`, `select.go:550,568,609`, `table_reader.go:230,360`, `sample.go:52`, `union_scan.go:76`, `mem_reader.go:74,153,263,435,712,827,1092` | `crates/executor/src/{adapter.rs, internal/exec/executor.rs, select.rs, table_reader.rs, sample.rs, union_scan.rs, mem_reader.rs}` |
| `distsql` / `store` / `infoschema` | `distsql.Select`, `copr.buildCopTasks`, `tikvTxn.BatchGet`, `infoschema.loadTableInfo` | `distsql.go:59`, `coprocessor.go:337`, `txn_driver.go:188`, `infoschema_v2.go:1455` | **`crates/store/src/distsql/mod.rs:46`**（不触碰 legacy `crates/distsql/`）, `crates/store/src/{copr/coprocessor.rs, driver/tikv.rs}`, `crates/infoschema/src/infoschema_v2.rs` |

#### 4.4.2 TiKV RPC Span 与 `ExecDetailsV2` 事后合成（零 `client-rust` 改动）

利用 `crates/store` 现已持有的 RPC 上下文与 `ExecDetailsV2`：
- **Coprocessor 路径（`crates/store/src/copr/client_rust.rs::send_req_ctx`）**：
  - 从 `bo.trace_span` 派生 `regionRequest.SendReqCtx`（带 `Eventf("send Cop request to region %d at %s", region_id, addr)`）与 `rpcClient.SendRequest, region ID: %d, type: Cop`；
  - 收到 `r.resp.exec_details_v2` 后，按 `client-go/internal/client/client.go:826-963` 的 `buildSpanInfoFromResp` 精确算法（含弃用 `TimeDetail` 回退：`WaitWallTimeMs * 1ms` / `ProcessWallTimeMs * 1ms`、无 `tikv.Suspend`；按顺序推进子 span 起始时刻 `t = child.addTo(parent, t)`，其中 `async: true` 带字符串标签 `"async": "true"` 且不推进父游标），从 RPC 开始时刻依次合成：
    - `tikv.RPC`（`total_rpc_wall_time_ns`，为 0 时取非 async 子节点之和）
      - `tikv.Wait`（`wait_wall_time_ns`）→ `tikv.GetSnapshot`（`get_snapshot_nanos`）
      - `tikv.Process`（`process_wall_time_ns`）→ `tikv.RocksDBBlockRead`（`rocksdb_block_read_nanos`）
      - `tikv.Suspend`（`process_suspend_wall_time_ns`）
    （跳过 `dur == 0` 节点；写路径 `tikv.AsyncWrite` 子树在只读节点不触发，保留 `write_detail` 判空兼容）。
- **TSO / PointGet / BatchGet 路径（`crates/store/src/driver/tikv.rs`）**：
  - TSO 获取记录 `TiKVStore.getTimestampWithRetry`；
  - **关键修复（普通 `TRACE` 必须强制挂载单次 `SnapshotRuntimeStats`）**：普通 `TRACE` 查询不开启 `EXPLAIN ANALYZE`，`o.runtime_stats` 为 `None`；因此在 `TikvSnapshot::{get, batch_get}` 中，**只要 `ctx.trace_span().is_some()`**，即便 `o.runtime_stats` 为 `None` 也必须为本次调用构造临时 `local: Arc<tikv_client::SnapshotRuntimeStats>` 挂到 `snap.set_runtime_stats(Some(Arc::clone(&local)))`（结束后恢复 `None`），并**仅用本次 `local.time_detail()`**（非累计 `dst`）合成 `tikv.RPC` → `tikv.Wait` / `tikv.Process` / `tikv.Suspend`（保持 future 尺寸低于 jemalloc 32 KiB `tcache_max` 守卫）。
  - `TikvSnapshot::get` 记录 `tikvSnapshot.get`（保留 Go `snapshot.go:783` `regionRequest.SendReqCtx` 挂于父 span 下的实际树形）与 `regionRequest.SendReqCtx` + `tikv.RPC`；`TikvSnapshot::batch_get` 记录 `tikvTxn.BatchGet` 与 `regionRequest.SendReqCtx` + `tikv.RPC`。
- **已知范围边界（显式声明，不阻塞 `D14.3` 关块）**：
  - `client-rust` 内部隐藏的重试/缓存缺失细节（`loadRegion` / `loadRegionByID` / `scanRegions` / `tikv.backoff.*` / `PointGet` 单次 RPC 的 `region ID` 及 `tikv.GetSnapshot`、`tikv.RocksDBBlockRead` 两项 `ScanDetailV2` 子 span）当前未通过 `client-rust` 回调暴露。本文不要求在 `D14.3` 修改 `client-rust` 仓；若后续需要进一步补齐 `PointGet` 重试级子 span，可在 `client-rust` 增加单个轻量 `RpcTraceObserver` 独立跟进。

### 4.5 三种输出格式精确契约

1. **`FORMAT = 'row'`（默认，3 列：`operation`, `startTS`, `duration`）**：
   - 从 `Vec<RawSpan>` 重建树（按 `parent_span_id` 挂载；若遇异常孤立 span 则挂载至根 `"trace"` 下兜底，避免丢行；正常路径所有 span 均由根派生，无孤立节点）；
   - `dfs_tree`（`pkg/executor/trace.go:321-362`）：
     - 缩进：根前缀 `""` → 子前缀 `"  "`；非根且非最后子节点用 `"├─"` + 下层 `"│ "`；最后子节点用 `"└─"` + 下层 `"  "`；
     - 子节点排序：按子 span `start` 升序稳定排序；
     - `startTS`：经 `gostd::time::from_system_time`（使用进程本地时区 `time.Local`，与 Go `start.Format("15:04:05.000000")` 一致，**截断**到微秒而非四舍五入，并在 `TZ=Asia/Tokyo` 实测验证）；
     - `duration`：直接复用 `tidb_base::gostd::time::duration_string`（`0s`、`375ns`、`39.5µs`、`1.425104ms` 等）。
2. **`FORMAT = 'json'`（1 列：`operation`）**：
   - 将 span 树编码为 Go `[]*appdash.Trace` 精确 JSON（顶层为单元素数组 `[{...}]`，空时输出 `null`）：
     - `ID`: `{"Trace":"%016x","Span":"%016x","Parent":"%016x"}`（根 `Parent` 为 `"0000000000000000"`）；
     - `Annotations`（严格按 `appdash/opentracing/recorder.go:54-76` 顺序，非 nil `Value` 均用 `gostd::json::base64_std_encode` 编码，空非 nil 字节切片编码为 `""`，仅 `_schema:*` 的 `Value` 为 `null`）：
       1. `{"Key":"Name","Value":b64(op)}`, `{"Key":"_schema:name","Value":null}`
       2. 每条 log（对齐 `appdash/opentracing/json.go:42-47`）：若 `fields` 仅含 1 个键 `"event"` 则 `msg = raw(val)`，否则按 Go `json.Marshal(map[string]string)`（键排序、`escapeHTML = true`）编码；输出 `{"Key":"Msg","Value":b64(msg)}`, `{"Key":"Time","Value":b64(rfc3339nano_local)}`, `{"Key":"_schema:log","Value":null}`
       3. 每个 tag：`{"Key":k,"Value":b64(v)}`
       4. `{"Key":"Span.Start","Value":b64(rfc3339nano_local)}`, `{"Key":"Span.End","Value":b64(rfc3339nano_local)}`, `{"Key":"_schema:Timespan","Value":null}`（`Time::append_format_rfc3339_nano` 使用 `gostd::time::local()`，在 `TZ=Asia/Tokyo` 下输出 `+09:00` 偏移，与 Go `appdash/reflect.go:15-17` 一致）
     - `Sub`：无子节点输出 `null`，否则输出子 `Trace` 数组。
   - **分块拆行**：按 `const MAX_ROW_LEN: usize = 4096` 字节切分，经 `Chunk::append_string(0, slice)`（接收 `&[u8]`，与 Go `trace.go:262-267` 逐字节一致且无 UTF-8 切片 panic）。
3. **`FORMAT = 'log'`（4 列：`time TIMESTAMP(6)`, `event`, `tags`, `spanName`）**：
   - `generate_log_result`（`pkg/executor/trace.go:364-388`）：
     - 时间戳经 `gostd::time::from_system_time`（`time.Local`）+ **`FromGoTime` 规则（`+500ns` 四舍五入至微秒，`fsp = 6`）**构造 `TypeTimestamp(6)`（与 `dfsTree` 的截断区分，完全对齐 Go `pkg/types/time.go:183-191`）；
     - 每个 span 先输出一行 `(span.start, "--- start span " + op + " ----", "", op)`；
     - `tags`：空为 `""`，非空按 Go `fmt.Sprintf("%v", map)` 格式（`map[k1:v1 k2:v2]`，键排序）；
     - 遍历 `span.logs` 中每个 `field`：**仅当 `field.key == "event"`** 时输出 `(log.timestamp, field.val, tags, op)`（自然过滤 `LogKV("sql", ...)`）。
   - `executorBuilder::build_trace` 通过 `new_sort_exec_of` 在外层包裹 `SortExec`（按第 0 列 `time` 升序；`cmp_time` 比较完整微秒时间，E2E 在 `TZ=Asia/Tokyo` 下同时校验列元数据与线协议显示格式与 Go v8.5.8 逐字一致）。

---

## 5. 对外契约核对

- **etcd keys / lease 顺序**：不变更任何 etcd key 或 lease。
- **HTTP / gRPC 路由**：不新增或修改任何 HTTP / gRPC 路由（`/optimize_trace/dump/{filename}` 已在 `D14.2 O-4b` 完成）。
- **线协议 / 权限 / 错误格式**：
  - `TRACE PLAN TARGET = 'debug'` 返回 1 列 `Debug_trace`（`TypeVarchar(MaxBlobWidth)`），内容为紧凑 JSON（`escape_html = false` + 尾随 `\n`，无根时 `"null\n"`），无额外 `SuperPriv` 校验（沿用内层表权限）。
  - `TRACE`（`row` / `json` / `log`）列定义与 Go `PlanBuilder.buildTrace` 100% 一致（已在 `crates/planner/src/core/planbuilder.rs:818-930` 就绪）。
  - 非法 `FORMAT` / `TARGET` 报错文案不变；`ast_is_read_only` 对 `Stmt::Trace` 维持 `false`（对齐 Go）；`router/precheck.rs` 仅放行只读内层语句，写语句与 `FOR UPDATE`/`FOR SHARE` 拒绝，内层遇 `blocked` 错误时在返回结果集前关闭子 `rs` 并透传以便 router 正确回退。
  - 表不存在错误（`1146`）在 Go 与 Rust 均于外层 `Preprocess`（`preprocess.go:541` `is.TableByName` → `infoschema.ErrTableNotExists`）阶段直接返回错误（已由 Go v8.5.8 实机探针确认）；内层运行期错误在 `executeChild` / `drainRecordSet` 中记录 `execute with error(%d): %s` 而不丢弃已采集的 trace。
- **资源阈值（内存、时间、并发）**：
  - 非 `TRACE` 查询零额外分配、零全局锁竞争（仅 1 次 `bool` / `Option::None` 判定）。
  - `SpanRecorder` 实现 `basictracer` 的 `MaxLogsPerSpan = 100`（前 49 + 环形 51 + `dropped Span logs`）与 `MAX_SPANS_PER_TRACE = 65_536` 上限防 OOM；`DebugTraceGuard` 与 `RegionGuard` 均采用 RAII `Drop` 防早退/panic 泄漏；`TikvSnapshot` 与 `ClientRustHelper::send_req_ctx` 均保持 future 尺寸在现有守卫阈值内。
- **Metrics 名称与标签**：不变更现有 metrics。
- **混合集群兼容性**：与 Go TiDB v8.5.8 共享相同 SQL 语法、列元数据、JSON 结构（`Debug_trace`、`appdash.Trace`）与日志格式，无任何跨节点协议变更。

---

## 6. 切片实施与验证计划

控制每个 PR 非测试代码 ≤ ~1,000 行，按以下 4 个连续切片推进并关块 `D14.3`：

| 切片 | 改动文件与职责 | 估算规模 | 验证与桩/块变动 |
|---|---|---:|---|
| **TR-1** | `crates/sessionctx/src/{stmtctx.rs, debugtrace.rs}` + `crates/statistics/src/{debugtrace.rs, histogram.rs, index.rs, cmsketch.rs, column.rs}`（`StatementContext.optimizer_debug_trace` + RAII `DebugTraceGuard` + `statistics` 7 函数与 14 埋点） | ~700 行 | `tidb-sessionctx` + `tidb-statistics` 单测（Go v8.5.8 JSON 逐字段比对、ID 排序、base64、`TopNSize`/`HistogramSize` `-1` vs `0`、`endIdx<=startIdx` 早退、NaN/早退安全、`TZ=Asia/Tokyo`）；`check_*.py` / `clippy` |
| **TR-2** | `crates/planner/src/{core/debugtrace.rs, cardinality/trace.rs, cardinality/{row_count_column,row_count_index,selectivity}.rs, optimize.rs, core/{optimizer,stats,logical_plan_builder,indexmerge_path,plan_cache}.rs}` + `crates/executor/src/{builder.rs, trace.rs, select.rs}` + `scripts/stub_ratchet.tsv` + **配对 `tidb-rs-tracker` PR** | ~900 行 | 移除全部 **6 个** `planner` `D14.3` 桩（`planner` -6）；收敛 `TraceExec.nextOptimizerDebugPlanTrace`；**Live Mixed-Cluster Strict E2E** 对比 `TRACE PLAN TARGET='debug'`（PointGet / IndexRange / TableScan / Join / `SELECT 1` / 无效 target）vs Go v8.5.8 |
| **TR-3** | `crates/execdetails/src/tracing/{mod.rs, util.rs}` + `crates/kv/src/context.rs` + `crates/executor/src/exec.rs` + `crates/parser/src/ast.rs` & `tidb_typed.y`（方案 C2 `SpanRecorder`、复用 `tidb-base::gostd` 时间/JSON/Base64、`basictracer` 100-log 环形缓冲、`appdash` JSON / `dfsTree` / `generateLogResult` / `build_tikv_spans_from_exec_details_v2`、上下文透传、`TraceableStmt` `inner_start_offset`） | ~750 行 | 全覆盖单测：`appdash` base64 & 16-hex schema、`dfsTree` 缩进/排序/微秒截断、`generateLogResult` `event` 过滤与 `+500ns` 舍入、`MaxLogsPerSpan=100` 丢弃标记、`ExecDetailsV2` + `TimeDetail` 回退合成树、`TZ=Asia/Tokyo` |
| **TR-4** | 读路径 31 处 `StartRegion*` + 7 处 `Eventf` 埋点（`session`/`executor`/`planner`/`store/distsql`/`store/copr`/`store/driver`/`infoschema`，含 `ClientRustBackoffer` 与 `TikvSnapshot` 强制单次 `SnapshotRuntimeStats`）+ `Session::run_stmt`（完整状态隔离 + `execute_child`/`drain_record_set` + `blocked` 透传）+ `executorBuilder::build_trace`（移除 `trace_deferred_to_d143`、`FORMAT='log'` `new_sort_exec_of`）+ `TraceExec`（`next_row_json`/`next_trace_log`/`dfs_tree`/`generate_log_result`）+ `scripts/stub_ratchet.tsv` + **配对 `tidb-rs-tracker` PR（以 `#1433` 合入为前提，登记 `D14.3` `trace` `7/7` `done` 并关块 `D14.3` 264/264 入 `blocks_done.tsv`，WIP `-1`）** | ~850 行 | 移除最后 1 个 `D14.3` 桩（`executor` -1，全仓 **0 `D14.3` 桩**）；`converge.py` `D14.3` **264/264 OK**；`MAX_FUTURE_BYTES` 守卫绿；全套 `check_*.py` + `parts.py` + `tracker.py` 绿；**Live Mixed-Cluster Strict E2E**（`TZ=Asia/Tokyo`，对 Go v8.5.8 + patched TiKV）覆盖 `row`/`json`/`log` 三格式（PointGet、IndexLookUp、TableReader、Join、显式事务内 `TRACE`、运行期错误、非存在表 `1146` 错误、非 `TRACE` 零回归） |

---

## 7. 待评审确认事项

1. **不可达/豁免范围确认**：维持 `pkg/util/tracing/util.go` 11 函数在 `D14.0` 的既定豁免（仅按方案 C2 实现 SQL `TRACE` 所需采集语义），且 `pkg/planner/core/debugtrace.go` 中仅 `PLAN REPLAYER`/failpoint 可达的 3 函数（`DebugTraceReceivedCommand`、`binaryParamInfo.MarshalJSON`、`stabilizeGetStatsTblInfo`）不纳入 `D14.3` 实现。
2. **`client-rust` 边界确认**：`D14.3` 不改动 `dulao5/client-rust`，直接在 `tidb-store` 利用现有 `CopSender` 响应的 `ExecDetailsV2` 与 `TikvSnapshot` 按需挂载的单次 `SnapshotRuntimeStats` 合成 `tikv.RPC` / `tikv.Wait` / `tikv.Process` / `tikv.Suspend`（Coprocessor 含 `tikv.GetSnapshot` / `tikv.RocksDBBlockRead`）；`client-rust` 内部重试与 `PointGet` `ScanDetailV2` 细分子 span 留作可选后续。
3. **切片顺序确认**：先落地 Part A（`TR-1` → `TR-2`，先消 6 个 `planner` 桩并验证 `TARGET='debug'`），再落地 Part B（`TR-3` → `TR-4`，消最后 1 个 `executor` 桩并在 `#1433` 合入后关闭 `D14.3`）。
