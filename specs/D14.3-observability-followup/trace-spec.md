# D14.3 Part 3：`TRACE [FORMAT='row'|'json'|'log']` 与 `TRACE PLAN TARGET='debug'` —— 规格说明

> **状态**：**Part 3 规格修订版**（2026-12-21，已完成 `pro` 独立自审并按 Lucky 首轮评审 `032ff1e0` 补齐全部 4 项修改与 4 项 nit，待 Lucky 复审与 Maya 批准；Part 1 Top SQL 151/151 已合入 `#1410` + `tracker#376`；Part 2 Statements Summary v2 106/106 收官 PR `#1433` + `tracker#381` 评审中）。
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

### 2.1 全部 7 个 `D14.3` 函数与 7 个 `D14.3` 桩：100% SQL 可达

| 项 | Go 源码位置 / Rust 桩位置 | SQL 实际入口链（Go TiDB v8.5.8） | 实机 Go v8.5.8 探针验证 | 处置 |
|---|---|---|---|---|
| `TraceExec.nextOptimizerDebugPlanTrace` | `pkg/executor/trace.go:135` | `TRACE PLAN TARGET = 'debug' <stmt>` → `parser.y:5493-5503` → `PlanBuilder.buildTrace:5800-5804`（列 `Debug_trace`）→ `TraceExec.Next:90-91` | `SELECT * FROM t WHERE a = 10` 输出 5373B JSON；`WHERE id = 1` 输出 `[{"github.com/pingcap/tidb/pkg/planner.Optimize":null}]`；`SELECT 1` 输出 407B JSON（非法 target 仍报 `"trace plan target should only be 'estimation'"`） | **实现（Part A）** |
| 6 个 `planner` `D14.3` 桩 | `cardinality/trace.rs::check_no_trace`<br>`core/optimizer.rs::{do_optimize_plan, logical_optimize, physical_optimize}`<br>`optimize.rs::{optimize, optimize_stmt_with_binding}` | 均由 `nextOptimizerDebugPlanTrace` 置 `stmtCtx.EnableOptimizerDebugTrace = true` 后调用 `core.OptimizeAstNode` 直接触达 | 上述 `SELECT * FROM t WHERE a = 10` 探针依次经过 `Optimize` → `optimize` → `DoOptimize` → `logicalOptimize` → `physicalOptimize` → `getStatsTable` → `cardinality` 全链路 | **实现并清零（Part A）** |
| `TraceExec.nextRowJSON` + `dfsTree` | `pkg/executor/trace.go:229, 321` | `TRACE <stmt>` / `TRACE FORMAT = 'row' <stmt>` / `TRACE FORMAT = 'json' <stmt>` → `parser.y:5464-5484` → `PlanBuilder.buildTrace:5812-5824` → `TraceExec.Next:101-102` | `TRACE SELECT * FROM t WHERE a = 10` 返回 16 行 ASCII 树 `(operation, startTS, duration)`；`FORMAT='json'` 返回按 4096B 拆行的 `[]*appdash.Trace` JSON | **实现（Part B）** |
| `TraceExec.nextTraceLog` + `generateLogResult` | `pkg/executor/trace.go:215, 364` | `TRACE FORMAT = 'log' <stmt>` → `PlanBuilder.buildTrace:5825-5832` → `executorBuilder.buildTrace:1326-1337`（外包 `SortExec` 按第 0 列 `time` 排序）→ `TraceExec.Next:99-100` | `TRACE FORMAT='log' SELECT * FROM t WHERE a = 10` 返回 22 行 `(time, event, tags, spanName)`，按时间戳升序排列 | **实现（Part B）** |
| `TraceExec.executeChild` + `drainRecordSet` | `pkg/executor/trace.go:272, 299` | 由 `nextRowJSON`（`:235`）与 `nextTraceLog`（`:221`）共同调用，执行内层语句并排空 `RecordSet` | 探针日志包含 `execute done, ReturnRow: 2, ModifyRow: 0` 与 `execute done, modify row: 0` | **实现（Part B）** |
| `crates/executor/src/trace.rs::trace_deferred_to_d143` | `crates/executor/src/trace.rs:29` | 阻断上述两类 SQL 的统一边界桩 | Part A + Part B 落地后彻底移除 | **清零（Part B）** |

### 2.2 不可达 / 非 SQL `TRACE` 函数排查与归类处置（不实现）

| Go 文件与符号 | 数量 | 当前块归属 | 不可达 / 排除证据（Go v8.5.8 源码） | 处置 |
|---|---:|---|---|---|
| `pkg/util/tracing/util.go`: `CallbackRecorder.RecordSpan`, `NewRecordedTrace`, `noopSpan`, `SpanFromContext`, `ChildSpanFromContxt` | 5 | `D14.0`（已豁免） | **零生产调用方**，仅 `pkg/util/tracing/util_test.go:30-115` 调用（`TraceExec.CollectedSpans` 在 `trace.go:58` 定义但从未读写） | **维持 `D14.0` 豁免，不实现** |
| `pkg/util/tracing/util.go`: `StartRegionWithNewRootSpan` | 1 | `D14.0`（已豁免） | 仅在 `pkg/server/conn.go:1328` 当 `cfg.OpenTracing.Enable == true`（外部 Jaeger 导出）时调用，非 SQL `TRACE` 路径 | **维持 `D14.0` 豁免，不实现** |
| `pkg/util/tracing/util.go`: `TraceInfoFromContext`, `ContextWithTraceInfo` | 2 | `D14.0`（已豁免） | 仅用于 `runtime/trace` logger 字段、DDL job trace 与 TiKV `SourceStmt.{ConnectionId, SessionAlias}` 注入，不参与 SQL `TRACE` 输出 | **维持 `D14.0` 豁免，不实现** |
| `pkg/util/tracing/util.go`: `StartRegion`, `StartRegionEx`, `Region.End` | 3 | `D14.0`（已豁免） | SQL `TRACE` 实际依赖的核心语义；维持 `D14.0` 既有豁免记录不变，在 `crates/execdetails/src/tracing/util.rs` 以方案 C2 轻量 `SpanRecorder` 实现等价接口 | **方案 C2 实现（不改动已关闭的 `D14.0`）** |
| `pkg/planner/core/debugtrace.go`: `DebugTraceReceivedCommand` (`:77`), `(*binaryParamInfo).MarshalJSON` (`:57`) | 2 | `D09.0` | 仅由 `pkg/session/session.go:2069` 在 `sessVars.InPlanReplayer` 或 `PLAN REPLAYER CAPTURE` 命中时调用；`TraceExec.nextOptimizerDebugPlanTrace` 直调 `core.OptimizeAstNode`，不经此路径（属 `PLAN REPLAYER` / `D09.0` 范围） | **不实现** |
| `pkg/planner/core/debugtrace.go`: `stabilizeGetStatsTblInfo` (`:208`) | 1 | `D09.0` | 仅在 Go failpoint `DebugTraceStableStatsTbl` 下调用（纯单测稳定性辅助） | **不实现** |
| 写路径 / DDL / autoid 的 `StartRegion*`（12 处）与 `Eventf`（1 处） | 13 处 | 写路径（`X`） | `executor/write.go:95`, `insert.go:60,128,157,188`（含 `prefetchDataCache`）, `insert_common.go:1217`, `table/tables/{tables,index}.go`, `table/table.go`, `meta/autoid/autoid*.go` — 均属只读节点不承接的写路径 | **排除（`X`）** |

> **HOLD 块合规确认**：本 Part 3 涉及的全部新增代码均属于 `D14.3`（及 `D00.1` / `D09.0` / `D10.6` / `D11.1` 共享辅助，其中 `StatsLoadedStatus::status_to_string()` 已在 `crates/statistics/src/histogram.rs:1035` 就绪），**完全不触碰、不登记、不标注 `D06.6` / `D10.11` / `D11.2` 三个 HOLD 块**。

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
   - `StatementContext::reset` 与 `crates/executor/src/select.rs::reset_context_of_stmt` 同步重置 `enable_optimizer_debug_trace = false` 且 `optimizer_debug_trace = None`，防止跨语句残留。
2. **`crates/sessionctx/src/debugtrace.rs`**：
   - 新增 4 个基于 `&StatementContext` 的包装函数 + RAII 守卫（对齐 Go `base.go:97-159`）：
     - `get_or_init_debug_trace_root(sc: &StatementContext) -> Option<Arc<Mutex<Option<OptimizerDebugTraceRoot>>>>`（槽位存在且内部为 `None` 时初始化 `OptimizerDebugTraceRoot::new()`）。
     - `enter_context_common(sc: &StatementContext, func_name: &str) -> DebugTraceGuard<'_>`：调用 `enter_context(func_name)` 并返回 RAII 守卫，**`Drop` 自动调用 `leave_context_common(sc)`**，保证 Rust 早退 `?` 或 panic 时严格对齐 Go `defer debugtrace.LeaveContextCommon(sctx)`。
     - `leave_context_common(sc: &StatementContext)`。
     - `record_any_values_with_names(sc: &StatementContext, vals: Vec<TraceValue>)` 与便捷辅助 `append_step_to_current_context` / `append_step_with_name_to_current_context`。
   - **热路径零开销**：所有调用点先检查 `if sc.enable_optimizer_debug_trace`，默认 `false` 时仅一次 bool 读、零锁零分配。

### 3.2 四层埋点与辅助函数清单

#### 3.2.1 `crates/statistics`（7 函数 + 14 埋点）

- **依赖约束**：`tidb-statistics` 依赖 `tidb-sessionctx`（不依赖 `tidb-planner`），统计层通过 `Option<&StatementContext>`（或已有 `&SessionVars` 参数的 `.stmt_ctx()`）写入 `OptimizerDebugTraceRoot`。
- 新增 `crates/statistics/src/debugtrace.rs` 移植 `pkg/statistics/debugtrace.go` 全部 **7 个**函数：
  - `trace_cm_sketch_info`（`traceCMSketchInfo`）
  - `trace_col_stats`（`traceColStats`）与 `trace_idx_stats`（`traceIdxStats`）：
    - **`TopNSize` 与 `HistogramSize` 定案**：`TopN` 为 `Option<TopN>`，`None` 输出 `TopNSize: -1`、否则输出 `topn.top_n.len() as i64`。Go `pkg/statistics/` 中 `NewHistogram` 与 `DropUnnecessaryData`（`index.go:95`、`column.go:203`）始终分配非空 `make([]Bucket, 0)`，全仓仅单测专用的 `Index.EvictAllStats`（`index.go:166`）会置 `Buckets = nil`；因此生产路径中 `HistogramSize` 直接输出 `hist.buckets.len() as i64`，无需改动 `Histogram.buckets: Vec<Bucket>` 结构。
    - `LoadingStatus` 直接复用 `StatsLoadedStatus::status_to_string()`（`crates/statistics/src/histogram.rs:1035`）。
  - `trace_stats_tbl`（`TraceStatsTbl`）：**`Columns` 与 `Indices` 按列/索引 ID 升序排序**（对齐 Go `slices.Sort`，`debugtrace.go:155, 170`）。
  - `debug_trace_locate_bucket`（`debugTraceLocateBucket`：`"Locate value in buckets"` → `{Value, BucketIdx, Exceed, InBucket, MatchLastValue}`）
  - `debug_trace_buckets`（`DebugTraceBuckets`：`"Related Buckets in Histogram"` → `[]{Index, Count, Repeat}`）
  - `debug_trace_topn_range`（`debugTraceTopNRange`：`"Related TopN Range"` → `{FirstEncoded, LastEncoded, Count, FirstIdx, LastIdx}`）：**当 `end_idx <= start_idx` 时早退不记录**，且 `LastIdx = end_idx - 1`（`debugtrace.go:253-259`）；`FirstEncoded` / `LastEncoded` 为 Go `[]byte`，使用 `tidb_base::gostd::json::base64_std_encode` 编码为标准 base64 字符串（`None` 编码为 `null`）。
- 14 处埋点接入：`column.rs::column_stats_is_invalid`（1）、`index.rs::{index_stats_is_invalid, query_bytes_with_trace}`（2）、`histogram.rs::{equal_row_count_with_trace, locate_bucket_with_trace, less_row_count_with_bkt_idx_with_trace, out_of_range_row_count}`（6）、`cmsketch.rs::{query_hash_value_with_trace, query_top_n_with_trace, between_count_with_trace}`（5）。

#### 3.2.2 `crates/planner/src/core/debugtrace.rs`（6 可达函数）

移植 `pkg/planner/core/debugtrace.go` 全部 **6 个** SQL 可达函数（其余 3 个见 §2.2 排除）：
- `binding_hint_json`（`bindingHint.MarshalJSON`：`{"Trying Hint": ...}` / `{"Best Hint": ...}`）
- `debug_trace_try_binding`（`DebugTraceTryBinding`）、`debug_trace_best_binding`（`DebugTraceBestBinding`）
- `debug_trace_get_stats_tbl`（`debugTraceGetStatsTbl`：`getStatsTblInfo` 全部 9 字段 + 调用 `tidb_statistics::debugtrace::trace_stats_tbl`）
- `convert_access_path_for_debug_trace`（`convertAccessPathForDebugTrace`，递归处理 `partial_index_paths`）：`IndexName` 与 `PartialPaths` 带 `json:",omitempty"`，为空时**省略键**；`AccessConditions`、`IndexFilters`、`TableFilters` 无 `omitempty`，始终输出（空为 `[]`）。
- `debug_trace_access_paths`（`debugTraceAccessPaths`：`"Access paths"` 数组）

#### 3.2.3 `crates/planner/src/cardinality/`（4 函数 + 23 埋点，清零 `check_no_trace` 桩）

- `crates/planner/src/cardinality/trace.rs`：移植 `debug_trace_get_row_count_input`、`debug_trace_start_estimate_range`（`LowValueEncoded` / `HighValueEncoded` 标准 base64 或 `null`）、`DebugTraceAddRowCountType::as_str`（`"Unknown"` / `"Impossible"` / `"Unique point"` / `"Point"` / `"Range"` / `"Small range in ver1 stats"`）、`debug_trace_end_estimate_range`；**删除 `check_no_trace`（`D14.3` 桩 #1）**。
- `row_count_column.rs`（6 处）、`row_count_index.rs`（6 处）、`selectivity.rs`（11 处，给 `out_of_range_eq_selectivity` 补传 `sctx: &PlanCtx<'_>`）接入 RAII `enter_context_common` 与记录调用，并向 `tidb_statistics` 传递 `Some(sc)`。

#### 3.2.4 `crates/planner/src/{optimize.rs, core/*.rs}`（18 埋点，清零 5 个 planner `D14.3` 桩）

- **移除 5 处 `blocked("D14.3", ...)` 桩**：`optimize.rs::{optimize_stmt_with_binding, optimize}`（5 处埋点）与 `core/optimizer.rs::{do_optimize_plan, logical_optimize, physical_optimize}`（3 处埋点）。
- 接入其余 10 处：`core/logical_plan_builder.rs::get_stats_table`（1）、`core/stats.rs`（7）、`core/indexmerge_path.rs::generate_index_merge_path`（1）、`core/plan_cache.rs::set_parameter_values_into_sctx`（1）。

#### 3.2.5 全部 35 个 Go `EnterContextCommon` 精确上下文名（对齐 `runtime.Caller(1)`）

- `pkg/planner`（2）：`github.com/pingcap/tidb/pkg/planner.{Optimize, optimize}`
- `pkg/planner/core`（11）：`github.com/pingcap/tidb/pkg/planner/core.{DoOptimize, logicalOptimize, physicalOptimize, getStatsTable, deriveStats4DataSource, fillIndexPath, deriveIndexPathStats, deriveTablePathStats, deriveStatsByFilter, derivePathStatsAndTryHeuristics, generateIndexMergePath}`
- `pkg/planner/cardinality`（13）：`github.com/pingcap/tidb/pkg/planner/cardinality.{GetRowCountByColumnRanges, GetRowCountByIntColumnRanges, equalRowCountOnColumn, GetColumnRowCount, GetRowCountByIndexRanges, getIndexRowCountForStatsV1, getIndexRowCountForStatsV2, equalRowCountOnIndex, expBackoffEstimation, Selectivity, getEqualCondSelectivity, outOfRangeEQSelectivity, crossValidationSelectivity}`
- `pkg/statistics`（9）：`github.com/pingcap/tidb/pkg/statistics.(*Histogram).{EqualRowCount, LessRowCountWithBktIdx, OutOfRangeRowCount}`、`github.com/pingcap/tidb/pkg/statistics.{IndexStatsIsInvalid, ColumnStatsIsInvalid}`、`github.com/pingcap/tidb/pkg/statistics.(*Index).QueryBytes`、`github.com/pingcap/tidb/pkg/statistics.(*CMSketch).queryHashValue`、`github.com/pingcap/tidb/pkg/statistics.(*TopN).{QueryTopN, BetweenCount}`

### 3.3 `executorBuilder::build_trace` 与 `TraceExec`（`TARGET='debug'`）

沿用 `TARGET='estimation'` 模式（`crates/executor/src/builder.rs:2295-2345`）：保存原 `enable_optimizer_debug_trace` 与 `optimizer_debug_trace` 槽位（比 Go 仅保存 bool 更安全，避免嵌套污染外层）；置 `true` 并放入新槽位后运行 `optimize_ast_node`；无论成败恢复原值；成功则以 `.marshal_json().into_bytes()`（空槽输出 `b"null\n"`）构造 `TracePayload::DebugTraceJson`，`TraceExec::next` 首次输出后置 `exhausted = true`（`// go: TraceExec.nextOptimizerDebugPlanTrace L2`）。`get_plan_from_non_prepared_plan_cache`（`optimize.rs:236-237`）已对齐 Go，无需改动。

---

## 4. Part B 设计：`TRACE [FORMAT = 'row' | 'json' | 'log'] <stmt>`

### 4.1 采集层：方案 C2 轻量请求级 `SpanRecorder`（`crates/execdetails/src/tracing/util.rs`）

按负责人已批准的方案 C2，在 `crates/execdetails/src/tracing/util.rs` 实现零全局锁、**零新增第三方 crate 依赖**的请求级 span 采集器（锁用 `std::sync::Mutex`，64 位非零 `trace_id` 通过 `RandomState::new().build_hasher()` 生成，时间与 JSON/Base64 全部复用 `tidb-base::gostd`：`gostd::time::duration_string`、`gostd::time::from_system_time`、`gostd::time::local`、`Time::append_format_rfc3339_nano`、`gostd::json::base64_std_encode`、`gostd::json::append_string_opts`）：

- `SpanRecorder::new_root(operation: &str, trace_exec_details: bool) -> (Arc<SpanRecorder>, RegionGuard)`：生成 64 位非零 `trace_id` 与根 `span_id`（`parent_span_id = 0`），开始 `"trace"` 根 span。
- `SpanHandle::start_region(op: &str) -> RegionGuard`（`StartRegion`）与 `RegionGuard::handle()`（`StartRegionEx`）：`Drop` 自动计算 `duration` 并提交 `RawSpan`。
- `SpanHandle::event` / `SpanHandle::log_kv`：**严格对齐 `basictracer-go@v1.0.0/span.go:103-116, 200-220` 的 `MaxLogsPerSpan = 100` 环形缓冲语义**：前 49 条顺序保留，后 51 槽作环形缓冲保留最新日志；结束 span 时若发生丢弃，在中间槽写入 **3 个字段** `("event", "dropped Span logs")`、`("dropped_log_count", "<dropped + 1>")`、`("component", "basictracer")`，并保留**最后一条被丢弃日志的时间戳**。
- `SpanHandle::record_synthetic_span(&self, op, start, duration, tags) -> u64`：写入事后合成的历史起止时间 span（`tikv.*` 子树与 `limitExec.Close > 1ms`）。
- 单次 `TRACE` 设保护上限 `MAX_SPANS_PER_TRACE = 65_536` 防止极端查询 OOM。

### 4.2 上下文传递（`ExecCtx` + `tidb_kv::Context` + `ClientRustBackoffer` + `SessionCore`）

- `ExecCtx`（`crates/executor/src/exec.rs`）与 `tidb_kv::Context`（`crates/kv/src/context.rs`）新增 `trace_span: Option<SpanHandle>`（廉价 `Clone`，非 `TRACE` 始终 `None`）；`ExecCtx::kv_context()` 自动透传。
- `ClientRustBackoffer`（`crates/store/src/copr/client_rust.rs`）新增 `trace_span: Option<SpanHandle>`，并确保 `RegionGuard`/`SpanHandle` 不进入被 pin 的 `send_req_ctx` future 内部状态（满足 `MAX_FUTURE_BYTES` 守卫测试 `client_rust.rs:652-675`）。
- `SessionCore` 持有 `active_trace_span: Option<SpanHandle>`。

### 4.3 N2 架构下 `Session::run_stmt` 驱动内层执行（`executeChild` + `drainRecordSet`）

1. **内层 SQL 起始偏移**：`tidb_typed.y` 中 `TraceableStmt` 返回 `(Stmt, usize)`（内层语句首 token 字节偏移，精确对齐 Go `parser.startOffset(&yyS[yypt])` `parser.y:5472-5473`），写入 `ast::TraceStmt.inner_start_offset` 并传入 `common_plans::Trace`；`Trace` 新增 `runtime_trace: Arc<Mutex<Option<Vec<RawSpan>>>>`。
2. **`run_stmt` 识别与外层重试解耦**：同时检查 `s.plan` 与 `s.execute_plan.as_ref().and_then(|e| e.plan.as_ref())` 是否为 `!optimizer_trace` 的 `Trace`；对 runtime `TRACE` **跳过外层 `needs_inner_compile_retry` 循环**（由内层 `execute_stmt_with_raw_span` 自带重试处理）。若 `build_trace` 收到 `!optimizer_trace` 但 `runtime_trace` 为 `None`（防御性路径；`EXPLAIN [ANALYZE] TRACE` 在 Go `parser.y:12451` 本身即为语法错误），明确返回错误 `"runtime trace spans not collected"`。
3. **会话状态隔离策略——严格区分内部状态与 Go 用户可见会话状态**：
   - **(a) 仅属于 `tidb-rs` 内部执行编排的状态（安全保存并恢复，避免破坏外层 `TRACE` 自身执行）**：
     - `external_read` 报告槽位、`subquery_eval_state`、`stats_load_async_wait`、`stats_load_waited_items`、`nonexistent_domain_tables`、`subquery_read_ts`、`vars.mem_root` / `disk_root` / `killer` 绑定、`active_trace_span`、`internal_request_source`（置 `tidb_kv::option::InternalTxnTrace` = `"Trace"`，`crates/kv/src/option.rs:228`）、内层 `set_var_hint_restore`。
   - **(b) Go 用户可见会话状态（严格对齐 Go v8.5.8 行为，已由实机 Go v8.5.8 探针验证）**：
     - 仅恢复外层 `stmt_ctx`（对应 `trace.go:82-84` `defer`；先从内层 `stmt_ctx` 读取 `affected_rows` 记录 `execute done, modify row: {n}` 再恢复外层 `stmt_ctx`）与 `vars.in_restricted_sql`（对应 `trace.go:276-280`）。
     - **不回滚** `found_in_binding`、`prev_found_in_binding`、`found_in_plan_cache`、`prev_found_in_plan_cache`、`use_plan_baselines`、`last_found_rows`、`start_time`：
       - `TRACE SELECT ...` 命中 session binding 后，`SELECT @@last_plan_from_binding` 在 Go v8.5.8 返回 **`1`**（反映内层语句）；
       - `TRACE SELECT ...`（`InRestrictedSQL = true`）后，`SELECT @@last_plan_from_cache` 在 Go v8.5.8 返回 **`0`**（非预处理 plan cache 因 `InRestrictedSQL` 跳过）；
       - `TRACE SELECT * FROM t` 后，`SELECT FOUND_ROWS()` 在 Go v8.5.8 返回 **外层 `TRACE` 输出的行数**（例如 `11`，由外层结果流输出结束时写入 `LastFoundRows`）；
       - `TRACE SELECT 1/0` 后，`SHOW WARNINGS` 在 Go v8.5.8 返回 **空集合 `()`**（因外层 `stmt_ctx` 恢复丢弃了内层 warning）；
       - `SET sql_select_limit = 1; TRACE FORMAT='log' SELECT * FROM t` 中，内层因 `InRestrictedSQL = true` 忽略 `sql_select_limit`（`preprocess.go:86`）、关闭 predicate-column 收集/同步 stats load（`optimizer.go:316`）与 runtime filter，`ReturnRow` 返回**全表行数**（如 `3` 而非 `1`）；
       - 显式事务内 `BEGIN; TRACE SELECT ...; COMMIT;` 不提前提交/回滚显式事务。
     - 以上全部 6 项在 `TR-4` E2E 中作为必测断言锁死。
4. **`execute_child` + `drain_record_set` 与 `blocked` 透传**：
   - 在 `crates/session/src/session.rs` 中以 `// go: pkg/executor/trace.go TraceExec.executeChild L2` 和 `// go: pkg/executor/trace.go drainRecordSet L2` 实现（其余 5 个 `trace.go` 标注全在 `crates/executor/src/trace.rs`）。
   - 若内层 `execute_stmt_with_raw_span` 或 `rs.next` 返回 `tidb_base::blocked::blocked_by(&err).is_some()`，先调用 `let _ = rs.close(se).await;`（防 `se.running` 泄漏）并恢复状态，**直接向上返回 `Err(err)`**（保证 `auto` 模式 router 回退、`strict` 模式报 `ErrUnsupported`）。
   - 普通 SQL 运行期错误记录 `event("execute with error({err_code}): {err}")`，继续正常输出 trace；正常结束记录 `ReturnRow`/`ModifyRow` 并 `rs.close(se).await`，再记录 `execute done, modify row: {n}`，最后通过 `new_sort_exec_of`（`builder.rs:3306`）为 `FORMAT='log'` 外包 `SortExec` 按第 0 列 `time` 升序排列。

### 4.4 读路径 Span & Event 埋点、执行器类型名映射表与 TiKV Span 方案

#### 4.4.1 TiDB 读路径埋点与 Cop RPC 父子关系规则

- **31 处 `StartRegion*` + 7 处 `Eventf` + 2 处 `LogKV("sql", ...)`**：
  - `session`：`session.ExecuteStmt`, `session.runStmt` (+ `LogKV("sql", origin_text)`), `session.CommitTxn`, `session.RollbackTxn`, `session.doCommitWithRetry`, `ParseSQL`, `session.Execute`, `session.ExecuteInternal` (+ `Eventf("execute: %s")`), `isolation.newOracleFuture`（`crates/session/src/session.rs`）。
  - `compiler` / `planner`：`executor.Compile`（`crates/executor/src/compiler.rs`）, `planner.Preprocess`（`crates/planner/src/core/preprocess.rs`）, `planner.Optimize`（退出时记录，`crates/planner/src/optimize.rs`）。
  - `executor`：`ExecStmt.PointGet` (+ `LogKV("sql", origin_text)`), `executor.handleNoDelayExecutor`, `<GoExecType>.Next`（见下表）, `executor.EvalSubQuery`, `limitExec.Close`（仅 Close > 1ms 合成）, `TableReaderExecutor.Open`, `TableSampleExecutor.Open`, `UnionScanExec.Open`, `buildMem{Index,Table,IndexLookUp,IndexMerge}Reader`, `mem{Index,Table,IndexMerge}Reader.getMemRows`; `Eventf("table scan table: %s, range: %v")`（`crates/executor/src/`）。
  - `distsql` / `store` / `infoschema`：`distsql.Select`（**`crates/store/src/distsql/mod.rs:46`**，不触碰 legacy `crates/distsql/`）, `copr.buildCopTasks`（`crates/store/src/copr/coprocessor.rs`）, `tikvTxn.BatchGet`（`crates/store/src/driver/tikv.rs`）, `infoschema.loadTableInfo`（`crates/infoschema/src/infoschema_v2.rs`）。
- **Cop RPC 父节点规则（严格对齐 Go）**：`distsql.Select` 在算子 `Open` 阶段（如 `TableReaderExecutor.Open` / `IndexReaderExecutor.Open` / `IndexLookUpExecutor` / `IndexMergeReaderExecutor`）捕获当前 `ExecCtx.trace_span`，将 `distsql.Select` 的子 `SpanHandle` 固化到 `CopIterator` / `ClientRustBackoffer` 中；因此后台发送的 `copr.buildCopTasks`、`regionRequest.SendReqCtx`、`rpcClient.SendRequest`、`tikv.RPC` 均挂在 **`distsql.Select` 之下**，而非驱动 `Next()` 的 `<Exec>.Next` 之下。

#### 4.4.2 全部 `tidb-executor` 算子 `<GoExecType>.Next` 完整映射表

为严格对齐 Go `internal/exec/executor.go:452`（`reflect.TypeOf(e).String() + ".Next"`），在 `Executor` trait 新增无默认空串的 `fn go_type_name(&self) -> &'static str`（编译期穷举，并在 `TR-4` 加单测断言 `builder.rs` 构建的每个算子均返回非空 `*<pkg>.<Type>`）。完整映射如下（全部 48 个生产 `Executor`，均已逐一对照 Go v8.5.8 `pkg/executor/` 源码核实包名）：

| Rust 算子类型（`crates/executor`） | Go `reflect.TypeOf(e).String()` |
|---|---|
| `HashAggExec`, `StreamAggExec` | `*aggregate.HashAggExec`, `*aggregate.StreamAggExec` |
| `NestedLoopApplyExec`, `HashJoinV1Exec`, `HashJoinV2Exec`, `IndexNestedLoopHashJoin`, `IndexLookUpJoin`, `MergeJoinExec` | `*join.NestedLoopApplyExec`, `*join.HashJoinV1Exec`, `*join.HashJoinV2Exec`, `*join.IndexNestedLoopHashJoin`, `*join.IndexLookUpJoin`, `*join.MergeJoinExec` |
| `SortExec`, `TopNExec` | `*sortexec.SortExec`, `*sortexec.TopNExec` |
| `UnionExec` | `*unionexec.UnionExec` |
| `ParallelNestedLoopApplyExec` | `*executor.ParallelNestedLoopApplyExec`（注意 Go 中位于 `package executor`） |
| `ShuffleReceiverExec` | `*executor.shuffleReceiver`（Go `pkg/executor/shuffle.go` 未导出类型） |
| `BatchPointGetExec`, `PointGetExecutor`, `TableReaderExecutor`, `IndexReaderExecutor`, `IndexLookUpExecutor`, `IndexMergeReaderExecutor`, `TableSampleExecutor`, `UnionScanExec`, `MemTableReaderExec`, `ProjectionExec`, `SelectionExec`, `LimitExec`, `TableDualExec`, `MaxOneRowExec`, `WindowExec`, `PipelinedWindowExec`, `ExpandExec`, `CTEExec`, `CTETableReaderExec`, `ShuffleExec`, `ExplainExec`, `TraceExec`, `PrepareExec`, `DeallocateExec`, `SetExecutor`, `SimpleExec`, `ShowExec`, `ShowDDLExec`, `ShowDDLJobsExec`, `ShowDDLJobQueriesExec`, `ShowDDLJobQueriesWithRangeExec`, `ShowNextRowIDExec`, `ShowSlowExec`, `AdminShowBDRRoleExec`, `SQLBindExec`, `DDLExec` | `*executor.<同名>`（如 `*executor.TableReaderExecutor`、`*executor.PointGetExecutor`、`*executor.ProjectionExec`、`*executor.LimitExec` 等） |

#### 4.4.3 TiKV RPC Span 与 `ExecDetailsV2` 合成：方案 K1（默认对齐 Go）vs 方案 K2（零 `client-rust` 改动）

Coprocessor 路径（`crates/store/src/copr/client_rust.rs::send_req_ctx`）已持有完整 `r.resp.exec_details_v2`、`region_id` 与 `addr`，无需改动 `client-rust` 即可产出与 Go 100% 同构的 `regionRequest.SendReqCtx` → `rpcClient.SendRequest, region ID: <id>, type: Cop` → `tikv.RPC` → `tikv.Wait`（`tikv.GetSnapshot`）/ `tikv.Process`（`tikv.RocksDBBlockRead`）/ `tikv.Suspend`（含弃用 `TimeDetail` 回退：无 `tikv.Suspend`；跳过 `dur == 0`；顺序游标推进；`tikv.PersistLog` 为 `async` 不推进游标且不计入 `tikv.AsyncWrite` 耗时；Go `client-go` 在 `FinishWithOptions` 之后才调用 `SetTag("async", "true")`，`basictracer` 不会将其录入已提交的 `RawSpan`，因此不附加 `async` 标签）以及 `Eventf("send Cop request to region %d at %s")`。

但对于 **PointGet / BatchGet / Scan（经 `tikv_client::Snapshot`）** 及 **`BatchCommands` 收包日志**，若**不改动 `dulao5/client-rust`**（方案 K2），与 Go `client-go` 存在以下 **3 项结构性/事件差异**：

| 差异点 | Go v8.5.8（`client-go`） | 方案 K2（不改 `client-rust`） | 方案 K1（推荐：`client-rust` 增轻量 `RpcTraceObserver`，`dulao5/client-rust#145`） |
|---|---|---|---|
| **1. PointGet/BatchGet 中间 span** | `regionRequest.SendReqCtx` → `rpcClient.SendRequest, region ID: N, type: Get\|BatchGet` → `tikv.RPC`（含 `tikv.GetSnapshot`/`tikv.RocksDBBlockRead`） | 缺少中间层 `rpcClient.SendRequest, region ID: ...`，`tikv.RPC` 直接挂在 `SendReqCtx` 下，且无 `ScanDetailV2` 子 span | `Snapshot`/`Transaction`/`CopSender` 每次 RPC 回调 `RpcTraceEvent { send_seq, attempt, region_id, store_addr, cmd_type, start, duration, exec_details_v2, batch_receive }`，按 `send_seq` 聚合成 `regionRequest.SendReqCtx` 父 span（同组内按 `attempt` 排列重试），**与 Go 树形和子 span 对齐** |
| **2. 多 region `BatchGet` 与 re-split 分组** | 每个 region 分片及每次外层 re-split（`EpochNotMatch` 等）各开一条独立 `SendReqCtx` → `rpcClient.SendRequest` → `tikv.RPC`，而 `NotLeader(hint)`/`ServerIsBusy` 等组内重试共用同一 `SendReqCtx` | `SnapshotRuntimeStats::time_detail()` 按调用聚合，并发求和后单条 `tikv.RPC` 可能长于父 span 墙钟耗时 | `client-rust#145` 为每个并发分片及外层 re-split（即使 `region_id` 不变）与锁解析后重试分配唯一 `send_seq`（`attempt = 0`），同组内重试共享 `send_seq` 并递增 `attempt`；`tidb-rs` 仅按 `send_seq` 显式分组，无需按 `region_id` 或回调到达顺序猜测，**按 `send_seq` 分组与 Go 多 region 并发子树对齐** |
| **3. `FORMAT='log'` client-go 事件** | 所有请求类型发 `send %s request to region %d at %s`（`region_request.go:986`）；batch 路径发 `receive %T response with other %d batched requests from %s`（`client_batch.go:1084`） | 仅 `Cop` 有 `send` 事件，缺 `Get`/`BatchGet`/`Scan` `send` 与 `BatchCommands` `receive` 事件 | 回调透传 `cmd_type` 与 `batch_receive: Option<(&'static str, usize)>`（Go `%T` 响应包装类型名 + `len(responses)`），**补齐全部 `send`/`receive` 日志事件** |

> **推荐方案（已按 Maya 裁定采纳方案 K1）**：在 `dulao5/client-rust#145` 实现 strictly opt-in `RpcTraceObserver`（零公共 API 变更、`None` 路径零分配、后台清理/心跳/次键提交均不拦截），事件携带 `(send_seq, attempt, region_id, store_addr, cmd_type, start, duration, exec_details_v2, batch_receive)`；`tidb-rs` 侧按 `send_seq` 显式分组重建每条 `regionRequest.SendReqCtx` 及其下全部 `rpcClient.SendRequest` / `tikv.*` 子 span 与 `send`/`receive` 日志事件。若将来回退至方案 K2，则按上表 3 项已知差异登记裁定。

### 4.5 三种输出格式精确契约

1. **`FORMAT = 'row'`（默认，3 列：`operation`, `startTS`, `duration`）**：
   - 从 `Vec<RawSpan>` 按 `parent_span_id` 重建树（异常孤立 span 兜底挂根 `"trace"`）；
   - `dfs_tree`（`pkg/executor/trace.go:321-362`）：缩进 `""` → `"  "` / `"├─"`+`"│ "` / `"└─"`+`"  "`；按子 span `start` 升序排序（Go 用 `slices.SortFunc` 非稳定排序，Rust 用 `sort_by_key` 确定性排序，在归一化比较下与 Go 完全兼容）；`startTS` 经 `gostd::time::from_system_time`（进程本地 `time.Local`）**截断**到微秒格式化 `HH:MM:SS.ffffff`；`duration` 复用 `gostd::time::duration_string`。
2. **`FORMAT = 'json'`（1 列：`operation`）**：
   - 编码为 Go `[]*appdash.Trace` 精确 JSON（顶层单元素数组 `[{...}]`，空为 `null`）：`ID` 为 16 位小写十六进制；`Annotations` 按 `Name`/`_schema:name` → `(Msg, Time, _schema:log)*`（单 `"event"` 键解包原文，多键按 Go `json.Marshal` 键排序 + `escapeHTML = true`）→ `<tags>` → `Span.Start`/`Span.End`/`_schema:Timespan`（RFC3339Nano 带本地时区偏移）；非 nil `Value` 经 `base64_std_encode`（空切片为 `""`，仅 `_schema:*` 为 `null`）；叶节点 `Sub` 为 `null`。按 `4096` 字节切分经 `Chunk::append_string(0, &[u8])` 写入。
3. **`FORMAT = 'log'`（4 列：`time TIMESTAMP(6)`, `event`, `tags`, `spanName`）**：
   - `generate_log_result`（`pkg/executor/trace.go:364-388`）：时间戳经 `gostd::time::from_system_time`（`time.Local`）+ **`FromGoTime` 规则（`+500ns` 四舍五入至微秒，`fsp = 6`）**；每 span 输出 `"--- start span <op> ----"` + 所有 `field.key == "event"` 行（过滤 `LogKV("sql", ...)`）；`tags` 空为 `""`，非空为 `map[k1:v1 ...]`；外包 `SortExec`（`new_sort_exec_of`）按第 0 列 `time` 升序。

---

## 5. 对外契约核对

- **etcd / HTTP / gRPC / Metrics**：均无新增或变更。
- **线协议 / 权限 / 错误格式**：
  - `TRACE PLAN TARGET = 'debug'` 返回 1 列 `Debug_trace`（紧凑 JSON，`escape_html = false` + `\n`，空为 `"null\n"`），无额外 `SuperPriv` 校验；`TRACE` 三格式列定义与 `planbuilder.rs:818-930` / Go 一致；表不存在 `1146` 在外层 `Preprocess` 返回（已实机验证）；运行期错误在 `executeChild`/`drainRecordSet` 记入 `execute with error(%d): %s`；`blocked` 错误先 `rs.close(se)` 再透传。
  - 会话状态遵循 §4.3.3（仅恢复外层 `stmt_ctx` 与 `in_restricted_sql`）。
- **资源与并发**：非 `TRACE` 路径仅 1 次 `bool` / `Option::None` 判定；`MaxLogsPerSpan = 100` 环形缓冲 + `MAX_SPANS_PER_TRACE = 65_536` 上限；`DebugTraceGuard` / `RegionGuard` RAII 防泄漏；保持 `MAX_FUTURE_BYTES` 守卫绿。

---

## 6. 对比口径（归一化器）、切片计划与验收标准

### 6.1 与 Go v8.5.8 对比口径与归一化规则（TR-2 / TR-4 E2E 必循）

| 模式 | 对比方式 | 精确归一化与断言规则 |
|---|---|---|
| **`TRACE PLAN TARGET = 'debug'`** | **逐字节相等** | 固定表结构 + 固定统计信息（排除表 ID / 统计版本号等动态整数，或在同集群同表下直接比对）：JSON 解析后键名、嵌套层级、字段值、尾部 `\n` 与 Go v8.5.8 **逐字节一致**（`SELECT 1` / `PointGet` 等无动态 ID 场景直接字节级 `==`）。 |
| **`TRACE [FORMAT = 'row']`** | **归一化后树形相等** | 1. 过滤显式允许列表内的非确定性底层/零耗时节点：`loadRegion`、`loadRegionByID`、`scanRegions`、`batchScanRegions`、`tikv.backoff.*`、`regionRequest.onSendFail`、`tikv.onRegionError`、`limitExec.Close`、以及所有 `duration == 0s` 或因耗时过短随机省略的 `tikv.{Wait,GetSnapshot,Process,RocksDBBlockRead,Suspend}` 叶子（保留 `tikv.RPC` 存在性断言，针对真实 TiKV 读写场景验证至少出现核心 `tikv.*` 子树）；<br>2. 比对剩余节点的 `(indent_depth, operation_name)` 归一化树与 Go 相等；<br>3. 校验每行 `startTS` 匹配 `^\d{2}:\d{2}:\d{2}\.\d{6}$` 且位于服务端 OS 时区（`TZ=Asia/Tokyo`）、`duration` 为合法 Go Duration 格式、同父节点的兄弟按 `startTS` 非递减。 |
| **`TRACE FORMAT = 'json'`** | **结构 + Schema + 归一化树相等** | 1. 校验行 `0..n-2` 每行精确 `4096` 字节，末行 `<= 4096` 字节；<br>2. 拼接后 `json.loads` 成功且顶层为非空数组；<br>3. 逐 span 校验：`ID.{Trace,Span,Parent}` 均为 16 位小写十六进制且 `Parent` 指向有效父节点（根为 `0000000000000000`）；`Annotations` 键序列严格匹配 `Name, _schema:name, (Msg, Time, _schema:log)*, <tags 任意序>, Span.Start, Span.End, _schema:Timespan`；非 `_schema:*` 的 `Value` 合法 base64 解码且时间带 `+09:00`（`TZ=Asia/Tokyo`）；叶节点 `Sub` 为 `null`；<br>4. 提取操作名树经与 `row` 相同的归一化规则后与 Go 相等。 |
| **`TRACE FORMAT = 'log'`** | **列元数据逐字节 + 归一化事件相等** | 1. 列元数据（列名、类型、长度、flags、decimals）与 Go 逐字节一致；<br>2. 第 0 列 `time` 单调非递减且在 `TZ=Asia/Tokyo` 下线协议显示格式与 Go 一致；<br>3. 过滤上述 allow-list span 的行后，对事件文本屏蔽动态 region ID、store 地址、batch 计数、表范围指针，逐条比对 `event` 与 `spanName` 与 Go 一致；`tags` 符合 `""` 或 `map[k:v ...]` 格式。 |

### 6.2 切片实施计划（每 PR 非测试代码 ≤ ~1,000 行）

| 切片 | 改动范围 | 估算规模 | 验证与桩/块变动 |
|---|---|---:|---|
| **TR-0**（方案 K1） | `dulao5/client-rust#145`：`RpcTraceObserver` on `Snapshot`/`Transaction`/`SyncSnapshot`/`SyncTransaction`/`CopSender`/`KVScanner`/锁解析（透传 `RpcTraceEvent { send_seq, attempt, region_id, store_addr, cmd_type, start, duration, exec_details_v2, batch_receive }`）+ `tidb-rs` `Cargo.toml` rev bump | ~550 行（非测试） | `client-rust` 单测（含多 region `BatchGet`、`send_seq`/`attempt` 组内重试 vs `EpochNotMatch` 同 region re-split、`BatchCommands` 真实流、悲观/乐观后台清理隔离、`None` 路径零分配） |
| **TR-1** | `crates/sessionctx/src/{stmtctx.rs, debugtrace.rs}` + `crates/statistics/src/{debugtrace.rs, histogram.rs, index.rs, cmsketch.rs, column.rs}`（`optimizer_debug_trace` + RAII `DebugTraceGuard` + `statistics` 7 函数与 14 埋点） | ~700 行 | `tidb-sessionctx` + `tidb-statistics` 单测（ID 排序、base64、`TopNSize`/`HistogramSize`、`endIdx<=startIdx`、NaN/早退安全、`TZ=Asia/Tokyo`） |
| **TR-2** | `crates/planner/src/{core/debugtrace.rs, cardinality/trace.rs, cardinality/{row_count_column,row_count_index,selectivity}.rs, optimize.rs, core/{optimizer,stats,logical_plan_builder,indexmerge_path,plan_cache}.rs}` + `crates/executor/src/{builder.rs, trace.rs, select.rs}` + `scripts/stub_ratchet.tsv` + **配对 `tidb-rs-tracker` PR** | ~900 行 | 移除全部 **6 个** `planner` `D14.3` 桩（`planner` -6）；收敛 `TraceExec.nextOptimizerDebugPlanTrace`；**Live Mixed-Cluster Strict E2E** 逐字节对比 `TRACE PLAN TARGET='debug'`（`SELECT 1` / PointGet / IndexRange / TableScan / Join / 无效 target）vs Go v8.5.8 |
| **TR-3** | `crates/execdetails/src/tracing/{mod.rs, util.rs}` + `crates/kv/src/context.rs` + `crates/executor/src/exec.rs` + `crates/parser/src/ast.rs` & `tidb_typed.y`（方案 C2 `SpanRecorder`、复用 `tidb-base::gostd`、`basictracer` 100-log 环形缓冲含 3 字段丢弃标记、`appdash` JSON / `dfsTree` / `generateLogResult` / `build_tikv_spans_from_exec_details_v2`、上下文透传、`TraceableStmt` `inner_start_offset`） | ~750 行 | 全覆盖单测：`appdash` schema、`dfsTree` 缩进/截断、`generateLogResult` `event` 过滤与 `+500ns` 舍入、100-log 3 字段丢弃标记、`ExecDetailsV2` + `TimeDetail` 回退、`TZ=Asia/Tokyo` |
| **TR-4** | 读路径 31 处 `StartRegion*` + 7 处 `Eventf` + 48 算子 `go_type_name()` 穷举单测 + `Session::run_stmt`（§4.3.3 状态策略 + `execute_child`/`drain_record_set` + `blocked` 透传）+ `executorBuilder::build_trace`（移除 `trace_deferred_to_d143`、`FORMAT='log'` `new_sort_exec_of`）+ `TraceExec` + `scripts/stub_ratchet.tsv` + **配对 `tidb-rs-tracker` PR（以 `#1433` 合入为前提，登记 `D14.3` `trace` `7/7` `done` 并关块 `D14.3` 264/264 入 `blocks_done.tsv`，WIP `-1`）** | ~850 行 | 移除最后 1 个 `D14.3` 桩（`executor` -1，全仓 **0 `D14.3` 桩**）；`converge.py` `D14.3` **264/264 OK**；`MAX_FUTURE_BYTES` 守卫绿；**Live Mixed-Cluster Strict E2E**（`TZ=Asia/Tokyo`，按 §6.1 归一化器对比 Go v8.5.8 + patched TiKV）：`row`/`json`/`log` 三格式（PointGet、BatchPointGet 多 region、IndexLookUp、TableReader、Join、显式事务内 `TRACE`、运行期错误、非存在表 `1146`）+ §4.3.3 全部 6 项会话状态断言（`@@last_plan_from_binding`、`@@last_plan_from_cache`、`FOUND_ROWS()`、`SHOW WARNINGS`、`SET sql_select_limit=1`） |

---

## 7. 待评审确认事项

1. **不可达/豁免范围确认**：维持 `pkg/util/tracing/util.go` 11 函数在 `D14.0` 的既定豁免，且 `pkg/planner/core/debugtrace.go` 中 3 个非 `TRACE PLAN TARGET='debug'` 函数（`DebugTraceReceivedCommand`、`binaryParamInfo.MarshalJSON`、`stabilizeGetStatsTblInfo`）不纳入 `D14.3` 实现。
2. **TiKV Span 树形方案（§4.4.3）**：已按 Maya 裁定采纳 **方案 K1**（`dulao5/client-rust#145` 前置 PR `TR-0`，`RpcTraceEvent` 携带 `send_seq`/`attempt`/`region_id`/`store_addr`/`cmd_type`/`start`/`duration`/`exec_details_v2`/`batch_receive`，`tidb-rs` 按 `send_seq` 显式分组重建 Go `regionRequest.SendReqCtx` → `rpcClient.SendRequest` → `tikv.*` 子树与 `FORMAT='log'` `send`/`receive` 事件）。
3. **切片顺序与归一化对比口径（§6.1–§6.2）**：确认先 Part A（`TR-1` → `TR-2`）再 Part B（`TR-0` → `TR-3` → `TR-4`）以及 §6.1 归一化器规则。
