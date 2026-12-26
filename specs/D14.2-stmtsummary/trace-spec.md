# D14.2 O-4b 短设计规格：`TRACE PLAN` 与 `TRACE [FORMAT='row'|'json'|'log']`

> **状态**：**负责人 2026-12-20 07:10Z 批准 1A 2A**（`TRACE [FORMAT=...]` 选 T-A、`TARGET='debug'` 选 P2，两者均挂 `D14.3` 并在 `Open` 前返回 `blocked-by:D14.3`）；已完成 `pro` 自审与 Lucky 评审，待合并后按此定案推进 `TRACE PLAN` 实现（待 Diana `D02.2` Slice 3 合入后开工）。
> **基线**：Go TiDB v8.5.8（`tidb@v1.1.0-beta.0.20260827064614-8b857efa2036`、`parser@v0.0.0-20260827064614-8b857efa2036`、`client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb`）、`dulao5/tidb-rs` `main`（`f7b5367d`）与 `dulao5/tidb-rs-tracker` `origin/main`（`464ddae`）
> **上下文**：`#1339` / `tracker#355` 关块时将 `pkg/executor/trace.go`（11 函数）与 `executorBuilder.buildTrace`（1 函数）归入 `D14.2`；加上 `D02.2` Slice 6 拟将 `enable_optimizer_debug_trace` / `refine_ce_trace` 桩改挂 `D14.2`，本规格定义 `D14.2 O-4b` 两条 `TRACE` 语句族的范围、设计方案与分期建议。

---

## 1. 背景与现状盘点

Go TiDB v8.5.8 中 `TraceStmt`（`pkg/parser/parser.y:5464-5503`）统一承接两类本质完全不同的诊断语句：

| 语句族 | SQL 语法 | 依赖的核心基础设施 | 输出形态 |
|---|---|---|---|
| **A. 优化器计划追踪** | `TRACE PLAN <stmt>`<br>`TRACE PLAN TARGET = 'estimation' <stmt>`<br>`TRACE PLAN TARGET = 'debug' <stmt>` | `OptimizeTracer` / `OptimizerCETrace` / `OptimizerDebugTrace` + 临时 zip 落盘 + Status HTTP `/optimize_trace/dump/{filename}` | 单行单列（`Dump_link` 文件名，或内联 JSON `CE_trace` / `Debug_trace`） |
| **B. 执行期 Span 追踪** | `TRACE [FORMAT = 'row' \| 'json' \| 'log'] <stmt>` | `appdash` / `basictracer` 内存收集器 + Go 45 处 `tracing.StartRegion*` + 8 处 `logutil.Eventf` + `client-go` 20 处 `StartSpan` + 从 TiKV `ExecDetailsV2` 合成 `tikv.*` 子 span | ASCII 调用树（`row`）、`[]*appdash.Trace` 分块 JSON（`json`）、按时间排序的事件日志表（`log`） |

### 1.1 涉及函数与块归属

| Go 文件 | 函数 / 符号 | 数量 | 当前块归属 | `tidb-rs` 现状（`f7b5367d`） |
|---|---|---:|---|---|
| `pkg/parser/ast/misc.go` + `parser.y` | `TraceStmt`（4 规则）、`TraceableStmt`（16 分支）、`TraceStmt.{Restore,Accept}` | 2 | `D02.1` / `D02.2` | `tidb_typed.y:1117-1122` 仍为 `ph("TraceStmt#0..3")`，无 `Stmt::Trace` AST；`TraceableStmt#7`（`SubSelect`）亦为 `ph()` |
| `pkg/planner/core/planbuilder.go` + `trace.go` | `PlanBuilder.buildTrace` + `type Trace` | 1 | `D09.16` | 未移植 |
| `pkg/executor/builder.go` | `executorBuilder.buildTrace` | 1 | `D14.2` | 未移植（`format=="log"` 时在 Go 外包 `SortExec` 按第 0 列 `time` 排序） |
| `pkg/executor/trace.go` | `TraceExec.Next`、`nextOptimizerPlanTrace`、`nextOptimizerCEPlanTrace`、`nextOptimizerDebugPlanTrace`、`generateOptimizerTraceFile`（5 函数，属 `TRACE PLAN`）；`nextRowJSON`、`nextTraceLog`、`executeChild`、`drainRecordSet`、`dfsTree`、`generateLogResult`（6 函数，属执行期 `TRACE`） | 11 | `D14.2` | 未移植 |
| `pkg/domain/optimize_trace.go` + `plan_replayer.go` | `GetOptimizerTraceDirName` + `dumpFileGcChecker`（`parseTime` / `GCDumpFiles`） | 1 (+GC) | `D06.5` | 未移植（`<os.TempDir>/optimizer_trace/<pid>`；`Domain::start`/`close` 尚无 dump 文件 GC 循环） |
| `pkg/server/http_handler.go` + `handler/optimizor/optimize_trace.go` | `newOptimizeTraceHandler`、`NewOptimizeTraceHandler`、`OptimizeTraceHandler.ServeHTTP`（委托 `handleDownloadFile`） | 3 | `D03.2` | `crates/server-bin/src/status.rs` 尚无 `/optimize_trace/dump/{filename}` 路由，且 `StatusInfo` 尚未接入 `InfoSyncer` / 节点地址 / 出站 cluster TLS 客户端 |
| `pkg/util/tracing/opt_trace.go` | 优化器 trace 数据结构 | 21 | `D14.0` | **21/21 已移植（L1）**（`crates/execdetails/src/tracing/opt_trace.rs`；注意其 `marshal_json` 目前写死 `escape_html = true`，需按 §2.2 补非转义接口） |
| `pkg/planner/util/optimizetrace/` + `logicaltrace/` | `OptimizeTracer` / `LogicalOptimizeTracer` | 20 | `D09.13` | **20/20 已移植（L1）**；`crates/planner/src/core/` 内已有 45 处直接 trace 埋点；Diana `D02.2` Slice 3 尚未合入（待合入后提供 `StatementContext.optimize_tracer` 与 `optimizer.rs`/`point_get_plan.rs` 主链路） |
| `pkg/planner/core/optimizer.go` + `pkg/planner/cardinality/trace.go` | `refineCETrace`（1）+ 基数估算 trace 7 函数（`CE` 与 `debug` 共用文件） | 8 | `D09.13` / `D10.6` | `optimizer.rs:539-546`（`refine_ce_trace`）当前标 `D02.2`（Slice 6 拟改挂 `D14.2`）；`cardinality/trace.go` 仅移植 1/8，`check_no_trace`（L33-42）当前对 CE 与 debug 一并拒绝 |
| `pkg/planner/util/debugtrace/base.go` + `core/debugtrace.go` + `statistics/debugtrace.go` | 优化器 debug trace（与 `PLAN REPLAYER` 共享） | 25 | `D00.1` / `D09.0` / `D11.1` | 仅 `sessionctx/src/debugtrace.rs` 移植 5/9；约 50 处 `EnableOptimizerDebugTrace` 埋点未接 |
| `pkg/util/tracing/util.go` | `StartRegion` / `StartRegionEx` / `NewRecordedTrace` 等 | 11 | `D14.0` | **0/11 未移植**（`specs/D14.0-execdetails/spec.md:57` 明确豁免）；`crates/log` 虽依赖 `tracing 0.1` + `tracing-subscriber 0.3`，仅用于第三方 crate 日志桥接（`UnifiedTracingLayer`），无 SQL/DistSQL/TiKV span 采集 |

---

## 2. Part A：`TRACE PLAN` 设计（本块完整移植）

### 2.1 前置依赖与协同

Diana 的 `D02.2` Slice 3（`EXPLAIN FORMAT = 'cost_trace'`，见 `specs/D02.2-parser-ast/spec.md` §2）正在推进中，合入后将在 `StatementContext` 上落地 `optimize_tracer` 并打通 `do_optimize` / `logical_optimize` / `physical_optimize` / `try_fast_plan` 的 `enable_optimize_trace` 链路。`O-4b` 将在 Slice 3 合入后直接复用该基础设施，**不重复实现**。

### 2.2 端到端数据流（默认 `TRACE PLAN <stmt>`，约 450–550 行 Rust）

1. **Parser & AST（`crates/parser`）**：
   - 新增 `ast::TraceStmt { stmt: Box<Stmt>, format: String, trace_plan: bool, trace_plan_target: String }` 与 `Stmt::Trace(Box<TraceStmt>)`。
   - 补齐 `tidb_typed.y:1117-1122` 4 条 `TraceStmt` 产生式（`TRACE <stmt>`、`TRACE FORMAT = '<fmt>' <stmt>`、`TRACE PLAN <stmt>`、`TRACE PLAN TARGET = '<target>' <stmt>`）及 `TraceableStmt` 16 条分支（含 `SubSelect` 需置 `is_in_braces = true`；DDL/`SHOW`/`EXPLAIN` 在 Go 语法层面即报 syntax error）；实现 `TraceStmt.Restore`（L1，对齐 `pkg/parser/ast/misc.go:137-158`）。
   - **只读边界与 `ast_is_read_only` 对齐 Go**：Go `ast.IsReadOnly`（`pkg/parser/ast/util.go:24-71`）对 `*ast.TraceStmt` 返回 `false`（影响外层严格模式下 `optimize.go:230` 过滤 TiFlash 候选以及只读模式拒绝 `TRACE PLAN`）。`crates/planner/src/optimize.rs::ast_is_read_only` **保持对 `Stmt::Trace` 返回 `false`**（与 Go v8.5.8 一致）。仅在 `crates/poc/session/src/router/precheck.rs`（`query_of` L22-33 与 `check_prepared_inner_stmt` L390-400）中对内层语句做只读准入检查（放行只读内层 `TRACE PLAN`，拒绝 `SELECT ... FOR UPDATE`/`FOR SHARE` 及写语句）。对 `PREPARE s FROM 'TRACE ...'`：与 `EXPLAIN` 一致（`precheck.rs:26`），在 `allow_params == true` 时暂不走新栈预处理缓存路径（保留现有边界，避免引入未覆盖的带参 `TRACE` 行为）。
2. **Planner（`crates/planner`）**：
   - 新增 `common_plans::Trace { base, schema, output_names, stmt_node, format, optimizer_trace, optimizer_trace_target }` 与 `PhysicalKind::Trace`。
   - 移植 `PlanBuilder.buildTrace`（`pkg/planner/core/planbuilder.go:5781-5837`，标 `D09.16`）；注意 Go `buildTrace` **不做 `SuperPriv` 或额外权限校验**（仅在优化内层语句时按内层表权限校验）：
     - `optimizer_trace = true`：
       - `""` → 列 `Dump_link VARCHAR(128)`
       - `"estimation"` → 列 `CE_trace VARCHAR(MaxBlobWidth)`
       - `"debug"` → 列 `Debug_trace VARCHAR(MaxBlobWidth)`
       - 其它 → 返回错误 `"trace plan target should only be 'estimation'"`（与 Go 逐字一致，不暴露 `debug`）
     - `optimizer_trace = false`：校验 `format` 为 `"row"` / `"json"` / `"log"`，否则返回 Go 逐字错误 `"trace format should be one of 'row', 'log' or 'json'"`（`planbuilder.go:5834`），并构建对应列 schema（`row`/`json` 为 `TypeString(MaxBlobWidth)`，`log` 为 `time TypeTimestamp(MaxBlobWidth)` + 3× `TypeString(MaxBlobWidth)`）。校验顺序先于 Part B 的 `blocked-by` 检查，保证非法 `FORMAT` 仍返回标准语法/语义报错。
3. **JSON 编码与 `ResetContextOfStmt` 对齐**：
   - `crates/execdetails/src/tracing/opt_trace.rs` 现有 `marshal_json` 通过 `gostd::json::append_string` 写死 `escape_html = true`。为对齐 Go `json.NewEncoder.SetEscapeHTML(false)`（`pkg/executor/trace.go:124,153,200`），新增基于 `tidb_base::gostd::json::append_string_opts(out, s, false)` 的非转义序列化路径（保留 `<`/`>`/`&`，仍转义 `U+2028`/`U+2029`），并在末尾补齐 `json.Encoder.Encode` 的 `\n`；若内层语句未触发 `doOptimize` 导致 tracer 为空（如 `TRACE PLAN SET @a=1`），输出 `"null\n"`。
   - `ResetContextOfStmt`（`crates/executor/src/select.rs:774`）与 `StatementContext::reset`（`crates/sessionctx/src/stmtctx.rs:1068-1070`）同步清理所有新增的 `optimize_tracer` / `optimizer_ce_trace` / `optimizer_debug_trace` 字段，防止跨语句残留。
4. **Executor 与临时文件 GC（`crates/executor` + `crates/domain`）**：
   - 移植 `executorBuilder.buildTrace` 与 `TraceExec.{Next, nextOptimizerPlanTrace, generateOptimizerTraceFile}`（标 `D14.2`）。
   - 落盘路径：移植 `GetOptimizerTraceDirName()`（`crates/domain/src/optimize_trace.rs`，标 `D06.5`）→ `<std::env::temp_dir()>/optimizer_trace/<pid>`。
   - 文件名格式：`optimizer_trace_<base64_url_safe_padded(16B random)>_<unix_nano>.zip`（使用标准 `URL_SAFE` **带 `==` 填充**，24 字符，精确对齐 Go `base64.URLEncoding.EncodeToString` `trace.go:405-406`），内含单文件 `trace.json`。仅在内层优化成功后再落盘（或在失败时清理临时文件），避免 Go `trace.go:165-194` 优化报错后残留空 zip 的缺陷。
   - **ZIP 写入选型**：复用 lockfile 中已有的 `flate2` + `crc32fast` + `base64`（在 `crates/executor/Cargo.toml` 声明 `crc32fast` 与 `base64`，零新增第三方 crate 进 lockfile），封装约 60 行标准单文件 deflate ZIP 写入器，并以 `unzip` / Go `archive/zip` 验证互操作。
   - **临时目录 GC**：在 `Domain::start` 新增后台任务 + `Domain::close` 停机回收句柄，对齐 Go `dumpFileGcChecker`（`pkg/session/tidb.go:104,157`、`pkg/domain/domain.go:1357,2408,2420`、`pkg/domain/plan_replayer.go:55-69`）：接受目录路径列表 `paths: Vec<PathBuf>`（当前传入 `[get_optimizer_trace_dir_name()]`，后续可扩展其他 dump 目录），每 **10 分钟**（`dumpFileGcLease`）扫描一次，按文件名末尾最后一个 `_` 与最后一个 `.` 之间的 `<unix_nano>`（`parseTime`）判定过期，删除超过 **1 小时**（`gcDurationDefault`）的临时 zip（不依赖文件系统 `mtime`）。
5. **Status HTTP 路由（`crates/server-bin/src/status.rs` / `crates/server-bin/src/main.rs`）**：
   - 注册前缀路由 `GET /optimize_trace/dump/{filename}`（对齐 `pkg/server/http_status.go:228`、`optimize_trace.go:45-59`、`plan_replayer.go:87-193`，标 `D03.2`）。
   - **前置接线**：在 `StatusInfo` 与 `main.rs` 注入 `info_syncer: Option<Arc<InfoSyncer>>`、本机 `advertise_address` + `status_port`（按 Go `plan_replayer.go:150` `net.JoinHostPort(advertise_address, status_port)` 规则跳过自身，正确处理 IPv6 `[addr]:port`）以及基于 `security.cluster_ssl_*` / `cluster_verify_cn` 构建的出站 `rustls::ClientConfig`（复用 `tidb-server-bin/Cargo.toml` 已有的 `hyper` client + `tokio-rustls`）。
   - **安全校验**：严格校验 `{filename}` 为单层合法文件名（拒绝空、含 `/`、`\`、`..` 的请求，统一返回 `400 Bad Request`），仅从 `GetOptimizerTraceDirName()` 下读取。
   - **本地命中（对齐 Go v8.5.8 行为，`go-bug-kept`）**：Go `plan_replayer.go:122-128,176-183` 在 `w.Write(content)` 之后才调用 `w.Header().Set(...)`，导致 Go 实际通过内容嗅探返回 `Content-Type: application/zip` 且**不发送 `Content-Disposition` 响应头**。按 v8.5.8 锚定原则（`#1273`），`tidb-rs` 保持与 Go 一致的对外线协议行为：返回 `200 OK` + `Content-Type: application/zip`（不设 `Content-Disposition`），并在实现 PR 登记为 `go-bug-kept`（注意 URL 路径用 `optimize_trace`，磁盘文件名用 `optimizer_trace_*`，与 Go 拼写一致）。
   - **跨节点转发（混合集群 Go <-> tidb-rs 互通）**：本地不存在且查询参数 `forward` 为空（对齐 Go `len(req.URL.Query().Get("forward")) > 0`，任意非空值均视为已转发）且 `info_syncer` 可用时，向 `InfoSyncer::get_all_tidb_topology` 返回的其它在线 TiDB 节点（按 `JoinHostPort` 跳过自身）发起 `GET <http|https>://<JoinHostPort(ip, status_port)>/optimize_trace/dump/<filename>?forward=true`（带单次请求超时，且对非 200 响应显式关闭/丢弃响应体，避免 Go `plan_replayer.go:155` 的泄漏）；首个 `200 OK` 原样透传，全部未命中返回 `404`（本地直接未命中或 `forward` 非空返回空体 `404`，广播均未命中返回 `"can't find dump file <name> in any remote server"`）。

### 2.3 子目标 `TARGET = 'estimation'` 与 `TARGET = 'debug'` 的拆分

| 子目标 | 增量规模（估算） | 依赖 | 建议处置 |
|---|---:|---|---|
| 默认 `TRACE PLAN`（`""`）+ HTTP dump + GC | ~450–550 行 Rust | Diana `D02.2` Slice 3 | **本块 `O-4b` 必做** |
| `TRACE PLAN TARGET = 'estimation'` | ~350–400 行 Rust | `optimizer.rs::refine_ce_trace`（移除 `D02.2` 桩）+ 拆分 `cardinality/trace.rs::check_no_trace`（放行 CE、保持 debug 阻断）+ `cardinality/trace.go` 7 函数 + 11 处估算埋点 | **本块 `O-4b` 一并做**（纯只读查询基数估算诊断，体量小、价值高、无写路径耦合） |
| `TRACE PLAN TARGET = 'debug'` | ~700–900 行 Rust | `core/debugtrace.go` (261L) + `statistics/debugtrace.go` (274L) + ~50 处 `EnableOptimizerDebugTrace` 埋点（与 `PLAN REPLAYER` 共享） | **推荐选项 P2（延后至 `D14.3`）**：在 `Open` 前显式返回 `blocked-by:D14.3`（并将 `D02.2` Slice 6 改挂的 `enable_optimizer_debug_trace` 桩与 `nextOptimizerDebugPlanTrace` 一并登记至 `D14.3` 以保证 `D14.2` 零残桩关块）；备选 **选项 P1** 在 `O-4b-2` 单独补齐 |

> **小结（Part A 推荐）**：待 Diana `D02.2` Slice 3 合入后，以 1–2 个 ≤ 1k 行 PR 完成 `TRACE PLAN`（默认 + `TARGET='estimation'`）+ `/optimize_trace/dump/{filename}` + 临时文件 GC；`TARGET='debug'` 建议选 **P2** 延后至 `D14.3`（或在负责人要求下以独立 `O-4b-2` 补齐）。

---

## 3. Part B：`TRACE [FORMAT = 'row' | 'json' | 'log'] <stmt>` 采集机制与落地方案比较

### 3.1 Go v8.5.8 用户可见契约

执行 `TRACE [FORMAT = 'row' | 'json' | 'log'] <stmt>` 时，用户看到的不只是"能不能跑"，而是以下**强契约**：

1. **Span 命名与调用树结构**：
   - Go 侧有 **45 处** `tracing.StartRegion*`（`session.ExecuteStmt` → `executor.Compile` [`planner.Preprocess` / `planner.Optimize`] → `session.runStmt` → `ExecStmt.PointGet` / `TableReaderExecutor.Open` → `distsql.Select` → `copr.buildCopTasks` → `<Exec>.Next` → `session.CommitTxn` 等）与 **8 处** `logutil.Eventf`（驱动 `FORMAT='log'` 的 `event` 行）。
   - `client-go` 侧有 **20 处** `StartSpan`（`TiKVStore.getTimestampWithRetry`、`regionRequest.SendReqCtx`、`rpcClient.SendRequest, region ID: <id>, type: <type>`、`tikvSnapshot.get`、`loadRegion` 等）。
   - **TiKV 子 span 并非通过 OpenTracing 线协议传给 TiKV**：而是 `TraceExec.Next:97` 设置 `util.ContextWithTraceExecDetails(ctx)` 后，`client-go` 的 `buildSpanInfoFromResp`（`internal/client/client.go:613,898`、`client_async.go:136`）在收到 TiKV 响应的 `ExecDetailsV2` 后，**按历史起止时间事后合成** `tikv.RPC` → `tikv.Wait`（`tikv.GetSnapshot`）/`tikv.Process`（`tikv.RocksDBBlockRead`）/`tikv.Suspend` 等子 span。
2. **3 种输出格式与边界行为**：
   - `row`（默认）：`(operation, startTS, duration)`，按子 span 开始时间排序，ASCII 树缩进（`├─`/`└─`/`│ `），`startTS` 为 `15:04:05.000000`，`duration` 为 Go `time.Duration.String()`。
   - `json`：`(operation)`，`[]*appdash.Trace` JSON（含 `ID:{Trace,Span,Parent}`、`Annotations:[{Key,Value(base64)}]`、`Sub:[...]`），每 4096 字节拆行（注意 Go `trace.go:262-267` 按原始字节切片，若后续移植需注意多字节 UTF-8 字符边界处理）。
   - `log`：`(time TIMESTAMP(6), event, tags, spanName)`，每个 span 输出 `"--- start span <op> ----"` 及 `logutil.Eventf` 事件行，外包 `SortExec` 按第 0 列 `time` 排序。
   - 内层执行（`executeChild` `trace.go:272-297`）在 Go 中设置 `InRestrictedSQL = true` 与 `kv.InternalTxnTrace`，执行出错时记入 `Eventf` 日志而不直接中断外层 trace 输出（若后续选 T-B/T-C 需显式对齐）。

### 3.2 Rust 侧采集机制对比：`tracing` crate vs 自建请求级 `SpanRecorder`

> 注：`crates/log/Cargo.toml` 当前已引入 `tracing = "0.1"` 与 `tracing-subscriber = "0.3"`，用于将第三方 crate（`tonic`/`hyper` 等）的 `tracing` 日志事件桥接到 `UnifiedLoggerCore`（`crates/log/src/bridges/tracing.rs`，且过滤了 `Level::TRACE`）；SQL/Planner/Executor/DistSQL/Store/client-rust 均未接入 span 采集。

| 对比维度 | 方案 C1：复用 `tracing` crate + 自定义 `tracing_subscriber::Layer` | 方案 C2（**推荐**）：自建轻量请求级 `SpanRecorder`（对齐 Go `opentracing` / `pkg/util/tracing` 语义） |
|---|---|---|
| **热路径零开销** | 差：`tracing` 是进程全局 `Subscriber`，每条普通 SQL 每次进入 span/event 均需经过全局 `Dispatch` + `tokio::task_local!` 判断当前请求是否开启 `TRACE` | **优**：仅在 `ExecCtx` / `Session` / `tokio::task_local!` 持 `Option<Arc<SpanRecorder>>`；非 `TRACE` 查询仅一次 `None` 分支预测，零全局锁/注册表竞争 |
| **事后合成 `tikv.*` 子 span** | **别扭**：`tracing` span 时间戳绑定 `on_new_span` / `on_close` 墙钟时刻，无法直接从 TiKV 响应的 `ExecDetailsV2` 回填过去起止时间的子 span，仍需绕开 `tracing` 另建旁路结构 | **原生支持**：`SpanRecorder::record_synthetic_span(parent, op, start, duration, tags)` 直接按 `ExecDetailsV2` 时间线挂载到 `rpcClient.SendRequest` 下 |
| **`appdash` JSON / `basictracer` Log 契约** | 需额外维护 span 树结构、`event` 字段过滤器、base64 Annotation 编码层，和 `UnifiedTracingLayer` 共存且需小心避免第三方 `tonic`/`h2` 噪音 span 污染 SQL `TRACE` 树 | **直接对齐**：数据结构与 Go `appdash.Trace` / `basictracer.RawSpan` 一一对应，仅记录显式埋点，零第三方噪音污染 |
| **async 跨任务传播** | 需在所有 `tokio::spawn` 处手动 `.instrument(Span::current())` | 在 `ExecCtx`（已透传至全部 executor/distsql）与 `client-rust` 请求上下文显式传递 `Option<SpanHandle>`，语义与 Go `context.Context` 1:1 对应 |
| **依赖与体积** | 需将 `tracing` 加到 `execdetails`/`sessionctx`/`planner`/`executor`/`distsql`/`store`/`session`/`client-rust` 共 8 个 crate | 约 200 行纯 Rust（放在 `crates/execdetails/src/tracing/util.rs`，即 `pkg/util/tracing/util.go` 的天然位置），零新增依赖 |

**采集机制结论**：无论何时实现执行期 `TRACE`，均推荐 **方案 C2（轻量请求级 `SpanRecorder`，放 `crates/execdetails/src/tracing/util.rs`）**，不将 `tracing` crate 扩散为 SQL 执行期 span 采集框架。

### 3.3 `TRACE [FORMAT = 'row' | 'json' | 'log']` 三套落地方案对比

| 方案 | 范围与做法 | 工作量与跨仓影响 | 优点 | 缺点与风险 |
|---|---|---|---|---|
| **方案 T-A（推荐）：延后至 `D14.3`，`D14.2` 明确报 `blocked-by:D14.3`** | `D14.2` 保留 `TraceStmt` 解析与 `PlanBuilder.buildTrace` 的 `FORMAT` 合法性校验；对 `optimizer_trace == false`（即 `TRACE [FORMAT='row'\|'json'\|'log']`）在 `executorBuilder.buildTrace`（`Open` 前）显式返回 `ErrUnsupported`（`blocked-by:D14.3`）。将 `trace.go` 中 6 个执行期函数（`nextRowJSON`/`nextTraceLog`/`executeChild`/`drainRecordSet`/`dfsTree`/`generateLogResult`）连同 `pkg/util/tracing/util.go`（11 函数）统一归入 **`D14.3`**（不回退 `D14.0` 已确认的 `util.go` 豁免），并约定后续采用方案 C2。 | 0 额外埋点；**不阻塞 `D14.2` 关块** | 1. 边界诚实（`Open` 前报错，不返回空树误导用户）；<br>2. 避免在 `D14.2` 收尾期跨 6 个 crate + `client-rust` 仓铺 65 处埋点；<br>3. 保持 `D14.0` 关块豁免不变，全部延后可观测性收口至单一块 `D14.3`。 | 在 `D14.3` 落地前，`--new-stack strict` 下执行 `TRACE SELECT ...` 返回 unsupported（无法替代 Go 做单语句实时 span 树分析）。 |
| **方案 T-B：本块做骨架 + SQL/DistSQL 核心埋点，TiKV 合成 span 延后** | 在 `D14.2` 实现方案 C2 `SpanRecorder` + `trace.go` 全部 6 个执行期函数，在 `session`/`planner`/`executor`/`distsql` 铺约 25–30 处核心 span 与 4 处 `Eventf`；暂不改 `client-rust`，不合成 `tikv.*` 子 span。 | ~900–1,200 行 Rust，跨 5 个 crate（1–2 PR） | `TRACE [FORMAT=row/json/log]` 立即可用，能看到编译、优化、执行器与 DistSQL 耗时拆解。 | **核心价值打折**：生产 `TRACE` 最常用于拆解 TiKV `Wait`/`Process`/`Suspend` 耗时，缺少 `client-rust` 合成 span 会让用户看到半截树；同时拖慢 `D14.2` 关块。 |
| **方案 T-C：本块全量移植（含 `client-rust` 跨仓 TiKV 合成 span）** | 在 `D14.2` 同步改动 `dulao5/client-rust`（20 处 `StartSpan` + `buildSpanInfoFromResp` 从 `ExecDetailsV2` 合成 `tikv.*`）与 `dulao5/tidb-rs`（45 处 `StartRegion*` + 8 处 `Eventf` + `trace.go` 全量）。 | ~1,500–2,000 行 Rust，跨 2 仓、至少 3 个 PR + `client-rust` bump | 一次完整对齐 Go v8.5.8 `TRACE` 全部 3 种格式与 TiKV 子树。 | 体量相当于一个独立中等块，远超 `D14.2` 收尾定位；强耦合 `client-rust` 发布节奏。 |

---

## 4. 推荐结论与需确认事项

1. **Part A（`TRACE PLAN`）**：推荐**本块完整移植**默认 `TRACE PLAN` + `TRACE PLAN TARGET = 'estimation'` + `/optimize_trace/dump/{filename}`（含跨节点转发与临时目录 GC），依赖 Diana `D02.2` Slice 3 合入后开工（1–2 个 ≤ 1k 行 PR）。
2. **`TRACE PLAN TARGET = 'debug'`**：推荐**选项 P2**（随 `PLAN REPLAYER` 相关 debug trace 延后至 `D14.3`，在 `Open` 前显式返回 `blocked-by:D14.3`，同步将 `D02.2` Slice 6 的 `enable_optimizer_debug_trace` 桩与 `nextOptimizerDebugPlanTrace` 归至 `D14.3`）；若负责人希望本块覆盖全部 `TRACE PLAN TARGET`，则拆独立 `O-4b-2`。
3. **Part B（`TRACE [FORMAT='row'|'json'|'log']`）**：
   - 采集层定型为 **方案 C2（轻量请求级 `SpanRecorder`）**，不引入全局 `tracing` span 采集。
   - 落地方案推荐 **方案 T-A（延后至 `D14.3`，`D14.2` 在 `Open` 前显式返回 `blocked-by:D14.3`，不破坏 `D14.0` 对 `util.go` 的已批豁免）**，使 `D14.2` 在完成 `O-4a`（`ADMIN SHOW SLOW`）与 `O-4b`（`TRACE PLAN`）后干净关块进入 `blocks_done.tsv`。

> **负责人批准记录（2026-12-20 07:10Z）**：负责人已批准 **1A 2A**——
> 1. `TRACE [FORMAT = 'row' | 'json' | 'log']`：**1A（T-A）**，延后至 `D14.3`，执行时在 `Open` 前显式返回 `blocked-by:D14.3`（`pkg/util/tracing/util.go` 11 函数 + `pkg/executor/trace.go` 6 运行期函数迁入 `D14.3`）。
> 2. `TRACE PLAN TARGET = 'debug'`：**2A（P2）**，延后至 `D14.3`，执行时在 `Open` 前显式返回 `blocked-by:D14.3`。
> 3. `TRACE PLAN`（默认 + `TARGET = 'estimation'` + `/optimize_trace/dump/{filename}` + GC）待 Diana `D02.2` Slice 3 合入后在 `D14.2 O-4b` 实现。

---

## 5. 对外契约核对

- **etcd keys / lease 顺序**：不新增或修改 etcd key；`/optimize_trace/dump/{filename}` 跨节点转发仅只读现有 `InfoSyncer` 拓扑缓存（`GetAllTiDBTopology`）。
- **HTTP / gRPC 路由**：
  - 新增 `GET /optimize_trace/dump/{filename}`（Status HTTP 端口，遵循现有 cluster TLS 与 `plaintext-health-check` 隔离规则）；不新增 gRPC 路由。
  - 路径校验：非法文件名（空、`/`、`\`、`..`）返回 `400 Bad Request`。
  - 响应头：对齐 Go v8.5.8 实际对外行为（`go-bug-kept`，`plan_replayer.go:122-128` 写体后设头导致 `Content-Disposition` 丢失），仅返回 `Content-Type: application/zip`，不发送 `Content-Disposition`。
  - 转发与 404：`forward` 查询参数非空时跳过广播；转发按 `JoinHostPort(advertise_address, status_port)` 跳过自身并拼装 peer URL；本地未命中且跳过广播返回空体 `404`，广播全未命中返回 `404` + `"can't find dump file <name> in any remote server"`。
- **线协议 / 权限 / 错误格式**：
  - `PlanBuilder.buildTrace` 无额外 `SuperPriv` 校验（与 Go 一致；仅走内层语句的表权限校验）。
  - `ast_is_read_only` 对 `Stmt::Trace` 保持返回 `false`（与 Go `ast.IsReadOnly` 一致，保留严格模式 TiFlash 过滤与只读模式拒绝行为）；内层语句只读准入仅放在 `router/precheck.rs`；`PREPARE TRACE ...` 暂不走新栈带参预处理路径。
  - `TRACE PLAN` 返回 1 列 `Dump_link`（文件名 `optimizer_trace_<base64_url_padded>_<unix_nano>.zip`，内含 `trace.json`，`escape_html=false` + 尾随 `\n`，无 tracer 时输出 `"null\n"`）；`TARGET='estimation'` 返回 1 列 `CE_trace`。
  - 非法 `TARGET` 返回 `"trace plan target should only be 'estimation'"`；非法 `FORMAT` 先于 `blocked-by` 检查返回 `"trace format should be one of 'row', 'log' or 'json'"`。
  - 未支持分支（方案 T-A 下的 `TRACE [FORMAT=...]`、方案 P2 下的 `TARGET='debug'`）在 `Open` 前统一返回 `blocked-by:D14.3` 的 `ErrUnsupported`，不修改会话状态。
- **资源阈值（内存、时间、并发）**：`optimizer_trace` 临时文件写入 `<os.TempDir>/optimizer_trace/<pid>`，优化失败不留残文件；`Domain` 新增接受路径列表的后台 GC 任务（`paths: Vec<PathBuf>`），每 **10 分钟**扫描一次，按文件名 `<unix_nano>` 删除超过 **1 小时**的临时 zip；单次跨节点 HTTP 转发设显式超时并关闭非 200 响应体。
- **Metrics 名称与标签**：不变更现有 metrics。
- **混合集群兼容性**：Go 与 `tidb-rs` 节点共享一致的 `/optimize_trace/dump/{filename}?forward=true` HTTP 协议与 zip 内容（`trace.json`），客户端可连接任一节点下载另一节点生成的优化器 trace 压缩包。
