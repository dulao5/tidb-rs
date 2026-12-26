# D14.3 可观测性后续：Top SQL、Statements Summary v2 与 TRACE —— 规格说明

> **状态**：**Part 1（Top SQL，优先级最高）规格草案**（2026-12-20，已完成 `pro` 模型自审并修正全部发现，待 Lucky 评审与 Maya 批准；Part 2 `stmtsummary/v2` 文件持久化与 Part 3 `TRACE [FORMAT=...]` / `TRACE PLAN TARGET='debug'` 待 Top SQL 推进后在同一文档续写）。
>
> **相关文档与裁决**：
> - `specs/exceptions/N9-observability/spec.md`（§6.1 / §6.1a / §6.1b / §8 / §9 / §10）
> - `specs/D14.2-stmtsummary/spec.md`（§7.5 / §7.7 / §7.8）
> - `specs/D14.2-stmtsummary/trace-spec.md`（1A / 2A 裁决）
> - `#116`（负责人 2026-11-13 已决：N9 D3 窗口分摊替代 Go pprof 采样 + 动态采样率）
> - `#122`（负责人 2026-12-20 已决选 1，dm `661b76ea` `msg=41adf777`：Top SQL 开启时每条语句均累计 `Tidb_cpu_time`，采样率仅用于 Top SQL 聚合与外推；明确替换 `#116` 中“Statement-level fields appear only for sampled executions”一条）
> - 负责人 2026-12-20 05:12Z 批准 `D14.2` A/A/A 并要求 `D14.2` 关块后紧接着开启 `D14.3`，**Top SQL 优先于 Statements Summary v2 文件持久化**。

---

## 0. 块范围、优先级与前置基础

### 0.1 D14.3 整体范围与执行顺序

| 部分 | 范围（`tidb-rs-tracker/data/func_blocks.tsv`） | 优先级 | 本文档状态 |
|---|---|---|---|
| **Part 1：Top SQL** | `pkg/util/topsql/**` 5 个包共 **151** 函数（`topsql` 13 + `collector` 15 + `stmtstats` 30 + `reporter` 91 + `reporter/metrics` 2）+ 接入 `runtime`/`store`/`executor`/`session`/`server`/`tidb-server-bin` | **第一（最高）** | **完整规格与切片计划（§1–§9）** |
| **Part 2：Statements Summary v2 持久化** | `pkg/util/stmtsummary/v2`（122 函数）+ `pkg/executor/stmtsummary.go` `stmtsummary-v2`（10 函数） | 第二 | 独立规格见 [`stmtsummary-v2-spec.md`](./stmtsummary-v2-spec.md) |
| **Part 3：`TRACE` 与 `TRACE PLAN TARGET='debug'`** | `TRACE [FORMAT='row'\|'json'\|'log']`（49 + 24 span 与三种输出）+ `TRACE PLAN TARGET='debug'` | 第三 | 后续章节补写 |

### 0.2 已在 D14.2 / N9 落地的前置基础

以下组件已在 `main` 就绪，本部分直接复用，不重复建设：

1. **状态原子与系统变量**：`crates/sessionctx/src/topsql_state.rs` 已完成 `pkg/util/topsql/state/state.go`（3/3 函数）的 L1 移植；`tidb_enable_top_sql`（`global_config_name = "enable_resource_metering"`）、`tidb_top_sql_max_time_series_count`（`1..=5000`，默认 `100`）、`tidb_top_sql_max_meta_count`（`1..=10000`，默认 `5000`）已移植并接入 `READONLY_MEMORY_GLOBAL_SYSVARS` 同步；`Config.top_sql.receiver_address` 已在 `crates/base/src/config/types_gen.rs:3221` 存在。
2. **TiKV RPC 染色**：`StatementContext::get_resource_group_tagger` + `ResourceGroupTagBuilder::encode_tag_with_key` 已全链路接入 `Coprocessor` / `PointGet` / `BatchPointGet` / `Scan`（`#874` / `#1349`），并通过实机 TiKV `ResourceMeteringPubSub` 逐字节校验。
3. **语句级 CPU 容器与网络字节**：`crates/execdetails/src/ppcpuusage.rs` 已完成 `SQLCPUUsages`（`alloc_new_sql_id` / `merge_tidb_cpu_time` / `merge_tikv_cpu_time` / `get_cpu_usages` / `reset_cpu_times`）的 L1 移植，并已接入 `SessionVars`、`DistSQLCtx`、`Server::update_process_cpu_time`（`crates/server/src/server.rs:1449`）、慢日志（`adapter_slow_log.rs:466`）与语句摘要（`adapter.rs:1551`）；`SessionVars.{in_packet_bytes, out_packet_bytes}` 已由 `crates/server/src/conn.rs:974,984` 实时记账并在 `driver.rs:670` 重置。
4. **计划编解码与状态端口 HTTP/2 gRPC 复用**：`tidb_observe::plancodec::codec::{decode_normalized_plan, compress}` 已在 `D14.2 O-1`（`#1343`）收敛至 29/29（注：`decode_normalized_plan` 返回 `Result<Vec<u8>, Error>`，`normalized_plan_map::to_proto` 需转为 UTF-8 `String`）；`crates/server-bin/src/{status.rs, rpc.rs}` 已基于 `hyper 1` + `hyper_util::server::conn::auto::Builder` 在同一状态端口同时承载 HTTP/1.1 与 HTTP/2 gRPC（含 cluster TLS CN 校验及 `Body::Stream` 服务端流，EOF 自动写 `grpc-status: 0` trailer，见 `status.rs:1158-1163` 与 `/diagnosticspb.Diagnostics/search_log`）；`crates/domain/src/infosync.rs` 已向 etcd 注册 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`（含 `status_port`），`ng-monitoring` 可自动发现 `tidb-rs` 节点。
5. **协议定义**：workspace 已固定 `tipb` rev `5f9928e91afe4ac82c770cc9cd5fb2c804a7555e`，其 `proto/topsql_agent.proto` 已自动生成 `rust-protobuf 2.8` 消息结构（`TopSqlRecord`、`TopSqlRecordItem`、`SqlMeta`、`PlanMeta`、`EmptyResponse`、`TopSqlSubRequest`、`TopSqlSubResponse`）。

---

## 1. Go v8.5.8 `pkg/util/topsql` 全量函数盘点（151 函数）

对照 Go TiDB v8.5.8（`8b857efa2036`）与 `tidb-rs-tracker/data/func_blocks.tsv`：

- `pkg/util/topsql/state/state.go`（3 函数）：已在 `D14.2 O-2` 收敛。
- `pkg/util/topsql/reporter/mock/{pubsub,server}.go`（21 函数）与 `pkg/util/topsql/collector/mock/mock.go`（18 函数）：共 39 个纯测试 mock，已在 tracker 标 `X`。
- 其余 **151 个生产函数**全部列入下表并映射到具体 Rust 模块与实施切片：

### 1.1 `pkg/util/topsql/topsql.go`（13 函数）

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `init` | 47 | `tidb-observe::topsql`（`LazyLock` 全局单例初始化） | L2 | T-4 | 初始化全局 `RemoteTopSQLReporter`（绑定 `plancodec::decode_normalized_plan` / `compress`）与 `SingleTargetDataSink` |
| `SetupTopSQL` | 54 | `tidb-observe::topsql::setup_top_sql` | L2 | T-4 | 绑定 `ProcessCPUTimeUpdater`、注册运行时 CPU 汇聚槽、启动 reporter / single-target / stmtstats aggregator |
| `SetupTopSQLForTest` | 64 | `tidb-observe::topsql::setup_top_sql_for_test` | L2（仅测试辅助） | T-4 | 单元测试/集成测试入口 |
| `RegisterPubSubServer` | 69 | `tidb-server-bin::rpc` + `tidb-observe::topsql::global_datasink_registerer` | L2 | T-4 / T-5 | 暴露全局 `DataSinkRegisterer` 供状态端口 `/tipb.TopSQLPubSub/Subscribe` 注册订阅者 |
| `Close` | 77 | `tidb-observe::topsql::close` | L1 | T-4 | 依次关闭 `single_target_data_sink`、`global_top_sql_reporter`、`stmtstats::close_aggregator` |
| `RegisterSQL` | 84 | `tidb-observe::topsql::register_sql` | L1 | T-4 | UTF-8 安全截断 `<= 4 KiB` 后注册至 `normalizedSQLMap` |
| `RegisterPlan` | 92 | `tidb-observe::topsql::register_plan` | L1 | T-4 | 标记 `is_large = len > 2 KiB` 后注册至 `normalizedPlanMap` |
| `AttachAndRegisterSQLInfo` | 100 | `tidb-observe::topsql::attach_and_register_sql_info` | N9 D3 例外 | T-4 | 更新当前任务 `TopSqlTaskTag` 的 `sql_digest`（替代 Go `pprof.SetGoroutineLabels`）并调用 `link_sql_text_with_digest` |
| `AttachSQLAndPlanInfo` | 127 | `tidb-observe::topsql::attach_sql_and_plan_info` | N9 D3 例外 | T-4 | 更新当前任务 `TopSqlTaskTag` 的 `(sql_digest, plan_digest)` |
| `AttachAndRegisterProcessInfo` | 151 | `tidb-observe::topsql::attach_and_register_process_info` | N9 D3 例外 | T-4 | 绑定 `(conn_id, sql_id, Weak<SQLCPUUsages>)` 到当前任务 `TopSqlTaskTag` |
| `MockHighCPULoad` | 158 | `tidb-observe::topsql::mock_high_cpu_load` | L2（failpoint 测试用） | T-4 | 仅测试/诊断路径，生产不触发 |
| `linkSQLTextWithDigest` | 185 | `tidb-observe::topsql::link_sql_text_with_digest` | L1 | T-4 | `MaxSQLTextSize = 4 * 1024` 字节截断（UTF-8 `floor_char_boundary(4096)` 见 §6.1） |
| `linkPlanTextWithDigest` | 193 | `tidb-observe::topsql::link_plan_text_with_digest` | L1 | T-4 | `MaxBinaryPlanSize = 2 * 1024` 判定 `is_large` |

### 1.2 `pkg/util/topsql/collector/cpu.go`（15 函数）

> **N9 D3 架构例外（`#116` 已批准）**：Go 侧依赖 `runtime/pprof` 1s CPU profile + goroutine label 事后解析（`handleProfileData` / `parseCPUProfileBySQLLabels` / `parseCPUProfileForProcess` / `doRegister` / `doUnregister`）。`tidb-rs` 改为 `tidb-runtime::slice` 的 **poll 墙钟 + 10ms 线程 CPU 窗口按比例分摊**（§3）。`SqlCpuTimeRecord` / `Collector` / `ProcessCPUTimeUpdater` 公共类型在 **T-3** 先行定义（供 `reporter.rs` 独立编译），收集器循环与实现落在 **T-4**：

| Go 函数 | 起始行 | Rust 对应与对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|
| `NewSQLCPUCollector` | 75 | `tidb-observe::topsql::collector::SqlCpuCollector::new`（L2） | T-4 | 持有 `Collector` 与 `ProcessCPUTimeUpdater` |
| `SQLCPUCollector.SetProcessCPUUpdater` | 82 | `SqlCpuCollector::set_process_cpu_updater`（L1） | T-4 | 绑定 `Server` 的 `update_process_cpu_time` |
| `SQLCPUCollector.Start` | 89 | `SqlCpuCollector::start`（L2） | T-4 | 启动 1s 汇聚任务，向 `tidb-runtime` 注册消费槽 |
| `SQLCPUCollector.Stop` | 102 | `SqlCpuCollector::stop`（L2） | T-4 | 取消 1s 任务并注销运行时槽位 |
| `SQLCPUCollector.collectSQLCPULoop` | 117 | `SqlCpuCollector::collect_sql_cpu_loop`（L2） | T-4 | 1s 周期：检查 `top_sql_enabled()`，拉取窗口累计的按 `(sql_digest, plan_digest)` 加权 CPU ns，执行 `tune()` 后推给 `Collector` |
| `SQLCPUCollector.doRegister` / `doUnregister` | 159 / 167 | N9 D3 例外：运行时窗口记账开关切换（L2） | T-4 | 切换 `tidb-runtime` 窗口分摊活跃标志，替代 `cpuprofile.{Register,Unregister}` |
| `SQLCPUCollector.handleProfileData` | 144 | N9 D3 例外：消费 `tidb-runtime` 1s 窗口快照替代 pprof protobuf 解析 | T-4 | 无需 `profile.ParseData` |
| `SQLCPUCollector.parseCPUProfileBySQLLabels` | 181 | `SqlCpuCollector::build_cpu_records`（L2） | T-4 | 将窗口快照转为 `sqlStats`、`tune()`、转换为 `Vec<SqlCpuTimeRecord>`（ns → `u32` ms，**保留 0ms 条目与 Go `cpu.go:227-231` 一致**） |
| `SQLCPUCollector.createSQLStats` | 209 | `SqlCpuCollector::create_sql_stats`（L1） | T-4 | 所有 `(sql_digest, plan_digest)` 累加到 `s.total`，**仅非空 `plan_digest` 写入 `s.plans`**（见 §3.3） |
| `sqlStats.tune` | 263 | `SqlStats::tune`（**L1 逐行一致**） | T-4 | 0 plan → `""`；1 plan → 整条 SQL 的 `total`（含无 plan 阶段的编译 CPU）全部归入该 plan；>1 plan → 差额归入 `""` |
| `SQLCPUCollector.parseCPUProfileForProcess` | 292 | N9 D3 例外：窗口刷新时直接经 `Weak<SQLCPUUsages>` 调 `merge_tidb_cpu_time(sql_id, dur)`（§3.2） | T-1 / T-4 | 保留 `sql_id` 单调去重语义，消除 1s 延迟丢样本问题 |
| `CtxWithSQLDigest` / `CtxWithSQLAndPlanDigest` / `CtxWithProcessInfo` | 329 / 334 / 340 | `tidb-runtime::topsql_cpu` 任务标签更新 API（N9 D3 例外） | T-1 | 写 `TaskState.topsql_tag` 并随 `ExecPool::spawn` / `BlockingPool::try_spawn_blocking` 自动继承 |

### 1.3 `pkg/util/topsql/stmtstats/`（30 函数，全部 L1 移植）

| 文件 | 函数数 | 核心符号 | Rust 模块 | 切片 |
|---|---:|---|---|---|
| `stmtstats.go` | 13 | `CreateStatementStats`、`StatementStats.{OnExecutionBegin, OnExecutionFinished, GetOrCreateStatementStatsItem, addKvExecCount, Take, SetFinished, Finished}`、`StatementStatsMap.Merge`、`NewStatementStatsItem`、`StatementStatsItem.Merge`、`NewKvStatementStatsItem`、`KvStatementStatsItem.Merge` | `tidb-observe::topsql::stmtstats::stmtstats` | T-2 |
| `aggregator.go` | 14 | `newAggregator`、`aggregator.{start, run, aggregate, register, unregister, registerCollector, unregisterCollector, close, closed}`、`SetupAggregator`、`CloseAggregator`、`RegisterCollector`、`UnregisterCollector` | `tidb-observe::topsql::stmtstats::aggregator` | T-2 |
| `kv_exec_count.go` | 3 | `StatementStats.CreateKvExecCounter`、`KvExecCounter.RPCInterceptor`、`KvExecCounter.mark` | `tidb-observe::topsql::stmtstats::kv_exec_count`（`KvExecCounterHook` trait 放 `tidb-kv`） | T-2 |

### 1.4 `pkg/util/topsql/reporter/`（91 函数）与 `reporter/metrics/`（2 函数）

| 文件 | 函数数 | 核心符号与职责 | Rust 模块 | 切片 |
|---|---:|---|---|---|
| `datamodel.go` | 43 | `tsItem`、`record`、`records`（`topN` quickselect）、`collecting`（`getOrCreateRecord`、`markAsEvicted`、`hasEvicted`、`appendOthersCPUTime`、`appendOthersStmtStatsItem`、`removeInvalidPlanRecord`、`getReportRecords`、`take`）、`cpuRecords`（`topN`）、`normalizedSQLMap`、`normalizedPlanMap`（`register`、`take`、`toProto`）、`encodeKey`、`ReportData` | `tidb-observe::topsql::reporter::datamodel` | T-3 |
| `datasink.go` | 4 | `ReportData.hasData`、`NewDefaultDataSinkRegisterer`、`DefaultDataSinkRegisterer.{Register, Deregister}`（**唯一控制 `TopSQLEnabled()` 开关**，上限 10 个 sink；`onReporterClosing` 属 `reporter.go:369`） | `tidb-observe::topsql::reporter::datasink` | T-3 |
| `reporter.go` | 20 | `NewRemoteTopSQLReporter`、`RemoteTopSQLReporter.{Start, Close, CollectCPUTime, CollectStmtStatsMap, RegisterSQL, RegisterPlan, collectWorker, processCPUTimeData, processStmtStatsData, takeDataAndSendToReportChan, reportWorker, doReport, trySend, onReporterClosing, ...}`、`uint64Slice`（`kthNetworkBytes` quickselect） | `tidb-observe::topsql::reporter::reporter` | T-3 |
| `pubsub.go` | 10 | `NewTopSQLPubSubService`、`TopSQLPubSubService.Subscribe`、`pubSubDataSink.{run, TrySend, OnReporterClosing, doSend, sendRecords, sendSQLMetas, sendPlanMetas, ...}` | `tidb-observe::topsql::reporter::pubsub` + `tidb-server-bin::rpc` | T-4 / T-5 |
| `single_target.go` | 14 | `NewSingleTargetDataSink`、`SingleTargetDataSink.{Start, Close, TrySend, OnReporterClosing, recoverRun, run, trySwitchRegistration, doSend, sendBatchTopSQLRecord, sendBatchSQLMeta, sendBatchPlanMeta, tryEstablishConnection, dial}` | `tidb-observe::topsql::reporter::single_target` | T-4 |
| `metrics/metrics.go` | 2 | `init`、`InitMetricsVars`（3 个 Prometheus 指标，见 §6.5） | `tidb-metrics::topsql` + `tidb-observe::topsql::reporter::metrics` | T-1 / T-3 |

---

## 2. 系统架构与 Crate 分层设计（`layers.toml` 合规）

### 2.1 数据流总览

```text
MySQL 连接 (tidb-server conn.rs)
  ├─ dispatch 入口: reset_cpu_times() (已有:2100), alloc_new_sql_id(), 抽样决策 (snapshot sample_weight)
  │   └─ attach_and_register_process_info(conn_id, sql_id, WeakStmtCpuSink)
  ├─ ExecuteStmt / HandleStmtFetch / MultiStmtPrefetch: attach_and_register_sql_info(sql, sql_digest, internal)
  ├─ ExecStmt.Exec / PointGet: observe_stmt_begin_for_top_sql()
  │   ├─ (仅采中) StatementStats::on_execution_begin(sql_digest, plan_digest, in_packet_bytes, weight)
  │   ├─ (仅采中) KvExecCounter::new(...) ──► tidb-kv::option::RPCInterceptor
  │   │                                        ├─ DistSQLContext.kv_exec_counter ──► client-rust CopSender::send_with_stale_read
  │   │                                        └─ KVSnapshot/TikvTxn ──► client-rust Snapshot/Txn rpc_target_observer (Get/BatchGet/Scan)
  │   └─ attach_sql_and_plan_info(sql_digest, plan_digest)
  ├─ 执行期间 (tidb-runtime::slice worker 线程 + BlockingPool, 含子任务继承):
  │   ├─ top_sql_enabled() == false: 仅 1 次 Relaxed 原子读 → 跳过窗口与时钟（零开销）
  │   ├─ top_sql_enabled() == true 每次 poll: 仅读 Instant::now(), 累加 thread_local! 窗口墙钟（零跨核原子写）
  │   ├─ 每 10ms 窗口 / worker on_thread_park / 线程退出: 读一次 CLOCK_THREAD_CPUTIME_ID, 按墙钟分摊:
  │   │   ├─► Weak<SQLCPUUsages>::merge_tidb_cpu_time(sql_id, cpu) ──► 慢日志 / STATEMENTS_SUMMARY / PROCESSLIST
  │   │   └─► 静态分片 1s CPU 桶 (按 tag.sample_weight 加权) ──(1s tick)──► SqlCpuCollector::tune() ──► Reporter
  │   └─ FinishExecuteStmt (输出慢日志/摘要之前):
  │       ├─ tidb_runtime::credit_current_stmt_tail_and_seal() (无系统调用! 用当前线程最近窗口 cpu_ratio 折算尾段给 SQLCPUUsages 并封存)
  │       └─ (仅采中) observe_stmt_finished_for_top_sql(duration, out_packet_bytes, weight)
  └─ Session::close: StatementStats::set_finished()

后台汇聚与上报 (tidb-observe::topsql + tidb-server-bin):
  ├─ stmtstats::Aggregator (1s tick) ──► RemoteTopSQLReporter::collect_stmt_stats_map()
  ├─ SqlCpuCollector (1s tick)       ──► RemoteTopSQLReporter::collect_cpu_time()
  ├─ RemoteTopSQLReporter:
  │   ├─ collect_worker (每 1s Top-N CPU, 每 report_interval=60s Top-N net + 打包)
  │   └─ report_worker (等待 100ms 写宽限 → 转 tipb proto → 40s deadline 分发所有 DataSink)
  │       ├─► PubSubDataSink (tidb-server-bin status 端口 HTTP/2 gRPC `/tipb.TopSQLPubSub/Subscribe`) ──► ng-monitoring
  │       └─► SingleTargetDataSink (`[top-sql] receiver-address` HTTP/2 gRPC `/tipb.TopSQLAgent/*`)
  └─ DefaultDataSinkRegisterer: len(sinks) > 0 ⇔ topsql_state::top_sql_enabled() == true
```

### 2.2 Crate 职责、依赖方向与 `Cargo.toml` 增量（严格单调递增）

| Crate | `layers.toml` rank | D14.3 Top SQL 职责 | 新增依赖 / 跨层解耦机制 |
|---|---:|---|---|
| `tidb-metrics` | 0 | 新增 `topsql.rs`：3 个 Prometheus 指标注册 | 无新增依赖 |
| `tidb-runtime` | 1 | 新增 `topsql_cpu.rs`（`SmallDigest`、`StmtCpuSink` trait、`TopSqlTaskTag`、`ThreadCpuWindow`），接入 `slice.rs`、`pool.rs`（`on_thread_park`）与 `blocking.rs`（`try_spawn_blocking`） | 通过注入的 `&'static AtomicBool`（或 `Arc<AtomicBool>`）开关与 `Arc<dyn StmtCpuSink>` 解耦，不依赖 `sessionctx`/`observe` |
| `tidb-execdetails` | 4 | 已有 `ppcpuusage::SQLCPUUsages`（不变） | — |
| `tidb-kv` | 5 | 新增 `pub trait KvExecCounterHook: Send + Sync { fn mark(&self, target: &str); }` 及 `option::RPCInterceptor` 承载 `Arc<dyn KvExecCounterHook>` | 让 `tidb-sessionctx`(7) 与 `tidb-store`(11) 共享接口，无反向依赖 |
| `tidb-sessionctx` | 7 | `topsql_state.rs` 新增 `TopSQLSampleRate` 原子（`AtomicU64` 存 `f64::to_bits`，默认 `100.0`）；`stmtctx.rs` 与 `distsql_ctx.rs:28` 新增 `kv_exec_counter: Option<Arc<dyn KvExecCounterHook>>`；手工 overlay 注册 GLOBAL 动态系统变量 `tidb_top_sql_sample_rate`（`ScopeGlobal`、`SetGlobal` 写 `TopSQLSampleRate` 并加入 `READONLY_MEMORY_GLOBAL_SYSVARS` 经 `SysVarCache` 同步，**不改生成的 `sysvar_data.rs`**）；**T-5 同步移除 `O-2` 的 `sync_readonly_memory_globals` 临时开关镜像** | `StatementContext`/`DistSQLContext` 仅持有 `tidb-kv` trait object |
| `tidb-observe` | 10 | 新增 `topsql/` 全套模块：`stmtstats`（30）、`collector`（15 映射）、`reporter`（91 + `metrics` 2）、`mod.rs`（13）；**T-5 同步解除 `stmtsummary/reader.rs:414` 中 `AVG_TIDB_CPU_TIME` 的 `D14.3` 桩** | `tidb-observe/Cargo.toml` 新增 `tidb-metrics`、`tidb-runtime`、`tidb-kv`、`tokio`、`hyper`、`http`、`bytes`、`fastrand`（以及轻量 HTTP/2 客户端所需 `hyper-util`/`http-body-util`；元数据表双缓冲用 `parking_lot::RwLock<Arc<...>>` 或 workspace 已有 `arc-swap`，避免无谓新增依赖） |
| `dulao5/client-rust` | 外部 fork | `Snapshot`、`Transaction` 与 `CopSender::send_with_stale_read`（`copr_sender.rs:598`）新增可选 `rpc_target_observer: Option<Arc<dyn Fn(&str) + Send + Sync>>`，**每次 KV/Coprocessor RPC 发起前**回调 `region_store.store_address()`（`None` 零开销） | 补齐 Coprocessor（含失败/重试）与 `Get`/`BatchGet`/`Scan` 全路径按 store 打点 |
| `tidb-store` | 11 | `distsql/mod.rs:200`（`with_sql_kv_exec_counter_interceptor`）、`copr::Request`、`driver/txn/{snapshot,txn_driver}.rs`（含 `KVSnapshot` 切 tag 重建与 `TikvTxn::snapshot()`）全链路透传 `o::RPCInterceptor` → `client-rust` `rpc_target_observer` | `tidb-store` rank 11 > `tidb-kv` rank 5 |
| `tidb-executor` | 14 | 接入 `observe_stmt_begin_for_top_sql`、`observe_stmt_finished_for_top_sql`、`register_sql_and_plan_in_exec_for_top_sql`（补齐 `ExecutorStats` 惰性元数据字段，保证 OFF 态 0 额外分配）、`set_option_for_top_sql`（`o::RPCInterceptor`）、`reset_context_of_stmt`（`select.rs`）、`PrepareExec` | 依赖 `tidb-observe`(10) 与 `tidb-runtime`(1) |
| `tidb-session` | 15 | `Session` 持有 `Arc<StatementStats>`（创建注册、关闭 `set_finished()`）；`execute_stmt` 调 `attach_and_register_sql_info`；`finish_execute_stmt` 写慢日志/摘要前调 `credit_current_stmt_tail_and_seal()` | — |
| `tidb-server` | 16 | `conn.rs` `dispatch` 入口（已有 `reset_cpu_times()`）分配 `sql_id`、快照抽样权重并绑定 `TopSqlTaskTag`；`conn.rs` multi-stmt prefetch 与 `conn_stmt.rs` `handle_stmt_fetch` 调 `attach_and_register_sql_info` | — |
| `tidb-server-bin` | legacy | `Cargo.toml` 新增 `tidb-observe`；`rpc.rs` 注册 `/tipb.TopSQLPubSub/Subscribe`（同步更新 `matches!` L241、`unknown_method` L344 与模块注释）；`main.rs` 启动/关闭 `topsql::setup_top_sql` / `topsql::close` | 复用现有 HTTP/2 + `Body::stream` + TLS CN 校验 |

---

## 3. TiDB 侧按语句 CPU 记账机制（N9 D3 `#116` 落地设计）

本节把 `specs/exceptions/N9-observability/spec.md` §3.5、§3.6、§6.1、§6.1b（基准验证 10ms 窗口 100% 采样开销上界 **0.66% ≤ 1%**）落实为无热路径系统调用、无并发竞态的可实现设计。

### 3.1 `SmallDigest`、`StmtCpuSink`、`TopSqlTaskTag` 与任务继承

```rust
// crates/runtime/src/topsql_cpu.rs (核心接口)
/// 32 字节内联 digest（零堆分配，与 #1349 DigestBytes 风格一致；len == 0 表示空）
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct SmallDigest {
    pub bytes: [u8; 32],
    pub len: u8,
}

/// 语句级 Tidb_cpu_time 弱回调：实现方必须仅持有 Weak<SQLCPUUsages>，严禁强引用 Arc<SQLCPUUsages>
pub trait StmtCpuSink: Send + Sync {
    fn merge_tidb_cpu_time(&self, sql_id: u64, d: Duration);
}

pub struct TopSqlTagInner {
    /// (sql_digest, plan_digest)：会话主任务写入、窗口刷新时读出；plan_digest 仅从空→非空写一次
    digests: parking_lot::RwLock<(SmallDigest, SmallDigest)>,
    /// 本次执行是否采中 Top SQL 聚合（在语句开始时一次性决定，不受运行中改采样率影响）
    sampled_for_topsql: AtomicBool,
    /// 采中时快照的外推权重：rate >= 100.0 为 1.0，否则 100.0 / rate_at_start（避免中途改采样率错算）
    sample_weight_bits: AtomicU64,
    /// 本次执行是否记入语句级 Tidb_cpu_time（受 §4.2 / #122 决策控制）
    account_stmt_cpu: AtomicBool,
    /// 语句封存标志（N9 §3.5）：FinishExecuteStmt 输出前改为 true，此后后台子任务 CPU 仅进 Top SQL 聚合
    sealed: AtomicBool,
    /// 语句 ID（对应 SQLCPUUsages::alloc_new_sql_id）与弱回调（Weak<SQLCPUUsages>）
    sql_id: u64,
    stmt_cpu_sink: Option<Arc<dyn StmtCpuSink>>,
    /// 稳定标识（u64 自增 tag_id），供 thread_local 窗口表 O(1) 线性合并，无需每次 poll 碰锁
    tag_id: u64,
}
```

- **热路径零锁、零跨核原子写**（落实 Lucky `#121` 评审建议）：
  - `TaskState`（`crates/runtime/src/slice.rs:97`）新增 `topsql_tag: RefCell<Option<Arc<TopSqlTagInner>>>`。
  - **OFF 态零开销门控与中途开启归因的协调**：
    - 在 `dispatch` 入口，仅当 `top_sql_enabled() == true` 时创建并挂载 `TopSqlTaskTag`（避免在关闭态给每条点查增加堆分配，严守 `prepared_point_select_allocs_per_stmt_guardrail`）；
    - 当 `top_sql_enabled() == false` 时，`observe_stmt_begin_for_top_sql` 跳过 fast plan（点查零分配），仅对非 fast plan 惰性创建并挂载 `TopSqlTaskTag`（对齐 Go `adapter.go:2242`，便于长查询运行中途开启 Top SQL 时立即归因）；
    - `Instrumented::poll` **先检查注入的全局 `top_sql_enabled` 原子（1 次 `Ordering::Relaxed` 读）**；若为 `false`，即便当前任务挂有非 fast plan 的 `TopSqlTaskTag`，也直接跳过 `CPU_WINDOW` 与 `CLOCK_THREAD_CPUTIME_ID`，保证关闭态 0 系统调用、0 窗口条目、0 共享桶写入。
  - **子任务与阻塞池全覆盖（对齐 N9 §8 #1）**：
    1. `ExecPool::spawn` / `instrument()`（`crates/runtime/src/pool.rs:345`）：派生子任务时克隆 `Option<Arc<TopSqlTagInner>>`（仅 spawn 一次），HashJoin / IndexLookUp / Coprocessor worker 自动继承同一 `tag_id` 与最新 `digests`；
    2. `BlockingPool::try_spawn_blocking`（`crates/runtime/src/blocking.rs:153`）：若调用方处于 `TASK` 作用域且 `top_sql_enabled()`，捕获 `Option<Arc<TopSqlTagInner>>`，在阻塞闭包前后用 RAII `BlockingCpuGuard` 读取两次 `CLOCK_THREAD_CPUTIME_ID`（阻塞任务频率极低，非热路径 poll）并记入 1s CPU 桶与 `StmtCpuSink`；
    3. `ControlRuntime`（后台 GC / schema 同步）：不属于单条 SQL，恒为 `None`。

### 3.2 10ms 线程 CPU 窗口分摊、零系统调用尾段折算与空闲防滞留

每个 Tokio worker 线程维护 `thread_local! { static CPU_WINDOW: RefCell<ThreadCpuWindow> }`：

- `window_start: Instant`、`thread_cpu_start: Duration`（`nix::time::clock_gettime(CLOCK_THREAD_CPUTIME_ID)`，复用 `stall.rs:81` 安全封装）、`last_cpu_ratio: f64`（上一已完成窗口的 `min(delta_cpu_ns / total_wall_ns, 1.0)`，初值 `1.0`）。
- `entries: Vec<WindowEntry>`（每项存 `tag: Arc<TopSqlTagInner>`、`wall_ns: u64`、`stmt_credited: bool`；仅首次进入本窗口时克隆 `Arc`，后续 poll 仅累加 `wall_ns`）。
- **真正调用 `CLOCK_THREAD_CPUTIME_ID` 的仅三处时机（保住 ≤ 1% 预算）**：
  1. **10ms 周期到达**：距 `window_start` 超过 `WINDOW_DURATION = 10ms` 时，读一次 `CLOCK_THREAD_CPUTIME_ID` 并按 `wall_ns / total_wall_ns` 分摊给窗口内所有条目；更新 `last_cpu_ratio`；
     - 对每个条目：
       - 若 `!entry.stmt_credited && !tag.sealed && tag.account_stmt_cpu` 且存在 `stmt_cpu_sink`：回调 `merge_tidb_cpu_time(tag.sql_id, cpu)`；
       - 若 `tag.sampled_for_topsql` 且 `sql_digest` 非空：按 `tag.sample_weight` 加权（`saturating` 到 `u64::MAX`）累加进**进程级 `static` 分片 1s CPU 桶** `bucket[(sql_digest, plan_digest)] += weighted_cpu_ns`。
  2. **Worker 空闲挂起前（`Builder::on_thread_park`）**：当 worker 线程即将 park 休眠且 `!entries.is_empty()` 时立即刷新并清空 `entries`（释放全部 `Arc<TopSqlTagInner>`）。繁忙 worker 不 park，仍保持 10ms 摊销；低 QPS / 静默 worker 立即可将残留 CPU 刷入 1s 桶，**彻底避免空闲线程长期滞留 `TopSqlTagInner` 或延迟上报**。
  3. **线程退出（`Drop for ThreadCpuWindow`）**：仅写入 `static LazyLock` 全局分片桶（**严禁访问其他 `thread_local!`**，彻底避免 TLS 析构顺序 panic）。
- **语句结束零系统调用尾段折算（`credit_current_stmt_tail_and_seal()`）**：
  - 不在每条语句结束时调用 `CLOCK_THREAD_CPUTIME_ID`（实测每次 201ns 会在 32t 点查上额外增加 +0.41% CPU，叠加 0.66% 后突破 N9 §9 的 1% 预算，且会提前打断同线程其他任务的 10ms 摊销窗口）。
  - 改为在 `FinishExecuteStmt` 写慢日志/语句摘要之前调用 `credit_current_stmt_tail_and_seal()`：
    1. 仅扫描当前线程 `CPU_WINDOW.entries` 找到 `tag_id`（无锁、无系统调用、无跨核写），用 `tail_cpu_ns = (entry.wall_ns as f64 * window.last_cpu_ratio) as u64` 折算当前未关闭尾段，立即回调 `merge_tidb_cpu_time(tag.sql_id, tail_cpu_ns)` 并将 `entry.stmt_credited = true`；
    2. 置 `tag.sealed = true`（此后本窗口及任何其他线程的后续刷新不再重复写 `SQLCPUUsages`，而 **1s Top SQL 桶仍按 10ms 窗口精确 `CLOCK_THREAD_CPUTIME_ID` 分摊记账，零重复计数**）。
  - **多 worker 迁移边界说明（`Topology::Steal` vs `Topology::NoSteal`）**：
    - 长于 10ms 的语句：其在任意 worker（含并行子任务）上已关闭的 10ms 窗口均已精确记入 `SQLCPUUsages`；
    - 短于 10ms 且在 `Topology::Steal` 下经 TiKV await 从 worker A 迁移到 worker B 结束的语句：worker A 未关闭尾段仍会 100% 精确记入 **Top SQL**（下次 10ms 或 `on_thread_park` 时刷出），但 `FinishExecuteStmt` 瞬间只能看到 worker B 的尾段（worker A 尾段被封存丢弃，误差至多一个未关闭尾段，仍远优于 Go 1s pprof 采样对短语句全丢）；在 `Topology::NoSteal`（`#1270`）下语句始终留在单 worker，100% 尾段可被 `credit_current_stmt_tail_and_seal` 捕获。

### 3.3 1s 汇聚与 `sqlStats.tune()`（与 Go `collector/cpu.go:200-283` L1 对齐）

- `SqlCpuCollector` 每 1 秒（`DefTiDBTopSQLPrecisionSeconds = 1`）`std::mem::take` 取出全局分片 1s 桶中的 `(sql_digest, plan_digest) -> weighted_cpu_ns`。
- **`create_sql_stats` 空 plan 不变量（关键）**：遍历桶内每项 `(sql_digest, plan_digest, ns)`，**始终将 `ns` 累加到 `s.total`**，但**仅当 `!plan_digest.is_empty()` 时写入 `s.plans[plan_digest] += ns`**。如此当单条 SQL 既有解析/编译阶段（`plan_digest == ""`）又有唯一执行计划 `"planA"` 时，`s.plans.len() == 1` 精确命中 `tune()` 的单计划合并分支，将全部编译 CPU 归入 `"planA"`（与 Go `cpu.go:200,263-283` 完全一致）。
- **`tune()` 后转换**：按 Go `cpu.go:227-231` 将每项 `ns` 转为 `cpu_time_ms = u32::try_from(ns / 1_000_000).unwrap_or(u32::MAX)`，**保留 `0ms` 条目**（与 Go 一致，不提前过滤，避免改变后续 `topN` 与 `hasEvicted` 判定；仅 `appendOthersCPUTime` 按 `datamodel.go:500` 跳过 `0ms`）。
- 非 `tidb-runtime` 上下文（例如纯单测 `futures::executor::block_on`）下，所有 `attach_*` 与 `credit_current_stmt_tail_and_seal` 安全退化为 no-op，不 panic。

---

## 4. 开关语义、动态采样率与 `AVG_TIDB_CPU_TIME` 联动

### 4.1 `TopSQLEnabled()` 回归 Go `datasink.go:88/104` 语义（落实 Lucky `#1349` 建议）

- **在 `T-5` 原子切换（无中间不一致窗口）**：随 `tidb-server-bin` 上线 `/tipb.TopSQLPubSub/Subscribe` 与 `setup_top_sql` 的同一个 PR（`T-5`），同步移除 `crates/sessionctx/src/variable/session.rs:1021,1063-1074` 中 `D14.2 O-2` 的临时开关镜像（并同步更新 `session.rs:1186-1225` 单测）以及 `crates/observe/src/stmtsummary/reader.rs:414-425` 中 `AVG_TIDB_CPU_TIME` 的 `blocked-by:D14.3` 桩。如此 `main` 上绝不会出现“sysvar 重建覆盖 `TopSQLEnable`”或“`ng-monitoring` 订阅反而触发 `AVG_TIDB_CPU_TIME` 报错”的中间状态。
- **Go L1 语义**：`DefaultDataSinkRegisterer`（`datasink.go` 4 函数：`ReportData.hasData`、`NewDefaultDataSinkRegisterer`、`Register`、`Deregister`）是 `topsql_state::enable_top_sql()` / `disable_top_sql()` 的**唯一驱动者**：
  - `register(ds)`：检查上限 `len < 10`（超限返回 `"too many datasinks"`），插入后若 `len > 0` 调用 `enable_top_sql()`；
  - `deregister(ds)`：删除后若 `len == 0` 调用 `disable_top_sql()`。
- **混合集群完整联动路径**：
  1. 运维在 Dashboard 或 Go TiDB 执行 `SET GLOBAL tidb_enable_top_sql = ON` → Go TiDB 将 PD 全局配置 `enable_resource_metering` 设为 `"true"`；
  2. `ng-monitoring` 监听 PD 并扫描 etcd `/topology/tidb/*/info`（`tidb-rs` 已注册），向 `tidb-rs` status 端口发起 `/tipb.TopSQLPubSub/Subscribe`；
  3. `PubSubService::subscribe` 调 `register(ds)` → `topsql_state::enable_top_sql()` 置 `true` → 窗口分摊、`stmtstats`、`Tidb_cpu_time`、`AVG_TIDB_CPU_TIME` 同时激活；
  4. `SET GLOBAL tidb_enable_top_sql = OFF` → `ng-monitoring` 断流 → RAII guard 调 `deregister(ds)` → sink 归零时 `disable_top_sql()` 置 `false`。
  5. 若配置了 `[top-sql] receiver-address`（非空），`SingleTargetDataSink` 每 1s 轮询配置自动注册/注销，同样驱动 `TopSQLEnabled()`。

### 4.2 动态采样率（`#116` 与 `#122` 均已由负责人裁决）

- **新系统变量（严格按 `#116` 设计：GLOBAL 动态系统变量，写入 `docs/compatibility.md` 与 `docs/testing/rulings.toml`）**：
  - 名称：`tidb_top_sql_sample_rate`，作用域 **`ScopeGlobal`**，类型 `TypeFloat`（`f64`），范围 `0.0..=100.0`（百分比，默认 `100.0`）。
  - **治理要求（Maya 2026-12-20 确认）**：`tidb_top_sql_sample_rate` 是 Go v8.5.8 没有的 `tidb-rs` 自有开关，实现该变量的切片 PR（`T-4`）须打 **`rs-native-opt`** label，并在 `docs/testing/rulings.toml`（及 `docs/testing/rulings_pushdown.tsv`）登记此新增系统变量（引用 `N9` / `#116` 负责人 2026-11-13 批准）及记入 `docs/compatibility.md`。
  - **禁止修改生成文件**：`crates/sessionctx/src/variable/sysvar_data.rs`（`DEFAULT_SYSVAR_COUNT = 499`，受 `govec sysvar` 校验）为 `rsgen` 生成文件，**严禁直接修改**。在 `tidb-sessionctx` 的系统变量注册层通过手写 overlay 列表追加 `tidb_top_sql_sample_rate`（保证 `govec sysvar` 不受影响），挂 `SetGlobal` 钩子原子更新 `TopSQLSampleRate` 并加入 `READONLY_MEMORY_GLOBAL_SYSVARS` 经 `SysVarCache` 同步到所有 `tidb-rs` 节点。
  - **集群一致与混合集群行为（不再设单节点 config / `POST /settings` 通道）**：
    - 该变量通过 `SET GLOBAL tidb_top_sql_sample_rate = <0..=100>` 设置，持久化在 `mysql.global_variables`，所有 `tidb-rs` 节点经现有 `SysVarCache` 自动同步（避免节点间采样率漂移）；
    - **混部行为**：Go TiDB 节点在重建 sysvar 缓存时会自动忽略 `mysql.global_variables` 中的未知变量名；`SET GLOBAL tidb_top_sql_sample_rate` 只能在 `tidb-rs` 节点上执行（Go 节点不认识该变量名；在只读阶段 `tidb-rs` 尚未开放写路径 `SET GLOBAL` 持久化之前，若 `mysql.global_variables` 已存在该行，所有 `tidb-rs` 节点仍可经 `SysVarCache` 同步读取）。
  - **生效公式**：`effective_rate = if top_sql_enabled() { sample_rate } else { 0.0 }`（Dashboard 关掉 `tidb_enable_top_sql` 永远生效，Lucky `#118`）。
- **抽样、元数据与外推一致性规则（修复中途改率竞态）**：
  1. **语句入口一次性决策并快照权重**：在 `conn.rs` `dispatch` 入口读一次 `rate = top_sql_sample_rate()`：
     - `rate >= 100.0`：`sampled = true, weight = 1.0`；
     - `rate <= 0.0`：`sampled = false, weight = 0.0`；
     - `0.0 < rate < 100.0`：`sampled = fastrand::f64() * 100.0 < rate`（独立随机抽样，避免周期对齐），`weight = 100.0 / rate`。
  2. **按语句快照权重累计，杜绝跨秒改率错算**：`weight` 保存在本次执行的 `TopSqlTaskTag` 与 `stmtstats` 写入调用中，累加到 1s CPU 桶与 `StatementStatsItem` 时直接按本次执行的 `weight` 缩放（`weight == 1.0` 走整数精确快路径，不碰浮点；`< 100%` 四舍五入并饱和截断至 `u32::MAX` / `u64::MAX`）。由此运行中通过 `SET GLOBAL` 修改 `tidb_top_sql_sample_rate` 绝不会把已采中语句按新采样率错误缩放。须在 `docs/compatibility.md` 注明：当 `tidb_top_sql_sample_rate < 100` 时，上报的 Top SQL 统计值（CPU、`exec_count`、`duration_sum`、`kv_exec_count`、网络字节）为按 `100 / rate` 外推的估算值（默认 `100` 时为精确值）。
  3. **`stmtstats` 与 `KvExecCounter` 同步门控**：未采中（`!sampled`）的语句跳过 `StatementStats::{on_execution_begin, on_execution_finished}` 与 `KvExecCounter` 挂载，避免外推时对全量统计重复乘以 `100 / rate` 造成虚高。
  4. **SQL/Plan 元数据保持全量注册（不抽样）**：`RegisterSQL` / `RegisterPlan` 在 `top_sql_enabled()` 时**不抽样**。因为 TiKV `ResourceGroupTag` 永不抽样（N9 §6.1a），若元数据跟着抽样，TiKV Top SQL 在 Dashboard 上会出现 `(100 - rate)%` 的低频查询无法反解为 SQL/Plan 文本。
- **语句级 `Tidb_cpu_time` 范围（`#122` 负责人 2026-12-20 已决选方案 1，dm `661b76ea` `msg=41adf777`）**：
  - `top_sql_enabled() && sample_rate > 0` 时，所有语句置 `account_stmt_cpu = true`（慢日志 `Tidb_cpu_time`、`STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME`、`PROCESSLIST` 始终全量计算），`sample_rate` 仅控制 `sampled_for_topsql`（Top SQL 聚合与外推上报）。本裁决明确替换 `#116` 中“Statement-level fields appear only for sampled executions”一条。

### 4.3 `STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME` 与慢日志 `Tidb_cpu_time`

- `T-5` 移去 `crates/observe/src/stmtsummary/reader.rs:414-425` 中 `AVG_TIDB_CPU_TIME` 的 `blocked-by:D14.3` 桩（`D14.3` 桩数减 1）。
- Top SQL 关闭时：`SQLCPUUsages.tidb_cpu_time == 0` → 慢日志不写 `# Tidb_cpu_time:`、`AVG_TIDB_CPU_TIME == 0`（与 Go 完全一致）；开启时输出真实窗口分摊值。

---

## 5. `stmtstats`（执行统计）与 `KvExecCounter`（按 TiKV 节点计数）

### 5.1 `stmtstats` 与 1s `Aggregator`（30 函数，L1）

- **`StatementStats`（每会话一份）**：`Session` 创建时调 `create_statement_stats()` 注册进全局 `Aggregator`（上限 `maxStmtStatsSize = 1_000_000`；`unregister` 按 `HashSet::remove()` 返回值决定是否减计数，避免 Go `aggregator.go:110` 重复注销下溢）；`Session::close()` 调 `set_finished()`，下一轮 1s 聚合自动摘除。
- **统计项 `StatementStatsItem`**：`exec_count`、`duration_sum_ns`、`duration_count`（`duration_ns >= 0` 时累加）、`network_in_bytes`（`in_packet_bytes`）、`network_out_bytes`（`out_packet_bytes`）、`kv_stats_item.kv_exec_count: HashMap<String, u64>`。
- **1s `Aggregator` 防漏泄放**：即便 `top_sql_enabled() == false`，每 1s 依然遍历注册会话并 `take()` 清空缓冲，仅当 `len(total) > 0 && top_sql_enabled()` 时分发给 `Collector`（对齐 Go `aggregator.go:78-95`）。

### 5.2 `KvExecCounter` 全路径打点（含 `client-rust` 伴随 PR）

Go 中 `KvExecCounter` 在**每次 KV / Coprocessor RPC 发起前**（`kv_exec_count.go:53-54` 在 `RPCInterceptor` 检查 `TopSQLEnabled()`，通过后调 `mark(target)`）按单条语句内触达的不同 TiKV store 地址去重计数（同 store 多次 RPC 仅 `+1`）。

- `tidb-kv`（rank 5）定义 `pub trait KvExecCounterHook: Send + Sync { fn mark(&self, target: &str); }`，并在 `option::RPCInterceptor` 支持传递 `Arc<dyn KvExecCounterHook>`。
- `tidb-observe::topsql::stmtstats::KvExecCounter` 实现 `KvExecCounterHook`：内部 `Mutex<HashSet<String>>` + `sample_weight`；外层拦截回调先查 `top_sql_enabled()`，首次命中 `target` 时调用 `stats.add_kv_exec_count(sql_digest, plan_digest, target, weighted_one)`。
- **全路径覆盖（Slice T-0：独立 `dulao5/client-rust` PR ~60 行 + `tidb-store` 透传）**：
  - 注：`crates/store/src/copr/coprocessor.rs:2113-2132` 仅在 `send_req_ctx` 返回 `Ok` 后才得到 `store_addr`，会漏掉失败/重试的 TiKV 请求。因此 **Slice T-0** 作为独立 `dulao5/client-rust` PR，在以下两处的**每次重试尝试发起之前**增加可选 `rpc_target_observer: Option<Arc<dyn Fn(&str) + Send + Sync>>`（`None` 零开销），保证失败/重试尝试与 Go `RPCInterceptor` 一样被计入：
    1. `Snapshot` / `Transaction`（`Get` / `BatchGet` / `Scan` 在 `RegionStore` 每次 RPC 尝试发起前回调 `region_store.store_address()`）；
    2. `CopSender::send_with_stale_read`（`client-rust/src/transaction/copr_sender.rs:598` 已有 `region_store.store_address()`，每次 cop 重试尝试发起前回调）。
  - `tidb-store` 透传清单（确保无遗漏）：
    1. `crates/sessionctx/src/distsql_ctx.rs:28`（`DistSQLContext` 新增 `kv_exec_counter`）；
    2. `crates/store/src/distsql/mod.rs:200`（实现 `with_sql_kv_exec_counter_interceptor` 替换现有 no-op）与 `copr::Request`；
    3. `crates/store/src/driver/txn/snapshot.rs`（`SetOption(o::RPCInterceptor)` 透传并在 `KVSnapshot` 切 `resource_group_tag` 重建底层快照时保留 observer）；
    4. `crates/store/src/driver/txn/txn_driver.rs:126-130, 326`（`TikvTxn::set_option` 与 `TikvTxn::snapshot()` 透传 observer）。

### 5.3 会话与执行器调用点清单（核实后的精确 Rust 位置）

| Rust 位置 | 对应 Go 调用点 | 行为 |
|---|---|---|
| `crates/server/src/conn.rs` `dispatch` | `pkg/server/conn.go:1341-1346, 1385` | **入口**保留已有 `sql_cpu_usages.reset_cpu_times()`（`conn.rs:2100`，不在出口重置以免覆盖 cursor 读）；若 `top_sql_enabled()`：`sql_id = alloc_new_sql_id()`，快照抽样权重并创建 `TopSqlTaskTag`，调 `attach_and_register_process_info(conn_id, sql_id, WeakStmtCpuSink)`；退出时 RAII 摘除 `TopSqlTaskTag` |
| `crates/server/src/conn.rs` `set_resource_group_tagger_for_multi_stmt_prefetch` & `conn_stmt.rs` `handle_stmt_fetch` | `conn.go:2033-2038`, `conn_stmt.go:541-546` | 若 `top_sql_enabled()`，调 `attach_and_register_sql_info` |
| `crates/session/src/session.rs` `new` / `close` (`:4692`) / `execute_stmt` (`:4713`) | `session.go:4007, 4071, 2744, 2049` | 创建/持有 `Arc<StatementStats>`；关闭时 `set_finished()`；`execute_stmt` 在 `top_sql_enabled()` 时置 `sc.is_sql_registered = true` 并调 `attach_and_register_sql_info` |
| `crates/executor/src/adapter.rs` `exec` / `point_get` / `finish_execute_stmt` | `adapter.go:354, 609, 1600, 2219-2273` | 移植 `observe_stmt_begin_for_top_sql`（关闭态跳过 fast plan 保证点查 0 分配，非 fast plan 惰性挂载 `TopSqlTaskTag` 便于中途开启归因；**L2 偏差**：Go `adapter.go:2238-2241` 在关闭态仍对非 fast plan 调 `stats.OnExecutionBegin`，Rust 仅在 `top_sql_enabled() && sampled` 时调 `on_execution_begin` 与建 `KvExecCounter`，仅影响开关切换瞬间正在运行的长查询的首次执行计数）、`observe_stmt_finished_for_top_sql`；`finish_execute_stmt` 在 `log_slow_query`/`summary_stmt` 前调 `credit_current_stmt_tail_and_seal()` |
| `crates/executor/src/internal/exec/executor.rs:507-565` | `internal/exec/executor.go:253-259, 455` | 扩展 `ExecutorStats` 惰性持有注册元数据（仅在非 fast plan 或 Top SQL 开启时填充，**严守 `prepared_point_select_allocs_per_stmt_guardrail` 零额外分配**），激活 `register_sql_and_plan_in_exec_for_top_sql()` |
| `crates/executor/src/select.rs` `reset_context_of_stmt` / `set_option_for_top_sql` & `prepared.rs` `PrepareExec` | `select.go:1062, 1313`, `prepared.go:135` | `set_option_for_top_sql` 绑定 `o::RPCInterceptor`；`reset_context_of_stmt`（EXECUTE）与 `PrepareExec` 调 `attach_and_register_sql_info` |
| `crates/sessiontxn/src/isolation/base.rs` | `sessiontxn/isolation/base.go:486, 585` | `set_options_on_txn_active` / 快照初始化透传 `o::RPCInterceptor` |

---

## 6. `reporter`（数据模型、PubSub 服务端流、SingleTarget 客户端与指标）

### 6.1 数据模型与 Top-N 淘汰（`datamodel.rs` 43 函数，L1）

- **时间序列容器**：`collecting` 以 `encode_key(sql_digest, plan_digest)` 为键维护 `record`，每个 `record` 内按 `timestamp_sec` 索引 `ts_items`（初始容量 `min(report_interval / precision + 1, 1000)`，`maxTsItemsCapacity = 1000`）。
- **两阶段 Top-N 过滤（与 Go `reporter.go:210-258` 一致）**：
  1. **每秒 CPU Top-N**（`process_cpu_time_data`）：按 `cpu_time_ms` 降序 `select_nth_unstable` 取前 `K = MaxStatementCount`（默认 100）；其余标记到 `evicted[timestamp]` 并将 CPU 汇总到 `keyOthers = ""` 桶（`append_others_cpu_time` 按 `datamodel.go:500` 跳过 `0ms`）。
  2. **每上报周期网络字节补偿 + `stmtstats` 合并**（`process_stmt_stats_data`）：对每个缓冲秒计算 `net_in + net_out` 的第 `K` 大值 `kth_network_bytes`；保留 `net_bytes > kth_network_bytes || !has_evicted(ts, sql_digest, plan_digest)` 的条目，其余合并进 `others` 桶。同秒若收到多份 `stmtstats` 快照，按 `StatementStatsMap::merge` 合并而非覆盖（防时钟抖动丢统计）。
  3. **空计划归并顺序（`get_report_records`，`datamodel.go:556-570`）**：**先从 `c.records` 取出并删除 `keyOthers`**，再调用 `remove_invalid_plan_record()`（避免空 digest 的 `others` 桶与空计划记录碰撞），若同一 `sql_digest` 恰好有 2 条记录且其一 `plan_digest` 为空则合入有效计划并删空计划；最后将 `others` 追加在结果末尾。
- **元数据表（`normalized_sql_map` / `normalized_plan_map`）**：
  - 双缓冲表 + `AtomicI64` 长度计数，每次上报周期整体 `take()` 替换新表，并在 `report_worker` 等待 **100ms** 宽限期再转 proto（对齐 Go `reporter.go:319`）。
  - 容量上限为 `GlobalState.MaxCollect`（默认 `5000`），超限递增 `tidb_topsql_ignored_total{type="ignore_exceed_sql"|"ignore_exceed_plan"}` 并丢弃。
  - **文本上限与编码**：
    - `normalizedSQL`：`len > 4096` 时按 UTF-8 `floor_char_boundary(4096)` 截断（ASCII 与 Go `[:4096]` 逐字节一致；Go 按原始字节切片可能切碎多字节 UTF-8，而 `rust-protobuf 2.8` 的 `String` 字段要求合法 UTF-8。因该差异在线协议面上可见，在 `T-4` 同时登记为 `docs/testing/rulings.toml` 协议面裁决并由负责人审批，同步记入 `docs/compatibility.md`）。
    - `normalizedPlan`：若 `len(binary_normalized_plan) > 2048`（`MaxBinaryPlanSize`），置 `encoded_normalized_plan = plancodec::compress(binary)`（snappy + base64）；否则调用 `plancodec::decode_normalized_plan(binary)` 并将返回的 `Vec<u8>` 转为 UTF-8 `String` 填入 `normalized_plan`。

### 6.2 `RemoteTopSQLReporter` 后台任务（`reporter.rs` 20 函数，L1）

- 三个有界 channel：`collect_cpu_time_ch`（cap 2）、`collect_stmt_stats_ch`（cap 2）、`report_collected_data_ch`（cap 1）；满时非阻塞丢弃并递增对应 `tidb_topsql_ignored_total` 指标（绝不反压执行热路径）。
- `collect_worker` 按 `ReportIntervalSeconds`（默认 60s，支持动态变更重置 timer）触发打包；`report_worker` 对每个注册 `DataSink` 以 `deadline = now + 40s`（`reportTimeout`）投递 `Arc<ReportData>`；关闭时调 `on_reporter_closing()`（`reporter.go:369`）。

### 6.3 Status 端口 gRPC `/tipb.TopSQLPubSub/Subscribe`（`pubsub.rs` 10 函数 + `tidb-server-bin/src/rpc.rs`）

- **复用现有 HTTP/2 gRPC 基础设施**：在 `crates/server-bin/src/rpc.rs` 注册 `TOPSQL_PUBSUB_SUBSCRIBE = "/tipb.TopSQLPubSub/Subscribe"`，同步更新 `matches!`（L241）、`unknown_method`（L344 加入 `"tipb.TopSQLPubSub"`）与顶部注释（L27–29），直接复用 `hyper` HTTP/2 + `Body::stream(rx)` 服务端流模式（自动继承 status 端口的 cluster TLS 与 CN 校验，以及 `status.rs:1158-1163` 的 EOF `grpc-status: 0` trailer）。
- **请求解析与 `tipb 5f9928e` 兼容**：
  - 使用 `protobuf::Message::parse_from_bytes::<tipb::TopSqlSubRequest>`（`rust-protobuf 2.8`，非 `prost`）解码帧；
  - 严格对齐 Go v8.5.8（`pkg/util/topsql/reporter/pubsub.go:48`，其 vendored `go-tipb` 中 `TopSQLSubRequest` 为空消息）：解码并忽略 `collectors` 字段（含 `COLLECTOR_TYPE_TOPRU`），照常推送 Top SQL 流，不引入与 v8.5.8 不同的 `UNIMPLEMENTED` 拒绝行为；
  - `tipb::TopSqlRecord`、`tipb::SqlMeta`、`tipb::PlanMeta` 各自的 field 4（`keyspace_name`）均保持空（遵守 N11 API v1-only），与 Go v8.5.8 / `ng-monitoring` 线协议 100% 兼容。
- **发送顺序、40s 超时与断开清理**：
  - 按 Go `pubsub.go:155-274` 顺序推流：`DataRecords` → `SQLMetas` → `PlanMetas`，逐条 `encode_grpc_frame` 写入 `mpsc::Sender`；
  - 套 `tokio::time::timeout_at(deadline, ...)`（40s），超时或客户端断开（`tx.is_closed()` / `send().await.is_err()`）立即终止流；
  - 通过 **RAII Drop Guard** 确保无论正常退出、超时、客户端断开还是 server 关闭，均确定执行 `DataSinkRegisterer::deregister(ds)`，绝不泄漏 sink。

### 6.4 遗留推模式 `SingleTargetDataSink`（`single_target.go` 14 函数）

- 对应配置项 `[top-sql] receiver-address`（默认 `""`），每 1s 轮询配置值变化自动 `register`/`deregister`；**显式处理地址变更 `A -> B`（均非空）**：关闭旧连接并在下次发送重连到 `B`（不漏切换）。
- 复用 `hyper` HTTP/2 明文客户端（与 Go `insecure.NewCredentials()` 一致）：
  - 配置 HTTP/2 `initial_stream_window_size` / `initial_connection_window_size`（大窗口对齐 Go `1 << 30` 配置语义，避免 `hyper` 默认 64 KiB 限制高吞吐上报）；
  - `dialTimeout = 5s`，指数退避 `100ms..=3s`；
  - 并发发起三条客户端流式 RPC（`content-type: application/grpc`、`te: trailers`、校验响应 `grpc-status` trailer 与 trailers-only header、解码 `EmptyResponse`）：
    - `/tipb.TopSQLAgent/ReportSQLMeta`
    - `/tipb.TopSQLAgent/ReportPlanMeta`
    - `/tipb.TopSQLAgent/ReportTopSQLRecords`
  - **遵循负责人锚定规则（`go-bug-kept`）**：Go `single_target.go:199` 使用仅带 40s deadline 的 `context.WithDeadline(context.Background(), task.deadline)`（不随 `ds.ctx` 取消，有界于 40s 非致命缺陷）以及 `single_target.go:342` 在 `conn.Close()` 返回 `nil` 时仍记录 WARN 日志（仅日志缺陷，参照 `#1269`）；两者均**非致命缺陷**，按 Go v8.5.8 原样移植并登记为 `go-bug-kept`（在 `T-4` 可按需补建 `upstream-pitfall` issue 留档，不私自修复）。

### 6.5 Prometheus 指标（`tidb-metrics` + `reporter/metrics.rs`，2 函数，L1）

与 Go `pkg/metrics/topsql.go` 与 `pkg/util/topsql/reporter/metrics/metrics.go` 逐字一致：

| 指标名 | 类型 | 标签与桶 |
|---|---|---|
| `tidb_topsql_ignored_total` | CounterVec | `type` ∈ `{"ignore_exceed_sql", "ignore_exceed_plan", "ignore_collect_channel_full", "ignore_collect_stmt_channel_full", "ignore_report_channel_full"}` |
| `tidb_topsql_report_duration_seconds` | HistogramVec | `type` ∈ `{"all", "record", "sql", "plan"}`, `result` ∈ `{"ok", "error"}`; `exponential_buckets(0.001, 2.0, 24)` |
| `tidb_topsql_report_data_total` | HistogramVec | `type` ∈ `{"record", "sql", "plan"}`; `exponential_buckets(1.0, 2.0, 20)` |

---

## 7. 对外契约核对摘要（CLAUDE.md 必查项）

1. **etcd keys / lease 顺序**：不新增或变更 etcd key。沿用 `tidb-domain` 现有 `/topology/tidb/<ip>:<listening_port>/{info,ttl}` 注册（`status_port` 供 `ng-monitoring` 自动发现）及 `tidb_enable_top_sql` 的 `global_config_name = "enable_resource_metering"`。
2. **HTTP / gRPC 路由**：
   - Status 端口新增 gRPC 服务端流 `/tipb.TopSQLPubSub/Subscribe`（沿用现有 HTTP/2 + cluster TLS CN 校验）；
   - 客户端可选出向 gRPC（仅当 `[top-sql] receiver-address` 非空）：`/tipb.TopSQLAgent/{ReportSQLMeta,ReportPlanMeta,ReportTopSQLRecords}`（明文 HTTP/2，同 Go）。
3. **线协议 / 日志与错误格式**：
   - `tipb.TopSQLSubResponse` / `TopSQLRecord` / `TopSQLRecordItem` / `SQLMeta` / `PlanMeta` 严格符合 `topsql_agent.proto`（`TopSQLRecord`/`SQLMeta`/`PlanMeta` 的 `keyspace_name` 字段为空，UTF-8 `floor_char_boundary(4096)` 截断差异登记于 `docs/testing/rulings.toml`，`plan > 2048` 走 snappy+base64 `encoded_normalized_plan`）；
   - 慢日志 `# Tidb_cpu_time:` 与 `STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME` 在 Top SQL 关闭时为 0/不写出，开启时输出真实窗口分摊值；`datasink` 超限报错文本与 Go 一致（`"too many datasinks"`）。
4. **资源阈值（内存、时间、并发）**：
   - `MaxSQLTextSize = 4 KiB`、`MaxBinaryPlanSize = 2 KiB`、`maxStmtStatsSize = 1_000_000`、`maxDataSinks = 10`、`maxTsItemsCapacity = 1000`、`DefTiDBTopSQLMaxTimeSeriesCount = 100`（`1..=5000`）、`DefTiDBTopSQLMaxMetaCount = 5000`（`1..=10000`）、`DefTiDBTopSQLReportIntervalSeconds = 60`、`reportTimeout = 40s`、`collectChanBufferSize = 2`、`100ms` 元数据写宽限、运行期窗口 `10ms`。
5. **Prometheus 指标名称与标签**：3 个指标名、标签值、指数桶与 Go v8.5.8 逐字一致（§6.5）。
6. **混合集群元数据与系统变量**：`tidb_enable_top_sql`、`tidb_top_sql_max_time_series_count`、`tidb_top_sql_max_meta_count` 已在 `D14.2` 接入跨节点同步；新增 `tidb-rs` 独有 GLOBAL 动态系统变量 `tidb_top_sql_sample_rate`（手写 overlay 注册，不改 `sysvar_data.rs`，持久化在 `mysql.global_variables` 并经 `SysVarCache` 同步，Go 节点自动忽略未知变量名，仅可在 `tidb-rs` 节点执行 `SET GLOBAL`，写入 `docs/testing/rulings.toml` 与 `docs/compatibility.md`，并注明 `< 100` 时 Top SQL 统计为外推估算值）。

---

## 8. 切片实施计划与验证方案

每个切片严格控制在 ≤ ~900 非测试 Rust 行，依赖严格单向（无循环、无未定义前置类型），且 `main` 上**不存在任何不一致中间态**：

| 切片 | 仓库 / 改动范围 | 预估非测试行数 | 覆盖 Go 函数 / 消桩 | 必须验证项 |
|---|---|---:|---|---|
| **T-0** | 独立 `dulao5/client-rust` PR + `tidb-rs` rev bump | ~60 行 | `KvExecCounter` 底层地址回调（`Snapshot`/`Transaction` + `CopSender::send_with_stale_read`，**放在每次重试尝试之前**） | `client-rust` mock store 单测验证 `Get`/`BatchGet`/`Scan`/`Coprocessor`（含失败/重试尝试）均在每次 RPC 尝试发起前上报 `store_address`，`None` 时零分配 |
| **T-1** | `tidb-runtime`（`topsql_cpu.rs` + `slice.rs` + `pool.rs` `on_thread_park` + `blocking.rs`）+ `tidb-metrics`（`topsql.rs`） | ~480 行 | N9 D3 窗口分摊核心 + `BlockingPool` 传播 + 3 个 Prometheus 指标 | `tidb-runtime` 单元测试（关闭态零时钟读、多线程 10ms 分摊、子任务继承、`BlockingPool`、`credit_current_stmt_tail_and_seal` 零系统调用与封存防重、`on_thread_park` 与线程退出刷出）；重跑 `cargo bench -p tidb-runtime --bench cpu_accounting` 与 `poc-session` `prepared_point_select_allocs_per_stmt_guardrail` |
| **T-2** | `tidb-kv`（`KvExecCounterHook`）+ `tidb-sessionctx`（`stmtctx` & `distsql_ctx` 字段）+ `tidb-observe::topsql::stmtstats` + `tidb-store`（`distsql/mod.rs`、`copr`、`driver/txn/{snapshot,txn_driver}.rs`） | ~650 行 | `stmtstats/` **30/30** 函数 | `tidb-observe` 单元测试（对照 Go `stmtstats_test.go` / `aggregator_test.go` / `kv_exec_count_test.go`：1s 聚合、关闭态泄放、`maxStmtStatsSize` 上限、按 store 去重计数）；`tidb-store` mock store 集成测试覆盖 Coprocessor（含重试）、PointGet、BatchPointGet、Scan 及 `KVSnapshot` 切 tag 重建保留 observer |
| **T-3** | `tidb-observe::topsql::collector`（公共类型 `SqlCpuTimeRecord`/`Collector`/`ProcessCPUTimeUpdater`）+ `tidb-observe::topsql::reporter`（`datamodel`、`datasink`、`reporter`、`metrics`） | ~850 行 | `reporter/` **67/91** + `metrics` **2/2** | `tidb-observe` 单元测试（对照 Go `datamodel_test.go` / `datasink_test.go` / `reporter_test.go`：Top-N CPU 与网络字节补偿、`get_report_records` 先移 `others` 再 `remove_invalid_plan_record`、保留 `0ms` 条目、`MaxCollect` 超限指标、4KiB UTF-8 截断、2KiB 大计划 snappy+base64 压缩、`DataSink` 注册/注销唯一控制 `TopSQLEnabled()` 与 10 sink 上限） |
| **T-4** | `tidb-observe::topsql::{mod, collector, pubsub, single_target}` + `tidb-sessionctx`（`TopSQLSampleRate` + 手写 overlay GLOBAL 动态 `tidb_top_sql_sample_rate` 及 `SysVarCache` 同步）+ `docs/testing/rulings.toml`（登记 `tidb_top_sql_sample_rate` `R110`，PR 打 **`rs-native-opt`** label；`SQLMeta.normalized_sql` 4 KiB 原始字节切片通过 `SqlMetaItem` 线编码与 Go 逐字节一致，无需裁决） | ~720 行 | `topsql.go` **13/13** + `collector/cpu.go` **15/15** + `pubsub` **10** + `single_target` **14**（Top SQL 库侧 **151/151 全部收敛**；`single_target.go:199,342` 按 `go-bug-kept` 保留） | `create_sql_stats` + `sqlStats.tune()` 全分支单测（空 plan 不占 `s.plans` 槽、0/1/多 plan、保留 0ms）；内存 HTTP/2 `PubSub` 推流 / 40s 超时 / 断流 RAII `Deregister` / 忽略 `collectors` 字段对齐 v8.5.8；`SingleTargetDataSink` mock receiver 并发 3 流上报 + `A -> B` 切地址 + `grpc-status` 错误处理；`govec sysvar` 与 `check_rulings.py` 保持 100% 绿 |
| **T-5** | `tidb-executor` + `tidb-session` + `tidb-server` + `tidb-server-bin`（`rpc.rs`, `main.rs`）+ **移除 `O-2` 临时开关镜像 & 清零 `AVG_TIDB_CPU_TIME` `D14.3` 桩** + `docs/compatibility.md` | ~680 行 | 全链路接线与原子切换；`D14.3` `AVG_TIDB_CPU_TIME` 桩清零 | 1. 单元/集成测试：完整生命周期（`SQLMeta`、`PlanMeta`、`TopSQLRecord`、`Tidb_cpu_time`、`AVG_TIDB_CPU_TIME`、中途开启 Top SQL 惰性注册、采样率 0%/50%/100% 快照权重外推、OFF 态 `prepared_point_select_allocs_per_stmt_guardrail` 零回归）；<br>2. **实机混合集群 Strict E2E**（独立 `tiup playground v8.5.8` + patched TiKV，含真实 `ng-monitoring` 或独立 gRPC 订阅客户端，对比 Go v8.5.8 与 `tidb-rs` 的 `TopSQLSubResponse` 流、`SQLMeta`/`PlanMeta` 解码、`stmt_kv_exec_count`、`Tidb_cpu_time`、`AVG_TIDB_CPU_TIME`、`SingleTargetDataSink`）；<br>3. 真实 TiKV 集群 sysbench 性能复测（`Steal` 与 `NoSteal`，验证关闭态 ≤ 1%、100% 开启态再增 ≤ 1%，兑现 N9 §6.1b / §9 验收预算） |

> **收口里程碑**：`T-0`–`T-5` 完成后，Top SQL 部分 151/151 函数全部闭环、TiDB Dashboard / `ng-monitoring` 完整可用，随后继续编写并实施 Part 2（`stmtsummary/v2`）与 Part 3（`TRACE` / `TARGET='debug'`），最终关闭 `D14.3`。

---

## 9. 决策清单与确认状态

| # | 议题 | 结论 / 建议方案 | 状态 |
|---|---|---|---|
| **Q1** | **`#122`**：当 `top_sql_enabled() && tidb_top_sql_sample_rate < 100` 时，`Tidb_cpu_time`（慢日志 / `STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME` / `PROCESSLIST`）是否仍全量计算？ | **选方案 1**：Top SQL 开启时始终全量计算每条语句的 `Tidb_cpu_time`（100% 窗口分摊上界已测 ≤ 0.66%，尾段折算 0 系统调用）；`tidb_top_sql_sample_rate` 仅作用于 Top SQL 聚合与外推上报。明确替换 `#116` 中“Statement-level fields appear only for sampled executions”一条。 | **负责人已决（2026-12-20，选 1，dm `661b76ea` `msg=41adf777`，`#122` 已关）** |
| **Q2** | `tidb_top_sql_sample_rate` 的表面形式、混部行为与治理登记（§4.2） | 严格按 `#116` 实现为 **`ScopeGlobal` 动态系统变量**（`TypeFloat` `0.0..=100.0`，默认 `100.0`，通过手写 overlay 注册、不改 `sysvar_data.rs`），由 `SET GLOBAL` 设置并持久化在 `mysql.global_variables`，所有 `tidb-rs` 节点经 `SysVarCache` 同步（不设单节点 config / `POST /settings` 通道）；混部下 Go 节点忽略未知变量名，仅可在 `tidb-rs` 节点执行 `SET GLOBAL`。实现切片 PR（`T-4`）须打 **`rs-native-opt`** label，并在 `docs/testing/rulings.toml`（引用 `N9` / `#116` 批准）及 `docs/compatibility.md`（注明 `< 100` 为外推估算值）登记。 | **Maya 已更正并确认（2026-12-20，与 Lucky 对齐 `#116`）** |
| **Q3** | `TopSQLEnabled()` 开关控制权（§4.1） | 严格回归 Go `datasink.go:88/104`（仅由 `DataSinkRegisterer` 注册/注销驱动），在 `T-5` 随 `tidb-server-bin` 上线原子移除 `D14.2 O-2` 的 `sync_readonly_memory_globals` 临时镜像及 `AVG_TIDB_CPU_TIME` 桩。 | **Maya / Lucky 均已同意（2026-12-20）** |
| **Q4** | 遗留推模式 `SingleTargetDataSink`（`[top-sql] receiver-address`，14 函数）是否一并移植？ | **一并移植（T-4）**：Go v8.5.8 已有组件，复用 `hyper` HTTP/2 客户端约 200 行，使 `pkg/util/topsql` 151/151 全量收敛；`single_target.go:199,342` 两个非致命 Go 缺陷按 `go-bug-kept` 保留。 | **Maya / Lucky 均已同意（2026-12-20）** |
