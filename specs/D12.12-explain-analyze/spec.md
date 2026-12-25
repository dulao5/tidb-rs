# D12.12 EXPLAIN ANALYZE（新栈）：spec

状态：待评审（2026-12-07；只写 spec，无实现代码）。负责人 2026-12-07 同意开工，与 TiFlash / MPP 第 0、1 步并行（ROADMAP §7.1，PR #857）。跟踪：#561。基线：Go TiDB v8.5.8（`8b857efa2`），client-go `v2.0.8-0.20260803075849-c3b50791b9fb`，client-rust fork rev `b999e068`（`Cargo.toml:217`）。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)（第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 3 边界桩、8 defer 顺序、11 生产调用方、13 原型冻结）、[D14.0 spec](../D14.0-execdetails/spec.md)（执行统计数据结构）、[D07.2 spec](../D07.2-copr/spec.md) §6.3（coprocessor 客户端没做的统计）、[D07.4 spec](../D07.4-copr-cache/spec.md)、[N9 spec](../exceptions/N9-observability/spec.md) §1.4、§3.4（EXPLAIN ANALYZE 由哪些记录派生）、[N3-A1 spec](../exceptions/N3-A1-concurrency-memory/spec.md) §3.5（内存数值不对照）、[VS2 计划](../VS2-sysbench-readonly/plan.md) §1.2。任务表：[tasks.md](tasks.md)。

本 spec 的部分编号用 EA1–EA5（EXPLAIN ANALYZE 的第 1–5 部分），不用调研报告里的 A1–A4、B1，避免与例外 spec 的 A1（内存记账）、A3（缓存）、A4（JSON）混淆。对应关系见文末。

---

## 0. 结论先行

1. 数据这一侧大部分已经移植：`RuntimeStatsColl` 与各种 `RuntimeStats`（D14.0）、cop 任务的统计（D07.2 / D07.3）、每个算子 `exec::next` 的时间 / 行数 / 循环次数、算子自己的统计（IndexLookUp、HashAgg、HashJoin v1、IndexJoin、IndexHashJoin、Projection）、按 plan id 挂的内存 tracker。缺的是三样：**语句本身**（执行子计划后再输出带运行时列的行）、**client-rust 拿不到的 KV 客户端统计**（`rpc_info`、按类型的 backoff、点查的快照统计），以及**路由**（原型的预检查现在拒绝 `EXPLAIN ANALYZE`）。
2. 分五个部分：EA1 语句与输出（先做）；EA2 cop 请求的 RPC 与 backoff 统计、EA3 点查 / 批量点查的快照统计（两者都要改 client-rust fork，之后做）；EA4 对照工具（新代码，不是移植）；EA5 路由与算子核对（在 EA1、EA4 之后）。
3. 输出中每次运行都会变的值（所有时间）不比较；算子树、`id`、`estRows`、`task`、`access object`、`operator info`、列元数据逐字节比较；`execution info` 比较键的集合与结构，计数类的值在 Go 自身多次运行稳定时逐值比较（§5）。
4. 负责人已定（§9.1）：输出 `RU:0.00`；EA1 先于 EA2 / EA3 上线，缺的字段登记临时裁定。

## 1. 目标与范围

### 1.1 目标

`EXPLAIN ANALYZE <SELECT>`（`FORMAT` 为 `row` / 默认、`brief`、`verbose`、`tidb_json`、`dot`、`plan_cache`）在 `--new-stack=strict` 下由新栈执行，输出与 Go v8.5.8 的差别只有：每次运行都会变的值，以及 §9.1 由负责人裁定的字段。#561 的清单：每个算子的 actual time / loops / rows、memory / disk；每个 TableReader / IndexReader / IndexLookUp 的 `cop_task`（num、max / min / avg / p95、tot_proc / tot_wait）、`scan_detail`、`time_detail`；`rpc_info`（num_rpc、total_time）与按类型的 backoff；点查；agg、sort。

"region / store 分布"：v8.5.8 只对 TiFlash 输出（`TiFlashScanContext.String`，`pkg/util/execdetails/execdetails.go:1148` 一带）；TiKV 的 cop 统计不输出 region / store 分布（`selectResultRuntimeStats.String`，`pkg/distsql/select_result.go:1057-1140`；`CopRuntimeStats.String`，`execdetails.go:936-997`）。最接近的是 `rpc_info` 与 cop 任务数，所以本 spec 不另做这一项。

### 1.2 不在本 spec（边界桩或其他切片）

| 内容 | Go 位置 | 处理 |
|---|---|---|
| DML 的 EXPLAIN ANALYZE（`getAnalyzeExecToExecutedNoDelay`、`IsExplainAnalyzeDML`） | `pkg/executor/explain.go:163-169`、`pkg/executor/adapter.go:875-886` | 写路径，X；路由只放开 `EXPLAIN ANALYZE <SELECT>`，DML 仍由原型答 1235 |
| `FORMAT='true_card_cost'` 的代价校准分支 | `pkg/planner/core/common_plans.go:931-968` | `blocked`，归 `VS-Explain-Misc` |
| 内存调试模式（`tidb_memory_debug_mode_min_heap_inuse` 与 `tidb_memory_debug_mode_alarm_ratio` 都不为 0） | `explain.go:108-124`、`:182-319`（`memoryDebugModeHandler`、`getHeapProfile`），`common_plans.go:976-982`、`:1000-1006`（"(Total: …)" 与 JSON 的 `totalMemoryConsumed`） | 两个变量都不为 0 时返回 `blocked`（Go runtime 的堆统计与 GC，没有对应物）；为 0 时（默认）照 Go |
| `FORMAT='binary'` | `common_plans.go:993-997` | 不带 ANALYZE 时已是 `blocked`（D10.9），带 ANALYZE 时相同 |
| `FORMAT='hint'` | `common_plans.go:988-992` | 见 [D14.2 spec](../D14.2-stmtsummary/spec.md) §6（#878）：不带/带 `ANALYZE` 均已解除边界（`ANALYZE` 先执行子计划，再输出单行单列 `hint`） |
| `EXPLAIN FOR CONNECTION` | `planbuilder.go:5859` 起 | `VS-Explain-Misc` |
| `FORMAT='cost_trace'`（带不带 ANALYZE 都一样） | `planbuilder.go:5894-5900` 打开优化器 trace | 已有的边界桩：优化器 trace 未移植（`optimizer.rs`，blocked-by:D02.2；点查的快速计划 `point_get_plan.rs`，blocked-by:D10.9）。govec 有 10 条 `cost_trace` 的 analyze 记录（ANALYZE 下唯一多一列 `costFormula` 的格式），Rust 回放按块计数并钉住 |
| TiFlash / MPP 的执行摘要 | `execdetails.go` TiFlash 部分 | DEF.MPP（ROADMAP §7.1） |
| 预处理语句中的 `EXPLAIN` | — | 路由器本来就不接受（`precheck.rs:10-11`），不变 |

## 2. Go 的调用流程（v8.5.8）

| 步骤 | Go 位置 | 说明 |
|---|---|---|
| 每条语句建统计集合 | `pkg/executor/select.go:1222-1229` `ResetContextOfStmt` | 实例配置 `tidb_enable_collect_execution_info`（默认 ON）为真时 `sc.RuntimeStatsColl = NewRuntimeStatsColl(reuseObj)`；所以 Go 中几乎每条语句都有集合，不只是 EXPLAIN ANALYZE。同一函数 `:1074-1080` 设 `InExplainStmt`、`InExplainAnalyzeStmt`、`IgnoreExplainIDSuffix`（brief） |
| 计划 | `pkg/planner/core/planbuilder.go:5884-5909` `buildExplain` → `:5839-5855` `buildExplainPlan` | `true_card_cost` 不带 ANALYZE 报错；`prepareSchema`（`common_plans.go:874-923`）：ANALYZE 时 row / brief / plan_cache 为 9 列 `id, estRows, actRows, task, access object, execution info, operator info, memory, disk`，verbose 加 `estCost` |
| 构建执行器 | `pkg/executor/builder.go:1342-1356` `buildExplain` | ANALYZE 且集合为 nil 时新建一个；**总是**构建子执行器 `analyzeExec = b.build(v.TargetPlan)`（不带 ANALYZE 时也构建，为了分区裁剪） |
| 算子的基本统计 | `pkg/executor/internal/exec/executor.go:237-241`（`newExecutorStats`：集合非 nil 且 id > 0 时取 `GetBasicRuntimeStats(id)`）、`:437-447`（`exec.Next` 外层 `defer RuntimeStats().Record(time.Since(start), req.NumRows())`） | 每个根算子的 `time:…, loops:…` 与 actRows |
| `ExplainExec` | `pkg/executor/explain.go:43-51`（结构）、`Open` `:54-59`（只在 ANALYZE 时打开子执行器）、`Close` `:62-69`（只在打开过但没执行时关闭子执行器）、`Next` `:72-94`（第一次调用时 `generateExplainInfo`，之后按 chunk 吐行） | |
| 执行子计划 | `explain.go:96-144` `executeAnalyzeExec` | `:98-107` defer 关闭子执行器，两个错误都在时拼成 `err + ", " + err1`；`:108-124` 内存调试模式；`:126` `executed = true`；`:127-133` 循环 `exec.Next` 直到 0 行；`:135-142` 把 `ctx` 中的 `RUDetails` 包成 `RURuntimeStats` 注册到 `TargetPlan.ID()`。**顺序**：RU 的注册在 defer 的 `Close` 之前，而 TableReader、IndexLookUp、HashAgg、PointGet 等都在 `Close` 中注册自己的统计，所以根算子一行里 `RU:` 紧跟在 `time:…, loops:…` 之后（2026-12-07 在 Go v8.5.8 playground 上看到：`time:423.1µs, loops:2, RU:0.50`；点查 `time:…, loops:2, RU:0.49, Get:{num_rpc:1, …}`） |
| RU 的来源 | `pkg/server/conn.go:2114`、`conn_stmt.go:238`、`pkg/session/session.go:1801` 总是放一个 `RUDetails`；client-go `internal/client/client_interceptor.go:197-250` 在资源管控拦截器中 `detail.Update(consumption, …)`；拦截器在 `pkg/domain/runaway.go:50` 设置 | Go 的根算子一行总带 `RU:%.2f`（`execdetails.go:2087-2095`） |
| 输出 | `explain.go:146-156` `generateExplainInfo` → `common_plans.go:926-1016` `RenderResult` → `:1018-1035` `explainFlatPlanInRowFormat` → `:1072-1083` `explainFlatOpInRowFormat` → `:1141-1171` `prepareOperatorInfo`（JSON：`:1037-1070`、`:1173-1192`） | 渲染在子计划执行**之后** |
| 运行时列 | `common_plans.go:1085-1114` `getRuntimeInfoStr`、`:1116-1137` `getRuntimeInfo` | 集合中有根统计时 actRows = 根统计行数、`execution info` = `RootRuntimeStats.String()`；有 cop 统计时追加 `", "` + `CopRuntimeStats.String()` 并用 cop 行数覆盖 actRows；两者都没有时 actRows 为 `"0"`、`execution info` 为空；`memory` / `disk` = 语句 tracker 树中 label 等于 plan id 的节点的 `MaxConsumed`（`FormatBytes`），找不到为 `N/A` |

各部分统计的来源：

| 统计 | Go 类型 / 输出 | 注册位置 |
|---|---|---|
| TableReader、IndexReader、IndexLookUp 的两侧 | `selectResultRuntimeStats`（`pkg/distsql/select_result.go:964-1156`；`String` `:1057-1140`：`cop_task: {num, max, min, avg, p95, max_proc_keys, p95_proc_keys, tot_proc, tot_wait, copr_cache_hit_ratio \| copr_cache: disabled, build_task_duration, max_distsql_concurrency, max_extra_concurrency, store_batch_num…}`，然后 `rpc_info:{…}`、`backoff{…}`） | `selectResult.close` `:759`，注册到 `rootPlanID`；每个响应 `updateCopRuntimeStats` `:623-701` → `RecordCopStats` / `RecordOneCopTask` 记到 cop 算子 |
| cop 算子 | `CopRuntimeStats.String`（`execdetails.go:936-997`：`tikv_task:{time, loops}` 或 `{proc max, min, avg, p80, p95, iters, tasks}`，然后 client-go `ScanDetail.String`、`TimeDetail.String`） | TiKV 回传的 `ExecutorExecutionSummary`（`table_reader.go:260-263`、`distsql.go:390`、`:817`、`builder_utils.go:70` 在集合非 nil 时打开 `CollectExecutionSummaries`） |
| cop 请求的 TiKV 时间 / 扫描 | `pkg/store/copr/coprocessor.go:1336-1337`（`RecordTimeStat`、`RecordScanStat`）、`:1949-1999`（`handleCollectExecutionInfo`、`collectCopRuntimeStats`） | |
| RPC 次数与时间、backoff | `coprocessor.go:1369-1371`（`kvclient.Stats = NewRegionRequestRuntimeStats()`）、`:2001-2022` `collectKVClientRuntimeStats`（`ReqStats`、`bo.GetBackoffTimes()` / `GetBackoffSleepMS()`）、`:2024-2032` `collectUnconsumedCopRuntimeStats`；client-go `internal/locate/region_request.go:129-302`（`RegionRequestRuntimeStats`、`RequestErrorStats`，`String` `:215-259`），记录点 `:1128-1129`、`:1275-1276` | 输出 `rpc_info:{Cop:{num_rpc:N, total_time:D}, rpc_errors:{…}}`、`backoff{regionMiss: D, …}` |
| IndexLookUp | `IndexLookUpRunTimeStats`（`pkg/executor/distsql.go:1969-2000`） | `distsql.go:1207` |
| PointGet / BatchPointGet | `runtimeStatsWithSnapshot`（`pkg/executor/point_get.go:820-860`）包 client-go `txnsnapshot.SnapshotRuntimeStats`（`txnkv/txnsnapshot/snapshot.go:1274-1382`，`String` `:1334-1368`：`Get:{num_rpc, total_time}` / `BatchGet:{…}`、`<类型>_backoff:{num, total_time}`、`time_detail`、`resolve_lock_time`、`scan_detail`） | `point_get.go:263`、`batch_point_get.go:185` |
| HashAgg | `HashAggRuntimeStats`（`aggregate/agg_util.go:191`） | `agg_hash_executor.go:166` |
| HashJoin v1 | `hashJoinRuntimeStats`（`join/hash_join_base.go:413`） | `hash_join_v1.go:172` |
| IndexJoin / IndexHashJoin | `indexLookUpJoinRuntimeStats`（`join/index_lookup_join.go:858`） | `index_lookup_join.go:830`、`index_lookup_hash_join.go:345` |
| Projection | `RuntimeStatsWithConcurrencyInfo` | `projection.go:354` |
| Sort、TopN、StreamAgg、MergeJoin、Selection、Limit | 只有基本统计；memory / disk 来自 tracker | — |
| 根算子 | `RURuntimeStats` | `explain.go:140` |

（`pkg/executor` 下 `RegisterStats(` 的全部调用点已逐个核对，其余属于 DML、外键、IndexMerge、Apply、Shuffle、Expand、memtable，不在新栈当前能执行的范围。）

## 3. 现状（`main` `6ac94628`）

| 项 | 状态 | 位置 |
|---|---|---|
| `execdetails.go`（BasicRuntimeStats、RootRuntimeStats、RuntimeStatsColl、CopRuntimeStats、Percentile、FormatDuration、RURuntimeStats 等），client-go `ScanDetail` / `TimeDetail` / `RUDetails` 的 `String` / `Merge` | 已移植（D14.0） | `crates/execdetails/src/execdetails.rs`、`clientgo.rs` |
| 每条语句建集合 | 已移植 | `crates/executor/src/select.rs:884-889`；集合在 `StatementContext.runtime_stats_coll`（`crates/sessionctx/src/stmtctx.rs:455`） |
| `exec::next` 记时间 / 行数 / 循环 | 已移植 | `crates/executor/src/internal/exec/executor.rs` |
| cop 请求的统计（`record_time_stat` / `record_scan_stat`、`collectCopRuntimeStats`、`selectResultRuntimeStats`） | 已移植，**`rpc_info` 与 backoff 除外** | `crates/store/src/copr/coprocessor.rs:2038-2039`、`:2842`；`crates/store/src/distsql/select_result.rs:1280`、`:1403`（`req_stat` 按 D07.2 §6.3 第 4 条省略） |
| `collectKVClientRuntimeStats` | 部分：只有 `callee_address` | `coprocessor.rs:2885` |
| `collectUnconsumedCopRuntimeStats` | 空函数体 | `coprocessor.rs:2898` |
| `Backoffer.GetBackoffTimes` / `GetBackoffSleepMS` | 返回空 map（L3） | `crates/store/src/driver/backoff.rs:140-171` |
| 算子自己的统计与注册：IndexLookUp、HashAgg、HashJoin v1、IndexJoin、IndexHashJoin、Projection、PointGet、BatchPointGet | 已移植 | 各执行器 |
| 点查快照统计 | 缺：`glue::SnapshotRuntimeStats` 是空的替身，`String()` 为空 | `crates/executor/src/glue.rs:280-307` |
| tracker 查找与格式 | 已移植 | `crates/memory/src/tracker.rs:728`（`max_consumed`）、`:747`（`search_tracker_without_lock`）、`:811`（`format_bytes`） |
| `Explain.prepare_schema` 的运行时列 | 已移植 | `crates/planner/src/core/common_plans.rs:521` |
| `render_result` / `prepare_operator_info(_for_json_format)` 的 ANALYZE 分支、`getRuntimeInfo(Str)` | 缺：`blocked("D12.12", …)` | `common_plans.rs:675`、`:878`、`:914` |
| `buildExplain` / `ExplainExec` 的 ANALYZE 路径 | 缺：ANALYZE 时 `build_explain` 返回渲染的错误；行在构建时渲染（执行器不持有会话，N2） | `crates/executor/src/builder.rs:519-553`、`crates/executor/src/explain.rs` |
| RU | 没有数据：资源管控是 N10（调研草案） | `crates/executor/src/adapter.rs:1017` |
| 路由 | 原型预检查拒绝（`!explain.analyze`），原型与 strict 都答 1235 | `crates/poc/session/src/router/precheck.rs:15`；测试 `router/tests.rs:2789` |
| client-rust fork | backoff 的按类型次数与时间已经记在 `slept_ms[]` 等数组中（`src/backoff.rs:697`、`:797`），唯一的读取函数 `backoff_times_map` 是 `#[cfg(test)] pub(crate)`（`:321-322`）；不记录每次 RPC 的命令与耗时；快照的 `get` / `batch_get` 不交出 `exec_details_v2`（`exec_details_v2` 只在 `src/transaction/coprocessor.rs`、`src/store/request.rs` 中用到） | `~/.cargo/git/checkouts/client-rust-*/b999e06/src` |

## 4. 分部分交付

### 4.1 EA1：语句与输出（先做，约 250 行 Go）

移植：

| Go | 行 | Rust | 级别 |
|---|---|---|---|
| `executorBuilder.buildExplain` 的 ANALYZE 分支 | `builder.go:1347-1354` | `build_explain`：集合为 nil 时新建；构建子执行器（`build_explain` 改为 async，与其他构建函数相同） | L2（见下文"渲染时机"） |
| `ExplainExec.Open` / `Close` / `Next` | `explain.go:54-94` | `ExplainExec` | L1 |
| `ExplainExec.executeAnalyzeExec` | `explain.go:96-144` | defer 的 `Close` 用 drop guard（规则 8），错误拼接照 Go，测试覆盖正常结束、`Next` 出错、`Close` 出错、两者都出错；内存调试模式为 `blocked`（§1.2）；RU 按 §9.1 决定 1 | L1 / L2 |
| `ExplainExec.generateExplainInfo` | `explain.go:146-156` | 执行子计划，再填运行时列 | L2 |
| `getRuntimeInfoStr`、`getRuntimeInfo` | `common_plans.go:1085-1137` | 参数从 `PlanContext` 改为 `&StatementContext`（Go 只用它取 `StmtCtx`） | L1 [M-CTX] |
| `Explain.prepareOperatorInfo`、`prepareOperatorInfoForJSONFormat` 的 ANALYZE 分支 | `common_plans.go:1141-1192` | 去掉 `blocked` | L2 |
| `Explain.RenderResult` 的 ANALYZE 路径（不含 `true_card_cost` 与内存调试模式） | `common_plans.go:926-1016` | | L2 |

**渲染时机（维护者已定，L2）**：Go 在执行之后一次渲染全部列。新栈中执行器不持有会话（N2），而 `getOperatorInfo` 要 `PlanContext`。做法：构建时照现在渲染静态列（`id`、`estRows`、`estCost`、`task`、`access object`、`operator info`），同时记下每一行对应的 plan id；子计划执行完以后，由 `ExplainExec` 用 `ExecCtx.stmt`（`crates/executor/src/exec.rs:22`，`Arc<StatementContext>`，其中有集合、`mem_tracker`、`disk_tracker`）填 `actRows`、`execution info`、`memory`、`disk`。JSON 格式同样先建好编码树，执行后逐节点填运行时字段再序列化。前提（实现时先验证，写进 PR）：

1. `ExecCtx.stmt` 与 `build_explain` 建集合时看到的是同一个语句上下文；`StatementContext` 已在 `Arc` 中时，新建集合要能写进去（或者统一由 `ResetContextOfStmt` 保证集合存在，见 §8 第 1 条）。
2. 子计划执行不会改变 `operator info` 中显示的内容。Go 中执行器不写计划；新栈中执行器也不写计划（规则 9），构建时对计划副本的写入已由 `apply_target_build_writes` 处理（`builder.rs:534-545`）。

EA1 单独交付后能看到：每个算子的 time / loops / actRows；`cop_task{…}`（不含 `rpc_info`、`backoff`）、`tikv_task{…}`、`scan_detail`、`time_detail`；IndexLookUp、HashAgg、HashJoin、IndexJoin、IndexHashJoin、Projection 的统计；memory、disk。缺的字段见 §6。

### 4.2 EA2：cop 请求的 RPC 与 backoff 统计（约 180 行 Go + fork）

- **fork（client-rust）**：在 cop 请求的发送路径记录每次 RPC 的 `(命令, 耗时)` 与 RPC 错误（对应 client-go `RegionRequestSender` 的 `region_request.go:1128-1129`、`:1275-1276`），由调用方传入的统计对象接收；把 backoff 的按类型次数与睡眠时间公开（数据已有，只缺公开的读取函数）。
- **tidb-rs**：移植 client-go `RegionRequestRuntimeStats` / `RPCRuntimeStats` / `RequestErrorStats`（`region_request.go:129-302`，约 120 行，放在 `tidb-execdetails::clientgo`，`// go-dep:` 标注）；补全 `collectKVClientRuntimeStats`（`coprocessor.go:2001-2022`）与 `collectUnconsumedCopRuntimeStats`（`:2024-2032`）；`Backoffer.GetBackoffTimes` / `GetBackoffSleepMS` 读 fork 的数据；`SelectResultRuntimeStats` 加回 `req_stat`（merge、Clone、Merge、String）。
- 交付：`rpc_info:{Cop:{num_rpc:…, total_time:…}}`、`rpc_errors`、`backoff{…}`。
- 依赖：fork PR 与 rev 升级。代码上与 EA1 无关，但只有通过 EA1 才能看到。

### 4.3 EA3：PointGet / BatchPointGet 的快照统计（约 140 行 Go + fork）

- **fork**：快照的 `get` / `batch_get` 交出每个请求的 `ExecDetailsV2`、RPC `(命令, 耗时)` 与按类型的 backoff；请求设置 `record_time_stat` / `record_scan_stat`（点查请求现在是否已设置，未核对）。与 EA2 的 fork 改动放在同一个 fork PR 中更省事。
- **tidb-rs**：用 client-go `SnapshotRuntimeStats`（`snapshot.go:1274-1382`：`Clone`、`Merge`、`String`、`GetTimeDetail`、`GetCmdRPCCount`）与 `KVSnapshot` 的合并函数（`mergeExecDetail` `:938`、`recordBackoffInfo` `:1204`、`mergeRegionRequestStats` `:1229`、`SetRuntimeStats` `:1008`）的移植替换 `glue::SnapshotRuntimeStats`。顺带补上 `point_get.rs` / `batch_point_get.rs` 注释中缺的 TiKV CPU 时间合并。
- 交付：Point_Get / Batch_Point_Get 一行的 `Get:{num_rpc:…, total_time:…}` / `BatchGet:{…}`、`<类型>_backoff`、`time_detail`、`resolve_lock_time`、`scan_detail`。

### 4.4 EA4：对照工具（新代码）

在 `tools/ab` 中加 EXPLAIN ANALYZE 的比较（§5），以及一份固定的语句清单（TPC-H SF1 与 sysbench 表）：TableReader、IndexReader、IndexLookUp、Point_Get、Batch_Point_Get、StreamAgg、HashAgg、Sort、TopN、Limit、HashJoin、IndexJoin、IndexHashJoin、MergeJoin、Projection、Selection 各至少一条；`FORMAT` 覆盖默认、`brief`、`verbose`、`tidb_json`。

### 4.5 EA5：路由与算子核对（EA1、EA4 之后）

- 删除 `precheck.rs:15` 的 `!explain.analyze`（只放开 `EXPLAIN ANALYZE <SELECT>`；预处理语句仍不接受；DML 不变）。改 `router/tests.rs:2789` 的测试：ANALYZE 走新栈，DML 的 EXPLAIN ANALYZE 仍回原型。原型冻结（规则 13）：这里只改路由判定，与 VS2-09、VSJ-07、VSJ-12 改同一文件的先例相同。PR 正文写 `PoC replaced: none`（原型没有 EXPLAIN ANALYZE，只答 1235）。
- 逐个算子核对 plan id、执行器 id、cop 算子 id 与内存 tracker 的 label 一致，每一行都能找到自己的统计（id 对不上时 Go 风格的输出是 `actRows 0`、`N/A`，不报错，所以必须逐个测）。
- 维护者在本地 playground 上跑 EA4，把并排输出贴到 #561。

## 5. 与 Go 的比较方式

### 5.1 环境

两边连同一个集群（同样的 region 分布），表 `ANALYZE` 过；`tidb_enable_paging`、`tidb_min_paging_size`、`tidb_distsql_scan_concurrency`、`tidb_index_lookup_*`、`tidb_executor_concurrency` 等取默认值且两边相同，`tidb_max_chunk_size`、`tidb_init_chunk_size` 显式固定为默认值（影响 `loops` 与 actRows 的分批）；coprocessor cache：主比较两边都关（`capacity-mb = 0`，D07.4 §5.2：命中率取决于缓存历史），另跑一轮两边都开、只比较结构；每条语句先各跑 2 次预热。

基线与工具（2026-12-07）：`go-output/` 是共享 playground 上 Go 的输出（coprocessor cache 开，`capacity-mb = 1000`，即 Go 的默认值，只用于结构比较的那一轮）；`go-output/copr-cache-off/` 是主比较用的基线（另起一个 Go v8.5.8 tidb-server 连同一集群，`capacity-mb = 0`）。`go-output/collect.py` 采集两边（tidb-rs 不接受的语句跳过），`go-output/compare.py` 按 §5.3 比较（R58–R60 的字段从 Go 一侧删去；HashAgg 及其上层算子的 `loops` 只比结构，见 §6 第 8 条；Go 只在大于 0 时输出的键可有可无）。tidb-rs 用 `--config` 设 `[tikv-client.copr-cache] capacity-mb = 0`。

### 5.2 先校准 Go 自身

每条语句在 Go 上跑 3 次。某个位置（某行某列、`execution info` 中的某个键或某个值）在 3 次中都相同，就叫"Go 稳定"。下面的规则用它决定逐值比较还是只比较结构。这样不用为每个算子手写"哪些值会变"的清单（例如 Limit 下的读取、IndexJoin 内侧、并发算子的 loops，会自然地被判为不稳定）。

### 5.3 比较规则

| 部分 | 规则 |
|---|---|
| 列名、列类型等元数据 | 逐字节相同 |
| 行数与顺序（算子树） | 相同 |
| `id`、`estRows`、`estCost`（verbose）、`task`、`access object`、`operator info` | 逐字节相同（与不带 ANALYZE 的 EXPLAIN 比较一样；已登记的计划差异照旧引用其 issue / 裁定） |
| `actRows` | Go 稳定时相同；否则只要求是非负整数 |
| `execution info` | 解析成树：顶层按 `, ` 分隔（括号内不分），每项是 `键:值`、`键: 值`、`键:{…}`、`键{…}` 或 `键: {…}`，`{…}` 内递归。键的**顺序与集合**：在所有 Go 运行中都出现的键，Rust 必须有且顺序相同；只在部分 Go 运行中出现的键（例如 `tot_wait`、`max_proc_keys`、scan_detail 中 `rocksdb` 的计数，Go 只在大于 0 时输出）可有可无；Go 从不输出的键 Rust 不能有。`backoff{…}`、`rpc_errors:{…}`、快照统计中的 `<类型>_backoff` 在 Go 中按 map 的随机顺序输出，按集合比较 |
| `execution info` 的值 | **时间**（`time`、`max`、`min`、`avg`、`p80`、`p95`、`tot_proc`、`tot_wait`、`total_time`、`build_task_duration`、`time_detail` 与 `scan_detail` 中的各种时间、算子统计中的时间）一律不比较数值，只检查是 Go `FormatDuration` 能输出的格式；**计数与并发度**（`loops`、`num`、`tasks`、`iters`、`num_rpc`、`proc_keys`、`total_process_keys`、`total_keys`、`concurrency`、`max_distsql_concurrency` 等）Go 稳定时相同，否则只检查格式；**比例与字节数**（`copr_cache_hit_ratio`、`total_process_keys_size`）同计数 |
| `memory`、`disk` | 是 `N/A` 还是有值必须相同；数值不比较（N3-A1 §3.5，负责人已确认） |
| 由裁定豁免的字段 | 按 §9.1 的结果：例如决定 2 选 A 时，EA2 之前 `rpc_info` / `backoff` / `rpc_errors`、EA3 之前点查一行的快照统计，在比较时从 Go 一侧删去；EA2 / EA3 合入时删掉对应的豁免 |

结果分三类报告：一致；只差 Go 不稳定的值（算一致）；不一致（逐项列出）。

### 5.4 这套规则的局限

- 时间只比较格式，所以"Rust 把某段时间记到了错误的算子上"测不出来；用单测与 govec 覆盖统计的归属（§7）。
- 3 次 Go 运行判为稳定、实际偶尔会变的值，会偶发报不一致；报告中带上 Go 的 3 个值，便于人工判断。

## 6. 用户能看到的与 Go 不同之处

| # | 内容 | Go 位置 | 何时消失 | 处理 |
|---|---|---|---|---|
| 1 | 根算子一行没有 `RU:x.xx`（或输出 `RU:0.00`，见决定 1） | `explain.go:134-142`、`execdetails.go:2087-2095` | N10 资源管控移植后 | §9.1 决定 1 |
| 2 | EA2 之前：TableReader / IndexReader / IndexLookUp 一行没有 `rpc_info:{Cop:{…}}`（Go 每个发过 cop 请求的读取都有）、`rpc_errors`、`backoff{…}` | `select_result.go:1119-1137`、`coprocessor.go:2001-2022` | EA2 | §9.1 决定 2 |
| 3 | EA3 之前：Point_Get / Batch_Point_Get 一行只有 `time:…, loops:…`，没有 `Get` / `BatchGet`、`*_backoff`、`time_detail`、`resolve_lock_time`、`scan_detail` | `point_get.go:263`、`:820-860`，`snapshot.go:1334-1368` | EA3 | §9.1 决定 2 |
| 4 | `memory` / `disk` 的数值 | `common_plans.go:1107-1111` | 不消失 | 负责人已在 N3-A1 §3.5 确认，不再问 |
| 5 | `backoff{…}`、`rpc_errors`、`<类型>_backoff` 中各项的顺序：Go 随机，Rust 按键排序 | `select_result.go:1126-1137`、client-go `region_request.go:245-254`、`snapshot.go:1339` | 不消失 | M-MAPORDER，维护者已定 |
| 6 | 内存调试模式下报 `blocked`（Go 正常执行并在第一行 memory 后加 "(Total: …)"） | `explain.go:108-124`，`common_plans.go:976-982` | 不定 | 暂不支持并有跟踪（第九条 1(a) 不在此列），见 §9.2 |
| 7 | `FORMAT='true_card_cost'` 报 `blocked` | `common_plans.go:931-970` | `VS-Explain-Misc` | 同上 |
| 8 | 并行 HashAgg（及其上的算子）的 `loops`：组数少于 final worker 数时，Go 每次都相同（`murmur3 % n` 分区，确定），Rust 随语句变（N6 的分组表用每条语句随机种子的 foldhash 与乘移分区，几个组落进同一个 final worker 的概率不为 0，这个 worker 只交一个 chunk，`loops` 少 1）。例：§4.4 `hash_agg_group_by_many_tasks`，2 组、5 个 final worker，Go 20/20 次 `loops:3`，Rust 约 1/5 次 `loops:2`。结果行相同 | `agg_hash_partial_worker.go:226`、`agg_hash_final_worker.go:145-177`；Rust `crates/executor/src/aggregate/core/flat.rs:437`（EXC-N6，`specs/exceptions/N6-hashagg/spec.md` §4.3 第 2–3 步） | 不消失（N6 不改） | 已定（负责人 2026-12-07，卡片 af2a434a）：裁定 R61。比较时 HashAgg 及其上层算子的 `loops` 只比结构 |

内部差异（用户看不到）：渲染时机（§4.1）；`build_explain` 在不带 ANALYZE 时不构建子执行器、改为在计划副本上做构建时的写入（已有，`builder.rs:534-545`）。

## 7. 测试

| 层 | 内容 |
|---|---|
| 单测（EA1） | `ExplainExec`：`Open` 后不 `Next` 直接 `Close` 时关闭子执行器一次；执行后 `Close` 不再关闭；子执行器 `Next` 出错、`Close` 出错、两者都出错时的错误文本（`a, b`）；drop guard 在出错与提前返回时运行（规则 8）；RU 注册在子执行器 `Close` 之前（若决定 1 选输出）；`getRuntimeInfoStr` 的四种组合（无统计、只有根、只有 cop、两者都有）与 tracker 找不到时的 `N/A`；集合为 nil 时 `build_explain` 新建 |
| govec（EA1） | tracker `explain` 领域加 `analyze` 记录：`[ddls, sql, opts, stats]`。Go 一侧照现有 `plan` 记录优化出计划，再按种子给每个 plan id 造确定的统计：根算子的 `BasicRuntimeStats.Record`（固定时长与行数）、`RecordOneCopTask` / `RecordCopStats`（固定的 summary、scan / time detail）、`RegisterStats` 若干 D14.0 已有的类型（`RuntimeStatsWithConcurrencyInfo`、`RURuntimeStats`）、语句 tracker 下以 plan id 为 label 的子 tracker（固定的 consume），然后 `Analyze=true` 调 `RenderResult`。覆盖 `getRuntimeInfoStr`、`getRuntimeInfo`、`prepareOperatorInfo` / `prepareOperatorInfoForJSONFormat` 的 ANALYZE 分支、`RenderResult` 的 ANALYZE 路径、`prepareSchema` 的 ANALYZE 列；格式覆盖默认、`brief`、`verbose`、`tidb_json`、`dot`、`plan_cache`；包括有的算子没有统计、有的只有 cop 统计。时长是造出来的，所以输出逐字节比较。arm64 本地生成，amd64 来自 tracker CI |
| govec（EA2、EA3） | `execdetails` 领域加：`RegionRequestRuntimeStats` 的 record / merge / clone / `String`，`RequestErrorStats` 的 `String`，`selectResultRuntimeStats` 带 `req_stat` 与 backoff 的 `String`，`SnapshotRuntimeStats` 的 `Clone` / `Merge` / `String`。Go 的 map 顺序随机，记录中这些 map 最多一个键（多键的情况在单测中按集合断言） |
| 会话测试（EA5） | strict 模式下 `EXPLAIN ANALYZE` 各格式：列名与列类型逐字节、静态列与 Go v8.5.8 playground 的输出逐字节、`execution info` 按 §5.3 的结构规则（Go 一侧的期望文本存进测试数据）；DML 的 EXPLAIN ANALYZE 仍回原型；内存调试模式下 `blocked` 后会话恢复 |
| `tools/ab`（EA4、EA5） | §5 的比较，语句清单见 §4.4；维护者在合并 EA5 前运行并把结果（含 commit）贴进 PR 与 #561 |
| 开销 | 测一次：同一查询 `EXPLAIN ANALYZE` 与普通 `SELECT` 的延迟比，两边各测，写进 EA5 的 PR（N9 要求开销不高于 Go；这里只记录，不加新门槛） |

## 8. 风险与未核对项

1. 集合的身份：`ExecCtx.stmt` 是否就是构建时看到的语句上下文、`ResetContextOfStmt` 复用集合（#685）后是否仍成立。未核对，EA1 的第一个测试就验证这一点（先写测试，再写其余部分）。
2. plan id 与执行器 id、cop 算子 id、tracker label 的对应：对不上时只会静默地显示 `0` / `N/A`。EA5 逐个算子测。
3. 内存记账口径不同（N3-A1）：只比较"有值 / `N/A`"。
4. client-rust fork 改动（EA2、EA3）：fork 已是依赖，不是新的依赖仓库；改动集中在一个 fork PR，再升级 rev。
5. 点查请求是否设置 `record_time_stat` / `record_scan_stat`、fork 的公开接口能否拿到快照响应的 `exec_details_v2`：只用 grep 看过，未逐行核对。
6. 打补丁的 TiKV v8.5.8 与原版返回的 `ExecDetailsV2` 字段应相同（补丁 #523 / #524 与此无关），推定，未验证。

## 9. 决定

### 9.1 需要负责人决定

**负责人已定（2026-12-07，Raft 卡片 070df9ef）**：决定 1 选 A（输出 `RU:0.00`，登记临时裁定，N10 完成后撤销）；决定 2 选 A（EA1 + EA5 先上线，缺的字段登记临时裁定，EA2 / EA3 合入时逐个撤销）。裁定条目随 EA1 的 PR 写入 `docs/testing/rulings.toml`，并配钉住差异的测试。

**决定 1：根算子一行的 `RU:` 字段**（与 Go 的用户可见差异）

背景：Go 在 EXPLAIN ANALYZE 的第一行（根算子）总是输出 `RU:x.xx`，紧跟在 `time:…, loops:…` 之后（例如 `time:423.1µs, loops:2, RU:0.50`）。这个数来自 client-go 的资源管控拦截器按每个 KV 请求计算的 RU。tidb-rs 没有资源管控（N10 还是调研草案），算不出这个数。

补充事实（Lucky 2026-12-07 在 Go v8.5.8 上实测）：`tidb_enable_resource_control=OFF` 时，Go 在根算子一行仍输出 `RU:0.00`（TableReader 与 Point_Get 都是），因为只要 `RUDetails` 不为 nil，`RURuntimeStats` 就输出（`execdetails.go:2087-2095`）。也就是说 `RU:0.00` 正是 Go 在不做资源管控时的输出。tidb-rs 目前把这个变量报告为 ON（全局变量，与同一集群的 Go TiDB 共用）。

- **A（推荐）**：输出 `RU:0.00`，格式与位置与 Go 相同。理由：tidb-rs 不经过资源管控，这条语句计入资源管控的 RU 确实是 0，和 Go 关闭资源管控时的输出一致；输出结构与 Go 完全相同，对照工具不需要特殊处理。差异是：资源管控打开时 Go 显示实际的 RU，tidb-rs 显示 0.00。在偏差台账登记临时裁定，N10 完成后撤销。
- B：不输出 `RU:` 这一项，登记临时裁定，N10 完成后加上。缺一项比 0.00 更明显，但与 Go 的任何一种输出都不同。
- C：输出 `RU:0.00`，并把 `tidb_enable_resource_control` 报告为 OFF。不推荐：这是集群共用的全局变量，改报告值会和同一集群的 Go TiDB 不一致，影响面比 EXPLAIN ANALYZE 大。
- D：RU 能算之前不放开 EXPLAIN ANALYZE。等 N10，时间不定。

**决定 2：EA1（语句与输出）是否先于 EA2 / EA3（要改 client-rust fork）上线**（与 Go 的用户可见差异，临时）

背景：EA1 完成后，EXPLAIN ANALYZE 能输出 #561 要求的大部分内容。但在 EA2 之前，每个 TableReader / IndexReader / IndexLookUp 一行没有 `rpc_info:{Cop:{num_rpc:…, total_time:…}}`（Go 只要发过 cop 请求就有），出现重试时也没有 `backoff{…}`；在 EA3 之前，Point_Get / Batch_Point_Get 一行只有 `time:…, loops:…`，没有 RPC、TiKV 时间与扫描统计。字段是直接缺失，不报错、不加 warning。

- **A（推荐）**：EA1 + EA5 先上线，缺的字段在偏差台账登记临时裁定，EA2 / EA3 合入时逐个撤销。理由：其余内容（每个算子的时间、行数、cop 任务、TiKV 扫描与时间、算子统计、内存）已经可用，等 fork 改动会让整个功能晚上线；EA2 / EA3 与 EA1 互不依赖，可以并行。
- B：等 EA2、EA3 都合入后再放开路由。输出一次到位，代价是上线晚一个 fork 周期以上。
- C：EA1 + EA5 先上线，但含 Point_Get / Batch_Point_Get 的语句在 EA3 之前仍答 1235（点查一行缺的内容最多）；`rpc_info` / backoff 按 A 登记。

### 9.2 维护者已定

1. **部分拆分与顺序**：EA1 → EA5；EA2、EA3、EA4 与 EA1 并行；EA2 与 EA3 的 fork 改动合成一个 fork PR。
2. **渲染时机**（§4.1）：构建时渲染静态列，执行后由 `ExplainExec` 从语句上下文填运行时列（L2，原因：执行器不持有会话，N2）。
3. **边界桩**（第九条 1(a) 的"暂不支持并有跟踪"，不单独问负责人）：内存调试模式 `blocked`（只在两个变量都不为 0 时）；`true_card_cost` 的代价校准 `blocked`（`VS-Explain-Misc`）；DML 的 EXPLAIN ANALYZE 归 X（路由不放开）；`hint` / `binary` 格式维持现有的桩。
4. **memory / disk 数值不对照**：按 N3-A1 §3.5（负责人已确认）。
5. **map 顺序**：backoff、RPC 错误、快照 backoff 按键排序输出（M-MAPORDER，Go 本身顺序不定）。
6. **比较方式**（§5）：Go 自身跑 3 次校准稳定性；时间只比较格式；coprocessor cache 关闭时做主比较。
7. **govec 领域**：渲染放在 tracker 现有的 `explain` 领域（新记录 `analyze`）；client-go 统计类型放在 `execdetails` 领域。
8. **tracker 归属**：`getRuntimeInfo`、`getRuntimeInfoStr`、`RenderResult`、`prepareOperatorInfo(ForJSONFormat)` 仍属 D10.1（`func_blocks.tsv`），由 EA1 一起做；`explain.go` 与 `buildExplain` 属 D12.12；client-go 的统计类型按 `// go-dep:` 依赖移植（D14.0 的做法）。
9. **client-rust fork**：只在已有的 fork 中改，不引入新依赖仓库或第三方 crate（若设计时发现需要新 crate，再按第九条 1(d) 问负责人）。
10. **EA1 实现中的取舍**（2026-12-07，实现时定）：
    - 渲染分两步：`Explain::render_result_deferred`（Go `RenderResult` 的主体，静态列，记下每行 / 每个 JSON 节点的 plan id）与 `ExplainRendered::finish`（`getRuntimeInfoStr` 的调用，读执行器所用的语句上下文 `ExecCtx.stmt`）；`render_result` 是两步连在一起（govec、`EXPLAIN FOR CONNECTION`）。`getRuntimeInfoStr` / `getRuntimeInfo` 的参数是语句上下文与 plan id（Go 只用这两样）。
    - Go 的 `RenderResult` 错误在执行之后才返回；渲染产生的边界桩（`blocked`）改在构建执行器时返回，执行器还没打开，语句仍可回退（执行器打开后再遇到 `blocked` 是错误）。非桩的渲染错误照 Go 在第一次 `Next` 返回。
    - 内存调试模式在构建时返回 `blocked`（`build_explain`；渲染中同样检查，供一次渲染的路径用），不进入 `executeAnalyzeExec`。
    - `executeAnalyzeExec` 的 `defer Close` 写成函数最后一步（所有路径都经过，中间没有提前返回）：异步的 `Close` 不能放在 drop guard 里。单测覆盖 `Next` 出错、`Close` 出错、两者都出错（`a, b`）与正常结束。
    - 集合为 nil 时在建 `ExplainExec` 的基础执行器之前新建（基础执行器的统计持有语句上下文的句柄，之后语句上下文就不能原地写了）；Go 先建基础执行器，但 EXPLAIN 的 id 为 0，不取统计，结果相同。
    - §8 第 1 条的测试：`crates/session/src/tests/sbtest_results.rs::executors_record_into_the_statement_contexts_runtime_stats_coll`（构建时取的基本统计与通过 `ExecCtx.stmt` 注册的 HashAgg 统计都在会话语句上下文的集合中，第二次运行复用集合后仍成立）。mock store 不返回执行明细，cop 统计的归属在集群上对照。
11. **执行器在 `Close` 时摘下的 tracker 仍显示内存**（2026-12-07，维护者定；内部表示，输出与 Go 相同）：投影、排序、hash join、index join、index hash join 的执行器在 `Close` 时把自己的内存 / 磁盘 tracker 清零并从语句 tracker 上摘下（N3 §3.5、A1，`crates/executor/src/final_detach.rs`；Go 的 `Close` 不摘，`getRuntimeInfo` 的 `SearchTrackerWithoutLock(id)` 在执行后仍能找到并取 `MaxConsumed`）。保留摘下的设计，摘下前把"label → 最大消耗"记在父 tracker（即语句 tracker）上（`Tracker::zero_and_detach_keeping_max`；同一 label 多次时只留第一条，因为 Go 的 `SearchTrackerWithoutLock` 返回 `children[label][0]`，即第一个挂上的；语句 tracker 复用时清空）。`getRuntimeInfoStr` 先照 Go 查活的子 tracker，找不到时再查这张表，所以 `memory` / `disk` 是否为 `N/A` 与 Go 相同。测试：`crates/memory/src/tracker.rs::closed_children_tests`，`crates/planner/src/core/common_plans.rs::runtime_info_tests::runtime_info_str_of_trackers_detached_at_close`（第一条、活的优先），`crates/session/src/tests/join_results.rs::explain_analyze_shows_memory_of_executors_closed_before_render`（五种执行器各一条语句）。
    - HashAgg 的 `loops`（§6 第 8 条）：原因在 N6 例外的分区函数，不是 goroutine 时序；Go 是确定的。已定（负责人 2026-12-07，卡片 af2a434a）：裁定 R61，N6 不改；测试 `crates/executor/src/aggregate/core/tests.rs::parallel_chunk_count_follows_the_seeded_partition`（L1 内核的 chunk 数每个种子都相同，N6 内核随种子为 1 或 2，结果行相同）。
12. **`EXPLAIN FOR CONNECTION` 的目标计划**（2026-12-25，L1，输出与 Go 相同）：
    - 文本 `EXECUTE` 之后，Go 的 `currentPlan` 是 `*Execute`（session.go:2148），输出是内层计划的行。Rust 的 `Execute` 不是 `PhysicalPlan`，所以会话的当前计划是枚举 `CurrentPlan`（物理计划或 `Execute`），`Explain::execute_params` 记下目标是 `Execute` 以及执行它的会话的参数表（`PlanCacheParams`，共享句柄）。Go 通过计划自己的会话（`p.SCtx()`）读参数，读到的是渲染那一刻的值：目标会话的下一条语句重置参数后，`row` 仍显示当时存下的行（`plus(1, 2)`），`brief` 等现场渲染的格式显示 `plus(?, 2)`；Rust 在渲染时把目标的参数表换进读者会话，渲染完换回，结果相同。另外：`dot` 没有行（common_plans.go:985，只画 `PhysicalPlan`），`binary` 是空串（common_plans.go:1257），`EXPLAIN` 语句自己的编码计划为空（encode.go:41）。二进制协议的 EXECUTE 仍不记计划（session.go:2150）。
    - Go 用结构体字面量建的计划（`Simple`、`Set`、`Prepare`、`Deallocate`、`DDL`、`Trace`、`ShowDDL`、`SQLBindPlan` 等）没有算子类型，id 为 0，`flattenSingle` 跳过它们：`EXPLAIN FOR CONNECTION` 只有表头没有行，慢日志与语句摘要里也没有编码计划。Rust 用 `uninitialized_base_plan` 建它们。
    - 目标连接还没有计划时 `Explain` 没有列，走 `handleNoDelay`；在悲观事务中（例如 `autocommit = 0`）同样执行，不是 DML 的边界桩。

---

本文所用 ID：

- EA1–EA5：本 spec 的五个部分（EA1 语句与输出；EA2 cop 请求的 RPC 与 backoff 统计；EA3 点查快照统计；EA4 对照工具；EA5 路由与算子核对）。调研报告中分别叫 A1、A2、A3、A4、B1。
- D07.2：coprocessor 客户端块；D07.3：distsql 块；D07.4：coprocessor cache 块；D10.1：物理计划与 EXPLAIN 输出所在的块；D10.9：后处理与计划编码；D12.12：SHOW / EXPLAIN / SET 等语句的执行器块；D13.3：hint；D14.0：执行统计数据结构。
- N2：会话上下文（执行器不持有会话）；N3-A1：并发与内存记账的基础设计；N9：可观测性；N10：资源管控（RU）。
- M-CTX、M-MAPORDER：`docs/porting/mappings.md` 中的映射规则（上下文参数的改写；Go map 顺序不定时取确定的顺序）。
- VS2、VS2-09：sysbench 只读切片及其路由工作项；VSJ-07、VSJ-12：多表连接切片中改路由的工作项；`VS-Explain-Misc`：VS2 计划 §7.2 定义的后续切片（EXPLAIN FOR CONNECTION、TRACE 等）。
- DEF.MPP：TiFlash / MPP；X：不移植。
