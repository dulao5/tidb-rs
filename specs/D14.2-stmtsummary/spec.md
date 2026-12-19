# D14.2 slow log、statements summary、Top SQL：spec

状态：本块尚未整体开工（遵守 Rule 15 的 15 块 WIP 上限，需先关闭 D12.13 后再正式开块，见 §7.1）。本文件已落地并实现 §1（plan digest，#854）、§2（每周计划一致率门禁）、§3（statements summary v1 最小移植，#863）、§4（接上等 SQL digest 的边界，#864）、§5（slow log 与可观测输出的逐字段比较，#855）以及 §6（`PLAN_HINT` 与 `EXPLAIN FORMAT='hint'`，#878）；§7 为本块整体收尾与剩余功能规格（D12.13 关闭前置、Slow Log 对外契约核对、Statements Summary 内存上限与淘汰及 v2 持久化、Top SQL 与 Trace 边界、8 个 tracker 边界桩清零方案，待评审及负责人裁决）。

## 1. 第一部分：plan digest

### 1.1 目标

新栈对每条语句算出与 Go v8.5.8 相同的 plan digest（归一化计划的 SHA-256），保存在语句上下文中，位置和时机与 Go 相同，供以后的 statements summary、slow log、Top SQL 使用，也供每周测试的计划一致率门禁使用（§2）。

### 1.2 范围（逐个 Go 函数）

| Go 文件 | 函数 | 所属块 | Rust |
|---|---|---|---|
| `pkg/parser/digester.go` | `Digest` 及 `NewDigest`、`Digest.String`、`Digest.Bytes`；`NormalizeDigest`、`DigestNormalized`（含 `sqlDigester.doNormalizeDigest`、`doDigestNormalized`） | D02.2（parser） | `tidb-parser::digester` |
| `pkg/util/plancodec/id.go` | 类型名常量、`TypeStringToPhysicalID`、`PhysicalIDToTypeString` | D14.2（本块） | `tidb-observe::plancodec::id` |
| `pkg/util/plancodec/codec.go` | `NormalizePlanNode`、`EncodeTaskTypeForNormalize` 及其常量 | D14.2 | `tidb-observe::plancodec::codec` |
| `pkg/planner/core/encode.go` | `NormalizeFlatPlan`、`NormalizePlan`、`planDigester.normalizePlanTree`、`planDigester.normalizePlan`、`getSelectPlan` | D10.9 | `tidb-planner::core::encode` |
| `pkg/sessionctx/stmtctx/stmtctx.go` | `StatementContext.SQLDigest`、`InitSQLDigest`、`ResetSQLDigest`、`GetPlanDigest`、`SetPlanDigest`（tasks.md P1-1） | D00.1 | `tidb-sessionctx::stmtctx` |
| `pkg/executor/adapter.go` | `GetPlanDigest`、`getFlatPlan` | D12.0 | `tidb-executor::adapter` |

各算子的 `ExplainNormalizedInfo`、`FlattenPhysicalPlan` 已在 EXPLAIN 输出（D10.9）中移植，本部分直接使用。

不在本部分：`StatementContext.GetResourceGroupTagger` 与 `ResourceGroupTagBuilder` 的 digest 参数（后来在 §4 接上）；`ExecStmt.GetPlanDigest`（statements summary 的 `StmtExecLazyInfo`）、`getSQLPlanDigest`（Top SQL）；plancodec 的编码 / 解码（slow log 的 `Plan` 字段，#855）；digester 中绑定和 plan replayer 用的归一化（SQL plan management）。

### 1.3 设计

1. **crate**：plancodec 属于本块，放进 `layers.toml` 中为本块预留的 `tidb-observe`（rank 10，去掉 `planned`），只依赖 `tidb-base`（`kv::StoreType`）。planner（rank 13）依赖它。
2. **`Digest`**：Go 的 `*parser.Digest` 是指针，`nil` 表示"没有"。Rust 中 `Digest` 是值（字节和 hex 字符串），`*Digest` 写成 `Option<Digest>`。`NewDigest(nil)` 是空字节、空字符串的 `Digest`（不是 `None`），与 Go 一样 `String()` 为 `""`。
3. **`digestMemo`**：Go 用 `sync.Once` 保证只算一次。Rust 用 `OnceLock<(String, Digest)>`：`SQLDigest` 和 `InitSQLDigest` 都是 `get_or_init`（后到的不生效，与 `Once.Do` 相同）；`ResetSQLDigest` 需要 `&mut self`，直接替换。语句上下文 `Reset` 时清空，与 Go 新建 `StatementContext` 相同。
4. **何时计算**：Go 的 `ExecStmt.Exec` 在构建执行器之前先 `inheritContextFromExecuteStmt`，再（资源管控开启时）为 runaway checker、无条件地为 `observeStmtBeginForTopSQL` 调 `GetPlanDigest`；`ExecStmt.PointGet` 第一步就是 `observeStmtBeginForTopSQL`。两处都缓存在语句上下文中，之后的调用直接取。新栈在同样的位置调 `GetPlanDigest`（runaway checker 是资源管控 N10，Top SQL 的其余部分是本块后续部分，都不做，只做 digest 的计算）。
5. **`getFlatPlan` 与 Execute**：point get 快速路径（预处理语句）中，Go 的语句上下文里放的是 `Execute` 计划，`FlattenPhysicalPlan` 对 `Execute` 跳过它本身、从深度 1 开始展开内部计划，所以这类语句归一化计划的深度从 1 开始，digest 与直接执行同一计划不同。Rust 的 `FlattenPhysicalPlan` 只接受物理计划，`Execute` 分支写成单独的入口 `flatten_execute_plan`，行为相同。
6. **计划缓存**：Go 的 `generateNewPlan` 在计划可缓存时用 `NormalizePlan` 算 digest，存进 `PlanCacheStmt` 并设到语句上下文；命中缓存时 `adjustCachedPlan` 把存下的 digest 设到语句上下文（这个 `PlanCacheStmt` 没算过时是 `nil`，`SetPlanDigest` 不生效，之后由 `GetPlanDigest` 现算）。Rust 的计划缓存只有实例级缓存（A3 决定 2），但 digest 按 Go 的条件（`UseCache()`）计算和保存，与有没有实例缓存无关。
7. `ExplainNormalizedInfo` 需要规划上下文（M-CTX），`GetPlanDigest` 从会话取 `PlanCtx`。

### 1.4 Go 中哪里能看到一条语句的 plan digest

v8.5.8 中只有两处：`information_schema.statements_summary`（及 `cluster_` / `_history` 变体）的 `PLAN_DIGEST` 列，`information_schema.slow_query` 的 `Plan_digest` 列。`tidb_last_query_info`、`tidb_last_plan_replayer_token`、`EXPLAIN FOR CONNECTION`、processlist 都没有 plan digest。

最便宜、准确的来源是 statements summary：默认开启（`tidb_enable_stmt_summary=ON`），在内存中，按（schema、SQL digest、plan digest、前一条语句 digest、资源组）分组，执行之后立即可查：

```sql
SELECT plan_digest FROM information_schema.statements_summary
WHERE schema_name = ? AND digest = tidb_encode_sql_digest(?)
```

slow log 需要把阈值调到 0 并解析日志文件，更贵。新栈的 statements summary 已最小移植（§3），可以用同一条查询读出 plan digest；slow log 仍未移植。

### 1.5 已知差异

无。新栈只执行 SELECT（VS1 路由），`getSelectPlan` 中 Insert / Update / Delete 的分支走不到（D10.9 的 `FlatPlanTree.GetSelectPlan` 已是同样的处理）。

顺带修正：已有的 `normalize_bytes`（日志脱敏用的 `Normalize`）把反引号括起的标识符当作普通标识符，`` `null` `` 被当成字面量 `?`。Go 的 digester 直接用 `scan()`，反引号标识符是 `quotedIdentifier`，不是字面量（`select `null`` 归一化为 ``select `null` ``）。govec `sql_digest` 记录发现，已按 Go 修正；`tidb_redact_log=ON` 的日志文本随之与 Go 一致。

### 1.6 测试

- govec `explain` 领域新增三种记录：`plan_digest`（EXPLAIN 记录用到的 SELECT 及其 EXPLAIN 形式，`NormalizeFlatPlan` 与 `NormalizePlan` 的归一化文本和 digest，含 IN 列表开关、join 变量）、`sql_digest`（`NormalizeDigest` / `DigestNormalized`，含 Go `TestNormalize` 的输入）、`plancodec`（所有类型名、任务类型、`NormalizePlanNode`）。`crates/planner/tests/govec_explain.rs` 回放。
- 单元测试：`StatementContext` 的 digest 缓存语义；Execute 计划的深度。
- 与 Go 集群对照：TPC-H 的若干查询，新栈的 digest 与 Go statements summary 中的 `PLAN_DIGEST` 相同（PR 正文中记录）。

### 1.7 维护者已定

- plancodec 放进 `tidb-observe`（§1.3 第 1 条），本部分建这个 crate。
- govec 记录放在已有的 `explain` 领域，不另开领域：digest 依赖 EXPLAIN 记录的同一套表和规划流程。

## 2. 每周门禁：计划一致率（#854 第二部分，设计）

### 2.1 指标与门禁

- 计划一致率 = plan digest 与 Go 相同的读语句数 / 读语句总数，按工作负载（TPC-H、TPC-C 读语句、sysbench 及 `tools/ab` 的工作负载）分别统计。integrationtest 部分用 fallback 模式、同一服务器上反复建表删表，暂不纳入。
- 不一致的语句列在 `tools/weekly/plan-digest-expected.json`（按工作负载分组，每项是语句的 SQL digest 和 SQL 文本），只减不增：新增的不一致使每周测试失败；消失的项提示从文件中删除。具体方法见 §2.3。

### 2.2 tidb-rs 侧的来源

需要先有一个能读出新栈 plan digest 的地方。按代价从小到大：

1. statements summary 的最小移植（本块的一部分）：`stmtsummary` v1 的 `StmtSummaryByDigestMap.AddStatement`（只填 digest、plan digest、执行次数、首末次时间等 `tools/ab` 用到的列），`FinishExecuteStmt` 中的 `SummaryStmt`，以及 `information_schema.statements_summary` 的读取（memtable retriever）。这条路径与 Go 一致、以后直接扩展为 #855 的完整比较，推荐。
2. slow log：需要 slow log 文件和 `slow_query` 表的解析，更大。

在 1 完成之前，`tools/ab` 只能比较 Go 一侧，门禁无法打开。1 已在 §3 完成。

### 2.3 方法（已实现：`tools/weekly/plan_match.py`）

**来源**：两边都读 `information_schema.statements_summary_history`（含当前窗口，避免刷新窗口时丢行）。Go v8.5.8 只在 statements summary 和 slow log 的 `Plan_digest` 中给出语句的 plan digest（§1.4）；statements summary 默认开启、在内存中、执行完立即可查，tidb-rs 新栈也按 Go 的规则记录（§3），所以用它，不用 slow log。只查新栈已采集的列（`DIGEST`、`DIGEST_TEXT`、`PLAN_DIGEST`、`EXEC_COUNT`），不用 `SELECT *`（§3.4）。

**哪些部分、怎么跑**：每周测试中在同一份数据上同时跑 Go 和 `--new-stack=strict` 的 tidb-rs 的部分：

| 部分 | 工作负载（workload） | 做法 |
|---|---|---|
| `tpch` | `tpch` | 在 off、fallback 两轮之后启动 strict tidb-rs，清空 Go 的 summary，22 条查询在两边各跑一次（文本协议） |
| `tpcc` | `tpcc` | strict 轮之前清空 Go 的 summary，strict 轮（`ab tpcc`，文本和预处理两种协议）之后比较 |
| `ab` | `sysbench` 及 `tools/ab/workloads/*.sql` 各文件 | strict 轮之前清空 Go 的 summary；每个工作负载之前记下两边每个（SQL digest、plan digest）的 `EXEC_COUNT`，之后只取增加的部分，这样同一台服务器上先后跑的工作负载各算各的 |

清空 Go 的 summary 用 `set global tidb_enable_stmt_summary = 0` 再 `= 1`（Go 关闭时清空整个 map）。这是集群的全局设置；每周测试的集群是专用的。

**哪些语句**：`STMT_TYPE = 'Select'`（新栈只执行读语句；SET、SHOW、EXPLAIN 不比较）、`DIGEST` 非空（淘汰后合并的"其他"行没有 digest）、`SCHEMA_NAME` 非空（读 summary 的查询本身不指定默认数据库，记在空 schema 下，不会被比较；文本中含 `statements_summary` 的也排除）。`tpch` 只取 `tpch` 库的语句。`tpcc` 和 `ab` 由 `tools/ab` 发语句，只取它发给两边的语句：把它的 `results.jsonl` 中每条语句的文本用 Go 的 `TIDB_ENCODE_SQL_DIGEST` 算出 SQL digest，只比较这些 SQL digest。`tools/ab` 自己只在 Go 上执行的读（找参数范围的 `SELECT MAX(id) FROM sbtest1`、TPC-C 的键范围和 region 查询）和客户端驱动的会话读（`select @@max_allowed_packet, @@wait_timeout`）因此不计入；不按库过滤，因为有的工作负载（`sample.sql`）在自己的库中执行。

**连接与比较**：按 SQL digest（`DIGEST`）连接。summary 的分组键是（schema、SQL digest、plan digest、前一条语句 digest、资源组），一个 SQL digest 可以有多个 plan digest（例如预处理语句走点查快速路径时，归一化计划从深度 1 开始，§1.3 第 5 条），所以比较的是每个 SQL digest 的 **plan digest 集合**：

- `match`：tidb-rs 的集合等于 Go 的；
- `partial`：tidb-rs 的集合是 Go 的真子集（跑过的计划都相同，但有的计划没在新栈上跑完，例如一种协议停在边界桩）；
- `mismatch`：tidb-rs 有 Go 没有的 plan digest；
- `missing`：tidb-rs 没有这个 SQL digest（没有在新栈上执行完：边界桩、原型、出错）。

只在 tidb-rs 上出现的 SQL digest 单独列出（`rs_only`，说明 SQL digest 本身与 Go 不同），不计入比率。

**指标**：每个工作负载的计划一致率 = `match` 的 SQL digest 数 / Go 上出现的 SQL digest 数；`missing` 单独计数（不在新栈上执行的语句）。报告（`report.py`）列出每个工作负载的四类计数、一致率、与上一次的对比、前 10 条 `mismatch` / `partial`（语句文本和两边的 plan digest），并写出 `plan-match.json`。

**门禁**：`tools/weekly/plan-digest-expected.json` 按工作负载列出当前不是 `match` 的 SQL digest（状态和语句文本），只减不增，与 `tiflash-expected.json` 的处理相同：

- 变差（红）：不是 `match`、又没有以同一状态列在文件中的 SQL digest（新的 `mismatch`、离开新栈变成 `missing` 等）；文件中列出、但这次 Go 上没有出现的 SQL digest（不再被测量）。
- 改善（提示更新文件）：变成 `match`；从 `missing` 变成 `partial`。
- 一个部分正常结束却没有比较结果（读不到 summary、Go 上没有读语句、文件缺失）算未完成（INCOMPLETE）。

文件用 `plan_match.py expected --in <结果目录> --expected <旧文件> --out <新文件>` 从一次运行生成；没有在这次运行中的工作负载保留旧条目。新栈多执行了语句的 PR，如果新语句的计划与 Go 不同，要么修正，要么在文件中以 `mismatch` 列出并说明。

**首次运行时已知的不一致**（维护者已定）：

- `select c from sbtest1 where id between ? and ?`（预处理，`mismatch`）：命中计划缓存时，新栈从重建后的计划重新计算 plan digest，Go 沿用该会话规划时存下的 digest。新栈的计划缓存是实例级的（A3 例外），一个会话可能命中它没有规划过的计划，参数使范围为空时算出的 digest 与 Go 报告的都不同。#872 已修正（缓存值中保存规划时的 digest，A3 spec §6a 第 1 条），已从文件中删除。
- `select c from sbtest1 where id = ?`（`partial`）：Go 对超出范围的 id（2^63、2^64−1）给出 `TableDual` 计划，新栈这两个值报 1235（边界桩），不是计划错误。
- tpcc 的 `stock` 批量点查（`(s_w_id, s_i_id) IN (...)`，`partial`）：Go 有两个计划。普通的批次是 `Batch_Point_Get`；`ab tpcc` 的边界用例 `((1,0),(1,-1),(1,100001),(2,1),(1,100002))` 中相邻的键被范围构建器合并成区间，Go 改用 `TableReader` → `Projection`（下推到 TiKV）→ `TableRangeScan`。新栈只跑了前一个计划：后一条语句的规划在行构造函数（D08.9）的边界桩上报 1235（已在共享集群上核对），不是计划错误。
- integrationtest 部分不纳入：它用 fallback 模式，测试不断建表删表，SQL digest 不稳定。
- 一个工作负载整体没有结果算未完成（INCOMPLETE）；一致率下降已由逐条的棘轮覆盖，不另设阈值。
- 统计信息加载时机不同导致的翻转：两边的统计信息是各自异步加载的，同一条语句在一边用伪统计信息（EXPLAIN 中有 `stats:pseudo`）、另一边用真实统计信息时，计划可能不同，结果表现为 `mismatch` 或 `partial`。辨认方法：取两边该 plan digest 的 `PLAN` 列，若只有估算行数和 `stats:pseudo` 不同、算子相同或只有索引选择不同，先在两边 `ANALYZE TABLE` 后重跑该部分；重跑一致即属这一类，不列入文件。
- 历史窗口：每个部分开始时清空 statements summary（`tidb_enable_stmt_summary` 关再开），读取 `statements_summary_history`。默认保留 24 个 30 分钟的窗口（约 12 小时），超过这一时长的部分会丢掉最早的窗口，可能把 Go 跑过的 SQL digest 误判为没有结果（假红）。目前各部分都远短于 12 小时；以后若有更长的部分，先调大 `tidb_stmt_summary_history_size`。
- 从 `mismatch` 变成 `partial`（新栈不再有 Go 没有的计划）与从 `missing` 变成 `partial` 一样算改进，不算变坏。

## 3. 第二部分：statements summary 的最小移植（#863）

### 3.1 目标

新栈执行完的每条语句按 Go v8.5.8 的规则记入 statements summary（v1 内存表），`information_schema.statements_summary` 和 `statements_summary_history` 在新栈上读出与 Go 相同的列（名字、类型、长度、标志）和值。直接用途是读出新栈的 plan digest（§1.4、§2.2），供每周门禁比较。新栈没有采集的输入，其列在读取时明确报 `blocked`，不填 0（§3.4）。

### 3.2 范围（逐个 Go 函数）

| Go 文件 | 函数 | Rust |
|---|---|---|
| `pkg/util/stmtsummary/statement_summary.go` | `StmtDigestKey.Init`、`Hash`；`newStmtSummaryByDigestMap`；`stmtSummaryByDigestMap` 的 `AddStatement`、`Clear`、`clearInternal`、`SetMaxStmtCount`、`Enabled`、`EnabledInternal`、`refreshInterval`、`historySize`、`maxSQLLength`；`stmtSummaryByDigest` 的 `init`、`add`、`collectHistorySummaries`；`newStmtSummaryByDigestElement`；`stmtSummaryByDigestElement` 的 `add`、`onExpire`；`formatSQL`、`formatBackoffTypes`、`avgInt`、`avgFloat` | `tidb-observe::stmtsummary::statement_summary` |
| `pkg/util/stmtsummary/evicted.go` | `newStmtSummaryByDigestEvicted`、`AddEvicted`、`Clear`、`collectHistorySummaries`；`newStmtSummaryByDigestEvictedElement`、`addEvicted`、`matchAndAdd` | `tidb-observe::stmtsummary::evicted` |
| `pkg/util/stmtsummary/reader.go` | `NewStmtSummaryReader`、`GetStmtSummaryCurrentRows`、`GetStmtSummaryHistoryRows`、`SetChecker`、`getStmtByDigestRow`、`getStmtByDigestElementRow`、`getStmtByDigestHistoryRow`、`getStmtEvictedOtherRow`、`getStmtEvictedOtherHistoryRow`、`NewStmtSummaryChecker`、`isDigestValid`、`convertEmptyToNil`、`columnValueFactoryMap` | `tidb-observe::stmtsummary::reader` |
| `pkg/sessionctx/variable/sysvar.go` | `tidb_enable_stmt_summary`、`tidb_stmt_summary_internal_query`、`tidb_stmt_summary_refresh_interval`、`tidb_stmt_summary_history_size`、`tidb_stmt_summary_max_stmt_count`、`tidb_stmt_summary_max_sql_length` 的 `SetGlobal` | `tidb-sessionctx::variable::session_hooks_b2` |
| `pkg/infoschema/tables.go` | `stmtSummaryCols`（两张表的列定义） | `tidb-infoschema::memtables` |
| `pkg/parser/ast/ast.go`、`pkg/sessionctx/stmtctx/stmtctx.go` | `GetStmtLabel` | `tidb-parser::ast`、`tidb-sessionctx::stmtctx` |
| `pkg/executor/adapter.go` | `ExecStmt.SummaryStmt`、`ExecStmt.GetPlanDigest`；`Exec` / `PointGet` 中设置 `StmtType` 的部分 | `tidb-executor::adapter` |
| `pkg/planner/core/logical_plan_builder.go` 等 | `buildMemTable`（只到两张 statements summary 表）、`LogicalMemTable`（`PruneColumns`、`DeriveStats`、`FindBestTask`）、`PhysicalMemTable`（初始化、`ExplainInfo`、`AccessObject`） | `tidb-planner` |
| `pkg/planner/core/memtable_predicate_extractor.go` | `extractHelper` 的列提取（`extractColInConsExpr`、`extractColBinaryOpConsExpr`、`extractColOrExpr`、`extractCol`、`extractLikePatternCol` 中用到的部分）、`StatementsSummaryExtractor.Extract`、`ExplainInfo`、`extractStringFromStringSet` | `tidb-planner::core::memtable_predicate_extractor` |
| `pkg/executor/memtable_reader.go`、`infoschema_reader.go` | `MemTableReaderExec`、`stmtSummaryRetriever`（`initSummaryRowsReader`、`retrieve`）；`buildMemTable` 中这两张表的分支 | `tidb-executor::stmtsummary` |

不在本部分：statements summary v2（持久化，`tidb_stmt_summary_enable_persistent`，配置项默认关）；`statements_summary_evicted` 表；`cluster_` 前缀的集群表；其他内存表的 retriever；`slow_query`。这些读取都报 `blocked`（§3.4）。

### 3.3 设计

1. **记录位置**：与 Go 相同，`ExecStmt.FinishExecuteStmt` 在记录 `PrevStmt` 之前调 `SummaryStmt(succ)`；会话在语句开始时设置 `SessionVars.StartTime`（Go `session.go:2031`），作为 `FIRST_SEEN` / `LAST_SEEN` 的来源和 `GetTotalCostDuration` 的起点。
2. **StmtType**：Go 在 `Exec`、`PointGet`（执行器打开之后）和 `SummaryStmt` 中，`StmtType` 为空时设为 `GetStmtLabel`。执行器打开后语句上下文已经被共享（`Arc`），所以 `StatementContext.stmt_type` 放在锁里，用 `stmt_type()` / `set_stmt_type()` 读写（与 `TableIDs` 的处理相同）。
3. **map 与选项**：Go 的全局 `StmtSummaryByDigestMap` 是进程级单例，选项（开关、刷新间隔、历史数、最大语句数、SQL 最大长度、是否记内部语句）存在 map 自己的原子变量里，由系统变量的 `SetGlobal` 写入。Rust 中选项是 `tidb-sessionctx` 的原子变量（初值为 Go 的默认值），`SetGlobal` 写它；`Clear`、`clearInternal`、`SetMaxStmtCount` 这些需要 map 的副作用，通过 map 注册的 `MapOps` 接口调用（sessionctx 的层次低于 observe）。
4. **evicted 列表的游标**：Go 用 `*list.Element` 指向当前比较位置，元素被移出列表后指针变成"无主"。Rust 用索引写成 `Cursor::{Nil, At, Detached}`，`Detached` 对应 Go 指针所在元素已被删除的情况，该次调用到此为止，与 Go 的效果相同。
5. **读取**：`MemTableReaderExec` 在构建时取会话的用户、PROCESS 权限和时区（Go 在 `retrieve` 中从会话取，结果相同），每次 `retrieve` 最多 1024 行（`defaultRetrieveCount`）。`StatementsSummaryExtractor` 提取的 digest 集合传给读取器作 checker；`skip_request` 时返回空。
6. **计划**：`PhysicalMemTable` 不可缓存（Go `"PhysicalMemTable plan is un-cacheable"`），不读 TiKV；`EXPLAIN` 输出 `table:<name>` 以及提取器的 `digests: [...]` 或 `skip_request: true`。

### 3.4 列：已移植与边界

列定义（108 列）全部按 Go 的 `stmtSummaryCols`。新栈没有采集输入的列，读取器在创建时就拒绝（`NewStmtSummaryReader` 检查请求的列，查询报 `blocked`），不会出现 0：

| 列 | 块 | 原因 |
|---|---|---|
| `AVG_TIDB_CPU_TIME` | D14.2（Top SQL） | 不采集 TiDB 侧 CPU 时间（`AVG_TIKV_CPU_TIME` 已接上 `SQLCPUUsages.TikvCPUTime`，覆盖 coprocessor 与 `PointGet`/`BatchPointGet`） |
| `AVG_REQUEST_UNIT_READ` 等 6 个 RU / 排队列 | N10（资源管控） | 不采集 RU |

其余列（含 `PLAN`（PE-1，#879）、`BINARY_PLAN`（PE-2）、`PLAN_HINT`（§6，#878）、已由 #899 接上的 `AVG_PARSE_LATENCY`、`MAX_PARSE_LATENCY`、随后的 `AVG_KV_TIME`、`AVG_PD_TIME`、`AVG_BACKOFF_TOTAL_TIME`、`AVG_WRITE_SQL_RESP_TIME`、`AVG_TIKV_CPU_TIME`，以及已由 #878 接上 `SessionVars.mem_root` / `disk_root` 的 `AVG_MEM`、`MAX_MEM`、`AVG_DISK`、`MAX_DISK`）均按 Go 计算。因此 `SELECT *` 仍会报 `blocked`（剩余 7 个边界列）；门禁和测试只查需要的列。

### 3.5 已知差异

- **延迟含解析时间（#899 已消除差异）**：此前新栈未计时 `DurationParse`，总延迟比 Go 少解析时间；#899 接上 `DurationParse` 后，`GetTotalCostDuration = time.Since(StartTime) + DurationParse` 与 Go 完全一致（Go 同样在解析之后设 `StartTime`，再加 `DurationParse`）。
- **系统变量缓存重建不执行 `SetGlobal`**（#537）：其他节点修改这些全局变量后，本节点的缓存重建不调用 `SetGlobal` 钩子，选项要等本节点执行 `SET GLOBAL` 才生效。Go 由 `domain` 的 `NotifyUpdateSysVarCache` 调用钩子。门禁使用默认值，不受影响。`tidb_generate_binary_plan`（默认 ON）的钩子只写进程级开关 `GenerateBinaryPlan`（`sysvar.go:2814`），已加入启动和每次缓存重建都会运行的只读白名单（`sync_readonly_memory_globals`），所以 `BINARY_PLAN` 列与 Go 一样按全局值生成，不等 #537。
- **`isInternal` 照搬 Go**：Go 的 `stmtSummaryByDigest.isInternal` 从不置为 true，`clearInternal` 实际上不删任何行（`statement_summary.go`）。新栈照搬。
- **`PLAN` 中的内存列**：Go 只对没有内存跟踪器的算子写 `N/A`（`getRuntimeInfoStr`，`pkg/planner/core/common_plans.go:1085-1114`）；新栈没有语句内存跟踪器（D15.1），所以每个算子都是 `N/A`。这是用户看得到的文本差异，但无法在计划里逐列标成 `blocked`；随 D15.1 消失，记在 #878。
- **`COMMIT` 的 `PREV_SAMPLE_TEXT`（SL-3 已移植）**：与 Go 一样取 `SessionVars.PrevStmt`（`adapter.go:2028`），由 `updatePrevStmt`（`adapter.go:2202-2216`）在每条语句的 `LogSlowQuery`、`SummaryStmt` 之后设置，经 `FormatSQL` 截断并把换行、制表符换成空格。与 Go 的差异只在 `fallback` 模式：`PrevStmt` 与 `PrevStmtDigest` 一样只记新栈上执行完的语句（停在边界的语句两者都不改，见下一条），中间穿插原型执行的语句时，`COMMIT` 的行按新栈上最近执行完的语句分组并取它的文本（Go 取真正的前一条）。两者始终指向同一条语句，不会出现分组用一条、文本是另一条的情况。由测试 `commit_summary_samples_the_previous_statement` 固定（列名、类型与值整值比较）。
- **只记新栈执行完的语句**：回退到原型执行的语句不记入 summary（原型没有 statements summary）。在新栈上停在边界桩（`blocked`）的语句也不记，`PrevStmtDigest` 不变：回退模式下原型会再执行一次，记下来就多算一次 Go 没有的错误（`FinishExecuteStmt` 中的检查）。所以 `fallback` 模式下行数和计数只反映新栈执行的部分；中间穿插了原型执行的语句时，`PrevStmtDigest` 指向的是新栈上最近执行完的语句，下一条单独的 `COMMIT` 会按它分组（Go 按真正的前一条）。门禁用 `strict` 模式，不受影响。
- **边界检查提前到构建执行器时**：Go 在第一次 `retrieve`（Open 之后）创建读取器，未采集的列、evicted 表、cluster 表到那时才报错。新栈在构建 `MemTableReaderExec` 时先做同样的检查（`check_boundaries`），`blocked` 在 Open 之前返回，路由器还能回退；Open 之后才报会变成不能回退的错误。这只改变 `blocked` 出现的时机（这些列 Go 本身返回值，见 §3.4），不改变读到的行。

### 3.6 测试

- 单元测试：map 的添加、过期、淘汰（evicted 列表）、选项变化、读取器的各列和 checker（`crates/observe/src/stmtsummary/*_tests.rs`，按 Go `statement_summary_test.go`、`evicted_test.go`、`reader_test.go`）；提取器（`crates/planner`）；`MemTableReaderExec`（`crates/executor/src/stmtsummary.rs`）。
- 会话级测试 `uncollected_summary_column_stops_before_open_and_is_not_summarized`：读未采集的列在得到结果集之前返回 `blocked`（D15.1），该语句不记入 summary。
- 会话级测试 `finished_statements_are_read_back_from_statements_summary`（`crates/session/src/tests.rs`）：新栈执行两条 `select ?` 语句后，在新栈上读 `statements_summary`，检查 8 列的名字、类型、长度、标志、字符集，以及行的值；digest 与 plan digest 与 v8.5.8 服务器对同一语句的结果相同。
- govec：`explain` 领域新增 `stmtsummary_*` 记录（1028 条，与 §1.6 的 digest 记录一样放在 `explain` 领域，不另开领域：本块其余 390 个函数尚未移植），覆盖 `formatSQL`（含 `SetMaxSQLLength`、`maxSQLLength`）、`formatBackoffTypes`、`avgInt`、`avgFloat`、`convertEmptyToNil`、`StmtDigestKey.Init` / `Hash`；`crates/planner/tests/govec_explain.rs` 回放。`formatBackoffTypes` 的记录中次数互不相同：Go 对 map 的随机遍历结果做不稳定排序，次数相同时顺序不确定。`statement_summary.go` 中的其余函数（map 的状态机、绑定、RU）在豁免表中写明理由。

### 3.7 维护者已定

- 只做 v1 内存 map；v2（持久化）以后随 #855 做。
- converge 的范围是 `specs/D14.2-stmtsummary/functions.tsv` 的 `D14.2-SS`（`statement_summary.go`、`evicted.go`、`reader.go` 的 56 个函数，42 个移植，14 个写明不移植的理由）。
- 列定义全部移植，未采集的列在读取器创建时报 `blocked`，不在值上返回 0（§3.4）。
- `StatementContext.stmt_type` 改为加锁字段（§3.3 第 2 条）。
- 会话和规划器中已有的 `GetStmtLabel` 桩（`tidb-session::glue::get_stmt_label`、`plan_cache_utils::get_stmt_label`，D12.0）本部分不改：改了会让 SET / SHOW / USE 等语句在新栈上走得更远，属于路由变化，另开任务。

## 4. 第三部分：接上等 SQL digest 的边界（#864）

### 4.1 目标

§1 移植了 `parser.NormalizeDigest` 和语句上下文的 `SQLDigest` 之后，其他块里只因为"还没有 SQL digest"而停下或留空的地方，按 Go 接上。每处都调用已有的翻译（`tidb_parser::normalize_digest`、`StatementContext::sql_digest` / `init_sql_digest` / `get_plan_digest`），不另写。

### 4.2 接上的地方（逐个 Go 函数）

| Go 函数 | 所属块 | Rust 位置 | 以前 | 现在 |
|---|---|---|---|---|
| `ExecStmt.GetTextToLog`（`adapter.go:2164`） | D12.0 | `tidb-executor::adapter` | `tidb_redact_log=ON` 时 `blocked-by:D02.1` | `keepHint=false` 取 `StmtCtx.SQLDigest()` 的归一化文本；`keepHint=true` 仍是边界（见 4.3） |
| `ExecStmt.getLazyStmtText`（`adapter.go:2184`） | D12.0 | 同上 | `tidb_redact_log=ON` 时 `blocked-by:D02.1` | 照 Go：`SetText(SQLDigest 的归一化文本)`；statements summary 的 `QUERY_SAMPLE_TEXT` 随之与 Go 相同 |
| `checkPlanReplayerCaptureTask` / `checkPlanReplayerContinuesCapture`（`adapter.go:2297`、`2329`） | D12.0 | 同上 | 取 digest 处 `blocked-by:D02.1`（`plan_replayer_task_key`，已删） | 照 Go 用语句上下文的 SQL digest 和 plan digest 组成 key、匹配任务；匹配后停在 dump 任务的边界（`blocked-by:X`，不变） |
| `GeneratePlanCacheStmtWithAST`（`plan_cache_utils.go:135`） | D13.1 | `tidb-planner::core::plan_cache_utils` | `NormalizedSQL` / `SQLDigest` 为空（`blocked-by:D02.2`） | `parser.NormalizeDigest(prepared.Stmt.Text())`；Go 的 `Text()` 就是传进来的 `paramSQL`（`PrepareExec` 传 `stmt0.Text()`），用 `param_sql_text` |
| `ResetContextOfStmt` 的 `sc.InitSQLDigest`（`select.go:1055`） | D12.0 | `tidb-executor::select` | 两者为空，不设 | EXECUTE 时用预处理语句的归一化文本和 digest 初始化语句上下文 |
| `session.ExecuteStmt` 的 `SQLDigest`（`session.go:2047`、`2083`） | D05.3 | `tidb-session::session` | digest 传空串，`LazyTxn.onStmtStart` 直接返回 | 传 `digest.String()`：事务信息（`information_schema.tidb_trx` 的 `CURRENT_SQL_DIGEST` / `ALL_SQL_DIGESTS`）记下语句 digest |
| `session.SetProcessInfo` 的 `pi.Digest`（`session.go:1482`） | D05.3 | 同上 | 空串 | `StmtCtx.SQLDigest()` 的 digest（`information_schema.processlist` 的 `DIGEST`） |
| `StatementContext.GetResourceGroupTagger`（`stmtctx.go:868`） | D00.1 | `tidb-sessionctx::stmtctx` | 返回空 builder（#416） | 照 Go 设 plan digest（未算时为 nil），归一化文本非空时设 SQL digest；发往 TiKV 的 coprocessor 请求的 `ResourceGroupTag` 随之带上两个 digest，与 Go 相同 |
| `setOptionForTopSQL`（`select.go:1304`）与存储层 `SetOption(kv.ResourceGroupTagger)`（`snapshot.go:120`、`txn_driver.go:272`） | D12.2 / D07.1 | `tidb-executor::select`、`tidb-store::driver` | 空操作，点查 / 批量点查不向 TiKV 发送 tag（#874） | 照 Go 无条件调 `snapshot.SetOption(kv.ResourceGroupTagger, sc.GetResourceGroupTagger())`；`TikvSnapshot` / `TikvTxn` 经 `KVSnapshot` 存下 tagger，并在静态 `ResourceGroupTag` 为空时按请求首 key 用 `encode_tag_with_key` 编码 `Context.resource_group_tag`（`Get` 用 `k`，`BatchGet` 用 `keys[0]`，`Iter` / `IterReverse` 用 `start` / `end`），同一非 MaxTS 快照上索引 key 与行 key 切换时自动重建底层 client-rust 快照以更新 tag |

### 4.3 仍是边界的

- `GetTextToLog(keepHint=true)`：已移植（`tidb_parser::normalize_keep_hint` 与词法器 `keepHint` 模式；不再是边界）。
- `txnManager.OnStmtStart` 的事件名 `parser.Normalize(node.OriginalText(), ...)`：`Normalize` 已有，缺的是 Rust AST 节点上的 `OriginalText`（D02.2），事件名仍是语句种类（只进事务事件列表）。
- `session.ExecuteStmt` 中按 SQL digest 打开优化器 debug trace 的 plan replayer 检查（`session.go:2052-2065`）与 Top SQL 注册：会话没有 plan replayer 句柄（未移植），Top SQL 是本块后续部分；debug trace 本身在规划器是 `blocked-by:D02.2`。
- `setOptionForTopSQL` 中的 `sc.KvExecCounter`（`select.go:1313-1315`，`kv.RPCInterceptor`）：Top SQL 的 KV 执行计数器尚未移植，继续留空。
- runaway checker（N10）、悲观锁的 resource group tag（写路径）不变。`updatePrevStmt`（`SessionVars.PrevStmt`）已由 SL-3 移植（§5.5）。

### 4.4 已知差异

- `ResourceGroupTagBuilder` 保存 digest 的字节而不是 `*parser.Digest`（`EncodeTagWithKey` 只读字节）；空字节与 Go 的 nil digest 一样不写进 tag（Go 中非 nil 的 digest 一定是 32 字节的 SHA-256，只有 `NewDigest(nil)` 的字节为 nil）。
- **跨多表 / 多物理分区的单次 `BatchGet` 或 `Scan` 的 tag**（`client-go` `txnsnapshot/snapshot.go:619-621`、`scan.go:261-263`，跟踪于 `dulao5/client-rust#126`）：Go 的 `client-go` 对每个 region 的 RPC 分别调用 `resourceGroupTagger(req)`，以该 region 的 `req.Keys[0]` / `sreq.StartKey` 决定 `table_id` 和 `label`；`client-rust` 目前在 `TransactionOptions` / `ScanOptions` 上只接受静态 `resource_group_tag: Vec<u8>`，因此 `KVSnapshot::batch_get` 与 `scan_stream_with_context` 按整次调用的首 key（`keys[0]`，或扫描起点 `start` / 反向 `end`）编码一次 tag。对非分区表及单分区上的点查与批量点查（含唯一索引两阶段：第一阶段全索引 key、第二阶段全行 key），所有 key 具有相同的 `(table_id, label)`，发往 TiKV 的字节与 Go 逐字节一致；若单次 `BatchGet` 或 `Scan` 跨多个物理分区 / 不同表且落在不同 region，后续 region 会复用首 key 的 `(table_id, label)`（两个 digest 仍相同）。这是内部可观测标签差异，不影响查询结果。

### 4.5 测试

- `tidb-executor` `adapter::tests::text_to_log_with_redact_on_is_the_normalized_sql`：OFF / MARKER / ON 三种模式下整串比较日志文本；ON 时 `GetOriginalSQL` 与 `GetTextToLog(false)` 等于 `StmtCtx.SQLDigest`，`GetTextToLog(true)` 等于 `parser.NormalizeKeepHint`（保留优化器 hint）。
- `adapter::tests::plan_replayer_capture_stops_only_with_a_matching_task`：不匹配的任务（别的 SQL digest、同 SQL digest 不同 plan digest）语句照常执行；匹配（`*` 或本语句的 plan digest）时在构建执行器之前停在 dump 任务的边界（`X`），point get 快速路径在读 start ts 之前停下；连续采集对已采过的 key 不再发送。
- `tidb-sessionctx` `resource_group_tagger_carries_the_digests`：没有文本、没有 plan digest 时两者都不设；有时 tag 的编码整串等于手工编码的 `tipb.ResourceGroupTag`。
- `tidb-session` `statement_sql_digest_reaches_the_process_info_and_execute`：`SELECT 1` 的 process info digest 等于 Go v8.5.8 服务器给出的 digest；PREPARE 存下的归一化文本和 digest 整值比较；EXECUTE 取预处理语句里存的值（`InitSQLDigest`），不重新归一化。
- `tidb-session` `resource_group_tag_reaches_mock_store_on_cop_point_get_and_batch_point_get`（#874）：通过 mock store 实际执行 coprocessor 范围查询、主键 / 唯一索引点查（文本与预处理快速路径，含缓存执行器复用）、主键 / 唯一索引批量点查，核对返回行与列元数据，并验证发往 mock store 的真实请求携带完整的 `tipb.ResourceGroupTag`（SQL digest、plan digest、`table_id` 与 row/index `label`，逐字节一致）。
- `tidb-store` `scanner_stream::resource_group_tagger_wire_bytes_on_get_batch_get_and_scan` 与 `tikv::tests`（#874）：经内存 gRPC mock TiKV 验证 `TikvSnapshot` / `TikvTxn` 的 `Get`、`BatchGet`、`Iter` / `IterReverse` 在真实 `kvrpcpb::Context.resource_group_tag` 线上字节、同一非 MaxTS 快照从索引 key 切到行 key 时重建更新 tag、以及静态 `ResourceGroupTag` 优先于动态 `ResourceGroupTagger`。
- 实机 playground 端到端对照（patched TiKV，`crates/store/tests/resource_group_tag_e2e.rs` 的 `live_playground_resource_group_tag_matches_go_byte_for_byte`，`#[ignore]`，#874）：订阅 TiKV 的 `ResourceMeteringPubSub::Subscribe`，对比 Go v8.5.8 与 `tidb-rs --new-stack=strict` 在点查（主键与唯一索引，含自动提交 MaxTS 与显式事务非 MaxTS）、批量点查（主键与唯一索引）及 coprocessor 范围查询上到达 TiKV 的 9 条原始 `resource_group_tag` 字节逐字节一致。
- 没有新的 govec 记录：用到的纯函数（`NormalizeDigest`、`DigestNormalized`）已由 `explain` 领域的 `sql_digest` 记录覆盖；本部分改的都是调用处。

### 4.6 维护者已定

- `GetResourceGroupTagger` 原计划随 Top SQL 做（tasks.md P1-1b）。Go 中它不受 Top SQL 开关控制，只缺 digest，所以在本部分照 Go 接上；它改变发往 TiKV 的请求字节，但方向是与 Go 一致（D07.3 的临时缺口 #416 第 1、2 条）。#416 第 3 条（govec `request_builder` 记录改为全字节比较）不在本部分：现有 Go 记录的 builder 不带 digest，要在 tracker 生成器中加带 digest 的记录。
- 桩棘轮只降：去掉 `plan_replayer_task_key` 和 `getLazyStmtText` 两处 `D02.1` 边界、`GeneratePlanCacheStmtWithAST` 一处 `D02.2` 桩注释；`GetTextToLog` 的边界从"redact ON"缩小到"redact ON 且 keepHint"，块号改为 `NormalizeKeepHint` 所属的 D02.2。

## 5. 第四部分：slow log 与可观测输出的逐字段比较（#855，设计）

本节只是设计和切分，代码按 §5.5 的各部分分别提交。编号接在 §4（#864 接上等 SQL digest 的边界）之后。

### 5.1 目标

新栈执行完的语句按 Go v8.5.8 的规则写 slow log，格式逐行与 Go 相同；`Plan`、`Plan_digest`、`Binary_plan` 三个字段与 Go 一致；statements summary 的 `PLAN`、`BINARY_PLAN` 列解除边界（§3.4）。然后在每周测试中把两边设成 `tidb_slow_log_threshold=0`（`long_query_time` 在 TiDB 中是 noop 变量），跑同一负载，逐条、逐字段比较 slow log 和 statements summary，得到字段一致率，不一致的项列在只减不增的期望文件中（与 §2 的计划一致率门禁同一套做法）。

### 5.2 Go 的行为（v8.5.8，逐项核对源码）

**写入的时机和条件**（`pkg/executor/adapter.go`）：

- 调用处只有两个：`ExecStmt.FinishExecuteStmt`（`adapter.go:1566`，在 `SummaryStmt` 之前、`updatePrevStmt` 之前调用 `LogSlowQuery`，`adapter.go:1597-1598`）和 `recordSet.OnFetchReturned`（`adapter.go:235-237`，游标取数时，`hasMoreResults=true`）。
- `ExecStmt.LogSlowQuery`（`adapter.go:1769-1868`）：
  1. 先写 `StmtCtx.ExecSuccess`、`ExecRetryCount`（`adapter.go:1777-1778`）。
  2. 语句带 `WRITE_SLOW_LOG` hint（`StmtCtx.WriteSlowLog`，`pkg/util/hint/hint.go:133`、`343`）时直接写，不看开关和阈值。否则：`tidb_enable_slow_log` 关闭且日志级别不是 debug、Go 运行时 trace 未开启时返回（`adapter.go:1779-1784`）；当前会话的有效规则字段（`tidb_slow_log_rules`，会话级、按连接号、全局三层合并）非空时**只按规则**判断（`ShouldWriteSlowLog`），否则按阈值判断 `GetTotalCostDuration() >= tidb_slow_log_threshold`（`adapter.go:1785-1797`）。阈值为 0 时每条语句都写，包括内部 SQL（`Is_internal: true`）。
  3. 限流：`GlobalSlowLogRateLimiter.Allow()` 不通过时，用每分钟最多一条的采样日志写 `"slow log skipped due to rate limiting"`（字段 `tidb_slow_log_max_per_sec`）后返回（`adapter.go:1800-1803`，`adapter_slow_log.go:46`）。限流对带 hint 的语句同样生效。
  4. `SetSlowLogItems` 填齐各项（`adapter_slow_log.go:190-277`），`SessionVars.SlowLogFormat` 生成文本（`pkg/sessionctx/variable/slow_log.go:316-537`），`logutil.SlowQueryLogger.Warn` 写出（`adapter.go:1817-1818`）。
  5. 只有真正命中（不是 debug 级别强制写）时才记指标（`TotalQueryProcHistogram*`、`TotalCopProcHistogram*`、`TotalCopWaitHistogram*`、`CopMVCCRatioHistogramGeneral`）并调用 `Domain.LogSlowQuery`（内存中的 top-N，供 `ADMIN SHOW SLOW`，`adapter.go:1823-1867`，`pkg/domain/domain.go:864`、`topn_slow_query.go`）。
- 规则：`PrepareSlowLogItemsForRules` / `Match` / `ShouldWriteSlowLog` / `CompleteSlowLogItemsForRules`（`adapter_slow_log.go:91-187`），字段访问器表 `SlowLogRuleFieldAccessors`（`slow_log.go:665-915`，`Plan_digest` 的访问器在 `adapter_slow_log.go:33-44` 的 `init` 中注册）。规则中条件之间是"与"，规则之间是"或"。

**文件与格式**：

- `SlowQueryLogger` 是单独的 zap logger（`pkg/util/logutil/log.go:122`、`152`）：复制主日志的配置，级别固定为默认级别，`log.slow-query-file`（配置默认 `tidb-slow.log`，`pkg/config/config.go:943`）非空时写到这个文件，为空时与主日志同一文件（`pkg/util/logutil/slow_query_logger.go:47-59`）；编码器只写两行：`# Time: <RFC3339Nano 本地时区>` 和消息本身（`slow_query_logger.go:63-68`，`log.go:113`）。
- `SlowLogFormat` 的输出顺序（`slow_log.go:316-537`；`writeSlowLogItem` 写成 `# <名字>: <值>\n`，`slow_log.go:540-542`）见 §5.3 的表。数字一律用 `strconv.FormatFloat(秒, 'f', -1, 64)`；文本最后是 `FormatSQL(GetTextToLog(true))`，不以 `;` 结尾时补 `;`（`slow_log.go:531-534`）。`CurrentDBChanged` 时在 SQL 之前写 `use <db>;` 并清掉标志（`slow_log.go:526-529`；标志只由 `USE` 设置，`pkg/executor/simple.go:604`）。
- 执行明细行是 `execdetails.ExecDetails.String()`（`pkg/util/execdetails/execdetails.go:200-313`），为空时不写这一行（`slow_log.go:364-368`）。

**计划字段**：

- `Plan`：`tidb_record_plan_in_slow_log`（默认 1）关闭时为空；否则 `getEncodedPlan(stmtCtx, false)`，外面包上 `tidb_decode_plan('...')`（`adapter.go:1939-1949`，`slow_log.go:109`、`113`）。`getEncodedPlan`（`adapter.go:1964-1993`）用 `getFlatPlan` 和 `plannercore.EncodeFlatPlan`（`pkg/planner/core/encode.go:32-96`，`encodeFlatPlanTree` 在 `encode.go:98-139`），结果缓存在语句上下文（`SetEncodedPlan`）。每个算子一行 `plancodec.EncodePlanNode`（`pkg/util/plancodec/codec.go:345-373`）：深度、`<类型 ID>_<plan id><label>`、任务类型（`EncodeTaskType`，`codec.go:399-404`，与归一化用的不同，TiKV 也写 store 类型）、估计行数（整数不带小数，否则两位）、`ExplainInfo`（制表符和换行转义），有运行时信息时再加 actRows、执行信息、内存、磁盘（`getRuntimeInfoStr`，`pkg/planner/core/common_plans.go:1085-1114`）。整段用 snappy 压缩后 base64（`plancodec.Compress`，`codec.go:432-435`，`github.com/golang/snappy v1.0.0`）。`InExecute`（EXPLAIN FOR 中的 EXECUTE）时为空。
- `Plan_digest`：`GetPlanDigest`（`adapter.go:1952-1962`，§1 已移植）。
- `Binary_plan`：全局变量 `tidb_generate_binary_plan`（默认 ON，`sysvar.go:2814`）打开时 `getBinaryPlan`（`adapter.go:1926-1937`）→ `BinaryPlanStrFromFlatPlan`（`common_plans.go:1238-1249`，`binaryDataFromFlatPlan` / `binaryOpTreeFromFlatOps` / `binaryOpFromFlatOp` 在 `common_plans.go:1251-1378`）：`tipb.ExplainData` 序列化后同样 snappy + base64，包上 `tidb_decode_binary_plan('...')`（`adapter_slow_log.go:226-232`）。其中有代价（`getPlanCost`）和运行时信息。
- statements summary 的 `PLAN`、`PLAN_HINT`、`BINARY_PLAN` 来自同一套函数：`ExecStmt.GetEncodedPlan`（`adapter.go:2131`，`genHint = !InRestrictedSQL`，要 `GenHintsFromFlatPlan`，`pkg/planner/core/hint_utils.go:29`）和 `ExecStmt.GetBinaryPlan`（`adapter.go:2147`）。

**相关变量和配置**：

| 名字 | 作用域 / 默认 | Go 位置 | 作用 |
|---|---|---|---|
| `tidb_slow_log_threshold` | INSTANCE，300（ms） | `sysvar.go:472`，`logutil/log.go:44` | 阈值，写到 `config.Instance.SlowThreshold` |
| `tidb_enable_slow_log` | INSTANCE，ON | `sysvar.go:485` | 开关 |
| `tidb_record_plan_in_slow_log` | INSTANCE，ON | `sysvar.go:478` | 是否写 `Plan` |
| `tidb_generate_binary_plan` | GLOBAL，ON | `sysvar.go:2814`，`session.go:3375` | 是否写 `Binary_plan`（也管 summary 的 `BINARY_PLAN`） |
| `tidb_query_log_max_len` | GLOBAL，4096 | `sysvar.go:1333` | `FormatSQL` 截断长度（`adapter.go:1484-1502`） |
| `tidb_redact_log` | GLOBAL/SESSION，OFF | `sysvar.go:2571` | ON 时文本是 `NormalizeKeepHint`（`adapter.go:2164-2180`，`pkg/parser/digester.go:117`） |
| `tidb_slow_log_rules` | GLOBAL/SESSION，空 | `sysvar.go:3676-3702` | 规则（解析已移植，见 §5.3） |
| `tidb_slow_log_max_per_sec` | GLOBAL，0（不限） | `sysvar.go:3704-3727`，`tidb_vars.go:1732` | 限流 |
| `tidb_slow_query_file` | SESSION | `sysvar.go:318`，`session.go:1206`、`2270` | 只给 `information_schema.slow_query` 读文件用，不影响写 |
| `log.slow-query-file` | 配置，`tidb-slow.log` | `config.go:492`、`943` | 写到哪个文件 |
| `tidb_slow_txn_log_threshold` | SESSION，0 | `sysvar.go:466`，`pkg/session/txnmanager.go:183` | 不属于 slow log：慢事务写主日志 `"slow transaction"`，已在 `tidb-session::txnmanager` 移植 |

**不在本节范围**（只做清点）：`information_schema.slow_query` / `cluster_slow_query` 的读取（`pkg/executor/slow_query.go`，1286 行，属于 D12.13 内存表读取）；`ADMIN SHOW SLOW` 与 `Domain` 的 top-N（`show_slow_queries.go`、`topn_slow_query.go`，读取端属于 D12.12）；慢事务日志（D07.3，已有）。比较工具直接读两边的日志文件，不需要 `slow_query` 表。

### 5.3 字段清单：Go 的来源与新栈现状

按 `SlowLogFormat` 的输出顺序。"现状"一列：**有** = 输入已移植并在新栈上填写；**无关** = Go 的条件在新栈执行的语句上不会成立；**本块** = 本块要做（§5.5）；**边界** = 等其他块，写法见 §5.4。

| # | 字段 | Go（`slow_log.go` 行，输入来源） | 新栈现状 |
|---|---|---|---|
| 1 | `Time` | `slow_query_logger.go:65` | 本块：`tidb-log` 只预留了 sink（`crates/log/src/logger.rs:70-77`、`383-386`），没有 slow log 编码器 |
| 2 | `Txn_start_ts` | 319；`txnTS`，为 0 时取 `TxnCtx.StaleReadTs`（`adapter_slow_log.go:239-242`） | 有（`finish_execute_stmt` 的 `txn_ts`，`stale_read_ts`） |
| 3–4 | `Keyspace_name`、`Keyspace_ID` | 320-323，只在设置了 keyspace 时 | 无关（新栈不支持 keyspace，未核对） |
| 5 | `User@Host` | 325-331；`User`、`ConnectionInfo.ClientIP` | 有 |
| 6 | `Conn_ID` | 332-334 | 有 |
| 7 | `Session_alias` | 335-337 | 有 |
| 8–9 | `Exec_retry_time`、`Exec_retry_count` | 338-348，次数 > 0 时 | 有（`ExecStmt.retry_count`；只读语句不重试） |
| 10 | `Query_time` | 349；`GetTotalCostDuration`（`session.go:2014`） | 有（#899 接上 `DurationParse` 后已含解析时间，与 Go 一致） |
| 11 | `Parse_time` | 350；`DurationParse` | 有（#899：`TiDBContext::parse_bytes`、`PocSessionCtx::parse_bytes`、`Router::query_inner` 计时写入 `SessionVars.duration_parse`，`FinishExecuteStmt` 清零） |
| 12 | `Compile_time` | 351 | 有（`crates/session/src/session.rs:3137`） |
| 13 | `Rewrite_time` | 353-354；`RewritePhaseInfo.DurationRewrite` | 有（`crates/planner/src/optimize.rs:547` 等） |
| 14–15 | `Preproc_subqueries`、`Preproc_subqueries_time` | 355-358，> 0 时；由 `EvalSubqueryFirstRow` 累加（`pkg/executor/select.go:605-606`） | 无关：优化时求值的非关联子查询没有移植，这类语句不在新栈上执行 |
| 16 | `Optimize_time` | 361 | 有（`optimize.rs:634`） |
| 17 | `Wait_TS` | 362 | 有（`crates/session/src/txn.rs:428`） |
| 18 | 执行明细行（`Cop_time`、`Process_time`、`Wait_time`、`Backoff_time`、`Request_count`、`Process_keys`、`Total_keys`、`Get_snapshot_time`、`Rocksdb_*`；提交相关的项只在写事务出现） | 364-368；`StmtCtx.GetExecDetails()` | 有：`ExecDetails.String` 已移植（`crates/execdetails/src/execdetails.rs`），coprocessor 读取合并明细（`crates/store/src/distsql/select_result.rs:676`、`1010`）；point get / batch point get 的明细未核对 |
| 19 | `DB` | 370-372 | 有 |
| 20 | `Index_names` | 373-375；去重在 `adapter_slow_log.go:198-217` | 有（`append_index_name`，`crates/executor/src/builder.rs:1913` 等） |
| 21 | `Is_internal` | 377 | 有 |
| 22 | `Digest` | 378-380；`StmtCtx.SQLDigest()` | 有（§1） |
| 23 | `Stats` | 381-399；`UsedStatsInfo`，`WriteToSlowLog` | 有（`UsedStatsInfoForTable.WriteToSlowLog` 已移植；规划器记录用到的统计信息，`crates/planner/src/cardinality/trace.rs:72`），逐表的内容未与 Go 核对 |
| 24 | `Num_cop_tasks` | 401 | 有（`SyncExecDetails.CopTasksDetails`） |
| 25–27 | `Cop_proc_*`、`Cop_wait_*`、`Cop_backoff_<类型>_*` | 402-446 | 有；backoff 的类型名来自 client-rust 适配层，是否与 client-go 的名字相同未核对 |
| 28 | `Mem_max` | 449-451，> 0 时；`MemTracker.MaxConsumed()` | 有（`SessionVars.mem_root.max_consumed()`，与 Go 同样仅在 > 0 时写；字节口径差异见 §5.7） |
| 29 | `Disk_max` | 452-454，> 0 时；`DiskTracker.MaxConsumed()` | 有（`SessionVars.disk_root.max_consumed()`，与 Go 同样仅在 > 0 时写；字节口径差异见 §5.7） |
| 30 | `Prepared` | 456；`a.isPreparedStmt` | 有 |
| 31 | `Plan_from_cache` | 457 | 有（实例级计划缓存的差异见 §5.7） |
| 32 | `Plan_from_binding` | 458 | 有 |
| 33 | `Has_more_results` | 459 | 有 |
| 34–36 | `KV_total`、`PD_total`、`Backoff_total` | 281-291，**总是写**；上下文里 client-go 的 `util.ExecDetails`（`pkg/server/conn.go:2113`、`conn_stmt.go:237` 放入） | 有（#899：`client-rust` 任务局部 `ExecDetails` 钩子 + `tidb-kv` `Context.exec_details` + `CtxOracle` / `DistSQLContext` / `ExecCtx::kv_context`，每条语句开始重置） |
| 37 | `Write_sql_response_total` | 461，**总是写**；上下文里的 `StmtExecDetails`（`conn.go:2112`） | 本块：服务器已在 `crates/server/src/conn.rs:2490-2505` 累计，只差传给 `ExecStmt` |
| 38 | `Result_rows` | 462；`GetResultRowsCount`（`adapter.go:1898`） | 有 |
| 39 | `Warnings` | 463-472；JSON，`SetEscapeHTML(false)` | 有（`collect_warnings_for_slow_log`，`crates/sessionctx/src/variable/slow_log.rs:44`）；JSON 编码本块做 |
| 40 | `Succ` | 473 | 有 |
| 41 | `IsExplicitTxn` | 474 | 有 |
| 42 | `IsSyncStatsFailed` | 475 | 有 |
| 43 | `IsWriteCacheTable` | 476-478，`WaitLockLeaseTime > 0` 时 | 无关（写缓存表） |
| 44 | `Plan` | 479-481 | 本块：`EncodeFlatPlan`、`EncodePlanNode`、`EncodeTaskType`、`Compress` 都没有移植（`tidb-observe::plancodec` 只有归一化部分）；语句上下文已有 `encoded_plan` 槽位（`crates/sessionctx/src/stmtctx.rs:1450-1460`） |
| 45 | `Plan_digest` | 482-484 | 有（§1） |
| 46 | `Binary_plan` | 485-487 | 本块：`BinaryPlanStrFromFlatPlan` 等没有移植；槽位已有（`stmtctx.rs:1333-1342`） |
| 47 | `Resource_group` | 489-491 | 有（`StmtCtx.resource_group_name`） |
| 48–50 | `Request_unit_read`、`Request_unit_write`、`Time_queued_by_rc` | 492-502，> 0 时 | 边界 N10（资源管控） |
| 51 | `Tidb_cpu_time` | 503-505，> 0 时；`SQLCPUUsages` | 边界 D14.2（Top SQL，本块后续部分；与 §3.4 相同） |
| 52 | `Tikv_cpu_time` | 506-508，> 0 时；`SQLCPUUsages` | 有（coprocessor 经 `select_result`，`PointGet` / `BatchPointGet` 经每快照 `SnapshotRuntimeStats.GetTimeDetail().ProcessTime` 在 `Close` 合并） |
| 53–54 | `Storage_from_kv`、`Storage_from_mpp` | 509-510 | 有（执行器构建时设置） |
| 55 | `Session_connect_attrs` | 511-521；JSON | 有（`ConnectionInfo.attributes`）；JSON 编码本块做 |
| 56 | `Prev_stmt` | 522-524，只在 `COMMIT` 且有 `PrevStmt` 时 | 有（SL-3：`updatePrevStmt`、`SessionVars.prev_stmt`；设计时是桩） |
| 57 | `use <db>;` | 526-529 | 有（`USE` / `COM_INIT_DB` 经 `SimpleExec::execute_use` 在新栈执行并维护 `current_db_changed`；不再进 `Blocked_fields`） |
| 58 | SQL 文本 | 531-534；`FormatSQL(GetTextToLog(true))` | 有（`format_sql`、`get_text_to_log`、`parser.NormalizeKeepHint`，`tidb_redact_log=ON` 下保留优化器 hint 并脱敏字面量） |

合计 58 项：有 37，无关 5，本块要做 5（`Time`、`Write_sql_response_total`、`Plan`、`Binary_plan`、`Prev_stmt`），边界 11（D05.3 一项、D15.1 两项、D07.2 三项、N10 三项、Top SQL 两项；`use <db>;` 已随新栈 `USE` / `COM_INIT_DB` 解除，`tidb_redact_log=ON` SQL 文本已随 `NormalizeKeepHint` 解除）。

已有的周边代码：`CollectWarningsForSlowLog`、规则的匹配辅助函数（`crates/sessionctx/src/variable/slow_log.rs`）、规则的解析与 `tidb_slow_log_rules` 的读写（`slow_log_rules.rs`、`session_hooks_state.rs:715-760`）、上面各变量的钩子（`session_hooks_ext.rs:180-215` 等）、限流的参数（`hook_state.rs` 的 `GlobalSlowLogRateLimit` / `Burst`，没有限流器本身）、`FormatSQL`（`adapter.rs:1494`）。调用处：`recordSet.OnFetchReturned` 是空桩（`adapter.rs:204-209`），`finish_execute_stmt` 中只有注释（`adapter.rs:978-979`）。

### 5.4 未采集的字段怎么写

`LogSlowQuery` 在语句执行完之后才运行，不能返回 `blocked` 让路由器回退，也不能让已经成功的语句失败。Go 的字段分两种：

- 总是写的（`Parse_time`、`KV_total`、`PD_total`、`Backoff_total`）：写 0 就是静默的默认值（CLAUDE.md 规则 3）。
- 大于 0 才写的（`Mem_max`、`Disk_max`、RU 三项、CPU 两项）和 `use <db>;`：不写与 Go 的"值为 0"无法区分，同样是静默的。

负责人已定（2026-12-07，§5.9 第 1 条选 A）：这些字段**不写**，在 `Succ` 之前（Go 的格式里没有的位置）加一行 `# Blocked_fields: Parse_time,KV_total,...`，列出本条记录中因边界没有写的字段名（只列这条记录 Go 会写或可能写的项）；列表为空时不写这一行。剩下哪些字段由跟踪 issue #878 逐项勾选，全部勾完才关闭。SL-1 加测试 `slow_query_reader_ignores_blocked_fields_line`：Go 的 `slow_query` 表读取器读含这一行的文件时不报错、不产生 warning。理由：

- Go 自己的 `slow_query` 读取器遇到不认识的字段名直接跳过（`pkg/executor/slow_query.go:750-765`，`factory == nil` 时返回 `true`），文件仍能被 Go 的 `information_schema.slow_query` 和按 Go 格式解析的工具读取；
- 写 `# KV_total: blocked` 之类的值会让 Go 的读取器对每条记录报 "Parse slow log ... failed" 警告（`slow_query.go:766-770`，记录本身保留）；
- 每个边界块完成时从这一行中去掉对应的名字，最后整行消失，与 Go 一致；
- 比较工具（§5.6）把这一行中的字段计为 `blocked`，与真正的不一致分开统计。

`tidb_slow_log_rules` 中引用了未采集字段的规则：宪章第五条（不支持的取值报明确的错误），不按 0 匹配。在 tidb-rs 上执行的 `SET [GLOBAL|SESSION] tidb_slow_log_rules` 返回 `blocked`（错误 1235）；从集群读来的值（Go TiDB 设置的全局规则：会话加载全局变量、sysvar 缓存重建）照 Go 接受，规则生效，由执行前的边界处理：生效的规则（会话的、本连接的全局规则、集群的全局规则）引用了未采集字段时，语句在执行之前返回 `blocked`（回退模式交给原型，strict 模式报 1235），不在执行之后（写 slow log 时）报（维护者已定，§5.8）。

### 5.5 切分（按依赖顺序）

每部分一个 tracker PR + 一个 tidb-rs PR。测试名按含义命名，不含项目编号。

| 部分 | 内容（Go 函数） | 依赖 | 完成条件与测试 |
|---|---|---|---|
| PE-1 计划编码 | `golang/snappy` v1.0.0 的 `Encode`（`encode.go`、`encode_other.go`，`go-dep` L1）；`plancodec.EncodePlanNode`、`escapeString`、`encodeID`、`EncodeTaskType`、`Compress`；`plannercore.EncodeFlatPlan`、`encodeFlatPlanTree`；`ExecStmt` 的 `getEncodedPlan`（`genHint=false` 分支）、`getPlanTree`、`GetEncodedPlan` | §1（已完成） | govec `explain` 领域新增 `plan_encode` 记录（EXPLAIN 记录用到的 SELECT，未执行、无运行时信息时的整串编码）与 `snappy` 记录（含 golang/snappy 的 golden 输入）；`plan_encode_matches_go_records`、`snappy_encode_matches_go_golden`；statements summary 的 `PLAN` 列解除边界（§3.4），`plan_column_is_read_back_from_statements_summary`（整值比较） |
| PE-2 二进制计划 | `BinaryPlanStrFromFlatPlan`、`binaryDataFromFlatPlan`、`binaryOpTreeFromFlatOps`、`binaryOpFromFlatOp`；`getBinaryPlan`、`ExecStmt.GetBinaryPlan` | PE-1 | govec 记录 `binary_plan`（`tipb.ExplainData` 序列化字节）；`binary_plan_matches_go_records`；summary 的 `BINARY_PLAN` 解除边界 |
| WK-1 summary 的计划比较 | 比较工具的 statements summary 部分（§5.6 第 5 条），接进每周测试的 `tpch`、`tpcc`、`ab` | PE-1（`BINARY_PLAN` 待 PE-2） | `tools/weekly/test_report.py` 新增用例；本地对一次 TPC-H SF1 跑出期望文件 |
| SL-1 slow log 写出 | `slowLogEncoder`、`newSlowQueryLogger` / `newSlowQueryLogConfig`；`SlowLogFormat`、`writeSlowLogItem`、`kvExecDetailFormat`、`SlowQueryLogItems`；`SetSlowLogItems`、`CompleteSlowLogItemsForRules`、`SlowLogRuleFieldAccessors` 的 `Setter`；`LogSlowQuery` 的阈值路径（含 hint、开关、指标）；`recordSet.OnFetchReturned`；`StmtExecDetails` 传给 `ExecStmt`；§5.4 的 `Blocked_fields` | PE-1、PE-2 | `slow_log_format_matches_go_text`（Go `slow_log_test.go` 的用例，整段文本比较）；会话级 `slow_log_entry_is_written_with_threshold_zero`（新栈执行一条 SELECT，读 sink，整条记录比较，时间类字段替换后比较）；`uncollected_fields_are_listed_not_written`；`blocked_statement_is_not_slow_logged`；生产调用路径：`finish_execute_stmt`（`--new-stack fallback|strict`） |
| WK-2 slow log 比较 | 比较工具的 slow log 部分（§5.6），`tools/weekly/slowlog-expected.json` | SL-1 | 同 WK-1；本地跑出期望文件 |
| SL-2 规则与限流 | `PrepareSlowLogItemsForRules`、`updateAllRuleFields`、`mergeConditionFields`、`Match`、`ShouldWriteSlowLog`、各访问器的 `Match`；`golang.org/x/time/rate` 的 `Limiter.Allow`（`go-dep`）、采样日志 `SampleLoggerFactory`；§5.4 的 `SET` 检查与执行前的边界 | SL-1 | Go `adapter_test.go`、`session_test.go` 中规则的用例；`slow_log_rule_on_uncollected_field_is_rejected`；会话级 `uncollected_global_slow_log_rule_blocks_statements_before_execution`、`collected_global_slow_log_rule_runs_and_logs`；`rate_limited_slow_log_writes_one_sample_message` |
| SL-3 前一条语句 | `ExecStmt.updatePrevStmt`、`SessionVars.PrevStmt`；`Prev_stmt` 字段与 summary 的 `PREV_SAMPLE_TEXT`（§3.5 第四条）；`autoCommitAfterStmt` 中 `COMMIT` 提交失败时的 `previous statement: ...` 注解（`tidb.go:342`） | SL-1 | 会话级 `commit_slow_log_carries_prev_stmt`（整条记录比较）、`commit_summary_samples_the_previous_statement`、`failed_commit_names_the_previous_statement`；`COMMIT` 已经走新栈（路由器的 `candidate` 接受 `COMMIT`），能观察到的范围见 §5.7 |
| 以后 | `Domain.LogSlowQuery` 与 top-N（随 `ADMIN SHOW SLOW`，D12.12）；`slow_query` 表（D12.13）（`PLAN_HINT` 与 `EXPLAIN FORMAT='hint'` 已独立为 §6，#878） | — | 不在 #855 |

边界项随各自的块解除：`Parse_time`（D05.3）、`Mem_max` / `Disk_max`（D15.1）、`KV_total` 等（D07.2）、RU（N10）、CPU（Top SQL）、`use <db>;`（D12.12）、redact ON 的文本（D02.2）。每个块完成时：从 `Blocked_fields` 中去掉、在比较工具的期望文件中消失（改善会被报告）。

`Domain.LogSlowQuery` 的调用处在 SL-1 写成 `// glue: stub of Domain.LogSlowQuery, blocked-by:D12.12`：唯一的读取者 `ADMIN SHOW SLOW` 不在新栈上，存下来也看不到。

### 5.6 比较方法（#855 的指标）

1. **设置**：每周测试中同一份数据上 Go 与 `--new-stack=strict` 的 tidb-rs 并排（与 §2.3 相同的 `tpch`、`tpcc`、`ab` 部分）。部分开始时在**两个服务器上分别**执行 `SET GLOBAL tidb_slow_log_threshold = 0`（INSTANCE 作用域，只影响所连的那一台），并读回确认；读不回 0 算未完成（INCOMPLETE）。这个变量是实例级、不持久化的：tidb-rs 每次重启后（每个部分各自启动服务器）都要重新设置。tidb-rs 的 slow log 路径由启动参数给出，Go 的从 `SELECT @@tidb_slow_query_file` 读（默认等于配置 `log.slow-query-file`，`session.go:2270`）。
2. **每个工作负载的范围**：与 `plan_match.py` 的 `snapshot` 相同的位置记下两个文件当前的字节长度，工作负载结束后只读新增的部分（不截断文件）。只保留 `Is_internal: false`、`Digest` 在 `tools/ab` 发给两边的 SQL digest 集合中的记录（`plan_match.py` 的 `sent_digests`；`tpch` 部分按 `DB: tpch`）。
3. **配对**：按（`Digest`、SQL 文本、`Prepared`）分组，组内按文件中的先后顺序第 k 条配第 k 条。组内条数不同时，多出来的 Go 记录是 `missing`（没在新栈上执行完），多出来的 tidb-rs 记录是 `rs_only`。这种配对依赖两个前提：参数写在 SQL 文本里（预处理语句的文本含参数，`Prepared` 区分），以及 `ab` 在两边按同一顺序**串行**发送语句；并发发送的工作负载组内顺序不保证，只按组统计。
4. **逐字段比较**：每条记录拆成（字段名、值）；执行明细行、`Cop_*` 行按其中的 `名字: 值` 再拆。
   - **不比较**（每次运行都会变）：`Time`、`Txn_start_ts`、`Conn_ID`、`Query_time`、`Parse_time`、`Compile_time`、`Rewrite_time`、`Preproc_subqueries_time`、`Optimize_time`、`Wait_TS`、`Exec_retry_time`、执行明细中的 `Cop_time`、`Process_time`、`Wait_time`、`Backoff_time`、`LockKeys_time`、`Get_snapshot_time` 和全部 `Rocksdb_*`、`Cop_proc_*`、`Cop_wait_*`、`Cop_backoff_*`、`Mem_max`、`Disk_max`、`KV_total`、`PD_total`、`Backoff_total`、`Write_sql_response_total`、`Request_unit_read`、`Request_unit_write`、`Time_queued_by_rc`、`Tidb_cpu_time`、`Tikv_cpu_time`。
   - **整值比较**：其余全部字段（`User@Host`、`Session_alias`、`Exec_retry_count`、`Preproc_subqueries`、`Request_count`、`Process_keys`、`Total_keys`、`DB`、`Index_names`、`Is_internal`、`Digest`、`Stats`、`Num_cop_tasks`、`Prepared`、`Plan_from_cache`、`Plan_from_binding`、`Has_more_results`、`Result_rows`、`Warnings`、`Succ`、`IsExplicitTxn`、`IsSyncStatsFailed`、`IsWriteCacheTable`、`Plan_digest`、`Resource_group`、`Storage_from_kv`、`Storage_from_mpp`、`Session_connect_attrs`、`Prev_stmt`、`use <db>;`、SQL 文本），一边有一边没有也算不一致。
   - **`Plan`、`Binary_plan`**：压缩后的字节含运行时信息，两次 Go 运行也不同，不比较原文。把两边的值都交给 **Go 服务器**解码（`SELECT tidb_decode_plan(?)`、`SELECT tidb_decode_binary_plan(?)`），所以 tidb-rs 的编码要能被 Go 的解码器读出；按解码结果的表头（`codec.go:177-197`：`id`、`task`、`estRows`、`operator info`、`actRows`、`execution info`、`memory`、`disk`）去掉 `execution info`、`memory`、`disk` 三列后整行比较，二进制计划同样去掉这三列。`estRows` 列用与 TiFlash EXPLAIN 比较（#875）相同的容差：相对误差 1e-4 以内算相同（Go 自己两次运行的统计信息就会在这一范围内变化）。
   - `Blocked_fields` 中列出的字段记为 `blocked`。
5. **statements summary**：与 §2.3 相同的读法（`statements_summary_history`，按 `EXEC_COUNT` 快照取每个工作负载的增量），按（`SCHEMA_NAME`、`DIGEST`、`PLAN_DIGEST`）连接，比较 `EXEC_COUNT`、`SUM_ERRORS`、`SUM_WARNINGS`、`STMT_TYPE`、`TABLE_NAMES`、`INDEX_NAMES`、`SAMPLE_USER`、`PREPARED`、`PLAN_IN_CACHE`、`PLAN_CACHE_HITS`、`PLAN_IN_BINDING`、`QUERY_SAMPLE_TEXT`、`MAX_RESULT_ROWS`、`MIN_RESULT_ROWS`、`SUM_COP_TASK_NUM`、`MAX_TOTAL_KEYS`、`MAX_PROCESSED_KEYS`、`RESOURCE_GROUP`、`STORAGE_KV`、`STORAGE_MPP`，以及解码后去掉运行时列的 `PLAN`、`BINARY_PLAN`。时间、内存、RU、CPU 类列和 `FIRST_SEEN` / `LAST_SEEN` 不比较；新栈报 `blocked` 的列（§3.4）不查询，记为 `blocked`。增量只对计数类列有意义；样本类列（`QUERY_SAMPLE_TEXT`、`PLAN`）取当前窗口的值。
6. **指标**：每个工作负载、每个字段的 `match` / `mismatch` / `blocked` 条数；字段一致率 = `match` / 比较的字段总数（含 `blocked`），记录一致率 = 所有比较字段都一致的记录数 / 配对的记录数；`missing`、`rs_only` 单独计数。报告列出一致率、与上次的对比、前 10 条不一致（字段名、两边的值）。
7. **门禁**：`tools/weekly/slowlog-expected.json`，按工作负载 → SQL digest → {字段名: 状态}，附语句文本；只减不增，规则与 `plan-digest-expected.json` 相同：没有列出的 `mismatch`（或从 `match` 变成 `blocked`）、出现 `rs_only` 记录/行、或 Go 的 SQL digest 配对退化（`_pairing` 从全配对变成 `partial`/`missing`，或从 `partial` 变成 `missing`）均为红；列出的字段变成 `match` 或配对改善提示更新文件；没有在这次运行中的工作负载保留旧条目（`plan_match.py` 的 `expected_of`）。statements summary 的结果放在同一文件的 `summary` 键下：行比较仍按（`SCHEMA_NAME`、`DIGEST`、`PLAN_DIGEST`）连接，门禁条目按 SQL digest 汇总最差状态（避免随机数据导致两边同时出现 1 个或 2 个计划时门禁抖动，例如 TPC-C `os_customer_list_by_last`）。
8. **放在哪里**：新脚本 `tools/weekly/slowlog_match.py`，以模块方式复用 `plan_match.py` 的连接、`sent_digests`、`delta`、期望文件的读写；`run.sh` 中在每个 `plan_snapshot` / `plan_collect` 旁边加对应的调用；`report.py` 增加一节并写 `slowlog-match.json`。

### 5.7 已知差异与风险

- **只记新栈执行完的语句**：回退到原型执行的语句没有 slow log（原型不写，且已冻结）；在新栈上停在边界（`blocked`）的语句不写，与 statements summary 的规则相同（§3.5 第五条），否则回退模式下会多出一条 Go 没有的失败记录。门禁用 `strict` 模式。
- **`Query_time`**：#899 接上 `DurationParse` 后已与 Go 一致包含解析时间（§3.5 第一条）；时间类字段不参与逐值比较。
- **Go 运行时 trace**：Go 在 `trace.IsEnabled()` 时强制写（`adapter.go:1781`），Rust 没有 Go 的运行时 trace，按永远关闭处理（只是内部诊断开关，用户无法从 SQL 打开）。
- **`Plan_from_cache` 与实例级计划缓存引起的 `Warnings` / `SUM_WARNINGS` / `Plan` 差异（A3 / R14、R48、R56）**：新栈只实现不可变的实例级预处理计划缓存（架构例外 A3，裁决 R14），与 Go v8.5.8 默认的会话级缓存（`tidb_enable_instance_plan_cache = OFF`）相比，有三类已确认的期望差异（均列在 `tools/weekly/slowlog-expected.json` 中，不是新缺陷；Go 开启 `tidb_enable_instance_plan_cache = ON` 时行为与新栈一致）：
  1. **跨会话或 `COM_STMT_CLOSE` 后命中（A3 / R14）**：Go 的 `COM_STMT_CLOSE` 只删除会话缓存（`pkg/server/driver_tidb.go:278`），不删实例缓存；新栈命中缓存后不再运行 CBO，因此 `Plan_from_cache` 为 `true` 且不产生 CBO 附加提示（`IsExtra: true`，例如 `prepared_type_change` 第二段重 prepare 后的 `handle of sbtest1 is selected since the path only has point ranges`）。实测 Go v8.5.8 开启 `tidb_enable_instance_plan_cache = ON` 时在第二段同样 `Plan_from_cache: true` 且无 `Warnings`。
  2. **空范围污染会话缓存后的重建警告（裁决 R48，负责人已批准，#665）**：Go 的 `buildRangeForTableScan`（`pkg/planner/core/plan_cache_rebuild.go:371-383`）把旧的 `ts.Ranges` 传给 `isSafeRange`，空范围（`lo > hi`）会把会话缓存里的 `ts.Ranges` 原地改写成空，导致下一次 `BETWEEN ? AND ?` 执行报 `skip plan-cache: plan rebuild failed, rebuild to get an unsafe range` 并重新优化（引起 `Warnings`、`SUM_WARNINGS`、`Plan_from_cache` 与重优化后 `Plan` `estRows` 差异）。
  3. **`Batch_Point_Get` 去重缩短句柄后的重建警告（裁决 R56，负责人 2026-12-08 批准，#756 / #789）**：Go 的 `PrunePartitionsAndValues`（`pkg/planner/core/point_get_plan.go:788-797`）在会话缓存计划上原地去重 `p.Handles`，导致下一次 `IN (...)` 执行报 `skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles length diff` 并重新优化（引起 `Warnings`、`SUM_WARNINGS`、`Plan_from_cache` 与 `Plan` 差异）。
- **snappy 的字节**：比较只看解码结果，但为了让文件逐字节与 Go 一致，PE-1 移植 golang/snappy 的 Go 实现（`encode_other.go`）；它与 Go 在 amd64 / arm64 上使用的汇编实现输出相同（golang/snappy 的说明，未核对），由 golden 记录钉住。golden 记录覆盖各条编码路径：小于 17 字节（不找匹配、只写字面量）、64 KiB 及以上（分块）、不可压缩的数据、长复制（超过 64 字节的匹配）。证明移植与 Go 汇编实现一致的是 govec 在 amd64 和 arm64 两个架构上的 CI 回放（向量来自两个架构上实际运行的 Go），不是本地检查。
- **tipb 版本**：Rust 用的 tipb 比 Go v8.5.8 的新，`explain.proto` 多了 `subqueries`、`brief_name`、`brief_operator_info` 三个字段（已核对两边的 proto）；PE-2 不设置这三个字段，proto3 的空值不序列化，字节应与 Go 相同，由 govec 记录确认。
- **全局变量的钩子**：`tidb_generate_binary_plan` 的钩子只写进程级开关 `GenerateBinaryPlan`，已加入启动和每次缓存重建都运行的只读白名单（#880），`Binary_plan` 与 Go 一样按全局值生成。
- **SL-1 的 `Blocked_fields` 比 §5.3 多列的项**（按"Go 会写或可能写"的规则）：读过存储时列出 `Time_queued_by_rc`（与 `Request_unit_read` 同属 N10）；设置了 keyspace 名时列出 `Keyspace_ID`（D07.1）；二进制计划停在边界时列出 `Binary_plan`。`Tidb_cpu_time` 只在采集到时写（Go 只在 Top SQL 开启时非 0），不列出；`Tikv_cpu_time` 已在 coprocessor 与 `PointGet`/`BatchPointGet`（有运行时统计时，按 Go `point_get.go:259` / `batch_point_get.go:181`）全路径采集，不再列入 `Blocked_fields`；`Mem_max` 与 `Disk_max` 已改为直接读 `SessionVars.mem_root` / `disk_root`（见下一条），不再列入 `Blocked_fields`；`use <db>;` 已随 `SimpleExec::execute_use`（`USE` / `COM_INIT_DB` 上新栈并维护 `current_db_changed`）采集，不再列出。
- **`Mem_max` / `Disk_max` 与 statements summary 内存 / 磁盘列的字节口径差异（#878）**：`SessionVars.mem_root` / `disk_root`（`StatementContext.mem_tracker` / `disk_tracker`）在 `reset_context_of_stmt` 初始化并挂接，在 `close_record_set` 的 `finish_execute_stmt`（写 slow log 与 statements summary）之后才 `detach_mem_disk_tracker`；slow log 的 `Mem_max` / `Disk_max` 与 statements summary 的 `AVG_MEM` / `MAX_MEM` / `AVG_DISK` / `MAX_DISK` 均已接上，写出条件与 Go 完全一致（`SlowLogFormat` 仅在 `> 0` 时写 `Mem_max` / `Disk_max`，`tidb_slow_log_rules` 也直接按 `mem_root` / `disk_root` 的最大值匹配）。已知差异：数值按 tidb-rs 自身内存 / 磁盘跟踪器（Rust 分配大小）计账，不要求与 Go 的字节数相等；每周比较（`tools/weekly/slowlog_match.py`）对 slow log 的 `Mem_max` / `Disk_max` 以及 statements summary 的 `AVG_MEM` / `MAX_MEM` / `AVG_DISK` / `MAX_DISK` 比较"是否出现以及是否为 0 一致"（presence and same-zero-ness），不比较具体字节数；单测对整条 slow log 记录做整值比较，但掩码掉具体字节数字。
- **slow log 规则与限流（SL-2，已移植）**：`PrepareSlowLogItemsForRules`、`updateAllRuleFields`、`Match`、`ShouldWriteSlowLog`、各访问器的 `Match`（`adapter_slow_log.go:48-187`、`slow_log.go:665-915`），`golang.org/x/time/rate` v0.15.0 的 `Limiter`（`go-dep`，`tidb-base::rate`）与 zap v1.27.1 的采样核心、`SampleLoggerFactory`（`tidb-log`）都已移植，`LogSlowQuery` 按 Go 的顺序先判规则或阈值、再过限流（`adapter.go:1785-1804`）。SL-1 在执行前的边界（`check_slow_log_boundary`）已删除。与 Go 的差异：
  - **slow log 规则字段已全部采集**（§5.4）：此前未采集的 `Parse_time`（#899 / #901）、`KV_total` / `PD_total`（#899 / #901）与 `Mem_max` / `Disk_max`（#878）均已接上，Go `tidb_slow_log_rules` 支持的全部规则字段现在在 tidb-rs 上都已采集，因此 `SET [GLOBAL|SESSION] tidb_slow_log_rules` 与从集群加载的规则均照 Go 接受并按实际采集值匹配（`EXPECTED_BLOCKED_UNCOLLECTED_RULES = 0`）。`Backoff_total` 不是规则字段（规则用 `Backoff_time`，已采集），不在表中。
  - **由 Go TiDB 设置的全局规则：执行前的边界**：Go 每次重建 sysvar 缓存都对所有变量运行 `SetGlobal`（`pkg/domain/sysvar_cache.go:137-146`）；tidb-rs 只对白名单运行，本部分把 `tidb_slow_log_rules`、`tidb_slow_log_max_per_sec` 加入白名单（`READONLY_MEMORY_GLOBAL_SYSVARS`），使集群的全局规则与限流在 tidb-rs 上生效。集群来的值照 Go 接受：sysvar 缓存重建（宽松校验后 `SetGlobal`）与新会话加载全局变量（`pkg/session/session.go:4168`，宽松校验后 `SetSession`）都不检查、不记 ERROR，规则生效，会话照常加载。生效的规则中有引用未采集字段的（会话规则、本连接的全局规则、集群的全局规则之一），语句在执行之前停在边界 `check_slow_log_rules_boundary`（`adapter_slow_log.rs`，在 `exec` 与点查路径的 `check_plan_replayer_capture` 之后、构建执行器之前）：返回 `blocked`（回退模式交给原型，strict 模式报 1235），不写 slow log。条件取 `LogSlowQuery` 中使用规则的条件里执行前能知道的部分：没有 `WRITE_SLOW_LOG` hint，且 slow log 开着或日志级别是 debug（`adapter.go:1765-1790`）；不满足时规则不会被用到，语句照常执行。不在写 slow log 时（执行之后）报，不会在有副作用之后失败。语句执行期间才设置的规则（另一个会话改了全局值）不在边界内，此时未采集字段的值按 0 匹配，是已知的风险窗口。没有任何生效规则引用未采集字段时，语句不受影响。
  - **`Plan_digest` 规则**：Go 的访问器由 executor 的 `init` 注册（`adapter_slow_log.go:33-44`），解析也接受；tidb-rs 此前的解析器漏了这个字段（报 unknown field），本部分补上。
  - **生效字段的顺序**：Go 按 map 的随机顺序运行各 `Setter`（`adapter_slow_log.go:97-104`、`180-188`），tidb-rs 按字段名 / 表的顺序；各 `Setter` 写不同的字段，结果相同。
  - **采样日志的调用位置**：`"slow log skipped due to rate limiting"` 一行中 Go 写 `[adapter.go:1802]`，tidb-rs 写 Rust 源文件的位置（与其他日志相同的已知差异，D00.3）；消息、级别、字段（`category="slow log"`、`sampled=`、`tidb_slow_log_max_per_sec`）与顺序相同，由测试 `rate_limited_slow_log_writes_one_sample_message` 整行比较。
  - **游标取数时的 `Succ` / `Exec_retry_count` 规则**：结果集打开时语句上下文是共享的，不能写 `ExecSuccess` / `ExecRetryCount`；这两个值直接交给规则用的 items，与 Go 读到的值相同。
- **前一条语句（SL-3，已移植）**：`SessionVars.PrevStmt` 移植为 `SessionVars.prev_stmt: Option<LazyStmtText>`（`None` 即 Go 的 nil，第一条语句结束前没有），`updatePrevStmt` 按 Go 的顺序在 `FinishExecuteStmt` 中 `LogSlowQuery`、`SummaryStmt` 之后运行（`adapter.go:1597-1608`），格式化函数是 `formatSQL`。Go 中 `PrevStmt` 的三个读取方都已接上：`SetSlowLogItems` 的 `Prev_stmt`（`adapter_slow_log.go:274-276`，`Blocked_fields` 中不再列出）、`SummaryStmt` 的 `PREV_SAMPLE_TEXT`（`adapter.go:2028`）、`autoCommitAfterStmt` 中 `COMMIT` 提交失败时的注解 `previous statement: ...`（`tidb.go:342`；新栈上只有带写入的事务提交会失败，它本身是边界 X；注解只进日志，客户端收到的错误文本按 `writeError` 取原错误，与 Go 相同）。`SensitiveStmtNode` 的 `SecureText` 分支没有移植：这类语句（`CREATE USER`、`SET PASSWORD` 等）不会走新栈。**能观察到的范围**：`COMMIT` 现在就走新栈（`fallback` / `strict` 模式，路由器接受 `COMMIT`），所以 `Prev_stmt` 与 `PREV_SAMPLE_TEXT` 现在就能观察到，前提是前一条语句也在新栈上执行完：在新栈上停在边界（`blocked`）的语句不更新 `PrevStmt`（与 `PrevStmtDigest` 相同，`fallback` 模式下由原型重新执行），回退到原型执行的语句也不更新，此时 `COMMIT` 的 `Prev_stmt` 是新栈上更早的一条语句（Go 是真正的前一条）。`strict` 模式下所有语句都在新栈上，与 Go 相同；例外是在边界停下、报 1235 的语句，它同样不更新 `PrevStmt`（Go 中该语句正常执行并更新）。`COMMIT` 的整条 slow log 记录由 `commit_slow_log_carries_prev_stmt` 比较（其中 `Digest`、`Plan` 两个值是新栈算出的，未与 Go 服务器核对）。
- **集群的全局规则**：由于 Go `tidb_slow_log_rules` 支持的全部规则字段（含 #899 采集的 `Parse_time` / `KV_total` / `PD_total` 与 #878 采集的 `Mem_max` / `Disk_max`）现均已采集，集群下发的全局规则不再触发未采集字段边界（`check_slow_log_rule_fields_collected` 返回 `Ok(())`）。
- **游标语句**：Go v8.5.8 的预读游标（`executeWithCursor`，`conn_stmt.go:459`）返回 `lazy = false`，由外层 `defer if !lazy { rs.Close() }`（`conn_stmt.go:333-337`）在 `COM_STMT_EXECUTE` 结束时关闭结果集，写出**一条** `Has_more_results: false` 的 slow log 记录并记入一条 `statements_summary`（同时结束自动提交事务）；此外，`tidbCursorResultSet`（`cursor.go:59-63`）内嵌的是 `resultset.ResultSet` 接口（不含 `OnFetchReturned`），导致 `conn_stmt.go:454` 和 `conn.go:2559` 的 `crs.(resultset.FetchNotifier)` / `rs.(resultset.FetchNotifier)` 类型断言始终为 `false`，Go 在 `EXECUTE`、`COM_STMT_FETCH`、`COM_STMT_RESET`、`COM_STMT_CLOSE` 均**不写** `Has_more_results: true` 记录，也不在 fetch/reset/close 时新增记录（已在 Go v8.5.8 实测确认，上游陷阱见 #898；惰性游标路径是 D12.12 边界，Go 上自动提交惰性游标走 `TryDetach` + `staticRecordSet` 且跳过 `rs.Close()`，写 0 条记录）。新栈与 Go v8.5.8 预读游标保持一致：`COM_STMT_EXECUTE` 关闭结果集并写出 1 条 `Has_more_results: false` 记录（同时把列头 flush 耗时传入 `StmtExecDetails.Write_sql_response_total`）和 1 条 statements summary，`TidbCursorResultSet::on_fetch_returned` 为空操作，`FETCH` / `RESET` / `CLOSE` 不再新增记录（`tidb-server` 集成测试 `cursor_slow_log` 钉住整条链路，#883）。`recordSet.OnFetchReturned`（`adapter.go:235`）本身仍保留移植并由 `cursor_fetch_writes_a_record_with_more_results` 单测覆盖。
- **`COM_STMT_EXECUTE` 入口清零 `DurationParse`（宪章第九条第 3 款，#899）**：Go 只在 `FinishExecuteStmt` 清零 `SessionVars.DurationParse`（`adapter.go:1618-1619`）；若前一条语句在进入 `FinishExecuteStmt` 之前失败（例如编译错误），Go 会遗留该语句的 `DurationParse`，导致随后不经过解析的 `COM_STMT_EXECUTE` 上报那份过期的 `Parse_time`。tidb-rs 在 `Session::execute_prepared_stmt_with_args` 入口及原型分派结束后将 `duration_parse` 清零，使 `COM_STMT_EXECUTE` 的 `Parse_time` 始终为 `0`（既防止原型执行的语句泄漏解析耗时，也避免了上述 Go 过期值泄漏）。
- **缓存复用的 `PointGetExecutor::init` 照抄 Go 行为（技术债，`go-bug-kept`，#907）**：Go v8.5.8 的 `PointGetExecutor.Init`（`pkg/executor/point_get.go:207-231`）在复用预处理计划缓存中的点查执行器时只重建 `BaseExecutor` 和索引使用统计，**未**重置 `e.stats` 也未重新设置 `kv.CollectRuntimeStats`。由于首次执行结束时 `Close()` 已把快照上的 `CollectRuntimeStats` 清为 `nil`，后续所有复用执行都不再采集新快照的 `ProcessTime`，而是在 `Close()` 里重复合并首次执行留下的过期 `e.stats`（首次未开启运行时统计时永远为 0）；已在 Go v8.5.8 实测复现（连续 4 次 `COM_STMT_EXECUTE` 全部记录逐字相同的过期 `Tikv_cpu_time`，见 #907）。该问题仅影响诊断字段，不属于宪章第一条第 2 款或第九条第 3 款的例外范围，tidb-rs 照抄 Go 行为（不重置 `self.stats`、不重新挂接 `CollectRuntimeStats`，由 `crates/executor/src/point_get/tests.rs::close_merges_snapshot_tikv_cpu_time_when_runtime_stats_enabled` 第 3–4 步钉住）；后续是否修复待负责人裁决。另注：`SnapshotRuntimeStats` 当前仅采集 `Get` / `BatchGet` 的 `TimeDetail`（用于 `Tikv_cpu_time` / `AVG_TIKV_CPU_TIME`），RPC 计数（`get_cmd_rpc_count_*` 返回 0）、backoff 与 resolve-lock 仍归 `EXPLAIN ANALYZE` EA3（D12.12 §4.3、R60）与 D07.2 §6.3 第 4 条跟踪，因此 `EXPLAIN ANALYZE` 的 `rpc_num` 在 EA3 之前保持缺省。
- **`tidb_redact_log=ON`**：`parser.NormalizeKeepHint` 与词法器 `keepHint` 模式已移植并接入 `GetTextToLog(true)`（`explain` 领域 `normalize_keep_hint` govec 向量逐字节对齐 Go v8.5.8）；slow log 写出保留优化器 hint（`/*+ ... */`、`FORCE/USE/IGNORE INDEX(...)`、`STRAIGHT_JOIN`）且字面量脱敏为 `?`/`...` 的语句文本，`Query` 不再列入 `Blocked_fields`。
- **`Tikv_cpu_time` 的累计**：Go 每个命令开始时调用 `SQLCPUUsages.ResetCPUTimes()`，SL-1 在 `conn.rs` 的命令分发中照做，否则同一会话的值会累加。
- **指标**：慢查询相关的 cop 直方图没有在 tidb-metrics 注册，SL-1 不写；`tidb_server_slow_query_process_duration_seconds` 由原型对两个栈都记录。
- **不稳定的字段（#887 Go-vs-Go 实测已确认）**：两台 Go v8.5.8 服务器在同一集群上跑完 `ab`（`sysbench` 及 `tools/ab/workloads/*.sql`）、`tpcc` 和 TPC-H SF1 后，确认以下项在两次 Go 运行之间就会变化，已移入"不比较"（或去掉 / 放宽容差）：slow log 的 `Request_count`、`Num_cop_tasks`、`Total_keys`、`Process_keys`（TPC-H Q8/Q10/Q21 的 region 切分与 `TopN` + `IndexJoin` 提前结束，如 Q21 `Num_cop_tasks` 327 vs 333、`Process_keys` 8226144 vs 8226141）与 `Stats`（统计信息异步加载 / 淘汰状态，如 `sbtest1:pseudo` 与带版本号）；statements summary 对应的 `SUM_COP_TASK_NUM`、`MAX_TOTAL_KEYS`、`MAX_PROCESSED_KEYS`；解码后的 `Plan` / `Binary_plan` 去掉 `actRows` 列（TPC-H Q21 `TableReader_74(Probe)` 358863 vs 358855），`Binary_plan` 的 `estCost` 与 `estRows` 一样按 `1e-4` 相对容差比较（TPC-C `orders` `Projection_7` 1187.73 vs 1187.74，相对差 `8.4e-6`）。
- **周跑全量加载统计信息（#891）**：在默认的 `lite-init-stats = true` 下，未加载的列在 `GetAvgRowSizeDataInDiskByRows` 中回退到 `EstimateTypeWidth`，导致 Go（之前跑过 `off`/`fallback` 或新栈停在边界的查询，如 TPC-H Q4）与刚启动的 strict tidb-rs 缓存的列集合不同，进而使 `Binary_plan` 的 `estCost` 偏离 0.1%–28%（两台 Go 之间同样复现，如 TPC-C `customer`）；统计缓存一致时两边所有算子 `estCost` 均精确一致到 `0.00`（`sbtest1`+`tpcc` 9/9、TPC-H SF1 12/12，见 #891）。因此 `tools/weekly/run.sh` 对 `ab`/`tpcc`/`tpch` 两边均以 `lite-init-stats = false`、`force-init-stats = true` 启动，并在 `slowlog_match.py setup --db` 中对目标库所有基表执行一次全列等值 `EXPLAIN` 将列和索引直方图同步加载至 `allLoaded`（同时解决 Go 在 `CREATE TABLE`/`ANALYZE` 之前启动时 `Update()` 跳过非句柄 `col == nil` 与 `allEvicted` 可空定长列 `not_null_ratio` 差异），继续保留 `estCost` 的 `1e-4` 门禁。
- **集群表**：如果 tidb-rs 在拓扑中登记为 TiDB 实例，Go 的 `cluster_slow_query` 会向它请求；这一点未核对，不在本节范围。
- **`TABLE_NAMES` 保持 Go v8.5.8 行为（#892）**：Go v8.5.8 的 `StmtCtx.Tables` / `statements_summary.TABLE_NAMES` 直接由 `GetDBTableInfo(visitInfo)` 生成，顺序按 `ON`/`WHERE` 等表达式访问列的先后决定；对 `SELECT COUNT(*)` 这类不访问任何列的语句，Go 只在 `expressionRewriter.Leave` 匹配小写函数名 `v.F == "count"` 时调用 `collectPrivsForCount` 写入表记录，因此大写 `SELECT COUNT(*)` 在 Go 内部存空串，经 `convertEmptyToNil`（`pkg/util/stmtsummary/reader.go:363`、`v2/column.go:183`）读出为 SQL `NULL`，小写 `SELECT count(*)` 才记录表名。tidb-rs 因裁决 R29（表级读权限统一登记，#438）在数据源和 PointGet 入口统一登记了表级读权限 `("*", 1142)`；为避免该登记改变 `TABLE_NAMES` 的内容和顺序，同时不改动表级读权限（R29）的检查，这些仅用于表级读权限检查的 `VisitInfo` 项标记为 `table_read_check_only`（若小写 `count(...)` 在 Go 路径也会登记则取消标记），`get_db_table_info` 跳过 `table_read_check_only` 项，从而在保持表级读权限（R29）1142 拒绝不变的前提下与 Go v8.5.8 的 `TABLE_NAMES`（含大写 `SELECT COUNT(*)` 返回 SQL `NULL`）逐字一致。

### 5.8 维护者已定

- 放在 D14.2 的 spec 中作为第 5 节，不另开目录（本块的 spec 按部分追加，§1–§4 的先例）。
- 切分和顺序按 §5.5；WK-1 在 SL-1 之前，先用已有的 statements summary 比较计划编码。
- snappy 移植 golang/snappy v1.0.0 的 Go 实现（`go-dep` L1），不引入新的 Rust 依赖。
- KV / PD 等待时间的边界块号写 D07.2（缺的是 tidb-store 中 client-rust 适配层的明细）；§3.4 中同一缺口写的是 D14.2，SL-1 中统一改为 D07.2。
- `tidb_slow_log_rules` 引用未采集字段时，在 tidb-rs 上执行的 `SET` 报 `blocked`（宪章第五条），实现为严格校验 `SysVar::validate` 中的检查（`check_slow_log_rules_value_collected`）。字段表与桩在 `check_slow_log_rule_fields_collected` 中；`Parse_time`、`KV_total`、`PD_total` 已由 #899 解除，`Mem_max`、`Disk_max` 随后已由 #878 解除，目前 Go `tidb_slow_log_rules` 支持的全部规则字段均已采集（见 §5.7、`EXPECTED_BLOCKED_UNCOLLECTED_RULES = 0`）。
- **（维护者 2026-12-08 决定）Go TiDB 设置的全局 slow log 规则不能让会话加载或 sysvar 缓存重建失败**：集群来的值（会话加载全局变量、sysvar 缓存重建的 `SetGlobal`）照 Go 接受，不检查、不记 ERROR，规则生效；`SET` 检查只留给在 tidb-rs 上执行的 `SET`。生效的规则引用未采集字段时，由执行前的边界 `check_slow_log_rules_boundary` 让语句返回 `blocked`（与 SL-1 删除的 `check_slow_log_boundary` 同一位置），不在执行之后报。边界与 `SET` 检查共用同一张字段表和桩标记。
- SL-3：`SessionVars.PrevStmt` 放在 `SessionVars` 本身（`prev_stmt`，非标量字段，与 `start_time` 等并列），用已有的 `LazyStmtText`（D05.2）；停在边界的语句不更新它，使它与 `PrevStmtDigest` 始终指向同一条语句。未采集字段的规则生效时的 WARN（§5.7）放在 `SetSession` / `SetGlobal` 钩子解析成功之后（经 `SET` 进来的值已被严格校验拒绝，能到这里的只有集群来的值），"一次"按最近一次警告过的值判断（内存固定，换值即重新提示）。
- SL-2：`tidb_slow_log_rules`、`tidb_slow_log_max_per_sec` 加入 sysvar 缓存同步的白名单（两者的 `SetGlobal` 只写进程内的规则与限流器）；限流器移植 x/time v0.15.0 的 Go 实现，不引入新的 Rust 依赖。
- `Domain.LogSlowQuery` 留桩到 `ADMIN SHOW SLOW` 上新栈（D12.12）。
- 停在边界的语句不写 slow log（与 summary 一致）。
- 比较只用 Go 的解码器解码两边的计划；不稳定字段的取舍在 WK-2 首次运行后决定。

### 5.9 需要负责人决定

1. **已定（负责人 2026-12-07 选 A）。未采集字段在 tidb-rs 的 slow log 中怎么表示**（用户看得到的可观测输出，宪章第九条 1(a)；每一项都有跟踪的边界块，属于暂时的差异，但多出一行 Go 没有的内容，按第九条 4 提出）。选项：
   - (A，建议) 不写这些字段，加一行 `# Blocked_fields: <字段名,...>`（§5.4）。Go 的 `slow_query` 读取器忽略这一行，文件仍可被 Go 的工具读取；随边界块完成逐步消失。
   - (B) 写 Go 的零值（`# KV_total: 0` 等）。格式与 Go 完全相同，但与"不允许静默默认值"的规则冲突，读者无法区分"真的为 0"和"没有采集"。
   - (C) 写成 `# KV_total: blocked`。显式，但 Go 的 `slow_query` 读取器会对每条记录报解析警告。
   - (D) 等所有输入都采集了再上线 slow log。#855 要等 D15.1、N10、Top SQL、D07.2 都完成，时间无法估计。

### 5.10 规模

| 部分 | Go 行数（约） | Rust 行数（约，含测试） |
|---|---|---|
| PE-1 | snappy 编码 300、plancodec 编码 60、`encode.go` 110、adapter 40 | 900 |
| PE-2 | 140 | 450 |
| WK-1 | — | Python 300 |
| SL-1 | `slow_log.go` 格式与访问器 450、`adapter_slow_log.go` 190、`LogSlowQuery` 100、logger 40 | 1,600 |
| WK-2 | — | Python 450 |
| SL-2 | 规则与访问器匹配 150、限流器 120 | 600 |
| SL-3 | 40 | 200 |

合计 Rust 约 3,750 行、Python 约 750 行，7 个 PR。

### 5.11 本节用到的编号

- A3：实例级预处理计划缓存（例外）。
- D02.2：parser 运行时（lexer、hint）。
- D05.3：会话执行主流程。
- D07.2：coprocessor 客户端与 client-rust 适配层（`tidb-store`）。
- D07.3：distsql 与事务。
- D12.12：SHOW、EXPLAIN、SET、SIMPLE 等语句的执行器。
- D12.13：infoschema / 内存表 / slow query 读取。
- D14.2：slow log、statements summary、Top SQL（本块）。
- D15.1：内存跟踪。
- N10：资源管控。
- PE-1、PE-2、SL-1、SL-2、SL-3、WK-1、WK-2：§5.5 中本节的部分名。

## 6. 第五部分：statements summary 的 PLAN_HINT 与 EXPLAIN FORMAT='hint'（#878）

### 6.1 目标

按 Go v8.5.8 移植物理计划的优化器 hint 生成、派生表查询块别名追踪与 hint 文本还原，解除两处诊断输出边界：

1. `information_schema.statements_summary`（含 `_history`）的 `PLAN_HINT` 列（§3.4），并在每周对照中将该列从 `blocked` 转为逐值比较。
2. `EXPLAIN [ANALYZE] FORMAT='hint'`（`Explain.RenderResult`）。
3. 顺带清理 `crates/sessionctx/src/variable/slow_log.rs` 中已随 SL-3 失效的 `BLOCKABLE_FIELDS` 残留项 `SlowLogPrevStmt`。

### 6.2 范围（逐个 Go 函数）

| Go 文件 | 函数 | 所属块 | Rust |
|---|---|---|---|
| `pkg/planner/core/hint_utils.go` | `GenHintsFromFlatPlan`、`GenHintsFromPhysicalPlan`、`genHintsFromSingle`、`getTableName`、`genJoinMethodHintForSinglePhysicalJoin`、`genHintTblForJoinNodes`、`genHintTblForSingleJoinNode`、`extractTableAsName`、`genJoinOrderHintFromRootPhysicalJoin`、`extractOrderedPhysicalJoinGroup` | D13.3 | `tidb-planner::core::hint_utils` |
| `pkg/util/hint/hint_processor.go` | `RestoreOptimizerHints`、`RestoreTableOptimizerHint`（`:156-180`） | D13.3 | `tidb-planner::hint::hint_processor` |
| `pkg/util/hint/hint.go` | `RemoveDuplicatedHints`（`:991-1006`） | D13.3 | `tidb-planner::hint::hint` |
| `pkg/util/hint/hint_query_block.go` | `GenerateQBName`、`NodeType`（`:352-363`） | D13.3 | `tidb-planner::hint::hint_query_block` |
| `pkg/parser/ast/misc.go` | `TableOptimizerHint.Restore`（`:4009-4121`）、`HintTable.Restore`（`:3942-3965`） | D02.2 / D13.3 | `tidb-parser::hint_ast`（复用 `#917` 的 `ast::{TableOptimizerHint, HintTable, HintData}` 及其 `Restore`） |
| `pkg/sessionctx/variable/session.go` | `SessionVars.PlannerSelectBlockAsName`（`:1306`） | D05.2 / D13.3 | `tidb-sessionctx::variable::session` |
| `pkg/planner/core/planbuilder.go` | `PlanBuilder.Init` 中 `PlannerSelectBlockAsName` 的初始化与旧值返回（`:490-511`） | D13.3 | `tidb-planner::core::planbuilder` |
| `pkg/planner/core/logical_plan_builder.go` | `PlanBuilder.buildResultSetNode` 写入派生表查询块名（`:560-572`） | D13.3 | `tidb-planner::core::logical_plan_builder` |
| `pkg/planner/optimize.go` | `OptimizeExecStmt`（`:793` 经 `builder.Init(..., nil)` 清空 `PlannerSelectBlockAsName`） | D09.13 / D13.3 | `tidb-planner::optimize` |
| `pkg/executor/adapter.go` | `getEncodedPlan` 的 `genHint` 分支（`:1964-1993`）、`ExecStmt.GetEncodedPlan`（`:2131-2144`） | D12.0 / D14.2 | `tidb-executor::adapter` |
| `pkg/util/stmtsummary/statement_summary.go` | `stmtSummaryByDigestElement.planHint`、`newStmtSummaryByDigestElement`（`:665-705`） | D14.2 | `tidb-observe::stmtsummary::statement_summary` |
| `pkg/util/stmtsummary/reader.go` | `columnValueFactoryMap[PlanHint]`（`:651-653`）与解除 `uncollected` 边界 | D14.2 | `tidb-observe::stmtsummary::reader` |
| `pkg/planner/core/common_plans.go` | `Explain.RenderResult` 的 `ExplainFormatHint` 分支（`:988-992`） | D10.9 / D13.3 | `tidb-planner::core::common_plans` |
| `crates/sessionctx/src/variable/slow_log.rs`（清理） | 从 `BLOCKABLE_FIELDS` 移除残留的 `SlowLogPrevStmt` | D14.2 | `tidb-sessionctx::variable::slow_log` |

### 6.3 设计

1. **`SessionVars.PlannerSelectBlockAsName` 与生命周期**：
   - Go 在 `SessionVars` 上用 `atomic.Pointer[[]ast.HintTable]`（`session.go:1306`）；Rust 在规划期间通过 `PlanCtx` 独占持有 `&mut SessionVars`，不需要原子包装，在 `SessionVars` 上设为 `Option<Vec<tidb_parser::ast::HintTable>>`（直接复用 `tidb-parser::hint_ast::HintTable` 并由 `tidb-planner::hint::hint` 重导出）。
   - `None` 与 `Some(vec![])` 语义分开：`None` 表示本次规划从未经过 `PlanBuilder::init`（如跳过逻辑构建的测试向量回放），`Some(vec![])` 表示 Go 存入的空切片 `&[]ast.HintTable{}`。
   - **写入与重置时机完全对齐 Go**：
     - `PlanBuilder::init`（`planbuilder.go:491-497`）：`processor == None` 时置为 `Some(Vec::new())`；`Some(hp)` 时分配 `Some(vec![HintTable::default(); (hp.max_select_stmt_offset().max(0) as usize) + 1])`，并返回旧值（用于调用方按需恢复）。
     - `PlanBuilder::build_result_set_node`（`logical_plan_builder.go:560-572`）：仅当 `planner_select_block_as_name` 非空且 `!is_table_name`（即派生表），且已在 `set_tbl_name_shared` 更新 `TblName`、校验并拿到 `output_names` 之后，将 `[p.query_block_offset()]` 写为 `HintTable { db_name: names[0].db_name, table_name: names[0].tbl_name, .. }`。
     - `optimize_exec_stmt`（`optimize.go:793`）：在查缓存前调用 `builder.init(..., None)` 清空该表；只有缓存未命中走 `optimize_ast_node -> optimize` 时才重新初始化并填充。
     - `rewrite_ast_expr_with_plan_ctx`（`expression_rewriter.go:91,104`）：若后续改为调用 `PlanBuilder::init`，须与 Go 一样保存并在结束时写回外层的 `planner_select_block_as_name`；`buildView`（`logical_plan_builder.go:5706-5715`，`D09.1`）与 `saveLogicalPlanBuildCtx` / `restoreLogicalPlanBuildCtx`（`optimize.go:487-503`，`D09.13`）仍是边界桩，各随所在块解锁。

2. **结构化 hint 类型与还原（复用 `tidb_parser::ast`）**：
   - 直接复用 `#917`（`D02.2`）在 `crates/parser/src/hint_ast.rs` 中落地的规范 AST 类型 `tidb_parser::ast::{TableOptimizerHint, HintTable, HintData}` 及其 `HintTable::restore`、`TableOptimizerHint::restore` 实现（不另起平行结构体，避免违反 `one-translation` 规则）。
   - `RestoreTableOptimizerHint` 调用 `TableOptimizerHint::restore`（严格遵循 Go 的 `format.DefaultRestoreFlags`）后，在结尾统一调用 `to_lowercase()`（`hint_processor.go:179` 的 `strings.ToLower`）。
   - **必须对齐的 Go 格式细节（`pkg/parser/ast/misc.go:3942-4121`）**：
     - `use_index`、`order_index`、`no_order_index`、`ignore_index`、`use_index_merge`、`force_index`、`index_lookup_pushdown`、`no_index_lookup_pushdown`：输出 `tables[0].restore()` 后**无条件**追加一个空格 `" "` 再输出逗号分隔的 `indexes`（`misc.go:4068`）。因此 `PhysicalTableReader`（TiKV）生成无索引的 `use_index` 时会带尾随空格，形如 ``use_index(@`sel_1` `test`.`t1` )``。
     - `leading`：当 `HintData` 不是 `*LeadingList`（`GenHintsFromFlatPlan` 始终为空）时，`TableOptimizerHint.Restore`（`:4012, :4028, :4049-4056`）会忽略 hint 自身的 `qb_name`（即使 `genJoinOrderHintFromRootPhysicalJoin` 已写入 `res.QBName`），只逗号分隔输出 `tables`（含各 `HintTable` 自己的 ``@`sel_n` ``）。
     - `HintTable.Restore`（`:3942-3965`）：`db_name` 非空时写 `` `db`.`tbl` ``，否则仅 `` `tbl` ``；`qb_name` 非空时写 ``@`qb` ``；`partition_list` 非空时写 `` partition(`p1`, `p2`)``。
     - `read_from_storage`（`:4095-4107`）：先写不带反引号的关键字 `HintData`（小写后为 `tiflash`），再写 `[`、逗号空格分隔的 `HintTable.Restore`、`]`。
     - **去重与拼接**：`RemoveDuplicatedHints`（`hint.go:991-1006`）在 `hints.len() >= 2` 时按单条 `RestoreTableOptimizerHint` 文本去重并保持首次出现顺序；`RestoreOptimizerHints`（`hint_processor.go:156-168`）对整组（含后续拼入的 `OriginalTableHints` / `ExtractTableHintsFromStmtNode`）再次按还原字符串去重保序，并用 `", "` 拼接。

3. **算子 hint 提取（`pkg/planner/core/hint_utils.go`）与 Rust 字段注意点**：
   - `GenHintsFromFlatPlan` 按 `selectPlan` 遍历各算子调 `genHintsFromSingle`，对实现了 `PhysicalJoin` 的算子额外调 `genJoinOrderHintFromRootPhysicalJoin`（共享 `visitedPhysicalJoinIDs`），最后调 `RemoveDuplicatedHints`。
   - 算子规则：
     - `PhysicalLimit` / `PhysicalTopN`：`fop.store_type == kv::TiKV` → `limit_to_cop(@qb)`。
     - `PhysicalTableReader`：`table_plans.first()` 为 `PhysicalTableScan`（不是则直接跳过）：`ts.store_type == kv::TiFlash` → `read_from_storage(@qb tiflash[tbl])`；否则 → `use_index(@qb tbl )`（空索引），且仅当 `ts.table.pk_is_handle || ts.table.is_common_handle` 时再生成 `order_index` 或 `no_order_index`（`ts.keep_order`，`indexes = ["primary"]`）。
     - `PhysicalIndexReader` / `PhysicalIndexLookUpReader`：取 `index_plans[0]`（`PhysicalIndexScan`），生成 `use_index(@qb tbl idx)` 与 `order_index` / `no_order_index(@qb tbl idx)`。
     - `PhysicalHashAgg` / `PhysicalStreamAgg`：`hash_agg(@qb)` / `stream_agg(@qb)`；若 `fop.store_type == kv::TiKV` 追加 `agg_to_cop(@qb)`。
     - `PhysicalMergeJoin`：`merge_join`（`only_first_tbl = false`）；`PhysicalHashJoin`：若 `join_type.is_semi_join()` 用 `hash_join`（`only_first_tbl = false`），否则按 `right_is_build_side()` 先试 `hash_join_build`（`only_first_tbl = true`, `[build, probe]`），返回空时回退试 `hash_join_probe`（`only_first_tbl = true`, `[probe, build]`）；`PhysicalIndexJoin` / `PhysicalIndexMergeJoin` / `PhysicalIndexHashJoin`：`inl_join` / `inl_merge_join` / `inl_hash_join`（`only_first_tbl = true`, `[children[inner_child_idx], children[1 - inner_child_idx]]`）。
   - **`get_table_name` 空别名处理**：Go 的 `TableAsName` 无别名时为 `nil`，而 Rust `logical_plan_builder.rs:6827` 会设为 `Some(CIStr::default())`。Rust 的 `get_table_name` 必须检查 `as_name.as_ref().is_some_and(|n| !n.l.is_empty())`（同 `access_object.rs:452,476`），否则会用空串覆盖表名。
   - **QB offset 边界、派生表别名与 `guess_qb_offset`**：
     - `GenerateQBName(TypeSelect, 0)` 在 Go 返回错误（`genHintsFromSingle` 跳过）；`qb_offset < 0` 返回 `"sel_-1"`（join 方法 hint 在 `parent_qb_offset == -1` 时直接返回空，`gen_hint_tbl_for_single_join_node` 在 `self_offset == -1` 时返回 `(-1, false, None)`）。
     - `genHintTblForSingleJoinNode` 在 `self_offset != parent_offset` 时读 `PlannerSelectBlockAsName`（越界则返回失败，不会 panic），拿到派生表别名后把 `qb_offset` 改为 `parent_offset`；若此时 `self_offset > 1 && qb_offset == -1`（join reorder 清除了父 join 的偏移），置 `guess_qb_offset = true`、`qb_offset = self_offset - 1`。`genHintTblForJoinNodes` 对两个或多个同时猜出相同 `qb_offset` 的子节点把后续节点判为无效（`-1 / None`），从而阻止错位生成 `leading`。若表名为空则重置 `guess_qb_offset` 并回退到 `extractTableAsName`（支持沿单孩子穿透 `Sort`、`Selection`、`Projection`、`HashAgg`、`StreamAgg` 到达三个 Reader）。
     - `extractOrderedPhysicalJoinGroup` 在检查之前就把 `p.id()` 加入 `visited_ids`；拒绝对等值条件为空的笛卡尔 `PhysicalHashJoin`、非 `InnerJoin`/`LeftOuterJoin`/`RightOuterJoin`、bushy join（两侧皆 join）以及子组长度 `< 2`；仅当组长度 `> 2` 且每个成员都得到有效 `HintTable` 时生成 `leading`。

4. **`getEncodedPlan`、`SummaryStmt` 与 `StmtSummaryReader`**：
   - `crates/executor/src/adapter.rs` 的 `encoded_plan_of`：解除 `if gen_hint` 的 `blocked("D13.3")` 桩；保持 `!encoded_plan.is_empty() && (!gen_hint || hint_set)` 早退缓存逻辑，确保 `LogSlowQuery`（`gen_hint = false`）先生成 `encoded_plan` 后，`SummaryStmt`（`gen_hint = !in_restricted_sql`）不会重复编码 `PLAN`，只补算 `plan_hint` 并通过 `EncodedPlanWrites`（新增 `plan_hint: Option<String>`）在 `stmt_ctx` 不再被 `StmtExecInfo` 共享后写入 `stmt_ctx.set_plan_hint`。
   - `crates/observe/src/stmtsummary/statement_summary.rs`：`ElementInner` 增加 `plan_hint: String`，`new_stmt_summary_by_digest_element` 记下 `SummaryLazyInfo::get_encoded_plan` 返回的 `plan_hint`（仅首次创建该组摘要元素时计算并保存，与 Go 一致；`StmtExecLazyInfo::get_encoded_plan` 可由 `(String, Result<String, Error>, Option<String>)` 收敛为 `(String, String, Option<String>)`）。
   - `crates/observe/src/stmtsummary/reader.rs`：从 `uncollected` 移出 `PlanHint`；按 Go `reader.go:651` 直接返回 `GoValue::String(e.plan_hint.clone())`，**不使用** `convert_empty_to_nil`——无 hint 的语句（如 `SELECT 1`、`PointGet`、`COMMIT`、`InRestrictedSQL`）在 `PLAN_HINT` 列读出空串 `""` 而非 SQL `NULL`。

5. **`EXPLAIN [ANALYZE] FORMAT='hint'`**：
   - `crates/planner/src/core/common_plans.rs` 的 `Explain::render_result_deferred`：解除 `ExplainFormatHint` 的 `blocked("D13.3")` 桩，按 Go `common_plans.go:988-992` 用 `flatten_physical_plan(Some(target_plan), false)` 展平并调用 `gen_hints_from_flat_plan` + `restore_optimizer_hints`，写入单行单列 `vec![vec![hint_str]]`（`prepare_schema` 已设列名为 `"hint"`）。
   - `crates/poc/session/src/router/precheck.rs:16` 已放行 `EXPLAIN [ANALYZE] <SELECT>`，`crates/executor/src/builder.rs:542-598` 与 `crates/executor/src/explain.rs:119-128` 会在 `ANALYZE` 模式下先执行子计划再输出该静态行（`D12.12 spec` §1.2 同步更新）。

6. **清理 `BLOCKABLE_FIELDS` 残留 `SlowLogPrevStmt`**：
   - SL-3 已完成 `Prev_stmt` 的采集与写出，`crates/executor/src/adapter_slow_log.rs` 从不将其放入 `blocked_fields`；从 `crates/sessionctx/src/variable/slow_log.rs:369-379` 的 `BLOCKABLE_FIELDS` 删去 `SlowLogPrevStmt`（并调整 `crates/sessionctx/src/variable/slow_log_tests.rs:384`），使可边界字段表只保留当前真实存在边界的字段。

### 6.4 已知差异与边界

- **规划层注释 hint 消费（`D13.3`）未接通前的 `OriginalTableHints` 与 `Explain.ExecStmt`**：
  - Go 的 `getEncodedPlan`（`adapter.go:1978-1987`）在 `genHint` 分支还会从 `stmtCtx.OriginalTableHints` 挑选 9 类原 SQL hint（`memory_quota`、`use_toja`、`no_index_merge`、`max_execution_time`、`ignore_index`、`read_from_storage`、`merge`、`semi_join_rewrite`、`no_decorrelate`）追加到结果；Go 的 `Explain.RenderResult`（`common_plans.go:991`）会追加 `hint.ExtractTableHintsFromStmtNode(e.ExecStmt, nil)` 返回的全部语句级表 hint。
  - `#917`（`D02.2`）已将 `/*+ ... */` 解析为 `SelectStmt.table_hints: Vec<ast::TableOptimizerHint>`，但非空注释 hint 在规划早期仍停在 `D13.3` 的 hint 消费边界（`parse_stmt_hints` / `QBHintHandler::enter`）；能执行到本节路径的语句，`stmt_ctx.stmt_hints.original_table_hints` 与 `extract_table_hints_from_stmt_node` 必然为空。因此 `Explain` 暂不新增 `exec_stmt` 字段，`getEncodedPlan` 暂不需读取 `original_table_hints`，待 `D13.3` 放开注释 hint 消费时直接读取已统一的 `ast::TableOptimizerHint` 补齐。
- **尚未进入 `PhysicalKind` / `FlattenPhysicalPlan` 的算子与语句**：
  - `PhysicalIndexMergeReader`（`use_index_merge`）、`PhysicalUnionScan`（`extractTableAsName` 穿透）、`PhysicalCTE` 与 `flat.CTEs`（`D09.5`）、DML `Update` / `Delete`（`X`，`upd_1`/`del_1`）及 `PhysicalApply`（`D09.3` / `D09.6`）当前不在新栈算子或扁平计划中；对应语句不会在本栈执行，待相关块完成时自然接通。
- **与 `D09.10` / `govec_joinreorder` 的接口边界**：
  - `crates/planner/src/core/joinorder/util.rs:204-210, 256-261`（`FindAndRemovePlanByAstHint` / `IsDerivedTableInLeadingHint`）在本切面中保持原状，遇到 `block_offset > 1` 的 `LEADING` 顶点仍无条件返回 `blocked-by:D13.3`，与 `crates/planner/tests/govec_joinreorder.rs:53` 钉住的 `("join_reorder:D13.3", 3)` 完全一致；`LEADING` 注释 hint 的消费接入留给 `D13.3` 后续切面处理。
- **PlanCache 命中与 `PlannerSelectBlockAsName`（含 A3 实例缓存差异）**：
  - 在 Go 中，`OptimizeExecStmt`（`optimize.go:793`）总在查缓存前以 `processor = nil` 清空 `PlannerSelectBlockAsName`；**缓存未命中**会跑 `optimize` 重新写回派生表别名，而**缓存命中**时 `PlanCacheValue` 不保存 `PlannerSelectBlockAsName`，导致含派生表 join 的预处理语句在命中 Go 缓存时丢失 `leading(...)` 等跨块 join hint。Rust 遵循同样的 `builder.init(..., None)` 时机，单次语义与 Go 一致；但受 A3（实例缓存 vs Go 会话缓存，`§5.7`）命中时机差异影响，若一条含派生表 join 的预处理语句在 Go 恰好命中/未命中而 tidb-rs 相反，其首次入 summary 时的 `PLAN_HINT` 可能不同（发现时归入 A3 差异登记于 `tools/weekly/slowlog-expected.json`）。
- **`InExecute` 行为与 `PLAN` 列不同**：
  - 不同于 `EncodeFlatPlan`（`encode.rs:48`）在 `flat.InExecute == true` 时返回空串，Go 的 `GenHintsFromFlatPlan` **不检查** `flat.InExecute`——预处理 `EXECUTE` 语句的 `PLAN` 为空而 `PLAN_HINT` 仍正常生成（`PointGetPlan` 本身无算子 hint，生成 `""`）。另注：Rust `PlanBuilder::build_explain`（`planbuilder.rs:574-577`）会把 `OptimizedPlan::Execute(e)` 解包为 `e.plan`（当前路由器 `precheck.rs:13-22` 不路由预处理 `EXPLAIN`）；因 `GenHintsFromFlatPlan` 不看 `InExecute`，结果也不受影响。

### 6.5 测试与验证计划

- **govec（`explain` 领域）**：
  - 新增 `plan_hint` 与 `plan_hint_execute` 两种记录（先在 tracker 导出 Go v8.5.8 向量，并在 `crates/planner/tests/govec_explain.rs` 回放），覆盖：`TableReader`（TiKV 空索引尾随空格、聚簇主键 `order_index` / `no_order_index`、TiFlash `read_from_storage`）、`IndexReader` / `IndexLookUpReader`（二级索引 `use_index` + `[no_]order_index`）、`HashAgg` / `StreamAgg` + `agg_to_cop`、`Limit` / `TopN` + `limit_to_cop`、join 方法 hint（`merge_join`、`hash_join` semi-join、`hash_join_build` 及其回退 `hash_join_probe`、`inl_join` / `inl_hash_join` / `inl_merge_join`）、多表 `leading`（含派生表别名、`QueryBlockOffset = -1` 触发 `guess_qb_offset` 与冲突退化）、去重排序以及 `Execute` 包裹路径。
- **单元测试**：
  - `tidb-planner`：验证 `RestoreTableOptimizerHint`（反引号包裹、内部 `` ` `` 双写、全局小写、`use_index` 尾随空格、`leading` 省略 hint 级 `@qb`、`read_from_storage(tiflash[...])`）、`RemoveDuplicatedHints`、`get_table_name` 空别名处理、`guess_qb_offset` 冲突淘汰、`extract_ordered_physical_join_group` 拒绝笛卡尔积/半连接/bushy join，以及 `PlannerSelectBlockAsName` 在 `PlanBuilder::init` / `build_result_set_node` / `optimize_exec_stmt`（miss vs hit）的生命周期。
  - `tidb-observe::stmtsummary`：从 `reader_tests.rs::uncollected_columns` 移出 `PlanHint`，新增读取测试验证带 hint 与无 hint（空串 `""` 而非 `NULL`）两类行。
  - `tidb-sessionctx`：更新 `slow_log_tests.rs` 对应断言以反映 `BLOCKABLE_FIELDS` 移除 `SlowLogPrevStmt`。
- **会话级测试（`crates/session/src/tests.rs`）**：
  - 新增 `plan_hint_column_is_read_back_from_statements_summary`（校验普通扫描 / join / 无 hint 语句写回的 `PLAN_HINT` 值）及 `EXPLAIN [ANALYZE] FORMAT='hint'` 会话测试。
  - 将 `uncollected_summary_column_stops_before_open_and_is_not_summarized` 改为查询仍未采集的列（如 `AVG_TIDB_CPU_TIME`），继续验证边界列在 Open 前被拦截且不记入 summary。
- **每周对照工具（`tools/weekly/slowlog_match.py`）**：
  - 将 `"PLAN_HINT"` 从 `SUMMARY_BLOCKED_COLS` 移入 `SUMMARY_VALUE_COLS`，随周跑更新 `tools/weekly/slowlog-expected.json`（消除此前因边界而全量记为 `"PLAN_HINT": "blocked"` 的条目）。

### 6.6 本节用到的编号

- A3：实例级预处理计划缓存（例外）。
- D02.2：parser 运行时（hint 语法）。
- D09.1 / D09.3 / D09.5 / D09.6 / D09.10 / D09.13：视图、join、CTE、子查询、join 重排、优化器驱动。
- D10.9：扁平物理计划与 EXPLAIN。
- D12.0 / D12.12：执行器主路径与 EXPLAIN ANALYZE。
- D13.3：hint（查询块编号、表/语句级 hint 生成与还原）。
- D14.2：slow log、statements summary、Top SQL（本块）。
- X：不在移植范围内的功能（DML 写路径）。

## 7. 第六部分：D14.2 整体收尾与剩余功能规格（开工前置、Slow Log 对外契约、Stmt Summary 内存与持久化、Top SQL 与 Trace）

### 7.1 Rule 15 前置条件与 D12.13 收尾计划

根据 CLAUDE.md 规则 15（WIP 上限 15 块），当前在研块数已达 **15/15**，不能直接新开 `D14.2`。本 spec PR **不修改** `tidb-rs-tracker/data/block_parts.tsv`，也不占用 WIP 名额；须先完成 `D12.13` 关闭进入 `data/blocks_done.tsv`（WIP 15 → 14）并完成本节评审与 §7.7 决策，再正式开启 `D14.2`（WIP 14 → 15）。

#### 7.1.1 D12.13 全量盘点（286 函数，7 个 part）

截至 `tidb-rs` `origin/main`（`f38d2a2c`）与 `tidb-rs-tracker` `origin/main`（`528f793`）：

| Part | 函数数 | 状态 | 覆盖内容与当前进度 |
|---|---:|---|---|
| `core-8-tables` | 25 | `done` | 8 张核心 `INFORMATION_SCHEMA` 表（`IS1`–`IS4`，#1184–#1188） |
| `infoschema-static-meta` | 20 | `done` | 18 张静态元数据/权限表（`SM1`–`SM4`，#1192–#1200） |
| `runtime-local-diag` | 18 | `done` | 12 张本地运行时诊断表含 `STATEMENTS_SUMMARY_EVICTED`（`RL1`–`RL6`，#1208–#1214） |
| `stmtsummary-v1` | 11 | `done` | `STATEMENTS_SUMMARY` / `_HISTORY` v1 读取器（D14.2 + #1186） |
| `cluster-storage-diag` | 87 | 收尾中 | `CSD1`（#1247）、`CSD2a`（#1253）、`CSD2b`（#1258）、`CSD4`（#1262）、`CSD6`（#1259）、`CSD7b`（#1265）已合入；`CSD3`（#1260）、`CSD5`（#1255）、`CSD7a`（#1263）、`CSD8a`（#1266）待合入；`CSD8b`（#1274，DAG handler）与 `CSD8c`（#1276，server-side `CoprocessorServer` + `CLUSTER_*`）为最终两片 |
| `stmtsummary-v2` | 10 | `planned` | `pkg/executor/stmtsummary.go` 中的 `stmtSummaryRetrieverV2.*`、`newRowsReader`、`rowsReader.{pull,close}`、`buildTimeRanges`；显式 `blocked-by:D14.2`（仅在 `tidb_stmt_summary_enable_persistent=ON` 时触发） |
| `inspection-metrics-slowlog` | 115 | `planned` | 按外部依赖可明确拆成两组（见下表） |
| **合计** | **286** | — | **`CSD8b`/`CSD8c` 合入后已完成 161/286，剩余 125 函数集中在两个 `planned` part** |

`inspection-metrics-slowlog`（115 函数）按源码文件与外部依赖拆分：

| Go 源文件 | 函数数 | 对应 SQL 表 / 入口 | 核心机制与外部依赖 |
|---|---:|---|---|
| `pkg/executor/slow_query.go` | **41** | `INFORMATION_SCHEMA.SLOW_QUERY`（及 `CLUSTER_SLOW_QUERY` 本节点侧） | 纯本地慢日志文件读取器：读取 `SlowQueryFile` + 轮转与 `.gz` 文件、起止时间探测剪枝、正/逆向扫描、并发批量解析（`ParseSlowLogBatchSize=64`）、`PROCESS` 权限过滤、`plancodec` 解码。**无 Prometheus 依赖**，与 §7.3 的慢日志写出天然成对。 |
| `pkg/executor/metrics_reader.go` | 7 | `METRICS_SCHEMA.*`、`INFORMATION_SCHEMA.METRICS_SUMMARY` / `METRICS_SUMMARY_BY_LABEL` | 依赖实时 **Prometheus HTTP API**（`infosync.GetPrometheusAddr` + `promv1.API.QueryRange`，10s 超时）与基于 `METRICS_SCHEMA.*` 的内部 SQL。 |
| `pkg/executor/inspection_common.go` | 1 | `INFORMATION_SCHEMA.INSPECTION_RULES` | 静态规则名清单（无外部依赖，但与 `INSPECTION_RESULT`/`INSPECTION_SUMMARY` 配套）。 |
| `pkg/executor/inspection_summary.go` | 1 | `INFORMATION_SCHEMA.INSPECTION_SUMMARY` | 通过内部 SQL 查询 `METRICS_SCHEMA.*`（传递依赖 Prometheus）。 |
| `pkg/executor/inspection_result.go` | 40 | `INFORMATION_SCHEMA.INSPECTION_RESULT` | 诊断规则引擎，通过内部 SQL 查询 `CLUSTER_CONFIG`/`CLUSTER_INFO`/`CLUSTER_LOAD`/`CLUSTER_SYSTEMINFO` 及 `METRICS_SCHEMA.*`（传递依赖 Prometheus）。 |
| `pkg/executor/inspection_profile.go` | 25 | 非 SQL 表：仅由 HTTP 状态接口 `tikv_handler.go:1875` 调用 | 通过内部 SQL 查询 `METRICS_SCHEMA.*` 生成 Graphviz DOT 性能图（传递依赖 Prometheus + HTTP status handler）。 |

#### 7.1.2 D12.13 关闭进入 `blocks_done.tsv` 的方案与剩余函数归属

按 CLAUDE.md 规则 15（“every block it touched is either finished or its remaining functions are assigned to a named later slice”）、`data/blocks_done.tsv` 先例（如 `D07.1`、`D11.1`、`D11.2`）及 `tidb-rs-tracker/scripts/blocks/parts.py:247-258` 的校验约束：
- `parts.py check` 允许 `blocks_done.tsv` 中的块在 `block_parts.tsv` 保留 `planned` part（`metrics.py:546` 会按 `blocks_done.tsv` 跳过）；
- **关键硬约束（`parts.py:247, 256-258`）**：`data/stubs.tsv` 中不允许任何处于 `blocks_done.tsv` 的块残留 `kind == "temporary"` 的桩，且桩的 `block` 字段必须已在 `data/blocks.tsv` 注册（不能写未注册的切片名如 `D12.13-slow-query`）。当前 `data/stubs.tsv` 存在 **1** 条 `D12.13` `temporary` 桩：`crates/executor/src/memtable_reader.rs:692`（`build_mem_table` 对其余未移植内存表的兜底 `blocked("D12.13", ...)`）。因此关闭 `D12.13` 时必须同步处置该兜底桩。

`CSD8b`（#1274）与 `CSD8c`（#1276）合入后，`cluster-storage-diag`（87/87）标为 `done`，剩余 125 函数及 `build_mem_table` 兜底桩提供两条关闭路径（维护者已选定 **路径 A**）：

- **路径 A（已选定：合入 `CSD8b`/`CSD8c` 后立即关闭 `D12.13`，释放 WIP 给 `D14.2`）**：
  1. **`stmtsummary-v2`（10 函数）移交 `D14.2`**：与 `pkg/util/stmtsummary/v2`（119 未移植函数）由 §7.4 的同一决策统一处置（选 V2-A 则一并登记为架构豁免，且将 `stmt_summary_v2_blocked` 转为 `permanent`；选 V2-B 则一并在 `D14.2` `O-2b` 内移植）。
  2. **`pkg/executor/slow_query.go`（41 函数，`INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY` 本地读取器）移交 `D14.2`**：无 Prometheus 依赖，与慢日志写出天然成对；在 `build_mem_table` 将 `SLOW_QUERY` / `CLUSTER_SLOW_QUERY` 显式路由至 `blocked-by:D14.2`（成为 `D14.2` 第 9 个临时桩），并由本块新增切片 **`O-3a` + `O-3b`**（§7.8）完成移植与消桩。
  3. **`metrics_reader.go`（7）+ `inspection_*.go`（67）= 74 函数**：依赖外部 Prometheus HTTP API 与 `METRICS_SCHEMA.*` 巡检框架；保持显式拒绝不静默降级，在 `build_mem_table` 将其拆出并在 `data/stubs.tsv` 登记为 `block = D12.13, kind = delegated`（交由集群 Go TiDB 节点或待后续 Prometheus 客户端切片接入；`parts.py:256-258` 仅禁止已完成块残留 `temporary` 桩，`delegated` 合法）。
  4. **Tracker 移交记录方式**：沿用 `D07.1` / `D11.1` / `D11.2` 的 `blocks_done.tsv` 先例，**不改写** `data/func_blocks.tsv` 中的原始块归属（`D14.2` 在 `func_blocks.tsv` 保持 390 函数，`D12.13` 保持 286 函数），而是在 `D12.13` 的 `blocks_done.tsv` 证据行与 `block_parts.tsv`（`stmtsummary-v2`、`inspection-metrics-slowlog`）明确写清“51 个函数移交 D14.2（`O-2`/`O-3a`/`O-3b` 承接），74 个 Prometheus 函数标 `delegated`”；待 `O-3a`/`O-3b` 合入后在 `D12.13` 与 `D14.2` 的 `block_parts.tsv` 证据中同步交叉标注（消除全部 `D14.2` 临时桩后方可将 `D14.2` 写入 `blocks_done.tsv`）。
  5. 随 `CSD8c`（或紧随其后的独立 close-out PR）处理 `memtable_reader.rs:692` 兜底桩后，在 `tidb-rs-tracker/data/blocks_done.tsv` 登记 `D12.13`（`161/286`），`parts.py check` 全绿。WIP 降至 14/15，随后正式开启 `D14.2`。（注：在 `D14.2` 正式开块之前，仅 `READONLY_MEMORY_GLOBAL_SYSVARS` 遗漏同步修复作为独立 bugfix PR 提前提交，不违反 Rule 15。）
- **路径 B（未选，留档备查：先在 `D12.13` 内补齐 `slow_query.go` 41 函数，再关闭 `D12.13`）**：
  - 在关闭 `D12.13` 前先完成 `INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY`（使 `D12.13` 以 `202/286` 关闭，只留 `stmtsummary-v2` 10 函数移交 `D14.2` 与 74 个 Prometheus 巡检函数标 `delegated`），然后再开启 `D14.2`。

---

### 7.2 D14.2 全量函数盘点（390 原属 + 51 路径 A 移交）与 9 个 Tracker 边界桩现状

#### 7.2.1 `data/func_blocks.tsv` 中的全部 390 个 D14.2 函数与路径 A 移交的 51 函数

| 子模块（Go 路径） | 总函数数 | 已移植 | 未移植 | 说明 |
|---|---:|---:|---:|---|
| `pkg/sessionctx/variable/slow_log.go` | 5 | 5 | 0 | **100% 完成**（SL-1/SL-2，`crates/sessionctx/src/variable/slow_log.rs`） |
| `pkg/util/plancodec/`（`id.go` 2 + `codec.go` 21 + `binary_plan_decode.go` 6） | 29 | 28 | 1 | 仅缺 `DecodeNormalizedPlan`（`codec.go:88`，约 15 行，O-1 补齐至 **29/29**） |
| `pkg/util/stmtsummary/`（v1：`evicted.go` 11 + `reader.go` 11 + `statement_summary.go` 34） | 56 | 44 | 12 | 其中 5 个 `Set*` 钩子已在 `session_hooks_b2.rs` 用原子变量内联实现，1 个 `maxStmtCount` 无调用者，1 个 `convertEmptyToNil` 已在 `reader.rs:393` 移植；真正未移植的 5 个为：SPM 绑定捕获 2 个（`GetBindableStmtFromCluster`、`GetMoreThanCntBindableStmt`）与 N10 RU 聚合 3 个（`StmtRUSummary.{Add,Merge}`、`avgSumFloat`） |
| `pkg/util/stmtsummary/v2/`（`column.go` 6 + `logger.go` 31 + `reader.go` 38 + `record.go` 10 + `stmtsummary.go` 40） | 125 | 6 | 119 | 已匹配 6 个仅是 `session_hooks_b2.rs:895-972` 的 `go-dep:` 系统变量包装（`SetEnabled`/`SetEnableInternalQuery`/`SetRefreshInterval`/`SetHistorySize`/`SetMaxStmtCount`/`SetMaxSQLLength`，均仅走 `!stmt_summary_persistent()` v1 分支）；其余 119 个为本地 JSONL 持久化写入/滚动/并发读端（归 §7.4 决策 V2-A / V2-B） |
| `pkg/util/topsql/**`（`collector/cpu.go` 15 + `reporter/*` 91 + `reporter/mock/*` 21 + `reporter/metrics` 2 + `state` 3 + `stmtstats` 30 + `topsql.go` 13） | 175 | 4 | 171 | 已匹配 4 个为 `reporter/metrics`（`InitMetricsVars`/`init`）与 `topsql`（`Close`/`init`，`hook_state.rs` 另有 `state` 常量/原子 `go-dep:`）；`reporter/mock/*` 21 个为纯测试 mock（与已标 `X` 的 `collector/mock` 对称）；其余 150 个归 §7.5 决策 TS-A / TS-B / TS-C |
| **Trace 相关文件** | **0** | — | — | **澄清**：`data/blocks.tsv` 简介虽写了 `trace`，但 `func_blocks.tsv` 中 D14.2 含 **0** 个 trace 函数（`pkg/executor/trace.go` 11 函数归 `D12.12`，`pkg/util/tracing/` 32 函数归 `D14.0`，见 §7.6） |
| **D14.2 原属小计（`func_blocks.tsv`）** | **390** | **87** | **303** | — |
| *(路径 A 自 D12.13 移交)* `pkg/executor/slow_query.go` | 41 | 0 | 41 | `INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY` 本地读取器（约 1,286 行 Go）；由本块 **`O-3a` + `O-3b`** 移植（§7.8） |
| *(路径 A 自 D12.13 移交)* `pkg/executor/stmtsummary.go`（`stmtsummary-v2`） | 10 | 0 | 10 | `stmtSummaryRetrieverV2.*`、`newRowsReader`、`rowsReader.{pull,close}`、`buildTimeRanges`；随 §7.4 V2-A/B 决策一并处置（V2-A 下随 `v2/` 119 函数一并豁免，V2-B 下归 `O-2b`） |
| **含移交工作量总计** | **441** | **87** | **354** | `func_blocks.tsv` 保持原归属不变，移交关系在 `blocks_done.tsv` 与 `block_parts.tsv` 交叉记录（§7.1.2） |

#### 7.2.2 `data/stubs.tsv` 中全部 `D14.2` 边界桩（现有 8 个 + 路径 A 关闭 D12.13 时新增第 9 个）

| # | Rust 位置 | 桩函数 | 触发条件与根因 | 处置切片 / 归属 |
|---|---|---|---|---|
| 1 | `crates/executor/src/adapter_slow_log.rs:428` | `set_slow_log_items` | `keyspace_name` 非空时把 `Keyspace_ID` 写入 `Blocked_fields`（缺 `Store.GetCodec().GetKeyspaceID()`）。但 `crates/store/src/driver/mod.rs:295-301` 按 N11 §1（API v1-only）已拒绝非空 `keyspaceName`，生产不可达。 | **O-1**：参照同函数 L406（`blocked-by:N10`）惯例，重标为 `// glue: blocked-by:N11`。注：`parts.py:53` `BLOCK_ID` 仅识别 `D*`/`EXC.*`/`X`/`DEF.*`，因此重标后该行将从 `stubs.tsv` 移除（D14.2 桩数减 1，不保留 `permanent` 行，仅由源码注释跟踪 N11 缺口） |
| 2 | `crates/executor/src/internal/exec/executor.rs:495` | `top_sql_enabled` | 恒返回 `false`，跳过 `topsql.RegisterSQL`/`RegisterPlan`。 | **O-2**：随 §7.5 裁决落定（选 TS-A 则正式按架构豁免收口并移除临时桩） |
| 3 | `crates/executor/src/stmtsummary.rs:255` | `stmt_summary_v2_blocked` | `tidb_stmt_summary_enable_persistent=ON` 且非 `SkipRequest` 时在 `Open` 前报 `blocked-by:D14.2`。 | **O-2**：随 §7.4 裁决落定（选 V2-A 则在 `stubs.tsv` 转为 `kind = permanent` 正式豁免；选 V2-B 则在 `O-2b` 移植移除） |
| 4 | `crates/observe/src/stmtsummary/reader.rs:417` | `uncollected`（`AVG_TIDB_CPU_TIME`） | 读取 `STATEMENTS_SUMMARY*` 的 `AVG_TIDB_CPU_TIME` 列时在 `Open` 前报 `blocked-by:D14.2`（注：同函数内另有 6 个 `N10` RU 列继续归 `N10`）。 | **O-2**：随 §7.5 + §7.7 第 4 项裁决落定（推荐 A1-strict：解除 D14.2 临时桩，`OFF` 返回 `0`，`ON` 报边界） |
| 5 | `crates/planner/src/logicalop/logical_limit.rs:90` | `limit_hash_code_boundary` | `LogicalLimit.HashCode` 等 `plancodec.TypeStringToPhysicalID`；**依赖已全部移植**（`tidb_observe::plancodec::id::type_string_to_physical_id` 4 字节大端 `u32` 类型 ID + 4 字节 `QueryBlockOffset` + 8 字节大端 `u64` `Offset`/`Count`，见 §7.6）。 | **O-1**：直接移植并删桩（~15 行） |
| 6 | `crates/planner/src/logicalop/logical_projection.rs:227,229,510` | `projection_boundary` | `LogicalProjection.HashCode`；依赖（含 `Expression::hash_code`）**已全部移植**。 | **O-1**：直接移植并删桩（~20 行） |
| 7 | `crates/planner/src/logicalop/logical_selection.rs:62,64,225` | `selection_boundary` | `LogicalSelection.HashCode`；依赖（含条件哈希按 `[u8]::cmp` 排序 + `Expression::hash_code`）**已全部移植**。 | **O-1**：直接移植并删桩（~25 行） |
| 8 | `crates/planner/src/logicalop/logical_table_dual.rs:52` | `table_dual_hash_code_boundary` | `LogicalTableDual.HashCode`；依赖**已全部移植**。 | **O-1**：直接移植并删桩（~12 行） |
| 9 *(路径 A 关闭 D12.13 时新增)* | `crates/executor/src/memtable_reader.rs` | `build_mem_table`（`SLOW_QUERY` / `CLUSTER_SLOW_QUERY`） | 路径 A 关闭 `D12.13` 时从 `build_mem_table` 兜底桩拆出并路由至 `blocked-by:D14.2`。 | **`O-3a` + `O-3b`**：移植 `pkg/executor/slow_query.go`（41 函数）并在 `O-3b` 移除该临时桩，之后方可在 tracker 关闭 `D14.2` |

> 顺带清理的过期文档项（随本 spec PR 同步修正）：
> - `tasks.md` 中 `P1-2`（`ResourceGroupTagBuilder.EncodeTagWithKey` 已在 `crates/kv/src/copr.rs:156` 与 `crates/store/src/util/resourcegrouptag.rs:76` 移植并接入全链路）、`PE-1`/`PE-2`/`WK-1`/`SL-1`/`WK-2`、以及 `S-5` 的 `STATEMENTS_SUMMARY_EVICTED`（已于 D12.13 RL2 `#1210` 完成）均补勾 `[x]`；
> - `functions.tsv` 中 3 个 `ToEvictedCountDatum` 函数的过期 `not_ported` 标注已清空；
> - `spec.md §5.8` 第 5 条关于 `Mem_max`/`Disk_max` 未采集的旧表述已同步为与 §5.7 一致（#878 已接入）。

---

### 7.3 Slow Log 对外契约：与 Go v8.5.8 逐字段核对与剩余差异

慢日志文件（`tidb-slow.log`）是运维排障、TiDB Dashboard、`pt-query-digest` 及 `INFORMATION_SCHEMA.SLOW_QUERY` 直接消费的**对外契约**。本节对当前代码库中已落地的慢日志实现与 Go v8.5.8 进行逐字段复核，替代 §5.3 开工前的历史清单作为最新基线。

#### 7.3.1 58 项 `SlowLogFormat` 字段现状核对（`crates/sessionctx/src/variable/slow_log.rs`）

- **结构与顺序**：Go `SlowQueryLogItems` 全部 37 个结构体字段（Rust 侧 38 字段，多 `blocked_fields` 集合）、`SlowLogFormat` 全部 58 项输出（含 `# Time:` RFC3339Nano 本地时区格式、字段名大小写、分隔空格、空值省略条件、JSON `SetEscapeHTML(false)` 编码、末尾 `use <db>;` 与 SQL 文本）以及 `crates/log/src/sink.rs` 的慢日志轮转（`max_size`/`max_days`/`max_backups`/异步 gzip）均已按 Go v8.5.8 移植。
- **规则与限流**：`SlowLogRuleFieldAccessors` 全部 **31** 个可匹配规则字段（`SLOW_LOG_RULE_FIELD_MATCHERS` 30 个唯一字段 + `adapter_slow_log.rs` 注册的 `plan_digest`）均已采集（`EXPECTED_BLOCKED_UNCOLLECTED_RULES = 0`），`tidb_slow_log_rules` 与 `tidb_slow_log_max_per_sec` 均已加入 `READONLY_MEMORY_GLOBAL_SYSVARS` 跨节点同步。
- **每周门禁实况**：`tools/weekly/slowlog-expected.json` 当前含 **`0` 条 D14.2 `blocked` 项**与 **`0` 条 `summary` `blocked` 项**；`workloads` 下尚余 **310** 条 `N10` `blocked` 项（`155` 条 `Request_unit_read` + `155` 条 `Time_queued_by_rc`，均属 N10 资源管控，其余为 §5.7 已确认的 A3/R48/R56 预期差异）。
- **逐项核对中仍存在差异或边界的 5 项（其余 53 项已与 Go v8.5.8 对齐或只读阶段无关）**：

| 字段 | Go v8.5.8 写出条件 | tidb-rs 当前行为 | 归属与处置 |
|---|---|---|---|
| `Keyspace_ID` | `keyspace_name != ""` 时写 `# Keyspace_ID: <u32>` | 写入 `# Blocked_fields: Keyspace_ID`（`adapter_slow_log.rs:428`） | **生产不可达**：`TiKVDriver::open_with_options`（`crates/store/src/driver/mod.rs:295-301`）按 N11 §1 拒绝非空 `keyspaceName`。O-1 重标桩为 `N11`。 |
| `Request_unit_read`（`RRU`）与 `Time_queued_by_rc` | `> 0` 时写出 | 读取过存储（TiKV/TiFlash）时写入 `# Blocked_fields:`（`adapter_slow_log.rs:402-409`） | `blocked-by:N10`（资源管控），不属 D14.2；`Request_unit_write` 因 tidb-rs 不执行写语句，恒为 0 不写出。 |
| `Binary_plan` | `tidb_generate_binary_plan=ON` 且编码成功 | 正常查询与 Go 解码后逐行一致；遇 cost-v1（EXC.B5）或未移植分区子路径时写入 `# Blocked_fields: Binary_plan`（`adapter_slow_log.rs:411-423`） | 已有预期边界，非 D14.2 缺口。 |
| `Tidb_cpu_time` | Top SQL 开启且 `> 0` 时写出（默认关闭不写） | 恒为 0 不写出，**不入** `Blocked_fields`（§5.7，`Tikv_cpu_time` 已全路径采集） | 与 §7.5 Top SQL 决策绑定：选 TS-A 则默认 `tidb_enable_top_sql=OFF` 下与 Go 逐字节一致；开启 `ON` 时的说明写入架构豁免文档。 |
| `Mem_max` / `Disk_max` | `> 0` 时写出 | 已接入 `SessionVars.mem_root` / `disk_root`；数值反映 Rust 内存/落盘计账字节数而非 Go 运行时字节数（§5.7） | 已有预期差异，周跑比较“是否出现及是否为 0 一致”。 |

#### 7.3.2 对外契约保障项

1. **与 Go `INFORMATION_SCHEMA.SLOW_QUERY` 的双向兼容**：`# Blocked_fields:` 仅在存在未采集字段时出现在 `# Succ:` 之前；Go `pkg/executor/slow_query.go:750-765` 对未知字段返回 `true` 静默跳过，不产生 warning（已由 `slow_query_reader_ignores_blocked_fields_line` 与 tracker Go 测试共同钉住）。
2. **非 UTC 时区契约**：`# Time:` 必须使用服务器本地时区（`crates/log/src/slow_query_logger.rs:33` 调用 `tidb_base::gostd::time::now()`，取本地时区）输出 RFC3339Nano（与 Go `slow_query_logger.go:65` 一致）。O-1 补充 `TZ=Asia/Tokyo` 下的慢日志时间格式单测与 E2E 核对。
3. **慢日志周边归属**：`Domain.LogSlowQuery`（内存 top-N，仅 `ADMIN SHOW SLOW` 消费）归 `D12.12`；`pkg/executor/slow_query.go`（`SLOW_QUERY` / `CLUSTER_SLOW_QUERY` 读取器，41 函数）原属 `D12.13`，按维护者已选定的路径 A（§7.1.2）移交本块并在切片 **`O-3a` + `O-3b`**（§7.8）完成移植。

---

### 7.4 Statements Summary：内存上限、淘汰机制、跨节点同步与 v2 持久化

#### 7.4.1 v1 内存上限与淘汰机制（与 Go v8.5.8 逐项对照）

Go v8.5.8 v1（`pkg/util/stmtsummary/`）与 `tidb-rs`（`crates/observe/src/stmtsummary/`）采用完全相同的**“条目数 + 单条长度”双上界模型**（非精确字节配额，`SimpleLRUCache` `quota = 0`）：

| 控制维度 | 系统变量 / 常量 | 默认值 | 范围 | Go v8.5.8 与 tidb-rs 行为对齐核对 |
|---|---|---:|---|---|
| 总开关 | `tidb_enable_stmt_summary` | `ON` | bool | 切为 `OFF` 时调用 `Clear()`，同时清空 `summary_map` 与 `other` 淘汰桶（`statement_summary.go:459-466`、`statement_summary.rs:442`） |
| 内部查询 | `tidb_stmt_summary_internal_query` | `OFF` | bool | 切为 `OFF` 时调用 `clear_internal()` 仅移除内部语句条目（`statement_summary.rs:451`） |
| Digest 条目上限 | `tidb_stmt_summary_max_stmt_count` | `3000` | `1..=32767` | 驱动 `SimpleLRUCache` 容量上限，键为 `StmtDigestKey(digest, schema, prev_digest, plan_digest, resource_group)`。**LRU 满后插入新键**：触发 `on_evict` 将最旧 digest 全部历史区间合并进 `StmtSummaryByDigestEvicted`（`evicted.rs:97`）。**动态缩容（`SetCapacity`）**：`crates/sessionctx/src/kvcache.rs:291-302` 与 Go `SimpleLRUCache.SetCapacity` 一致，直接丢弃尾端最旧条目、**不调用 `on_evict`**。 |
| 窗口刷新周期 | `tidb_stmt_summary_refresh_interval` | `1800`s | `1..=2147483647` | 当前窗口起点按 `now / interval * interval` 对齐；过期采用惰性切换（下次 `add` 创建新桶、读端过滤超出窗口） |
| 单 Digest 历史桶上限 | `tidb_stmt_summary_history_size` | `24` | `0..=255` | 每个 digest 的 `history`（`VecDeque`）在 `add()` 时截断至 `max(history_size, 1)`（始终保留当前窗口）；`other` 淘汰桶的 `history` 截断至 `history_size` |
| 单条 SQL 截断上限 | `tidb_stmt_summary_max_sql_length` | `4096` | `0..=2147483647` | `format_sql` 将 `normalized_sql` 与 `sample_sql` 截断至 `max_sql_length` 字节并追加 `(len:<origLen>)`（`statement_summary.rs:939`） |
| 单条编码计划上限 | `MaxEncodedPlanSizeInBytes`（编译常量） | `1 MiB` | 固定 | `sample_plan` 与 `sample_binary_plan` 超出 `1 MiB` 分别替换为 `PlanDiscardedEncoded` / `BinaryPlanDiscardedEncoded`（`statement_summary.rs:661-670`） |

**淘汰读取契约**：
- `STATEMENTS_SUMMARY` / `STATEMENTS_SUMMARY_HISTORY`：仅在未下推 `DIGEST` 过滤条件（`checker.is_none()`）时追加 `other` 汇总行（`DIGEST`/`QUERY_SAMPLE_TEXT` 为 `NULL`），与 Go `reader.go:87-91,110-113` 一致。
- `STATEMENTS_SUMMARY_EVICTED`：返回 `[BEGIN_TIME, END_TIME, EVICTED_COUNT]`（已于 D12.13 RL2 `#1210` 接入）。

#### 7.4.2 已定位的缺陷：混合集群 `SET GLOBAL tidb_*stmt_summary*` 未同步（O-1 修复）

核查 `crates/sessionctx/src/variable/session.rs:992-1003` 发现：`READONLY_MEMORY_GLOBAL_SYSVARS` 白名单目前含 **10** 个变量，**遗漏了全部 6 个 `tidb_*stmt_summary*` 动态全局变量**（`tidb_enable_stmt_summary`、`tidb_stmt_summary_internal_query`、`tidb_stmt_summary_refresh_interval`、`tidb_stmt_summary_history_size`、`tidb_stmt_summary_max_stmt_count`、`tidb_stmt_summary_max_sql_length`）及 2 个 `tidb_top_sql_max_*` 变量。

- **根因与影响**：这 6 个变量的 `sg_*` 钩子（`crates/sessionctx/src/variable/session_hooks_b2.rs:896-982`）只写进程内原子变量与内存 LRU 容量，无任何写/DDL/PD 副作用（在 Go `pkg/domain/sysvar_cache.go:138-146` 中每次 `rebuildSysVarCache` 均会执行，包括 `OFF` 时清空 map / 内部查询条目）。遗漏白名单会导致：在混合集群的 Go TiDB 节点执行 `SET GLOBAL tidb_stmt_summary_max_stmt_count = 100` 或 `SET GLOBAL tidb_enable_stmt_summary = OFF` 后，`tidb-rs` 节点重建 sysvar 缓存（`SysVarSync::rebuild`）时**不会调用这 6 个 `SetGlobal` 钩子**，其内存上限、截断长度、刷新周期和开关仍停留在默认值，与集群配置脱节。
- **修复方案与边界测试（O-1）**：将全部 6 个 `tidb_*stmt_summary*` 变量与 2 个 `tidb_top_sql_max_*` 变量加入 `READONLY_MEMORY_GLOBAL_SYSVARS`。同时核对 `sg_tidb_stmt_summary_max_stmt_count`（`session_hooks_b2.rs:956-968`）：该函数先执行 `MaxStmtCount.store(v as u32)` 再调用 `m.set_capacity(v as u32)`（顺序与 Go `statement_summary.go:513-517` 一致）；须在 O-1 同步测试 `validate_with_relaxed_validation` 在输入 `"0"`、`"-1"`、`""` 与正常缩容值时是否先被钳位到 `[1, 32767]`（避免负值 `v as u32` 回绕或 `0` 覆盖 `MaxStmtCount` 后 `set_capacity` 报错）。

#### 7.4.3 v1 剩余 5 个未移植函数的归属

- `GetBindableStmtFromCluster`、`GetMoreThanCntBindableStmt`（2 函数）：仅由 SQL Plan Management 自动绑定演进/捕获写路径调用，只读阶段无调用者 → 标为写路径/SPM 延后（或 `X`）。
- `StmtRUSummary.Add`、`StmtRUSummary.Merge`、`avgSumFloat`（3 函数）：仅用于 `N10` Request Unit 聚合列 → 归 `N10`。

#### 7.4.4 v2 持久化模式（`pkg/util/stmtsummary/v2` 125 函数 + `D12.13` `stmtsummary-v2` 10 函数）

**Go v8.5.8 实况与 tidb-rs 当前静默缺陷**：
- Go 默认**关闭**（`pkg/config/config.go:960`：`StmtSummaryEnablePersistent: false`，TOML/JSON 配置键名为 `tidb_stmt_summary_enable_persistent`，对应 `crates/base/src/config/types_gen.rs:1322-1325`），启动时只读实例配置（`tidb-statements.log`、保留 3 天、单文件 64 MB、无 gzip 压缩、每行一条 JSON `StmtRecord`、`tidb_stmt_summary_history_size` 在 v2 下无作用）。
- 依赖本地可写 POSIX 磁盘与 `lumberjack.v2` 轮转；在只读磁盘上 `v2/logger.go:37-41` 会静默退化为 `zap.NewNop()` 丢弃所有轮转窗口；且 `STATEMENTS_SUMMARY_EVICTED` 在 v2 中仅返回当前内存窗口。
- **tidb-rs 当前已定位的写路径缺陷（属 rs 相对 Go 的正确性 bug，与 V2-A/B 决策无关，划入 O-1 优先修复）**：
  - **Go v8.5.8 行为**：`ExecStmt.SummaryStmt`（`pkg/executor/adapter.go:2004`）调用 `stmtsummaryv2.Enabled()`，写入走 `stmtsummaryv2.Add`（`pkg/util/stmtsummary/v2/stmtsummary.go:505-509`）；开启 `Instance.StmtSummaryEnablePersistent` 后只操作 `GlobalStmtSummary`，**永不触碰 v1 `StmtSummaryByDigestMap`**（6 个 `Set*` 包装同理只走 v2 分支）。
  - **tidb-rs 当前行为**：`ExecStmt::summary_stmt`（`crates/executor/src/adapter.rs:1404-1421, 1554`）未检查 `stmt_summary_enable_persistent`，总是读 v1 `enabled()`/`enabled_internal()` 并调用 `StmtSummaryByDigestMap.add_statement(...)`；与此同时 6 个 `sg_tidb_*stmt_summary*` 钩子（`session_hooks_b2.rs:896-982`）在 `stmt_summary_persistent() == true` 时全部空操作。结果是开启持久化时：读端在 `stmt_summary_v2_blocked` 报错，而写端仍在不断填充一份无人可读、且无法通过 `SET GLOBAL tidb_enable_stmt_summary = OFF` 关停或 `max_stmt_count` 缩容的 v1 map（其内存虽仍受 v1 默认值 3000 digests × 24 windows 上界约束、并非无界增长，但属于无效浪费且偏离 Go 行为）。
  - **O-1 修复（不依赖 V2-A/B 决策）**：无论后续选 V2-A 还是 V2-B，开启持久化时均不得触碰 v1 `StmtSummaryByDigestMap`——使 `enabled()` / `enabled_internal()` 在 `stmt_summary_enable_persistent == true`（且尚未移植 v2 写入端）时返回 `false`，让 `ExecStmt::summary_stmt` 走 Go 的 `!Enabled()` 分支（跳过 `add_statement` 并清空 `PrevStmtDigest`），并补单测验证开启持久化配置时 v1 map 始终为空。仅“启动时报错拒绝或告警”部分取决于 V2-A/B 裁决，留在 O-2 处理。

**方案对比（提请 §7.7 第 2 项拍板）**：

| 方案 | 内容与行为 | 优点 | 缺点 / 风险 |
|---|---|---|---|
| **V2-A（推荐）** | 不移植 `pkg/util/stmtsummary/v2`（119 未移植函数）及路径 A 移交的 `D12.13` `stmtSummaryRetrieverV2`（10 函数）；默认保持 `tidb_stmt_summary_enable_persistent = false`（与 Go 默认一致）。当用户显式开启该实例配置时：(1) O-1 已确保不触碰 v1 `MAP`；(2) O-2 补启动时显式拒绝/告警（符合宪章第五条）；(3) `STATEMENTS_SUMMARY*` 读取保持在 `Open` 前返回 `stmt_summary_v2_blocked` 并在 `data/stubs.tsv` 将该桩转为 `kind = permanent`，119 + 10 个函数在 tracker 一并登记为架构豁免。 | 贴合 Go 默认配置与无状态只读计算节点定位；避免维护 ~3,000+ 行 JSONL 滚动写入器、1s 后台旋转协程与并发文件扫描管线；零静默降级（宪章第五条）。 | 显式开启 `tidb_stmt_summary_enable_persistent = true` 的集群在 `tidb-rs` 节点上无法读取磁盘历史摘要。 |
| **V2-B** | 完整移植 `pkg/util/stmtsummary/v2`（119 未移植函数）与路径 A 移交的 `stmtSummaryRetrieverV2`（10 函数）（切片 `O-2a` + `O-2b`）。 | 覆盖 `tidb_stmt_summary_enable_persistent = true` 场景。 | 需 4–5 个大 PR，引入本地文件滚动与后台持久化线程，对默认配置无收益，且在无状态/只读卷部署下本就不可靠。 |

---

### 7.5 Top SQL（175 函数）：架构分析与“是否仅做开关不做上报”决策

#### 7.5.1 Go v8.5.8 Top SQL 现状与 tidb-rs 已有基础

Go v8.5.8 的 Top SQL 分为 4 层：
1. **系统变量与全局开关**：`tidb_enable_top_sql`（默认 **`OFF`**，同步至 PD 全局配置 `enable_resource_metering`）、`tidb_top_sql_max_time_series_count`（默认 `100`，`1..=5000`）、`tidb_top_sql_max_meta_count`（默认 `5000`，`1..=10000`）。**这 3 个系统变量及其原子读写钩子已在 `tidb-rs` 移植**（`sysvar_data.rs:337-343`、`session_hooks_b2.rs:348-375`）。
2. **TiKV RPC 染色（`ResourceGroupTag`）**：`StatementContext.GetResourceGroupTagger` + `ResourceGroupTagBuilder.EncodeTagWithKey` 将 `(SqlDigest, PlanDigest, TableId, Label)` 编入每个 TiKV RPC 的 `ResourceGroupTag`。**已在 `tidb-rs` 全链路移植并生效**（`crates/kv/src/copr.rs:156`、`crates/store/src/util/resourcegrouptag.rs:76`、distsql/copr/tikv driver）。
3. **TiDB 侧 CPU 采样与执行统计**：`collector/cpu.go`（15 函数）复用 Go 原生 `runtime/pprof.StartCPUProfile` + `pprof.SetGoroutineLabels` 按 1s 切片把 CPU 采样归因到 `(sql_digest, plan_digest)` 与 `sql_global_uid`；`stmtstats/`（30 函数）每 1s 聚合执行次数、耗时、网络字节与 TiKV RPC 次数。
4. **gRPC 上报（`reporter/` 91 函数 + `reporter/mock/` 21 测试 mock）**：60s 周期通过 `tipb.TopSQLPubSub/Subscribe`（服务端流，供 ng-monitoring 拉取）或旧版 `tipb.TopSQLAgent`（客户端推流）发送 `TopSQLRecord`、`SQLMeta`、`PlanMeta`。

#### 7.5.2 三种方案对比（重点回答：Top SQL 是否只做开关不做上报）

| 维度 | 方案 TS-A（推荐：仅保留开关 + Sysvars + TiKV 染色，不做 CPU 采样与 gRPC 上报） | 方案 TS-B（折中：仅实现 `SQLMeta`/`PlanMeta` + `TopSQLPubSub` 推元数据，不做 CPU 采样） | 方案 TS-C（全量移植 CPU 采样 + `stmtstats` + gRPC 上报） |
|---|---|---|---|
| **SQL / Sysvar 对外契约** | 100% 兼容（`SHOW/SELECT/SET GLOBAL tidb_enable_top_sql` 与 `tidb_top_sql_max_*`，O-1 补齐 `READONLY_MEMORY_GLOBAL_SYSVARS` 同步）。 | 同左。 | 同左。 |
| **TiKV 侧 Top SQL / KeyViz** | 每个 TiKV RPC 已带 `ResourceGroupTag`，TiKV 正常统计 CPU；但仅在 `tidb-rs` 跑过的新 digest 在 Dashboard 上若无 Go 节点补充 `SQLMeta`/`PlanMeta` 会显示 digest 哈希而非文本。 | ng-monitoring 可订阅 `tidb-rs` 并反解 `tidb-rs` 执行过的全部 SQL/Plan 文本，TiKV TopSQL 展示完整。 | TiKV + TiDB 两侧展示均完整。 |
| **TiDB 侧 CPU 归因** | 不采集（TiDB 侧 Top SQL CPU 与慢日志 `Tidb_cpu_time` 恒为 0；`AVG_TIDB_CPU_TIME` 见下述子选项）。 | 同左（`cpu_time_ms = 0`）。 | 需引入 `pprof-rs` / Linux `SIGPROF`（或 `perf_event`）并在 Tokio 每次 `Future::poll()` 前后切换 TLS 标签——Rust/Tokio 无 Go `SetGoroutineLabels` 等价机制，存在高并发 poll 额外开销、Linux 强绑定与信号安全/死锁风险。 |
| **外部 gRPC 路由** | 不暴露 `tipb.TopSQLPubSub`（ng-monitoring 若直连 `tidb-rs` 订阅返回 `UNIMPLEMENTED`）。 | 暴露 `tipb.TopSQLPubSub/Subscribe` 服务端流，ng-monitoring 订阅正常不报错。 | 暴露 `TopSQLPubSub` + `TopSQLAgent` 客户端。 |
| **工作量与维护成本** | 极低（~100 行清理与测试，1 个 PR 即可随 O-2 收尾 D14.2）。 | 中高（~100 函数 / ~2,000+ 行 Rust：gRPC streaming + 60s 聚合窗口 + LRU meta 缓存，3–4 个 PR）。 | 很高（150 函数 / ~3,500+ 行 + 底层信号采样器，5+ PR，长期稳定性风险高）。 |

**推荐结论**：推荐 **方案 TS-A**。核心依据是：(1) Go 的 Top SQL CPU 采样深度绑定 Go runtime 的 goroutine pprof label 机制，在 Rust/Tokio work-stealing 异步运行时上没有零开销、跨平台且信号安全的等价物；(2) `tidb_enable_top_sql` 默认关闭，且 TiKV 侧最核心的 `ResourceGroupTag` 染色已经生效；(3) 混合集群中若运维需要完整 Dashboard 文本反解，可在后续有明确产品需求时再单独开启 TS-B（`TopSQLPubSub` 元数据流），无需在本阶段阻塞 D14.2 收尾。

**选 TS-A 时对 `STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME` 的配套子决策（§7.7 第 4 项）**：
- **(A1，推荐)**：当 `tidb_enable_top_sql = OFF`（默认）时，`AVG_TIDB_CPU_TIME` 返回 `0`（与 Go v8.5.8 默认状态逐行一致，消除 D14.2 自身对该列的阻塞，且与 `tools/weekly/slowlog_match.py` 兼容；注：6 个 `N10` RU 列继续维持 `blocked-by:N10`）。当集群开启 `tidb_enable_top_sql = ON` 时，需负责人二选一明确治理边界：
  - **(A1-strict)**：新增对已同步 `tidb_enable_top_sql` 全局变量的读取（当前 `crates/` 尚未读取该变量），在 `ON` 时返回 `blocked`（严守宪章第五条“不支持的取值不得静默忽略”）；或
  - **(A1-exempt)**：由负责人依据宪章第三条第 3 款与第九条第 1 款 (a) 批准为正式架构豁免，无论开关状态均返回 `0` 并在 `docs/compatibility.md` 登记。
- **(A2)**：维持 `AVG_TIDB_CPU_TIME` 始终返回 `blocked-by:D14.2`（缺点：即便在默认 `tidb_enable_top_sql = OFF` 下，任何选中该列的查询仍失败）。

---

### 7.6 Trace 归属澄清与 `plancodec` / Planner `HashCode` 剩余项

1. **Trace 块归属（澄清历史描述）**：
   - `tidb-rs-tracker/data/blocks.tsv` 对 `D14.2` 的历史简介包含“trace”，但 `data/func_blocks.tsv` 对全部 Trace 相关文件的实际归属为：
     - `pkg/executor/trace.go`（11 函数：`TRACE [FORMAT=...]` / `TRACE PLAN` 执行器）→ **`D12.12`**；
     - `pkg/util/tracing/opt_trace.go`（21 函数，优化器 trace）与 `pkg/util/tracing/util.go`（11 函数，`opentracing` / `runtime/trace.Region`）→ **`D14.0`**；
     - Go `runtime/trace.IsEnabled()` → Rust 无对应物，按 §5.7 恒为关闭。
   - 因此 **D14.2 含 0 个 Trace 函数**，本块不涉及 Trace 移植；`D14.2` 关闭时在 `blocks_done.tsv` 证据中显式注明该归属以免误解。
2. **`pkg/util/plancodec` 最后 1 个函数（28/29 → 29/29）**：
   - 仅缺 `plancodec.DecodeNormalizedPlan`（`pkg/util/plancodec/codec.go:88`，约 15 行，直接复用已移植的 `planDecoder` 与 `decompress`）。在 O-1 补齐并追加 `govec explain` 向量，使 `pkg/util/plancodec` 达到 **100% 收敛**。
3. **4 个已解除依赖的 Planner `HashCode` 边界桩（清零 4/8 个 D14.2 桩）**：
   - `LogicalLimit.HashCode`（`logical_limit.rs:90`）、`LogicalProjection.HashCode`（`logical_projection.rs:227,229,510`）、`LogicalSelection.HashCode`（`logical_selection.rs:62,64,225`）、`LogicalTableDual.HashCode`（`logical_table_dual.rs:52`）均编码 4 字节大端 `uint32(plancodec.TypeStringToPhysicalID(p.TP()))` + 4 字节 `QueryBlockOffset` + 算子特有负载（用于 Cascades `GroupExpr.FingerPrint`）：
     - `LogicalLimit.HashCode`（Go `logical_limit.go:108-116`）：共 24 字节，依次为 4 字节大端 `TypeStringToPhysicalID` + 4 字节 `QueryBlockOffset` + **8 字节大端 `u64` `Offset`** + **8 字节大端 `u64` `Count`**；
     - `LogicalSelection.HashCode`（Go `logical_selection.go:73-96`）：将每个 `Condition` 的 `hash_code` 按 `bytes.Compare`（Rust `[u8]::cmp`）排序后拼接长度与字节；
     - `LogicalProjection.HashCode` 与 `LogicalTableDual.HashCode` 按 Go 源码编码 `Exprs` / `RowCount`。
   - 其所需的 `tidb_observe::plancodec::id::type_string_to_physical_id`（`crates/observe/src/plancodec/id.rs:200`）、`encode_int_as_uint32`（`crates/planner/src/util/misc.rs:289`）及 `Expr::hash_code`（`crates/expression/src/expression.rs:472`）**现已全部就绪**，在 O-1 一次性移植并移除 4 个边界桩（同时校验 `govec` / 单元测试与 Go v8.5.8 逐字节一致）。

---

### 7.7 维护者 / 负责人决策清单

1. **D12.13 关闭路径（§7.1.2，维护者已定：选路径 A）**：
   - **(路径 A，已定)**：`CSD8b`（#1274）与 `CSD8c`（#1276）合入后，将 `stmtsummary-v2`（10 函数）与 `pkg/executor/slow_query.go`（41 函数）移交 `D14.2`（`build_mem_table` 将 `SLOW_QUERY` / `CLUSTER_SLOW_QUERY` 路由至 `blocked-by:D14.2` 并在本块 `O-3a`+`O-3b` 移植消桩；`func_blocks.tsv` 保持原归属，移交关系记录在 `blocks_done.tsv` 与 `block_parts.tsv`），将依赖 Prometheus 的 74 个 `METRICS_*`/`INSPECTION_*` 函数在 `build_mem_table` 拆出并在 `data/stubs.tsv` 标为 `block = D12.13, kind = delegated`，随即关闭 `D12.13` 进入 `blocks_done.tsv`（WIP 15 → 14）并正式开启 `D14.2`。
2. **Statements Summary v2 持久化（§7.4.4，119 + 10 = 129 未移植函数；待负责人拍板）**：
   - **(V2-A，推荐)**：默认保持 `tidb_stmt_summary_enable_persistent = false`；不移植本地 JSONL 滚动写入/并发文件读端与 10 个 `stmtSummaryRetrieverV2` 函数；O-1 已修复写端误写 v1 `MAP` 缺陷，O-2 补启动拒绝/告警并将 `stmt_summary_v2_blocked` 标为 `permanent`，119 + 10 函数统一登记为架构豁免。
   - **(V2-B)**：完整移植 `pkg/util/stmtsummary/v2` 与 `stmtSummaryRetrieverV2`（4–5 个 PR）。
3. **Top SQL 架构（§7.5.2，175 函数，含 21 个测试 mock；待负责人拍板）**：
   - **(TS-A，推荐)**：仅保留系统变量开关 + `READONLY_MEMORY_GLOBAL_SYSVARS` 同步 + 已有 TiKV `ResourceGroupTag` 染色；不做 `SIGPROF` CPU 采样与 ng-monitoring gRPC 上报（将 `reporter/mock` 21 函数标 `X`，其余 150 函数按架构豁免收口）。
   - **(TS-B)**：折中方案，仅实现 `SQLMeta`/`PlanMeta` + `stmtstats` + `tipb.TopSQLPubSub` 服务端流（`cpu_time_ms = 0`），保证 ng-monitoring 可订阅并反解 TiKV TopSQL 文本。
   - **(TS-C)**：全量移植 Rust CPU 采样器 + `stmtstats` + `TopSQLPubSub` / `TopSQLAgent`。
4. **若选 TS-A，`STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME` 列行为（§7.5.2；待负责人拍板）**：
   - **(A1-strict，推荐)**：`tidb_enable_top_sql = OFF`（默认）时返回 `0`（与 Go v8.5.8 默认行为一致，解除 D14.2 阻塞）；读取已同步的 `tidb_enable_top_sql`，当集群设为 `ON` 时返回 `blocked`（严守宪章第五条）。
   - **(A1-exempt)**：由负责人按宪章第三条第 3 款与第九条第 1 款 (a) 批准为正式架构豁免，始终返回 `0`。
   - **(A2)**：维持始终返回 `blocked-by:D14.2`。

---

### 7.8 实施切分、对外契约核对与验证计划

> **Rule 15 顺序**：仅 `Pre-fix`（`READONLY_MEMORY_GLOBAL_SYSVARS` 遗漏同步修复）可作为独立 bugfix PR 提前提交；`O-1`、`O-2`、`O-3a`、`O-3b` 均须在 **`D12.13` 关闭进 `blocks_done.tsv`** 且 `D14.2` 正式开块后提交（`O-2` 另须等待 §7.7 第 2–4 项负责人裁决），单 PR 均控制在 ≤ ~1k 非测试行。**所有 9 个 D14.2 临时桩清零（含 `O-3b` 清除 `SLOW_QUERY` 桩）后，方可将 `D14.2` 关闭进入 `blocks_done.tsv`。**

| 切片 | 内容 | 消除的 D14.2 桩 | 预估规模（非测试 Rust） | 验证要求 |
|---|---|---|---|---|
| **Pre-fix 独立 bugfix** | 将 6 个 `tidb_*stmt_summary*` 与 2 个 `tidb_top_sql_max_*` 加入 `READONLY_MEMORY_GLOBAL_SYSVARS`（含 Rule 17 修复前失败/修复后通过回归测试，覆盖 `"0"`、`"-1"`、`""`、缩容、`OFF` 清空 map 与 `internal_query=OFF`） | 0（独立 bugfix，不占 WIP） | ~40 行 | `tidb-sessionctx` + `tidb-observe` 单元测试；独立 `tiup playground v8.5.8` live strict E2E（验证 Go 侧 `SET GLOBAL tidb_stmt_summary_*` 同步，含 `SET GLOBAL tidb_enable_stmt_summary=OFF` 触发 rs 节点 `m.clear()` 清空摘要） |
| **O-1 基础清理与 Go 正确性修复** | 1. 修复持久化写路径 bug（与 V2-A/B 无关）：`tidb_stmt_summary_enable_persistent = true` 时 `enabled()`/`enabled_internal()` 返回 `false`，`ExecStmt::summary_stmt` 走 Go `!Enabled()` 分支跳过 v1 `add_statement` 并清 `PrevStmtDigest`（补单测证明 v1 map 保持为空）；<br>2. 移植 4 个 Planner `HashCode`（`LogicalLimit`/`Projection`/`Selection`/`TableDual`）；<br>3. 补齐 `plancodec::DecodeNormalizedPlan`（`plancodec` 29/29）；<br>4. 将 `adapter_slow_log.rs:428` 的 `Keyspace_ID` 桩重标为 `// glue: blocked-by:N11`（按 `parts.py:53` 从 `stubs.tsv` 移除，D14.2 桩数减 1，仅由源码注释跟踪）；<br>5. 补齐非 UTC 时区（`TZ=Asia/Tokyo`）慢日志格式与 stmt summary 内存上限/缩容/淘汰回归测试 | 5/9（4 个 `HashCode` + `Keyspace_ID` 移出 `stubs.tsv`） | ~350–450 行 | `govec explain`（含 `DecodeNormalizedPlan` 与 4 个 `HashCode` 向量，arm64 + amd64）；`tidb-sessionctx` + `tidb-observe` + `tidb-executor` 单元/集成测试（UTC + `TZ=Asia/Tokyo`）；独立 `tiup playground v8.5.8` live strict E2E（验证 Go `SET GLOBAL tidb_enable_stmt_summary=OFF` 清空 rs 摘要、LRU 淘汰至 `STATEMENTS_SUMMARY_EVICTED`、以及 Go `INFORMATION_SCHEMA.SLOW_QUERY` 读取 tidb-rs 慢日志文件 0 warning） |
| **O-2 按 §7.7 裁决收口 Top SQL 与 v2 边界（推荐路径 V2-A + TS-A + A1-strict）** | 1. 落定 `top_sql_enabled` 与 `AVG_TIDB_CPU_TIME` 行为（默认 `OFF` 返回 `0`，`ON` 按裁决报 `blocked` 或豁免）；<br>2. 补齐 `tidb_stmt_summary_enable_persistent = true` 的启动拒绝/告警，在 `stubs.tsv` 将 `stmt_summary_v2_blocked` 转为 `kind = permanent`（119 + 10 个 v2 函数统一登记为架构豁免）；<br>3. `tidb-rs-tracker` 完成 `topsql/reporter/mock`（21 函数 `X`）、TopSQL / v2 / SPM / N10 正式分类 | 3/9（清零 `top_sql_enabled`、`AVG_TIDB_CPU_TIME`、`stmt_summary_v2_blocked` 临时桩） | ~150–250 行 | `tidb-observe` / `tidb-session` 单元测试更新；live strict E2E 对照 Go v8.5.8（含 `AVG_TIDB_CPU_TIME`、慢日志逐字段、TopSQL sysvar 读写与 `tidb-slow.log` 互读）；`tools/weekly/slowlog_match.py` 0 新增回归 |
| **O-3a `slow_query.go` 文件解析引擎（路径 A 移交 41 函数，第 1/2 PR）** | 移植 `pkg/executor/slow_query.go`（约 1,286 行 Go）的文件发现、轮转与 `.gz` 解压、起止时间探测与时间范围剪枝、正/逆向读取、并发批量行解析（`ParseSlowLogBatchSize = 64`）、行字段解析（含 `# Blocked_fields:` 静默忽略）与 `plancodec` 计划/二进制计划解码 | 0（解析引擎就绪） | ~650 行 | 单元测试覆盖正常/轮转/`.gz`/逆序/截断/非 UTC 时区（`TZ=Asia/Tokyo`）与 Go v8.5.8 真实慢日志样例逐行对比 |
| **O-3b `SLOW_QUERY` 检索器接入与 D14.2 关闭（路径 A 移交 41 函数，第 2/2 PR）** | 移植 `slowQueryRetriever` 并接入 `build_mem_table`（`INFORMATION_SCHEMA.SLOW_QUERY` 与 `CLUSTER_SLOW_QUERY` 本节点侧）、`PROCESS` 权限过滤与内存记账；删除第 9 个 D14.2 临时桩（`build_mem_table` `SLOW_QUERY` 边界）；**更新 tracker 并将 `D14.2` 关闭进入 `blocks_done.tsv`**（同步在 `D12.13` `block_parts.tsv` 交叉标注 `slow_query.go` 已由 D14.2 完成） | 1/9（清零全部 9 个 D14.2 临时桩，**关闭 D14.2**） | ~500 行 | `tidb-executor` 单元/集成测试；live strict E2E 对照 Go v8.5.8（`INFORMATION_SCHEMA.SLOW_QUERY` 与 `CLUSTER_SLOW_QUERY` 含时间范围下推、降序、`PROCESS` 权限、双向读取 Go 与 tidb-rs 慢日志文件 0 diff） |
| *(若选 V2-B 或 TS-B/TS-C)* | 拆分为独立子切片 `O-2a`（`stmtsummary/v2` 写入/滚动）、`O-2b`（`stmtsummary/v2` 并发读取器 + 10 个 `stmtSummaryRetrieverV2`）、`O-3c`/`O-3d`（`stmtstats` + `SQLMeta`/`PlanMeta` + `tipb.TopSQLPubSub`） | 同上 | 每片 ≤ ~1,000 行 | 每片独立 govec / 单元测试 + 与 Go v8.5.8 live E2E 逐项对照 |

#### 对外契约核对摘要（按 CLAUDE.md 要求）
- **etcd keys / lease 顺序**：不新增或变更（`tidb_enable_top_sql` 沿用现有 `global_config_name = "enable_resource_metering"`）。
- **HTTP / gRPC 路由**：推荐方案 TS-A 不新增 gRPC 路由（明确记录 `tipb.TopSQLPubSub/Subscribe` 未实现及其对 ng-monitoring 的影响）；若选 TS-B/TS-C 则在状态 gRPC 服务上注册 `tipb.TopSQLPubSub`。
- **线协议 / 日志与错误格式**：慢日志 58 项格式、`# Time:` 本地时区 RFC3339Nano、`# Blocked_fields:` 兼容 Go `SLOW_QUERY` 读取器均保持与 Go v8.5.8 逐字段一致；`STATEMENTS_SUMMARY*` 列类型与空值约定不变。
- **资源阈值（内存、时间、并发）**：`tidb_stmt_summary_max_stmt_count`（默认 3000，1..32767）、`tidb_stmt_summary_max_sql_length`（默认 4096）、`tidb_stmt_summary_history_size`（默认 24，0..255）、`tidb_stmt_summary_refresh_interval`（默认 1800s）、`MaxEncodedPlanSizeInBytes`（1 MiB）均与 Go v8.5.8 一致，并在 O-1 修复跨节点全局同步。
- **Metrics 名称与标签**：不变更现有 metrics 名称与标签。
- **混合集群元数据读取**：O-1 修复 `SysVarSync::rebuild` 对 6 个 `tidb_*stmt_summary*` 与 2 个 `tidb_top_sql_max_*` 全局变量的宽松校验与进程内原子同步（与 Go `pkg/domain/sysvar_cache.go:141-146` 一致）。

### 7.9 本节用到的编号

- A3：实例级预处理计划缓存（架构例外）。
- D06.5 / D12.12 / D12.13 / D14.0：Domain、执行器诊断（`ADMIN SHOW SLOW`、`TRACE`）、`INFORMATION_SCHEMA` 内存表读取器、优化器与基础 tracing。
- D14.2：slow log、statements summary、Top SQL（本块）。
- EXC.B5：cost model v1 架构例外。
- N10：资源管控（Request Unit）。
- N11：集群协议与 API v1-only 约束。
- R48 / R56：已批准的计划缓存重建警告 Go 缺陷裁决。
- X：不在移植范围内的功能（写路径 / 测试 mock）。
