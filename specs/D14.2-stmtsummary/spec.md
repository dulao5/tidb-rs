# D14.2 slow log、statements summary、Top SQL：spec

状态：本块尚未整体开工。本文件目前有第一部分"plan digest"（#854，ROADMAP §7.2 第一层，负责人 2026-12-07 决定提前移植）、每周计划一致率门禁的设计（§2）和第二部分"statements summary 的最小移植"（#863，§3）；slow log / statements summary 的字段比较（#855）开工时再补其余各节。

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
| `AVG_PARSE_LATENCY`、`MAX_PARSE_LATENCY` | D05.3（解析） | 新栈不计时解析（`DurationParse` 为 0） |
| `AVG_MEM`、`MAX_MEM`、`AVG_DISK`、`MAX_DISK` | D15.1（内存跟踪） | 没有会话内存跟踪器 |
| `AVG_TIDB_CPU_TIME`、`AVG_TIKV_CPU_TIME` | D14.2（Top SQL） | 不采集 CPU 时间 |
| `AVG_REQUEST_UNIT_READ` 等 6 个 RU / 排队列 | N10（资源管控） | 不采集 RU |
| `PLAN_HINT` | D13.3 | 计划 hint（`GenHintsFromFlatPlan`、`RestoreOptimizerHints`）未移植；`PLAN` 由 PE-1（#879）、`BINARY_PLAN` 由 PE-2 接上 |
| `AVG_KV_TIME`、`AVG_PD_TIME`、`AVG_BACKOFF_TOTAL_TIME`、`AVG_WRITE_SQL_RESP_TIME` | D14.2 | 按 `commitCount` 平均：没有提交过的行，Go 的值就是 0（`avgInt(sum, 0)`），照样返回；有提交时报 `blocked`（client-go 的明细和连接的写回时间没有采集） |

其余列按 Go 计算。因此 `SELECT *` 会报 `blocked`；门禁和测试只查需要的列。

### 3.5 已知差异

- **延迟不含解析时间**：Go 的 `SUM_LATENCY` 等来自 `GetTotalCostDuration`，起点是 `StartTime`（解析之前）。新栈的语句由路由解析，`StartTime` 在解析之后设置，所以总延迟比 Go 少解析时间（`session.go:2031`、`adapter.go:2040`）。只影响时间值，不影响行的分组和计数。
- **系统变量缓存重建不执行 `SetGlobal`**（#537）：其他节点修改这些全局变量后，本节点的缓存重建不调用 `SetGlobal` 钩子，选项要等本节点执行 `SET GLOBAL` 才生效。Go 由 `domain` 的 `NotifyUpdateSysVarCache` 调用钩子。门禁使用默认值，不受影响。例外是 `tidb_generate_binary_plan`（默认 ON）：Go 在启动时由缓存重建调用 `SetGlobal` 把 `GenerateBinaryPlan` 置为 true（`sysvar.go:2814`），新栈不调用，这个开关一直是 false，所以 `BINARY_PLAN` 列（PE-2 已移植）在 #537 修好之前是空串，Go 有值。
- **`isInternal` 照搬 Go**：Go 的 `stmtSummaryByDigest.isInternal` 从不置为 true，`clearInternal` 实际上不删任何行（`statement_summary.go`）。新栈照搬。
- **`PLAN` 中的内存列**：Go 只对没有内存跟踪器的算子写 `N/A`（`getRuntimeInfoStr`，`pkg/planner/core/common_plans.go:1085-1114`）；新栈没有语句内存跟踪器（D15.1），所以每个算子都是 `N/A`。这是用户看得到的文本差异，但无法在计划里逐列标成 `blocked`；随 D15.1 消失，记在 #878。
- **`COMMIT` 的 `PREV_SAMPLE_TEXT`**：Go 用 `SessionVars.PrevStmt`，新栈不保存（`update_prev_stmt`），该列为空（blocked-by:D14.2）。新栈不执行写事务，`COMMIT` 后面跟的前一条语句只会是读语句。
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

### 4.3 仍是边界的

- `GetTextToLog(keepHint=true)`：要 `parser.NormalizeKeepHint`，它需要 lexer 的 `keepHint` 模式（把所有 `/*+ */` 当作 hint 保留），没有移植；只有 slow log（`adapter_slow_log.go:247`）这样调用，新栈没有调用方。桩改为 `blocked-by:D02.2`（`NormalizeKeepHint` 属于 parser 运行时）。
- `txnManager.OnStmtStart` 的事件名 `parser.Normalize(node.OriginalText(), ...)`：`Normalize` 已有，缺的是 Rust AST 节点上的 `OriginalText`（D02.2），事件名仍是语句种类（只进事务事件列表）。
- `session.ExecuteStmt` 中按 SQL digest 打开优化器 debug trace 的 plan replayer 检查（`session.go:2052-2065`）与 Top SQL 注册：会话没有 plan replayer 句柄（未移植），Top SQL 是本块后续部分；debug trace 本身在规划器是 `blocked-by:D02.2`。
- `updatePrevStmt`（`SessionVars.PrevStmt`，`blocked-by:D14.2`）、runaway checker（N10）、悲观锁的 resource group tag（写路径）不变。

### 4.4 已知差异

无。`ResourceGroupTagBuilder` 保存 digest 的字节而不是 `*parser.Digest`（`EncodeTagWithKey` 只读字节）；空字节与 Go 的 nil digest 一样不写进 tag（Go 中非 nil 的 digest 一定是 32 字节的 SHA-256，只有 `NewDigest(nil)` 的字节为 nil）。

### 4.5 测试

- `tidb-executor` `adapter::tests::text_to_log_with_redact_on_is_the_normalized_sql`：OFF / MARKER / ON 三种模式下整串比较日志文本；ON 时 `GetOriginalSQL` 与之相同；`keepHint=true` 停在 `D02.2`。
- `adapter::tests::plan_replayer_capture_stops_only_with_a_matching_task`：不匹配的任务（别的 SQL digest、同 SQL digest 不同 plan digest）语句照常执行；匹配（`*` 或本语句的 plan digest）时在构建执行器之前停在 dump 任务的边界（`X`），point get 快速路径在读 start ts 之前停下；连续采集对已采过的 key 不再发送。
- `tidb-sessionctx` `resource_group_tagger_carries_the_digests`：没有文本、没有 plan digest 时两者都不设；有时 tag 的编码整串等于手工编码的 `tipb.ResourceGroupTag`。
- `tidb-session` `statement_sql_digest_reaches_the_process_info_and_execute`：`SELECT 1` 的 process info digest 等于 Go v8.5.8 服务器给出的 digest；PREPARE 存下的归一化文本和 digest 整值比较；EXECUTE 取预处理语句里存的值（`InitSQLDigest`），不重新归一化。
- 没有新的 govec 记录：用到的纯函数（`NormalizeDigest`、`DigestNormalized`）已由 `explain` 领域的 `sql_digest` 记录覆盖；本部分改的都是调用处。

### 4.6 维护者已定

- `GetResourceGroupTagger` 原计划随 Top SQL 做（tasks.md P1-1b）。Go 中它不受 Top SQL 开关控制，只缺 digest，所以在本部分照 Go 接上；它改变发往 TiKV 的请求字节，但方向是与 Go 一致（D07.3 的临时缺口 #416 第 1、2 条）。#416 第 3 条（govec `request_builder` 记录改为全字节比较）不在本部分：现有 Go 记录的 builder 不带 digest，要在 tracker 生成器中加带 digest 的记录。
- 桩棘轮只降：去掉 `plan_replayer_task_key` 和 `getLazyStmtText` 两处 `D02.1` 边界、`GeneratePlanCacheStmtWithAST` 一处 `D02.2` 桩注释；`GetTextToLog` 的边界从"redact ON"缩小到"redact ON 且 keepHint"，块号改为 `NormalizeKeepHint` 所属的 D02.2。
