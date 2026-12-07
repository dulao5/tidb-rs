# D14.2 slow log、statements summary、Top SQL：spec

状态：本块尚未整体开工。本文件目前只有第一部分"plan digest"（#854，ROADMAP §7.2 第一层，负责人 2026-12-07 决定提前移植）；slow log / statements summary 的字段比较（#855）开工时再补其余各节。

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

不在本部分：`StatementContext.GetResourceGroupTagger` 与 `ResourceGroupTagBuilder` 的 digest 参数（Top SQL 的 resource group tag，tasks.md P1-1 / P1-2，随 Top SQL 做）；`ExecStmt.GetPlanDigest`（statements summary 的 `StmtExecLazyInfo`）、`getSQLPlanDigest`（Top SQL）；plancodec 的编码 / 解码（slow log 的 `Plan` 字段，#855）；digester 中绑定和 plan replayer 用的归一化（SQL plan management）。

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

slow log 需要把阈值调到 0 并解析日志文件，更贵。新栈目前两者都没有（本块未移植），所以 tidb-rs 侧暂时没有对外可见的来源；最小的路径见 §2.2。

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

- 计划一致率 = plan digest 与 Go 相同的读语句数 / 读语句总数，按工作负载（TPC-H、TPC-C 读语句、sysbench、integrationtest）分别统计。
- 不一致的语句列在 `tools/weekly/plan-digest-expected.json`（按工作负载分组，每项是语句的 SQL digest 和 SQL 文本），只减不增，与 `integrationtest-expected.json` 在 `tools/weekly/run.sh` 中的处理相同：新增的不一致使每周测试失败；消失的项提示从文件中删除。

### 2.2 tidb-rs 侧的来源

需要先有一个能读出新栈 plan digest 的地方。按代价从小到大：

1. statements summary 的最小移植（本块的一部分）：`stmtsummary` v1 的 `StmtSummaryByDigestMap.AddStatement`（只填 digest、plan digest、执行次数、首末次时间等 `tools/ab` 用到的列），`FinishExecuteStmt` 中的 `SummaryStmt`，以及 `information_schema.statements_summary` 的读取（memtable retriever）。这条路径与 Go 一致、以后直接扩展为 #855 的完整比较，推荐。
2. slow log：需要 slow log 文件和 `slow_query` 表的解析，更大。

在 1 完成之前，`tools/ab` 只能比较 Go 一侧，门禁无法打开。
