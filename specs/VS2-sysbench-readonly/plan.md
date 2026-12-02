# VS2：sysbench `oltp_read_only` 全量新栈严格模式切片计划

状态：规划草案（2026-12-01，待评审与确认；只写 spec，无实现代码）。类型：跨块的纵向切片排期、集成与收口计划，不是新的功能块，也不是例外。回应架构评审决定（#609、#612 "Scope of the next depth-first slice"）与第一条纵向切片（VS1）的后续推进。

相关：[ROADMAP](../ROADMAP.md)、[宪章](../../CONSTITUTION.md)（第四条 3 边界桩、第七条 4 端到端不退化、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 13 原型冻结、规则 14 重算子核壳分离、规则 15 在途上限与切片收口）、[VS1 计划](../VS1-vertical-slice/plan.md)、[聚合规则 spec（D09.9）](../D09.9-agg-rules/spec.md)、[聚合构建 spec（D09.4）](../D09.4-agg-window/spec.md)、[聚合执行器 spec（D12.3）](../D12.3-agg-executors/spec.md)、[统计结构 spec（D11.1）](../D11.1-statistics/spec.md)、[基数估算 spec（D10.6）](../D10.6-cardinality/spec.md)、[Domain 同步 spec（D06.5）](../D06.5-domain/spec.md)、[事务上下文 spec（D05.4）](../D05.4-sessiontxn/spec.md)、[会话主流程 spec（D05.3）](../D05.3-session/spec.md)、[实例级计划缓存 spec（A3）](../exceptions/A3-plan-cache/spec.md)、[共享元数据 spec（N13）](../exceptions/N13-shared-metadata/spec.md)。

函数级清单：[functions.tsv](functions.tsv)（456 行：453 个待移植 Go 函数 + 3 个不移植标注，合计 10,458 行 Go 函数体，全部由 `tidb-rs-tracker` 的 `data/func_blocks.tsv` 与 `data/go_funcs.tsv` 逐行核对生成）。任务列表：[tasks.md](tasks.md)。

引用：Go TiDB `v8.5.8`（`8b857efa2`）。

---

## 0. 结论先行

1. **切片目标**：让 sysbench `oltp_read_only` 的**全部 16 条语句**（`BEGIN`、10× 点查、`simple_ranges`、`sum_ranges`、`order_ranges`、`distinct_ranges`、`COMMIT`）在 `--new-stack=strict` 下（覆盖文本协议与 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` 预处理路径，并以真实 `sysbench` 抓包流为准）100% 走新栈执行，满足五条验收门槛：
   - `tools/ab sysbench`（含真实 `sysbench` 建连与命令流回归）严格模式（文本协议 + 预处理语句 + 显式事务包裹）**0 mismatch、0 unsupported（1235）、0 panic**；
   - `ANALYZE TABLE` 之后，新栈 `EXPLAIN`（含真实统计估算的 `estRows`、算子树、`task`、`access object`、`operator info`）与 Go v8.5.8 **逐行一致**；
   - 按 `#609 Q8` 与 `#612` C5 准则草案（`TPC-H / sysbench / TPCC`：结果一致、更低延迟、更低 CPU），sysbench `oltp_read_only`（1 / 8 / 16 线程，含 `--skip_trx=off` 与 `--skip_trx=on`）**QPS ≥ 1.0× Go、p95 延迟 ≤ 1.0× Go、每查询 CPU 消耗 ≤ 1.0× Go**；
   - 面向 `#612` C5 点名的海量表痛点，在 2 线程 `ControlRuntime` 上通过 **10,000 张表**的 `InitStatsLite` / `InitStats` 容量与控制面延迟测试；
   - 按规则 15 完成切片收口：触及的每个块要么关闭为 DONE，要么将其剩余函数明确分配到后续命名切片。
2. **工作量（实测盘点，大幅少于粗估）**：经核对 `main` 现状，聚合逻辑构建（D09.4 第 A/B 部分）、聚合函数描述（D08.11 62/69）、聚合函数实现（D12.4 全部非落盘函数）、聚合执行器本体（D12.3 全部非落盘算子）、Domain 同步主循环与双栈 MDL 上报（D06.5 第 2a–2f 部分）、store driver（D07.1 84/84 完成）以及会话事务管理框架（D05.3 / D05.4 核心）**均已合入 `main`**。本切片实际净增待移植量仅 **453 个 Go 函数、10,458 行 Go 函数体**（约为 VS1 43.9k 行的四分之一）。
3. **四阶段推进顺序**：
   - **Phase 1（聚合与 DISTINCT 端到端，VS2-01 → VS2-04）**：补齐键信息规则（`BuildKeySolver`）与聚合逻辑规则第 1 部分（D09.9）→ 物理聚合算子与部分聚合下推 TiKV（D10.1 / D10.3 / D10.5）→ 聚合 `ResolveIndices` / `ToPB` / 执行器接线 / 实例级计划缓存适配（D10.9 / D12.3 / D13.1）→ 按形态逐个解锁 `precheck.rs`（先 `SUM`/聚合，再 `DISTINCT`），每解锁一类立即在真实集群跑 `tools/ab` 验证。
   - **Phase 2（真实统计加载与新栈 `EXPLAIN`，VS2-05 → VS2-07）**：补齐真实统计数据结构与基数估算第 2 部分（D11.1 / D10.6 / D00.1 P1-1）→ 移植只读统计信息加载、缓存与同步加载（D11.2 / D09.13 / D06.5，经倒置接口 `StatsStorageReader` 以单次加载单快照 + 实时 `TableInfo` 兼容新旧布局直接走 `tidb-tablecodec` KV 扫描，不引入内部 SQL 会话池）→ 移植非 `ANALYZE` 的新栈 `EXPLAIN`（D08.11 / D08.12 / D10.1 / D10.9 / D09.16 / D12.12）并解锁 `precheck.rs` 中的只读 `EXPLAIN`。
   - **Phase 3（Domain Schema 切流与只读 `BEGIN`/`COMMIT`/`ROLLBACK`，VS2-08 → VS2-09）**：完成 D06.5 第 2g 部分并将 `--schema-sync-engine` 默认切换为 `domain`（在生产路径启用双栈 MDL 上报，解除显式事务上新栈的前置安全禁令）→ 接通文本与预处理（`COM_STMT_PREPARE` / `EXECUTE` 的 `Simple` 计划）两路 `BEGIN`/`START TRANSACTION`/`COMMIT`/`ROLLBACK` 与 `autocommit=0`（D09.16 / D12.12 / D05.3 / D05.4），替代 `crates/poc/session/src/txn.rs`。
   - **Phase 4（全量严格验收与规则 15 收口，VS2-10 → VS2-11）**：捕获并核对真实 `sysbench` 协议/语句流下的严格模式正确性、真实统计 `EXPLAIN`、QPS/延迟/CPU 性能对比与万表容量验收（含参数化 `scripts/sysbench-run.sh` 支持 `--skip_trx=off` 与 CPU 采样）；关闭 4 个块（D08.11、D06.5、D11.1、D11.2），将其余所有触及块的剩余函数分配到命名后续切片。
4. **负责人决策前置（§9.1）**：技术实现本身全部忠实按 Go v8.5.8 行为移植（含统计信息 v1+v2 读取路径、聚簇/非聚簇双布局读取、`Simple` 不可缓存规则与 `MapCache`/`LFU` 统计缓存，不提前依赖尚未定稿的 B2/A3 例外 spec）；但因当前 tracker 存量在途块为 **41** 个（超过规则 15 的 15 块上限），VS2 开工前需在 **§9.1** 由项目所有者批复"规则 15 在途上限例外（选项 A，推荐）"或"先插 `VS2-00` 压降存量再开工（选项 B）"。

---

## 1. 范围

### 1.1 目标查询形态（sysbench `oltp_read_only` 全量 + 真实协议命令流 + `EXPLAIN`）

sysbench `oltp_read_only`（`--skip_trx=off --db-ps-mode=auto`）单个事务共 16 条语句（`sbtest1` 表结构：`id INT PRIMARY KEY, k INT NOT NULL, c CHAR(120) NOT NULL, pad CHAR(60) NOT NULL, KEY k_1 (k)`）；评审指出 `oltp_common.lua:274-279` 对 `BEGIN` 与 `COMMIT` 同样使用 `con:prepare(...)` 下发预处理，因此下表第 1、7 行同时覆盖文本协议（`COM_QUERY`）与预处理协议（`COM_STMT_PREPARE` / `COM_STMT_EXECUTE`）：

| # | 语句模板 | 现状（`--new-stack=strict`） | Go v8.5.8 计划形态（`ANALYZE` 后） | 本切片对应工作项 |
|---|---|---|---|---|
| 1 | `BEGIN`（及 `START TRANSACTION [READ ONLY]`；**文本 `COM_QUERY` 与预处理 `PREPARE`/`EXECUTE`**） | 文本与 `prepare_inner`（`router/mod.rs:943,1632`）均经 `precheck::select_of` 判为 `Reason::Kind`：文本走 PoC（`crates/poc/session/src/txn.rs`），`COM_STMT_PREPARE("BEGIN")` 得 `Owner::Poc(Kind)`，随后整个事务因 `poc.in_txn()` 在路由器第 0 步全部落回 PoC | `Simple`（`StmtCacheable=false`，`PREPARE` 返回 0 列、跳过计划缓存）→ `SimpleExec.executeBegin` | VS2-08（切流开 MDL）、VS2-09 |
| 2 | `SELECT c FROM sbtest1 WHERE id=?`（×10，text + ps） | autocommit 已走新栈；显式事务内因 `poc.in_txn()`/`vars.in_txn()` 落回 PoC | `Point_Get`（事务内读 `start_ts`，不走 MaxTS） | VS2-09（事务内放行） |
| 3 | `SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?`（text + ps） | autocommit 已走新栈（仅 pseudo 统计）；显式事务内落回 PoC | `TableReader` > `TableRangeScan` | VS2-05/06（真实统计）、VS2-09 |
| 4 | `SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?`（text + ps） | `precheck.rs` 拦 `Expr::Aggregate`；绕开预检时在 `BuildKeySolver`（D09.13）处停下 | `StreamAgg(final)` > `TableReader` > `StreamAgg(partial)` > `TableRangeScan`（单点区间 `id BETWEEN 5 AND 5` 为 `StreamAgg` > `Projection` > `Point_Get`） | VS2-01 → VS2-04a |
| 5 | `SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c`（text + ps） | autocommit 已走新栈（仅 pseudo 统计）；显式事务内落回 PoC | `Sort` > `TableReader` > `TableRangeScan` | VS2-05/06（真实统计）、VS2-09 |
| 6 | `SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c`（text + ps） | `precheck.rs` 拦 `DISTINCT`；绕开预检时在 `BuildKeySolver`（D09.13）处停下 | `Sort` > `HashAgg(final)` > `TableReader` > `HashAgg(partial)` > `TableRangeScan` | VS2-01 → VS2-04b |
| 7 | `COMMIT`（及 `ROLLBACK`、`autocommit=0` 延迟事务；**文本 `COM_QUERY` 与预处理 `PREPARE`/`EXECUTE`**） | 文本与预处理均因 `Reason::Kind` 得 `Owner::Poc(Kind)` 并走 PoC（`txn.rs`） | `Simple`（`StmtCacheable=false`，`PREPARE` 返回 0 列、跳过计划缓存）→ `SimpleExec.executeCommit/executeRollback` + `finishStmt` | VS2-09 |
| 8 | `EXPLAIN [FORMAT='brief'\|'row'\|...] <上述 SELECT>` | `precheck.rs` 拦非 `SelectStmt`（`Reason::Kind`），走 PoC | `Explain` → `ExplainExec`（含真实统计 `estRows`） | VS2-05 → VS2-07 |

协议层面同时覆盖文本协议（`COM_QUERY`）与服务端预处理语句（`COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`），其中 `SELECT` 模板命中实例级计划缓存（A3）并支持范围重建，`Simple` 事务语句按 Go 语义标记 `StmtCacheable=false` 且从不入缓存。单表通用 `GROUP BY` / `HAVING` / 聚合函数（已移植函数族内）随 `precheck.rs` 解锁一并走新栈执行，同时修复 #605（`GROUP BY` 走新栈后 `tidb_mem_quota_query` 的 8175 OOM 取消生效）。

**真实 `sysbench oltp_read_only` 命令流与严格模式对照基准**：`tools/ab` 内置的 `sysbench` 子命令（`tools/ab/src/workload.rs:163-182`）只是对 5 条 SELECT 模板的建模，并不包含真实客户端完整发包序列。实际运行 `sysbench oltp_read_only --skip_trx=off --db-ps-mode=auto` 时，真实连接与压测会话流包含四类交互，路由器与协议层按如下口径归档并验证：

| 命令 / 语句流阶段 | 真实线缆帧与语句（按 MySQL C 驱动 + sysbench Lua 会话生命周期） | `tidb-rs` 现有处理与严格模式判定口径 |
|---|---|---|
| 1. 建连与初始化 | 握手认证、`COM_INIT_DB`（`-D sbtest` 对应 `use_db`）、以及驱动/脚本可能下发的建连首包（如 `SET ...` / 会话变量读取等） | `COM_INIT_DB` 经 `crates/server/src/conn.rs:1964` → `PocSessionCtx::use_db` → `Router::use_db` 同步 `current_db`；任何真实抓包中出现的建连初始化 SQL 必须在 VS2-10 写入 `tools/ab` 真实回放列表并在 `strict` 下验证（若出现意外被 PoC 吞掉的初始化语句则需明确记录并决策，不得盲信理想化模板） |
| 2. 预处理准备 | 每工作线程（×表数 `-t N`）发送 `COM_STMT_PREPARE`（包含 `BEGIN`、`COMMIT` 与 14 条 `SELECT` 模板） | 经 `Router::prepare_inner` 全部在新栈成功准备并记为 `Owner::Both` / `Owner::New`（0 回退、0 1235；注意 `crates/poc/session/src/router/trace.rs:10` 注明 `--route-trace` 不递增或记录 `COM_STMT_PREPARE`，需结合 `prepare` 返回与 `/metrics` 核实） |
| 3. 压测事务主循环 | 每轮事务依次发送 `COM_STMT_EXECUTE(BEGIN)` → 14× `COM_STMT_EXECUTE(SELECT...)` → `COM_STMT_EXECUTE(COMMIT)` | **100% 走新栈**（`/metrics` 中 `tidbrs_route_total{engine="new",reason="ok"}` 与真实执行计数 1:1 对应；`poc` 增量 = 0，`none`/1235 = 0） |
| 4. 控制与收尾帧 | 驱动/连接回收按需发送 `COM_PING`、`COM_STMT_RESET`、`COM_STMT_CLOSE`、`COM_QUIT` | 属协议/会话控制帧，不进入 SQL fallback：`COM_PING` 在 `ClientConn` 健康检查回 OK（`conn.rs:1983`）；`COM_STMT_RESET` 经 `conn_stmt.rs:771` → `PocPreparedStatement::reset` + `detach_idle_stmt_tracker`；`COM_STMT_CLOSE` 经 `conn_stmt.rs:708` → `Router::close` 在事务结束（含预处理 `COMMIT` 后 `end_of_command`）统一释放；`COM_QUIT` 直接关闭连接 |

因此 VS2-10 规定**必须对真实 `sysbench oltp_read_only --skip_trx=off --db-ps-mode=auto` 抓包采流一次**（通过 Go 侧 `SET GLOBAL tidb_general_log = ON` 与 `tidb-server --route-trace` + run 前后 `/metrics` 中 `tidbrs_route_total` 差值），以真实线上语句流验证 `--new-stack=strict` 下"100% 新栈、0 回退、0 1235"。（详细路由与执行器设计见 §4.5 与 §6.2。）

### 1.2 不在 VS2 内（边界桩，严格模式报 1235 或由后续命名切片承接）

- **连接、子查询、集合运算、CTE**：`LogicalJoin`、`LogicalApply`、`LogicalUnionAll`、`LogicalCTE`（`VS-Join`、`VS-Subquery`、`VS-SetOp-CTE`）；D09.9 的第 2 部分（join 聚合下推与多 max/min 连接）和第 3 部分（UNION 聚合下推）保留 `blocked-by:D09.3` / `D09.5` 边界桩。
- **ROLLUP 与窗口执行**：`LogicalExpand`（D09.4 第 C 部分）与 `PhysicalWindow` / `WindowExec`（`VS-Rollup-Window`）。
- **聚合落盘**：`HashAggExec` 单线程与并行落盘（D12.3 第 C 部分 15 个函数、D12.4 162 个序列化函数，保留 `blocked-by:D01.10`，归 `VS-Spill`）。
- **分区表与 IndexMerge**：动态分区裁剪（D09.12）与 IndexMerge（D10.7 / D12.11），归 `VS-IndexMerge-Part`。
- **历史读 / 过期读**：`AS OF TIMESTAMP`、`tidb_snapshot`、`tidb_read_staleness`、`tx_read_ts`（D05.4 `staleread`，归 `VS-StaleRead`）。
- **`EXPLAIN ANALYZE` 与其他管理/信息语句**：`EXPLAIN ANALYZE` 由独立跟踪单 #561 负责；`SHOW`、`SET`、`TRACE`、`EXPLAIN FOR CONNECTION`、`ADMIN`（已有 `ADMIN FLUSH PLAN_CACHE` 除外）归 `VS-Explain-Misc`。
- **TiFlash / MPP 与统计写路径**：MPP 聚合与 3-stage 聚合按例外 D1 标 `DEF.MPP`；`ANALYZE` / auto-analyze / stats delta 写回 / lock stats 委托集群中的 Go TiDB 执行（归 `X`）。

---

## 2. 当前已就绪的基础（`main` 实测盘点）

开工前逐块核对了 `crates/` 的 `// go:` 标注与 `tidb-rs-tracker/data/` 的最新状态，以下关键能力已在 `main` 上完成，本切片直接复用，不重复造轮子：

| 块 | `main` 现状 | 对 VS2 的意义 |
|---|---|---|
| D08.11 聚合函数描述 | 62/69 已合入（第 A/B/C 部分，#348、#397），6 个为 `EXC.B`（cascades `Hash64`/`Equals`） | 仅剩 `ExplainAggFunc`（54 行），VS2-07 补齐即可**整块关闭** |
| D09.4 聚合与窗口构建 | 82/116 已合入（第 A 部分聚合/DISTINCT/`ONLY_FULL_GROUP_BY` #427 + 第 B 部分窗口 #433 + VS1-21） | `SUM(k)` 与 `DISTINCT c ... ORDER BY c` 已可构建 `LogicalAggregation`（`crates/session/src/tests/sbtest_results.rs:801-889` 实测通过并停在 `BuildKeySolver`） |
| D12.4 聚合函数实现 | 493/663 已合入（第 A/B1/B2/W 部分，#375/#386/#393/#404），剩余 170 个全为落盘序列化（162，D01.10）+ 内存估算例外（8，A1） | **VS2 零代码改动**：全部聚合函数（`SUM`/`COUNT`/`AVG`/`FIRST_ROW`/`MAX`/`MIN`/`DISTINCT` 等）均已完备并由 20,221 条 `aggfuncs` govec 覆盖 |
| D12.3 聚合执行器框架 | 83/100 已合入（第 A 部分 StreamAgg + `vecgroupchecker` #376；第 B 部分单线程与并行 HashAgg #383） | 仅剩 `builder.go` 中 `buildHashAgg`（7 行）与 `buildStreamAgg`（7 行）两处入口接线 |
| D07.1 store driver | **84/84 已完成关闭**（#221/#599/#602/#603，含流式 `KvIterator` 与 MVCC API） | 解除 D06.5 第 2g 部分阻塞；同时为 D11.2 只读 KV 直读提供快照扫描能力 |
| D06.5 schema 同步与 domain | 第 1、3 部分与第 2a–2f 部分均已合入（#576/#579/#584/#586/#587/#591），含双栈 MDL 检查循环（#587）与 `ControlRuntime`（#591） | 仅剩第 2g 部分（移除 `PocStorage` + MVCC diff 时间戳）与 `--schema-sync-engine=domain` 默认切流（VS2-08） |
| D05.3 / D05.4 会话与事务上下文 | `CommitTxn`、`RollbackTxn`、`PrepareTxnCtx`、`RefreshTxnCtx`、`doCommit`、`LazyTxn`、`txnManager` 与 4 种隔离级别只读 provider（75/157）已合入 | 仅需在 `Simple` 计划与 `SimpleExec` 补 `BEGIN`/`COMMIT`/`ROLLBACK`、补齐 `TxnCtx.CreateTime`/事务期 `StartTsGuard` 与 MDL 接入、解除路由器第 0 步拦截 |
| D03.1 协议层 | `--protocol-engine=server` 已默认切流（#596） | 新栈结果集流式写出与二进制预处理参数已就绪 |
| D10.2 / D12.1 索引路径 | `IndexReader`（#432/#442）与 `IndexLookUpReader`（#451/#461）已合入 | 真实统计加载后，若优化器为带索引查询选中索引路径，新栈可直接执行 |

---

## 3. 需要的 Go 函数（按 ROADMAP 块，来源 `tidb-rs-tracker`）

### 3.1 汇总表

"待移植函数"与"Go 行数"均直接提取自 `tidb-rs-tracker/data/func_blocks.tsv` 与 `data/go_funcs.tsv`，完整逐函数清单见 [functions.tsv](functions.tsv)。

| 块 | 阶段 | 块总函数 | VS2 纳入 | 待移植 | Go 行 | 工作项 | VS2 需要的部分 |
|---|---|--:|--:|--:|--:|---|---|
| D00.1 | P1（已完成，移交 D11.2） | 394 | 10 | 10 | 137 | VS2-05 | P1-1 移交项：`StatementContext.{GetUsedStatsInfo,RecordedStatsLoadStatusCnt}`、`UsedStatsInfo*`（`stmtctx.go`） |
| D05.3 | P4 | 325 | 2 | 2 | 39 | VS2-09 | `session.TxnInfo`、`session.checkTxnAborted`（另在已移植的 `PrepareTxnCtx`/`CommitTxn`/`RollbackTxn` 上补齐显式事务 `CreateTime`/`StartTsGuard`/MDL 接线） |
| D06.5 | P2 | 363 | 9 | 9 | 226 | VS2-06b、VS2-08 | 8 个延迟至 D11.2 的只读统计句柄与后台循环方法（`Domain.{StatsHandle,CreateStatsHandle,initStats,loadStatsWorker,asyncLoadHistogram,UpdateTableStatsLoop,LoadAndUpdateStatsLoop,StartLoadStatsSubWorkers}`）+ 第 2g 去桩 `getTimestampForSchemaVersionWithNonEmptyDiff` |
| D08.11 | P3 | 69 | 1 | 1 | 54 | VS2-07 | `ExplainAggFunc`（`expression/aggregation/explain.go`）——补齐后**整块关闭** |
| D08.12 | P1（已完成，移交 D10.9） | 135 | 17 | 17 | 186 | VS2-07 | P1-1 移交项：`pkg/expression/explain.go` 剩余 17 个函数（`Constant`/`ScalarFunction`/`Column` 的 `ExplainInfo`、`SortedExplainExpressionList` 等；前 3 个已移植） |
| D09.0 | P3 | 214 | 3 | 3 | 19 | VS2-02 | `basePhysicalAgg.{Init,initForHash,initForStream}`（`initialize.go`） |
| D09.4 | P3 | 116 | 1 | 1 | 17 | VS2-07 | `LogicalAggregation.ExplainInfo`（解除当前 `D10.9` 边界桩） |
| D09.9 | P3 | 50 | 28 | 28 | 881 | VS2-01 | 已确认 spec 第 1 部分全部 28 个函数（聚合消除、skew 改写、单 max/min 消除、聚合下推合并投影） |
| D09.13 | P3 | 211 | 14 | 13 | 414 | VS2-01、VS2-02、VS2-06b | `BuildKeySolver.{Name,Optimize}`、`buildKeyInfo`（3）；`InjectProjBelowAgg`、`rewriteTableScanAndAggArgs`（2）；`rule_collect_plan_stats.go` 剩余 8 个（另 1 个静态分区函数标 `EXC.B1` 不移植） |
| D09.14 | P3 | 111 | 2 | 2 | 60 | VS2-01 | `DataSource.BuildKeyInfo`、`LogicalSelection.BuildKeyInfo`（解除当前 2 处 `D09.13` 桩） |
| D09.16 | P5 | 35 | 3 | 3 | 191 | VS2-07、VS2-09 | `PlanBuilder.{buildExplain,buildExplainPlan}`（非 ANALYZE）；`PlanBuilder.buildSimple`（扩展 `BeginStmt`/`CommitStmt`/`RollbackStmt`） |
| D10.1 | P3 | 356 | 35 | 35 | 1,076 | VS2-02、VS2-07 | 物理聚合定义与方法（`physical_plans.go` 14）；部分聚合下推 TiKV 与 task 附着（`task.go` 9）；`Explain` 计划渲染与格式化（`common_plans.go` 12） |
| D10.3 | P3 | 103 | 6 | 6 | 217 | VS2-02 | `LogicalAggregation.ExhaustPhysicalPlans`、`exhaustPhysicalPlans4LogicalAggregation`、`getHashAggs`、`getStreamAggs`、`getEnforcedStreamAggs`、`disableAggPushDownToCop` |
| D10.5 | P3 | 59 | 3 | 3 | 59 | VS2-02 | `PhysicalStreamAgg.GetPlanCostVer2`、`PhysicalHashAgg.GetPlanCostVer2`、`aggCostVer2` |
| D10.6 | P3 | 104 | 22 | 22 | 1,265 | VS2-05 | 真实统计基数估算第 2 部分：`row_count_column.go`（3）、`row_count_index.go`（10）、`selectivity.go`（3）、`cross_estimation.go`（5）、`trace.go::recordUsedItemStatsStatus`（1） |
| D10.9 | P3 | 207 | 35 | 35 | 825 | VS2-03、VS2-07 | 聚合 `ResolveIndices` / `ToPB` / `CloneForPlanCache` / `cloneAggregation`（6）；`flat_plan.go`（5）；`explain.go` VS1+VS2 算子 `ExplainInfo`/`OperatorInfo`（24） |
| D11.1 | P3 | 317 | 62 | 62 | 1,084 | VS2-05 | 真实统计结构只读部分：`CMSketch`/`TopN` 查询与解码（32）、`FMSketch` 解码与 NDV（6）、`Histogram` 越界估算与解码（16）、`EnumRangeValues`（1）、淘汰与按需加载判定（7） |
| D11.2 | P3 | 206 (+26*) | 191 | 189 | 3,424 | VS2-06a、VS2-06b | `asyncload`（10）、`bootstrap`（24 + 1 test）、`handle`（9 + 1 test + 1 X）、`cache`（`statscache`/`statscacheinner`/`lfu`/`mapcache`/metrics 84 + 1 test）、`logutil`/`metrics`/`lease_getter`/`table_info`（14）、`syncload`（14）、`getLatestVersionFromStatsTable`（1），**另含 tracker 中需从 `X` 改归 `D11.2` 的只读存储读取 26 个函数**（见 §3.2） |
| D12.3 | P4 | 100 | 2 | 2 | 14 | VS2-03 | `executorBuilder.buildHashAgg`、`executorBuilder.buildStreamAgg` |
| D12.12 | P5 | 264 | 10 | 10 | 270 | VS2-07、VS2-09 | `executorBuilder.buildExplain` + `ExplainExec.{Open,Close,Next,generateExplainInfo}`（5）；`executorBuilder.buildSimple` / `SimpleExec.Next` 扩展 + `executeBegin`/`executeCommit`/`executeRollback`（5） |
| **合计** | | | **456** | **453** | **10,458** | | 另有 3 个已移植为 L2 桩/子集的函数在原位扩展（`Domain.getTimestampForSchemaVersionWithNonEmptyDiff`、`executorBuilder.buildSimple`、`SimpleExec.Next`），及 `D12.0`/`D13.1` 少量分派与缓存注册接线 |

### 3.2 Tracker 归类修正说明（`X` → `D11.2`）

核对 `tidb-rs-tracker/data/func_blocks.tsv` 发现，当前规则将整个 `pkg/statistics/handle/storage/` 目录统一标为 `X`（归类为"存储写入"）。但核对 Go v8.5.8 源码后，以下 **26 个函数纯属只读统计加载路径**，由 `StatsCacheImpl.Update`（`statscache.go:211`）、`Handle.InitStats` 与 `Domain.asyncLoadHistogram` 直接调用：

- `pkg/statistics/handle/storage/read.go` 全部 **22** 个函数（`TableStatsFromStorage`、`columnStatsFromStorage`、`indexStatsFromStorage`、`HistogramFromStorageWithPriority`、`CMSketchAndTopNFromStorageWithHighPriority`、`TopNFromStorage`、`CMSketchFromStorage`、`FMSketchFromStorage`、`LoadNeededHistograms`、`loadNeededColumnHistograms`、`loadNeededIndexHistograms`、`ExtendedStatsFromStorage`、`StatsMetaByTableIDFromStorage`、`convertBoundFromBlob` 等，877 行）；
- `pkg/statistics/handle/storage/stats_read_writer.go` 中的 **4** 个只读包装方法：`statsReadWriter.{StatsMetaCountAndModifyCount,TableStatsFromStorage,LoadNeededHistograms,ReloadExtendedStatistics}`（67 行）。

比照 D06.5 spec §1.2 对节点侧 `syncer.go` 的先例，在 VS2-06a 的成对 tracker PR 中将上述 26 个只读函数改归 `D11.2`；`storage/{save,update,gc,json}.go` 与 `stats_read_writer.go` 的其余 27 个写/导入/导出函数继续留在 `X`。

### 3.3 切片期内保留的边界桩（均登记在 `stubs.tsv`）

| 位置 | 触发条件 | 边界桩 | 解除归属 |
|---|---|---|---|
| `D09.9` `rewriteCount`/`rewriteBitFunc` 建 `IF`/`IFNULL` | 唯一键分组聚合消除 `COUNT`/`BIT_*` | `blocked-by:D08.9` | 杂项函数块（`VS-Explain-Misc`） |
| `D09.9` join 下推与多 max/min 连接 | `LogicalJoin` 或多列可索引 max/min | `blocked-by:D09.3` | `VS-Join` |
| `D09.9` UNION ALL 聚合下推 | `LogicalUnionAll` | `blocked-by:D09.5` | `VS-SetOp-CTE` |
| `D10.1`/`D10.3` MPP 与 3-stage 聚合 | TiFlash / MPP 或 `LogicalExpand` 3-stage | `DEF.MPP` / `blocked-by:D09.4` | 例外 D1 / `VS-Rollup-Window` |
| `D12.3` 并行落盘与 `D12.4` 序列化 | 聚合内存超配额触发落盘 | `blocked-by:D01.10` | `VS-Spill` |
| `D10.6` optimizer debug trace / CE trace | `tidb_opt_debug_trace` / `TRACE PLAN` | `blocked-by:D10.6` | `VS-Explain-Misc` |
| `D09.16`/`D12.12` `EXPLAIN ANALYZE` / `EXPLAIN FOR CONNECTION` | 对应语法 | `blocked-by:D12.12` | #561 / `VS-Explain-Misc` |
| `D12.12` `START TRANSACTION READ ONLY AS OF ...` | 带 `AS OF` 的显式事务 | `blocked-by:D05.4` | `VS-StaleRead` |
| `D12.12` `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` | 保存点语法 | `X`（只读写围栏，报错 1235/1792） | 写路径阶段 |

---

## 4. 实施顺序与关键技术设计

### 4.1 依赖拓扑与推进顺序

```text
Phase 1（聚合与 DISTINCT）:
  VS2-01 (BuildKeySolver + D09.9 Part 1)
    └→ VS2-02 (D09.0 + D10.1/D10.3/D10.5 物理聚合与下推 + InjectProjBelowAgg)
         └→ VS2-03 (D10.9 ToPB/ResolveIndices + D12.3 builder + D13.1 PlanCache)
              └→ VS2-04a (解锁 precheck SUM/聚合 + ab 验收)
                   └→ VS2-04b (解锁 precheck DISTINCT + ab 验收)

Phase 2（真实统计与新栈 EXPLAIN，可与 Phase 1 后期并行）:
  VS2-05 (D00.1 P1-1 + D11.1 Part 2 + D10.6 Part 2)
    └→ VS2-06a (D11.2 缓存/引导/只读 KV 读取)
         └→ VS2-06b (D11.2 同步加载 + D09.13 rule_collect_plan_stats + D06.5 统计循环)
              └→ VS2-07 (D08.11/D08.12/D10.1/D10.9/D09.16/D12.12 新栈 EXPLAIN + 解锁 precheck)
                 （VS2-07 也依赖 VS2-02 的 PhysicalHashAgg/PhysicalStreamAgg）

Phase 3（Domain 切流与显式只读事务，VS2-08 可与 Phase 1/2 并行）:
  VS2-08 (D06.5 Part 2g + --schema-sync-engine=domain 默认切换)
    └→ VS2-09 (D09.16/D12.12/D05.3 只读 BEGIN/COMMIT/ROLLBACK 与 autocommit=0 + 替代 PoC txn.rs)

Phase 4（集成验收与收口）:
  VS2-04b + VS2-07 + VS2-09 ──→ VS2-10 (tools/ab sysbench strict + 真实统计 EXPLAIN + 性能对比)
                                    └→ VS2-11 (规则 15 切片收口与 tracker 更新)
```

### 4.2 聚合与部分聚合下推 TiKV（VS2-01 → VS2-04）

1. **关键路径验证**：
   - `SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?`：`buildAggregation` 设置 `FlagBuildKeyInfo | FlagPushDownAgg | FlagMaxMinEliminate | FlagEliminateAgg | ...` → `BuildKeySolver`（VS2-01）填入主键 `Keys` → D09.9 三条规则跑完不改写 → `LogicalAggregation.ExhaustPhysicalPlans` 枚举 `PhysicalStreamAgg` 与 `PhysicalHashAgg` → `Attach2Task` 调 `CheckAggCanPushCop`（`task.go:1299`）与 `BuildFinalModeAggregation`（`task.go:1377`），拆出 partial `StreamAgg` 推入 `CopTask`（`TableReader.table_plan`）并在 root 放 final `StreamAgg` → `InjectProjBelowAgg` → `ResolveIndices` + `ToPB`（生成 tipb `Aggregation` 执行器下推 TiKV）→ `executorBuilder.buildStreamAgg` 构造 `StreamAggExec` 执行。单点区间（如 `id BETWEEN 5 AND 5`）经 `convertToPointGet` 形成 `StreamAgg` > `Projection` > `Point_Get`。
   - `SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c`：`buildDistinct` 建 `GROUP BY c` + `firstrow(c)` 的 `LogicalAggregation`（设 `FlagBuildKeyInfo | FlagPushDownAgg`）→ `AggregationPushDownSolver` 合并下层 `Projection`（`rule_aggregation_push_down.go:560-664`）→ `ExhaustPhysicalPlans` 拆 partial `HashAgg` 下推 TiKV + root final `HashAgg`（默认 5/5 并行）→ 上层 `PhysicalSort` 按 `c` 排序。
2. **实例级 Plan Cache 适配（A3，VS2-03）**：
   - sysbench 通过 `--db-ps-mode=auto` 走预处理语句。若 `PhysicalHashAgg` / `PhysicalStreamAgg` 未纳入 `instance_cacheable`，`sum_range` 和 `distinct_range` 每次 `EXECUTE` 都会缓存未命中而重跑完整优化器，必然拖慢性能。
   - VS2-03 将 `PhysicalKind::HashAgg` 和 `PhysicalKind::StreamAgg` 接入 `plan_cacheable_checker.rs`（`instance_cacheable`）与 `plan_cache_heap_size.rs`，并验证 `plan_cache_rebuild.rs` 的 `rebuild_range` 与 `rebuild_chain_bottom` 能穿透 `FinalAgg` → `TableReader` → `PartialAgg` → `TableScan` 按路径复制重建区间，且参数不变时零拷贝。
3. **重算子核壳分离（CLAUDE.md 规则 14，#609 B1）的衔接**：
   - `HashAggExec`（D12.3 第 B 部分，#383）在规则 14 确立前已合入 `main`；VS2-03 仅补齐 14 行的 `buildHashAgg`/`buildStreamAgg` 接线，不重写执行器内部。将 `HashAggExec` 拆分为单线程 `*Core` + worker 外壳由 #612 中单列的 `N6 HashAgg 试点 spec` 承担，避免在 VS2 内重复施工。
4. **`precheck.rs` 逐形态解锁（VS2-04a / VS2-04b）**：
   - **VS2-04a**：放开 `precheck.rs` 对 `Expr::Aggregate`（`precheck.rs:121`）与 `GROUP BY` / `HAVING`（`precheck.rs:33-35`）的拦截；`DISTINCT` 仍拦（`precheck.rs:30-32`）。在真实集群（patched TiKV）上跑 `tools/ab sysbench` 与 `executor/executor:2370`（验证 #605 8175 OOM 取消修复）后合入。
   - **VS2-04b**：放开 `precheck.rs:30-32` 的 `DISTINCT` 拦截，跑通 `tools/ab sysbench`（`fallback` 与 `strict` 两轮，5 类 SELECT 全部走新栈、0 mismatch、0 1235）后合入。

### 4.3 真实统计信息加载与估算（VS2-05 → VS2-06b）

1. **N0 分层与无内部 SQL 直读设计（`L2` 承载改写与等价性契约）**：
   - 依据 `layers.toml`，`tidb-statistics` 位于 rank 10，`tidb-store` 位于 rank 11，`tidb-domain` 位于 rank 12，`tidb-session` 位于 rank 15。只读节点不启用写路径型 `SysSessionPool`（D06.5 spec §1.4 第 10 条）。
   - **归类为 `L2`（Rust 化承载改写，非 L3）**：底层行解码与元数据查找仍复用已按 L1 移植的 `tidb-tablecodec::rowcodec` 与 `tidb-infoschema`（底层存储客户端仍沿用已签 ADR 0008 的 L3 `client-rust`），仅将 Go 中通过 `SysSessionPool` 执行内部 SQL 读取 6 张系统表（`mysql.stats_meta`、`mysql.stats_histograms`、`mysql.stats_buckets`、`mysql.stats_top_n`、`mysql.stats_fm_sketch`、`mysql.stats_extended`）的承载方式，改为与 D06.7（`SysVarCache`）、D04.1（权限表加载）和 D06.5 第 2e 部分（MDL）一致的**接口倒置 + 只读 KV 快照扫描**：在 `tidb-statistics`（rank 10）定义窄异步 trait `StatsStorageReader`，在 `tidb-domain`（rank 12）通过 `tidb-infoschema` 动态解析 6 张系统表的 `TableInfo` + `tidb-tablecodec::rowcodec` 解码 + `ctrl_kv`（`ControlRuntime` 独立 2 线程运行时）直接扫描 TiKV 快照。
   - **理由**：(a) 遵循 N0 依赖方向（rank 10 不反向依赖 rank 14/15 执行器/会话与 D12.12 内部 SQL 池）；(b) 从架构上保证零 TiKV 写入路径；(c) 后台统计刷新与前台查询 `ExecPool` 隔离，避免高并发查询饿死统计加载。
   - **等价性契约与对照测试**：直读路径解析产出的每一行 `stats_meta`、`stats_histograms`、`stats_buckets`、`stats_top_n`、`stats_fm_sketch`、`stats_extended` 及最终装配出的 `statistics.Table`（`RealtimeCount`、`ModifyCount`、`Version`、`LastAnalyzeVersion`、各列/索引的 `Histogram` 桶上下界/计数/NDV、`TopN`、`CMSketch`、`FMSketch`、`ExtendedStatsColl`）必须与 Go 内部 SQL 路径返回的结果**逐字段完全等价**。VS2-06b 必须配真实集群对照测试：由 Go TiDB v8.5.8 执行 `ANALYZE TABLE`（覆盖整数/字符串/小数/时间列、主键与二级索引、`TopN`、空表与更新后的 `modify_count`）写入 TiKV，验证 `tidb-rs` 直读解码出的统计对象与 Go 侧 `SHOW STATS_META` / `SHOW STATS_HISTOGRAMS` / `SHOW STATS_BUCKETS` / `SHOW STATS_TOP_N` 及最终 `EXPLAIN` 完全一致。
   - **`StatsStorageReader` 三项直读工程契约（快照一致性、双表结构兼容、控制面容量）**：
     1. **单次加载单快照一致性（Single Snapshot TS per Load）**：Go 侧通过内部 SQL 在一个隐式只读事务中读取多张统计系统表。因此 `StatsStorageReader` 每次加载（启动期全量/分页 `InitStatsLite` 与 `InitStats`、周期 `StatsCacheImpl.Update` 重载 `TableStatsFromStorage`，以及按需同步/异步 `LoadNeededHistograms`）**必须在入口处向 store 申请一次快照版本**（`store.current_version(GlobalTxnScope)` → `store.get_snapshot(ver)`），并在本次加载内将该 `Snapshot` 复用给全部 6 张 `mysql.stats_*` 系统表；特别是 `InitStats`/`InitStatsLite` 的所有分页任务必须共享同一个初始化 `Snapshot`，禁止跨表分别取新 TSO（防止新版 `stats_meta.version` 与旧版直方图/桶配对产生撕裂状态）。
     2. **跟随实时 `TableInfo` 兼容聚簇与非聚簇布局，且增量刷新必走 `idx_ver` 索引**：Go v8.5.8 全新引导时（`pkg/session/bootstrap.go:220-373`），`mysql.stats_meta`（`:227` `PRIMARY KEY (table_id) CLUSTERED`、`INDEX idx_ver(version)`）、`mysql.stats_histograms`（`:246` `PRIMARY KEY (table_id, is_index, hist_id) CLUSTERED`）、`mysql.stats_buckets`（`:260` `PRIMARY KEY (table_id, is_index, hist_id, bucket_id) CLUSTERED`）与 `mysql.stats_fm_sketch`（`:346`）采用聚簇主键，`mysql.stats_top_n`（`:337`）使用 `_tidb_rowid` + `INDEX tbl(table_id, is_index, hist_id)`，`mysql.stats_extended`（`:370-372`）使用 `PRIMARY KEY(name, table_id)` + `idx_1`/`idx_2`；**但从旧版本升级而来的 TiDB 集群会保留历史非聚簇表布局**（即 `_tidb_rowid` 记录键配独立 `PRIMARY`/`tbl` 二级索引；见 `pkg/statistics/handle/bootstrap.go:306-310` 对 `ORDER_INDEX(mysql.stats_histograms, tbl)` 的兼容说明）。因此 `StatsStorageReader` 必须比照 `crates/domain/src/mdl.rs:217-262` 的模式，每次从 `tidb-infoschema` 读取 Live `TableInfo`（`pk_is_handle`、`is_common_handle` 与各索引元数据），同时支持聚簇主键（常见公共句柄/整型句柄）前缀扫描与非聚簇布局的索引定位（`tidb_tablecodec::tablecodec::{encode_index_seek_key, cut_index_key_new}`）+ rowid 回表双读；同时 `StatsCacheImpl.Update` 的 `WHERE version > ?` 增量查询（`pkg/statistics/handle/cache/statscache.go:132`）**必须使用 `idx_ver` 索引范围扫描（`> last_version`）+ 按 handle 回表**，严禁对 `mysql.stats_meta` 做全表扫描。**VS2-06b 等价性测试必须同时覆盖聚簇（v8.5.8 引导）与非聚簇（历史升级 `_tidb_rowid` + 唯一/普通索引 + `idx_ver`）两种表布局**。
     3. **2 线程 `ControlRuntime` 容量控制（10,000 表压测）**：Go 在 `initstats` 中按 `2..16` 个协程并发分页加载（`pkg/statistics/handle/initstats/load_stats.go:29-38`），而 `tidb-rs` 的 `ControlRuntime`（`crates/runtime/src/control.rs:20-23`）默认仅有 **2 个工作线程（`tidb-rs-ctrl`）**，并同时承载 schema/sysvar 同步、50ms `mdl_check_loop`、HTTP `/status`/`/metrics` 与 100ms 耗时/OOM 看门狗。此外 `#612`（Q8）已将 `many tables` 列为关键场景。`StatsStorageReader` 必须通过有界并发分片与流式迭代器控制单轮内存与任务切片（必要时按分页批让出事件循环），并在 **§6.2 验收中增加 10,000 张表的 `InitStatsLite` / `InitStats` 容量测试**，实测初始化耗时、2 线程 CPU、RSS 峰值及期间 MDL/health 探针延迟。
2. **N13 共享不可变快照纪律**：
   - 严格沿用 [D11.1 spec §3](../D11.1-statistics/spec.md)：缓存中每张表为不可变 `Arc<Table>`，无内部可变性（`check_model_mutability.py` 覆盖 `crates/statistics/src`）；后台 `Update` / `InitStatsLite` / 同步加载 / LFU 淘汰全部经 `copy()` / `shallow_copy()` 构造新表后整体替换缓存项；`TopN` 在构造时算好 `total_count`/`min_count`；`GetSelectivityByFilter` 改用列副本而不原地写共享 `Column.Index`。
3. **与 Plan Cache 的联动**：
   - `getLatestVersionFromStatsTable`（`logical_plan_builder.go:4845`）接入后，集群中 Go TiDB 执行 `ANALYZE TABLE` 会推进 `mysql.stats_meta.version`；`tidb-rs` 的 `loadStatsWorker`（3 秒周期）增量拉取更新缓存，`tidb_plan_cache_invalidation_on_fresh_stats` 自动使旧计划缓存键失效，后续查询立即按新统计生成与 Go 一致的计划。
4. **同步加载（`tidb_stats_load_sync_wait`）**：
   - v8.5.8 默认 `lite-init-stats = true` 且 `tidb_stats_load_sync_wait = 100ms`。VS2-06b 接通 `CollectPredicateColumnsPoint` → `RequestLoadStats` → `SubLoadWorker` → `SyncWaitStatsLoadPoint`，确保冷启动刚完成 `InitStatsLite` 后的第一条查询也能在 100ms 窗口内同步拉到直方图与 TopN，使首次 `EXPLAIN` 即与 Go 一致。

### 4.4 新栈 `EXPLAIN` 输出对齐（VS2-07）

- `precheck.rs` 仅放行 `Stmt::Explain` 且 `!analyze`、内部语句通过 `ast_precheck`（即 VS1+VS2 支持的 SELECT）的语句；`EXPLAIN ANALYZE` 继续留给 #561（或回退/报错 1235）。
- 移植 `pkg/util/texttree/texttree.go`（`D00.3` `Indent4Child`/`PrettyIdentifier`）、`pkg/planner/util/explain_misc.go`（`D10.10` `ExplainByItems`）、`pkg/expression/explain.go` 剩余 17 个函数（D08.12 P1-1）、`ExplainAggFunc`（D08.11）、`LogicalAggregation.ExplainInfo`（D09.4）、`Explain` 渲染与 `JSONToString`（D10.1）、`FlattenPhysicalPlan`（D10.9）、VS1+VS2 全部物理算子的 `ExplainInfo`/`OperatorInfo`（D10.9）、`PlanBuilder.buildExplain`（D09.16）与 `ExplainExec`（D12.12）。
- 同时核对 `estRows` 格式化（小数位、科学计数法阈值）、`task` 列（`root` / `cop[tikv]`）、`access object` 列（`table:sbtest1`、`table:sbtest1, index:k_1(k)`）与 `operator info` 列（`funcs:sum(sbtest.sbtest1.k)->Column#5`、`group by:sbtest.sbtest1.c` 等），用 `govec` 与真实集群 `tools/ab` 逐字节校验。
- **与 Go `v8.5.8`（`8b857efa2`）的已知差异（Rule 8）**：
  1. **未加引号的 `EXPLAIN FORMAT = RU SELECT ...` 返回 `1791` 而非 Go 的 `1064`**：Go `v8.5.8` `pkg/parser/parser.y:5597-5606` 的 `ExplainFormatType` 不含 `"RU"`（解析期即报 `1064`）；`tidb-rs` 的生成语法 `crates/parser/grammar/tidb_typed.y:1312` 源自 `TiDB 4cee7f2084` 基线（含 `ru` token），因而解析出 `Stmt::Explain { format: "RU" }` 并在 `Preprocessor::leave`（`crates/planner/src/core/preprocess.rs:519`，对应 `pkg/planner/core/preprocess.go:558-563`）报 `ERROR 1791 (HY000): Unknown EXPLAIN format name: 'RU'`。不手改生成文件 `tidb_typed.y`（属 `D02.1` 语法基线差异）。
  2. **预处理 `EXPLAIN`（`COM_STMT_PREPARE` / `PREPARE ... FROM 'EXPLAIN ...'`）**：Go `v8.5.8`（`pkg/planner/core/plan_cache_utils.go:88-96`）允许预处理 `EXPLAIN <stmt>`；`crates/poc/session/src/router/precheck.rs:155`（`!allow_params`）当前将预处理 `EXPLAIN` 留在 PoC 边界，在 `strict` 与 `fallback` 模式下均返回 `ERROR 1235 (42000)`。
  3. **前置 `Explain::render_result(&self)` vs `ExplainExec.Next` 延迟原地写入（`N13` / Rule 9）**：Go `pkg/planner/core/common_plans.go:793-813` 的 `Explain.RenderResult()` 在首次 `ExplainExec.Next`（`pkg/executor/explain.go:56-85`）原地写入 `e.Rows`；`tidb-rs` 保持逻辑/物理计划不可变（`Explain::render_result(&self) -> Result<Vec<Vec<String>>, Error>` at `crates/planner/src/core/common_plans.rs:342-366`），在 `executorBuilder::build_explain`（`crates/executor/src/builder.rs:283-305`）一次性物化 `Vec<Vec<String>>` 并交给 `ExplainExec`（`crates/executor/src/explain.rs:22-70`）按批输出。
  4. **边界桩化的 `EXPLAIN` 形态与未搬运的算子字段**：
     - 路由边界拦截（PoC / `strict` 均返 `1235`）：`EXPLAIN ANALYZE`（`pkg/executor/explain.go:59-83`，`D12.12` / `#561`）、`EXPLAIN FOR CONNECTION`（`pkg/planner/core/planbuilder.go:4621`，`D02.2`/`D09.16`）、`DESC <table>` / `EXPLAIN <table>`（`pkg/planner/core/planbuilder.go:4604`，`D02.2`/`D09.16`）。
     - 规划/渲染边界 `blocked(...)` 桩（`1235`）：`EXPLAIN FORMAT='hint'`（`pkg/planner/core/common_plans.go:807`，`blocked-by:D13.3`）、`EXPLAIN FORMAT='binary'`（`pkg/planner/core/common_plans.go:809`，`blocked-by:D10.9`）、`EXPLAIN FORMAT='cost_trace'`（`pkg/planner/core/planbuilder.go:4677-4684`、`common_plans.go:799-803`，`blocked-by:D02.2`/`D10.9`），以及在 `tidb_enable_non_prepared_plan_cache = ON` 时的非 fast-plan `EXPLAIN FORMAT='plan_cache'`（`pkg/planner/optimize.go:85-91`，`blocked-by:D13.1` / 豁免 `A3`；外层 `EXPLAIN` 与其余格式按 `optimize.go:72-84` 跳过缓存）。
     - 省略的测试 failpoint 与未搬运字段：`ExplainAggFunc`（`crates/expression/src/aggregation/explain.rs:23`，对应 `pkg/expression/aggregation/explain.go:30-42`）省略仅测试用 failpoint `show-agg-mode`；`PhysicalTableScan::operator_info`（`crates/planner/src/core/explain.rs:297-335`，对应 `pkg/planner/core/explain.go:240-273`）省略尚未搬运的 `runtimeFilterList`、`AnnIndexExtra` 与 cluster-table 字段（`D10.1` / `D10.11`）。

### 4.5 Domain 切流与新栈只读 `BEGIN`/`COMMIT`/`ROLLBACK`（VS2-08 → VS2-09）

1. **安全前置（VS2-08 必先于 VS2-09）**：
   - 依 VS1-14m 与 D05.4 spec §3a 铁律：显式事务持有的表级 MDL 登记跨语句存在，**必须在生产路径启用 `Domain::mdl_check_loop`（D06.5 第 2e 部分，#587）向 etcd 上报新栈 MDL 之后**，才允许路由器把显式事务交给新栈。
   - VS2-08 完成 D06.5 第 2g 部分（去除 `PocStorage`，切到 D07.1 流式 `KvIterator` 并接通 MVCC diff 提交时间戳）并将 `poc-server` 的 `--schema-sync-engine` 默认值切为 `domain`（比照 #596 `--protocol-engine=server` 先例，暂留 `--schema-sync-engine=poc` 作为灰度回滚开关）。
2. **新栈只读显式事务、`autocommit=0` 与预处理 `BEGIN`/`COMMIT`/`ROLLBACK`（VS2-09）**：
   - **计划与执行器（文本与预处理共享 `Simple` 路径，含 `adapter.rs` 修复）**：
     - 扩展 `PlanBuilder.buildSimple`（D09.16，`pkg/planner/core/planbuilder.go:3848`）、`executorBuilder.buildSimple`（D12.12，`pkg/executor/builder.go:918`）与 `SimpleExec.Next`（D12.12，`pkg/executor/simple.go:142`）以支持 `BeginStmt` / `CommitStmt` / `RollbackStmt`（注意 `SimpleExec.autoNewTxn` 对三者均返回 `false`）；移植 `executeBegin`（`simple.go:618`，含 `READ ONLY` 的 `NoopFuncsMode` 校验，`AsOf != nil` 返 `blocked-by:D05.4`）、`executeCommit`（`simple.go:778`）、`executeRollback`（`simple.go:782`，含事务耗时指标，savepoint 走写围栏）。
     - **打通 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` 准备与执行 `BEGIN`/`COMMIT`/`ROLLBACK`（针对 sysbench `oltp_common.lua:274-279`）**：
       1. `generate_plan_cache_stmt_with_ast`（`crates/planner/src/core/plan_cache_utils.rs:465-477`）当前仅允许 `Stmt::Select | Stmt::SetOpr`，需扩展放行 `Stmt::Begin(_) | Stmt::Commit(_) | Stmt::Rollback(_)`（0 参数）；同时补齐两处 `get_stmt_label` 边界桩（`crates/planner/src/core/plan_cache_utils.rs:648`、`crates/session/src/glue.rs:102`）返回 `"Begin"` / `"Commit"` / `"Rollback"`（对齐 Go `pkg/parser/ast/ast.go:159-207`）；
       2. `PlanBuilder::build`（`crates/planner/src/core/planbuilder.rs:397`）与 `build_and_optimize_with_builder`（`crates/planner/src/optimize.rs:502-520`，此前仅特判 `Stmt::Kill`）需支持直接构建 `Simple` 计划（不走 `do_optimize_plan`），其 `schema.is_empty() == true`（`isNoResultPlan`，`pkg/executor/adapter.go:904`）使 `PrepareExec::next`（`crates/executor/src/prepared.rs:150-154`）在 `COM_STMT_PREPARE_OK` 返回 **0 列**，对齐 `pkg/executor/prepared.go:146-148`；保持 `ast_is_read_only`（`optimize.rs:87`）对 `Begin`/`Commit`/`Rollback` 返回 `false`（对齐 `pkg/parser/ast/util.go:68-70`），并在 `Session::run_stmt`（`crates/session/src/session.rs:2866`）接入 `checkTxnAborted`（复用已移植的 `is_end_txn_stmt`）；
       3. **修复 `ExecStmt::handle_no_delay` 在悲观模式下误拦 `SimpleExec`**：当前 `crates/executor/src/adapter.rs:743` 对所有 `schema.is_empty() && is_pessimistic` 的执行器均直接返回 `blocked("X", "DML in a pessimistic transaction")`；而在 TiDB 默认 `tidb_txn_mode = pessimistic` 下，`BEGIN` 后的 `COMMIT` / `ROLLBACK` 均以 `is_pessimistic = true` 执行且 `schema` 为空。Go 侧 `pkg/executor/adapter.go:885-893, 1066-1199` 会通过 `handleNoDelayExecutor` 与 `OnPessimisticStmtStart/End`（无锁定键、`!txn.Valid()` 即刻返回）正常完成 `SimpleExec`。VS2-09 必须修改 `adapter.rs:743`，使非写路径的 `SimpleExec` 在悲观模式下照常执行（继续拦截写 DML）。
   - **Plan Cache 行为（`Simple` 不可缓存）**：
     - 按 Go 语义，`is_ast_cacheable`（`crates/planner/src/core/plan_cacheable_checker.rs:62-67`，对应 `plan_cacheable_checker.go:59-64`）对 `Begin`/`Commit`/`Rollback` 返回 `(false, "not a SELECT/UPDATE/INSERT/DELETE/SET statement")`，因此 `COM_STMT_PREPARE` 将 `PlanCacheStmt.stmt_cacheable` 设为 `false`；
     - 每次 `COM_STMT_EXECUTE` 进入 `get_plan_from_plan_cache`（`crates/planner/src/core/plan_cache.rs:261-266`）跳过缓存查询与写入、记录 `warn_skip_plan_cache("skip prepared plan-cache: ...")` 警告、`@@last_plan_from_cache = 0`，现场重生成 `Simple` 计划执行；
     - 即便会话开启 `Fix49736` 强行置 `stmt_cacheable = true`，`Simple` 继承 `PhysicalPlan::instance_cacheable() == false`（`crates/planner/src/base.rs:647`，等价 Go `baseimpl.Plan.CloneForPlanCache -> (nil, false)` at `plan.go:150`），`new_plan_cache_value`（`plan_cache_utils.rs:1316`）仍返回 `None`，确保 `Simple` 计划绝不会被放入实例级计划缓存。
   - **会话生命周期（D05.3 / D05.4）**：
     - 事务激活期间（自文本或预处理 `BEGIN`，或 `autocommit=0` 首条读语句起，至 `COMMIT`/`ROLLBACK`/断连止）持有 `StartTsGuard`（保障 `/tidb/server/minstartts/<ddl_id>` 上报，防止 GC 回收快照）与 `TxnCtx.CreateTime`；
     - 事务内每张被读表经 `tryLockMDLAndUpdateSchemaIfNecessary` 登记到 `RelatedTableForMDL` 并由 `Domain::mdl_check_loop` 上报集群，DDL 会安全等待；事务结束时由 `TxnCtx.Cleanup` 清空；
     - RR / Optimistic 事务内全部语句（含文本与预处理 `SELECT`）复用同一个 `start_ts`（且不走 autocommit 的 MaxTS 短路径）；Pessimistic RC 事务每条语句取新 TSO；
     - 事务内遇到写语句或加锁读（`FOR UPDATE` / `LOCK IN SHARE MODE`）返回 Go 的 1792（`ErrCantExecuteInReadOnlyTransaction`，N11 D8）；
     - 响应 OK/EOF 包的 `SERVER_STATUS_IN_TRANS` 位与 `@@tidb_current_ts`、`@@tidb_last_txn_info`、`tidb_session_transaction_duration_seconds` 指标与 Go 一致；
     - 事务内 `COM_STMT_CLOSE` 的预处理语句延迟到事务结束时（含预处理 `COMMIT`/`ROLLBACK` 结束事务后由 `Router::end_of_command` at `router/mod.rs:1297` 触发）由 `cleanClosedPreparedStmts`（`clean_retry_info`）与 `self.closed` 统一清理。
   - **路由器与事务内生命周期不变量（覆盖 `COM_QUERY` 与 `COM_STMT_PREPARE`/`EXECUTE`）**：
     - 扩展 `Router::candidate`（`crates/poc/session/src/router/mod.rs:943`）在 `query_parsed_core` 与 `prepare_inner`（`:1632`）均放行只读 `BeginStmt`（无 `AS OF`）、`CommitStmt` 与 `RollbackStmt`（无 savepoint），使预处理 `BEGIN`/`COMMIT`/`ROLLBACK` 归属 `Owner::Both`（或 `Owner::New`），不再落入 `Owner::Poc(Reason::Kind)`；同时修正 `execute_inner_core`（`:1909,1914,1919`）的 `poc.start_statement` 指标语句类型（不再将所有预处理执行一律记为 `StmtType::Select`）；
     - 放开 `Router::session_condition`（`router/mod.rs:870,873,892`）中对新栈 `vars.in_txn()`、`!vars.is_autocommit()` 与 `vars.txn_mode` 的拦截（继续保留 `poc.in_txn()`、`tidb_snapshot`、`tidb_read_staleness`、`tx_read_ts`、`cursor`、`diverged` 拦截，保证 PoC 开启的事务绝不分裂）；
     - **解除活跃事务内 `is_idle()` 误阻断**：当前 `Session::is_idle()`（`crates/session/src/checkpoint.rs:87`）要求 `!valid_or_pending() && !in_txn() && running.is_none()`，使得 `try_prepare_new`（`router/mod.rs:1473`）与 `try_new_core`（`:1352`）在进入显式事务后均因 `NotRun::NotIdle` 失败。VS2-09 将其拆分为"是否存在未关闭流式结果集（`running.is_none()`）"与"是否处于新栈活跃事务（`vars.in_txn()`）"：在新栈活跃事务内允许 `COM_STMT_PREPARE` 与 `COM_STMT_EXECUTE`；
     - **持久事务级 `StartTsGuard`（修复 `ClearGuards` 过早清空）**：当前 `NewStack::{execute, prepare, execute_prepared}`（`crates/poc/session/src/router/newstack.rs:600,608,638`）以语句级 `ClearGuards` 在单条语句返回后即释放 `ts_guards`；对于显式事务与 `autocommit=0`，`BEGIN` 或延迟开启事务注册的 `StartTsGuard` 必须保留至 `COMMIT`/`ROLLBACK`/连接关闭时才从 `ts_guards` 卸载，保证 `minstartts` 租约跨整个事务；
     - **事务内禁止静默回退 PoC**：一旦新栈处于活动显式事务中（`vars.in_txn() == true`），若遇到新栈不支持的语句或 `PREPARE`/`EXECUTE` 触发 `Blocked`，**绝不可静默回退到 PoC，也不可调用会清空事务状态的新栈 VS1 `StmtCheckpoint::restore`（`checkpoint.rs:95`）**；在 `strict` 与 `fallback` 模式下均直接返回 1235（`ErrNotSupportedYet`）并保留当前活跃事务（`rollback_on_error` 在 `session.rs:943` 已对 `in_txn()` 跳过回滚）。
     - **压测脚本与真流适配（VS2-10 联动）**：`scripts/sysbench-run.sh:84` 当前硬编码 `--skip_trx=on`（注释 `:27`），VS2-10 将为该脚本增加 `--skip-trx` 参数选项（默认保持 `on` 以不扰动现有周构建基准），直接驱动包含预处理 `BEGIN`/`COMMIT` 的 `--skip_trx=off` 性能对比。

---

## 5. 每步替换的 PoC 部件（CLAUDE.md 规则 13）

遵守规则 13（`crates/poc` 已冻结，每条新栈 PR 正文须写明 `PoC replaced:`）：

| 工作项 | 本步 PR 的 `PoC replaced:` 声明 | 删除时机 |
|---|---|---|
| VS2-01 | `none`（逻辑优化器规则；解锁在 VS2-04） | — |
| VS2-02 | `none`（物理聚合算子与代价；解锁在 VS2-04） | — |
| VS2-03 | `none`（聚合 `ToPB`/执行器接线/计划缓存；解锁在 VS2-04） | — |
| VS2-04a | 替换 `crates/poc/executor/src/agg.rs` 与 `crates/sql/src/plan.rs` 中单表非 `DISTINCT` 聚合（`SUM`/`COUNT`/`GROUP BY`/`HAVING`）的规划与执行路径（`fallback`/`strict` 模式） | 物理删除待 C5 下线 `--new-stack=off` 与 PoC 回退器（PoC 仍承接未移植的 join+聚合及 `off` 模式） |
| VS2-04b | 替换 `crates/poc/executor/src/agg.rs` 与 `crates/sql/src/plan.rs` 中单表 `DISTINCT` 的规划与执行路径（`fallback`/`strict` 模式）；至此 `oltp_read_only` 全部 5 条 SELECT 脱离 PoC | 同上（C5 随 PoC 执行器整包删除） |
| VS2-05 | `none`（PoC 无真实统计估算；升级新栈基数估算） | — |
| VS2-06a | `none`（PoC 无统计信息缓存与加载） | — |
| VS2-06b | `none`（PoC 无同步统计加载与规划器统计接入） | — |
| VS2-07 | 替换 `crates/poc/session/src/lib.rs` 与 `crates/sql/src/plan.rs` 中单表只读 `EXPLAIN` 的格式化路径（`fallback`/`strict` 模式） | 物理删除待 C5 下线 PoC 规划器 |
| VS2-08 | **替换并删除 `crates/poc/domain/src/ported_domain.rs`（`PocStorage`）**；默认切流替换 `crates/poc/domain/src/sync.rs`（PoC schema 同步循环） | `ported_domain.rs` 在 VS2-08 PR 内直接删除；`crates/poc/domain` 其余文件与 `--schema-sync-engine=poc` 开关在灰度稳定后按 D06.5 T3b 删除 |
| VS2-09 | **替换 `crates/poc/session/src/txn.rs`（378 行：`PocTxn`、`ReadTsRule`、`StmtTs` 等）**及 `crates/poc/session/src/lib.rs` 中的 `BEGIN`/`COMMIT`/`ROLLBACK`（文本与预处理两路）/`autocommit=0` 事务状态机（`fallback`/`strict` 模式） | 当默认模式切换离 `off`（或 C5 下线 PoC 会话）时删除 `crates/poc/session/src/txn.rs` |
| VS2-10 / VS2-11 | `none`（集成验证与收口） | — |

---

## 6. 验收标准

### 6.1 单元与函数/计划级（每个工作项合入前）

1. **converge 100%**：每项运行 `scripts/converge.py --block <块> --part specs/VS2-sysbench-readonly/functions.tsv --item <工作项>` 达到 100%（matched + accounted），无新增 `check_one_translation.py` 重复，所有边界桩在 tracker `stubs.tsv` 登记且带 `note`，桩棘轮按规则更新。
2. **govec 向量双架构校验（amd64 + arm64）**：
   - VS2-01：新建 `aggrules` 领域（照 D09.9 spec §7.2，含 sysbench `SUM`/`DISTINCT` 与随机单表聚合），另在 `logicalrules` 补 `BuildKeySolver` 覆盖；
   - VS2-02 / VS2-03：扩展 `physops`、`findbest`、`costver2`、`postprocess`、`aggexec`（补 `build` op）与 `plancache`（补聚合计划缓存命中与范围重建）；
   - VS2-05 / VS2-06：扩展 `cardinality`（覆盖真实直方图、TopN、CMSketch、越界估算、索引 v1/v2、交叉估算、相关性，含 arm64 `M-FMA` 位点核对）；VS2-06a/06b mock 与真集群单测同时覆盖单次加载单快照一致性、v8.5.8 聚簇与升级旧非聚簇两种 `mysql.stats_*` 布局、`idx_ver` 增量索引扫描及 2 线程 `ControlRuntime` 并发有界性；
   - VS2-07：新建/扩展 `explain` 向量（覆盖全部 VS1+VS2 算子的 `brief`/`row`/`verbose`/`dot` 输出与 `SortedExplainExpressionList`/`ExplainAggFunc`）；
   - VS2-09：扩展 `sessiontxn` / `router/tests.rs` / 会话单测，同时覆盖文本协议（`COM_QUERY`）与预处理协议（`COM_STMT_PREPARE` / `COM_STMT_EXECUTE`）的 `BEGIN`/`START TRANSACTION [READ ONLY]`/`COMMIT`/`ROLLBACK`（验证 `PREPARE` 返回 0 列、`Simple` 跳过计划缓存与 `Fix49736` 下也不写实例缓存且 `@@last_plan_from_cache = 0`、乐观与默认悲观事务模式下 `adapter.rs` 修复后均可提交/回滚）、`autocommit=0` 延迟激活、RR vs Pessimistic RC、预处理/文本事务内 `start_ts` 复用、`SERVER_STATUS_IN_TRANS` 0→1→0 翻转、事务内 1792 写拒绝、事务内未支持 `COM_QUERY`/`PREPARE`/`EXECUTE` 直接报 1235 且不损坏活跃事务、事务内 `COM_STMT_CLOSE` 延迟至预处理 `COMMIT`/`ROLLBACK` 后清理、MDL 上报与事务全生命期 `StartTsGuard`（`minstartts`）守卫。
3. **CI 全绿**：`cargo check --workspace --locked`、`cargo fmt --check`、`cargo clippy -- -D warnings`、`cargo test --workspace --locked`、`check_layers.py`、`check_model_mutability.py`、`check_one_translation.py`、`check_stub_ratchet.py`、`check_rulings.py`、`check_log_parity.py`。

### 6.2 端到端正确性、真实统计 `EXPLAIN` 与性能门槛（合并前及 VS2-10 最终验收）

所有集群实测均在本地 `tiup playground v8.5.8` + 补丁 TiKV（`tools/tikv-patched.sh`，禁止 stock TiKV）上执行，`scripts/sysbench-prepare.sh -t 1 -s 100000 -r 8` 准备数据并完成 `ANALYZE TABLE sbtest1`：

| # | 验收项 | 命令 / 场景 | 通过门槛 |
|---|---|---|---|
| 1 | `tools/ab sysbench` 与真实 `sysbench` 严格流验证 | (a) 在真实集群实跑一次 `sysbench oltp_read_only --skip_trx=off --db-ps-mode=auto`，开启 Go `SET GLOBAL tidb_general_log = ON` 与 `tidb-server --route-trace`，核对 run 前后 `/metrics` `tidbrs_route_total` 各 `(engine, reason)` 差值，审计真实建连、初始化 SQL、`COM_INIT_DB`、`COM_STMT_PREPARE`（含 `BEGIN`/`COMMIT`）、`COM_STMT_EXECUTE`、`COM_STMT_RESET`、`COM_STMT_CLOSE`、`COM_PING`、`COM_QUIT` 全命令流；(b) 将捕获到的真实建连/会话初始化命令与 `BEGIN` → 14× sysbench SELECT → `COMMIT`（text + ps + `--plan-cache`）导入 `tidb-ab -a 127.0.0.1:27000 -b 127.0.0.1:27001 --b-status 127.0.0.1:10081 sysbench -n 200`（`poc-server --new-stack=strict --schema-sync-engine=domain --route-trace`） | 真实 `sysbench` 压测事务周期 **100% 走 `new_stack`**（`tidbrs_route_total{engine="new",reason="ok"}` 匹配全部压测执行，PoC 执行与 1235 均为 0）；`ab` `census.tsv` 中 `fallback = 0`、`unsupported = 0`、`error = 0`，**0 mismatch**，**0 panic / 1105**；行值、列元数据（PREPARE 与 EXECUTE 逐字段一致，含 `BEGIN`/`COMMIT` 0 列）、warning 与 `@@last_plan_from_cache`（`Simple` 为 0、`SELECT` 命中为 1）全一致 |
| 2 | 真实统计 `EXPLAIN` 与双布局等价性 | `ANALYZE TABLE sbtest1` 并等待 `tidb-rs` 统计同步（及同步加载）后，对全部 5 条 sysbench SELECT（含典型区间、单点区间、空区间、跨全表、二级索引 `k` 条件）在两端对比 `EXPLAIN` 与 `EXPLAIN FORMAT='brief'`；同时在集群构造升级保留的非聚簇 `mysql.stats_*` 布局验证直读与 `idx_ver` 增量扫 | **0 mismatch**：算子树、`id`、`estRows`、`task`、`access object`、`operator info` 与 Go v8.5.8 逐行完全一致；聚簇与非聚簇布局下的统计加载与 `idx_ver` 增量刷新均与 Go 逐字段等价，再次写入并 `ANALYZE TABLE` 后计划缓存失效行为一致 |
| 3 | sysbench `oltp_read_only` 性能与 CPU 门槛（对齐 #609 Q8 / #612 C5） | 先在 VS2-10 改造 `scripts/sysbench-run.sh`（解除第 84 行硬编码 `--skip_trx=on`，新增 `--skip-trx` 参数与 CPU 采样），运行 `scripts/sysbench-run.sh compare -a 127.0.0.1:27000 -b 127.0.0.1:27001 -T "1 8 16" -d 30`（分别覆盖 `--skip_trx=off` 全 16 语句预处理事务模式与 `--skip_trx=on` 自动提交模式；`--db-ps-mode=auto`；`tidb-rs` 使用 `--new-stack=strict --schema-sync-engine=domain`；对比 Go `tidb_enable_instance_plan_cache=ON` 及默认设置） | 严格对照 `#609 Q8` 与 `#612` Maya 的 C5 准则草案（`TPC-H / sysbench / TPCC`：结果一致、更低延迟、更低 CPU）：各线程档位（1 / 8 / 16）**QPS ≥ 1.0× Go**、**p95 延迟 ≤ 1.0× Go**，且**每查询服务端 CPU 消耗 ≤ 1.0× Go**（在同等 QPS 或同档稳态下以 `/metrics` `process_cpu_seconds_total` 差值或 `/proc/<pid>/stat` 除以总查询数计量，并同步记录 TiKV/PD CPU 作诊断对照；按 #263 重复次数与置信区间判定），0 错误、0 断连 |
| 4 | 回归与已知缺陷修复 | `tools/weekly/run.sh`（默认与 `fallback` 模式）；`executor/executor:2370`（#605：`SET @@tidb_mem_quota_query = 1; SELECT sum(b) FROM t GROUP BY a`）；并发 DDL 期间显式只读事务 MDL 阻塞与释放验证 | 默认与 `fallback` 模式一致率不退化；#605 返回 Go 的 8175 OOM 错误；DDL 正确等待并释放新栈显式只读事务 |
| 5 | 万表统计初始化容量门槛（#612 C5 `many tables` / `ControlRuntime`） | 构造 **10,000 张表**（含列直方图、二级索引直方图、`TopN` 与桶数据）数据集，在仅 **2 线程**的 `ControlRuntime`（`crates/runtime/src/control.rs:20`）上实测 `InitStatsLite` 与 `InitStats` 全量加载（与 3s 周期 `Update` / `idx_ver` 扫描、50ms `mdl_check_loop` 及 status `/health` 并发运行） | 记录并审签 10,000 表 `InitStatsLite` / `InitStats` 加载耗时、2 线程 `tidb-rs-ctrl` CPU 利用率与进程 RSS 峰值；加载全程无 OOM/长阻塞，50ms `mdl_check_loop` 与 HTTP `/health` 探针保持正常响应无饿死 |

---

## 7. 切片收口计划（CLAUDE.md 规则 15，#609 Q3）

规则 15 要求：(1) 全项目同时在途（open）的块不超过 **15** 个；(2) 每条纵向切片以一次收口结束——切片触及的每个块，要么完成关闭（进 `blocks_done.tsv`），要么将其剩余函数明确指派给后续命名切片；(3) 进度仅计入严格模式下新栈执行且结果等于 Go 的语句。

### 7.1 当前全局在途块盘点与治理说明

经检查 `tidb-rs-tracker/data/block_parts.tsv` 与 `blocks_done.tsv`（2026-12-01）：当前已完成关闭 29 个块，但历史遗留在途块共有 **41** 个（主要来自 VS1 触及的 30 个块及后续零散块，尚未按 2026-12-01 新确立的规则 15 做存量收口）。

可复现核对命令（在 `tidb-rs-tracker` 仓库根目录执行，从 `block_parts.tsv` 登记的所有拆分/在途块集合扣除 `blocks_done.tsv` 已关闭块集合）：

```bash
python3 -c '
import csv
done = {r["block"] for r in csv.DictReader(open("data/blocks_done.tsv"), delimiter="\t")}
opened = {r["block"] for r in csv.DictReader(open("data/block_parts.tsv"), delimiter="\t")}
open_blocks = sorted(opened - done)
print(f"done={len(done)}, block_parts={len(opened)}, done_in_parts={sorted(opened & done)}, open={len(open_blocks)}")
print("open_blocks:", " ".join(open_blocks))
'
# 输出：done=29, block_parts=43, done_in_parts=['D07.1', 'D10.4'], open=41
```

注：41 个在途块为 `D00.3`、`D01.10`、`D03.1`、`D05.3`、`D05.4`、`D06.2`、`D06.3`、`D06.4`、`D06.5`、`D07.2`、`D07.3`、`D08.11`、`D09.0`、`D09.1`、`D09.11`、`D09.13`、`D09.14`、`D09.2`、`D09.3`、`D09.4`、`D09.7`、`D09.8`、`D10.1`、`D10.10`、`D10.2`、`D10.3`、`D10.5`、`D10.6`、`D10.8`、`D10.9`、`D11.1`、`D12.0`、`D12.1`、`D12.12`、`D12.2`、`D12.3`、`D12.4`、`D12.5`、`D12.7`、`D13.1`、`D13.3`（`block_parts.tsv` 中共有 43 个块，其中 `D07.1` 与 `D10.4` 已进入 `blocks_done.tsv`）。

为防止 VS2 扩大在途面并履行规则 15：
- 本切片仅新打开 **3** 个块（`D09.9`、`D11.2`、`D09.16`），其余触及块均为已在途块（或已关闭块的 P1 移交项 `D00.1`/`D08.12`）；
- 本切片收口（VS2-11）时**正式关闭 4 个块**（`D08.11`、`D06.5`、`D11.1` 及本次新开即关的 `D11.2`，实现净减少 `-1`：`+3 − 4 = −1`，且 `D09.9`/`D09.16` 剩余部分指派给 `VS-Join`/`VS-SetOp-CTE`/`VS-Explain-Misc`）；
- 因为全局起点为 `41 > 15`、在 VS2 收口前仍会短暂高于规则 15 上限（且新开 3 块需项目所有者豁免或前置清理），具体执行方案见 **§9.1 需要负责人决定**（结合 `#612` 已有维护者计划对 `D10.10`、`D12.3`、`D09.1`、`D09.11`、`D09.8`、`D09.4`、`D09.7` 等存量块作收口审计）。

### 7.2 后续命名切片表（用于承接本切片未完函数）

| 命名切片 | 范围 |
|---|---|
| `VS-Join` | 多表连接（HashJoin / IndexJoin / MergeJoin、join 构建与重排、D09.9 第 2 部分） |
| `VS-Subquery` | 子查询与去关联（Apply / SemiJoin / 相关聚合 D09.4 第 D 部分） |
| `VS-Rollup-Window` | `GROUP BY ... WITH ROLLUP`（D09.4 第 C 部分 / `LogicalExpand`）与窗口函数物理执行（D12.9） |
| `VS-SetOp-CTE` | `UNION` / `INTERSECT` / `EXCEPT` 与 CTE（D09.5、D09.9 第 3 部分、D12.10） |
| `VS-IndexMerge-Part` | 分区裁剪（D09.12）与 IndexMerge（D10.7、D12.11） |
| `VS-Spill` | 落盘容器（D01.10）、HashAgg 并行落盘（D12.3 第 C 部分）与聚合函数序列化（D12.4） |
| `VS-StaleRead` | 历史读与过期读（`AS OF TIMESTAMP`、`tidb_snapshot`、`tidb_read_staleness`，D05.4 `staleread`） |
| `VS-Explain-Misc` | `EXPLAIN ANALYZE`（#561）、`SHOW`/`SET`/`TRACE`（D09.16/D12.12）、杂项函数（D08.9）、optimizer trace（D10.6）与 `plan` 编码/克隆 |
| `VS-InfoSchema-MemTable` | `information_schema` / `performance_schema` 内存表（D06.6、D12.13、`StatsTableRowCache`） |
| `VS-NonPrepCache` | 非预处理语句计划缓存（D13.1 `plan_cache_param.go`、`NonPreparedPlanCacheableWithCtx`） |

### 7.3 VS2 触及的每个块的收口去向（VS2-11 逐块核销）

| 块 | VS2 结束时状态 | 核销 / 剩余函数去向 |
|---|---|---|
| **D00.1** | 保持 **DONE** | P1-1 的 10 个 `UsedStatsInfo` 函数在 VS2-05 移植并从 tracker 豁免表核销 |
| **D08.11** | **关闭 → DONE** | 63/69 移植（补齐 `ExplainAggFunc`）+ 6 个 `EXC.B` 豁免，写入 `blocks_done.tsv` |
| **D08.12** | 保持 **DONE** | P1-1 的 `pkg/expression/explain.go` 全部 20 个函数（原 3 + VS2-07 17）移植并从豁免表核销 |
| **D06.5** | **关闭 → DONE** | 第 1–3 部分 + 第 2a–2g 全部 144 个目标函数 + 8 个 stats 循环函数（VS2-06b）= 152/363 完成，其余 211 个为 `X` / `DEF.MPP` / `D13.2` / `D14.2` / `N11 D10` / `D12.12`（已在 D06.5 spec §1.2 精确分类），写入 `blocks_done.tsv` |
| **D11.1** | **关闭 → DONE** | 第 1 部分（85）+ VS2-05（62）= 147/317 完成；剩余 170 个经逐文件核对：`builder.go`(9)、`builder_ext_stats.go`(3)、`analyze*.go`(10)、`row_sampler.go`(25)、`sample.go`(10)、`cmsketch`/`fmsketch`/`histogram` 的构造/写入/采样/合并全局统计方法（约 105）均属 ANALYZE 收集写路径（委托 Go TiDB，改归 `X`）；`debugtrace.go`(7) 归 `VS-Explain-Misc`；`estimate.go::calculateEstimateNDV`(1) 随 `VS-Join` 或确认无调用归 `X`；只读结构 100% 闭合，写入 `blocks_done.tsv` |
| **D11.2** | **关闭 → DONE** | VS2-06a/06b 完成 189 个函数（含从 `X` 改归的 26 个 `storage/read.go` / `stats_read_writer.go` 读函数）+ 原位升级 `getStatsTable`（1）；剩余 43 个：`stats_table_row_cache.go`(8) → `VS-InfoSchema-MemTable`；`auto_analyze_proc_id_generator.go`(11) + `FlushStats`(1) + test helpers(5) + 内部 SQL 池封装 `pool.go`/`util.go`(18，由只读 `StatsStorageReader` 替代) → `X` / `L2` 豁免；只读统计加载 100% 闭合，写入 `blocks_done.tsv` |
| **D09.4** | 在途（已核销剩余去向） | 第 A/B 部分与 `LogicalAggregation.ExplainInfo` 已完成；第 C 部分（ROLLUP/`LogicalExpand` 15 + P1-1 29）→ `VS-Rollup-Window`；第 D 部分（相关聚合 10）→ `VS-Subquery`；7 个 cascades → `EXC.B` |
| **D09.9** | 在途（已核销剩余去向） | 第 1 部分 28/50 完成；第 2 部分（join 17）→ `VS-Join`；第 3 部分（UNION 5）→ `VS-SetOp-CTE` |
| **D09.0** | 在途（已核销剩余去向） | 剩余物理算子 `Init` 与预处理分支按算子分派至 `VS-Join`、`VS-Subquery`、`VS-Rollup-Window`、`VS-SetOp-CTE`、`VS-IndexMerge-Part`、`VS-Explain-Misc`（写路径 DML `Init` 归 `X`） |
| **D09.13** | 在途（已核销剩余去向） | `BuildKeySolver`、`InjectProjBelowAgg`、`rule_collect_plan_stats` 已完成；剩余 `funcdep` / 生成列替换 / `GcSubstituter` / `fine_grained_shuffle` → `VS-Join` / `VS-Explain-Misc` / `DEF.MPP` |
| **D09.14** | 在途（已核销剩余去向） | `DataSource`/`LogicalSelection` 的 `BuildKeyInfo` 已完成；剩余 `LogicalCTE`/`LogicalUnionAll`/`LogicalMaxOneRow`/`LogicalMemTable` 与 `ExtractFD` → `VS-SetOp-CTE`、`VS-Subquery`、`VS-InfoSchema-MemTable`、`VS-Explain-Misc` |
| **D09.16** | 在途（已核销剩余去向） | `buildExplain`（非 ANALYZE）与 `buildSimple`（事务/KILL）完成；剩余 `SHOW`/`SET`/`BINDING`/`EXPLAIN FOR CONNECTION`/`DO` → `VS-Explain-Misc` |
| **D10.1** | 在途（已核销剩余去向） | 物理聚合与 `Explain` 完成；剩余 Join/Apply/UnionAll/Expand/Window/CTE/IndexMerge/MPP → 对应命名切片与 `DEF.MPP` |
| **D10.2** | 在途（已核销剩余去向） | 真实统计读取接线完成；剩余 IndexMerge/Join/CTE/MemTable 路径 → `VS-IndexMerge-Part`、`VS-Join`、`VS-SetOp-CTE`、`VS-InfoSchema-MemTable` |
| **D10.3** | 在途（已核销剩余去向） | 聚合枚举完成；剩余 Join/Window/Apply/UnionAll/MPP → `VS-Join`、`VS-Rollup-Window`、`VS-Subquery`、`VS-SetOp-CTE`、`DEF.MPP` |
| **D10.5** | 在途（已核销剩余去向） | 聚合代价完成；剩余 Join 代价（`plan_cost_ver2.go` 4 个）→ `VS-Join`；`plan_cost_detail.go`（v1 明细）→ `EXC.B5` |
| **D10.6** | 在途（已核销剩余去向） | 真实统计估算第 2 部分完成；剩余 `EstimateFullJoinRowCount` & `LogicalJoin`/`LogicalApply` `DeriveStats` → `VS-Join`/`VS-Subquery`；`LogicalCTE`/`UnionAll`/`MemTable`/`Show` `DeriveStats` → 对应切片；debug/CE trace（7）→ `VS-Explain-Misc` |
| **D10.9** | 在途（已核销剩余去向） | 聚合后处理与 VS1+VS2 `EXPLAIN` 完成；剩余 Join/Window/Expand/CTE/IndexMerge 的 `ResolveIndices`/`ToPB`/`ExplainInfo`/`CloneForPlanCache` → 对应切片；`encode.go`/`pb_to_plan.go` → `VS-Explain-Misc` |
| **D12.0** | 在途（已核销剩余去向） | 聚合/Explain/Simple 分派完成；剩余 Join/Window/Show/Set/Trace 分派与慢日志/摘要 → 对应切片与 `D14.2` |
| **D12.3** | 在途（已核销剩余去向） | 非落盘聚合执行器 85/100 全部完成（83 + VS2-03 2）；剩余 15 个并行落盘函数 → `VS-Spill` |
| **D12.4** | 在途（零新代码，一并核销） | 非落盘聚合函数 493/663 全部完成；剩余 162 个落盘序列化函数 → `VS-Spill`，8 个内存计算函数 → `A1` 例外 |
| **D12.12** | 在途（已核销剩余去向） | `ExplainExec`（非 ANALYZE）与 `SimpleExec`（`BEGIN`/`COMMIT`/`ROLLBACK`/`KILL`/`ADMIN FLUSH PLAN_CACHE`）完成；剩余 `SHOW`/`SET`/`TRACE`/`BINDING`/`EXPLAIN ANALYZE` → `VS-Explain-Misc`（#561） |
| **D13.1** | 在途（已核销剩余去向） | 实例级计划缓存已覆盖 VS1+VS2 全部算子；`plan_cache_param.go` 与 `NonPreparedPlanCacheableWithCtx`（21）→ `VS-NonPrepCache`；`plan_cache_lru.go`（会话级缓存 16）→ `A3` 永久豁免 |
| **D05.3** | 在途（已核销剩余去向） | 只读 autocommit、预处理、显式事务与 `autocommit=0` 全部完成；剩余 `staleread` 接线 → `VS-StaleRead`；非事务 DML / advisory lock / bootstrap / 写提交重试 → `X` |
| **D05.4** | 在途（已核销剩余去向） | 4 种隔离级别只读 provider 全部完成；剩余 `staleread/`（38）→ `VS-StaleRead`；`txninfo/`（16）→ `VS-Explain-Misc`；写路径/悲观锁重试 → 永久豁免 `X` |

---

## 8. 风险与缓解

| # | 风险 | 影响 | 缓解 |
|---|---|---|---|
| 1 | **真实统计下 `estRows` 末位浮点差异（`M-FMA` / arm64 vs amd64）** | `EXPLAIN` 逐行比对在 arm64 开发机与 amd64 CI 上出现最后一位差异 | 继承 D10.6 spec §2 第 5 条纪律：对 `row_count_column.go`、`row_count_index.go`、`selectivity.go`、`histogram.go` 新增全部 `M-FMA` 位点做 `go_fma_sites.tsv` 登记并使用 `madd`/`msub`，在 `govec` 上同时校对 amd64 与 arm64 |
| 2 | **冷启动 `InitStatsLite` 与首次 `EXPLAIN` 竞态** | `ANALYZE TABLE` 刚完成时 `tidb-rs` 的 3s `loadStatsWorker` 尚未拉到新 `stats_meta`，导致首次 `EXPLAIN` 仍用旧/pseudo 统计 | 核对 Go 的 `statsLease`（默认 3s）与 `tidb_stats_load_sync_wait`（默认 100ms）同步加载语义；在 e2e 脚本中比照 Go 等待 `stats_meta` 刷新（或经 status/等待一个 lease 周期）后再比较 `EXPLAIN`，并专门测试"冷表首次查询触发同步加载"场景 |
| 3 | **并行 `HashAgg` 在小范围 `DISTINCT` 上的性能开销** | sysbench `distinct_ranges` 仅扫描约 100 行，若 5/5 并行 worker 每次 `EXECUTE` 创建过多 tokio task 与通道，延迟与每查询 CPU 可能劣于 Go | VS2-03/VS2-10 先按 Go 默认并发度（5/5）实测 `distinct_range` 延迟、每查询 CPU 与火焰图；若成为瓶颈，核对 Go 在小输入/单线程阈值及 `ExecPool` 调度开销，不私自改变 Go 并发语义；若需重构 HashAgg 内存结构则衔接 `N6` 试点 |
| 4 | **显式事务内状态同步、预处理事务与混合语句边界** | `BEGIN`（含预处理 `BEGIN`）之后若会话被路由回 PoC 会读错 TSO 或丢 MDL；默认悲观模式下 `SimpleExec` 被 `adapter.rs` 拦阻或活跃事务内 `is_idle` 拦截 `PREPARE`/`EXECUTE` | VS2-09 严格执行"新栈显式事务内禁止回退 PoC"不变量，打通 `COM_STMT_PREPARE`/`EXECUTE` 之 `Simple`、`adapter.rs` 非 DML 悲观放行与事务期 `StartTsGuard`，并在 `router/tests.rs` 覆盖文本与预处理 `BEGIN` → 多条 SELECT → `COMMIT`/`ROLLBACK`、`BEGIN` → 写语句 1792、`BEGIN` → 未支持语句 1235、事务中 `COM_STMT_CLOSE`、`autocommit=0` 延迟激活全部场景 |
| 5 | **2 线程 `ControlRuntime` 加载万表级统计时的控制面饥饿或内存开销** | 10,000+ 表下若全量扫 `stats_meta` 或无节制并发扫桶，可能拖慢 50ms MDL 检查循环、HTTP `/health` 或导致内存飙升（`#612` C5 痛点） | §4.3 强制要求 `idx_ver` 增量索引扫描、单快照分页流式解码、有界并发控制并在 §6.2 第 5 项直接做 10,000 表容量与延迟压测 |
| 6 | **规则 15 在途块存量超限（当前 41 > 15）与 VS2 新开 3 块** | 当前在途 41 块已超 15 块上限，VS2 仍需新开 `D09.9`、`D11.2`、`D09.16` | 已在 **§9.1** 向项目所有者正式提交例外与前置清理两选一决策，并在 §7.1 给出可复现统计口径 |

---

## 9. 决定（按宪章第九条拆分）

### 9.1 负责人决定（已批复）

1. **规则 15 在途块上限（15 块）与存量超限（41 > 15）期间 VS2 新开 3 块的授权方式（`CLAUDE.md` 规则 15 / 宪章第九条 1）**：
   - **批复结论（2026-12-01 13:38Z，项目负责人 `@zhigang-du`，决策卡 `e9f6510c`）**：**批准选项 A**——授予 VS2 临时规则 15 例外，允许在存量 41 块尚未清完的前提下新开 `D09.9`、`D11.2`、`D09.16` 3 个块（终态净 `-1`），同时由维护者并行执行存量块收口审计，在 **C4** 前将全局在途总数压回 **≤ 15**。
   - **现状背景**：按 §7.1 可复现统计，tracker 当前已有 **41** 个存量在途块（历史 VS1 及后续块尚未按规则 15 清零），已超过 15 块上限；而 VS2 过程中需新打开 **`D09.9`、`D11.2`、`D09.16`** 共 3 个块，最终在 VS2-11 关闭 `D08.11`、`D06.5`、`D11.1`、`D11.2` 4 个块实现净减 1 块（`+3 − 4 = −1` → 40 块）。即使终态净 `-1`，开工与推进期间全局在途总数仍远超负责人设定的 15 块上限，故由项目所有者拍板放行路径：
   - **选项 A（已采纳）**：授予 VS2 临时规则 15 例外——允许在存量 41 块尚未清完的前提下按本切片启动，新开 `D09.9`、`D11.2`、`D09.16` 3 块（其中 `D11.2` 在 VS2-06 开工并于 VS2-11 立即关闭，`D09.9` 与 `D09.16` 剩余部分指派给 §7.2 命名后续切片），确保 VS2 结束时净 `-1`；同时由维护者按 `#612` 已排期的独立收口审计（优先关闭 `D10.10`、`D12.3`、`D09.1`、`D09.11`、`D09.8`、`D09.4`、`D09.7` 等只差归档/少量尾项的存量块）并行在 C4 前将全局在途总数压回 **≤ 15**。
   - **选项 B（未采纳）**：先严格执行 15 块硬上限再启动 VS2——在 `VS2-01` 之前插入前置清理任务 **`VS2-00`（存量在途块收口）**，先行将全局在途块从 41 压降至 **≤ 12**（为新开 3 块留出 ≤ 15 的安全余量），然后再开工 `VS2-01`。

*(技术实现层面无需要负责人裁决的事项：本切片全部严格按 Go v8.5.8 行为移植，不引入新的用户可见差异、未确认例外 spec 或 ROADMAP 方向变更。)*

### 9.2 维护者已定

按宪章第九条 2，以下按 Go 默认行为落地的决定、工程拆分、内部承载与验证安排由维护者（协调人与评审人）决定，不单独请示负责人：

1. **统计信息 v1 读取路径按 Go 忠实移植（不启用未定稿的 B2 例外）**：例外 B2 当前仅处于"原则同意"状态、尚未签正式 spec（按宪章第三条 3 未确认的一律按 Go 移植）。在 VS2-05/VS2-06 中同时移植 v1 与 v2 读取路径（`CMSketch`、`getIndexRowCountForStatsV1`、`EnumRangeValues` 等，增量约 350 行），与 Go v8.5.8 行为 100% 一致，零用户可见差异且不阻塞开工。
2. **统计信息缓存按 Go `MapCache` + `LFU` 移植并遵守 N13（不等待单独的 A3 统计缓存 spec）**：A3 统计缓存目前尚无正式 spec；在 VS2-06a 中按 Go 的 `MapCache` + `LFU` 结构忠实移植，同时严格遵守已确认的 N13 不可变 `Arc<Table>` 快照与写时复制规则（淘汰仅在副本上调用 `DropEvicted`），行为与 `tidb_stats_cache_mem_quota` 一致；若后续实测出现缓存锁争用或内存瓶颈，再另立 A3 实现例外优化。
3. **按 4 阶段 11 个工作项拆解（`VS2-01`–`VS2-11`）**，并将 `VS2-06` 拆为 `VS2-06a`（缓存与只读 KV 读取）和 `VS2-06b`（同步加载与规划器/Domain 接线），`VS2-04` 拆为 `VS2-04a`（`SUM`/聚合）与 `VS2-04b`（`DISTINCT`），保证每笔 PR 规模可控且支持并行推进（若 §9.1 负责人选择选项 B，则前置插入 `VS2-00`）。
4. **D11.2 采用只读 KV 直读接口倒置（`StatsStorageReader`，`L2`）**：不移植内部 SQL 会话池（`SysSessionPool`、`util/pool.go`、`util/util.go` 的 SQL 执行包装），经 `tidb-infoschema` + `tidb-tablecodec` + `ControlRuntime`（`ctrl_kv`）以"单次加载单快照 + 实时 `TableInfo` 兼容聚簇/非聚簇双布局 + `idx_ver` 增量扫"直接扫描 6 张 `mysql.stats_*` 系统表，理由与等价性/容量测试要求见 §4.3 第 1 条及 §6.2（与 D06.7/D04.1/D06.5 第 2e 部分一致）。
5. **Tracker 归类调整**：在 VS2-06a 的成对 tracker PR 中，将 `pkg/statistics/handle/storage/read.go`（22 个）和 `stats_read_writer.go` 的 4 个只读方法从 `X` 改归 `D11.2`。
6. **D12.3 `HashAggExec` 保持现有已合入结构**：VS2-03 仅补 `buildHashAgg`/`buildStreamAgg` 接线，核壳分离重构留给 #612 单列的 `N6 HashAgg 试点`。
7. **`EXPLAIN` 仅解锁非 `ANALYZE`**：`EXPLAIN ANALYZE` 仍由 #561 单独跟进；VS2-07 负责 `EXPLAIN`（含 `brief`/`row`/`verbose`/`dot`）在真实统计下与 Go 一致。
8. **新栈显式事务内禁止静默回退 PoC**：无论是 `COM_QUERY` 还是 `COM_STMT_PREPARE`/`COM_STMT_EXECUTE`，一旦处于新栈活跃事务中遇到未支持语句直接报 1235，防止 TSO 与 MDL 语义撕裂。
9. **规则 15 命名后续切片划分**：按 §7.2 的 10 个命名切片登记剩余函数，并在 VS2-11 关闭 `D08.11`、`D06.5`、`D11.1`、`D11.2` 四个块（全局 41 个存量在途块的例外部署与收口时机按 §9.1 负责人批复执行）。

---

## 10. 本文所用 ID

- `VS1`：第一条纵向切片（单表点查、范围扫描、过滤、投影、Limit、Sort/TopN）
- `VS2`：本计划，第二条纵向切片（sysbench `oltp_read_only` 全量严格模式 + 真实统计 `EXPLAIN` + 只读显式事务）
- `C2` / `C5`：项目里程碑检查点（C2 为第一条纵向切片门槛；C5 为全面替代 PoC 门槛）
- `D00.1`：上下文接口骨架（`sessionctx`、`stmtctx` 等）
- `D03.1`：连接与 MySQL 协议层（`tidb-server`）
- `D04.1`：权限检查与认证
- `D05.3`：会话执行主流程（`tidb-session`）
- `D05.4`：事务上下文（`tidb-sessiontxn`）
- `D06.5`：schema 同步与 domain（`tidb-domain`）
- `D06.6`：infoschema 内存表定义
- `D06.7`：系统表缓存与加载（`tidb-systable`）
- `D07.1`：store driver（snapshot 与 MVCC 读）
- `D08.9`：控制流、信息与杂项函数（含 `IF`/`IFNULL`）
- `D08.11`：聚合与窗口函数描述（`expression/aggregation`）
- `D08.12`：表达式工具（含 `expression/explain.go`）
- `D09.0`：planbuilder 骨架与初始化（`initialize.go`）
- `D09.3`：join 构建与逻辑 join 算子
- `D09.4`：聚合、窗口与 `ONLY_FULL_GROUP_BY` 构建及逻辑算子
- `D09.5`：集合运算、CTE 与 Expand
- `D09.9`：聚合逻辑优化规则（消除、skew、max/min、下推）
- `D09.12`：动态分区裁剪
- `D09.13`：优化器驱动与规则框架（含 `BuildKeySolver`、`InjectProjBelowAgg`、`rule_collect_plan_stats`）
- `D09.14`：逻辑算子公共部分
- `D09.16`：SHOW / EXPLAIN / SIMPLE / SET 等语句计划构建
- `D10.1`：物理算子定义、task 与 `Explain` 计划
- `D10.2`：`FindBestTask` 与访问路径
- `D10.3`：物理实现枚举（`ExhaustPhysicalPlans`）
- `D10.5`：代价模型 v2
- `D10.6`：基数估算（`planner/cardinality`）
- `D10.7`：IndexMerge 路径
- `D10.9`：后处理（`ResolveIndices`、`ToPB`、`ExplainInfo`、`CloneForPlanCache`）
- `D11.1`：统计数据结构（直方图、TopN、CMSketch、FMSketch、表统计）
- `D11.2`：统计信息加载、缓存与同步加载
- `D12.0`：执行器框架与 `executorBuilder` 分派
- `D12.1`：读取类执行器（PointGet、TableReader、IndexReader、IndexLookUp）
- `D12.3`：聚合执行器框架（`StreamAggExec`、`HashAggExec`）
- `D12.4`：聚合函数实现（`aggfuncs`）
- `D12.9`：窗口执行器
- `D12.10`：apply、CTE、shuffle、expand 执行器
- `D12.11`：IndexMerge 读取执行器
- `D12.12`：只读非查询执行器（`ExplainExec`、`SimpleExec`、`ShowExec`、`SetExecutor` 等）
- `D12.13`：infoschema 内存表读取执行器
- `D13.1`：计划缓存（Plan Cache）
- `D13.2`：SQL binding
- `D14.2`：慢日志、语句摘要、Top SQL、trace
- `D01.10`：落盘容器与磁盘 chunk
- `N0`：crate 分层与依赖方向规范（`layers.toml`）
- `N6`：哈希聚合/连接/排序数据结构优化例外
- `N11`：集群成员身份、schema 同步、MDL 与读时间戳规范（`D8` 为只读显式事务与 1792，`D10` 为 replica read）
- `N13`：长期共享元数据不可变 `Arc` 与写时复制规范
- `A1`：统一内存模型例外
- `A3`：缓存例外（实例级计划缓存、统计信息缓存等）
- `B1` / `B2` / `B5` / `EXC.B`：废弃或非默认路径例外（静态分区裁剪 / v1 统计信息 / 代价模型 v1 / cascades 优化器）
- `D1` / `DEF.MPP`：推迟项（TiFlash / MPP）
- `X`：不移植项（写路径、DDL、ANALYZE 等委托给 Go TiDB）
- `L1` / `L2` / `L3`：来源标注等级（L1 逐行忠实移植；L2 语义等价的结构/承载改写；L3 经 ADR 批准的同源替换，如 `client-rust` 替代 `client-go`）
- `M-FMA`：`docs/porting/mappings.md` 浮点乘加融合映射规则
- `PoC`：原型实现（`crates/poc/*`）
