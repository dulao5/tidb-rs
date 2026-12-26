# D12.13 `INFORMATION_SCHEMA` 读路径补充 spec：`runtime-local-diag`

状态：**已完成**（`#1208` 审阅通过并合入，`RL1`–`RL6` 全部合入：`#1209`+`tracker#311`、`#1210`+`tracker#312`、`#1214`+`tracker#313`、`#1212`+`tracker#315`、`#1213`+`tracker#314`+`R96` `#1215`、`#1211`+`tracker#316`+`R97` `#1216`；17 个已移植函数 + 1 `go-exception: X` `setDataFromIndexUsage` = 18/18 收敛，11 个 PD/TiKV/跨节点函数转入 `cluster-storage-diag`，10 个 v2 持久化函数拆出为 `stmtsummary-v2`）。承接 [spec.md](spec.md)（首期核心 8 表 `IS1`–`IS4`）与 [static-meta-spec.md](static-meta-spec.md)（二期静态/元数据/权限 18 表 `SM1`–`SM4`，已全数合入）以及 `tidb-rs-tracker` `data/block_parts.tsv` 中 `D12.13` 切片 `runtime-local-diag`（原登记 **39 个 Go 函数**：`pkg/executor/infoschema_reader.go` 23 个 + `pkg/executor/stmtsummary.go` 15 个 + `pkg/store/driver/tikv_driver.go` 1 个）。

---

## 1. 范围审计、数据源边界划分与 `integrationtest` 解锁统计

### 1.1 全部 39 个 Go 函数的逐一归类（严格本机边界）

遵循「本切片仅覆盖**纯本机数据源**（本节点内存状态 / `SessionManager` / 内存追踪器 / 本机 `statements_summary` v1 / 直读 TiKV 快照），凡涉及 **PD RPC、TiKV 全 Store RPC 或跨 TiDB 节点 Coprocessor RPC** 一律划归 `cluster-storage-diag`」的硬边界，并结合 Go TiDB v8.5.8 源码（pinned `8b857efa`）与 `tests/integrationtest/t/` 全量扫描（沿用 `spec.md §1.2` 口径，既有基线 **413 / 526 = 78.5%**）对全部 39 个函数逐一归类：

| 归类 | 函数数 | 涉及函数 / 表 | 真实 Go v8.5.8 数据源 | 处置与记账 |
|---|---:|---|---|---|
| **本期交付（`RL1`–`RL6`）** | **17** | `PROCESSLIST`、`MEMORY_USAGE`、`MEMORY_USAGE_OPS_HISTORY`、`CLIENT_ERRORS_SUMMARY_{GLOBAL,BY_USER,BY_HOST}`、`STATEMENTS_SUMMARY_EVICTED`（+ `stmtsummary.go` v1 其余 4 函数）、`TIDB_TRX`、`TRX_SUMMARY`、`DEADLOCKS`、`DDL_JOBS`、`RUNAWAY_WATCHES` | 纯本机内存状态（`SessionManager`、`crates/memory`、`server_memory_limit`、`errno`、`stmtsummary` v1、`txninfo.Recorder`、`deadlockhistory`）或纯只读 TiKV 新鲜 TSO 快照（`mysql.tidb_ddl_job` + `mDDLJobHistoryKey`、`mysql.tidb_runaway_watch`）；**零 PD RPC、零跨节点 RPC、零内部 SQL** | 分 6 个 ≤ ~900 行切片 PR 交付；`t/` 覆盖 18 条、**实测净解锁 +13 条**（`413 -> 426 / 526 = 81.0%`，其余 5 条受非 D12.13 特性阻断，见 §1.2） |
| **待决策（`TIDB_INDEX_USAGE`）** | **1** | `memtableRetriever.setDataFromIndexUsage`（`infoschema_reader.go:3983`） | 本机 `InfoSchema` + `dom.StatsHandle().GetIndexUsage(tbl.ID, idx.ID)`（`pkg/statistics/handle/usage/indexusage` 18 函数在 `func_blocks.tsv` 标为 **`X`** 永久不移植；`crates/executor/src/internal/exec/indexusage.rs:5` 已据此跳过采集） | 见 §5.2：推荐方案 A 保持 `open()` 前 `blocked-by:X` + `// go-exception: X`（零静默假 0）；备选方案 B 需负责人批准 ruling 后可选增 `RL7`（净解锁 **+16** 条） |
| **划归 `cluster-storage-diag`** | **11** | ① `DATA_LOCK_WAITS`（2）：`dataLockWaitsTableRetriever.retrieve`（`L3127`）+ `tikvStore.GetLockWaits`（`tikv_driver.go:391`）<br>② 5 个 `CLUSTER_*` 函数（5）：`setDataForClusterProcessList`（`L1888`）、`setDataForClusterMemoryUsage`（`L2966`）、`setDataForClusterMemoryUsageOpsHistory`（`L2987`）、`setDataForClusterTrxSummary`（`L2923`）、`setDataFromClusterIndexUsage`（`L4036`）<br>③ `ANALYZE_STATUS`（4）：`setDataForAnalyzeStatus`（`L2682`）、`dataForAnalyzeStatusHelper`（`L2522`）、`calRemainInfoForAnalyzeStatus`（`L2658`）、`getRemainDurationForAnalyzeStatusHelper`（`L2613`） | ① `GetLockWaits` 向 region cache 中**全部 TiKV Store** 广播 `CmdLockWaitInfo` RPC，且 `SQL_DIGEST_TEXT` 走 `RetrieveGlobal` 跨节点查 `CLUSTER_STATEMENTS_SUMMARY*`<br>② Go 中 5 张 `CLUSTER_*` 表为 `table.ClusterTable`（`pkg/infoschema/cluster.go:60-72`），规划为 `kv.TiDB` `PhysicalTableReader` -> `buildTiDBMemCopTasks` -> **`infosync.GetAllServerInfo`（PD/etcd）+ 跨节点 `CmdCop` RPC**（`pkg/store/copr/coprocessor.go:597-620`），无跨节点分发即无法多节点对齐<br>③ `getRemainDurationForAnalyzeStatusHelper` 对运行中任务调用 **`pdhelper.GlobalPDHelper.GetApproximateTableCountFromStorage`（PD RPC `GetPDRegionStats`）** 及内部 SQL `SELECT COUNT(*)` 回退（且 `t/` 语句数为 0） | 收口 PR 中转入 `cluster-storage-diag`（`76 -> 87` 函数），维持 `open()` 前 `blocked-by:D06.6`/`D10.11` |
| **拆出为 `stmtsummary-v2`** | **10** | `stmtSummaryRetrieverV2.{retrieve,close,getRuntimeStats,ensureRowsReader,initEvictedRowsReader,initSummaryRowsReader}`（`stmtsummary.go:184-274`）+ `newRowsReader` / `rowsReader.{pull,close}`（`L290-342`）+ `buildTimeRanges`（`L399-408`，返回 `[]*stmtsummaryv2.StmtTimeRange`，仅在 `L59` v2 分支调用） | `stmtsummaryv2.GlobalStmtSummary` + `NewHistoryReader`（读取 `tidb-statements.log` 持久化文件），强依赖 `pkg/util/stmtsummary/v2`（**`D14.2` 共 125 个函数**，`specs/D14.2-stmtsummary/spec.md §3.7` 已明示延后至 `D14.2` S-5，`tidb_stmt_summary_enable_persistent` 默认 `OFF`） | **按 Rule 15 不标 `deferred`**：开启 `tidb_stmt_summary_enable_persistent=ON` 时在 `open()` 前返回 `blocked-by:D14.2`；收口 PR 中拆出为 `D12.13` 独立计划切片 `stmtsummary-v2`（10 函数，等待 `D14.2` S-5） |

**总计校验**：`17 + 1 + 11 + 10 = 39 / 39`，无遗漏、无重复。

### 1.2 `tests/integrationtest/t/` 逐表只读语句与实际净解锁统计（246 个 `.test` 文件复算）

按 `spec.md §1.2` 口径扫描（`SELECT`/`EXPLAIN`/`DESC`/`TABLE`/`WITH`，排除 `SHOW`/`SET`/`PREPARE`，复算基线精确匹配 **413 / 526**），并逐条核查了同语句中的非 D12.13 阻断点：

| 表名 | 所属切片 | `t/` 总语句 | 实际净解锁 | 受其他未移植特性阻断的语句（精确 `file:line`） |
|---|---|---:|---:|---|
| `PROCESSLIST` | `RL1` | 5 | **+1** | 4 条仍被非 D12.13 特性阻断：`ddl/resource_group.test:11,14`（`/*+ resource_group(rg1) */` 命中 `crates/planner/src/optimize.rs:316-323` `blocked-by:D15.2`）；`planner/cascades/integration.test:241,242`（前序 `L240` `SET tidb_enable_cascades_planner=1` 命中 `optimize.rs:828-830` `blocked-by:D09.17`）。仅 `resource_group.test:12` 实际净解锁 |
| `MEMORY_USAGE` / `MEMORY_USAGE_OPS_HISTORY` | `RL1` | 0 | +0 | — |
| `CLIENT_ERRORS_SUMMARY_{GLOBAL,BY_USER,BY_HOST}` | `RL1` | 0 | +0 | — |
| `STATEMENTS_SUMMARY_EVICTED` | `RL2` | 0 | +0 | —（`STATEMENTS_SUMMARY` 20 + `_HISTORY` 2 已计入基线 413） |
| `TIDB_TRX` / `TRX_SUMMARY` | `RL3` | 0 | +0 | — |
| `DEADLOCKS` | `RL4` | 2 | **+2** | `infoschema/tables.test:160,162` 全部净解锁 |
| `DDL_JOBS` | `RL5` | 11 | **+10** | 1 条仍被非 D12.13 特性阻断：`executor/stale_txn.test:4`（`AS OF TIMESTAMP NOW()` 命中 `crates/planner/src/core/preprocess.rs:780-783` `blocked-by:D05.4 staleread`）。其余 10 条（`executor/infoschema_reader.test` 7、`ddl/partition.test` 2、`infoschema/infoschema.test:13` 1）净解锁（另 `infoschema.test:9` `SHOW CREATE TABLE` 也同步解锁，不计入 526 只读口径） |
| `RUNAWAY_WATCHES` | `RL6` | 0 | +0 | — |
| `TIDB_INDEX_USAGE`（待决策 §5.2） | 可选 `RL7` / `X` | 16 | *0（方案 A）/ +16（方案 B）* | `infoschema/infoschema.test:172-203`（15 SELECT + 1 EXPLAIN，均仅投影 `TABLE_SCHEMA, TABLE_NAME, INDEX_NAME`） |
| 划归 `cluster-storage-diag` 的全部表 | `cluster-storage-diag` | 0 | +0 | — |
| **合计（`RL1`–`RL6`）** | — | **18** | **+13** | 累计 **426 / 526 = 81.0%**（若采纳 `TIDB_INDEX_USAGE` 方案 B 则 **442 / 526 = 84.0%**） |

### 1.3 Tracker 冻结、跨块 `converge.py` 记账与零 `crates/poc` 约束

- **Tracker 冻结约束**：在负责人确认前，**不在 `data/block_parts.tsv` 中为 `D06.6`、`D10.11`、`D11.2` 登记新 part**；tracker 切片记账与 `D12.13` `converge.py` 验收统一归口在 `D12.13` `runtime-local-diag`。
- **跨块辅助函数归属与 `converge.py` 方式**：本期按模块边界会顺带移植少量支撑辅助函数，归属既有开放块而非混入 `D12.13` 文件，各自落盘于所属 crate 的对应文件并按各自块跑 `converge.py`（保证 `0 extra, 0 dup`；不新开任何未在途块）：
  - `D00.3`（ON-DEMAND）：`ProcessInfo.ToRow` / `ToRowForShow`（`crates/sessionctx/src/session_mgr.rs`）、`pkg/util/deadlockhistory`（`crates/executor/src/deadlock_history.rs`）、`pkg/util/keydecoder`（`crates/executor/src/keydecoder.rs`）；
  - `D05.4`：`pkg/session/txninfo/summary.go`（`crates/session/src/txn_summary.rs`）；
  - `D06.2`：`pkg/meta/meta.go::{ExtractSchemaAndTableNameFromJob,IsJobMatch,GetLastHistoryDDLJobsIteratorWithFilter,HLastJobIterator.GetLastJobs}`（`crates/infoschema/src/meta/mod.rs`）；
  - `D12.12`：`pkg/executor/show_ddl_jobs.go::{DDLJobRetriever.initial,appendJobToChunk,getSchemaName,getTableName,ts2Time}`（`crates/executor/src/show_ddl_jobs.rs`）；
  - `D14.2`：`pkg/util/stmtsummary/evicted.go::{ToEvictedCountDatum,toEvictedCountDatum}`（`crates/observe/src/stmtsummary/evicted.rs`）。
  - `D12.13` `runtime-local-diag` 本身仅在 `crates/executor/src/{infoschema_reader,memtable_reader,stmtsummary}.rs` 校验，确保 `converge.py --block D12.13 --part ... --item runtime-local-diag` 干净输出 `converge: OK`（17/17 + 1 `go-exception: X`）。
- **Rule 13（`crates/poc/` 冻结）**：严禁向 `crates/poc/` 添加新功能；`RL3` 的 `TIDB_TRX` 实时快照通过 `tidb_session::Session` 持有共享 `ArcSwapOption<TxnInfoSnapshot>` 槽位直接写入 `ConnControl`（与 `set_process_info_slot` 架构一致），避免在 `crates/poc/session/src/server_driver.rs` 新增功能逻辑（见 §4.4 注记）。
- **N2 架构**：`Executor::open` / `retrieve` 不持有 `&mut dyn SessionContext`，全部会话态依赖与边界检查（如 `StmtSummaryEnablePersistent` 的 `blocked("D14.2")`）均在 `ExecutorBuilder::build_mem_table`（`open()` 之前）完成，确保零 `bug_blocked_after_open`。

---

## 2. 跨会话权限过滤矩阵（与 Go TiDB v8.5.8 源码及实测 100% 对齐）

以下全部 12 张本期表及 `TIDB_INDEX_USAGE` 的权限语义均已同时核对 Go v8.5.8 源码与本地 `--store=unistore`（`u_nopriv@'%'` 零权限用户）实测：

| 表名 | 权限要求（Go `file:line`） | 无权限时行为（源码 + 实测） | 校验时机与跨会话过滤规则 |
|---|---|---|---|
| `PROCESSLIST` | `hasPriv(ctx, mysql.ProcessPriv)`（`infoschema_reader.go:1905`） | **不报错**，静默过滤 | 执行期：无 `PROCESS` 仅返回 `pi.User == loginUser.Username`（同用户名会话可见，隐藏他用户）；`pm == nil` 返回全部 |
| `TIDB_TRX` | `hasPriv(sctx, mysql.ProcessPriv)`（`infoschema_reader.go:3025`） | **不报错**，静默过滤 | 执行期：无 `PROCESS` 仅返回 `info.ProcessInfo.Username == loginUser.Username`；`pm == nil` 返回全部 |
| `CLIENT_ERRORS_SUMMARY_BY_USER` | `hasPriv(ctx, mysql.ProcessPriv)`（`infoschema_reader.go:2862`） | **不报错**，静默过滤 | 执行期：无 `PROCESS` 仅返回 `user == loginUser.Username`；`pm == nil` 返回全部 |
| `TRX_SUMMARY` | `hasPriv(ctx, mysql.ProcessPriv)`（`infoschema_reader.go:2911`） | **不报错，静默返回 0 行** | 执行期：有 `PROCESS`（或 `pm == nil`）返回本机全部事务摘要；无 `PROCESS` 返回空集 |
| `CLIENT_ERRORS_SUMMARY_GLOBAL` | `hasPriv(ctx, mysql.ProcessPriv)`（`infoschema_reader.go:2844`） | **`ERROR 1227`**（`PROCESS`） | **执行期 `retrieve()` 校验**（不放在规划期 `mem_table_retriever_privilege`，保证 `EXPLAIN` 与 `LIMIT 0` 与 Go 一致放行；`1227` 为业务权限错而非 `1235` blocked 错，不触发 Router Fallback） |
| `CLIENT_ERRORS_SUMMARY_BY_HOST` | `hasPriv(ctx, mysql.ProcessPriv)`（`infoschema_reader.go:2884`） | **`ERROR 1227`**（`PROCESS`） | 同上（执行期 `retrieve()` 校验） |
| `DEADLOCKS` | `hasPriv(sctx, mysql.ProcessPriv)`（`infoschema_reader.go:3337`） | **`ERROR 1227`**（`PROCESS`） | **执行期 `retrieve()` 校验**：`RL4` **必须移除** `crates/planner/src/core/logical_plan_builder.rs:10487-10489` 中既有规划期 `mem_table_retriever_privilege` 对 `TableDeadlocks` 的提前拦截，以消除 `EXPLAIN` / `LIMIT 0` 提前报 `1227` 的偏差 |
| `STATEMENTS_SUMMARY_EVICTED` | `checkPrivilege(sctx)` -> `hasPriv(sctx, mysql.ProcessPriv)`（`stmtsummary.go:124,385`） | **`ERROR 1227`**（`PROCESS`） | 执行期 `retrieve()` / `init_evicted_rows_reader()` 校验（`EXPLAIN` 放行） |
| `DDL_JOBS` | 逐作业校验 `checker.RequestVerification(activeRoles, strings.ToLower(schemaName), strings.ToLower(tableName), "", mysql.AllPrivMask)`（`show_ddl_jobs.go:228-230`） | **不报错**，逐行过滤 | 执行期：仅返回调用者对对应 `(schema, table)` 具备任意权限的作业（含多 schema 变更子作业） |
| `MEMORY_USAGE` | 无权限校验（`infoschema_reader.go:2936`） | 允许查询（1 行） | 本节点级内存指标，无用户过滤 |
| `MEMORY_USAGE_OPS_HISTORY` | 无权限校验（`infoschema_reader.go:2979`） | 允许查询 | 本节点最近 50 条内存触发记录，Go 原生不做用户过滤 |
| `RUNAWAY_WATCHES` | 无权限校验（`infoschema_reader.go:3818`） | 允许查询 | 全局观察规则列表，Go 原生不做用户过滤 |
| *（参考）`TIDB_INDEX_USAGE`* | 逐表校验 `mysql.AllPrivMask`（`infoschema_reader.go:4001`） | 不报错，逐表过滤 | 若采纳方案 B 需按表权限过滤 |

*SEM 注记*：上述全部表均不在 Go `sem.IsInvisibleTable`（`pkg/util/sem/sem.go:111-116`）黑名单内，且无 `CLUSTER_*` 的 `INSTANCE` 脱敏问题（`CLUSTER_*` 已划归 `cluster-storage-diag`）。

---

## 3. `RUNAWAY_WATCHES` 专项设计分析（Rule 15 与数据源选型）

`INFORMATION_SCHEMA.RUNAWAY_WATCHES`（`setDataFromRunawayWatches`，`infoschema_reader.go:3818-3846`，9 列，ID `+89`，无提取器，无权限检查）可通过 `SELECT` 直接到达，按 **Rule 15 不能放入 `deferred`**。

### 3.1 Go v8.5.8 真实行为与枚举精确核对
- Go 调用 `do.RunawayManager().UpdateNewAndDoneWatch()` + `GetWatchList()`，底层持久化表为 `mysql.tidb_runaway_watch` 与 `mysql.tidb_runaway_watch_done`（`pkg/session/bootstrap.go:655-686`）：
  - `mysql.tidb_runaway_watch` 列：`id`、`resource_group_name`、`start_time`（UTC `DATETIME(6)`）、`end_time`（UTC `DATETIME(6)`，可空）、`watch`（`BIGINT`）、`watch_text`（`TEXT`）、`source`（`VARCHAR(512)`）、`action`（`BIGINT`）、`switch_group_name`（`VARCHAR(32)`）、`rule`（`VARCHAR(512)`）。
  - `RemoveRunawayWatch`（`pkg/resourcegroup/runaway/record.go:462-475`）在同一事务内既从 `mysql.tidb_runaway_watch` `DELETE` 又向 `mysql.tidb_runaway_watch_done` `INSERT`。
  - **精确字符串枚举（对照 pinned `kvproto/resource_manager.pb.go:120-158`、`record.go:123-131` 及本地 `--store=unistore` 实测；严禁复用 `crates/parser/src/model.rs:362-398` 的全大写枚举！）**：
    - `WATCH`：`0 -> "NoneWatch"`、`1 -> "Exact"`、`2 -> "Similar"`、`3 -> "Plan"`；
    - `ACTION`：`0 -> "NoneAction"`、`1 -> "DryRun"`、`2 -> "CoolDown"`（**注意大写 `D`**）、`3 -> "Kill"`、`4 -> format!("SwitchGroup({})", switch_group_name)`；
    - `START_TIME` / `END_TIME`：UTC `YYYY-MM-DD HH:MM:SS`（无小数秒，`tablecodec` 解码 `TypeDatetime` 不做时区偏移，与 Go UTC 写入一致）；仅 `end_time IS NULL` 输出 `"UNLIMITED"`，零值 `end_time`（`0000-00-00 00:00:00`）在 Go 中 `GoTime()` 失败并跳过整行，`tidb-rs` 同步跳过；
    - `RULE`：取自 `rule` 列（`QUERY WATCH ADD` 写入 `"None"`；旧表缺失 `rule`/`switch_group_name` 列时按空串回退）；
    - `mysql.tidb_runaway_watch` 表不存在时（最小化测试库）返回空结果 `Ok(Vec::new())`（对齐 `manager.go:448` 与 `crates/domain/src/user_attributes.rs:231-237`）。
- 完整 `pkg/resourcegroup/runaway` 属于 **`D15.2`（73 个函数，未移植）**，包含写入/自动熔断/异步删除循环，而只读 `tidb-rs` 节点已省略 `RunawayManager`（`crates/domain/src/domain.rs:2104`）。

### 3.2 两种方案对比

| 维度 | 方案 A（推荐）：最小只读 KV 快照子集（`L2`，纳入 `RL6`） | 方案 B：在 `logical_plan_builder.rs` 挂 `blocked-by:D15.2` |
|---|---|---|
| **实现方式** | 复用 SM4 `Domain::fetch_user_attributes` 模式，在 `crates/domain/src/runaway_watches.rs` 新增 `Domain::fetch_runaway_watches()`（~150 行）：`open_snapshot(None)` 新鲜 TSO + `TableInfo` 驱动 `tidb-tablecodec` 扫描 `mysql.tidb_runaway_watch`，过滤 `start_time < NOW_UTC` 且 `end_time IS NULL \|\| end_time > NOW_UTC`，按 `(start_time, id ASC)` 排序后按 `(resource_group_name, watch_text)` 去重（`source == "manual"` 覆写，上限 10,000 条）并格式化输出 | 在 `open()` 前返回 `blocked("D15.2", ...)`（在 `stubs.tsv` 登记 `temporary` stub，等待 73 函数的 `D15.2` 完整移植） |
| **混合集群与只读正确性** | Go TiDB 执行 `QUERY WATCH ADD/REMOVE` 立即提交到 `mysql.tidb_runaway_watch`，`tidb-rs` 零延迟、零写副作用、100% 字节级一致读取，Strict E2E 可直接端到端验真 | Strict 模式报 `1235`，Fallback 模式回退 Go TiDB |
| **与 Go 的已知边界差异** | ① Go 节点本地未 flush 的自动 watch（`ID == 0`，最多 1s 窗口）未落盘不可见（本机只读不产生自动 watch，且任何远程节点本就看不到他节点未 flush 内存）；② 不执行 `UpdateNewAndDoneWatch` 的异步 `DELETE` 过期行写副作用；③ 不受 Go `LIMIT 2048` 增量游标滞后影响；④ **去重键 `/` 碰撞（`R97` / `#1216`，`go-bug-fixed`）**：Go `QuarantineRecord.getRecordKey()`（`record.go:106-108`）将 `ResourceGroupName + "/" + WatchText` 直接拼接，而资源组名允许包含 `/`，导致 `('rg_a','b/c')` 与 `('rg_a/b','c')` 碰撞、Go 静默丢弃并从 `mysql.tidb_runaway_watch` 直接 DELETE 第二行（不写入 `tidb_runaway_watch_done`）；`tidb-rs` 使用结构化二元组键 `(resource_group_name, watch_text)` 且只读不删，混合集群里 Go 节点后台同步仍会删掉碰撞行、之后两边一致（此短暂差异不是 `tidb-rs` 的 bug）；⑤ **扫描错误处理**：Go 在 `infoschema_reader.go:3820-3823` 记录日志并吞掉 `UpdateNewAndDoneWatch` 错误后返回旧缓存，方案 A 无内存缓存，KV 扫描出错直接向查询返回错误；⑥ 超过 10,000 条上限时，Go `ttlcache` 的手动覆写先删后插移至最新槽位，`tidb-rs` 原地替换（仅在 >10k 活跃行时淘汰序可能不同） | 无差异（依赖未来 `D15.2`） |
| **切片解耦** | 独立为 `RL6`（~250–350 非测试行）；若审阅人/维护者倾向方案 B，仅将 `RL6` 改为 1 条 `blocked-by:D15.2` stub，**零影响 `RL1`–`RL5`** | 需增加 1 条 `blocked-by:D15.2` stub |

**推荐**：采用 **方案 A**（纳入独立切片 `RL6`）；请审阅人/维护者于 spec 评审时确认方案 A 还是方案 B（如审阅人认为上述边界差异需按 Art. 9 §1(a) 立项，可一键切方案 B 或登记说明）。

---

## 4. 逐切片设计与实施计划（每片严格 ≤ ~900 非测试 Rust 行）

### 4.1 跨切片公共规范（含 `CLUSTER_*` 启动防 panic 必做项）
1. **元数据与 `CLUSTER_*` 联动防 panic（关键！）**：`crates/infoschema/src/cluster.rs:37-61, 92-112` 会在初始化时自动为 `memTableToAllTiDBClusterTables` 中每一张已注册本地表向 `TABLE_NAME_TO_COLUMNS` 追加对应 `CLUSTER_*` 表，随后 `crates/infoschema/src/infoschema.rs:202-210` 对每张表调用 `table_id(...).unwrap_or_else(|| panic!(...))`。因此，**每切片在 `TABLE_ID_MAP` 注册本地表的同时，必须同步注册其 `CLUSTER_*` 表 ID**（`CLUSTER_PROCESSLIST` `+47`、`CLUSTER_MEMORY_USAGE` `+86`、`CLUSTER_MEMORY_USAGE_OPS_HISTORY` `+87`、`CLUSTER_STATEMENTS_SUMMARY_EVICTED` `+76`、`CLUSTER_TIDB_TRX` `+71`、`CLUSTER_TRX_SUMMARY` `+81`；`CLUSTER_DEADLOCKS` `+73` 已存在），同时保持全部 `CLUSTER_*` 表在 `logical_plan_builder.rs:8233-8240` 返回 `blocked("D10.11", ...)`，并同步更新 `crates/infoschema/src/memtables.rs:2172-2193` 中 `is_unported_information_schema_table` 断言。
2. **规划器提取器与 `PruneColumns`**：
   - 无提取器表（`PROCESSLIST`、`MEMORY_USAGE`、`MEMORY_USAGE_OPS_HISTORY`、`CLIENT_ERRORS_SUMMARY_*`、`STATEMENTS_SUMMARY_EVICTED`、`TIDB_TRX`、`TRX_SUMMARY`、`DEADLOCKS`、`RUNAWAY_WATCHES`）逐片加入 `logical_plan_builder.rs::build_mem_table` 的已移植无提取器白名单；
   - `DDL_JOBS` 接入新移植的 `InfoSchemaDDLExtractor`；
   - `logical_mem_table.rs::prune_columns`（`crates/planner/src/logicalop/logical_mem_table.rs:109-122` 已包含 `TableTiDBTrx` 与 `TableDeadlocks`）：核验对齐 Go `pkg/planner/core/operator/logicalop/logical_mem_table.go:79-108`（仅 `TABLES`、`TIDB_TRX`、`DATA_LOCK_WAITS`、`DEADLOCKS` 开启列裁剪，其余 10 表不裁剪）。
3. **验证门禁（每片标 Ready 前必跑）**：`scripts/converge.py`（本片 D12.13 及触及辅助块均 0 error / 0 extra / 0 dup）、7 项 `scripts/check_*.py`、`cargo fmt $(tools/first-party.sh) -- --check`、全量受影响 crate 单测 + `govec`（`arm64`+`amd64` 0 diff）、`clippy --no-deps --all-targets -- -D warnings`、`cargo check --workspace --tests`、以及本地 patched TiKV + Go TiDB v8.5.8 混合集群 Strict E2E（**EXPLAIN、Plan Digest、权限隔离与结果行 0 diff**）。

### 4.2 `RL1` — `rl-processlist-mem-errors`（4 `D12.13` 函数，6 表，~650–850 非测试行，净解锁 **+1** 条 `t/` 语句 [总覆盖 5]）

| Go 函数（`infoschema_reader.go`） | 表名（列数，本地/集群 ID `+N`） | 已有 Rust 基础设施、补齐点与已知边界 |
|---|---|---|
| `setDataForProcessList` (`L1898`) | `PROCESSLIST`（17，+33 / +47） | `SessionManager::show_process_list`（`crates/server/src/session_mgr.rs:730`）+ `ProcessInfo`（`crates/sessionctx/src/session_mgr.rs:73-244`）已就位。补齐 `ProcessInfo::to_row_for_show(full: bool)` 与 `ProcessInfo::to_row(tz)`（`pkg/util/processinfo.go:90-160`，`tz` 取自 `StmtCtx.TimeZone()` `infoschema_reader.go:1916`）：17 列精确对齐。**关键细节**：① `ROWS_AFFECTED` 与 Go 一致——`StmtCtx != nil` 时输出 `0`/实际影响行数，仅 `StmtCtx == nil`（如无 stmt 上下文的 mock/空会话）输出 `NULL`（须将 `ProcessInfo` 的 `affected_rows` 改为 `Option<u64>` 并按活跃/最近 stmt 状态填充）；② 已知局限：`update_process_cpu_time` 在 `tidb-rs` 尚无生产调用方，`TIDB_CPU` 恒为 `0`（`TIKV_CPU` 已接线；属既有 `D14.2` 采集缺口，如实记录）；③ 权限：无 `PROCESS` 过滤 `pi.user == login_user.username`。 |
| `setDataForMemoryUsage` (`L2936`) | `MEMORY_USAGE`（11，+84 / +86） | `crates/memory/src/{meminfo,memstats,tracker}.rs:62-72` 与 `crates/session/src/server_memory_limit.rs:25-31` 已具备全部原子计数。在 `crates/memory` 新增 `GLOBAL_DISK_USAGE_TRACKER`（对齐 Go `pkg/executor/select.go:95`）并将 `vars.disk_root`（`crates/executor/src/select.rs:719`）挂接至其下使 `DISK_USAGE` 真实反映落盘字节。**实测对齐细节**：`CURRENT_OPS` 在 `TriggerMemoryLimitGC \|\| IsKilling` 时为 `"shrink"` 否则 `NULL`；`SESSION_KILL_LAST` 零值输出 `NULL`（非零走本地时间 `FromGoTime`）；**`GC_LAST` 零值输出 `0001-01-01 00:00:00`（非 `NULL`！）**；注记：按既定 `N3+A1 §4.3` ruling 3，Rust 无 Go GC，故 `GC_LAST` 恒 `0001-01-01 00:00:00`、`GC_TOTAL` 恒 `0`。无权限检查。 |
| `setDataForMemoryUsageOpsHistory` (`L2979`) | `MEMORY_USAGE_OPS_HISTORY`（12，+85 / +87） | `GLOBAL_MEMORY_OPS_HISTORY_MANAGER.get_rows()`（`crates/session/src/server_memory_limit.rs:33,378-389`，50 槽环形缓冲）已就位。转换 `Datum` 时精确对齐 Go `servermemorylimit.go:217-247`：`db == ""` 映射为 `Datum::Null`，`sql_text == ""` 映射为 `""`（非 `NULL`），`TIME` 按本地时间格式化。无权限检查。 |
| `setDataForClientErrorsSummary` (`L2836`) | `CLIENT_ERRORS_SUMMARY_GLOBAL`（6，+67）<br>`CLIENT_ERRORS_SUMMARY_BY_USER`（7，+68）<br>`CLIENT_ERRORS_SUMMARY_BY_HOST`（7，+69） | `crates/base/src/errno/infoschema.rs` 已就位并在 `crates/server/src/conn.rs:2524,2630` 接线。权限：`_GLOBAL`/`_BY_HOST` 缺 `PROCESS` 在 `retrieve()` 返回 `1227`（不放规划期）；`_BY_USER` 缺 `PROCESS` 按 `user == login_user.username` 过滤。对 `MySQLErrName` 查表做安全回退；Rust 按确定性键序输出（`[M-MAPORDER]`）。注记：`FLUSH CLIENT_ERRORS_SUMMARY`（`pkg/executor/simple.go:2978`）属 `simple.rs`，不在本切片范围。 |

### 4.3 `RL2` — `rl-stmtsummary-evicted-v1`（5 `D12.13` 函数，1 表，~350–500 非测试行，净解锁 +0，彻底收敛 `stmtsummary.go` v1）

| Go 函数（`stmtsummary.go`） | 范围与对齐细节 |
|---|---|
| `dummyRetriever.retrieve` (`L76`) | 标注既有 `Retriever::Dummy` 返回空集（`skip_request == true`） |
| `checkPrivilege` (`L385`) | 调用 `has_priv(ProcessPriv)`，失败返回 `1227`（执行期，不放规划期） |
| `stmtSummaryRetriever.initEvictedRowsReader` (`L123`) | 注册 `STATEMENTS_SUMMARY_EVICTED`（3 列：`BEGIN_TIME TIMESTAMP(26)`、`END_TIME TIMESTAMP(26)`、`EVICTED_COUNT BIGINT(21) NOT NULL`，ID `+75`）及 `CLUSTER_STATEMENTS_SUMMARY_EVICTED`（ID `+76`）；加入**无提取器白名单**（Go `logical_plan_builder.go:5565` 对 evicted 表 `Extractor == nil`！）；在 `crates/observe/src/stmtsummary/evicted.rs` 补齐 `to_evicted_count_datum()`（`D14.2`，倒序遍历 `history` 产出 `TypeTimestamp(Fsp=0)` + `count`）；在 `init_evicted_rows_reader` 中先调 `check_privilege`，再通过 `adjust_columns` 投影列；移除 `evicted_table_blocked` stub（同步 `stubs.tsv` + `stub_ratchet.tsv`） |
| `stmtSummaryRetriever.close` (`L97`) & `getRuntimeStats` (`L104`) | 补齐 v1 retriever 生命周期方法与标注 |
| v2 边界守卫（`crates/executor/src/stmtsummary.rs::check_boundaries`） | 读取 `config::get_global_config().instance.stmt_summary_enable_persistent`（`crates/base/src/config/types_gen.rs:1260`），为 `true` 时在 `open()` 前返回 `blocked("D14.2", ...)`（同步登记 `stubs.tsv` + `stub_ratchet.tsv`），满足 Rule 15 且零 `bug_blocked_after_open` |

### 4.4 `RL3` — `rl-trx`（2 `D12.13` 函数，2 表，~650–850 非测试行，净解锁 +0）

| Go 函数（`infoschema_reader.go`） | 表名（列数，本地/集群 ID `+N`） | 数据源、实时快照修复与权限 |
|---|---|---|
| `tidbTrxTableRetriever.retrieve` (`L3010`) | `TIDB_TRX`（14，+70 / +71，`PruneColumns` 开启） | `LazyTxn`（`crates/session/src/txn.rs:50-67`）与 `Session::txn_info()`（`crates/session/src/session.rs:3276-3297`）**已跟踪** `all_sql_digests`、`state`（`TxnRunningState`）、`block_start_time`、`entries_count`、`related_table_ids`。本片重点修复 3 处断点：① 将 `TxnInfoSnapshot` 扩展为承载完整 `TxnInfo` 字段（消除 `state: "Normal"` 非法 ENUM 占位），并在 `crates/server/src/driver_tidb.rs:2041-2056` 改为读取 `self.session.txn_info()`；② 在 `tidb_session::Session` 增设 `set_txn_info_slot(Arc<ArcSwapOption<TxnInfoSnapshot>>)`（与既有 `set_process_info_slot` `session.rs:3232` 同构），在 `on_stmt_start` / `change_pending_to_valid` / `on_stmt_end` 实时推送快照至 `ConnControl.txn_info_snapshot`，确保并发查询可见真实 `Running`/`Idle` 状态且**不向 `crates/poc/` 添加功能逻辑**（`tidb-server-bin` 共存路径仅复连或留存既有新栈桥接）；③ `CURRENT_SQL_DIGEST_TEXT` 直接查本机 `StmtSummaryByDigestMap`（替代 Go `RetrieveLocal` 内部 SQL，零递归 SQL；注：`TIDB_DECODE_SQL_DIGESTS` 内建函数仍属 `D00.3`）。`MEM_BUFFER_BYTES` 因 `SessionVars` 未含 `MemDBFootprint`（`session_fields.rs:2356`）暂输出 `0`（如实注记）。按 `batchSize = 1024` 分批输出。权限：无 `PROCESS` 过滤 `info.user == login_user.username`。 |
| `setDataForTrxSummary` (`L2910`) | `TRX_SUMMARY`（2，+80 / +81） | 移植 `pkg/session/txninfo/summary.go`（162 行，`D05.4`）的 `TrxHistoryRecorder` 本地 LRU 摘要记录器至 `crates/session/src/txn_summary.rs`，于 `LazyTxn::change_to_invalid`（`txn.rs:355`）与 `reset_txn_info`（`txn.rs:214`）调用 `on_trx_end`，并由 `tidb-server` 配置 `config.trx_summary` 初始化容量与最小时长（注：`crates/server-bin/src/main.rs` 仅在允许初始化接线时调配置，否则沿用 `config.trx_summary` 默认值）。权限：无 `PROCESS` 时**静默返回 0 行**（不报错）。 |

### 4.5 `RL4` — `rl-deadlocks`（2 `D12.13` 函数，1 表，~650–850 非测试行，净解锁 **+2** 条 `t/` 语句）

| Go 函数（`infoschema_reader.go`） | 表名（列数，本地/集群 ID `+N`） | 数据源、异步解码与权限修复 |
|---|---|---|
| `deadlocksTableRetriever.retrieve` (`L3331`)<br>`deadlocksTableRetriever.nextIndexPair` (`L3319`) | `DEADLOCKS`（9，+72 / +73，`PruneColumns` 开启；表元数据已在 `memtables.rs:841` 注册） | ① 移植 `pkg/util/deadlockhistory/deadlock_history.go`（241 行，8 个 `D00.3` ON-DEMAND 函数）的 `GlobalDeadlockHistory` 环形缓冲与 `DeadlockRecord::to_datum` 至 `crates/executor/src/deadlock_history.rs`（说明：只读节点无悲观写锁死锁写入路径，生产为空集，支持单测/govec 注入验证）；<br>② 移植 `pkg/util/keydecoder/keydecoder.go`（`DecodeKey` + `handleType`，2 个 `D00.3` 函数）为 **`async`** 函数（因 `InfoSchemaV2::find_table_by_partition_id` `infoschema_v2.rs:2041` 为 `async`）；`DeadlocksTableRetriever` 实现异步 `MemTable` trait（不走同步 `HugeMemTable`），以 `next_index_pair` 展平 `WaitChain`（1024 行/批）；<br>③ `CURRENT_SQL_DIGEST_TEXT` 查本机 `StmtSummaryByDigestMap`（未命中输出 `NULL`；跨节点查表归 `cluster-storage-diag`）；<br>④ **权限修复**：从 `crates/planner/src/core/logical_plan_builder.rs:10487-10489`（`mem_table_retriever_privilege`）移除 `TableDeadlocks` 规划期预检，统一改为 `retrieve()` 内校验 `PROCESS`（缺则返回 `1227`），确保 `EXPLAIN` 与 `LIMIT 0` 与 Go v8.5.8 完全一致。 |

### 4.6 `RL5` — `rl-ddl-jobs`（3 `D12.13` 函数，1 表，~700–900 非测试行，净解锁 **+10** 条 `t/` 语句 [总覆盖 11]）

| Go 函数（`infoschema_reader.go`） | 表名（列数，ID `+N`） | 规划器提取器、流式快照读取与权限 |
|---|---|---|
| `DDLJobsReaderExec.Open` (`L1697`)<br>`DDLJobsReaderExec.Next` (`L1725`)<br>`DDLJobsReaderExec.Close` (`L1756`) | `DDL_JOBS`（13，+57；无 `CLUSTER_*` 表） | ① **规划器提取器（`crates/planner/src/core/memtable_infoschema_extractor.rs`）**：移植 `InfoSchemaDDLExtractor`（`colNames = [db_name, table_name, state]`，保留全部 `predicates` 供上层 `Selection` 过滤；精确对齐 Go `L77-86, 251-264, 356-380`：`table_name` 支持 `LIKE`/`REGEXP` 输出 `table_name_pattern:[...]`，`db_name`/`state` 不支持模式匹配并按 JSON 引号输出 `db_name:["foo"], state:["synced"]`）。<br>② **流式只读快照执行器（零内部 SQL、零 PD RPC）**：`build_mem_table` 捕获 `Storage`、`InfoSchema`、`PrivilegeManager`、`active_roles`、`tz` 与提取器；`Open` 以 `open_snapshot(None)` 打开新鲜 TiKV 快照（对齐 Go 新建 sysSession 事务），根据 `ex.col_predicates["state"]` 决定 `skip_running_jobs` / `skip_history_jobs`（仅 `"cancelled"`/`"synced"` 走历史，其余走运行中）：<br>&nbsp;&nbsp;- **运行中作业**：复用 `crates/domain/src/mdl.rs:168` 模式，用 `TableInfo` 驱动 `tidb-tablecodec` 扫描 `mysql.tidb_ddl_job` 并解码 `job_meta` JSON -> `tidb_model::Job`（`crates/model/src/types_gen.rs:8446` 全字段就位，按 `job_id` 升序）；<br>&nbsp;&nbsp;- **历史作业**：在 `crates/infoschema/src/meta/mod.rs:1325` 为既有 `get_last_history_ddl_jobs_iterator` 补齐 `get_last_history_ddl_jobs_iterator_with_filter`（`D06.2`，精确复现 Go `meta.go:1863-1876` `IsJobMatch` 逻辑，按 `job_id` 降序流式迭代 `mDDLJobHistoryKey`）；<br>&nbsp;&nbsp;- `Next` 按 `MaxChunkSize()` 流式输出（先 `running_jobs` 后 `history_job_iter`），移植 `DDLJobRetriever::append_job_to_chunk`（`D12.12`，`crates/executor/src/show_ddl_jobs.rs`：含 `ActionMultiSchemaChange` 父作业行在前、`<type> /* subjob */` 子作业行在后且均复制 `job.query`、`binlog_info` 表名回退、旧版作业 `schema_id`/`table_id` 回查 `InfoSchema`、`ts2Time` 时区转换）；`Close` 释放快照与缓存。<br>③ **权限**：逐作业校验 `AllPrivMask` on `(schema_name.to_lowercase(), table_name.to_lowercase())`。 |

### 4.7 `RL6` — `rl-runaway-watches`（1 `D12.13` 函数，1 表，~250–350 非测试行，净解锁 +0）

| Go 函数（`infoschema_reader.go`） | 表名（列数，ID `+N`） | 方案 A 实现要点 |
|---|---|---|
| `setDataFromRunawayWatches` (`L3818`) | `RUNAWAY_WATCHES`（9，+89；无 `CLUSTER_*` 表） | 采 §3.2 方案 A：在 `crates/domain/src/runaway_watches.rs` 实现 `Domain::fetch_runaway_watches()`（`build_mem_table` 预加载，新鲜 TSO `TableInfo` 驱动 `tidb-tablecodec` 扫描 `mysql.tidb_runaway_watch`，缺表返回空集，兼容 v1/v2 及缺 `rule`/`switch_group_name` 旧列，过滤 `start_time < NOW_UTC` 且 `end_time IS NULL \|\| end_time > NOW_UTC`，按 `(start_time, id ASC)` 排序后按 `(resource_group_name, watch_text)` 去重且 `source == "manual"` 覆写、上限 10,000 条；精确输出 `"NoneWatch"/"Exact"/"Similar"/"Plan"`、`"NoneAction"/"DryRun"/"CoolDown"/"Kill"/"SwitchGroup(...)"` 与 UTC `YYYY-MM-DD HH:MM:SS` / `"UNLIMITED"`）。`setDataFromRunawayWatches` 标 `L2`。Strict E2E 在 Go TiDB 实跑 `QUERY WATCH ADD` / `REMOVE` 并于 `tidb-rs` 校验 0 diff。（若评审定案为方案 B，则改在 `logical_plan_builder.rs` 登记 `blocked-by:D15.2` stub。） |

### 4.8 切片汇总表

| 切片 | 分支名（双仓同名） | `D12.13` 函数数 | 涵盖表 | 预计非测试 Rust 行 | `t/` 总语句 / **净解锁** |
|---|---|---:|---|---:|---:|
| **`RL1`** | `nora/d1213-rl1-processlist-mem-errors` | 4 | `PROCESSLIST`, `MEMORY_USAGE`, `MEMORY_USAGE_OPS_HISTORY`, `CLIENT_ERRORS_SUMMARY_{GLOBAL,BY_USER,BY_HOST}` | ~650–850 | 5 / **+1** |
| **`RL2`** | `nora/d1213-rl2-stmtsummary-evicted` | 5 | `STATEMENTS_SUMMARY_EVICTED` (+ `stmtsummary.go` v1 收尾与 v2 `D14.2` 守卫) | ~350–500 | 0 / +0 |
| **`RL3`** | `nora/d1213-rl3-trx` | 2 | `TIDB_TRX`, `TRX_SUMMARY` | ~650–850 | 0 / +0 |
| **`RL4`** | `nora/d1213-rl4-deadlocks` | 2 | `DEADLOCKS` (+ `deadlockhistory` + async `keydecoder` + 移除规划期 1227) | ~650–850 | 2 / **+2** |
| **`RL5`** | `nora/d1213-rl5-ddl-jobs` | 3 | `DDL_JOBS` (+ `InfoSchemaDDLExtractor` + 流式快照读取) | ~700–900 | 11 / **+10** |
| **`RL6`** | `nora/d1213-rl6-runaway-watches` | 1 | `RUNAWAY_WATCHES` (方案 A 最小只读 KV 快照子集，或方案 B `blocked-by:D15.2`) | ~250–350 | 0 / +0 |
| **合计** | — | **17** | **12 张表** | **均 ≤ ~900** | **18 / +13** (`426/526 = 81.0%`) |

---

## 5. 维护者已定（Constitution Art. 9 §2）与需要负责人决定

### 5.1 维护者已定（请于 spec 评审确认）

1. **11 个 PD/TiKV 全 Store/跨节点 RPC 函数划归 `cluster-storage-diag`**（`DATA_LOCK_WAITS` 2、`CLUSTER_*` 5、`ANALYZE_STATUS` 4），确保 `runtime-local-diag` 100% 纯本机数据源。
2. **10 个 `stmtsummary.go` v2 持久化函数（含 `buildTimeRanges`）拆出为 `stmtsummary-v2` 计划切片**（按 Rule 15 不标 `deferred`，`tidb_stmt_summary_enable_persistent=ON` 时 `open()` 前返回 `blocked-by:D14.2`，等待 `D14.2` S-5 `pkg/util/stmtsummary/v2`）。
3. **`RUNAWAY_WATCHES` 推荐采用方案 A（最小只读 TiKV 新鲜快照子集，`L2`，独立为 `RL6`）**：零内部 SQL、零写副作用、零 `crates/poc` 变更；若审阅人/维护者认为其 1s 本地未 flush / 无异步删行语义更宜等待 `D15.2`，可直接定案为方案 B（`blocked-by:D15.2`）。
4. **`DDL_JOBS` 采用纯只读 TiKV 新鲜快照流式读取（`L2`）**：复用 `crates/domain/src/mdl.rs` 与 `crates/infoschema/src/meta/mod.rs`，零内部 SQL、不依赖 `pkg/ddl`（`X`）。
5. **所有 4 张 `PROCESS` 硬拒表（`CLIENT_ERRORS_SUMMARY_{GLOBAL,BY_HOST}`、`DEADLOCKS`、`STATEMENTS_SUMMARY_EVICTED`）统一在执行期 `retrieve()` 校验 `1227`**，并移除 `logical_plan_builder.rs:10487` 对 `TableDeadlocks` 的规划期预检，保证 `EXPLAIN` 与 `LIMIT 0` 与 Go v8.5.8 一致。

### 5.2 需要负责人决定（Constitution Art. 9 §1）

**仅 1 项：`INFORMATION_SCHEMA.TIDB_INDEX_USAGE`（`setDataFromIndexUsage`，`infoschema_reader.go:3983`）的处置**

- **背景**：Go `pkg/statistics/handle/usage/indexusage`（18 个采集器函数）在 `tidb-rs-tracker/data/func_blocks.tsv` 标为 **`X`（永久不移植）**，`crates/executor/src/internal/exec/indexusage.rs:5` 已据此跳过执行期采集。但 `tests/integrationtest/t/infoschema/infoschema.test:172-203` 中有 **16 条**仅投影 `TABLE_SCHEMA, TABLE_NAME, INDEX_NAME` 的查询（含 L185 `EXPLAIN` 校验 `InfoSchemaTiDBIndexUsageExtractor` 的 `index_name_pattern`/`table_name_pattern`/`table_schema_pattern`）。
- **选项对比**：
  - **方案 A（推荐默认，无需新增永久分歧 ruling）**：保持 `TIDB_INDEX_USAGE` 在 `open()` 前返回 `blocked-by:X`（`stubs.tsv` 登记 `permanent` stub，`// go-exception: X memtableRetriever.setDataFromIndexUsage`）。优点：绝不对查询 `QUERY_TOTAL`/`LAST_ACCESS_TIME` 等 11 个统计列的用户静默返回全 0 假数据；Fallback 自动回退 Go TiDB，Strict 显式报错。缺点：不解锁上述 16 条语句（本期维持净解锁 +13，累计 426/526）。
  - **方案 B（需负责人显式批准永久分歧 ruling）**：追加切片 `RL7`（~350 非测试行），移植 `InfoSchemaTiDBIndexUsageExtractor`、`CLUSTER_TIDB_INDEX_USAGE` ID 注册与 `setDataFromIndexUsage`，11 个统计列恒返回 `0`/`NULL`。优点：额外净解锁 **+16** 条语句（累计 442/526 = 84.0%）。缺点：任何在本节点走过索引的表，其 11 个统计列与 Go TiDB 存在永久结果差异，必须登记新 Ruling。
  - **方案 C**：将 `pkg/statistics/handle/usage/indexusage`（18 函数）从 `X` 迁回在途块并完整移植采集器（超出 `D12.13` 范围，需改 `func_blocks.tsv`）。
- **结论**：默认按 **方案 A** 推进 `RL1`–`RL6`（17 函数 + 1 `go-exception: X` = 18/18 收敛，**不阻塞 `RL1`–`RL6` 评审与开工**）；若负责人倾向方案 B（批准 ruling）或方案 C，可在 `RL6` 后追加 `RL7`。

---

## 6. 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)；本期新增引用：
- `D00.2`：`pkg/errno`（已完成，`crates/base/src/errno/`）
- `D00.3`：`pkg/util` 按需工具包（`processinfo.go`、`deadlockhistory`、`keydecoder`）
- `D05.4`：`pkg/session/txninfo`（事务信息与 `TrxHistoryRecorder`；另含 `staleread` `AS OF TIMESTAMP`）
- `D06.2`：`pkg/meta/meta.go`（`GetLastHistoryDDLJobsIteratorWithFilter`、`IsJobMatch` 等）
- `D09.17`：Cascades 规划器（`tidb_enable_cascades_planner`）
- `D12.12`：`pkg/executor/show_ddl_jobs.go`（`DDLJobRetriever`）
- `D14.2`：`pkg/util/stmtsummary`（v1 已移植，v2 持久化待 S-5）
- `D15.1` / `D15.3`：`pkg/util/memory` / server memory limit（已完成）
- `D15.2`：`pkg/resourcegroup/runaway`（RunawayManager，未移植；另含 `RESOURCE_GROUP` hint）
- `X`：`pkg/statistics/handle/usage/indexusage`、`pkg/ddl` 写路径（永久范围外）
