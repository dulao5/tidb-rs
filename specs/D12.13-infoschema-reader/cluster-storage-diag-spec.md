# D12.13 `INFORMATION_SCHEMA` 读路径补充 spec：`cluster-storage-diag`

状态：第四批集群与存储诊断表设计（待评审，reviewer: Lydia；Rule 20 实现者起草，经独立 `Model="pro"` 自审修订，须经审阅并由维护者批准后再编码）。承接 [spec.md](spec.md)（首期核心 8 表 `IS1`–`IS4`，25 函数，已完成）、[static-meta-spec.md](static-meta-spec.md)（二期静态/元数据/权限 18 表 `SM1`–`SM4`，20 函数，已完成）与 [runtime-local-diag-spec.md](runtime-local-diag-spec.md)（三期本机运行时诊断 12 表 `RL1`–`RL6`，18 函数，已完成），覆盖 `tidb-rs-tracker` `data/block_parts.tsv` 中 `D12.13` 切片 **`cluster-storage-diag` 全部 87 个 Go 函数**（`pkg/executor/infoschema_reader.go` 32 个 + `pkg/executor/memtable_reader.go` 30 个 + `pkg/store/helper/helper.go` 24 个 + `pkg/store/driver/tikv_driver.go` 1 个）。

---

## 1. 范围审计、87 个函数逐一归属与 `integrationtest` 净解锁统计

### 1.1 全部 87 个 Go 函数归类与此前转入函数核对

按 Go TiDB v8.5.8 源码（pinned `8b857efa2`）与 `tidb-rs-tracker` `data/part_funcs.tsv`（`#318` 收口后精确 **87 个函数**，完整 87 函数逐符号映射见 §8 附录）逐一归属；特别核实此前从 `infoschema-static-meta` 与 `runtime-local-diag` 转入的全部 **13 个函数**（`DATA_LOCK_WAITS` 2、5 个 `CLUSTER_*`、`ANALYZE_STATUS` 4、`setDataForAttributes` 1、`setDataFromResourceGroups` 1）：

| 类别 | `D12.13` 函数数 | 涵盖表 / 函数 | 真实 Go v8.5.8 数据源 | 归属切片与处置 |
|---|---:|---|---|---|
| **纯静态 / etcd 本地拓扑 / 公共辅助** | **24** | `METRICS_TABLES` (1)、`TIDB_SERVERS_INFO` (1)、`MemTableReaderExec.{Close,isInspectionCacheableTable}` + `dummyCloser.{close,getRuntimeStats}` (4)、`pkg/store/helper/helper.go` 纯键区间与归并扫描辅助 (18) | 静态 `MetricTableMap`（637 项已全量移植）、etcd `/tidb/server/info`（`InfoSyncer` 已移植）、纯内存计算 | **`CSD1`**（净解锁 **+2**） |
| **PD HTTP 存储与 Region 视图** | **14** | `TIKV_STORE_STATUS` (1)、`TIKV_REGION_STATUS` (4)、`Helper.{TryGetPDHTTPClient,GetPDAddr}` (2)；`TIKV_REGION_PEERS` (3)、`TABLE_STORAGE_STATS` (3)、`Helper.GetPDRegionStats` (1) | PD HTTP `/pd/api/v1/{stores,regions,region/key/*,regions/key,regions/store/*,region/id/*,stats/region}` | **`CSD2a`** (7) + **`CSD2b`** (7，净解锁 **+3**) |
| **系统表直读 + PD 辅助（含转入的 `ANALYZE_STATUS` / `ATTRIBUTES` / `RESOURCE_GROUPS`）** | **9** | **`ANALYZE_STATUS`** (4：`setDataForAnalyzeStatus`, `dataForAnalyzeStatusHelper`, `getRemainDurationForAnalyzeStatusHelper`, `calRemainInfoForAnalyzeStatus`)、**`ATTRIBUTES`** (4：`setDataForAttributes`, `checkRule`, `decodeTableIDFromRule`, `tableOrPartitionNotExist`)、**`RESOURCE_GROUPS`** (1：`setDataFromResourceGroups`) | `mysql.analyze_jobs` 新鲜 TSO 直读 + `TableRowStatsCache` + PD HTTP `/pd/api/v1/stats/region`；PD HTTP `/pd/api/v1/config/region-label/rules`；PD gRPC `ResourceManagerClient.ListResourceGroups` | **`CSD3`**（净解锁 **+5**；`ATTRIBUTES`/`RESOURCE_GROUPS` 见 §4.2） |
| **热点 Region 实时与历史** | **14** | `TIDB_HOT_REGIONS` (2 + `Helper.{ScrapeHotInfo,FetchHotRegion,FetchRegionTableIndex}` 3 = 5)、`TIDB_HOT_REGIONS_HISTORY` (4 retriever + 5 heap = 9) | PD HTTP `/pd/api/v1/hotspot/regions/{read,write}` + PD gRPC `LocateRegionByID`；全 PD 节点 HTTP `GET`（含 JSON Body）`/pd/api/v1/hotspot/regions/history` | **`CSD4`**（+0） |
| **TiKV / TiFlash 存储节点直连 gRPC（含转入的 `DATA_LOCK_WAITS`）** | **5** | **`DATA_LOCK_WAITS`** (2：`dataLockWaitsTableRetriever.retrieve` + `tikvStore.GetLockWaits`)、`TIFLASH_TABLES` / `TIFLASH_SEGMENTS` / `TIFLASH_INDEXES` (3：`TiFlashSystemTableRetriever.{initialize,retrieve,dataForTiFlashSystemTables}`) | 全 TiKV Store gRPC `CmdLockWaitInfo` + 本机 `LockResolver` + `keydecoder` + `StmtSummary`；全 TiFlash Store gRPC `CmdGetTiFlashSystemTable`（返回 JSON；无 TiFlash 节点时自然返回 0 行） | **`CSD5`**（净解锁 **+8** `DESC`） |
| **集群拓扑与 HTTP 配置采集** | **4** | `CLUSTER_INFO` (1：`dataForTiDBClusterInfo`)、`CLUSTER_CONFIG` (3：`clusterConfigRetriever.retrieve`, `fetchClusterConfig`, `parseFailpointServerInfo`) | etcd（TiDB/TiProxy/TiCDC）+ PD gRPC `GetAllStores` + PD HTTP `/pd/api/v1/status` & `/pd/api/v2/ms/members/{tso,scheduling}`；各组件状态端口 HTTP `GET`（`/config`、`/pd/api/v1/config`、`/api/admin/config?format=json`、`/tso|scheduling/api/v1/config`） | **`CSD6`**（净解锁 **+9**，含既有 `1227` 垫片；实机增量 +5） |
| **Diagnostics gRPC 集群监控与日志** | **11** | `CLUSTER_LOAD` / `CLUSTER_HARDWARE` / `CLUSTER_SYSTEMINFO` (1：`clusterServerInfoRetriever.retrieve`)、`CLUSTER_LOG` (5 retriever + 5 heap = 10)；服务端 `Diagnostics` 处理器拆独立切片 `CSD7b` | 全集群节点 Diagnostics gRPC `diagnosticspb.DiagnosticsClient.{ServerInfo,SearchLog}`（TiDB/TiProxy 走 `StatusAddr`，其余走 `Address`）；本机服务端 `crates/server/src/diagnostics.rs` | **`CSD7a`** (11 函数，净解锁 **+15**，增量 +7) + **`CSD7b`** (0 `D12.13` 函数，服务端 `Diagnostics` 处理器) |
| **`kv.TiDB` 跨 TiDB 节点 Coprocessor 路由、DAG 服务端与 `CLUSTER_*` / `TIFLASH_REPLICA`（含转入的 5 个 `CLUSTER_*`）** | **6** | **`TIFLASH_REPLICA`** (1：`dataForTableTiFlashReplica`，`DDLOwner` 转发 + 本机 `go-exception: DEF.MPP`)；跨节点远端 DAG 引擎（`PBPlanBuilder` `D10.9` + `CoprocessorDAGHandler` `D12.1`）；**`CLUSTER_PROCESSLIST`** (1)、**`CLUSTER_MEMORY_USAGE`** (1)、**`CLUSTER_MEMORY_USAGE_OPS_HISTORY`** (1)、**`CLUSTER_TRX_SUMMARY`** (1) + 补齐 `CLUSTER_{STATEMENTS_SUMMARY*,TIDB_TRX,DEADLOCKS}` `INSTANCE` 接线 + `DATA_LOCK_WAITS` 直接跨节点 digest 查表；**`CLUSTER_TIDB_INDEX_USAGE`** (1：`setDataFromClusterIndexUsage`，默认 `go-exception: X` 待负责人决策，见 §6.2) | 规划器 `ClusterTable` → `LogicalDataSource` → `PhysicalTableReader{StoreType: kv.TiDB}` → `buildTiDBMemCopTasks` 向 etcd `/tidb/server/info` 中目标 TiDB `IP:StatusPort` 并发发送 `tikvrpc.CmdCop`（`crates/executor/src/builder.rs` 写入 `dagReq.User`）；远端 TiDB 通过 `PBPlanBuilder` + `CoprocessorDAGHandler` 执行本地 `setDataForCluster*` 并附加 `INSTANCE` | **`CSD8a`** (1 函数，净解锁 **+8** `CLUSTER_SLOW_QUERY` `EXPLAIN`) + **`CSD8b`** (0 `D12.13` 函数，`D10.9`+`D12.1` 远端 DAG 执行子集) + **`CSD8c`** (5 函数：4 移植 + 1 `go-exception: X`) |

**总计校验**：`24 + 7 + 7 + 9 + 14 + 5 + 4 + 11 + 0 + 1 + 0 + 5 = 87 / 87`（其中 `infoschema_reader.go` `2+5+3+9+2+4+1+0+0+1+0+5 = 32`、`memtable_reader.go` `4+0+3+0+9+0+3+11+0+0+0+0 = 30`、`helper.go` `18+2+1+0+3+0+0+0+0+0+0+0 = 24`、`tikv_driver.go` `1`），**零遗漏、零重复**。

### 1.2 `tests/integrationtest/t/` 逐表只读语句与实际净解锁统计（246 个 `.test` 文件复算）

沿用 [spec.md §1.2](spec.md) 与 [runtime-local-diag-spec.md §1.2](runtime-local-diag-spec.md) 口径（总分母 **526** 条只读 `INFORMATION_SCHEMA` 语句，`RL1`–`RL6` 完成后基线 **426 / 526 = 81.0%**；其余 27 条属 `inspection-metrics-slowlog`、16 条属 `TIDB_INDEX_USAGE`、5 条属 `RL1/RL5` 非 D12.13 阻断、2 条属其他 deferred）：

| 表名 | 所属切片 | `t/` 总语句 | 净解锁 | 精确 `file:line` 与非 D12.13 阻断核查 |
|---|---|---:|---:|---|
| `METRICS_TABLES` | `CSD1` | 2 | **+2** | `executor/infoschema_reader.test:180,181`（无外部阻断，`MetricTableMap` 已全量移植） |
| `TABLE_STORAGE_STATS` | `CSD2b` | 3 | **+3** | `executor/explainfor.test:47,48,49`（全 `DESC`，无外部阻断） |
| `ATTRIBUTES` | `CSD3` | 5 | **+5** *(方案 B 为 0)* | `ddl/attributes_sql.test:25,27,40,43,46`（DDL 写入已由 Go/PoC 通过；方案 A 需解除 `infosync.rs:92` 只读 `GetAllLabelRules` 的 `X` 标记，见 §4.2） |
| `TIFLASH_TABLES` / `TIFLASH_SEGMENTS` | `CSD5` | 8 | **+8** | `executor/explainfor.test:66-73`（各 4 条 `DESC`，无外部阻断；运行期无 TiFlash 节点返回 0 行） |
| `CLUSTER_INFO` | `CSD6` | 3 | **+3** *(实机增量 +1)* | `privilege/privileges.test:710,725`（`1227`）、`737`（`LIMIT 0` 授权查询） |
| `CLUSTER_CONFIG` | `CSD6` | 6 | **+6** *(实机增量 +4)* | `executor/explainfor.test:14,15,16`（3 `DESC`）；`privilege/privileges.test:706,742`（`1227`）、`722`（`LIMIT 0`） |
| `CLUSTER_LOG` | `CSD7a` | 6 | **+6** *(实机增量 +4)* | `executor/explainfor.test:4,5,6`（3 `DESC`）；`privilege/privileges.test:716,731`（`1227`）、`740`（`WHERE time BETWEEN ... AND message LIKE '%'`） |
| `CLUSTER_HARDWARE` / `CLUSTER_SYSTEMINFO` / `CLUSTER_LOAD` | `CSD7a` | 9 | **+9** *(实机增量 +3)* | `privilege/privileges.test:708,723,744,714,729,739,712,727,738`（6 条 `1227` + 3 条 `LIMIT 0`） |
| `CLUSTER_SLOW_QUERY` | `CSD8a` | 8 | **+8** | `infoschema/cluster_tables.test:14..21`（8 条 `EXPLAIN`，只需注册 `TableSlowQuery` schema + 规划器 `ClusterTable`/`kv::TiDB` 路由，不依赖 `inspection-metrics-slowlog` 执行器） |
| 其余 20 张 `cluster-storage-diag` 表（含 `TIDB_SERVERS_INFO`、`TIKV_*`、`TIDB_HOT_*`、`ANALYZE_STATUS`、`RESOURCE_GROUPS`、`DATA_LOCK_WAITS`、`TIFLASH_{REPLICA,INDEXES}`、其余 `CLUSTER_*`） | `CSD1`–`CSD8c` | 0 | +0 | —（全部 246 个 `.test` 文件 grep 为 0；按 Rule 15 均可通过只读 `SELECT` 访问，不得标 `deferred`） |
| **合计（`CSD1`–`CSD8c`）** | — | **50** | **+50** *(不含 `ATTRIBUTES` 为 +45)* | 累计 **476 / 526 = 90.5%**（不含 `ATTRIBUTES` 为 **471 / 526 = 89.5%**） |
| *（参考，待负责人决策 §6.2）`TIDB_INDEX_USAGE`* | *可选 `CSD8d` / `X`* | 16 | *0（方案 A）/ +16（方案 B）* | `infoschema/infoschema.test:172..203`（仅投影 `TABLE_SCHEMA, TABLE_NAME, INDEX_NAME`）；若采纳方案 B 累计 **492 / 526 = 93.5%** |

*注记（`CLUSTER_SLOW_QUERY` 副作用核查）*：`CSD8a` 为解锁 `cluster_tables.test:14..21` 向 `TABLE_NAME_TO_COLUMNS` 注册 `TableSlowQuery`（`SLOW_QUERY`）后，`explainfor.test` 中既有 4 条 `SLOW_QUERY` `DESC` 语句的拦截点会从 `preprocess.rs:910` `blocked("D06.6")` **后移**至 `logical_plan_builder.rs:8622` `build_mem_table` `blocked("D10.11")`，二者均为规划期 `open()` 前 `1235`（零 `bug_blocked_after_open`、零回归），后续 `inspection-metrics-slowlog` 接入 `SlowQueryExtractor` 后即可直接解锁。

### 1.3 Tracker 冻结、分层（`layers.toml`）、跨块 `converge.py` 记账与 Rule 13 约束

- **Tracker 冻结约束**：在负责人确认前，**不在 `data/block_parts.tsv` 中为 `D06.6`、`D10.11`、`D11.2` 登记新 part**；tracker 切片记账与 `D12.13` `converge.py` 验收统一归口在 `D12.13` `cluster-storage-diag`。
- **严格遵守 `layers.toml` 分层边界与跨块归属**：
  - **`tidb-kv`（`crates/kv/src/diag.rs`）**：零 `tikv-client`/`kvproto`/`tonic`/`serde_json` 依赖，仅使用**纯 Rust DTO + `futures::stream::BoxStream`**（流式传输 `SearchLog`，不整包缓存全集群日志），在 `Storage` trait 新增默认返回 `None` 的可选访问器 `fn diag_storage(&self) -> Option<Arc<dyn DiagStorage>>`；
  - **`tidb-store`（`crates/store/src/{diag.rs, driver/helper.rs, copr/{tikv,coprocessor,client_rust}.rs}`）**：`D12.13` 24 个 `helper.go` 函数与 `D03.2` 4 个 `RegionFrameRange` 函数落盘于既有的 `crates/store/src/driver/helper.rs`（已有 `//! go-file: pkg/store/helper/helper.go`）或其子模块；`D07.2` `EndpointType::TiDB` `CmdCop` gRPC 发送路径落盘于 `crates/store/src/copr/`；
  - **`tidb-domain`（`crates/domain/src/infosync.rs`）与 `tidb-executor`（`crates/executor/src/glue.rs`）**：因 `tidb-executor` 不直接依赖 `tidb-domain` 且 `tidb-domain` 不依赖 `tidb-store`/`tikv-client`，etcd 拓扑信息（`GetAllServerInfo`、`GetTiProxyServerInfo`、`GetTiCDCServerInfo`）由 `tidb-domain` 经 `SessionContext` glue 暴露给 `tidb-executor`（与 `SM4` `fetch_user_attributes` / `RL6` `fetch_runaway_watches` 同构；并在 `--schema-sync=false` / 无 `InfoSyncer` 时干净回退为本机自报信息）；`D06.6` 的 `GetClusterServerInfo`（`pkg/infoschema/tables.go:1840`）聚合逻辑在 `crates/executor` 内组合 `SessionContext` etcd 拓扑与 `DiagStorage` PD/HTTP 数据完成（不耦合 `tidb-infoschema` 到 `tidb-store`/`tidb-domain`）；
  - **`D06.6`（`crates/infoschema/src/{memtables,cluster}.rs`）**：新增缺失表列定义、`TABLE_ID_MAP`（含 `TableSlowQuery +35`、`TableTiFlashReplica +45`、`ClusterTableSlowLog +46`）、`GetInstanceAddr` / `AppendHostInfoToRows`；
  - **`D10.11`（`crates/planner/src/core/{logical_plan_builder,memtable_predicate_extractor,planbuilder,explain,physical_plans}.rs`）**：7 个缺失提取器、`extractTimeRange`（同时消除 `find_coarse_time_range` 既有 `D10.11` stub）、`PhysicalMemTable::explain_info` 透传 `&PlanCtx` 与 `ClusterTable` 规划路由；
  - **`D10.9`（`crates/planner/src/core/pb_to_plan.rs`）+ `D12.1`（`crates/executor/src/coprocessor.rs`）**：归属独立切片 `CSD8b`，实现远端 TiDB `MemTable` DAG 反序列化（`TableScan`/`Selection`/`Agg`/`TopN`/`Limit`）与 `CoprocessorDAGHandler`（含 `dagReq.User` 权限绑定、`ConstructTimeZone`、`TypeChunk`/`TypeDefault` 编码）；
  - **`D03.2`（`crates/server/src/{diagnostics,coprocessor}.rs`）**：归属独立切片 `CSD7b` 与 `CSD8c`，实现真实服务端 `Diagnostics` 与 `Coprocessor` 处理器。
- **Rule 13（`crates/poc/` 冻结与现状契约保护）**：严禁向 `crates/poc/` 添加新业务逻辑。须特别说明：**`crates/server-bin/src/rpc.rs` 并非空桩，而是当前 Go TiDB 节点已实时依赖的 status 端口 gRPC 契约**（含 gzip/identity 解码、4 MiB 报文上限及 grpc-go 报错文本、未知方法 `Unimplemented` grpc-go 文本、跨节点 `TypeKill`、`TypeBroadcastQuery`，以及 `encode_type` 与执行摘要回传）。所有新增客户端与服务端处理器均实现在 `crates/store` / `crates/planner` / `crates/executor` / `crates/server`；`CSD7b` 与 `CSD8c` **保持 `rpc.rs` 传输层与 `Kill`/`Broadcast` 原样不动，仅将产出空行的 3 处分支**（`rpc.rs:287,315` `coprocessor_with_mgr` 的 `build_unary_response(&dag, Vec::new())`、`rpc.rs:560-561` `server_info` 的 `ServerInfoResponse {}`、`rpc.rs:265` `search_log` 的 `reply(&[])`，及 `status.rs:582-598` `StatusInfo` 只读句柄透传）以最小委托替换为 `crates/server` 真实实现，并以既有 `rpc.rs` / `status.rs` 全部测试作为必过回归门禁（同时记录现状已知缺口：在 `CSD7b`/`CSD8c` 合入前，Go 协调节点向 `tidb-rs` 查询上述表会静默收到 0 行）。
- **N2 架构**：`Executor::open` / `retrieve` 不持有 `&mut dyn SessionContext`，全部预检（权限/参数/未移植表拦截）与上下文捕获在 `build_mem_table` / `build_table_reader_inner`（`open()` 之前）完成，确保零 `bug_blocked_after_open`。

---

## 2. Go v8.5.8 逐表真实数据源、权限、SEM 与提取器矩阵

以下 26 张表均对照 pinned Go TiDB v8.5.8（`8b857efa2`）源码精确核验。

> **规划期通用权限、SEM 与 `1227`/`SkipRequest` 优先级基线**：
> - `UserPrivileges.RequestVerification`（`pkg/privilege/privileges/privileges.go:160-189`）：仅当 `sem.IsEnabled()` 且缺 `RESTRICTED_TABLES_ADMIN` 且 `sem.IsInvisibleTable(db, tbl)` 为真时返回 `false`（`optimizer.go:130-154` 报 `1142`/`1143`，纯常量查询因 `visitInfo` 为空绕过）；否则 `information_schema` 放行至执行期。当前 `tidb-rs` SEM 关闭（`expression_rewriter.rs:1916`），表中同步记录 SEM 语义供未来启用时对齐。
> - **`PruneColumns` 规则**：`LogicalMemTable.PruneColumns`（`logical_mem_table.go:79-108`）本批次仅对 `DATA_LOCK_WAITS` 开启（`TABLE_STORAGE_STATS` 与 `TIFLASH_{TABLES,SEGMENTS,INDEXES}` 虽不走 `LogicalMemTable.PruneColumns`，但在 retriever 内按 `outputCols` 跳过未选列）。所有 `ClusterTable`（`TIFLASH_REPLICA` 与 `CLUSTER_{PROCESSLIST,MEMORY_USAGE,MEMORY_USAGE_OPS_HISTORY,TRX_SUMMARY,TIDB_INDEX_USAGE}` 等）构建 `LogicalDataSource`，走 `DataSource.PruneColumns` 并在远端 `adjustColumns` 投影。
> - **执行期 `1227` 迁移与 `SkipRequest` 精确优先级**：已核验 Go（`logical_plan_builder.go:2582-2587`）与 `tidb-rs`（`logical_plan_builder.rs:3132-3142`）均在规划期将 `LIMIT 0` 改写为 `LogicalTableDual`，故把 `CLUSTER_{INFO,CONFIG,LOAD,HARDWARE,SYSTEMINFO,LOG}` 的 `1227` 从 `logical_plan_builder.rs:10861-10885` 移至执行期（`build_mem_table` / `retrieve`）可保持 `privileges.test:706-744` 全部 17 条语句 100% 通过，并同步修复无权限用户的 `EXPLAIN` 偏差！须严格按 Go 逐表优先级实现：
>   - `CLUSTER_CONFIG`（`memtable_reader.go:172,185`）与 `CLUSTER_LOG`（`:539,409`）：**先判 `SkipRequest`，再判 `1227`**；
>   - `CLUSTER_{LOAD,HARDWARE,SYSTEMINFO}`（`:324-335`）：**先判 `1227`，再判 `SkipRequest`**；
>   - `CLUSTER_LOG`（`:409,435-444`）与 `TIDB_HOT_REGIONS_HISTORY`（`:693,702-706`）：**先判 `1227`，再判必填时间/过滤条件报错**。

| 表名 | 列数 | Go 函数（`file:line`） | 真实 Go v8.5.8 数据源（精确路径 / RPC） | 权限与校验时机 | 失败行为与超时（Go `file:line`） | SEM 行为 | 提取器 / `PruneColumns` |
|---|---:|---|---|---|---|---|---|
| `METRICS_TABLES` | 5 | `setDataForMetricTables` (`infoschema_reader.go:1930`) | 静态 `infoschema.MetricTableMap`（`metric_table_def.go:19`，637 项已移植） | 无额外权限 | 纯内存无外部调用 | 不可见（`sem.go:46`） | 无 / 否 |
| `TIDB_SERVERS_INFO` | 8 | `setDataForServersInfo` (`:2715`) | etcd `/tidb/server/info`（`infosync.GetAllServerInfo`，无 etcd 时返回本机） | 无额外权限 | etcd 错直接语句报错 | 可见，脱敏 `IP -> NULL` | 无 / 否 |
| `TIKV_STORE_STATUS` | 19 | `dataForTiKVStoreStatus` (`:1620`) | PD HTTP `GET /pd/api/v1/stores` | 无额外权限 | 直接语句报错（`infoschema_reader.go:1629-1636`）；超时：PD HTTP client | 可见，脱敏 `CAPACITY/AVAILABLE/START_TS/UPTIME/ADDRESS -> NULL`（含 `:1672-1673` 覆盖 bug） | 无 / 否 |
| `TIKV_REGION_STATUS` | 20 | `setDataForTiKVRegionStatus` (`:2054`), `getRegionsInfoFor{,Single}Table` (`:2120,:2146`), `setNewTiKVRegionStatusCol` (`:2171`) | 无 `table_id`：PD HTTP `GET /pd/api/v1/regions`；有 `table_id`：PD HTTP `GET /pd/api/v1/region/key/<hex>` + `GET /pd/api/v1/regions/key?key=...&end_key=...&limit=-1`（仅 handle 区间，不含二级索引 region）；经 `Helper.GetRegionsTableInfo` 归并映射 | 执行期静默过滤：按映射表校验 `AllPrivMask`（未映射表的 region 仍以 NULL 表列输出） | PD 错直接语句报错（`:2086-2090`），例外：按 `table_id` 查询时表不存在则 `continue` 跳过（`:2075-2077`）；超时：PD HTTP client | 走表权限过滤 | `TiKVRegionStatusExtractor` (`table_id`) / 否 |
| `TIKV_REGION_PEERS` | 7 | `tikvRegionPeersRetriever.{retrieve,packTiKVRegionPeersRows,isUnexpectedStoreID}` (`memtable_reader.go:897,978,968`) | PD HTTP：无过滤 `GET /pd/api/v1/regions`；有 `store_id` `GET /pd/api/v1/regions/store/<id>`；仅有 `region_id` `GET /pd/api/v1/region/id/<id>` | 无额外权限 | 直接语句报错（`memtable_reader.go:910-936`）；超时：PD HTTP client | 无特殊处理 | `TikvRegionPeersExtractor` (`region_id`, `store_id`) / 否 |
| `TABLE_STORAGE_STATS` | 8 | `tableStorageStatsRetriever.{initialize,retrieve,setDataForTableStorageStats}` (`infoschema_reader.go:2412,2374,2480`), `Helper.GetPDRegionStats` (`helper.go:806`) | 必含 `TABLE_SCHEMA` 谓词，跳过 `IsMemDB`，按表/分区 ID 调 PD HTTP `GET /pd/api/v1/stats/region?start_key=...&end_key=...`（`onlyCount=false`） | 执行期静默过滤：`AllPrivMask` per `(db, tbl)` | 直接语句报错（`infoschema_reader.go:2379-2391`）；超时：PD HTTP client | 走表权限过滤 | `TableStorageStatsExtractor` (`table_schema`, `table_name`) / 否（内部按 `outputCols` 裁剪） |
| `ANALYZE_STATUS` | 14 | `setDataForAnalyzeStatus` (`:2682`), `dataForAnalyzeStatusHelper` (`:2522`), `getRemainDurationForAnalyzeStatusHelper` (`:2613`), `calRemainInfoForAnalyzeStatus` (`:2658`) | Go 内部 SQL 查 `mysql.analyze_jobs ORDER BY update_time DESC LIMIT 30`（`tidb-rs` 改为新鲜 TSO KV 直读，零内部 SQL）；运行中非 `merge global stats` 任务查 `StatsHandle.RealtimeCount` -> 回退 PD HTTP `GET /pd/api/v1/stats/region?...&count`（`Count > 2` 用 `StorageKeys`，`<= 2` 计数） | 执行期静默过滤：`AllPrivMask` per `(db, tbl)` | `startTimeUTC == nil` 直接报错 `invalid start time`（`:2575-2577`）；PD 错吞掉（`totalCnt, _ =` `:2652`）输出 `"0s"/100.0/0`；表已删时 `TableByName` 报错（`:2630-2633`）仅打 warn，输出 `REMAINING_SECONDS=NULL, PROGRESS=0, ESTIMATED_TOTAL_ROWS=0`（`:2580-2587`）；无专用单次超时 | 走表权限过滤 | 无 / 否 |
| `ATTRIBUTES` | 4 | `setDataForAttributes` (`:3685`), `checkRule` (`:4094`), `decodeTableIDFromRule` (`:4120`), `tableOrPartitionNotExist` (`:4149`) | PD HTTP `GET /pd/api/v1/config/region-label/rules`（`infosync.GetAllLabelRules`），按本地 InfoSchema 校验表/分区是否存在 | 执行期静默过滤：`SelectPriv` per `(db, tbl)` | 直接语句报错并保留 Go 包装文案 `get the label rules failed`（`:3725-3726`）；超时：PD HTTP client | 走表权限过滤 | 无 / 否 |
| `RESOURCE_GROUPS` | 6 | `setDataFromResourceGroups` (`:3855`) | PD gRPC `rmpb.ResourceManagerClient.ListResourceGroups`（`WithRUStats=false`） | 无额外权限 | 直接语句报错并保留 Go 包装文案 `failed to access resource group manager, error message is %s`（`:3857-3859`）；无专用单次超时 | 无特殊处理 | 无 / 否 |
| `TIDB_HOT_REGIONS` | 10 | `setDataForTiDBHotRegions` (`:2218`), `setDataForHotRegionByMetrics` (`:2241`), `Helper.{ScrapeHotInfo,FetchHotRegion,FetchRegionTableIndex}` (`helper.go:306,315,383`) | PD HTTP `GET /pd/api/v1/hotspot/regions/{read,write}`（仅取 `AsLeader`；注意读热点传 `FilterMemDBs`、写热点传 `nil`，`:2228,2233`）+ PD gRPC `GetRegionByID`（`RegionCache.LocateRegionByID`）映射表/索引 | 无额外权限 | 直接语句报错（`:2228-2236`）；超时：PD HTTP client | 不可见（`sem.go:47`） | 无 / 否 |
| `TIDB_HOT_REGIONS_HISTORY` | 16 | `hotRegionsHistoryRetriver.{initialize,startRetrieving,retrieve,getHotRegionRowWithSchemaInfo}` (`memtable_reader.go:692-831`), `hotRegionsResponseHeap.*` (`:620-640`) | etcd 获取全部 PD 地址 + `/pd/api/v1/status`，对**每个 PD 节点**发 HTTP `GET`（含 JSON Body + Header `PD-Allow-follower-handle: true`）`/pd/api/v1/hotspot/regions/history`（`read`/`write`），本地 `ParseRegionsTableInfos` 归并过滤非 memDB 表 | 执行期 `ProcessPriv` → `1227`（`:693`，先于必填时间检查） | 单 PD 失败或非 200 记为 SQL warning 并保留其余 PD 的行（`memtable_reader.go:741-757, 788-790`）；超时：**5 min** | **可见**（`sem.go` 遗漏） | `HotRegionsHistoryTableExtractor`（必填 `update_time` 范围等 7 列） / 否 |
| `DATA_LOCK_WAITS` | 6 | `dataLockWaitsTableRetriever.retrieve` (`infoschema_reader.go:3127`), `tikvStore.GetLockWaits` (`tikv_driver.go:391`) | 遍历 **RegionCache 已解析的 TiKV Store 集合**（`GetStoresByType(TiKV)`，`tikv_driver.go:391-409` / client-go `region_cache.go:2061`，**非** PD `GetAllStores`），**串行逐个**发 gRPC `CmdLockWaitInfo` + 本机 `LockResolver.Resolving()` + `keydecoder.DecodeKey` + 跨节点 digest 文本查表（先本地 `StmtSummaryByDigestMap`，未命中再发 `AllTiDB` `CmdCop` 查 `CLUSTER_STATEMENTS_SUMMARY*`，见 §4.4） | 执行期 `ProcessPriv` → `1227`（`:3133`） | 单 store 失败仅打 `log Warn`（**不加** SQL warning）并跳过，串行查下一 store；超时：**每 store 30 s** | 无特殊处理 | 无 / **是**（`logical_mem_table.go:89`） |
| `TIFLASH_{TABLES,SEGMENTS,INDEXES}` | 54 / 32 / 14 | `TiFlashSystemTableRetriever.{initialize,retrieve,dataForTiFlashSystemTables}` (`:3504,3478,3545`) | PD gRPC `GetAllStores` 筛出 TiFlash Store，发 gRPC `TikvClient.GetTiFlashSystemTable`（SQL `SELECT * FROM system.{dt_tables,dt_segments,dt_local_indexes} ... LIMIT offset, 1024`，返回 JSON）；`TIFLASH_INDEXES` 补充 InfoSchema `column_name`/`index_name` | 无额外权限 | 任一 TiFlash store 失败即整个语句报错（`:3581-3583`）；超时：**每次请求 5 min**（`:3578-3580`） | 无特殊处理 | `TiFlashSystemTableExtractor` (`tiflash_instance`, `tidb_database`, `tidb_table`) / 否（内部按 `outputCols` 裁剪） |
| `TIFLASH_REPLICA` | 7 | `dataForTableTiFlashReplica` (`:2788`) | **`ClusterTable` 仅转发至 DDL Owner TiDB**（`kv.TiDB` `CmdCop`）；DDL Owner 查 `tiflashProgressCache` / PD HTTP `/stores` & `/stats/region?...&count` / TiFlash HTTP `/tiflash/sync-status/...` | 执行期 DDL Owner 按 `dagReq.User` 静默过滤 `AllPrivMask` | `DDLOwner` 查询失败则整个语句报错（`table_reader.go:590-595`）；`TiDBServerID == 0` 时不过滤并扇出至全部 TiDB（`coprocessor.go:605`）；节点发送失败同 `kv.TiDB` warning 规则；超时 `CoprReqTimeout` | 走表权限过滤 | 无 / **是**（`ClusterTable`） |
| `CLUSTER_INFO` | 8 | `dataForTiDBClusterInfo` (`:1814`) | `GetClusterServerInfo`（`tables.go:1840`，供所有 `CLUSTER_*` 复用）：TiDB（etcd `/tidb/server/info`）、PD（etcd 逐成员调 `http_get_node` `GET /pd/api/v1/status`）、TiKV/TiFlash（PD gRPC `GetAllStores` 排除 Tombstone）、TiProxy（etcd `/topology/tiproxy`）、TiCDC（etcd `/topology/ticdc`）、TSO/Scheduling（etcd 逐 PD 成员调 `http_get_node` `GET /pd/api/v2/ms/members/{tso,scheduling}`） | 执行期 `ProcessPriv` → `1227`（`:112`） | 单 PD 成员失败加 SQL warning 并丢弃该行，仅全部 PD 失败才语句报错（`tables.go:1954-2004`）；TSO/Scheduling 非 200 静默跳过（`:2041-2045`）；etcd 错直接语句报错；超时 `InternalHTTPClient` **5 min**（`util/misc.go:593,599`） | 可见，`INSTANCE -> ServerID`，`STATUS_ADDRESS/START_TIME/UPTIME -> NULL` | 无 / 否 |
| `CLUSTER_CONFIG` | 4 | `clusterConfigRetriever.retrieve` (`memtable_reader.go:171`), `fetchClusterConfig` (`:179`), `parseFailpointServerInfo` (`:347`) | `GetClusterServerInfo` + 对每节点 `StatusAddr` 发 `http_get_node` `GET`（Header `PD-Allow-follower-handle: true`）：`pd`→`/pd/api/v1/config`，`tikv`/`tidb`/`tiflash`/`ticdc`→`/config`，`tiproxy`→`/api/admin/config?format=json`，`tso`→`/tso/api/v1/config`，`scheduling`→`/scheduling/api/v1/config`；过滤 `ContainHiddenConfig` | 执行期 `SkipRequest` 优先，再校验 `ConfigPriv` → `1227`（`:172,185`） | 节点无 `StatusAddr` 加 warning；单节点失败或非 200 加 SQL warning 并保留其余节点的行（`memtable_reader.go:205-210, 320-328`）；超时：**5 min** | 不可见（`sem.go:36`） | `ClusterTableExtractor` (`type`, `instance`) / 否 |
| `CLUSTER_{LOAD,HARDWARE,SYSTEMINFO}` | 6 / 6 / 6 | `clusterServerInfoRetriever.retrieve` (`:323`) | `GetClusterServerInfo` + Diagnostics gRPC `DiagnosticsClient.ServerInfo`（`tidb`/`tiproxy` 连 `StatusAddr`，其余连 `Address`） | 执行期：`1227` 优先于 `SkipRequest`（`LOAD`/`SYSTEMINFO` 需 `ProcessPriv`、`HARDWARE` 需 `ConfigPriv`） | 单节点失败加 SQL warning，返回部分行（`tables.go:2664-2668`）；超时：**每节点 10 s**（`tables.go:2722`） | 不可见（`sem.go:37,38,40`） | `ClusterTableExtractor` (`type`, `instance`) / 否 |
| `CLUSTER_LOG` | 5 | `clusterLogRetriever.*` (`:408-608`), `logResponseHeap.*` (`:381-400`) | `GetClusterServerInfo` + Diagnostics gRPC 流 `DiagnosticsClient.SearchLog`（必填 `StartTime`/`EndTime` 及至少 1 个过滤项，否则报错） | 执行期：`SkipRequest` 优先，再 `ProcessPriv` → `1227`，再必填过滤条件校验 | 单节点失败加 SQL warning；流中途失败时**保留该节点已收到的行**（`memtable_reader.go:509-520, 555-585`）；**无单节点超时** | 不可见（`sem.go:39`） | `ClusterLogTableExtractor` (`type`, `instance`, `level`, `time`, `message`) / 否 |
| `CLUSTER_{PROCESSLIST,TRX_SUMMARY,MEMORY_USAGE,MEMORY_USAGE_OPS_HISTORY}` | 18 / 3 / 12 / 13 | `setDataForCluster{ProcessList,TrxSummary,MemoryUsage,MemoryUsageOpsHistory}` (`infoschema_reader.go:1888,2923,2966,2987`) | **`ClusterTable` 全 TiDB 扇出**：`PhysicalTableReader{StoreType: kv.TiDB}` → `buildTiDBMemCopTasks` 向 etcd `/tidb/server/info` 全部 TiDB `IP:StatusPort` 发 `CmdCop`（带 `dagReq.User`）；远端经 `PBPlanBuilder`+`CoprocessorDAGHandler` 执行本地函数并附加 `INSTANCE` | 远端按 `dagReq.User` 执行本地表权限规则（`PROCESSLIST` 按用户过滤、`TRX_SUMMARY` 无权空集、`MEMORY_*` 无校验） | 单 TiDB 发送失败经 `handleTiDBSendReqErr`（`coprocessor.go:1413-1415, 2047-2077`）转为 `SelectResponse` warning（超时→`9002 "TiDB server timeout, address is <addr>"`，其余→`1105 <err>`），其余节点的行照常返回；超时：`CoprReqTimeout`（`:1353`） | 可见，`INSTANCE -> serverInfo.ID` | 无 / **是**（`ClusterTable`） |
| `CLUSTER_TIDB_INDEX_USAGE` | 15 | `setDataFromClusterIndexUsage` (`:4036`) | 同上 `kv.TiDB` 扇出；远端调 `setDataFromIndexUsage`（`indexusage` 属 `X`，见 §6.2） | 远端静默过滤 `AllPrivMask` | 同 `kv.TiDB` warning 规则；超时：`CoprReqTimeout` | 可见，`INSTANCE -> serverInfo.ID` | 远端空 `InfoSchemaTiDBIndexUsageExtractor` / **是** |

---

## 3. 客户端架构选型与 `dulao5/client-rust` 只增不改 API 清单

### 3.1 现有客户端能力盘点（`tidb-rs` `3a7705ea` & `client-rust` `c59c82a`）

1. **`dulao5/client-rust` 版本差、#137 引入内容与隔离原则**：
   - `tidb-rs/Cargo.toml:225` 当前锁定 `tikv-client` 在 **`5a09ccc`**（PR #136）。升级 pin 将顺带纳入 `dulao5/client-rust#137` 的 **3 个提交**（对 `SafeTsCache` 路径的行为变更须明示）：
     - `97e826b`：`pd: reuse HTTP/1.1 keep-alive connection and TLS config in PdHttpClient`（在 `SafeTsCache` 的 `PdHttpClient` 中缓存单槽 HTTP/1.1 keep-alive 连接与 TLS 配置）；
     - `b466a02`：`pd: pin leader-switch and cached-conn retry tests; bound retry timeout`（限定重试超时并固化 leader 切换与缓存连接重试单测）；
     - `c59c82a`：`Merge pull request #137 from dulao5/nora/136-pd-http-keepalive`。
   - `client-rust` 内部已生成全量 prost 客户端：`pdpb::PdClient`、`tikvpb::TikvClient`（含 `coprocessor`/`get_lock_wait_info`/`get_ti_flash_system_table`）、`diagnosticspb::DiagnosticsClient`（`server_info`/`search_log`）、`resource_manager::ResourceManagerClient`（`list_resource_groups`），私有模块 `pd/client.rs`、`pd/retry.rs`、`pd/http.rs`、`region_cache.rs` 已具备底层实现但未对 `TransactionClient` 暴露。
   - **关键行为隔离要求（防止干扰 `SafeTsCache` 与大响应截断）**：
     1. **独立诊断 HTTP 客户端实例（不共用 `SafeTsCache` 的 `PdHttpClient`）**：`PdHttpClient` 虽为 `pub(crate)`，但其连接缓存为**单槽**（`conn: Mutex<Option<CachedHttp1Conn>>`，`put_cached_conn` 覆写），且失败会清空共享 `tls_config`。若诊断请求（尤其是访问其他主机的 `http_get_node`）共用该实例，会挤掉 `SafeTsCache` 每 2 秒刷新的 keep-alive 连接并在单节点失败时重置 TLS 缓存。因此 **`CSD0` 保持既有 `PdHttpClient` 原样不变**（仍仅 200 复用连接，且 `#137` 全部测试零改动通过），**新建独立的 `DiagHttpClient`**（按地址分槽或独立连接池，使用 `SendRequest<http_body_util::Full<Bytes>>`，支持 `GET` JSON Body、自定义 Header `PD-Allow-follower-handle: true` 及安全返回非 200 状态码 `(u16, Vec<u8>)`）。
     2. **响应体上限解耦（突破 `MAX_RESPONSE_BODY_BYTES = 16 MiB`）**：`PdHttpClient` 硬编码的 `16 MiB` 上限在大集群下会被 `/pd/api/v1/regions`（`TIKV_REGION_STATUS` / `TIKV_REGION_PEERS`）轻易突破，而 Go 对此无 16 MiB 截断。`DiagHttpClient` 须采用独立响应体策略（流式读取或无 16 MiB 截断的诊断上限，对齐 Go）。
2. **`tidb-rs` 已有依赖与缺口**：
   - `Cargo.lock` 已含 `tonic 0.12`、`etcd-client 0.14`、`hyper` / `hyper-util` / `http-body-util` / `tokio-rustls`（无需引入 `reqwest`）。
   - **跨节点 `kv.TiDB` 调用链上的 5 处精确缺口**：
     1. `ClientHelper::send_req_ctx`（`crates/store/src/copr/tikv.rs:307-314`）当前未传递 `store_type` 与 `store_addr`（`coprocessor.rs:2076,2101-2104` 丢弃了 `get_end_point_type(task.store_type)`）；
     2. `ClientRustHelper`（`crates/store/src/copr/client_rust.rs:251,302-312`）仅持有 `CopSender`，无法访问 `DiagClient`/`connect_grpc`；
     3. `handle_cop_response_keep`（`crates/store/src/copr/coprocessor.rs:2320`）要求 `rpc_ctx.is_some() && task.store_type == TiDB`，故 `TiDB` 分支必须合成非 `None` 的 `RPCContext { addr: store_addr.to_owned(), .. }`，防止 `region_error` 误入 `backoff_region_miss`；
     4. `dagReq.User` 在 Go 端由 **`pkg/executor/builder.go:3724-3728`** 设置（而非 `client_rust.rs`），对应须在 **`crates/executor/src/builder.rs:2828-2840`** 补齐 `dag_req.set_user(...)`（读取 `sctx.get_session_vars().user`）；
     5. **`handleTiDBSendReqErr` 失败转 warning 路径（`coprocessor.go:1413-1415, 2047-2077`）**：向某个 TiDB 节点发送失败**不是语句错误**，必须转为 `SelectResponse` warning（超时→`9002 "TiDB server timeout, address is <addr>"`，其余错误→`1105 <err>`），其余存活节点的行照常返回；同时 `DDLOwner` 查不到时语句报错（`table_reader.go:590-595`），而 `TiDBServerID == 0` 时不过滤并扇出至全部 TiDB（`coprocessor.go:605`，影响 owner `ServerID == 0` 时的 `TIFLASH_REPLICA`）。

### 3.2 `dulao5/client-rust` fork **只增不改** API 清单（前置切片 `CSD0`）

严格遵循**只增不改（additive-only）**原则：不修改任何既有 `TransactionClient` / `RawClient` / `CopSender` / `PdHttpClient` 签名或行为（`#137` 既有测试原样全绿），新增只读门面 `TransactionClient::diag_client(&self) -> DiagClient`（内部持有独立 `DiagHttpClient`）并在 `tidb-rs/Cargo.toml:225` 升级至新 commit：

| 新增公有 API（`dulao5/client-rust`） | 底层复用模块与要点 | 使用表 |
|---|---|---|
| `get_all_stores(&self, exclude_tombstone: bool) -> Result<Vec<metapb::Store>>` | `PdRpcClient::all_stores_with_meta` / `RetryClient::get_all_stores` | `CLUSTER_INFO`, `TIFLASH_{TABLES,SEGMENTS,INDEXES}` |
| `get_cached_tikv_stores(&self) -> Vec<metapb::Store>` | 直接读取 `RegionCache` 已解析的 TiKV Store 集合（对齐 Go `GetStoresByType(TiKV)`，`tikv_driver.go:391-409` / client-go `region_cache.go:2061`），避免向 PD 查全量或对 Down/Offline store 徒耗 30s 超时 | `DATA_LOCK_WAITS` |
| `get_store(&self, store_id: u64) -> Result<metapb::Store>` | `RetryClient::get_store` | `TIKV_REGION_PEERS`, 辅助 |
| `get_region_by_id(&self, region_id: u64) -> Result<Option<RegionWithLeader>>` | `RegionCache::get_region_by_id` | `TIDB_HOT_REGIONS` (`FetchRegionTableIndex`) |
| `get_members(&self) -> Result<pdpb::GetMembersResponse>` & `pd_http_urls(&self) -> Vec<String>` | `Cluster::http_urls` / `PdClient::get_members` | `CLUSTER_INFO`, `TIDB_HOT_REGIONS_HISTORY`, `Helper.GetPDAddr` |
| `pd_http_get(&self, path: &str, headers: &[(&str, &str)], body: Option<&[u8]>, timeout: Duration) -> Result<(u16, Vec<u8>)>` | 独立 **`DiagHttpClient`**（`SendRequest<Full<Bytes>>`，不共用 `SafeTsCache` 连接/TLS 槽，无 16 MiB 响应体截断，支持 leader 跟随重试与自定义 Header） | `TIKV_STORE_STATUS`, `TIKV_REGION_{STATUS,PEERS}`, `TABLE_STORAGE_STATS`, `ANALYZE_STATUS`, `ATTRIBUTES`, `TIDB_HOT_REGIONS` |
| `http_get_node(&self, addr: &str, path: &str, headers: &[(&str, &str)], body: Option<&[u8]>, timeout: Duration) -> Result<(u16, Vec<u8>)>` | 同款独立 **`DiagHttpClient`** 定向访问指定 `host:port`（含 TLS 与按地址连接池）；**注意**：`GetPDServerInfo`（`/pd/api/v1/status`）、`getMicroServiceServerInfo`（`/pd/api/v2/ms/members/{tso,scheduling}`）与 `TIDB_HOT_REGIONS_HISTORY` 须对 etcd 拿到的**每个 PD 成员单独调用 `http_get_node`**，不得走 leader-following `pd_http_get` | `CLUSTER_CONFIG`, `CLUSTER_INFO`（逐 PD `/pd/api/v1/status` & `/pd/api/v2/ms/members/*`）, `TIDB_HOT_REGIONS_HISTORY`（逐 PD 节点） |
| `list_resource_groups(&self) -> Result<Vec<resource_manager::ResourceGroup>>` | `resource_manager::ResourceManagerClient::list_resource_groups`（复用 PD leader channel） | `RESOURCE_GROUPS` |
| `get_lock_wait_info(&self, store_addr: &str, timeout: Duration) -> Result<kvrpcpb::GetLockWaitInfoResponse>` | `src/store/request.rs` 新增 `impl Request for GetLockWaitInfoRequest` + 定向 TiKV store RPC（配合 `get_cached_tikv_stores` 串行逐 store 30s 超时） | `DATA_LOCK_WAITS` |
| `get_ti_flash_system_table(&self, store_addr: &str, req: kvrpcpb::GetTiFlashSystemTableRequest, timeout: Duration) -> Result<kvrpcpb::GetTiFlashSystemTableResponse>` | `src/store/request.rs` 新增 `impl Request for GetTiFlashSystemTableRequest` + 定向 TiFlash store RPC（5 min 超时） | `TIFLASH_{TABLES,SEGMENTS,INDEXES}` |
| `connect_grpc(&self, addr: &str) -> Result<tonic::transport::Channel>` | `SecurityManager::connect`（复用集群 TLS 与 keepalive）；*注记*：返回 `tonic::transport::Channel` 会将 fork 的 `tonic` 主版本（`0.12`，与 `crates/store/Cargo.toml:60` 一致）纳入公有 API 契约，升级 `tonic` 主版本时须同步 | `CLUSTER_{LOAD,HARDWARE,SYSTEMINFO,LOG}`（`DiagnosticsClient`）、`kv.TiDB` 跨节点 `TikvClient::coprocessor` |

### 3.3 `tidb-rs` 侧分层客户端映射（严格满足 `layers.toml`）

| 传输需求 | `tidb-rs` 选用客户端（零新第三方 crate） | 落盘位置 |
|---|---|---|
| PD gRPC / PD HTTP / 节点 TLS HTTP / ResourceManager / LockWait / TiFlash SystemTable / `Diagnostics` 流 | `crates/kv/src/diag.rs` 定义纯 Rust DTO + `BoxStream` 的 `DiagStorage` trait（`Storage::diag_storage` 默认 `None`，单测可全量注入 mock）；`crates/store/src/diag.rs` 由 `TikvStore` 包装 `CSD0` `DiagClient` 实现 | `crates/kv/src/diag.rs` + `crates/store/src/diag.rs` + `crates/store/src/driver/helper.rs` |
| etcd 集群拓扑（TiDB / TiProxy / TiCDC） | 复用 `crates/domain/src/infosync.rs`（`etcd-client 0.14`），经 `SessionContext` glue 暴露给 `crates/executor`（`--schema-sync=false` 回退本机自报）；`GetClusterServerInfo` 聚合在 `crates/executor` 内完成 | `crates/domain/src/infosync.rs` + `crates/executor/src/glue.rs` |
| 跨 TiDB `kv.TiDB` Coprocessor 客户端 | `crates/executor/src/builder.rs:2828` 填充 `dagReq.User`；扩展 `ClientHelper::send_req_ctx`（`crates/store/src/copr/tikv.rs:307`）携带 `store_type` & `store_addr`；`ClientRustHelper` 持有 `DiagClient`，`TiDB` 分支调 `connect_grpc(&store_addr)` 发 `TikvClient::coprocessor` 并合成非 `None` `RPCContext` | `crates/executor/src/builder.rs` + `crates/store/src/copr/{tikv,coprocessor,client_rust}.rs` |
| 远端 TiDB 服务端 `Diagnostics` 与 `MemTable` `Coprocessor` 处理器 | `CSD7b` 在 `crates/server/src/diagnostics.rs` 实现 `ServerInfo`/`SearchLog`；`CSD8b` 在 `crates/planner/src/core/pb_to_plan.rs`（`D10.9`）+ `crates/executor/src/coprocessor.rs`（`D12.1`）实现远端 DAG 执行；`CSD8c` 在 `crates/server/src/coprocessor.rs`（`D03.2`）接入并仅替换 `poc/server/src/rpc.rs` 中产出空行的 3 处分支（`:287,315`、`560-561`、`265`），保留既有传输层与 `Kill`/`Broadcast` 契约 | `crates/planner`, `crates/executor`, `crates/server` |

---

## 4. 专项深度设计分析

### 4.1 `ANALYZE_STATUS`（回应 Lucky 建议：全对齐方案 vs 仅挡剩余时间列）

对照 Go 源码 `infoschema_reader.go:2522-2682`、`pkg/session/bootstrap.go:454-461` 与 `pkg/executor/internal/pdhelper/pd.go:74-128`：
1. **非运行中任务**（`finished`、`failed`、`pending` 或 `job_info` 以 `"merge global stats"` 开头）：仅需读 `mysql.analyze_jobs`（`ORDER BY update_time DESC LIMIT 30`），第 12–14 列（`REMAINING_SECONDS`、`PROGRESS`、`ESTIMATED_TOTAL_ROWS`）恒为 `NULL`，**不调用 PD**。
2. **运行中任务**（`state == "running"` 且非 `"merge global stats"`）：
   - 先读 `StatsHandle.GetPhysicalTableStats(tid, meta).RealtimeCount`（`tidb-rs` `TableRowStatsCache` 已具备）；
   - 仅当 `totalCnt == 0 || processedRows > totalCnt` 时，调 `pdhelper.GetApproximateTableCountFromStorage`：30s TTL 缓存 → PD HTTP `Helper.GetPDRegionStats(ctx, tid, true)`（`GET /pd/api/v1/stats/region?...&count`）→ 若 `regionStats.Count > 2` 直接取 `StorageKeys`，若 `<= 2`（小表）Go 跑 `SELECT COUNT(*) FROM db.tbl [partition(...)]`；
   - **关键列语义（`infoschema_reader.go:2575-2587, 2630-2633, 2652-2655, 2666-2678`）**：
     - `startTimeUTC == nil` 时直接语句报错 `invalid start time`（`:2575-2577`）；
     - 若目标表已被删除导致 `is.TableByName` 报错（`:2630-2633`），Go 打 warn 并将 `remainingDuration` 置 `nil`，最终该行输出 **`REMAINING_SECONDS = NULL`、`PROGRESS = 0`、`ESTIMATED_TOTAL_ROWS = 0`**（`:2580-2587`）；
     - 若表存在但 PD 调用出错，Go 吞掉 PD 错误（`totalCnt, _ =` `:2652`），`calRemainInfoForAnalyzeStatus(ctx, 0, ...)` 返回 **`REMAINING_SECONDS = "0s"`、`PROGRESS = 100.0`、`ESTIMATED_TOTAL_ROWS = 0`**（非 `NULL`！）；`totalCnt > 0` 时 `processedRows / totalCnt` **不做 `[0, 1]` 截断**（`remainLine` 亦可为负）。
3. **结论与设计（纳入 `CSD3`，紧接 `CSD2b` `GetPDRegionStats` 之后）**：
   - 若在 PD HTTP 前强行先出本地版并把运行中任务的 3 列置 `NULL`，会在有运行中任务时与 Go 产生真实结果分歧；若遇到运行中任务才报 `blocked`，又违反 N2（`open()` 后报错）。
   - 在 `CSD2b` 已具备 PD HTTP `GetPDRegionStats` 之后直接完整实现 `ANALYZE_STATUS`（4 函数）：
     - **零内部 SQL 与 `TIMESTAMP` 时区防双偏移**：`mysql.analyze_jobs` 中 `update_time`、`start_time`、`end_time` 列均为 **`TIMESTAMP`**（`bootstrap.go:454,460-461`），而 `tidb_tablecodec`（`tablecodec.rs:754-759`）会将 `TypeTimestamp` 从 UTC 转入传入的 `loc`。因此**必须以 `utc()` 解码 `mysql.analyze_jobs`**，在 UTC 下按 `update_time DESC` 排序取前 30 条并计算 `time.Since(startTimeUTC)`，输出 `START_TIME`/`END_TIME` 时再转入 `session_tz` 并格式化为 `TypeDatetime(fsp=0)`（精确对齐 Go `CONVERT_TZ` + `t.In(tz)`）；
     - **分区小表计数**：当 `RegionStats.Count <= 2` 且 `partition_name != ""` 时，必须按 `GetPartitionIDByName` 解析出**分区物理 ID**（`infoschema_reader.go:2638-2645`）并在同一只读快照上扫描该物理表/分区的记录前缀计数（零内部 SQL）。

### 4.2 转入函数 `ATTRIBUTES`（4 函数）与 `RESOURCE_GROUPS`（1 函数）

- **`ATTRIBUTES`（`setDataForAttributes`、`checkRule`、`decodeTableIDFromRule`、`tableOrPartitionNotExist`，解锁 +5 条 `t/` 语句 `ddl/attributes_sql.test:25,27,40,43,46`）**：
  - **方案 A（推荐，纳入 `CSD3`）**：经 `CSD0` PD HTTP `GET /pd/api/v1/config/region-label/rules` 实现纯只读 `GetAllLabelRules`（解除 `infosync.rs:92` 对该只读函数的 `X` 标注，DDL 写路径与 `pkg/ddl/label` 仍保持 `X`），实现轻量只读 `RegionLabel` 格式化（~40 行），零写副作用、解锁 **+5** 条 `t/` 语句。
  - **方案 B（备选）**：保持 `ATTRIBUTES` `open()` 前 `blocked-by:X` + `// go-exception: X`，少解锁 5 条语句。
- **`RESOURCE_GROUPS`（`setDataFromResourceGroups`，0 条 `t/` 语句）**：
  - **方案 A（推荐，纳入 `CSD3`）**：经 `CSD0` `ResourceManagerClient::list_resource_groups` 直读 PD 权威资源组配置（含 PD 内置 `default` 组与 `RU_PER_SEC`/`BURSTABLE`/`PRIORITY`/`QUERY_LIMIT`/`BACKGROUND` 完整格式化，~120 行，零写副作用，与 Go 100% 字节对齐）。
  - **方案 B（备选）**：读既有 `Domain::fetch_resource_groups`（TiKV 元数据），但缺少 PD 权威同步与内置 `default` 行为，不如方案 A。

### 4.3 `TIFLASH_REPLICA`（1 函数）、`TIFLASH_{TABLES,SEGMENTS,INDEXES}`（3 函数）与 `CSD8a` 防静默空集守卫

- **`TIFLASH_TABLES` / `TIFLASH_SEGMENTS` / `TIFLASH_INDEXES`（`CSD5`，解锁 +8 条 `t/` 语句 `explainfor.test:66-73`）**：经 `CSD0` `GetTiFlashSystemTable` gRPC 直连 TiFlash Store（解析返回 JSON）；无 TiFlash Store 时自然返回 0 行（与 Go 100% 一致）。
- **`TIFLASH_REPLICA`（`CSD8a`）**：
  - 须在 `crates/infoschema/src/memtables.rs` 注册 `TABLE_TI_FLASH_REPLICA` 列定义与 `TABLE_ID_MAP`（`+45`；同步注册 `TableSlowQuery +35` 与 `ClusterTableSlowLog +46`）。
  - Go 将 `TIFLASH_REPLICA` 路由至 `ClusterTableCopDestination::DDLOwner`（`cluster.rs:80` 已移植）。混合集群中只读 `tidb-rs` 永不担任 DDL Owner，故协调节点经 `kv.TiDB` `CmdCop` 直接转发给 Go DDL Owner TiDB 并返回 100% 精确进度！本机 `dataForTableTiFlashReplica` 依赖 `tiflash_manager.go`（63 函数 `DEF.MPP`），在 `infoschema_reader.rs` 标 `// go-exception: DEF.MPP memtableRetriever.dataForTableTiFlashReplica`。
- **`CSD8a` 规划期开启 `ClusterTable` 后的防空集守卫（关键安全网）**：
  - `CSD8a` 将 `logical_plan_builder.rs:8738` 改为 `is_virtual_table()`（并在 `:8758/:8989` 捕获 `is_cluster_table`、`planbuilder.rs:1308` 按 `is_cluster_table_by_name` 选 `kv::TiDB`、`explain.rs:192,229` 输出 `MemTableScan`）后，全部 11 张 `AllTiDB` `CLUSTER_*` 表的 `EXPLAIN` 立即就绪（解锁 `cluster_tables.test:14..21` **+8** 条）。
  - 为防止 `CSD8c` 落地前（或针对未移植的 `CLUSTER_SLOW_QUERY` / `X` 的 `CLUSTER_TIDB_INDEX_USAGE`）执行 `SELECT` 时落入 `poc/server/src/rpc.rs:287,315`（`coprocessor_with_mgr` 的 `Vec::new()` 分支）导致静默丢行，**`CSD8a` 必须在 `ExecutorBuilder::build_table_reader_inner`（`crates/executor/src/builder.rs:3106`，`open()` 之前）对 `ClusterTable` 加白名单守卫**：`CSD8a` 放行 `TIFLASH_REPLICA`，对 `CLUSTER_SLOW_QUERY`（待 `inspection-metrics-slowlog`）、`CLUSTER_TIDB_INDEX_USAGE`（`X`）及 `CSD8c` 前的其余 `AllTiDB` `CLUSTER_*` 表在 `open()` 前返回 `blocked("D12.13"/"X", ...)`，确保 `EXPLAIN` 解锁且 `SELECT` Fallback 100% 安全！

### 4.4 审计发现的 Go v8.5.8 边界缺陷与实现期核验项

1. **`DATA_LOCK_WAITS` 批次索引越界 panic（`infoschema_reader.go:3167-3177,3234,3241`）与已知边界差异**：Go 分配 `digests = make([]string, end-start)`（`batchSize = 1024`）却按全局下标 `i` 遍历全部 `r.lockWaits`，>1024 必然越界 panic、`start > 0` 错位。`CSD5` 已按 Art. 9.3 立 `R99`（`#1254` `go-bug-fixed`）。同时：
   - **`SQL_DIGEST_TEXT`**：严禁调用 `SQLDigestTextRetriever::retrieve_global`（内部调 `GetRestrictedSQLExecutor` `blocked("D00.3")`）；`CSD5` 先查本地 `StmtSummaryByDigestMap`，若请求 `SQL_DIGEST_TEXT` 且存在本地未命中的非空 digest，返回 `ErrNotSupportedYet`（`1235`，`blocked-by:D12.13`）防静默返回 `NULL`，`CSD8c` 补齐对未命中 digest 直接发 `AllTiDB` `CmdCop` 查 `CLUSTER_STATEMENTS_SUMMARY*` 后移除该守卫；
   - **`resolving_locks`（已知差异，跟踪于 `#1264`）**：Go 还会追加 `LockResolver.Resolving()`（读写路径通过 `RecordResolvingLocks` 记录正在解的锁）；当前 `dulao5/client-rust` 尚未记录或暴露该接口，`CSD5` 将其登记为 `blocked-by:D12.13` stub（`fetch_resolving_locks`），待 `client-rust` 补充 API 后接入。
2. **`NewFrameItemFromRegionKey` 双赋 `TableID`（`pkg/store/helper/helper.go:548-549`）**：对大于 `TablePrefix()` 的键漏赋 `frame.IndexID = math.MaxInt64`（属 `D03.2`），`CSD4` 移植时须对照 Go v8.5.8 实测决定保留或立 Art. 9.3 ruling。
3. **`TIDB_HOT_REGIONS.REGION_COUNT` 恒 0 与读写过滤不对称（`helper.go:337`, `infoschema_reader.go:2228,2233,2262`）**：`FetchHotRegion` 从未填充 `RegionMetric.Count`，按 Go 原样保持 `0`；另 Go 在 `setDataForTiDBHotRegions` 中读热点传 `FilterMemDBs`、写热点传 `nil`（`:2228,2233`），移植时精确保持该不对称行为。
4. **`TIDB_HOT_REGIONS_HISTORY` `updateTimestamp.In(tz)` 丢弃返回值（`memtable_reader.go:850-852`）**：`CSD4` 须在非 UTC 时区下实测 Go v8.5.8 `UPDATE_TIME` 输出以决定对齐或立 ruling。
5. **`TIKV_REGION_STATUS` 单表提取仅扫 Handle 区间（`infoschema_reader.go:2151-2168`）**：`WHERE table_id = X` 仅调 `GetTableHandleKeyRange(tableID)`，保持与 Go 一致。
6. **`PhysicalMemTable::explain_info` 时区透传与 `find_coarse_time_range` stub**：`CSD4` 须修改 `PhysicalMemTable::explain_info`（`physical_plans.rs:3863`）与 `mem_table_explain_info`（`explain.rs:494`）透传 `&PlanCtx`（供 `CSD4` `HotRegionsHistoryTableExtractor` 与 `CSD7a` `ClusterLogTableExtractor` 共用；注意 Go `ClusterLogTableExtractor.Extract` 在 `:806` 用 `time.Local` 而 `HotRegionsHistoryTableExtractor` 在 `:945,:971` 用 `StmtCtx.TimeZone()`）。移植 `extractTimeRange` 同时消解既有 `find_coarse_time_range` `D10.11` stub（`memtable_predicate_extractor.rs:629,654-656`），须在 `CSD4` 核验 `StatementsSummaryExtractor` 零回归并同步 `stubs.tsv`/`stub_ratchet.tsv`。
7. **`CLUSTER_INFO` `Version` 字段**：`CSD6` 须核验 `FormatTiDBVersion` 与 `crates/domain/src/infosync.rs:2704`（`resolved_server_version()`）在 `ServerVersion` 配置为空/非空时与 Go 一致。

---

## 5. 逐切片设计与实施计划（每片严格 `<= ~900` 非测试 Rust 行）

### 5.1 跨切片公共规范与验证门禁
- **双仓同名分支 & 推送顺序**：配对 `tidb-rs-tracker` 分支时先推 `tidb-rs` 再推 `tidb-rs-tracker`；本地仅生成 `arm64` 向量，`amd64` 向量严格从 tracker `ubuntu-latest` CI artifact 同步。
- **表注册防 panic**：新增本地 `CLUSTER_*` 源表时同步核验 `TABLE_ID_MAP` 与 `is_unported_information_schema_table`（`memtables.rs:2338-2432`）。
- **每片 Ready 前必过门禁**：`scripts/converge.py`（本片 D12.13 及触及辅助块 0 extra / 0 dup / 0 error）、7 项 `scripts/check_*.py`、`cargo fmt $(tools/first-party.sh) -- --check`、受影响 crate 单测 + `govec`（`arm64`+`amd64` 0 diff）、`clippy --no-deps --tests -- -D warnings`、本地 patched TiKV + Go TiDB v8.5.8 混合集群 Strict E2E（**EXPLAIN、Plan Digest、权限与结果行 0 diff**）。
  - **`CSD7b` / `CSD8a` / `CSD8c` 专项 E2E 与回归门禁**：
    - `CSD7b` & `CSD8c` 必须通过既有 `crates/server-bin/src/{rpc,status}.rs` 全部单测/集测回归（确保 gzip/4MiB/Kill/Broadcast/执行摘要零退化）；
    - `CSD7b` & `CSD8c` 混合集群 E2E 必须**双向实测**：① Go 协调节点向 `tidb-rs` 节点查 `CLUSTER_{PROCESSLIST,LOAD,LOG,CONFIG}`；② `tidb-rs` 协调节点向 Go 节点查上述表；
    - `CSD8a` & `CSD8c` 必须包含**停掉一个 TiDB 节点的故障 E2E 用例**，验证 `handleTiDBSendReqErr` 输出 `9002`/`1105` warning 且存活节点的行照常返回。

### 5.2 逐切片明细（`CSD0` + `CSD1`–`CSD8c`，共 12 个小切片）

| 切片 | 分支名 | `D12.13` 函数数 | 交付内容与精确函数范围（完整 87 函数清单见 §8） | 预计非测试行 | `t/` 总数 / 净解锁 | 依赖 |
|---|---|---:|---|---:|---:|---|
| **`CSD0`** | `nora/client-rust-diag-apis` *(在 `dulao5/client-rust`)* | 0 | §3.2 全部只增不改诊断 API + 独立 `DiagHttpClient`（`Full<Bytes>`、不共用 `SafeTsCache` `PdHttpClient`、无 16 MiB 截断、`#137` 既有测试原样通过）+ `get_cached_tikv_stores` + 单元/mock HTTP/gRPC 测试 | ~500–700 *(client-rust)* | 0 / 0 | 无 |
| **`CSD1`** | `nora/d1213-csd1-static-servers-helper` | **24** | 升级 `Cargo.toml:225` 至 `CSD0`；`crates/kv/src/diag.rs`（纯 Rust DTO + `BoxStream`）+ `crates/store/src/diag.rs`；`METRICS_TABLES` (1)、`TIDB_SERVERS_INFO` (1，含 `--schema-sync=false` 回退)、`MemTableReaderExec.{Close,isInspectionCacheableTable}` + `dummyCloser.*` (4)、`crates/store/src/driver/helper.rs` 18 个纯键区间/归并函数 (18) | ~650–850 | 2 / **+2** | `CSD0` |
| **`CSD2a`** | `nora/d1213-csd2a-pd-store-region-status` | **7** | `Helper.{TryGetPDHTTPClient,GetPDAddr}` (2)；`TIKV_STORE_STATUS` (1)；`TIKV_REGION_STATUS` + `TiKVRegionStatusExtractor` (4) + `govec` 向量 | ~550–750 | 0 / +0 | `CSD1` |
| **`CSD2b`** | `nora/d1213-csd2b-region-peers-storage-stats` | **7** | `Helper.GetPDRegionStats` (1)；`TIKV_REGION_PEERS` + `TikvRegionPeersExtractor` (3)；`TABLE_STORAGE_STATS` + `TableStorageStatsExtractor` (3) + `govec` 向量 | ~550–750 | 3 / **+3** | `CSD2a` |
| **`CSD3`** | `nora/d1213-csd3-analyze-attr-rg` | **9** | `ANALYZE_STATUS` (4：UTC 解码 `mysql.analyze_jobs` + `TableRowStatsCache` + `GetPDRegionStats` 30s TTL + 分区/表 ≤2 region KV 计数)；`ATTRIBUTES` (4：只读 PD HTTP `/pd/api/v1/config/region-label/rules`)；`RESOURCE_GROUPS` (1：PD gRPC `ListResourceGroups`) | ~650–850 | 5 / **+5** *(方案 B 为 0)* | `CSD2b` |
| **`CSD4`** | `nora/d1213-csd4-hot-regions` | **14** | `PhysicalMemTable::explain_info` 透传 `&PlanCtx` + `extractTimeRange`（消解 `find_coarse_time_range` stub）；`Helper.{ScrapeHotInfo,FetchHotRegion,FetchRegionTableIndex}` (3) + `D03.2` `RegionFrameRange`；`TIDB_HOT_REGIONS` (2)；`TIDB_HOT_REGIONS_HISTORY` + `HotRegionsHistoryTableExtractor` + `hotRegionsHistoryRetriver.*` + `hotRegionsResponseHeap.*` (9) | ~700–900 | 0 / +0 | `CSD2a` |
| **`CSD5`** | `nora/d1213-csd5-lock-waits-tiflash` | **5** | `DATA_LOCK_WAITS`（`tikvStore.GetLockWaits` + `dataLockWaitsTableRetriever.retrieve`，复用 `keydecoder.rs` + 本地 `StmtSummaryByDigestMap`；核验 §4.4 #1 越界 bug）(2)；`TIFLASH_{TABLES,SEGMENTS,INDEXES}` + `TiFlashSystemTableExtractor` + `TiFlashSystemTableRetriever.*` (3) | ~700–850 | 8 / **+8** | `CSD1` |
| **`CSD6`** | `nora/d1213-csd6-cluster-info-config` | **4** | `SessionContext` 暴露 TiProxy/TiCDC/TiDB etcd 拓扑 + `crates/executor` `GetClusterServerInfo`（`D06.6`）；`CLUSTER_INFO` (1)；`CLUSTER_CONFIG` + `ClusterTableExtractor` + `clusterConfigRetriever`/`fetchClusterConfig`/`parseFailpointServerInfo`（含 `ContainHiddenConfig`）(3)；移除这 2 表规划期 `1227` 垫片改为按 Go 优先级执行期校验 | ~650–850 | 9 / **+9** *(增量 +5)* | `CSD1` |
| **`CSD7a`** | `nora/d1213-csd7a-cluster-diag-client` | **11** | `CLUSTER_{LOAD,HARDWARE,SYSTEMINFO}` (`clusterServerInfoRetriever.retrieve`, 1)；`CLUSTER_LOG` + `ClusterLogTableExtractor` + `clusterLogRetriever.*` + `logResponseHeap.*`（经 `DiagStorage` 流式 `BoxStream` 归并）(10)；移除这 4 表规划期 `1227` 垫片改为按 Go 优先级执行期校验 | ~700–850 | 15 / **+15** *(增量 +7)* | `CSD6`, `CSD4` |
| **`CSD7b`** | `nora/d1213-csd7b-server-diagnostics` | **0** | `crates/server/src/diagnostics.rs` 实现本机 `Diagnostics` gRPC 服务端（`ServerInfo` `/proc` 采集 + `SearchLog` 日志流扫描），仅替换 `rpc.rs:560-561`（`server_info`）与 `:265`（`search_log`）空响应分支，保留既有传输层契约并通过 `rpc.rs`/`status.rs` 回归 + 双向混合集群 E2E | ~600–850 | 0 / +0 | `CSD7a` |
| **`CSD8a`** | `nora/d1213-csd8a-cluster-copr-routing` | **1** | 规划器 `ClusterTable` 接线（`logical_plan_builder.rs:8738,8758,8989`、`planbuilder.rs:1308`、`explain.rs:192,229`）；注册 `TableSlowQuery` (`+35`)、`TableTiFlashReplica` (`+45`)、`ClusterTableSlowLog` (`+46`) 解锁 `CLUSTER_SLOW_QUERY` **+8 `EXPLAIN`**；`crates/executor/src/builder.rs:2828` 填 `dagReq.User` + `:3106` 加 `ClusterTable` pre-open 防空集白名单守卫；`crates/store/src/copr/` 实现 `EndpointType::TiDB` `CmdCop` 客户端 + 合成 `RPCContext` + **`handleTiDBSendReqErr`（`9002`/`1105` warning，停节点 E2E 验证）** + `DDLOwner` 失败报错/`TiDBServerID==0` 全扇出；`TIFLASH_REPLICA` `DDLOwner` 转发 + `// go-exception: DEF.MPP memtableRetriever.dataForTableTiFlashReplica` (1) | ~650–850 | 8 / **+8** | `CSD6` |
| **`CSD8b`** | `nora/d1213-csd8b-tidb-cop-dag-handler` | **0** | `crates/planner/src/core/pb_to_plan.rs`（`D10.9` `PBPlanBuilder` `MemTable` DAG 子集）+ `crates/executor/src/coprocessor.rs`（`D12.1` `CoprocessorDAGHandler`：含 `dagReq.User` 权限绑定、`ConstructTimeZone`、`TypeChunk`/`TypeDefault` 编码） | ~700–850 | 0 / +0 | `CSD8a` |
| **`CSD8c`** | `nora/d1213-csd8c-cluster-copr-tables` | **5** | `crates/infoschema/src/cluster.rs` `GetInstanceAddr`/`AppendHostInfoToRows`；4 个 `CLUSTER_*` retriever (`PROCESSLIST`, `MEMORY_USAGE`, `MEMORY_USAGE_OPS_HISTORY`, `TRX_SUMMARY`) + 补齐 `CLUSTER_{STATEMENTS_SUMMARY*,TIDB_TRX,DEADLOCKS}` `INSTANCE` 接线（`memtable_reader.rs:287,345` + `TiDBTrx`/`Deadlocks` retriever）+ `DATA_LOCK_WAITS` 直接 `AllTiDB` `CmdCop` digest 查表；`crates/server/src/coprocessor.rs`（`D03.2`）接入 `CSD8b` 处理器，仅替换 `rpc.rs:287,315`（`coprocessor_with_mgr` `Vec::new()` 分支，保留 gzip/4MiB/Kill/Broadcast/执行摘要契约 + `status.rs:582` 句柄透传 + 双向与停节点 E2E）；`setDataFromClusterIndexUsage` 标 `go-exception: X` (1，或依 §6.2 裁决追加 `CSD8d`) | ~650–850 | 0 / +0 | `CSD8b`, `CSD5` |
| **合计** | — | **87** | **26 张表 + 24 个 `helper.go` + `GetLockWaits` + 跨节点 `kv.TiDB` Coprocessor 端到端** | **均 `<= ~900`** | **50 / +50** (`476/526 = 90.5%`) | — |

*并行度说明*：`CSD0` → `CSD1` 完成后，**`CSD2a`/`CSD2b`/`CSD3`/`CSD4`、`CSD5`、`CSD6`/`CSD7a`/`CSD8a` 三条支线互不阻塞**，可并行推进（合入前按规范串行 rebase）！

---

## 6. 维护者已定（Constitution Art. 9 §2）与需要负责人决定（Art. 9 §1）

### 6.1 维护者已定（请于 spec 评审确认）
1. **`dulao5/client-rust` 只增不改前置 PR（`CSD0`）**：升级 `tidb-rs/Cargo.toml:225` 纳入 PR #137（明示 3 个提交与 `SafeTsCache` 影响），保持既有 `PdHttpClient` 零改动，新建独立 `DiagHttpClient`（`Full<Bytes>`、无 16 MiB 截断、不挤占 `SafeTsCache` 连接/TLS 槽）及 `get_cached_tikv_stores` 等只读接口，零 `reqwest`、零破坏性变更。
2. **`ANALYZE_STATUS` 全对齐方案（`CSD3`）**：紧接 `CSD2b` `GetPDRegionStats` 完整实现，精确区分表已删（`REMAINING_SECONDS=NULL, PROGRESS=0, ESTIMATED_TOTAL_ROWS=0`）与 PD 失败（`"0s"/100.0/0`）；UTC 解码 `mysql.analyze_jobs` `TIMESTAMP`、小表分区按物理 ID 计数、零内部 SQL。
3. **`ATTRIBUTES` 与 `RESOURCE_GROUPS` 采用方案 A（`CSD3`）**：分别经只读 PD HTTP `/pd/api/v1/config/region-label/rules`（解锁 +5）与 PD gRPC `ResourceManagerClient.ListResourceGroups` 实现，保留 Go 报错包装文案，写路径与 `pkg/ddl/label` 保持 `X`（若评审倾向方案 B 保持 `ATTRIBUTES` 为 `X`，可一键改为 `go-exception: X`）。
4. **`TIFLASH_TABLES`/`SEGMENTS`/`INDEXES` 直连 `GetTiFlashSystemTable` gRPC（`CSD5`，+8 `DESC`）**；**`TIFLASH_REPLICA` 走 `DDLOwner` `kv.TiDB` 转发 + 本机 `go-exception: DEF.MPP`（`CSD8a`）**。
5. **规划期 `1227` 垫片迁移至执行期**：`CSD6`/`CSD7a` 移除 `logical_plan_builder.rs:10861-10885` 中 6 张 `CLUSTER_*` 表的规划期预检，严格按 Go 逐表 `SkipRequest` / `1227` 优先级执行。
6. **远端服务端拆片、既有 `rpc.rs` 契约保护与双向 E2E**：`Diagnostics` 服务端拆入 `CSD7b`，`PBPlanBuilder`（`D10.9`）+ `CoprocessorDAGHandler`（`D12.1`）拆入 `CSD8b`，`crates/server/src/coprocessor.rs`（`D03.2`）拆入 `CSD8c`；仅替换 `rpc.rs` 中产出空行的 3 处分支（保留既有 gzip/4MiB/Kill/Broadcast 契约并以既有测试为门禁）；`CSD8a` 补齐 `handleTiDBSendReqErr`（`9002`/`1105` warning）与 `ClusterTable` pre-open 白名单守卫；混合集群 E2E 双向覆盖并含停节点用例。

### 6.2 需要负责人决定（Constitution Art. 9 §1 — 已在负责人待决清单）

**`TIDB_INDEX_USAGE`（`setDataFromIndexUsage`，`runtime-local-diag` `go-exception: X`）与 `CLUSTER_TIDB_INDEX_USAGE`（`setDataFromClusterIndexUsage`，`cluster-storage-diag`）**：

- **背景**：二者共享底层采集器 `pkg/statistics/handle/usage/indexusage`（18 函数，在 `func_blocks.tsv` 标为永久 **`X`**；`crates/executor/src/internal/exec/indexusage.rs:146-153` 已跳过采集）。`tests/integrationtest/t/infoschema/infoschema.test:172-203` 中有 **16 条** `TIDB_INDEX_USAGE` 只读语句（均仅投影 `TABLE_SCHEMA, TABLE_NAME, INDEX_NAME`，不读统计计数列）；`CLUSTER_TIDB_INDEX_USAGE` 在 `t/` 中有 0 条语句。
- **两套方案对比**：
  - **方案 A（推荐默认：保持 `X` / 登记例外，零假 0 统计，不阻塞 `CSD0`–`CSD8c`）**：
    - `TIDB_INDEX_USAGE` 与 `CLUSTER_TIDB_INDEX_USAGE` 均保持未注册于 `INFORMATION_SCHEMA`（`D06.6`）并标 `// go-exception: X`。在 `CSD8c` 中，Rust 节点直接查询会先触发 `D06.6` 路由拦截（`blocked-by:D06.6`），Go 节点扇出到 Rust 时会返回 `[schema:1146] Table which ID = 4611686018427387999 does not exist`；`check_cluster_table_execution_supported` 中保留 `CLUSTER_TIDB_INDEX_USAGE` 的 `blocked("X", ...)` 防御性守卫，若后续注册表结构即在 `open()` 前拦截。
    - *混合集群兼容性说明（`CSD8c`）*：服务端 `CoprocessorServer` 接入后，混合集群中 Go 节点查询 `CLUSTER_SLOW_QUERY` 会显式透出 Rust 节点的 `blocked-by:D12.13` 报错（而非原先静默返回 0 行），避免静默丢行，直至 `slow_query.go` 迁入 `D14.2` 并移植完成。
    - **优点**：绝不对查询 `QUERY_TOTAL`/`KV_REQ_TOTAL`/`ROW_ACCESS_TOTAL`/`LAST_USED_AT` 等 11 个统计列的用户静默返回全 `0`/`NULL` 假数据；无需永久结果分歧 ruling，遵守 `indexusage = X` 边界。
    - **缺点**：不解锁 `infoschema.test` 的 16 条语句（本期最高 476 / 526 = 90.5%）。
  - **方案 B（仅在负责人显式批复时追加独立切片 `CSD8d`）**：
    - **子方案 B1（登记永久分歧 ruling，~350 行）**：注册表结构 + `InfoSchemaTiDBIndexUsageExtractor` + 本地/集群 retriever，11 个统计列恒返回 `0`/`NULL`。额外净解锁 **+16** 条语句（492 / 526 = 93.5%），但存在永久统计列分歧。
    - **子方案 B2（移植数据源，将 `indexusage` 18 函数移出 `X`）**：在 `func_blocks.tsv` 将 `pkg/statistics/handle/usage/indexusage`（18 函数）迁回在途块、接入 `crates/executor` 采集器并完整移植两表，同时消除分歧与解锁 +16 条语句（额外工作量 ~700 行 + 执行路径采集开销）。
- **结论**：**推荐先按方案 A 推进 `CSD0`–`CSD8c`**（100% 收敛 87/87，**不阻塞评审与开工**）；若负责人批复 B1 或 B2，可无冲突追加 `CSD8d`。

---

## 7. 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义) 与 [runtime-local-diag-spec.md §6](runtime-local-diag-spec.md)；本期新增引用：
- `D03.2`：`pkg/server/rpc_server.go` 服务端 RPC 与 `pkg/store/helper` 区域帧范围（`NewRegionFrameRange`、`NewFrameItemFromRegionKey`、`GetRecordFrame`/`GetIndexFrame`）
- `D06.5`：`pkg/domain/infosync`（集群拓扑、标签规则与资源组客户端）
- `D07.2`：`pkg/store/copr`（Coprocessor 请求构建与 `kv.TiDB` 跨节点派发）
- `D10.9`：`pkg/planner/core/pb_to_plan.go`（远端 TiDB `PBPlanBuilder`）
- `D12.1`：`pkg/executor/coprocessor.go`（远端 TiDB `CoprocessorDAGHandler`）
- `D14.1`：`tidb-server` 新栈服务端（替代 `crates/server-bin`）
- `DEF.MPP`：TiFlash / MPP 延后范围（`tiflash_manager.go`、`CollectTiFlashStatus`、`BatchCop`）
- `X`：永久范围外（`pkg/statistics/handle/usage/indexusage`、`pkg/ddl/label` 写路径）

---

## 8. 附录：全部 87 个 `D12.13` `cluster-storage-diag` Go 函数逐切片清单（`converge.py` 验收基准）

- **`CSD1`（24）**：
  - `pkg/executor/infoschema_reader.go` (2): `memtableRetriever.setDataForMetricTables`, `memtableRetriever.setDataForServersInfo`
  - `pkg/executor/memtable_reader.go` (4): `MemTableReaderExec.Close`, `MemTableReaderExec.isInspectionCacheableTable`, `dummyCloser.close`, `dummyCloser.getRuntimeStats`
  - `pkg/store/helper/helper.go` (18): `Helper.FilterMemDBs`, `Helper.FindTableIndexOfRegion`, `Helper.GetRegionsTableInfo`, `Helper.GetTablesInfoWithKeyRange`, `Helper.ParseRegionsTableInfos`, `NewIndexWithKeyRange`, `NewTableWithKeyRange`, `TableInfoWithKeyRange.GetEndKey`, `TableInfoWithKeyRange.GetStartKey`, `bytesKeyToHex`, `findRangeInPhysicalTable`, `findRangeInTable`, `isBeforeKeyRange`, `isBehind`, `isBehindKeyRange`, `isIntersecting`, `isIntersectingKeyRange`, `newTableInfoWithKeyRange`
- **`CSD2a`（7）**：
  - `pkg/store/helper/helper.go` (2): `Helper.GetPDAddr`, `Helper.TryGetPDHTTPClient`
  - `pkg/executor/infoschema_reader.go` (5): `memtableRetriever.dataForTiKVStoreStatus`, `memtableRetriever.getRegionsInfoForSingleTable`, `memtableRetriever.getRegionsInfoForTable`, `memtableRetriever.setDataForTiKVRegionStatus`, `memtableRetriever.setNewTiKVRegionStatusCol`
- **`CSD2b`（7）**：
  - `pkg/store/helper/helper.go` (1): `Helper.GetPDRegionStats`
  - `pkg/executor/memtable_reader.go` (3): `tikvRegionPeersRetriever.isUnexpectedStoreID`, `tikvRegionPeersRetriever.packTiKVRegionPeersRows`, `tikvRegionPeersRetriever.retrieve`
  - `pkg/executor/infoschema_reader.go` (3): `tableStorageStatsRetriever.initialize`, `tableStorageStatsRetriever.retrieve`, `tableStorageStatsRetriever.setDataForTableStorageStats`
- **`CSD3`（9）**：
  - `pkg/executor/infoschema_reader.go` (9): `calRemainInfoForAnalyzeStatus`, `dataForAnalyzeStatusHelper`, `getRemainDurationForAnalyzeStatusHelper`, `memtableRetriever.setDataForAnalyzeStatus`, `checkRule`, `decodeTableIDFromRule`, `memtableRetriever.setDataForAttributes`, `tableOrPartitionNotExist`, `memtableRetriever.setDataFromResourceGroups`
- **`CSD4`（14）**：
  - `pkg/store/helper/helper.go` (3): `Helper.FetchHotRegion`, `Helper.FetchRegionTableIndex`, `Helper.ScrapeHotInfo`
  - `pkg/executor/infoschema_reader.go` (2): `memtableRetriever.setDataForHotRegionByMetrics`, `memtableRetriever.setDataForTiDBHotRegions`
  - `pkg/executor/memtable_reader.go` (9): `hotRegionsHistoryRetriver.getHotRegionRowWithSchemaInfo`, `hotRegionsHistoryRetriver.initialize`, `hotRegionsHistoryRetriver.retrieve`, `hotRegionsHistoryRetriver.startRetrieving`, `hotRegionsResponseHeap.Len`, `hotRegionsResponseHeap.Less`, `hotRegionsResponseHeap.Pop`, `hotRegionsResponseHeap.Push`, `hotRegionsResponseHeap.Swap`
- **`CSD5`（5）**：
  - `pkg/store/driver/tikv_driver.go` (1): `tikvStore.GetLockWaits`
  - `pkg/executor/infoschema_reader.go` (4): `dataLockWaitsTableRetriever.retrieve`, `TiFlashSystemTableRetriever.dataForTiFlashSystemTables`, `TiFlashSystemTableRetriever.initialize`, `TiFlashSystemTableRetriever.retrieve`
- **`CSD6`（4）**：
  - `pkg/executor/infoschema_reader.go` (1): `memtableRetriever.dataForTiDBClusterInfo`
  - `pkg/executor/memtable_reader.go` (3): `clusterConfigRetriever.retrieve`, `fetchClusterConfig`, `parseFailpointServerInfo`
- **`CSD7a`（11）**：
  - `pkg/executor/memtable_reader.go` (11): `clusterServerInfoRetriever.retrieve`, `clusterLogRetriever.close`, `clusterLogRetriever.getRuntimeStats`, `clusterLogRetriever.initialize`, `clusterLogRetriever.retrieve`, `clusterLogRetriever.startRetrieving`, `logResponseHeap.Len`, `logResponseHeap.Less`, `logResponseHeap.Pop`, `logResponseHeap.Push`, `logResponseHeap.Swap`
- **`CSD8a`（1）**：
  - `pkg/executor/infoschema_reader.go` (1): `memtableRetriever.dataForTableTiFlashReplica`（`go-exception: DEF.MPP`）
- **`CSD8c`（5）**：
  - `pkg/executor/infoschema_reader.go` (5): `memtableRetriever.setDataForClusterMemoryUsage`, `memtableRetriever.setDataForClusterMemoryUsageOpsHistory`, `memtableRetriever.setDataForClusterProcessList`, `memtableRetriever.setDataForClusterTrxSummary`, `memtableRetriever.setDataFromClusterIndexUsage`（`go-exception: X`）

---

## §7 关块核对与迁入 `D12.15` 函数清单（CONSTITUTION §4.2）

`D12.13` 保留范围内的 161 个函数已在 `core-8-tables`、`infoschema-static-meta`、`runtime-local-diag`、`cluster-storage-diag` 与 `stmtsummary-v1` 五个部分全部收敛。关块时将以下 158 个未在本块交付的函数明确移交至具名后续块（均无静默丢弃）：

- **移交 `D14.2`（51 个函数）**：`pkg/executor/slow_query.go`（41 个，`INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY`，由 `D14.2 O-3a/O-3b` 实现）与 `pkg/executor/stmtsummary.go` 持久化 v2 路径（10 个：`stmtSummaryRetrieverV2.*`、`newRowsReader`、`rowsReader.{pull,close}`、`buildTimeRanges`，由 `D14.2 O-2` 实现）。
- **移交新建后续块 `D12.15`（107 个函数 + `fetch_resolving_locks` `#1264` 临时桩）**：负责人于 2026-12-20 批准选项 B（DM 卡片 `6050facb`：以后移植，不作为永久不移植项），同时维护者将 `D12.12 Slice 5b`（`tracker#355`）转入的 33 个集群/Placement `SHOW` 读取函数一并划归 `D12.15`。按 CONSTITUTION §4.2 逐函数列明如下。

### §7.1 A 组：Prometheus 诊断表（74 个函数，迁入 `D12.15`）

共同前置原因：依赖外部 Prometheus HTTP API（PromQL 查询与 `METRICS_SCHEMA` 视图/规则）及 `D06.6` `METRICS_SCHEMA` 表定义与 `D10.11` 对应谓词提取器；负责人 2026-12-20 批准（DM 卡片 `6050facb`，选项 B）在后续块 `D12.15` 移植。

#### `pkg/executor/metrics_reader.go`（7 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `MetricRetriever.retrieve` | 54 | 查询 `METRICS_SCHEMA.*` 监控视图主入口，依赖 Prometheus PromQL 客户端 |
| `MetricRetriever.queryMetric` | 96 | 执行 Prometheus range query 并解析时间序列样本 |
| `MetricRetriever.getQueryRange` | 138 | 构造 Prometheus 查询时间窗口与步长（`MetricTableExtractor`） |
| `MetricRetriever.genRows` | 144 | 将 Prometheus 矩阵样本转为 `METRICS_SCHEMA` 行集 |
| `MetricRetriever.genRecord` | 158 | 将单个 Prometheus 样本点格式化为 `Datum` 行 |
| `MetricsSummaryRetriever.retrieve` | 196 | 查询 `INFORMATION_SCHEMA.METRICS_SUMMARY`，聚合 Prometheus 指标分位数 |
| `MetricsSummaryByLabelRetriever.retrieve` | 273 | 查询 `INFORMATION_SCHEMA.METRICS_SUMMARY_BY_LABEL`，按标签聚合 Prometheus 指标 |

#### `pkg/executor/inspection_common.go`（1 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `inspectionRuleRetriever.retrieve` | 37 | 查询 `INFORMATION_SCHEMA.INSPECTION_RULES`，返回 `inspection` 与 `summary` 诊断规则目录 |

#### `pkg/executor/inspection_summary.go`（1 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `inspectionSummaryRetriever.retrieve` | 412 | 查询 `INFORMATION_SCHEMA.INSPECTION_SUMMARY`，对 `METRICS_SCHEMA` 规则表执行内部 SQL 汇总 |

#### `pkg/executor/inspection_profile.go`（25 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `metricValueType.String` | 78 | `INSPECTION` 火焰图/调用树指标值类型（duration/count）名称格式化 |
| `metricValue.getValue` | 89 | 读取 `profileBuilder` 从 `METRICS_SCHEMA` 拉取的聚合指标值 |
| `metricValue.getComment` | 110 | 生成 `profileBuilder` 节点注释（调用次数与耗时占比） |
| `metricNode.getName` | 137 | 返回 `profileBuilder` 指标节点名称 |
| `metricNode.getValue` | 148 | 计算 `profileBuilder` 指标节点汇总值 |
| `metricNode.getLabelValue` | 159 | 按标签过滤提取 `profileBuilder` 指标节点值 |
| `metricNode.queryRowsByLabel` | 168 | 通过 `METRICS_SCHEMA` 内部 SQL 查询带标签的指标行 |
| `metricNode.initializeMetricValue` | 199 | 初始化 `profileBuilder` 指标节点的 Prometheus 采样值 |
| `NewProfileBuilder` | 300 | 构造 `INSPECTION` 性能剖析图构建器（依赖 `METRICS_SCHEMA`） |
| `profileBuilder.Collect` | 328 | 并发采集整棵诊断树所需的 Prometheus 指标 |
| `profileBuilder.Build` | 346 | 将采集到的指标树渲染为 DOT 性能图 |
| `profileBuilder.getNameID` | 351 | 为 DOT 图节点分配唯一稳定 ID |
| `profileBuilder.init` | 361 | 初始化 `profileBuilder` 颜色/阈值配置与节点映射 |
| `profileBuilder.GetTotalValue` | 390 | 汇总根节点总耗时用于百分比标注 |
| `profileBuilder.GetMaxNodeValue` | 403 | 计算最大节点值用于热力着色归一化 |
| `profileBuilder.traversal` | 435 | 深度优先遍历指标树并生成节点与边 |
| `profileBuilder.addNodeEdge` | 479 | 向 DOT 图追加父子节点边与占比标签 |
| `profileBuilder.addNode` | 503 | 向 DOT 图写入单个性能节点 |
| `profileBuilder.addNodeDef` | 531 | 输出节点样式与指标汇总文本 |
| `profileBuilder.addEdge` | 546 | 输出有向边属性（线宽/耗时） |
| `profileBuilder.ignoreFraction` | 560 | 过滤占比低于阈值的细碎节点 |
| `profileBuilder.formatValueByTp` | 565 | 按指标类型格式化耗时或计数 |
| `profileBuilder.dotColor` | 589 | 按节点耗时比例计算 DOT RGB 颜色 |
| `profileBuilder.genTiDBGCTree` | 640 | 构造 TiDB GC 诊断指标树 |
| `profileBuilder.genTiDBQueryTree` | 655 | 构造 TiDB Query 诊断指标树 |

#### `pkg/executor/inspection_result.go`（40 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `inspectionName.name` | 71 | 返回 `INSPECTION_RESULT` 子检查器名称 |
| `inspectionFilter.enable` | 75 | 按 `InspectionResultTableExtractor` 过滤待执行的诊断规则 |
| `inspectionResultRetriever.retrieve` | 117 | 查询 `INFORMATION_SCHEMA.INSPECTION_RESULT` 主入口，串联各项诊断规则 |
| `configInspection.inspect` | 213 | 集群配置一致性与合规性诊断入口 |
| `configInspection.inspectDiffConfig` | 220 | 比对同类型节点配置差异（依赖内部 SQL 查询 `CLUSTER_CONFIG`） |
| `configInspection.inspectCheckConfig` | 301 | 校验 TiDB/TiKV/PD 关键配置项阈值 |
| `configInspection.checkTiKVBlockCacheSizeConfig` | 369 | 校验 TiKV `block-cache.capacity` 与主机内存比例 |
| `configInspection.convertReadableSizeToByteSize` | 431 | 解析人类可读容量配置字符串为字节数 |
| `versionInspection.inspect` | 454 | 检查集群各节点版本一致性 |
| `nodeLoadInspection.inspect` | 480 | 节点 CPU/内存/磁盘/Swap 负载诊断入口 |
| `inspectVirtualMemUsage.genSQL` | 494 | 生成查询 `CLUSTER_LOAD` 虚拟内存使用率的内部 SQL |
| `inspectVirtualMemUsage.genResult` | 499 | 判定虚拟内存使用率是否超阈值并生成诊断项 |
| `inspectVirtualMemUsage.getItem` | 511 | 返回虚拟内存检查项名称 |
| `inspectSwapMemoryUsed.genSQL` | 517 | 生成查询 `CLUSTER_LOAD` Swap 使用量的内部 SQL |
| `inspectSwapMemoryUsed.genResult` | 522 | 判定 Swap 使用量并生成诊断项 |
| `inspectSwapMemoryUsed.getItem` | 533 | 返回 Swap 检查项名称 |
| `inspectDiskUsage.genSQL` | 539 | 生成查询 `CLUSTER_LOAD` 磁盘使用率的内部 SQL |
| `inspectDiskUsage.genResult` | 544 | 判定磁盘使用率超限并生成诊断项 |
| `inspectDiskUsage.getItem` | 556 | 返回磁盘使用率检查项名称 |
| `inspectCPULoad.genSQL` | 565 | 生成查询 `CLUSTER_LOAD` CPU 负载的内部 SQL |
| `inspectCPULoad.genResult` | 573 | 判定 CPU 负载超限并生成诊断项 |
| `inspectCPULoad.getItem` | 585 | 返回 CPU 负载检查项名称 |
| `criticalErrorInspection.inspect` | 589 | 关键错误与宕机事件诊断入口（依赖 `METRICS_SCHEMA`） |
| `criticalErrorInspection.inspectError` | 594 | 查询 Prometheus 关键错误计数器增量 |
| `criticalErrorInspection.inspectForServerDown` | 663 | 查询 `METRICS_SCHEMA.up` 判定节点重启/宕机 |
| `thresholdCheckInspection.inspect` | 723 | 指标阈值检查总入口（依赖 `METRICS_SCHEMA`） |
| `thresholdCheckInspection.inspectThreshold1` | 739 | 一类绝对值阈值检查（延迟/错误/队列等 `METRICS_SCHEMA` 表） |
| `thresholdCheckInspection.inspectThreshold2` | 864 | 二类时间分布/占比阈值检查 |
| `compareStoreStatus.genSQL` | 1054 | 生成比对 TiKV Store 状态的 `METRICS_SCHEMA` 内部 SQL |
| `compareStoreStatus.genResult` | 1076 | 判定 Store 间负载倾斜并生成诊断项 |
| `compareStoreStatus.getItem` | 1095 | 返回 Store 均衡检查项名称 |
| `checkRegionHealth.genSQL` | 1101 | 生成查询 Region 健康度的 `METRICS_SCHEMA` 内部 SQL |
| `checkRegionHealth.genResult` | 1107 | 判定不健康 Region 数量并生成诊断项 |
| `checkRegionHealth.getItem` | 1123 | 返回 Region 健康检查项名称 |
| `checkStoreRegionTooMuch.genSQL` | 1129 | 生成查询单 Store Region 数量的 `METRICS_SCHEMA` 内部 SQL |
| `checkStoreRegionTooMuch.genResult` | 1134 | 判定单 Store Region 过多并生成诊断项 |
| `checkStoreRegionTooMuch.getItem` | 1149 | 返回 Store Region 数量检查项名称 |
| `thresholdCheckInspection.inspectThreshold3` | 1153 | 三类自定义规则（Store 对比/Region 健康/Region 数量）调度入口 |
| `checkRules` | 1176 | 统一执行 `thresholdCheckRule` 列表并汇总诊断结果 |
| `thresholdCheckInspection.inspectForLeaderDrop` | 1196 | 查询 `METRICS_SCHEMA.tikv_raftstore_region_count` 检测 Leader 骤降 |

### §7.2 B 组：集群 / Placement / Affinity `SHOW` 读取（33 个函数，迁入 `D12.15`）

共同前置原因：原属 `D12.12 Slice 5b` 遗留只读 `SHOW` 集群调度与 Placement 规则语句（`tracker#355` 改挂 `D12.13`），均依赖 PD HTTP 调度/Placement/Affinity API，维护者决定与 A 组一并迁入 `D12.15`（对应 `crates/executor/src/builder.rs build` 临时桩改标 `D12.15`）。

#### `pkg/executor/show.go`（9 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `ShowExec.fetchShowDistributions` | 2124 | `SHOW TABLE ... REGIONS / DISTRIBUTIONS` 分布查询，依赖 PD 调度信息 |
| `ShowExec.fetchShowTableRegions` | 2169 | `SHOW TABLE ... REGIONS` 主入口，汇总表/分区/索引 Region 分布 |
| `ShowExec.fetchSchedulingInfo` | 2247 | 向 PD 查询 Region 调度状态与 pending peer 信息 |
| `getTableRegions` | 2300 | 按表/分区键范围查询 TiKV Region 列表 |
| `getTableIndexRegions` | 2313 | 按索引键范围查询 TiKV Region 列表 |
| `ShowExec.fillDistributionsToChunk` | 2326 | 将表分布结果写入 `SHOW DISTRIBUTIONS` 输出 Chunk |
| `ShowExec.fillRegionsToChunk` | 2345 | 将 Region 元数据与调度信息写入 `SHOW TABLE REGIONS` 输出 Chunk |
| `ShowExec.fetchShowDistributionJobs` | 2475 | `SHOW DISTRIBUTION JOBS`，查询 PD 分布任务状态 |
| `fillDistributionJobToChunk` | 2514 | 将分布任务行写入输出 Chunk |

#### `pkg/executor/show_affinity.go`（1 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `ShowExec.fetchShowAffinity` | 31 | `SHOW AFFINITY`，依赖 PD Affinity Group 元数据与 HTTP 查询 |

#### `pkg/executor/show_placement.go`（23 个）

| Go 符号 | Go 行号 | 迁入 `D12.15` 原因 |
|---|---|---|
| `showPlacementLabelsResultBuilder.AppendStoreLabels` | 47 | `SHOW PLACEMENT LABELS` 汇总 TiKV Store 标签集合 |
| `showPlacementLabelsResultBuilder.BuildRows` | 82 | 构造 `SHOW PLACEMENT LABELS` 排序输出行 |
| `showPlacementLabelsResultBuilder.sortMapKeys` | 103 | 对 Store 标签键做确定性字典序排序 |
| `ShowExec.fetchShowPlacementLabels` | 113 | `SHOW PLACEMENT LABELS` 主入口，依赖 PD Store 标签查询 |
| `ShowExec.fetchShowPlacementForDB` | 140 | `SHOW PLACEMENT FOR DATABASE` 查询数据库级 Placement 规则 |
| `ShowExec.fetchShowPlacementForTable` | 169 | `SHOW PLACEMENT FOR TABLE` 查询表级 Placement 规则 |
| `ShowExec.fetchShowPlacementForPartition` | 193 | `SHOW PLACEMENT FOR TABLE ... PARTITION` 查询分区级 Placement 规则 |
| `ShowExec.fetchShowPlacement` | 243 | `SHOW PLACEMENT` 主入口，汇总 Policy/DB/Table/Partition 规则与调度进度 |
| `ShowExec.fetchAllPlacementPolicies` | 260 | 枚举所有 Placement Policy 定义 |
| `ShowExec.fetchRangesPlacementPlocy` | 272 | 汇总范围 Placement 规则及调度状态 |
| `ShowExec.fetchAllDBPlacements` | 302 | 枚举带 Placement 规则的数据库 |
| `ShowExec.fetchDBScheduleState` | 334 | 聚合数据库下各表/分区的 PD 调度完成状态 |
| `ShowExec.fetchAllTablePlacements` | 358 | 枚举带 Placement 规则的表与分区 |
| `ShowExec.getDBPlacement` | 432 | 获取数据库直接关联的 Placement 选项 |
| `ShowExec.getTablePlacement` | 436 | 获取表级 Placement 选项（含继承解析） |
| `ShowExec.getPartitionPlacement` | 440 | 获取分区级 Placement 选项 |
| `ShowExec.getPolicyPlacement` | 453 | 解析 Placement Policy 名称对应的选项 |
| `ShowExec.fetchTableScheduleStateByTableID` | 467 | 按表 ID 查询 PD Placement 调度状态 |
| `fetchScheduleState` | 486 | 查询指定键范围在 PD 的 Placement 调度状态 |
| `fetchPartitionScheduleState` | 499 | 查询单分区的 Placement 调度状态 |
| `fetchTablePartitionScheduleState` | 503 | 聚合分区表全部分区的调度状态 |
| `fetchTableScheduleState` | 520 | 聚合非分区表的调度状态 |
| `accumulateState` | 535 | 合并多个 Region 范围的 Placement 调度状态（PENDING/INPROGRESS/SCHEDULED） |

### §7.3 遗留临时桩（`#1264`）

- `crates/executor/src/infoschema_reader.rs` `fetch_resolving_locks`（`blocked-by:D12.15`，`temporary`）：`INFORMATION_SCHEMA.DATA_LOCK_WAITS` 中 `resolving_locks` 依赖 `client-rust` 暴露 `LockResolver.Resolving()`（追踪见 `#1264`），随 `D12.13` 关块一并挂入 `D12.15`。
