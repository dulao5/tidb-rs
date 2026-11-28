# D06.5 schema 同步与 domain：spec

块 D06.5（ROADMAP P2 L4）：`pkg/domain`（tracker `func_blocks.tsv` 登记 `363` 个函数）与 `pkg/ddl/schemaver` 的节点侧同步协议。核心 crate 为 `tidb-domain`（`crates/domain`，N0 层级 `rank 12`）。

当前状态：
- **第 1 部分（VS1-17）** 与 **实例级 Plan Cache**：已在 `crates/domain` 落地（`Domain` 的 schema 加载器 `loadInfoSchema` / `tryLoadSchemaDiffs` / `fetch*` 与 `InstancePlanCache` 共 21 个 Go 函数；另含 1 个暂由 `D07.1` MVCC 阻塞的 `getTimestampForSchemaVersionWithNonEmptyDiff` 占位桩），目前仍由 PoC `crates/poc/domain` 同步循环在每轮 reload 同一时间戳上驱动。
- **第 3 部分（`#539` / `#521`）**：`mysql.global_variables` 与 `mysql.tidb` 的 sysvar 缓存同步已在 `crates/poc/domain/src/sysvar_loader.rs` 接入全模式会话（含 `off` 模式），新会话按集群全局值初始化并在失败时自动 fail-safe 回退 PoC。
- **第 2 部分（Part 2a–2g，本文新增与统合部分）**：定义 `SchemaValidator` / `SchemaChecker`、`InfoSyncer`、主循环 `loadSchemaInLoop`、5 条 etcd watch、控制面隔离（`#545` / `#542` Parts 2–4 / `#481`）、混合集群滚动升级防护（N11 §4.3）、新栈 MDL 上报（`#252` / `#549`）、`PocStorage` 退役与完整 PoC 同步循环切流下线计划，以及 `#483` / `#481` / `#560` 故障与大表规模验证方案。

---

## 前置已确认决策与既有约束（非本 spec 待定项）

本节汇总已经由负责人或既定架构规范确认、本 spec 直接遵循的约束，**不列入** §7.1 的待定清单：

1. **新栈读语句不查 lease、autocommit 不登记 MDL、点查用 MaxTS（`#146` / `#252` `go-gap`，2026-11-15 负责人确认，[rulings.toml](../../docs/testing/rulings.toml) `R13`）**：新栈执行路径严格按 Go v8.5.8 移植，只读语句提交前不查 `SchemaChecker`，autocommit 读与 `EXECUTE` 不登记 MDL，PK / 唯一键点查使用 `MaxTS`；`SchemaValidator` 在 PoC 退役前仍通过健康态/准入接口保护原型与双轨路由，在 `tidb-domain` 内部按 Go 原逻辑维护供 DDL / 未来写入或诊断复用。
2. **仅保留 InfoSchema v2 与 `tidb_schema_cache_size = 0`（[D06.3 spec](../D06.3-infoschema/spec.md) §1.2、§5.6，`rulings.toml` `R9`）**：v1 永不移植；`enableV2` 恒为真，无 v1/v2 切换分支；`tidb_schema_cache_size = 0` 表示 v2 缓存容量不设上限（SIEVE 仅在非零配置时淘汰表对象）。
3. **SysVar 缓存全模式启用与首载 fail-safe（`#539` / `#521`，2026-11-27 维护者确认，见 §2.0.4）**：在所有 `--new-stack` 模式（包括 `off`）启动 `SysVarSync`；启动时读不到 `mysql.global_variables` 不阻止节点启动；rebuild 阶段暂不执行带全局写/PD 副作用的 `SetGlobal` 钩子（`#537` 跟进）。
4. **运行时控制面设计、`/tidb/server_id` 租约与停机序（`#542` / 已合入 spec PR `#545`、`runtime-control.md` & 待合入实现 PR `#562`）**：
   - `#545`（`N3-A1` `runtime-control.md` 规范已合入 `main`）确立了：控制面与专用轻量 `ctrl_kv` 隔离至 2 线程 `ControlRuntime`（`tidb-rs-ctrl`）、`SysVarSync::rebuild` 对 5 个只读全局内存/OOM 原子量执行白名单同步、`/tidb/server_id/<id>`（12h TTL / 5m keepalive / 6h 失联全断连）与 `globalconn` 连接 ID 编码，以及优雅停机 5 步序；
   - PR `#562`（`#542` Part 1，已评审通过待合入 `main`）正在落地 `KILL` / `KillCancel` / `ExecType::TypeKill` RPC、PoC `poc-domain` 的 `ServerIdLease`、even `globalconn` 分配与 panic 日志接线；
   - `ControlRuntime`、`ctrl_kv` 与 `SysVarSync::rebuild` 5 变量白名单属于后续 **`#542` Parts 2–4**（尚未在 `main` 落地，为本 spec Part 2f / `T2f` 的前置依赖）。
5. **版本字符串与 SemVer 协议兼容（`rulings.toml` `R35`）**：`ServerInfo.version` 使用 `8.0.11-TiDB-v8.5.8+tidb-rs.<short>` 构建元数据格式，确保 Go `detectAndUpdateJobVersionOnce`（`pkg/ddl/ddl.go:1002-1048`）识别为 `>= 8.4.0` 而维持集群 DDL job v2 协议正常运作。
6. **PoC 显式只读事务与 `#549` / `#550` 现状**：`#547` 在原型会话引入显式只读事务（`crates/poc/session/src/txn.rs:2`），已合入 `main` 的 `#550` 已经为原型与新栈的活跃只读事务/非 MaxTS 语句**完整实现了 `minstartts` 上报与 `9006`/`9001` 可见性检查**（`StartTsGuard`，[D05.4 spec](../D05.4-sessiontxn/spec.md) §6.5 第 2 条）；`#549` 目前**仅第 1 条（PoC 显式事务不向集群登记/上报 MDL）仍未关闭**，将在本 spec **Part 2e** 合并扫描及 `D12.12` 新栈接管显式事务后彻底消除。

---

## 1. 现状、范围、分层与全量函数分类

### 1.1 当前生产同步循环（`poc-domain`）与已接能力盘点

在 `crates/domain` 完全接管前，生产模式的集群同步由 `crates/poc/domain` 承担，并由 `crates/poc/server/src/main.rs:481-618` 编排启停。截至目前，已有 4 项已合入能力与 1 项待合入 PR（`#562`）：

| 能力 | 对应来源 & 状态 | Rust 现有实现 | 核心机制、etcd 键与约束 |
|---|---|---|---|
| **Schema 同步、Lease 安全与路由兜底** | `ADR 0005`, `#136`, `#475`, `#483`（已合入） | `crates/poc/domain/src/{sync.rs,registry.rs,schema_validator.rs,serverinfo.rs,ported_domain.rs}`；`crates/poc/session/src/{lib.rs,router/mod.rs}` | • 注册 `/tidb/server/info/<ddl_id>` 与 `/tidb/ddl/all_schema_versions/<ddl_id>`（90s session lease，每 30s keepalive）；<br>• `SchemaValidator` 精简版（无 delta 队列，因 PoC 固定开启 MDL）：按 TSO 物理时钟计 `lease - 1ms`（默认 `45s`）；`watchdog` 每 `100ms` 检查 `max_staleness >= lease`，先置停准入并换 epoch，再 revoke lease；<br>• `#475`/`#483` 准入门控：`Registry::new_stack_schema_version(now)` 同时校验已注册、etcd lease 证明存活、已完成至少一轮完整周期、validator 运行中、schema lease 未过期、未达注销边缘且 `ported_reload_failed == false`（由 `ported_reloaded` 更新）。任一条件不满足时路由器第 0 步将普通与双边准备语句送回 PoC（`Reason::SchemaLease`），仅新栈准备的 `EXECUTE` 报 `1235` 并于恢复后自动回新栈（无需重连/重 PREPARE）；切换状态仅在 `running ↔ paused` 翻转时各记 1 行日志，避免按语句刷屏；<br>• 同步循环每轮取 1 个 TSO 同时加载 PoC schema 与调用 `Domain::reload_at(ts)`。 |
| **SysVar 缓存同步** | `#521` / `#539`（已合入） | `crates/poc/domain/src/sysvar_loader.rs`, `crates/systable/src/sysvar_cache.rs`, `crates/poc/session/src/router/newstack.rs` | • 在独立 OS 线程运行 `tidb_systable::session_io::load_sys_var_cache_loop`，搭配 tokio 任务 watch `/tidb/sysvars`（1–30s 退避重连）+ `30s` 定时兜底；<br>• 单次快照扫描 `mysql.global_variables` 与 `mysql.tidb`，填充 `SysVarCache` 与 `tidb_table`；<br>• 启动首载失败不致命（`tidbrs_sysvar_cache_loaded = 0`），新栈会话在首次加载前退回 PoC；`off` 模式在缓存未建立前使用编译默认值。详见 §2.0.4。 |
| **权限表加载与实时重载** | `#480`（D04.1 Part 5，已合入） | `crates/poc/domain/src/privilege_loader.rs`, `crates/privilege/` | • 启动时在单一 TSO 快照加载 **9 张表**（8 张权限表：`mysql.user`、`mysql.global_priv`、`mysql.db`、`mysql.tables_priv`、`mysql.columns_priv`、`mysql.global_grants`、`mysql.default_roles`、`mysql.role_edges`，外加 `mysql.global_variables` 的 `default_password_lifetime`，`privilege_loader.rs:408-417`），首载失败即中止启动（fail-closed）；<br>• 监听 `/tidb/privilege`（连接/重连后立即重载；5ms 窗口最多 128 事件合并；重连指数退避 1–30s），并带 `600s`（有 etcd）/ `300s`（无 etcd）周期兜底及 `/tidb/sysvars` 30s 辅助刷新；<br>• 瞬时失败保留上一份 `ArcSwap<MySQLPrivilege>` 快照。 |
| **`minstartts` 上报与 `9006/9001` 可见性** | `#550`（N11 §4.1, ADR 0008，已合入） | `crates/poc/domain/src/min_start_ts.rs`, `crates/poc/domain/src/sync.rs:756-809`, `crates/store/src/driver/safepoint.rs`, `crates/poc/session/src/router/newstack.rs:186` | • `MinStartTsTracker` + RAII `StartTsGuard` 追踪活跃 `start_ts`（排除 `0` 和 `u64::MAX`），覆盖 PoC 显式只读事务、PoC 活跃读语句与新栈 `TrackedOracle`；<br>• 注册后每 `30s` 上报 `/tidb/server/minstartts/<ddl_id>`（绑定同个 90s session lease），按 Go `now_ms - tidb_gc_max_wait_time * 1000`（默认 `86400s`，从 `SysVarCache` 实时读取）截取下界；<br>• `SafePointCache` 每 `10s`（失败 `1s`）拉取 `/tidb/store/gcworker/saved_safe_point`，`check_visibility` 对早于 safepoint 报 `9006`、缓存超 `99s` 未刷新报 `9001`。 |
| **`server_id` 租约与 6h 看门狗** | `#542` Part 1 / PR `#562`（已评审待合入） | `crates/poc/domain/src/server_id.rs`（PR `#562` 分支） | • 抢占 `/tidb/server_id/<id>`（`CreateRevision == 0`，12h TTL，5m keepalive，优先在 `[1, 2047]` 选 32 位 ID，耗尽或冲突 3 次升级 64 位；对应 Go `server_id` 11 个方法中的 **10** 个，省略 Go ldflag 测试函数 `initByLDFlagsForGlobalKill`）；<br>• 连续 `6h`（`lostConnectionToPDTimeout`）失联触发 `KillAllConnections()` 并标记 `lost_connection_to_pd = true` 拒绝新连接 accept，每 `10s` 探测恢复；优雅停机显式 `lease_revoke` 释放 `/tidb/server_id/<id>`；同时支持 `ServerInfo.disable_rpc = !has_status_server`。 |

### 1.2 `D06.5` 全量 363 函数（21 个文件）分类与 Phase 3 `converge` 目标

依据 tracker `data/func_blocks.tsv`（`block = D06.5`），共登记 **363** 个 Go v8.5.8 函数，分布于 21 个源码文件。为确保 `A + C` 与 Phase 3 实际可实现的 `converge.py` 目标严格一致，凡在 `D06.5` 中暂缓移植或归属后续/写路径的函数（如 `BindHandle`/`LoadBindInfoLoop` 归 `D13.2`、`StatsHandle`/`CreateStatsHandle` 归 `D11.2`、`SysSessionPool` 归 `D12.12`、`DDL` 归 `X` 等）均**归入 `(D)` 并注明迁移归属**，不虚增 `(C)`。下表实现 **`21 (A) + 125 (C) + 217 (D) = 363`** 的无重叠精确闭合（Phase 3 `converge.py` 总目标 **`A + C = 146`**），并同步标出当前 `crates/poc/domain` (+ PR `#562`) 原型 `(B)` 与 `(C)` 的替代关系：

| Go 文件 | 总数 | `(A)` 已在 `crates/domain` | `(C)` 本 spec 移植到 `crates/domain` | `(D)` `X` / 延迟块 / 豁免 | 说明（`(B)` 原型与逐项拆分明细） |
|---|--:|--:|--:|--:|---|
| `pkg/domain/domain.go` | 144 | **21** | **51** | **72** | • **`(A)` 21**：schema load **17**（`NewDomain` + `VS1-17` 已配对 `15` 个 + `getFlashbackStartTSFromErrorMsg`）+ `plan_cache.rs` **4**（`InitInstancePlanCache`, `GetInstancePlanCache`, `planCacheMetricsAndVars`, `planCacheEvictTrigger`）；<br>• **`(C)` 51**（全部在 Part 2 落地 `crates/domain`）：<br>  - `getTimestampForSchemaVersionWithNonEmptyDiff` 去桩 **1**（Part 2g）；<br>  - schema loop/lifecycle **9**（`loadSchemaInLoop`, `mustRestartSyncer`, `mustReload`, `isClose`, `Close`, `Init`, `Start`, `GetSchemaLease`, `IsLeaseExpired`）；<br>  - MDL loop **2**（`refreshMDLCheckTableInfo`, `mdlCheckLoop`）；<br>  - 句柄与生命周期助手 **10**（`EtcdClient`, `GetEtcdClient`, `GetPDClient`, `GetPDHTTPClient`, `InfoSyncer`, `GetScope`, `SysProcTracker`, `SetOnClose`, `deferFn.add`, `deferFn.check`）；<br>  - keepers **2**（`infoSyncerKeeper`, `topologySyncerKeeper`）；<br>  - 权限加载 **5**（`LoadPrivilegeLoop`, `decodePrivilegeEvent`, `batchReadMoreData`, `privReloadEvent`, `PrivilegeHandle`）；<br>  - server ID **11**（`ServerID`, `IsLostConnectionToPD`, `NextConnID`, `ReleaseConnID`, `initByLDFlagsForGlobalKill` [Rust 中作 L2 no-op], `retrieveServerIDSession`, `acquireServerID`, `releaseServerID`, `proposeServerID`, `refreshServerIDTTL`, `serverIDKeeper`）；<br>  - replica check **2**（`closestReplicaReadCheckLoop`, `checkReplicaRead`）；<br>  - 运行时看门狗与系统进程追踪 **7**（`ExpensiveQueryHandle`, `MemoryUsageAlarmHandle`, `ServerMemoryLimitHandle`, `SysProcesses.{Track,UnTrack,GetSysProcessList,KillSysProcess}`）；<br>  - Plan Cache 过期时间戳 **2**（`ExpiredTimeStamp4PC`, `SetExpiredTimeStamp4PC`）；<br>• **`(B)` PoC 原型已覆盖其中**：`loadSchemaInLoop`/`mustRestartSyncer`/`mustReload`/`refreshMDLCheckTableInfo`/`mdlCheckLoop`/`LoadPrivilegeLoop`/`decodePrivilegeEvent`/`batchReadMoreData` 与 PR `#562` `server_id.rs` 的 **10/11** `server_id` 方法（不含 `initByLDFlagsForGlobalKill`）；<br>• **`(D)` 72 精确明细（`4 + 2 + 25 + 3 + 13 + 3 + 3 + 19 = 72`）**：<br>  - DDL 执行与 owner **4**（`DDL`, `DDLExecutor`, `SetDDL`, `DDLNotifier` → `X`）；<br>  - DistTask **2**（`InitDistTaskLoop`, `distTaskFrameworkLoop` → `X`）；<br>  - Stats **25**：**23** 个写路径/Owner/AutoAnalyze 函数（含 `Domain.dumpColStatsUsageWorker`, `StatsUpdating`, `SetStatsUpdating`, `LoadAndUpdateStatsLoop`, `UpdateTableStatsLoop`, `{enable,disable}StatsOwner`, `quitStatsOwner`, `StartLoadStatsSubWorkers`, `newOwnerManager`, `initStats`, `loadStatsWorker`, `asyncLoadHistogram`, `indexUsageWorker`, `gcStatsWorker*`, `deltaUpdateTickerWorker*`, `autoAnalyzeWorker`, `analyzeJobsCleanupWorker`, `CheckAutoAnalyzeWindows`, `StopAutoAnalyze`, `isAnalyzeTableSQL` → `X`）+ **2** 个延迟归 **`D11.2`**（`StatsHandle`, `CreateStatsHandle`）；<br>  - SQL Binding **3** 延迟归 **`D13.2`**（`BindHandle`, `LoadBindInfoLoop`, `globalBindHandleWorkerLoop`）；<br>  - Plan Replayer / Extract / Historical Stats / Dump GC **13**（`Setup*`×4, `Get*Handle/Worker/Checker`×4, `Start*`×2, `DumpFileGcCheckerLoop`, `DisablePlanReplayerBackgroundJob4Test`, `DisableDumpHistoricalStats4Test` → `X`）；<br>  - 权限写路径广播 **3**（`NotifyUpdateAllUsersPrivilege`, `NotifyUpdatePrivilege`, `notifyUpdatePrivilege` → `X`）；<br>  - TopN 慢查询内存环 **3**（`LogSlowQuery`, `ShowSlowQuery`, `topNSlowQueryLoop`，见 §7.1 `D06.5-SlowQ` 归 `D14.2`/`X`）；<br>  - 其余 **19**：**1** 个延迟归 **`D12.12`**（`SysSessionPool`）+ **18** 个 `X`/豁免（`AutoIDClient`, `GetGlobalConfigSyncer`, `globalConfigSyncerKeeper`, `RunawayManager`, `ResourceGroupsController`, `SetResourceGroupsController`, `StartTTLJobManager`, `TTLJobManager`, `TelemetryLoop`, `LoadSigningCertLoop`, `initLogBackup`, `WatchTiFlashComputeNodeChange`, `sysFacHack`, `InitInfo4Test`, `NewMockDomain`, `init` ×3；注：`NotifyGlobalConfigChange` 属 `D06.7`，不在 `D06.5` 内）。 |
| `pkg/domain/schema_validator.go` | 12 | 0 | **12** | 0 | 全部在 Part 2a（VS1-17b）L1 移植；`(B)` PoC 已有其中 8 个（缺 `enqueue`, `containIn`, `findNewerDeltas`, `isRelatedTablesChanged`）。 |
| `pkg/domain/schema_checker.go` | 4 | 0 | **4** | 0 | 全部在 Part 2a（VS1-17b）L1 移植；`(B)` PoC 已有错误类型与重试常量。 |
| `pkg/domain/domainctx.go` | 1 | 0 | **1** | 0 | `GetDomain`（通过 `tidb-sessionctx` / `tidb-domain` 接口倒置在 Part 2c 落地，解除 `session.rs:962` 桩）。 |
| `pkg/domain/sysvar_cache.go` | 2 | 0 | **2** | 0 | `Domain.GetSessionCache`、`Domain.GetGlobalVar`（Part 2c 从 `ClusterGlobals` 迁入 `Domain`）；该文件其余 3 个解码/重建函数在 tracker 中属 `D06.7`。 |
| `pkg/domain/domain_sysvars.go` | 10 | 0 | **8** | **2** | • **`(C)` 8**：`initDomainSysVars`, `setStatsCacheCapacity`（未开 stats 时安全 no-op）, `setPDClientDynamicOption`, `setGlobalResourceControl`, `setLowResolutionTSOUpdateInterval`, `updatePDClient`, `getExternalTimestamp`, `changePDMetadataCircuitBreakerErrorRateThresholdRatio`；<br>• **`(D)` 2 归 `X`（只读写围栏）**：`setExternalTimestamp`（写 PD）、`changeSchemaCacheSize`（写 TiKV meta）。 |
| `pkg/domain/infosync/info.go` | 90 | 0 | **47** | **43** | • **`(C)` 47（Part 2b 节点成员、服务器信息、标签更新、`minstartts`、拓扑、内部会话与 Prometheus 发现）**：`ServerInfo.{clone,Marshal,Unmarshal,asTopologyInfo}`, `DynamicServerInfo.clone`, `{get,set}GlobalInfoSyncer`, `GlobalInfoSyncerInit`, `InfoSyncer.{init,SetSessionManager,GetSessionManager,StoreServerInfo,RemoveServerInfo,StoreTopologyInfo,GetAllTiDBTopology,GetMinStartTS,storeMinStartTS,RemoveMinStartTS,ReportMinStartTS,Done,TopologyDone,Restart,RestartTopology,newSessionAndStoreServerInfo,newTopologySessionAndStoreServerInfo,updateTopologyAliveness,getAllServerInfo,getServerInfoByID,getLocalServerInfo,cloneDynamicServerInfo,setDynamicServerInfo,getPrometheusAddr,getPrometheusAddrFromEtcd,getTiProxyServerInfo,getTiCDCServerInfo}`, `GetServerInfo`, `GetServerInfoByID`, `GetAllServerInfo`, **`UpdateServerLabel`**, `GetPrometheusAddr`, `GetTiProxyServerInfo`, `GetTiCDCServerInfo`, `getInfo`, `getServerInfo`, `StoreInternalSession`, `DeleteInternalSession`, `pdResponseHandler`；`(B)` PoC 已有 `ServerInfo`、`minStartTS` 子集；<br>• **`(D)` 43 精确明细（`17 + 6 + 20 = 43`，无重复计数）**：<br>  - 非 Mock 的 `*TiFlash*` 函数 **17**（归 `DEF.MPP`）；<br>  - Mock / Test / Etcd 注入助手 **6**（`SetPDHttpCliForTest`, `GetMockTiFlash`, `SetMockTiFlash`, `ContainsInternalSessionForTest`, `SetEtcdClient`, `GetEtcdClient`）；<br>  - Placement / Label / ResourceGroup / Schedule RPC 写/管理转发 **20**（归 `X`）。 |
| `pkg/domain/affinity/interface.go` | 7 | 0 | 0 | **7** | **`X`（写/调度管理）**：Affinity group 管理接口（PD 写路径）。 |
| `pkg/domain/affinity/manager.go` | 18 | 0 | 0 | **18** | **`X`（写/调度管理）**：PD Affinity manager 与 Mock。 |
| `pkg/domain/infosync/label_manager.go` | 8 | 0 | 0 | **8** | **`X`**：PD Label rules 读写与 Mock。 |
| `pkg/domain/infosync/placement_manager.go` | 8 | 0 | 0 | **8** | **`X`**：PD Placement rules 写管理与 Mock。 |
| `pkg/domain/infosync/region.go` | 6 | 0 | 0 | **6** | **`X`**：PD placement replication/scheduler 操作。 |
| `pkg/domain/infosync/resource_manager_client.go` | 10 | 0 | 0 | **10** | **`X` / 豁免**：`MockResourceManagerClient` 测试替身（PD TokenBucket 控制在 `tidb-store` 层）。 |
| `pkg/domain/infosync/schedule_manager.go` | 2 | 0 | 0 | **2** | **`X` / 豁免**：`mockScheduleManager` 测试替身。 |
| `pkg/domain/globalconfigsync/globalconfig.go` | 3 | 0 | 0 | **3** | **`X`**：写路径 `SET GLOBAL` 推送 PD global config。 |
| `pkg/domain/ru_stats.go` | 12 | 0 | 0 | **12** | **`X`**：写 `mysql.request_unit_by_group` 后台 writer 循环。 |
| `pkg/domain/runaway.go` | 1 | 0 | 0 | **1** | **`N10` / 暂缓**：`initResourceGroupsController`（随 N10 决策对接）。 |
| `pkg/domain/metrics/metrics.go` | 2 | 0 | 0 | **2** | **`X` / 豁免**：Go 内部仅初始化 historical stats & plan replayer metrics（domain 实际指标在 `pkg/metrics/domain.go`，见 §4）。 |
| `pkg/domain/optimize_trace.go` | 1 | 0 | 0 | **1** | **`X` / `D14.2` 豁免**：`GetOptimizerTraceDirName` 本地临时文件目录。 |
| `pkg/domain/test_helper.go` | 5 | 0 | 0 | **5** | **测试豁免**（单测使用 `tests/common/mod.rs`）。 |
| `pkg/domain/topn_slow_query.go` | 17 | 0 | 0 | **17** | 节点本地 TopN 慢查询内存环（§7.1 第 4 项建议移入 `D14.2` 或标 `X`）。 |
| **合计（`D06.5` 全量）** | **363** | **21** | **125** | **217** | **`21 + 125 + 217 = 363`**；**Phase 3 可达 `converge` 目标 = `146`（`A + C`）**。 |

补充说明紧密相邻但**不计入 363 总数**的关联文件集合：
1. **`D06.7` 归属在 `pkg/domain/` 的 6 个函数**（已由 `tidb-systable` 承接）：`pkg/domain/domain.go` 的 `LoadSysVarCacheLoop` (`:2034`)、`NotifyGlobalConfigChange` (`:764`)、`NotifyUpdateSysVarCache` (`:3065`)，与 `pkg/domain/sysvar_cache.go` 的 `fetchTableValues` (`:85`)、`rebuildSysVarCache` (`:104`)、`rebuildSysVarCacheIfNeeded` (`:44`)。只读节点不触发 `Notify*` 写通知，其余已在 `tidb-systable` 完成，Part 2c 将调度循环与 `GetSessionCache`/`GetGlobalVar` 收拢到 `crates/domain`。
2. **`pkg/ddl/schemaver/syncer.go`（28 函数）与 `mem_syncer.go`（12 函数）**：tracker 全文件标 `X`。`tidb-domain` 仅需要协议等价实现其**节点侧参与者接口**（`Init`、`Restart`、`Done`、`GlobalVersionCh`、`WatchGlobalSchemaVer`、`UpdateSelfVersion`、`removeSelfVersionPath` 与 `Close`），**严禁**移植 DDL owner 侧职责（`OwnerUpdateGlobalVersion`、`WaitVersionSynced`、`SyncJobSchemaVerLoop`、`nodeVersions`）。
3. **`pkg/domain/infosync/tiflash_manager.go`（63 函数）**：tracker 已明确归 `DEF.MPP`，不在 `D06.5` 范围内。

### 1.3 `tidb-domain` 分层约束（`N0` rank 12）与接口倒置

依据 `layers.toml:152-155` 与 [N0 crate 分层规范](../exceptions/N0-crate-layering/spec.md)：

- **`tidb-domain` 位于 rank 12**（`blocks = ["D06.5"]`），只允许依赖 `rank < 12` 的一等公民 crate：
  - `tidb-base` (0)、`tidb-metrics` (0)、`tidb-parser` (1)、`tidb-memory` (1)、`tidb-runtime` (1)、`tidb-log` (1)、`tidb-types` (2)、`tidb-model` (3)、`tidb-chunk` (3)、`tidb-execdetails` (4)、`tidb-codec` (4)、`tidb-kv` (5)、`tidb-tablecodec` (6)、`tidb-sessionctx` (7)、`tidb-systable` (8)、`tidb-privilege` (8)、`tidb-expression` (8)、`tidb-infoschema` (9)、`tidb-statistics` (10)、`tidb-store` (11)、`tidb-sessiontxn` (11)。
  - 允许外部 crate：`etcd-client = "0.14"`、`tokio`、`futures`、`parking_lot`、`serde` / `serde_json`、`uuid`、`arc-swap`。
- **绝对禁止**：依赖任何 `rank >= 12` 的 crate（`tidb-expr-pushdown`、`tidb-planner`、`tidb-executor`、`tidb-session`、`tidb-server`）或任何 `[legacy]` crate（`poc-*`）。在退役过渡期内，仅允许 `crates/poc/domain` 或 `crates/poc/server` 向上适配 `tidb-domain`，绝不允许 `crates/domain` 反向依赖 `poc-*`。
- **接口倒置（N0 §4 原则 2）**：针对 Go 中 `Domain` 与 `Session` / `Planner` / `Executor` / `Store` 的跨层回调，全部在 `rank <= 7` crate（`tidb-kv` 或 `tidb-sessionctx`）定义 trait 与窄数据结构（仅使用 `tidb-model` / 基础类型，**不引入 `tidb-infoschema` rank 9 向上污染 `tidb-sessionctx` rank 7**），由 `tidb-domain`（rank 12）或 `tidb-server`（rank 16）注入实现：

| 上行/跨层回调需求 | Trait 定义位置 & 返回类型 | 实现注入方 | 用途 |
|---|---|---|---|
| 遍历全部会话检查旧版本 MDL 锁、`ShowProcessList`、`GetInternalSessionStartTSList`、`KillAllConnections`、`KillNonFlashbackClusterConn` | `tidb-sessionctx`（`SessionManager` 扩展）或 `tidb-domain`（`DomainSessionManager`） | `tidb-server`（rank 16 `ServerSessionManager`） | `mdlCheckLoop`（Part 2e）、`ReportMinStartTS`（Part 2b）、`serverIDKeeper` 6h 断连全断连、`ActionFlashbackCluster` 断连 |
| 获取/查询语句所属 `Domain` / `GetSnapshotInfoSchema` / 最新表与索引 (`tidb_model::TableInfo`) | `tidb-sessionctx::context`（`DomainAccessor`：只暴露 `tidb_model::TableInfo` / `tidb_kv` / `Option<u64>` 等 `rank <= 5` 类型，或与 `MetaOnlyInfoSchema` 同级窄 trait） | `tidb-domain`（rank 12）注入 `SessionShared` | 解除 `session.rs` `get_domain` / `get_snapshot_info_schema`、`point_get_plan.rs` 与 `planbuilder.rs` `GetLatestIndexInfo` |
| `GetAllServerInfo`（`CLUSTER_*` 内存表扇出） | `tidb-kv`（`ServerInfoProvider` trait，供 `tidb-store` rank 11 调用） | `tidb-domain`（rank 12 `InfoSyncer`）在初始化 `TikvStore` 时注入 | 解除 `D07.2-1` `crates/store/src/copr/coprocessor.rs:587` |
| `InstancePlanCache` 构造与定期淘汰 | `tidb-sessionctx::context::InstancePlanCache`（已接） | `tidb-planner`（rank 13）启动注册 `set_new_instance_plan_cache` | `InitInstancePlanCache` / `planCacheEvictTrigger`（已完成） |
| 统计信息 / SQL 绑定只读句柄（未来 P3/P5） | `tidb-sessionctx` / `tidb-domain` 窄 trait 占位（对应 `D11.2`/`D13.2`） | `D11.2` / `D13.2` 启动注册 | 防止提前引入 P3/P5 循环依赖 |

### 1.4 全部 `blocked-by:D06.5` 边界桩与解除分期总表

截至目前，代码库与 tracker `data/stubs.tsv` 中全部引用 `D06.5` 的边界桩共 **11 类（源码 14 个桩位置，另含关联 `D05.4` stale read 7 处、`D10.2` `planbuilder` 1 处与 `D06.2` GC 1 处）**，按 Part 2a–2g 逐一消除：

| # | 位置与符号 | 桩语义与现状 | 解除分期与方案 |
|---|---|---|---|
| 1 | `crates/store/src/copr/coprocessor.rs:587` `build_tidb_mem_cop_tasks` | `kv.TiDB` 集群内存表请求需 `infosync.GetAllServerInfo`（继承任务 `D07.2-1`） | **Part 2b**：通过 `tidb-kv::ServerInfoProvider` 接入 `InfoSyncer::get_all_server_info`（5×1s etcd 前缀扫描），生成每实例一个 `CopTask`（`ip:status_port`），移除 `tidb_store_type_is_a_boundary_stub` 与 govec `copr` 豁免。 |
| 2 | `crates/session/src/session.rs:962` `SessionCore::get_domain` | 返回 `blocked("D06.5", "the domain of the new session")` | **Part 2c**：在 `SessionShared` 注入 `Arc<dyn DomainAccessor>`（指向 `tidb_domain::Domain`），返回真实句柄。 |
| 3 | `crates/session/src/session.rs:998` `get_snapshot_info_schema` | 返回 `blocked("D06.5", "the InfoSchema at tidb_snapshot")` | **Part 2c**（真实 MVCC 时间戳命中缓存随 **Part 2g**）：调用 `Domain::get_snapshot_info_schema(snapshot_ts)`。 |
| 4 | `crates/session/src/session.rs:2090` `report_metadata_locks`（含 `:2056` `remove_lock_ddl_jobs` 长事务日志） | 仅返回 `blocked("D06.5", ...)`，导致新栈不报 `PREPARE`/事务 MDL | **Part 2e**：启用 `Domain::mdl_check_loop` + `SessionManager::check_old_running_txn`，移除 `report_metadata_locks` 桩并在 `remove_lock_ddl_jobs` 启用 1m `INFO`/高频 `DEBUG` 日志（保留 `R13` autocommit 不锁行为）。 |
| 5 | `crates/session/src/session.rs:2105` `init_mdl_variable` | 硬编码 `EnableMDL.store(true)` | **Part 2e**：启动时由 `Domain::init` 经 `tidb_infoschema::meta::Mutator::get_metadata_lock` 从 TiKV meta 读取真实 `MetadataLock` 键（只读节点不执行写 `true` 初始化）。 |
| 6 | `crates/planner/src/core/preprocess.rs:1030` `check_not_in_repair` | 返回 `blocked("D06.5", "repair mode (domainutil.RepairInfo)")` | **Part 2c**：`tidb-rs` 永久不支持 TiDB repair mode（§2.0.1）；移除临时桩改为直接返回 `Ok(())`（或 `in_repair_mode()` 恒返回 `false`），`check_stub_ratchet` 消减 1 项。 |
| 7 | `crates/planner/src/core/preprocess.rs:1164` `try_lock_mdl_inner` | 未从上层传入 `domain_is` 时报 `blocked("D06.5")` | **Part 2c / 2e**：保留上层传入优化，当 `domain_is` 为 `None` 时通过 `SessionContext::domain_accessor()` 兜底读取当前 `InfoSchema`。 |
| 8 | `crates/planner/src/core/point_get_plan.rs:1200,1216` `check_tbl_index_for_point_plan`（含 `govec_fastplan.rs` 26 条；**联动 `crates/planner/src/core/planbuilder.rs:771-777` `blocked-by:D10.2`**） | `FOR UPDATE` / `READ COMMITTED` 下调用 `domainmisc.GetLatestIndexInfo` | **Part 2c**：通过 `SessionContext`（rank 7）的同步回调返回 `Option<Arc<tidb_model::TableInfo>>` 与当前版本号（**仅依赖 `tidb-model` rank 3**）；若并发 DDL 后版本前进且目标表尚未驻留 SIEVE（cache miss），由会话在进入规划前触发异步预加载或允许规划层触发一次受控预热重试，不假失败合法查询。 |
| 9 | `crates/domain/src/domain.rs:359` `get_timestamp_for_schema_version_with_non_empty_diff` | `blocked-by:D07.1`（`store/helper` MVCC API 未移植，当前返回错并按域记 1 次 WARN 用 `0`） | **Part 2g**：依赖 `D07.1` 实现 TiKV `GetMvccByEncodedKeyWithTS`，精确取 diff 提交时间戳，消除该桩及 `report_schema_ts_blocked` 临时日志。 |
| 10 | `crates/executor/src/table_reader.rs:651` `build_kv_req` | 集群内存表目的为 `DDLOwner` 时，同步 `GetDDLOwnerFn` (`:115, 138-143, 647-656`) 为 `None`，报 `blocked-by:D06.5` | **Part 2b / `D12.13`**：因 `build_kv_req` 是**同步**函数（绝不可在其中阻塞调用 etcd，违背 `N3 M-BLOCK`）且要求返回 **`Result<u64, Error>`（`server_id`）** 供 `builder.set_tidb_server_id(server_id)` 使用，由 `InfoSyncer` 在 `ControlRuntime` 异步后台缓存最新 `ddl_owner_server_id: Option<u64>`（查询选举前缀 `/tidb/ddl/fg/owner` 的 `WithFirstCreate()` + `splitOwnerValues` `pkg/owner/manager.go:485,502,526` 并经 `GetAllServerInfo` 映射 `server_id`），注入同步无阻塞 `GetDDLOwnerFn` 读取内存缓存。 |
| 11 | `crates/executor/src/internal/exec/executor.rs:589,595` `get_sys_session` / `release_sys_session` | 返回 `blocked("D06.5", "the domain's system session pool")` | **`D12.12` / 暂缓（对应 `(D)` `Domain.SysSessionPool`）**：只读节点不启用写入型内部 SQL 执行器；`D06.5` 元数据/系统表/MDL 扫描统一走无内部 SQL 的 `tidb-tablecodec` 路径。 |
| 12 | `crates/poc/session/src/router/newstack.rs:119,158,171` `ClusterGlobals::{get_tidb_table_value, set_global_sys_var_only, set_tidb_table_value}` | `get_tidb_table_value` 暂读自 PoC；`set_*` 在新会话中拦写 | **Part 2c**：`get_tidb_table_value` 迁由 `Domain` 统一提供；`set_global_sys_var_only` 与 `set_tidb_table_value` 随路由器退役或保留为只读节点永久写围栏（不可写 TiKV 系统表）。 |

> 附注：另外两处关联阻塞的非 `D06.5` 桩将随之解锁：(a) `crates/sessiontxn/src/staleread/provider.rs` 的 7 处 `D05.4` 边界桩依赖 `Domain::get_snapshot_info_schema`（Part 2c/2g 就绪）；(b) `crates/infoschema/src/cache.rs:356` 的 `gc_old_version`（`blocked-by:D06.2`）随 **Part 2g** 的 `GetOldestSchemaVersion` 一并打通。`crates/planner/src/core/optimizer.rs:1059` 注记的 `mysql.opt_rule_blacklist` 加载将在 `Part 2c` 之后按系统表规则加载项在 `D06.5` / `D13` 协同跟进。

---

## 2. 分期架构与严格落地顺序（Part 1 → Part 2a–2g）

整个 `D06.5` 围绕"先打牢单节点校验与集群成员协议，再切换控制面运行时与主循环，最后清除 PoC 胶水与打通历史 MVCC"的严格顺序推进：

```
Part 1 (Done: VS1-17 Schema Load + PlanCache) & Part 3 (Done: #539 SysVarSync in poc-domain)
  │
  ▼
Part 2a: SchemaValidator + SchemaChecker (L1, 16 funcs, delta queue + Flashback)
  │
  ▼
Part 2b: InfoSyncer (ServerInfo + GetAllServerInfo[D07.2-1] + Cached DDLOwner + 4-way minstartts + Topology[off])
  │
  ▼
Part 2c: loadSchemaInLoop + Syncer + 5 Etcd Watches + SysVar/Priv/ServerID 迁入 + Domain::Close
  │
  ├──► Part 2d: 混合集群滚动升级 4 层防护 (N11 §4.3 / D06.3 §6)
  │
  ├──► Part 2e: 新栈 MDL 上报循环 (#252 / #549 / VS1-14m)
  │
  ▼
Part 2f: ControlRuntime (2 threads) + ctrl_kv (#542 Parts 2-4) + #481 Item 2 Meta 读隔离 (+ Item 3 Stale 降级开关)
  │
  ▼
Part 2g: 去 PocStorage → D07.1 TikvStore 流式迭代 + MVCC diff commit ts + InfoCache::gc_old_version
```

---

### 2.0 已完成基线：第 1 部分（VS1-17 Schema 加载、PlanCache）与第 3 部分（`#539` SysVar 缓存）

本节完整保留并确认原 `D06.5 spec` 第 1–8 节中已实现并合并的权威设计契约，在 Part 2 演进过程中不得破坏以下既有行为：

#### 2.0.1 第 1 部分：`Domain` 与 schema 加载器（`crates/domain/src/domain.rs`，`VS1-17`）
- **移植范围（`VS1-17` 15 个函数 + `NewDomain` + `getFlashbackStartTSFromErrorMsg`，`17` 个）**：`loadInfoSchema`、`tryLoadSchemaDiffs`、`fetchAllSchemasWithTables`、`splitForConcurrentFetch`、`fetchSchemasWithTables`、`fetchPolicies`、`fetchResourceGroups`、`shouldUseV2`、`canSkipSchemaCheckerDDL`、`Reload`、`InfoSchema`、`InfoCache`、`Store`、`GetSnapshotInfoSchema`、`GetSnapshotMeta`、`NewDomain`、`getFlashbackStartTSFromErrorMsg`（另辅助依赖 `mathutil.Divide2Batches`；`InfoCache` 本身属 `D06.3` 第 2 部分 `T8`）。
- **`Domain` 核心结构**：`store: Arc<dyn Storage>`、`requirement: Arc<dyn Requirement>`（`StoreRequirement`，对应 Go `do` 作为 `autoid.Requirement`）、`info_cache: InfoCache`（初始容量 `tidb_schema_version_cache_limit`，默认 `16`）、`m: tokio::sync::Mutex<()>`（允许跨 `.await` 持有，仅串行化"同一时刻至多一个 reload"）。
- **PoC 驱动契约（`VS1 plan §4.1`）**：在 Part 2c 正式接管前，仅 `--new-stack != off` 时建立 `tidb_domain::Domain`（测试 `off_mode_creates_no_ported_domain`、`ported_domain_only_with_the_new_stack_on`）。PoC 每次 reload 取 1 个 TSO 并先加载 PoC schema，再在**同一时间戳**调用 `Domain::reload_at(ts)`（返回 `ReloadResult { is, hit_cache, old_schema_version, changes, version }`）。`reload_at` 是 `Reload` 在 `store.CurrentVersion` 之后的部分；完整 `Reload` 自己取 TSO 留给 Part 2c 自有同步循环。新栈会话在每条命令开始由路由器刷新一次 `InfoSchema`（"比较一次，之后固定"）；加载失败仅记日志并置 `Registry::ported_reloaded(false)`，由路由器送回 PoC。
- **V2-only 与并发读取**：`enableV2` 恒为真，无 v1/v2 切换；`fetchSchemasWithTables` 固定走 v2（库表名 + must-load 表，内存库 `IsSpecialDB` 读全部表）。`fetchAllSchemasWithTables` 将库分批后用 `futures::future::try_join_all` 并发执行并按分组顺序拼接（`FETCH_SCHEMA_CONCURRENCY = 1`，库多于 `1000` 个时分 8 组）。
- **不移植选项**：`schemaFilter`（跨 keyspace / next-gen，N11 §1 范围外）恒为 `None`；`domainutil.RepairInfo` 恒为关闭；failpoint 不移植。
- **临时边界桩 `getTimestampForSchemaVersionWithNonEmptyDiff`（`domain.go:432`，`crates/domain/src/domain.rs:359`）**：Go 使用 `store/helper` `GetMvccByEncodedKeyWithTS` 读 schema diff 提交时间戳；非 TiKV 返回错误时调用方用 `0`。当前返回 `blocked("D07.1", ...)`，调用方同样使用 `0`，且因每秒 sync 循环刷屏问题（`#484`），通过 `report_schema_ts_blocked` 对每个 domain **只在启动首次加载记 1 条 WARN** `schema version commit ts is not available, logged once`（字段 `error`、`version`、`reason`），其余错误仍每次记 `failed to get schema version`（字段 `error`、`version`）。Part 2g 接入真实 MVCC TS 后彻底移除。

#### 2.0.2 实例级 Plan Cache（`crates/domain/src/plan_cache.rs`）
- 移植 `InitInstancePlanCache`、`GetInstancePlanCache`、`planCacheMetricsAndVars`（15s 更新 limit 与 `plan_cache_instance_*` 指标）、`planCacheEvictTrigger`（30s 触发淘汰）。通过 `set_new_instance_plan_cache` 由 `tidb-planner` 在启动期完成回调注册（N0 接口倒置）。Part 2f 将两个后台协程的 spawn 目标由调用方通用运行时迁入 `ControlRuntime`。

#### 2.0.3 第 1 部分既有测试与 `converge`
- `crates/domain/tests/load_info_schema.rs`（`full_load_then_diff_load`、`large_gap_is_a_full_reload` 共用内存 store `tests/common/mod.rs`）；`crates/domain/tests/schema_ts_warning.rs`（`blocked_schema_ts_lookup_warns_once`，独立二进制避免 `tracing` 调用点缓存干扰，21 次加载仅首轮 WARN）；`Divide2Batches` / `getFlashbackStartTSFromErrorMsg` / `canSkipSchemaCheckerDDL` 单测；路由器测试 `real_prepare_is_blocked_and_restored`。
- `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17 crates/domain/src/domain.rs`：`matched 15/16` + 1 桩（`getTimestampForSchemaVersionWithNonEmptyDiff`）。

#### 2.0.4 第 3 部分：SysVar 缓存接入（`#539` / `#521`）
- **机制对照**：Go 在 `LoadSysVarCacheLoop`（`domain.go:2034`）启动时 `rebuildSysVarCache`（`sysvar_cache.go:104`，扫描 `mysql.global_variables` 并执行 `SetGlobal` 钩子），后续监听 `/tidb/sysvars` 与 `30s` 定时器重建；新会话在首条语句复制 session map（`loadCommonGlobalVariablesIfNeeded`，`session.go:4144`），读全局值走 `session.GetGlobalSysVar`（`session.go:1296`），`SET x = DEFAULT` 走 `GetGlobalSystemVar`。
- **`poc_domain::sysvar_loader::SysVarSync` 现状**：
  - `fetchTableValues` 在新 TSO 扫描 `mysql.global_variables`（及 `mysql.tidb`）record 键并由 `decode_global_variables` 解码；
  - tokio Watch 任务监听 `/tidb/sysvars`，连不上 etcd 按 `1s -> 2s -> ... -> 30s` 指数退避，watch 关闭发送 `WatchClosed` 触发 rebuild，期间靠 `30s` 定时器；
  - `ClusterGlobals`（`poc_session::router::newstack::ClusterGlobals`）替换 `DefaultGlobals`，并通过 `GlobalVarAccessor::session_cache` 将 session map 交给 `tidb-session`。
- **Fail-safe 规则（在后续演化中保持一致性）**：
  - **从未建立**：节点正常启动，首次失败记 WARN `loading the global variables from mysql.global_variables failed; retrying, ...`，`tidbrs_sysvar_cache_loaded = 0`，成功首次记 INFO `global variables loaded from mysql.global_variables`。建立前路由器第 0 步因 `global variables not loaded` 将全部查询与 `PREPARE` 送往 PoC，建立后同一会话在下一条命令即自动加载切回新栈；`off` 模式在缓存建立前使用 `ClusterGlobals::compiled_defaults` 并进程内记 1 次 WARN `the global variables of the cluster are not loaded yet (mysql.global_variables); the prototype uses the compiled defaults until they are`。
  - **SetSession 钩子拒绝**：该会话固定走 PoC，路由器对每种不同 error 进程内记 1 次 WARN `VS1 router: a value of mysql.global_variables is rejected by its hook, sessions stay on the PoC (logged once)`（含 `variables` 与 `error` 字段）。
  - **后续瞬时 rebuild 失败**（网络/TiKV 短暂超时）：保留上一份有效快照并每次记 WARN `LoadSysVarCacheLoop failed`，不设过期上限（见 §2.4 L4 与真正元数据架构不兼容的区分）。
- **既有测试与暂留差异（`#539` §8.4 / §8.6）**：已有 `crates/systable/tests/sysvar_cache_unit.rs`、`crates/poc/domain/src/sysvar_loader.rs` 单测、`crates/poc/session/src/router/tests.rs` 4 项路由集成测试。其中 `rebuild` 不执行写副作用 `SetGlobal` 钩子等差异已记入 §6（部分将在 Part 2c 迁移中按 `#542` 和 `domain_sysvars` 分类收敛）。

---

### 2.1 Part 2a：`SchemaValidator` 与 `SchemaChecker`（L1 完整移植，`VS1-17b` 子集）

**目标**：将 `pkg/domain/schema_validator.go`（12 个函数）与 `pkg/domain/schema_checker.go`（4 个函数）全部 16 个函数按 L1 原样移植到 `crates/domain/src/schema_validator.rs` 和 `crates/domain/src/schema_checker.rs`。（注：`specs/VS1-vertical-slice/functions.tsv` 中 `VS1-17b` 共 20 个函数，含上述 16 个与 `domain.go` 的 `GetSchemaLease`/`IsLeaseExpired`/`loadSchemaInLoop`/`mustReload` 4 个；本分期达成 `VS1-17b` `16/20`，`schema_validator.go + schema_checker.go` `16/16`，其余 4 个在 Part 2c 补齐达到 `20/20`。）

**与 `poc-domain/src/schema_validator.rs` 的差异与补齐项**：
PoC 原型仅实现 8/12 个 validator 函数并略去 delta 历史队列。`crates/domain` 正式移植必须补齐完整状态机：
1. **Delta 历史队列（`enqueue` / `contain_in` / `find_newer_deltas` / `is_related_tables_changed`，`schema_validator.go:183-334`)**：
   - `NewSchemaValidator(lease, domain_hooks)` 预分配容量为 `DefTiDBMaxDeltaSchemaCount`（`1024`）的 `delta_schema_infos: Vec<DeltaSchemaInfo>`。
   - `enqueue(schema_version, change)`（`:281-311`）：读取实时动态上限 `GetMaxDeltaSchemaCount()`，若 `<= 0` 直接返回不入队；仅当 `last_offset != 0` 且 `contain_in(last, cur)` 成立时覆盖尾部项（**永不合并索引 `0`**，保留跨多版本覆盖范围）；超过 `max_cnt` 截去头部旧项并打 `INFO` `"the schema validator enqueue, queue is too long"`（含 `delta max count`、`remove schema version`）。
   - `contain_in(last, cur)`（`:314-334`）：逐对检查 `(tbl_id, action_type)` 是否全包含于 `cur`。
   - `find_newer_deltas(curr_ver)`（`:227-234`）：从尾部逆向扫描所有 `schema_version > curr_ver` 的增量记录。
   - `is_related_tables_changed(curr_ver, table_ids)`（`:183-225`）：
     - 队列空时记 `LoadSchemaCounter` `"cache_empty"`（`:185`）并返回 `true`；
     - 若 `newer_deltas.len() == delta_schema_infos.len()`（跨度超出历史窗口），记 `LoadSchemaCounter` `"cache_miss"`（`:191`）并返回 `true`；
     - 特别处理 **`related_tbl_id == -1`** 哨兵（`crates/infoschema/src/builder.rs:142` 对 `ActionFlashbackCluster` 返回 `vec![-1]`），只要队列中有变更即判冲突；命中任何表返回 `true` 并按表 ID 排序记 `INFO`。
2. **`Update` 与特殊 Action 副作用（`schema_validator.go:134-172`）**：
   - 续期公式：`latest_schema_expire_ms = physical_ms(lease_grant_ts) + (lease - 1ms)`（更新指标 `tidb_domain_lease_expire_time`）；同时在过渡期向健康态输出基于单调时钟的保守界供准入用。
   - 若 `curr_ver != old_ver`：调用 `enqueue`；遍历 `change.action_types`：
     - `ActionUnlockTable`（`schema_validator.go:160-162`）：Go 调用 `store.GetMemCache().Delete(tblID)`；**`tidb-rs` 的 `crates/kv` / `crates/store` 不存在 `mem_cache`（只读节点不支持写路径 `LOCK TABLES`）**，因此明确记为**无副作用 no-op / `X`**（或仅在未来接口对称需要时保留默认空实现的 trait 回调，绝不虚构 `Storage::get_mem_cache()`）；
     - `ActionFlashbackCluster`（`:163-167`）：调用 `SessionManager::kill_non_flashback_cluster_conn()` 断开非 flashback 连接。
3. **`Check` 与 `SchemaChecker`（`schema_validator.go:237-279`, `schema_checker.go:27-80`）**：
   - 先判 `!is_started` -> `Unknown`；再判 `schema_ver < restart_schema_ver` -> `Fail`（阻止 reconnect PD 期间跨两个版本的事务）；若 `schema_ver < latest_schema_ver`，当 `related_physical_table_ids == None` 时返回 `Fail`，当 `need_check_schema || !EnableMDL.load()` 时检查 `is_related_tables_changed`；否则比对 `physical_ms(txn_ts) > latest_schema_expire_ms`（`Unknown` 或 `Succ`）。
   - `SchemaChecker::check_by_schema_ver` 默认重试 `SchemaOutOfDateRetryTimes = 10` 次、每次 `SchemaOutOfDateRetryInterval = 500ms`（可配原子量）；返回 `8028` (`ErrInfoSchemaChanged`, `tidb_session_schema_lease_error_total{type="changed"}`) 或 `8027` (`ErrInfoSchemaExpired`, `{type="outdated"}`)。
4. **新栈与 `Domain::reload` 接入**：
   - `Domain::reload` 加载成功后内部直接驱动 `validator.update(version, old_ver, curr_ver, changes)`；全量加载需配合 `validator.reset()`（按 Go `loadInfoSchema` 调用时机）。
   - 新栈只读语句路径遵守 **`R13`（`#252`）**：不将 `SchemaChecker` 挂入读事务提交链，但 `SchemaValidator` 为健康门控、诊断、`Restart` 后断档保护与未来可能放开的读写路径提供完整 L1 能力；PoC 过渡期由 `Domain` 同步回写 `HealthState` 供路由器判定。

---

### 2.2 Part 2b：`InfoSyncer`（`ServerInfo`、`GetAllServerInfo`、`minstartts`、拓扑、内部会话追踪）

**说明**：Go v8.5.8 不存在独立的 `serverinfo/` 或 `toposyncer/` 包，上述职责全部集中于 `pkg/domain/infosync/info.go`（Part 2b 覆盖该文件中 47 个节点成员相关函数，含 `UpdateServerLabel`）。

在 `crates/domain/src/infosync.rs`（或子模块 `infosync/`）建立 `InfoSyncer`：

1. **`/tidb/server/info/<ddl_id>`（90s session lease，`info.go:68,139-211,466-500,710-738,927-938`）**：
   - 复用并迁入 `poc-domain/src/serverinfo.rs` 的 JSON wire schema（字段顺序：`version`, `git_hash`, `ddl_id`, `ip`, `listening_port`, `status_port`, `lease`, `start_timestamp`, `server_id`, `labels`, `disable_rpc`）。
   - `version` 严格维持 `R35` 语义（`8.0.11-TiDB-v8.5.8+tidb-rs.<short>`）；`ddl_id` 为启动生成一次的 UUIDv4；`server_id` 初始由 `ServerIdLease` 写入（§2.3），支持动态变更后触发 `StoreServerInfo` 刷新。
   - **对齐 PR `#562`（`serverinfo.rs:93`）设定 `disable_rpc`**：`disable_rpc = !has_status_server`（当 status 端口的 gRPC `Coprocessor` 服务启动时设为 `false`，以便集群中其他节点向本机转发 `ExecType::TypeKill` 与 `CLUSTER_*` 内存表请求 `D07.2-1`）。明确标注：**`disable_rpc` 是 `tidb-rs` 在 ADR 0005 中新增的字段**，Go v8.5.8 `ServerInfo`（`pkg/domain/infosync/info.go:139-211`）本身不含该字段；而 TiProxy 的后端发现依赖 `/topology/tidb`（见第 4 项），不看 `ServerInfo.disable_rpc`。
   - `DynamicServerInfo`（含 `labels`）受读锁保护并供 `get_local_server_info` / `update_server_label` 更新并重新 PUT 至 `/tidb/server/info/<ddl_id>`。
2. **`GetAllServerInfo`、集群查找与缓存 `DDLOwner`（`info.go:412-463,695-707,1055-1087`）**：
   - 完整实现 `get_info` / `get_all_server_info` / `get_server_info_by_id`：前缀扫描 `/tidb/server/info`，遵循 Go `keyOpDefaultRetryCnt = 5` 次重试 × `keyOpDefaultTimeout = 1s` 超时（重试间隔 `200ms`），严格反序列化单节点 JSON，任一条解析失败返回显式错误。
   - **解除 `D07.2-1` 边界桩**：`crates/store/src/copr/coprocessor.rs:587` `build_tidb_mem_cop_tasks` 通过 `tidb-kv::ServerInfoProvider`（rank 5）注入 `InfoSyncer::get_all_server_info` 实现，按返回的每个 `ServerInfo` 生成 `ip:status_port` 的 `CmdCop` 任务，正式删除 `tidb_store_type_is_a_boundary_stub` 并移出 govec `copr` 豁免。
   - **同步无阻塞缓存的 `GetDDLOwnerFn`（`crates/executor/src/table_reader.rs:115, 138-143, 647-656`）**：`TableReaderExecutor::build_kv_req` 是同步路径，因此 `GetDDLOwnerFn` 要求同步签名 `Fn(&tidb_kv::Context) -> Result<u64, Error>` 返回 **`server_id: u64`** 写入 `builder.set_tidb_server_id(server_id)`。严禁在 `build_kv_req` 内阻塞读 etcd（`N3 M-BLOCK`）。`InfoSyncer` 在 `ControlRuntime` 上异步 watch / 周期刷新 etcd 选举前缀 `/tidb/ddl/fg/owner`（按 Go `pkg/owner/manager.go:485,502,526` 使用 `WithFirstCreate()` 获取领导者键值并用 `splitOwnerValues` 从 `<ddl_id>_<op>` 解析 `ddl_id`），再结合内存缓存的 `GetAllServerInfo` 映射为 `ddl_owner_server_id: AtomicU64`（或 `Option<u64>`），供 `get_ddl_owner` 以零 I/O 同步读取。
3. **`/tidb/server/minstartts/<ddl_id>`（90s lease，30s 周期，`info.go:78,788-878`）**：
   - 完整移植 `ReportMinStartTS`，在 `#550` `MinStartTsTracker` 基础上补齐 Go 的 **4 路归并**：
     1. **用户会话活跃事务与游标**：经 `SessionManager::show_process_list()` 收集每个非 DDL 会话的 `cur_txn_start_ts` 及活跃 `CursorTracker` `start_ts`；
     2. **内部会话追踪**：移植 `StoreInternalSession` / `DeleteInternalSession` 与 `GetInternalSessionStartTSList`（`info.go:1357-1384`）；
     3. **`InfoCache` 最近加载 TS**：调用已于 `D06.3` 移植的 `info_cache.get_and_reset_recent_info_schema_ts(current_ver)`（`crates/infoschema/src/cache.rs:95`），防止刚加载完的 InfoSchema 被 GC 提前回收；
     4. **KV 层内部事务最小 TS**：调用 `tidb-kv` 模块自由函数 **`tidb_kv::txn::get_min_inner_txn_start_ts(now, start_ts_lower_limit, min_ts)`**（`crates/kv/src/txn.rs:82-88`；非 `Storage` 方法）。
   - **下界与忽略集**：保持 `#550` 已对齐逻辑，`now_ms = current_ts >> 18`，`lower_limit = now_ms.saturating_sub(gc_max_wait_secs * 1000) << 18`（读取全局 `tidb_gc_max_wait_time`，默认 `86400s`），仅计入 `lower_limit < ts < (now_ms << 18)`（自动忽略 `0` 和 `u64::MAX` MaxTS 点查）。
   - 同时把 `#550` 的 `SafePointCache` 定时更新（每 10s 读 `/tidb/store/gcworker/saved_safe_point`，失败 1s 重试）纳入控制面统一管理。
4. **拓扑注册 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`（`info.go:80-84,745-784,906-924,941-966`）**：
   - 按 Go 精确移植 `asTopologyInfo`（设置 `Version = TiDBReleaseVersion`，`info.go:753`）、`StoreTopologyInfo`（注意键名采用 **`<ip>:<listening_port>`** 而非 `status_port`，`info.go:776,962`；`info` 无 lease，`ttl` 绑 45s lease 每 `30s` 刷新）、`GetAllTiDBTopology`、`TopologyDone`、`RestartTopology` 及 `topologySyncerKeeper` 协程结构。
   - **按 N11 D1 建议默认关闭**（等效 `skip-register-to-dashboard = true`），理由：TiProxy 专门从 `/topology/tidb` 发现后端并按整条 TCP 连接路由（无读写分离），一旦写入即会收到含写语句的连接；待 N11 D1 或 ADR 0009 确认专用前缀方案后再决定是否开放开关。
5. **其余发现助手**：`get_prometheus_addr`、`get_tiproxy_server_info`、`get_ticdc_server_info` 按同模式实现。

---

### 2.3 Part 2c：Schema Reload 循环、Syncer 生命周期、5 条 Etcd Watch、辅助同步迁移与停机序

**目标**：建立以 `tidb_domain::Domain` 为中心的完整后台生命周期控制与 `Init` / `Start` / `Close` 状态机，接入并替代 `poc-domain` 的 `SchemaSync`、`SysVarSync`、`PrivilegeSync` 与 `ServerIdLease`，使 `VS1-17b` 在 `converge.py` 达到 `20/20`。

#### 2.3.1 `SchemaSyncer` 节点侧协议与 `loadSchemaInLoop` 状态机
在 `crates/domain/src/syncer.rs` 实现 `EtcdSchemaSyncer`（对应 `pkg/ddl/schemaver/syncer.go` 节点侧 7 个函数）：
- **`init`**：创建 90s TTL etcd session 与 `/tidb/ddl/global_schema_version` watch（`WatchGlobalSchemaVer`）。**重要只读安全差异**：Go `syncer.go:201-204` 启动会用 CAS 把不存在的 `/tidb/ddl/global_schema_version` 初始化为 `"0"`；只读节点 **绝不执行该 etcd 写操作**，仅只读监听该键，若键尚未存在则由 DDL 集群创建并在 watch 与 `22.5s` 轮询中自然同步。
- **`restart`**：重建 90s session；如 Go `syncer.go:258-261` 仅在 **`!EnableMDL.load()`**（MDL 关闭的兼容集群模式）时以 `InitialVersion = "0"` 初始化带 lease 的 `/tidb/ddl/all_schema_versions/<ddl_id>`（紧接随后由 `mustReload` 更新为最新加载版本）；`EnableMDL == true` 时等待 DDL job 通过 CAS 写 `/tidb/ddl/all_schema_by_job_versions/`。
- **`update_self_version(job_id, version)`**：
  - `EnableMDL == true`：`PutKVToEtcdMono`（`Get` `mod_revision` + etcd `Txn(Compare(ModRevision == rev), Put)`，最多重试 3 次间隔 30ms）写入 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`（**无 lease**）；
  - `EnableMDL == false`：使用当前 session lease 写入 `/tidb/ddl/all_schema_versions/<ddl_id>`。
- **`remove_self_version_path()`**：删除 `/tidb/ddl/all_schema_versions/<ddl_id>`。
- **`load_schema_in_loop`（`domain.go:1138-1203`）事件循环**：
  - `ticker = schema_lease / 2`（默认 `22.5s`）；
  - `tokio::select!` 并发监听：
    1. `ticker.tick()` → 调用 `reload()`；
    2. `syncer.global_version_ch()` → 调用 `reload()`；若 channel 关闭（`!ok`）记 WARN `"reload schema in loop, schema syncer need rewatch"`，并在 **`ControlRuntime` 上携带 Domain 的退出令牌（exit token）异步重建 watch**（不使用无边界 `context.Background()`）；
    3. `syncer.done()`（etcd session 丢失）→ `INFO "reload schema in loop, schema syncer need restart"` → `schema_validator.stop()` → `must_restart_syncer()` → `must_reload()` → `schema_validator.restart()` → `INFO "schema syncer restarted"`；
    4. `exit` 取消信号 → 立刻退出并打印 `INFO "loadSchemaInLoop exited."`。
  - **`must_restart_syncer`（1s 重试）与 `must_reload`（200ms 重试）**：用 `tokio::select!` 同步等待退避定时器与 `exit` 取消令牌（替代 Go 阻塞 `time.Sleep` + `isClose()` 轮询，保证停机秒级响应且不占异步线程）。
  - 每次循环唤醒后触发 `refresh_mdl_check_table_info()` 并尝试非阻塞通知 `mdl_check_ch`（Part 2e）。
- **`reload` 失败语义（吸收 `#475`/`#483`）与 `loadInfoSchema` 超时**：
  - `reload` / `reload_at` 失败保留上一份合法 `InfoSchema`，将失败精确记录至 `DomainHealth` 状态（同步更新 `LoadSchemaCounter` 与 **`tidbrs_schema_healthy`**），并仅在"健康 ↔ 不健康"边沿切换时记 1 次 `WARN`/`INFO`（杜绝单语句风暴刷屏）；在 PoC 仍在线的过渡期，继续同步 `Registry::ported_reloaded`；
  - `load_info_schema` 在构造 `KvSnapshot` 时通过 `snapshot.set_option(TiKVClientReadTimeout, 3000u64)` 对齐 Go `domain.go:301` 的 3 秒 TiKV 元数据读超时，在 `"in flashback progress"` 下按 `get_flashback_start_ts_from_error_msg` 解析时间并用 `200ms` 退避重试。
- **`Domain::init` 启动安全检查（`domain.go:1384-1515`）**：
  - 初始化 etcd 客户端、生成并注册 `InfoSyncer`、初始化 `SchemaSyncer`；
  - 启用 `EnableGlobalKill` 时对齐 Go `domain.go:1472-1482`：**`acquire_server_id` 失败为非致命**（打印 `ERROR "acquire serverID failed"`，置 `is_lost_connection_to_pd = true` 由 `serverIDKeeper` 后台重试，同时 accept 循环按 `#562` 拒绝客户端新连接）；但一旦 `acquire_server_id` 成功，紧随的 `info.store_server_info` 失败则**致命返回 `Err`**；
  - 执行首次 `Reload()`；若首载耗时超过 `schema_lease / 2`，按 Go `domain.go:1504-1513` 打 WARN 并立即二次 `Reload()` 确保 `latestSchemaExpire` 处于新鲜窗口。
  - **禁止选主启动硬断言（N11 §4.1）**：在 `Domain::init` / `Domain::start` 与类型系统层面，**`tidb-domain` 不构造任何 `OwnerManager` 实例，也不注册或竞选 `/tidb/ddl/fg/owner`、`/tidb/stats/owner`、`/tidb/bindinfo/owner` 或 AutoID 服务选举键**，启动构建阶段直接断言无任何选举任务/键句柄存在。

#### 2.3.2 集群 5 条 Etcd Watch 路径统一治理
将分散在不同模块的 etcd 监听收拢为 `EtcdClient` 复用连接下的事件通道，统一超时（2s/5s）、etcd TLS 配置传递（修复 `#539` 第 8 条未传 TLS 问题）与指数退避重连：

| # | Etcd 键 / 前缀 | 触发动作 | 合并 / 兜底机制 | 所属模块 / 备注 |
|---|---|---|---|---|
| 1 | `/tidb/ddl/global_schema_version` | 驱动 `load_schema_in_loop` 执行增量 `Reload()` | `syncer.GlobalVersionCh`；`lease/2`（22.5s）定时兜底 | **Part 2c**（`EtcdSchemaSyncer`） |
| 2 | `/tidb/privilege` | `LoadPrivilegeLoop` 重载 9 张表（8 张 `mysql.*` 权限表 + `mysql.global_variables` 的 `default_password_lifetime`） | **5ms 窗口最多 128 事件合并**（`batchReadMoreData`），跳过本机 `ServerID` 事件；`600s`（有 etcd）/ `300s`（无 etcd）定时兜底 | **Part 2c**（迁入 `crates/domain/src/privilege.rs`） |
| 3 | `/tidb/sysvars` | `LoadSysVarCacheLoop` 重建 `mysql.global_variables` 与 `mysql.tidb` 缓存，同时向 `PrivilegeSync` 广播刷新 `default_password_lifetime` | Watch 关闭报 `WatchClosed` 触发重建；1–30s 退避重连；`30s` 定时兜底。**合并当前 `sysvar_loader.rs` 与 `privilege_loader.rs` 中重复的两个 `/tidb/sysvars` watcher 为单一监听源** | **Part 2c**（迁入 `crates/domain/src/sysvar.rs`） |
| 4 | `/tidb/ddl/all_schema_by_job_versions/` | 仅 DDL owner 监听各节点上报进度 | — | 归 **`X`**（tidb-rs 只写自身 `<job_id>/<ddl_id>`，不监听） |
| 5 | `/tiflash/new_tiflash_compute_nodes` | 通知 TiFlash compute 节点列表变更 | — | 归 **`DEF.MPP`**（`WatchTiFlashComputeNodeChange` 不移植） |

#### 2.3.3 辅助后台循环与方法迁入 `crates/domain`（含 `domain_sysvars.go`）
1. **`SysVarSync` 迁入**：
   - `Domain` 直接持有 `Arc<SysVarCache>`（通过 `ArcSwap` 或 `RwLock` 暴露只读无锁访问），实现 `Domain::get_session_cache()` 与 `Domain::get_global_var(name)`（`sysvar_cache.go:60-84`），移除 `poc_session` 中的 `ClusterGlobals` 胶水中转并解除 `newstack.rs` `get_tidb_table_value` 胶水。
   - 保持 `#542` 5 个只读全局内存/OOM 原子量白名单实时同步：`tidb_server_memory_limit`、`tidb_server_memory_limit_sess_min_size`、`tidb_mem_oom_action`、`tidb_enable_tmp_storage_on_oom`、`tidb_query_log_max_len`。
   - 对照 `pkg/domain/domain_sysvars.go:36-169` 的 10 个函数分类挂载：
     - **接入（只读/本地生效，8 个）**：`init_domain_sysvars` 注册钩子；`set_pd_client_dynamic_option`（同步更新 `tidb_tso_client_batch_max_wait_time`、`tidb_enable_tso_follower_proxy`、**`pd_enable_follower_handle_region`**、`tidb_tso_client_rpc_mode`、`tidb_enable_batch_query_region` 至 `tidb-store` PD/TSO client，不支持参数按现有契约显式报错）；`set_global_resource_control`；`set_low_resolution_tso_update_interval`（转给 `tidb-store` oracle 周期设置）；`update_pd_client`；`get_external_timestamp`（只读查询 PD）；`change_pd_metadata_circuit_breaker_error_rate_threshold_ratio`；`set_stats_cache_capacity`（未启用统计模块时安全 no-op）。
     - **写围栏（归 `X`，2 个）**：`set_external_timestamp`、`change_schema_cache_size`（需写 PD 或写 TiKV `Mutator`，只读节点禁止本地执行，保持 `SET GLOBAL` 拒绝/围栏）。
   - 跟进 `#537` 中的 `SwitchMDL`（`tidb_enable_metadata_lock`）：只在 `SysVarCache::rebuild` 检测到集群变化时更新本地只读 `EnableMDL` 原子量并唤醒 `mdlCheckCh`，**绝不**写 TiKV meta。
2. **`PrivilegeSync` 迁入**：迁入 `crates/domain/src/privilege.rs`，实现 `Domain::load_privilege_loop`、`decode_privilege_event`、`batch_read_more_data`、`priv_reload_event`、`privilege_handle`（`domain.go:1891-2032,2152`），保留 `#480` 首载失败即退出（fail-closed）规则，并在 decode 时使用 `Domain::server_id()` 跳过本机自发事件，接入指标 `tidb_domain_load_privilege_total`。
3. **`ServerIdLease` 迁入（源自 `#562`）**：迁入 `crates/domain/src/server_id.rs`，完整接管 `ServerID`、`IsLostConnectionToPD`、`NextConnID`、`ReleaseConnID`（借用 `tidb-sessionctx::globalconn`）、`init_by_ldflags_for_global_kill`（L2 no-op）、`retrieve_server_id_session`、`acquire_server_id`、`release_server_id`、`propose_server_id`、`refresh_server_id_ttl`、`server_id_keeper`（12h TTL / 5m keepalive / 10s 重试 / 6h 失联全断连 / accept 拒连）。
4. **`closestReplicaReadCheckLoop`（`domain.go:1622-1746`）**：每 `10s` 查询 PD store 标签判断当前节点的 `zone` 是否存在 alive TiKV，供 `tidb_replica_read = 'closest-adaptive'` 使用（与 `tidb-store` 对接）。
5. **其余 `domain.go` `(C)` 生命周期与看门狗接口**：接入 `SysProcesses.{track, untrack, get_sys_process_list, kill_sys_process}`、`SysProcTracker`、`ExpensiveQueryHandle` / `MemoryUsageAlarmHandle` / `ServerMemoryLimitHandle` 访问与注册、`ExpiredTimeStamp4PC` / `SetExpiredTimeStamp4PC`、`GetScope`、`SetOnClose` 与 `deferFn.{add, check}`（在 `load_schema_in_loop` tick 后触发 `check`）。
6. **边界桩解除（Part 2c）**：在 `SessionShared` 接入 `Arc<Domain>` 后，正式解除 `SessionCore::get_domain`（`session.rs:962`）、`get_snapshot_info_schema`（`session.rs:998`）、`try_lock_mdl_inner`（`preprocess.rs:1164`）、`check_not_in_repair`（`preprocess.rs:1030`，恒返回未启用 repair）与 `GetLatestIndexInfo`（`point_get_plan.rs:1200,1216` 及联动 `planbuilder.rs:771-777` 的同步回调注入）。

#### 2.3.4 `Domain::Close` 优雅停机 5 步严格时序
严格对齐 Go `pkg/domain/domain.go:1254-1321` 与 `#542` `runtime-control.md:347-353`，停机顺序禁止颠倒（核心原则：**先摘 etcd 注册让集群 DDL Owner 立即不再等待本节点，再排空并终止客户端连接，最后停止看门狗与控制面运行时**）：

1. **Step 1（摘流与停对外探针）**：置节点 `shutting-down`（`/status` 健康检查返回不健康），停止 HTTP `/status` 与 gRPC status-port 服务（等待至多 `5s`），停止 TCP listener 接收新连接。
2. **Step 2（停止同步循环并显式清除 etcd 成员身份）**：
   - 取消各同步任务 exit 令牌并等待 `loadSchemaInLoop`、`mdlCheckLoop`、`LoadPrivilegeLoop`、`LoadSysVarCacheLoop`、`infoSyncerKeeper`、`topologySyncerKeeper`、`serverIDKeeper`、`closestReplicaReadCheckLoop` 退出；
   - 显式从 etcd 撤销/删除 `/tidb/server/info/<ddl_id>`、`/tidb/server/minstartts/<ddl_id>`、`/tidb/ddl/all_schema_versions/<ddl_id>`、`/tidb/server_id/<server_id>`（以及启用时的 `/topology/tidb/<ip>:<listening_port>/ttl`），确保 DDL Owner 立刻将本节点移出等待集合，不会因本机关闭慢而卡住集群 DDL。
3. **Step 3（排空与强杀客户端连接）**：`Server::serve` 排空活跃语句（≤ `15s`）并对未结束连接调用 `KillAllConnections()`（≤ `1s`），期间内存/慢查询看门狗仍在运行防止排空阶段 OOM。
4. **Step 4（关闭后台看门狗与存储状态任务）**：停止 `ExpensiveQueryHandle`、`ServerMemoryLimitHandle`（等待 join）、`StoreLiveness`、`planCache*` 协程与 `onClose` 回调。
5. **Step 5（释放基础设施）**：关闭 `EtcdClient`、Drop 控制面 `ctrl_kv`、调用 `ControlRuntime::shutdown_timeout(5s)`，打印 `INFO "domain closed"`（`take time`）后 `tidb_log::sync()` 退出进程。

---

### 2.4 Part 2d：混合集群滚动升级防护（N11 §4.3 与 D06.3 §6）

Go TiDB v8.5.8 在滚动升级时假定自己最终会被升级替换，因此对更高版本写入的未知元数据一概忽略。**`tidb-rs` 作为在升级后集群中可能长期驻留的只读节点，绝不能沿用旧规则错误解析新版本元数据**。按影响范围实行 4 级分层精确防护：

| 层级 | 检测位置 | 触发条件 | 动作与用户/集群影响 | 指标与错误码 |
|---|---|---|---|---|
| **L1：全局基线告警（仅告警）** | 启动与每轮 `Reload` / `InfoSync` | `mysql.tidb.tidb_server_version > 232`（`currentBootstrapVersion = version232`, `bootstrap.go:1323`），或 `/tidb/server/info/*` 中对端存在高于 `v8.5.x` 大版本的 `version` | **继续正常服务，不拒绝**。同一大版本的 patch 升级也可能递增 bootstrap 版本号；节点真正的语法/结构不兼容由 L2–L4 精确拦截 | Gauge `tidbrs_unknown_metadata{kind="bootstrap"} = 1`（对端为 `{kind="peer"}`）；进程内去重 `WARN` |
| **L2：未知 DDL Diff（节点级拒服）** | `Domain::try_load_schema_diffs` 与 **`load_info_schema`**（`crates/domain/src/domain.rs:293-321`） | 开启 `Builder::set_refuse_unknown_actions(true)`（`crates/infoschema/src/builder.rs:160`）后，`ApplyDiff` 遇到不在 `model.ActionMap` 中的 `diff.type_` 返回未知动作拒绝错误 | **关键不变量：`load_info_schema` 严禁把未知 diff 错误吞并回退全量加载！**<br>1. `crates/domain/src/domain.rs:314-316` 目前对 `try_load_schema_diffs` 的**任何**错误均打 `ERROR` 后回退 `fetch_all_schemas_with_tables`；Part 2d 必须为未知 `SchemaDiff.Type` 引入可辨识的错误标记/变体（如 `UnknownSchemaDiffAction(ActionType)`），使 `load_info_schema` **立即返回 `Err` 不回退**并向上冒泡至 `Reload` / `loadSchemaInLoop`；<br>2. 触发节点级拒服：停止新语句准入，所有请求返回明确错误（推荐 **`1105 (HY000)`** `"tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: unknown schema diff type ..."`）；<br>3. **主动注销 `/tidb/server/info/<ddl_id>` 并撤销 lease**：防止当前只读节点在拒服期间不上报新版本号而无限期卡死集群 DDL Owner（`WaitVersionSynced`）；<br>4. 后台低频探测，如升级被回滚恢复后再自动重连 | `ERROR` 日志；Gauge `tidbrs_unknown_metadata{kind="diff"} = 1` |
| **L3：表元数据不兼容（表级拒服）** | `Domain::load_info_schema` 全量表列表与 `try_load_schema_diffs` / `loadTableInfo`（`InfoSchemaV2` reload/回填路径） | • `table_info.version > 5`（`CurrLatestTableInfoVersion = 5`, `pkg/meta/model/table.go:85`）；或<br>• `tidb-model`（`D06.1`）在 **reload 严格 JSON 模式**下检测到未知字段 | **精准隔离到单表，其余表照常服务**：<br>1. 为该 `table_id` / `(db, table)` 存入不可用占位错误标记（不将该表写入可用缓存，亦不退化为 `1146 Table doesn't exist`）；<br>2. 仅访问该表的 SQL 返回明确错误（推荐 **`1105 (HY000)`**，消息模板 `"tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for <db>.<table> (version <v>)"` 或未知字段明细，随 N11 D7 定案）；不访问该表的其他库表零影响；<br>3. 本节点照常上报其余版本的 DDL ACK，不无故离线 | `ERROR` 日志（按 `(table_id, version)` 去重 1 次）；Gauge `tidbrs_unknown_metadata{kind="table"}` **记录当前受影响的不兼容表总数（`> 0` 即触发告警）** |
| **L4：核心系统表结构不兼容（节点级拒服）** | `SysVarSync`（`mysql.global_variables`, `mysql.tidb`）、`PrivilegeSync`（8 张 `mysql.*` 权限表）、`mdlCheckLoop`（`mysql.tidb_mdl_info`）与系统表读取 | 区分两类异常：<br>• **瞬时读错/网络抖动**（遵循 `#539 §8.3`）：保留上一份有效快照（或启动首载失败保持 `tidbrs_sysvar_cache_loaded = 0` 不终止服务）；<br>• **真正系统表架构不兼容**：上述核心系统表本身出现 `TableInfo.Version > 5`、严格 JSON 未知字段、或必需列缺失/核心列类型无法解码（无关 `mysql.*` 表忽略） | **真正元数据不兼容触发节点级拒服并注销 etcd（N11 §4.3，在 Phase 3 退役 PoC 前后语义一致）**：<br>1. 保留启动期 `mysql.user` 等权限表首载失败立即中止启动的 fail-closed 策略（`#480`）；<br>2. 运行期检测到上述核心系统表架构或必需列不兼容时，因无法安全执行权限验证、全局变量同步或旧事务 MDL 检查，统一触发**节点级拒服（报 `1105 (HY000)`）+ 注销 etcd 注册键 + 停止准入**，绝不带着破损的系统表或未知 MDL 协议继续对外提供服务 | `ERROR` 日志；Gauge `tidbrs_unknown_metadata{kind="systable"} = 1` |

**L3 JSON 严格解码的技术实现界限（不破坏 `D06.1` / `D06.3` L1 测试）**：
- `crates/base/src/gostd/json.rs:910-934` 中 `Decoder::object_promoted` 是所有 `tidb-model` `decode_json` 的唯一入口（每个生成的结构体都传递精确 `Self::JSON_FIELDS`）。
- 在 `D06.1` 为 `Decoder` 新增 `disallow_unknown_fields: bool`（默认 `false`）及 `unmarshal_json_strict` 方法；在 `tidb-infoschema::meta::Mutator` 增加只读标志 `strict_meta_decode: bool`（默认 `false`）。
- **仅在 `Domain` 发起的元数据加载与 SIEVE `load_table_info` 时置 `strict_meta_decode = true`**；普通单元测试与 `D06.3` govec 向量回放继续使用默认宽松模式，确保 L1 与 1,760 条 `govec_infoschema` 向量零回归。
- 注意在实装 L3 严格 JSON 前需先用真实 TiDB v8.5.8 集群（含分区、Placement Policy、TTL、TiFlash 副本、外键等全特性表）验证 `crates/model/src/types_gen.rs` 与 v8.5.8 导出 JSON 的字段全集无遗漏，再开启严格拒绝。

---

### 2.5 Part 2e：新栈元数据锁（MDL）上报循环（`#252` / `#549` / `VS1-14m`）

**目标**：打通 Go `refreshMDLCheckTableInfo`（`domain.go:1019-1054`）与 `mdlCheckLoop`（`domain.go:1056-1136`），正式接管节点全部活跃 MDL 锁的集群上报，解除 `crates/session/src/session.rs:2053-2108` 的桩。

1. **`InitMDLVariable` 启动读取（解除 `init_mdl_variable` 桩）**：
   - 在 `Domain::init` 期间经 `tidb_infoschema::meta::Mutator` 读取 TiKV meta 键 `MetadataLock`（对应 Go `meta.GetMetadataLock`）。
   - 若键已存在，同步更新全局 `EnableMDL` 原子量；若不存在（只读节点严禁写 meta），维持默认值并记录告警。
2. **`refresh_mdl_check_table_info`（无 Restricted SQL 依赖实现）**：
   - Go 原版通过 `sysSessionPool` 执行 `SELECT job_id, version, table_ids FROM mysql.tidb_mdl_info WHERE job_id >= %d AND version <= %d`。
   - `tidb-domain` 位于 rank 12（不能依赖 `tidb-executor`），按与 `privilege_loader` 相同的只读路径，在当前加载的 `InfoSchema` 下取新 TSO 快照，经 `tidb-tablecodec` 直接解码 `mysql.tidb_mdl_info` 记录行（过滤 `version <= domain_schema_ver`，其中 `min_job_id` 在不跑 DDL owner 的只读节点取 `0` 或保留缓存历史界），更新内部 `MdlCheckTableInfo { newest_ver, jobs_ver_map, jobs_ids_map }`。该路径不仅符合层级约束，还能同步接受 `Part 2d` L4 对 `mysql.tidb_mdl_info` 列结构的校验。
3. **`mdl_check_loop`（`50ms` tick + `mdlCheckCh` 事件驱动）**：
   - 当 `!EnableMDL.load()` 时跳过检查（节点在 `reload` 后走 `EtcdSchemaSyncer::update_self_version` 写带 lease 的 `/tidb/ddl/all_schema_versions/<ddl_id>`）。
   - 当 `EnableMDL.load() == true` 时，检查 `newest_ver > save_max_schema_ver || job_need_to_sync`；若本机 `jobs_ver_map` 非空，拷贝工作集并调用 **`SessionManager::check_old_running_txn(&mut jobs_ver_map, &jobs_ids_map)`**。
   - `SessionManager::check_old_running_txn` 遍历全部活跃会话，对每个 `Session` 调 `tidb_session::session::remove_lock_ddl_jobs(vars, &mut job2ver, &job2ids, print_log)`（`crates/session/src/session.rs:2056`，去掉注释中的阻塞标记并启用 `elapsed_time > 1m` 的 INFO 与 DEBUG 阻塞日志）。
   - 保留 `job_cache: HashMap<i64, i64>`（超 `1000` 条即清空），仅对不被任何本机旧事务阻塞的 job 写 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`（`PutKVToEtcdMono`，无 lease），按 D00.3 §4.4 输出 `"mdl gets lock, update self version to owner"` / `"mdl gets lock, update self version to owner failed"`。
4. **与 `#252`（`go-gap` / `R13`）及 `#549` 第 1 条缺口的协调机制**：
   - **明确 `R13` 不变**：新栈 `PREPARE` 与（后续接管的）显式事务继续登记 `RelatedTableForMDL`；autocommit 只读语句与 `EXECUTE` 继续不登记 MDL、读语句不查 schema lease。
   - **关闭 `#549` 剩余唯一缺口（第 1 条 MDL 上报；`#550` 已提前解决其第 2 条 `minstartts`）**：在 `poc-session` 仍承接部分显式只读事务期间，`SessionManager` 在 `check_old_running_txn` 扫描时**同时纳入新栈 `tidb_session::Session` 的 `RelatedTableForMDL` 与 PoC 显式只读事务持有的 `(table_id -> schema_version)` 锁集**；待 `D12.12`（`BEGIN`/`COMMIT`）上线并退役 PoC 事务后，仅剩新栈会话单路集合。完成 `mdl_check_loop` 与统一汇总后，即可移除 `session.rs:2090` 的 `report_metadata_locks` 桩。

---

### 2.6 Part 2f：控制面运行时与元数据读隔离（`#542` Parts 2–4 & `#481` 可用性设计）

#### 2.6.1 `ControlRuntime` 与专用 `ctrl_kv`（消除线程泄漏与数据面饿死）
依据 `#542` / `#545` `runtime-control.md` §3.6（具体实现由 **`#542` Parts 2–4** 提供）：
- `Domain::start` 显式接收控制面句柄 `ctrl_handle: &tokio::runtime::Handle`（绑定至 `tidb_runtime::ControlRuntime`，固定 `2` 线程 `tidb-rs-ctrl`）及控制面专用轻量 `ctrl_kv`（与业务 `KvClient` 隔离，对每个 TiKV store 仅建 1 条轻量 gRPC 连接，专供 TSO/元数据/系统表扫描使用），从而消除 `sysvar_loader.rs:89` 的独立 OS 线程和 `plan_cache.rs:73` 对 `Handle::current()` 的隐式捕获。
- **迁入 `ControlRuntime` 的全部任务**：`load_schema_in_loop`、`mdl_check_loop`、`info_syncer_keeper`、`ddl_owner_watch_loop`、`topology_syncer_keeper`、`report_min_start_ts_loop`、`server_id_keeper`、`load_privilege_loop`、`load_sysvar_cache_loop`、`plan_cache_metrics_and_vars`、`plan_cache_evict_trigger`、`closest_replica_read_check_loop`、`safe_point_update_loop` 及 `InfoCache` GC 异步执行任务。
- **跨面隔离红线**：控制面任务严禁 `.await` 数据面执行器/会话 future，亦严禁跨 `.await` 持有数据面业务锁；所有结果通过 `ArcSwap`、无锁原子变量或极短无 `.await` 临界区传递给数据面读路径。

#### 2.6.2 `#481` 第 2 项：Meta Region 读隔离方案设计（维护者可定，不改用户可见语义）
针对 `#481` 指出的瓶颈（TiKV `m` 前缀元数据集中在 1–2 个 meta region，当持有其 leader 的 TiKV 被重查询打满时，`Reload` 与用户查询共用通道和优先级导致全集群集体失效），下表系统对比 4 项隔离机制：

| 手段 | Go v8.5.8 现状 | TiKV v8.5.8 支持情况 | 混合集群风险与限制 | 预期收益与选型建议 |
|---|---|---|---|---|
| **1. 高请求优先级 `CommandPri::High` + 独立 `RequestSource`（豁免 RU）** | `Domain` 元数据与内部系统读在 `ctx` 注入 `kv.InternalTxnMeta` / `InternalTxnPrivilege`；`client-go` 支持请求优先级但普通 meta `Snapshot` 仍未强制置最高优或全局配额白名单 | TiKV v8.5.8 原生支持 RPC `Priority::High`（优先调度进 Raft/gRPC 队列）与 `ResourceControlContext` 豁免 | 无元数据语义风险，与 Go DDL owner 100% 兼容 | **立刻采用（必选）**：在 `Domain::reload` / `load_table_info` / `PrivilegeSync` / `SysVarSync` 的快照 option 固定置 `Priority::High` 与内部 `RequestSource`，隔离业务租户流控/RU 限流排队。 |
| **2. 45s lease 内短单次超时 + 快速退避重试** | Go `loadInfoSchema` 使用固定 `3s` read timeout（`domain.go:301`），`loadSchemaInLoop` 每 `22.5s` 轮询，若某次因慢节点等满长超时才失败，紧接着很快接近 `45s` lease 边界 | 全版本 TiKV 支持单次 RPC / KvGet 超时取消 | 若超时设得太短（如 `< 200ms`）在跨 AZ 或大规模全量扫描 `list_tables` 时可能误杀全量加载 | **立刻采用（分级超时）**：增量 `diff` 读与 `SchemaVersion` 探测采用短单次超时（如 `1s`）+ 抖动快速退避重试（`200ms → 500ms → 1s`），45s 租期可容纳数十次快速重试；全量加载（~100k–700k 表 `list_tables`）单独保持或放宽至 `3s–10s` 流式分页超时。 |
| **3. Leader 繁忙时的 Follower Replica Read / Stale Read** | Go DDL 与 Domain schema 读固定走 Leader 普通快照读，以确保读到最新已提交版本 | TiKV v8.5.8 支持 `FollowerRead` / `Mixed` 与 `StaleRead`（基于 resolved-ts） | **两类核心风险**：<br>(a) **`FollowerRead` 无法绕过完全卡死的 Leader**：TiKV `FollowerRead` 在服务读之前**仍必须向 Raft Leader 发起 `ReadIndex` 确认**；因此若持有 meta region Leader 的 TiKV 被完全 `SIGSTOP` 或网络孤立，Follower `ReadIndex` 仍会一并卡住，**唯有 `StaleRead` 才能完全绕过 Leader（基于 follower resolved-ts 本地直接读）**；<br>(b) **Stale Read 风险**：etcd `/tidb/ddl/global_schema_version` 仅存整数版本号而不存提交时间戳，且在并发 DDL 窗口 `SchemaVersionKey` 更新可能伴随 diff 事务未完全提交，直接用外部估算 TS 执行 `StaleRead` 可能多退回 `v - 1` 或在 follower resolved-ts 尚未推进时报错退回 Leader | **谨慎分级回退**：主路径走 Leader 以保证实时一致性；**仅在连续短超时失败时**，按策略依次试探 `FollowerRead`（应对单机磁盘 I/O 或慢响应但尚能回 `ReadIndex` 的 Leader），若仍失败则维持原有退避等待直到切入 §2.6.3 降级（如果开启）。 |
| **4. 独立 gRPC 通道 `ctrl_kv` + `ControlRuntime`** | Go 的 `kv.Storage` 按 store 共用同一组 gRPC conn pool（受 `tikv-client` max connections 复用） | TiKV gRPC 服务端无限制接受每 TiDB 节点多一条 HTTP/2 连接（增加极微弱内存开销） | 无一致性风险；全节点仅增加**每 TiKV 1 条**控制面通道（`#545` 已定） | **立刻采用（必选）**：配合 `ControlRuntime`，彻底隔离数据面慢查询导致的 client-rust `BatchConn` 拥堵、TSO batch 排队和 tokio runtime 线程抢占（以 `T4b` `#481` 第 1 项实测前后对比验证）。 |

**默认组合建议（维护者决定）**：默认启用 **1 + 2（分级短超时与快速重试）+ 4（`ControlRuntime` + `ctrl_kv`）**，并把 **3（连续失败后可控降级）** 作为 `Domain` 可配置读策略，经 `T4b` `#481` 第 1 项实测结果校准阈值。

#### 2.6.3 `#481` 第 3 项：Schema Lease 失效后的只读自动 Stale Read 降级模式（需负责人决定）
当前无论 PoC 退回 `ADR 0003`（`meta leader` 真死时会一起卡死）还是直接报 `8027`（可用性归零），均在 meta region 长时间失联时影响服务。本节提供可开关的**自动降级为只读 Stale Read 模式**供 §7.1 第 3 项决策：

1. **安全不变量证明与严格读时间戳锁定（Old Schema + Old Snapshot）**：
   - 假设节点上一次成功完成并验证通过的有效 schema 为 **`(V_safe, TS_safe)`** —— **`TS_safe` 必须是该次成功 `Reload` 自身所持有的快照 TSO**，**绝不能使用 `lease_expire_ts`**（因 `lease_expire_ts = TS_safe + lease - 1ms` 晚于校验时刻，期间集群可能已经提交不兼容 `V_safe` 的 DDL，例如删索引后写入的新行！）。
   - 任何提交时间戳 **`<= TS_safe`** 的事务均严格发生在该次合法 schema 验证之前或当时，因此集群在 `TS_safe` 时刻持久化在 TiKV 中的数据与索引必然 100% 满足 `V_safe` 的结构定义（无任何漏索引或列编码不匹配风险）。
2. **与其它特性的交互边界**：
   - **MDL 与 `minstartts` 缺失问题（关键安全边界）**：节点在 etcd lease 失效并从 `/tidb/server/info` 摘除之后，**节点上的 `/tidb/server/minstartts/<ddl_id>` 也已随同租约一起被撤销删除！** 这意味着集群 GC Worker **不再**会为本节点的降级读卡住 safe point；因此降级模式的 GC 安全性**完全依赖本地 `SafePointCache` 校验 + `--schema-max-degrade-staleness` 窗口**。
   - **用户显式时间点读（`tidb_snapshot`、`AS OF TIMESTAMP`、`tidb_read_staleness`）**：用户显式指定优先于自动降级，仍按用户参数执行并在超出 GC safepoint 时正常报 `9006`/`8055`。
   - **显式只读事务（RR / Optimistic vs RC）**：
     - 降级前已 `BEGIN` 的 **RR / Optimistic 事务**：其 `start_ts` 天然 `<= TS_safe`，在降级期间**可无缝继续读取同一事务快照直至结束**；
     - 降级期间新发起的 **`BEGIN` / `autocommit`**：固定使用 `TS_safe`（或当需要严格保证可读时校验不晚于 `TS_safe`），并**强制禁用 `MaxTS` 点查优化**（因 `MaxTS` 会绕过 `TS_safe` 读到可能已删索引的最新写入，与 `V_safe` 冲突！）；**Pessimistic RC** 的后续语句语义要求实时最新 TSO，在降级期不可冒进取新 TS，必须显式拒绝或禁止开启新 RC 事务。
3. **配置开关（默认关闭）**：
   - 增加 `--schema-stale-degrade=false`（默认 `OFF`，未批准前不擅自改变可见语义）与最大滞后上限 `--schema-max-degrade-staleness=10m`（默认不超过典型 `tidb_gc_life_time`）。
4. **用户与运维可观测性**：
   - **SQL Warning**：在降级状态下执行的查询追加 1 条 Session Warning（`"schema lease expired, automatically reading stale snapshot"`）；
   - **D00.3 统一日志**：进入与退出降级模式各记 1 条静态消息 `WARN`/`INFO`（结构化字段 `degraded_version`、`pinned_ts`、`reason`），严格按状态边沿去重不刷屏；
   - **Prometheus 指标**：新增 Gauge **`tidbrs_schema_stale_degraded`**（`0` / `1`）。
5. **何时必须彻底放弃并 Fail-Closed 报错**：
   - 一旦 `SafePointCache` 发现集群 GC safe point 已经追过或逼近 `TS_safe`（触发 **`9006 ErrGCTooEarly`**）；或
   - **`SafePointCache` 本身失联超过 99s 过期**（立即报 **`9001 ErrPDServerTimeout`**，绝不允许在 GC 状态未知下盲目继续 stale read）；或
   - 降级持续时间超过 `--schema-max-degrade-staleness` —— **立刻终止降级并返回 `8027` 或显式错误（如退回 `ADR 0003`）**。

---

### 2.7 Part 2g：清除 `PocStorage`，接入 `D07.1` `TikvStore`、MVCC Commit TS 与 `GCOldVersion`

当 `D07.1` 第 2 部分（`tikv::Storage` 与流式快照迭代器）与 `D06.2` 第 2 部分（`GetOldestSchemaVersion`）就绪后，执行最终收口：
1. **彻底移除 `crates/poc/domain/src/ported_domain.rs` 的 `PocStorage`**：
   - `Domain` 直接挂载 `tidb_store::driver::TikvStore`（实现完整 `tidb_kv::kv::Storage` / `Snapshot` / `Client`），同时消除 `NoCoprClient` 胶水。
   - **流式迭代器消除大表峰值 RSS（`#560` 关键点）**：`PocSnapshot::iter`（`ported_domain.rs:207-212`）目前对 `list_tables` 整段范围做 `scan_all` 一次性拉入全量 `Vec<KvPair>` 再迭代；切换至 `D07.1` 真正的流式分批 `KvIterator`，在大表集群（100k–700k 表）全量加载时不产生双倍全量字节缓冲峰值，并支持 `KvSnapshot::set_option` 传入 `CommandPri::High` 与 `3000ms` 超时。
2. **打通 `getTimestampForSchemaVersionWithNonEmptyDiff`（解除 `domain.rs:359` 桩）**：
   - 接入 `D07.1` `store/helper` 的 `GetMvccByEncodedKeyWithTS`，精确读取 `mSchemaDiffKey(version)` 的真实提交时间戳，消除 `report_schema_ts_blocked` 单次警告；`InfoCache::get_by_snapshot_ts` 正式按精确提交 TS 命中缓存（提升 `tidb_snapshot` / stale read 与 `#481` 缓存效率）。
3. **打通 `InfoCache::gc_old_version`（解除 `crates/infoschema/src/cache.rs:356` `D06.2` 桩）**：
   - 遵守 `N0` 分层约束（`InfoCache` 在 rank 9，`ControlRuntime` 在 rank 1，不得在 `tidb-infoschema` 中调用 `Handle::current()` 或反向依赖 `Domain`）：
   - `InfoCache::insert`（`crates/infoschema/src/cache.rs:283-293`）仅在 `version > last_check_version + 128 && last_check_time.elapsed() > 60s` 时触发 GC 条件；通过**依赖倒置**将执行解耦：在 `InfoCache` 注入 `Option<Arc<dyn Fn(i64) + Send + Sync>>`（或 mpsc `UnboundedSender<i64>`）回调，当 `Domain` 创建 `InfoCache` 时，由回调将待检查的 `version` 异步投递给 `ControlRuntime` 上的后台 GC 任务（或由 `Domain::load_schema_in_loop` 按同样 60s/128 版本条件在 `ControlRuntime` 驱动），执行 `D06.2` `meta.GetOldestSchemaVersion` → `Data::gc_old_version(oldest_ver)` 释放已无人使用的历史 `TableItem`/`SchemaItem`/`PartitionItem`（严格保留 `D06.3 spec §9 第 7 条` 修正的 cut 边界保护）。

---

## 3. PoC 同步循环退役与四阶段切流回退方案

为确保线上零中断迁移与随时可控回退，禁止"大爆炸式一次性删除 `poc-domain`"，严格分 4 个 Phase 推进（依赖前置 `D07.1` / `#542` Parts 2–4 就绪状况可先完成 Phase 1–2，待路由/新栈完全接管后完成 Phase 3）：

| Phase | 同步循环主导权 | 运行时切换与接入范围 | 兼容与回退方式 | 进入下一阶段前置门槛（Go/No-Go） |
|---|---|---|---|---|
| **Phase 0（现状）** | `poc-domain::SchemaSync` 主导；独立 `SysVarSync`、`PrivilegeSync`、`ServerIdLease` | `--new-stack=off` 仅跑 PoC；`fallback`/`strict` 时 `poc-domain` 同步驱动 `Domain::reload_at(ts)`；路由器经 `Registry` 校验 | 默认生产模式；`--new-stack=off` 即完全隔离新域 | Part 2a–2e 代码合入并通过本地单测与故障单测 |
| **Phase 1（控制面与辅助同步收拢）** | `Domain` 在后台统一承接 `InfoSyncer` / `GetAllServerInfo`（`D07.2-1`）、`SysVarSync`、`PrivilegeSync`、`ServerIdLease` 与 `ControlRuntime` | 全部模式共享单一 `EtcdClient` + `ctrl_kv`；`SchemaSync` 暂继续管 PoC 元数据缓存与第 0 步路由直到新旧栈双轨收敛 | `--schema-sync-engine=poc`（临时启动参数）一键切回旧 `poc-domain` 全独立循环 | `tools/ab` 全量无回归；`kill_tikv_meta` / `pd_etcd_pause` 故障场景过关；控制面不因 SQL 饱和饿死 |
| **Phase 2（`tidb-domain` 主循环灰度切流）** | `--schema-sync-engine=domain` 默认启用 `Domain::load_schema_in_loop` 与 `Domain::mdl_check_loop`（`#252`/`#549` 合并扫描） | `tidb-domain` 唯一向 etcd 写 `/tidb/server/info`、`/tidb/ddl/*`、`/tidb/server/minstartts`；过渡期内向轻量只读适配器发布版本号供尚在使用的原型/路由对照 | 若异常，保留启动参数 **`--schema-sync-engine=poc`**（确认无不兼容状态变更后重启秒级回切）；紧急可用性问题亦可配置关闭新栈回落原型 | `meta_region_saturate`、`pd_etcd_pause`、`ddl_churn_read_load` 与 `#560` 100k–700k 大表基准验证全过关；停机 5 步无卡死集群 DDL |
| **Phase 3（彻底退役 `poc-domain`）** | 仅 `crates/domain`（`tidb-domain`）存在；`poc-domain` 删除 | 在路由器与 PoC 会话下线（或确认全部读写/元数据已由 `crates/domain` 与 `D07.1` 接管）后，删除 `crates/poc/domain` 与 `PocStorage`，去掉 `--schema-sync-engine` 临时切换参数；**保留** `ADR 0003` 单语句/历史 TS 元数据按需加载路径于 `tidb-domain` + `tidb-infoschema`（供 `tidb_snapshot` / stale read / 降级回退使用） | 回退方式改为常规版本发布回滚 | `D06.5` 全部 **146** 个目标函数（21+125）`converge.py` 清零、`blocked-by:D06.5` 桩全数解除、`check_layers.py` 中对应 legacy 依赖清理 |

---

## 4. 可观测性契约（日志与 Prometheus 指标）

严格遵守 `D00.3` 统一运行日志格式与 `ADR 0006` 指标规范（保持 `scripts/check_log_parity.py` 零回归）：凡移植自 Go 的 Prometheus 指标保留精确 Go 原名（`tidb_domain_*` / `tidb_session_*`），凡 `tidb-rs` 独自新增的扩展指标统一使用 **`tidbrs_*`** 前缀（与 `crates/metrics/src/lib.rs:593-625` 一致）。

### 4.1 Prometheus 指标

`crates/metrics/src/lib.rs` 需对齐补齐 Go `pkg/metrics/domain.go:22-113` 的 `tidb_domain_*`、`pkg/metrics/session.go:84-90` 的 `tidb_session_schema_lease_error_total` 指标及 `tidbrs_*` 健康指标（注意：在 `R13` `#252` 下，只读语句路径不触发 `SchemaChecker::check`，因此 `tidb_session_schema_lease_error_total` 在只读阶段保持为 `0`，保留注册兼容性供未来校验或诊断复用）：

| 指标名（Prometheus） | 类型与标签 | 来源与触发语义 | 备注 |
|---|---|---|---|
| `tidb_domain_lease_expire_time` | Gauge | `pkg/metrics/domain.go:57` / `schema_validator.go:148`: `SchemaValidator::update` 设置最近租约过期 Unix 秒数 | Part 2a |
| `tidb_domain_load_schema_total` | CounterVec `{type}` | `pkg/metrics/domain.go:65` / `domain.go:825,828` / `schema_validator.go:102,111,125,185,191` / `pkg/infoschema/metrics/metrics.go:53`: `succ` / `failed` / `stop` / `restart` / `reset` / `cache_empty` / `cache_miss` / `snapshot` | Part 2a + 2c |
| `tidb_domain_load_schema_duration_seconds` | HistogramVec `{action}` | `pkg/metrics/domain.go:73` / `pkg/infoschema/metrics/metrics.go:55-57`: `total`、`load-diff`、`load-all` 耗时桶 `[1ms .. 524s]` | Part 2c |
| `tidb_domain_infocache_counters` | CounterVec `{action, type}` | `pkg/metrics/domain.go:82` / `pkg/infoschema/metrics/metrics.go:45-51`: `action ∈ {get, hit}` × `type ∈ {latest, ts, version}` | Part 2c |
| `tidb_domain_load_privilege_total` | CounterVec `{type}` | `pkg/metrics/domain.go:90` / `domain.go:2016`: `succ` / `failed` | Part 2c 迁入 `PrivilegeSync` |
| `tidb_domain_load_sysvarcache_total` | CounterVec `{type}` | `pkg/metrics/domain.go:98` / `domain.go:2034-2093`: `succ` / `failed` | Part 2c 迁入 `SysVarSync` |
| `tidb_domain_handle_schema_validate` | CounterVec `{type}` | `pkg/metrics/domain.go:106`（Go 注册表项；注：Go v8.5.8 源码未调用该向量，实际按 `LoadSchemaCounter` 与 `SchemaLeaseErrorCounter` 计数；此处保留注册兼容性） | Part 2a |
| `tidb_session_schema_lease_error_total` | CounterVec `{type}` | `pkg/metrics/session.go:84-90` / `schema_checker.go:72,78`: `changed`（8028）/ `outdated`（8027）；`R13` 下只读语句保持 `0` | Part 2a |
| `tidbrs_sysvar_cache_loaded` | Gauge（已有） | `crates/metrics/src/lib.rs:619`：`1` 已建 / `0` 未建 | 保留兼容 `#539` |
| `tidbrs_route_total{reason="schema_lease"}` | CounterVec（已有） | `#483`：过渡期内路由因 lease 回退或仅新栈报 `1235` 统计 | PoC 退役前保留 |
| `tidbrs_schema_healthy` | Gauge（新增） | Part 2c：`1` 当前 schema sync/reload 处于健康窗口，`0` 最近 reload 失败或 lease/syncer 异常 | Part 2c（替代 `DomainHealth` 状态导出） |
| `tidbrs_unknown_metadata` | GaugeVec `{kind}`（新增） | Part 2d 混合集群检测：`bootstrap` / `peer` / `diff` / `systable` 为 `0|1`；**`table` 为当前检测到的不兼容表总数（`> 0` 告警）** | Part 2d（N11 §4.3） |
| `tidbrs_schema_stale_degraded` | Gauge（新增，若 `#481-D3` 获批） | Part 2f：`1` 处于自动 stale read 降级状态，否则 `0` | Part 2f（`#481` 第 3 项） |

### 4.2 结构化运行日志（`tidb-log` / `D00.3` §4.4 与 `check_log_parity.py` Rule B 合规）

严格遵守 `check_log_parity.py` Rule B（消息字面量**绝不包含 `{}`、`key=` 或动态拼接**，全部动态信息放入结构化 key-value 字段）：

| 事件与级别 | 日志静态消息字面量与有序结构化字段 | Go 来源位置与备注 |
|---|---|---|
| Schema 增量加载成功 `INFO` | `"diff load InfoSchema success"`, `[isV2, currentSchemaVersion, neededSchemaVersion, elapsed time, gotSchemaVersion, phyTblIDs, actionTypes, diffTypes]` | `domain.go:355`（已在 `crates/domain/src/domain.rs:302-311`） |
| Schema 增量加载失败 `ERROR` | `"failed to load schema diff"`, `[error]` | `domain.go:368`（非 L2 拒服错误时退回全量 reload） |
| Schema 全量加载成功 `INFO` | `"full load InfoSchema success"`, `[isV2, currentSchemaVersion, neededSchemaVersion, elapsed time]` | `domain.go:414` |
| Schema 加载耗时过长 `WARN` | `"loading schema takes a long time"`, `[take time]` | `domain.go:857` |
| Loop 内 reload 失败 `ERROR` | `"reload schema in loop failed"`, `[error]` | `domain.go:1157,1163` |
| Loop 退出 `INFO` | `"loadSchemaInLoop exited."` | `domain.go:1145` |
| SchemaValidator 启停 `INFO` | `"the schema validator stops"` / `"the schema validator restarts"` | `schema_validator.go:101,112` |
| MDL 抢锁上报 `INFO` / `WARN` | `"mdl gets lock, update self version to owner"` `[jobID, version]` / `"mdl gets lock, update self version to owner failed"` `[jobID, version, error]` | `domain.go:1125,1129` |
| 长事务阻塞 DDL `INFO` / `DEBUG` | `"old running transaction block DDL"`, `[table ID, jobID, connection ID, elapsed time]` | `session.go:4953-4955`（`> 1m` 用 `INFO`，否则 `DEBUG`） |
| Domain 停机完成 `INFO` | `"domain closed"`, `[take time]` | `domain.go:1320` |
| Commit TS 桩单次告警 `WARN` | `"schema version commit ts is not available, logged once"`, `[error, version, reason]` | `#484`（`crates/domain/src/domain.rs:384`，Part 2g 后消亡） |
| 过渡期路由切态 `WARN`/`INFO` | `"schema lease is not admissible, statements go to the PoC instead of the new stack"` `[reason, loaded_version]` / `"schema lease is admissible again, statements go to the new stack"` `[loaded_version]` | `#483`（仅在运行↔暂停翻转时记 1 条，PoC 退役后撤除） |
| Part 2d L1 升级基线告警 `WARN` | `"detected newer cluster metadata"` `[kind, version, expectedMax]` | Part 2d（按 `(kind, version)` 进程内去重） |
| Part 2d L2 未知 diff 拒服 `ERROR` | `"cannot read metadata written by a newer TiDB: unknown schema diff type"` `[diffType, schemaVersion]` | Part 2d L2（触发停准入与注销 etcd） |
| Part 2d L3/L4 表/系统表不兼容 `ERROR` | `"cannot read metadata written by a newer TiDB: incompatible table metadata"` `[kind, db, table, tableID, tableVersion, error]` | Part 2d L3/L4（按 `(tableID, version)` 去重） |

---

## 5. 测试、故障演练与大表规模验证计划（`#483` / `#481` / `#560`）

> 说明（`CONSTITUTION.md §9.1(c)` 界限）：本节中的数值目标（如控制面心跳响应 `< 10ms`、`#560` RSS 与 P99 观测期望）属于内部工程质量校验阈值，尚待 **`T4b` / `T4c` 真实集群基线实测**校准，不构成对外改变用户可见 SLO 契约。

### 5.1 单元测试、集成测试与 `converge` 验证矩阵

1. **既有基线保持绿灯**：Part 1 的 `load_info_schema.rs`、`schema_ts_warning.rs`、`crates/domain` 单测与路由器 `real_prepare_is_blocked_and_restored`；Part 3（`#539`）的 `sysvar_cache_unit.rs`、`sysvar_loader.rs`、4 项路由器 sysvar 测试；`#480` 的 `privilege_loader.rs`；`#550` 的 `min_start_ts.rs`、`safepoint.rs`；`#562` 的 `server_id.rs` 状态机测试。
2. **Part 2a–2g 新增核心单测与集成测试（无需外部集群即可 CI 运行）**：
   - **Part 2a**：`enqueue`（索引 `0` 不合并、`max_cnt` 截断与 `<= 0` 禁用）、`contain_in` 子集匹配、`ActionFlashbackCluster` 哨兵 `-1` 与 `kill_non_flashback_cluster_conn` 调用、`Restart` 阻断旧版本 `ResultFail`（`8028`）与 `500ms × 10` 重试耗尽返回 `8027`；
     - `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17b crates/domain/src/schema_validator.rs crates/domain/src/schema_checker.rs`：验证 `schema_validator.go + schema_checker.go` **`16/16`**（总计 `VS1-17b` `16/20`）。
   - **Part 2b**：`ServerInfo` JSON 与 Go bytes **在剥离 `disable_rpc` 字段后逐字节一致**（`crates/poc/domain/src/serverinfo.rs:129-140` 迁入并对齐 `disable_rpc = !has_status_server`）、`GetAllServerInfo`（5 次重试与单节点格式损坏立即报错）、`GetDDLOwnerFn` 缓存同步读取零阻塞、`ReportMinStartTS` 四路最小合并（processlist + cursor + internal session + `InfoCache.recent_min_ts` + `get_min_inner_txn_start_ts` + `gc_max_wait_time` 下界）及 `D07.2-1` `build_tidb_mem_cop_tasks` 基于 mock server list 的真实端到端测试（移出 govec 豁免）。
   - **Part 2c**：`load_schema_in_loop` 对模拟 `GlobalVersionCh`、定时 `lease/2`、`Syncer::Done` → `Stop` → `must_restart_syncer` → `must_reload` → `Restart` 状态机测试（验证 `VS1-17b` **`20/20`**）、`WatchGlobalSchemaVer` 退出令牌可控取消、`init` 只读不写 `"0"`；`/tidb/privilege` 5ms/128 事件批量合并与自发 `ServerID` 过滤；`/tidb/sysvars` 单 watcher 联动；`Domain::Close` 5 步严格先后顺序断言。
   - **Part 2d**：L1–L4 混合集群升级模拟测试：`bootstrap > 232` 仅告警；未知 `SchemaDiff.Type` 验证 **`load_info_schema` 不退回全量加载**、节点立即停服且主动注销 etcd 键；`TableInfo.Version > 5` 及 `unmarshal_json_strict` 未知字段仅阻断对应单表（`tidbrs_unknown_metadata{kind="table"}` 精确计数）；核心系统表缺列触发 L4 节点级拒服并注销 etcd。
   - **Part 2e**：`mdl_check_loop` + mock `SessionManager` 验证新栈 `PREPARE` /（及过渡期 PoC）显式只读事务持锁时 `PutKVToEtcdMono` 被精准扣留、事务释放后立即通过 CAS 写入 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`、`jobCache > 1000` 清空、`EnableMDL = false` 写带 lease 路径、`report_metadata_locks` 等 3 桩移除且 stub ratchet 下降。
   - **Part 2f**：`ControlRuntime` 独立调度证明（模拟 `ExecPool` 全核忙等下，控制面 `/status` 与 schema sync 心跳延迟 `< 10ms`）；`ctrl_kv` 短超时快重试测试；若 `#481-D3` 获批，增加降级模式下锁定 `TS_safe`（不越向 `lease_expire_ts`）、`MaxTS` 关闭、`SafePointCache` 过期报 `9001` 与触 GC 报 `9006` 强制退出测试。
   - **Part 2g**：`gc_old_version` 多版本并发读取安全性（复现并扩展 D06.3 `readers_at_a_fixed_version_while_the_builder_writes` 压测，验证由 `ControlRuntime` 驱动 GC 正常释放老版本 `TableItem` 而截断线仍在读版本完好）。
3. **`converge.py` 全块收口**：随 Part 2 各分期推进，最终以 `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/domain/src/*.rs` 使 `D06.5` 全部 **146 个目标函数（21 已移植 + 125 分期移植）**达到 `100%` 匹配，217 个 `X`/延迟/豁免函数在 tracker 精确标明理由。

### 5.2 集群故障演练扩展（`tools/ab/faults/`，`#483` & `#481` 第 1 项）

**基线状态**：`#481` 第 1 项要求在真实 3-TiKV + Go v8.5.8 集群采集的基线对比数值**尚未在当前阶段实测，排期归入 `T4b` 执行并回写本文档**。在 `tools/ab/faults/faults.py`（当前已有 `split_merge`, `transfer_leader`, `kill_tikv`, `kill_tikv_meta`, `slow_tikv`, `net_cut`, `pause_tikv`, `wide_rows`）基础上新增 4 个场景（均采用 **Go v8.5.8 (A) vs tidb-rs (B)** 并跑校验）：

| 场景名 | 故障注入方法 | 核心观测指标（A vs B）与目标预期 |
|---|---|---|
| **`meta_region_saturate`**（`#481` 第 1 项） | 通过 `faults.py` 已有的 `meta_region(pd)` 定位 `mSchemaVersionKey` 所在 TiKV Store，利用 cgroup CPU 压紧或重并发压满该 TiKV 的工作池，持续超过 `2 × lease`（如 `90s`），而后解除 | **实测记录（待 `T4b` 填入基线数据）**：<br>1. 从注入故障到首次出现 statement 报错（`8027` 或 timeout）的时间；<br>2. 累计失败 `Reload` 次数与切回回退/降级时间点；<br>3. 故障解除后服务 P99 恢复正常的时间。<br>**目标**：Part 2f 上线后，tidb-rs 在高优 `ctrl_kv` + 短超时快重试保护下，对同等 TiKV 拥堵的抗过载存活时间显著长于普通路径且不先于 Go 全线崩溃。 |
| **`pd_etcd_pause`**（`#483`） | 对 PD 进程或内嵌 etcd 网络做 `SIGSTOP` / `iptables DROP` 持续 `70s`（覆盖 `45s` lease 与 `90s` serverinfo session 边界），期间混合发送普通文本 SELECT、双边 PREPARE/EXECUTE 与仅新栈 PREPARE 的 EXECUTE | 验证 45s 边界无错结果；Go DDL 不因误判释放数据；恢复后（`#483` PR 实测参考 ~`0.85s–1.8s` 自动恢复），仅新栈预处理语句无需客户端重连/重 PREPARE 即自动回到新栈，日志切换仅记 1 对 `WARN`/`INFO`。 |
| **`ddl_churn_read_load`** | 后台持续执行高频率 `ADD/DROP INDEX`、`ADD/DROP COLUMN`、`TRUNCATE`、`EXCHANGE PARTITION`、`FLASHBACK CLUSTER`，同时 A/B 双边执行点查、范围扫、`PREPARE/EXECUTE` 与持续跨 DDL 的显式只读长事务 | 1. 新栈不阻塞/不漏掉 MDL（长事务期间 DDL 被预期阻塞直至事务结束，`SELECT` 读不到未提交/已删旧结构）；<br>2. 跨批 diff 与 version gap > 10000 回退全量加载时无 `8028` 误报、无漏行或幻读数据；<br>3. `FlashbackCluster` 正确触发清理非 flashback 连接。 |
| **`mixed_cluster_upgrade_guard`**（N11 §4.3） | 使用带高版本元数据的测试集群/注入写入（`tidb_server_version = 233`、未知 `SchemaDiff.Type = 250`、`TableInfo.Version = 6`、表 JSON 增加未知测试字段），运行读写混合查询 | 确认 L1 仅记 WARN 不中断服务；L2 立即停止准入且主动摘除 etcd key（同集群 Go TiDB 的下一次正常 DDL 不被该节点无限卡死）；L3 仅阻断受影响表（报 `1105`），其他库表 0 错误与 P99 0 抖动。 |

### 5.3 `#560` 大表规模验证与内存/P99 优化路线（~700k 表，最低 100k 表）

针对 `#560`（Go v8.5.8 在 ~700k 表时因 InfoSchema v2 内存膨胀触发 Go GC 拉高查询 P99；Rust 无 GC 但仍面临克隆、锁竞争与堆碎片风险），结合当前代码（`crates/infoschema/src/infoschema_v2.rs:116-173,739-890` 与 `crates/poc/domain/src/ported_domain.rs:207-212`）明确定位 4 个关键风险点与实测验证计划：

1. **已识别的代码级内存与锁隐患（D06.3 + D06.5 交叉点）**：
   - **索引 Key 重复 String 堆分配**：`infoschema_v2.rs:116-120,887-905` 中 `NameKey = (String, String, i64)`、`SchemaKey = (String, i64)`、`FkKey`、`ResidentKey` 为每个表在插入 `BTreeMap` 时重新 `clone()` 小写字符串，700k 张表在 `by_name` / `table_info_resident` 等索引产生百万级独立短字符串小块堆分配与碎片。
   - **全量加载 `reset_before_full_load` 高峰值拷贝与逐项写锁**：`infoschema_v2.rs:758-879` 先对每棵 `BTreeMap` 读锁遍历克隆全部 700k 个 pivot（`Vec<TableItem>` 等），随后在循环中对每个表逐一调用 `btree_set`（每次单独 `ptr.write().insert(...)` 争抢全局 `RwLock` 写锁）插入 tomb！700k 表全量加载期间不仅持有临时百万级克隆 `Vec`，还反复抢占与查询读者共享的 `by_id`/`by_name` `RwLock`。
   - **`InfoCache::gc_old_version` 尚未打通（`blocked-by:D06.2`）**：当前历史 version item 随 DDL 次数线性累积不释放（Part 2g 打通前无法清理）。
   - **`PocSnapshot::iter` 全量缓冲**：`ported_domain.rs:207-212` 的 `scan_all` 把单库（甚至单库 700k 表时）全部 KV 原始 JSON 字节一次拉入 `Vec<KvPair>`（Part 2g 迁至流式 `D07.1` 迭代可消减全量 load 瞬时峰值 RSS）。

2. **基准测试方案（`Go v8.5.8` vs `tidb-rs`，先测后改，协同 `D06.3` 归档，排期于 `T4c`）**：
   - **集群规模**：目标 **700,000 张表**（资源受限环境下低配基准至少 **100,000 张表**，分布于多库或高密度单库，同时覆盖含多个索引与分区的表）。
   - **测量指标**：
     1. 空闲基线加载与全量 `Reload` 期间的 RSS 峰值 / 驻留字节 / `jemalloc stats.allocated`（推算每表、每版本内存字节）；
     2. 单次全量 `Reload` 总耗时、`tryLoadSchemaDiffs` 增量应用耗时；
     3. 在全量 `Reload` 及并发 DDL churn（每秒 1–5 次 `ALTER`/`CREATE`）背景压力下，前台点查（`MaxTS` 与 `TSO`）和短范围查询的 **P50 / P99 延迟**与**最长单次卡顿 (`max_stall_ms`)**。
   - **优化备选（仅在基准实测显露瓶颈后按序实施）**：
     - (i) Part 2g 流式迭代器替换 `scan_all` + 打通 `gc_old_version`（**D06.5 必做**）；
     - (ii) `reset_*_before_full_load` 改用单次写锁批处理与合并读写锁窗口（归 **D06.3**）；
     - (iii) 索引键共享 `Arc<str>` / `CIStr`（消除百万级重复 `String` 分配，归 **D06.3**）；
     - (iv) 控制面与数据面物理线程隔离（已在 Part 2f 确保全量 JSON 解析 CPU 不抢占前端查表线程）。

---

## 6. 与 Go v8.5.8 的已知差异

下表汇总全部已确认及 Part 2 引入的 Go 行为差异（`#539` §8.4 完整继承并标注在 Part 2c 的演化）：

| # | 差异点 | 类别 | Go v8.5.8 行为与位置 | tidb-rs 行为与理由 / 用户可见影响 |
|---|---|---|---|---|
| 1 | **拓扑注册 `/topology/tidb` 默认关闭与 `ServerInfo.disable_rpc` 扩展** | 永久（待 D1 终审） | 默认写 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`（`domain.go:1555-1558`, `info.go:765-784,962`）；Go `ServerInfo` 无 `disable_rpc` 字段（`info.go:139-211`） | 默认不写 `/topology/tidb`，避免 TiProxy 按整条 TCP 连接把含写流量路由至只读节点（N11 §4.1 D1）。`ServerInfo.disable_rpc` 是 ADR 0005 扩展字段（`!has_status_server`，开 gRPC status port 时为 `false` 以便接收跨节点 `TypeKill` 与 `CLUSTER_*` 请求）。 |
| 2 | **禁止参选任何 Owner 与写路径后台循环，且 `syncer.init` 不 CAS 初始化版本键** | 永久 | 默认参选 DDL / stats / bindinfo / autoid owner，运行 disttask、TTL、RU writer、AutoAnalyze（`domain.go:1519-1570`）；`syncer.go:201-204` CAS 初始化 `/tidb/ddl/global_schema_version` 为 `"0"` | 启动硬断言不构造任何 `OwnerManager`、不参选任何 owner，`EtcdSchemaSyncer::init` 不主动向 etcd 初始化写入全局 schema 版本键。 |
| 3 | **混合集群遇到未知升级元数据主动拒服** | 永久（待 D7 终审） | 忽略 `TableInfo.Version > 5`（`pkg/meta/model/table.go:85`）、未知 `SchemaDiff.Type` 按 default 更新单表（`pkg/infoschema/builder.go:65-110`）、高 bootstrap 版本仅跳过升级（`bootstrap.go:1611-1616`）、JSON 忽略未知字段 | 见 Part 2d：未知 `SchemaDiff.Type` 节点级拒服（`1105`，`load_info_schema` 不退回全量）并注销 etcd；`TableInfo.Version > 5` / 严格未知字段表级拒服（`1105`）；高 bootstrap 仅告警；核心系统表架构不兼容节点级拒服。防长期滞留旧版本误解析新元信息（N11 §4.3）。 |
| 4 | **`SchemaCacheSize = 0`（无上限 v2）与无 v1/v2 切换** | 永久（`R9`） | v8.5.8 允许 v1 与 `tidb_schema_cache_size = 0` 触发特定行为（`domain.go:602`） | 仅存在 v2 且 `0` 代表无上限缓存（D06.3 §5.6），已记 `docs/compatibility.md`。 |
| 5 | **禁用 `domainutil.RepairInfo`、`ActionUnlockTable` memcache 与 `schemaFilter`** | 永久 | 支持 repair mode、`mem_cache.Delete`（`schema_validator.go:160-162`）与 next-gen `schemaFilter`（`domain.go:293-420`） | 只读节点不修复元数据、不开启写路径 memcache（`ActionUnlockTable` 清理为 no-op/`X`）、不支持 keyspace（N11 §1）。 |
| 6 | **新栈 `PREPARE` 与显式事务均保持读不查 lease（`#252` `go-gap`）** | 跟随 Go（`R13`） | 只在写事务提交查 lease，只读提交与 autocommit 不查 lease 也不锁 MDL（`session.go:510-513`, `preprocess.go:2101`） | 新栈严格跟随 Go；在 PoC 退役前的过渡期，PoC 与路由器准入仍维持 TSO 级 lease 检查（`#475`/`#483`）。 |
| 7 | **PoC 显式只读事务在接管前暂不报 MDL（`#549` 第 1 项；`minstartts` 已由 `#550` 解决）** | 临时（Part 2e / `D12.12` 消除） | 所有显式事务均参与 MDL 与 `minstartts` | `#550` 已合入 `minstartts` 上报（[D05.4 spec](../D05.4-sessiontxn/spec.md) §6.5 第 2 条）；仅 PoC 显式只读事务暂不上报 MDL，由 Part 2e 统一扫描与 `D12.12` 接管显式事务彻底关闭 `#549`。 |
| 8 | **`getTimestampForSchemaVersionWithNonEmptyDiff` 与 `gc_old_version` 暂时为桩** | 临时（Part 2g 消除） | TiKV store 下取真实 MVCC 提交 TS 并异步 GC 旧条目（`domain.go:432`） | Part 2g 前取 `0`（仅首次记 WARN `#484`）且不清理 `Data` 旧 version 索引项（SIEVE 仍受控）。 |
| 9 | **`SysVarSync` 首载失败不终止启动、不跑写钩子与非阻塞读取（`#539` §8.4 合集）** | 永久/局部临时 | 1) 启动首载失败进程直接退出（`session.go:3723`）；<br>2) `rebuild` 运行全量 `SetGlobal` 钩子（`sysvar_cache.go:141`）；<br>3) 新会话开路径缓存空时同步阻塞 rebuild（`session.go:1296,4144`）；<br>4) 类型校验警告进调用方语句；<br>5) 无 `tidbrs_sysvar_cache_loaded` 指标 | 1) 不停节点，首载前路由器挡回 PoC（`off` 模式用默认）；<br>2) 暂不跑写 meta/写 PD 钩子（`#537` 跟进），仅同步 `#542` 5 个只读原子量与 `domain_sysvars` 只读项；<br>3) 新会话绝不阻塞读 TiKV；<br>4) 校验警告不进会话上下文；<br>5) Part 2c 起补全 `tidb_domain_load_sysvarcache_total` 并补齐 etcd TLS 配置。 |
| 10 | **PoC 回退 `SET x = DEFAULT` 用编译默认、ControlRuntime 隔离与无内部 SQL** | 临时 / 架构优化 | 统一共用连接池、`SysSessionPool` 跑 restricted SQL；无 PoC/新栈两份会话状态 | PoC 退役后 `SET x = DEFAULT` 统一读集群全局变量；`ControlRuntime` + `ctrl_kv`（Part 2f）提供比 Go 更强的控制面隔离；MDL 扫描直读 `tidb-tablecodec`（Part 2e）。 |

---

## 7. 决策（严格遵守 `CONSTITUTION.md` 第九章）

### 7.1 需要负责人决定（`CONSTITUTION.md` §9.1）

> **与既有 [N11 spec](../exceptions/N11-cluster-readts/spec.md) §6（D1–D11）的对账状态说明**：
> - **已定 / 转移至其他块处理**：**D2**（`server_id` + global KILL，已由 `#542` 决策 7 确认）、**D3**（新栈读不查 lease，已由 `#146`/`#252` `R13` 确认）、**D4 / D5**（PoC 过渡期暂沿用 45s + 回退 `ADR 0003`，PoC 退役后 D4 演进为下面的 **`#481-D3`**）、**D6**（显式只读事务按 Go 无限期阻塞 DDL 直至事务结束，Part 2e `mdlCheckLoop` 照此实现并在长阻塞日志中暴露告警；跨块暂保持 `N11 D6` 推荐方案 **(a)**）、**D8**（显式只读事务语法与 `1792`，已由 `#146`/`#547` 确认）、**D9–D11**（`LowResolutionTs` 后台刷新、`tidb_replica_read` 与 `tidb_rc_read_check_ts` 显式报错——全部归属 **`D05.4` / `D07.1`** 处理，不在 `D06.5` 重复裁决）。
> - 以下**仅保留**本块中直接决定外部可观测行为与范围的 **4 项待定问题**：

| # | 议题 | 选项 | 推荐方案与理由 |
|---|---|---|---|
| **D1**（继承 N11 D1） | **是否向 etcd `/topology/tidb/<ip>:<listening_port>` 注册** | **(a)** 默认不注册（沿用 ADR 0005 / Part 2b 现状）；<br>**(b)** 默认注册，使 TiDB Dashboard 与 TiProxy 立即可见。 | **推荐 (a)**：TiProxy 按整条 TCP 连接转发而不做读写分离（ADR 0009 §2），一旦进 topology 就会将含 `INSERT`/`UPDATE` 的连接分配到只读节点导致大量报错；tidb-rs 发现机制按 ADR 0009 另走独立前缀。 |
| **D7**（继承 N11 D7） | **混合集群滚动升级 4 层防护（Part 2d）** | **(a)** 采用 Part 2d 4 层防护（未知 diff 与系统表架构不兼容触发 `1105` 节点级拒服并注销 etcd；`TableInfo.Version > 5` / 严格 JSON 未知字段表级报 `1105` 拒服；高 bootstrap 仅告警）；<br>**(b)** 照 Go v8.5.8 静默忽略（遇到新表版本/未知 JSON 字段或未知 diff 时继续运行）。 | **推荐 (a)**：`tidb-rs` 在升级后的集群里可能长期滞留旧版本，静默按旧格式解析新表结构或新 DDL 存在漏读索引、误解编码的静默数据错误风险；明确报 `1105 (HY000)` 并主动注销 etcd 既保障结果正确又不阻塞 Go 节点推进集群 DDL。 |
| **`#481-D3`**（`#481` 第 3 项 / 替代 D4） | **Schema Lease 失效后只读节点是否提供自动 Stale Read 降级模式（§2.6.3）** | **(a)** 不引入自动 stale read，lease 失效后继续按既有策略等待重载后退回 `ADR 0003` 逐语句读 meta region（或报 `8027`）；<br>**(b)** 引入 `--schema-stale-degrade`（默认 `OFF`），打开时节点锁定在最后已验证 **`TS_safe`** 提供旧快照读（禁 `MaxTS`、附会话 Warning，超过 `--schema-max-degrade-staleness`、`SafePointCache` 超时 `9001` 或触发 GC `9006` 时强制退场报错）。 | **推荐先行落地 (b) 作为默认关闭的可选开关，待 `T4b` 实测后再定默认值**：默认 `OFF` 不改变既有语义，但对极端 meta region 拥堵/失联场景可给予只读集群管理员"保可用不返回 stale 错误"的逃生出口；启用与否直接影响用户是否能容忍读取到旧快照数据，须负责人定夺。 |
| **D06.5-SlowQ** | **`pkg/domain/topn_slow_query.go`（17 函数）及 `Domain.{LogSlowQuery, ShowSlowQuery, topNSlowQueryLoop}`（3 函数）归属** | **(a)** 移出 `D06.5`，统一归入 **`D14.2`**（slow log、stmt summary、topsql 与 `INFORMATION_SCHEMA.SLOW_QUERY` 联动）；<br>**(b)** 标为 **`X`**（仅由节点级慢查询日志文件 + cluster 表读文件解决，不维护 Go 的堆内 TopN 环）。 | **推荐 (a)**：Go 中 `SHOW SLOW` 与内存 `CLUSTER_SLOW_QUERY` 与 `D14.2` / `D12.13` 强耦合，合并入 `D14.2`（P5）整体设计与取舍更合理。 |

### 7.2 维护者已定（`CONSTITUTION.md` §9.2，不改用户可见语义）

1. **Part 2a–2g 七段落地顺序与 PoC Phase 0–3 渐进退役策略（§2、§3）**：通过内部模块重组与 `--schema-sync-engine=domain|poc` 临时开关完成切流，对 SQL 客户端透明。
2. **`#481` 第 2 项 Meta Region 读隔离方案（§2.6.2）**：优先落地 `ControlRuntime` + 独立 `ctrl_kv` + `CommandPri::High` + 专用 `RequestSource` + 45s 预算内分级短超时快重试；连续失败后可先试 `FollowerRead`，并明确在完全卡死 Leader 上需依赖 `StaleRead`（§2.6.3），均保持快照因果一致性而不改变语义。
3. **单一 `EtcdClient` 复用 `/tidb/sysvars` 等 5 条 watch（§2.3.2）与 `refreshMDLCheckTableInfo` 直读 `tidb-tablecodec`（§2.5）**：消除 `sysvar_loader.rs` 与 `privilege_loader.rs` 重复 `/tidb/sysvars` watcher、多条独立 etcd 连接/线程与无谓 Restricted SQL 依赖，遵循 `N0` rank 12 分层规范。
4. **`tidb-model` `unmarshal_json_strict` 开关仅在 `Domain` schema reload 启用（§2.4）**：保障 L1 测试与 `govec` 向量零变动。
5. **`#539`（`#521`）既定内部规则（§2.0.4）**：`SysVarSync` 全模式启用、首载失败不致命、后续命令重试加载、`off` 模式默认兜底、`SetGlobal` 写副作用钩子留由 `#537` 分类跟进。

### 7.3 本文所用 ID

| ID | 含义 |
|---|---|
| `D00.3` | 运行时日志（`tidb-log`）与运维可观测格式规范（含黄金日志字段契约） |
| `D01.10` | 磁盘溢写（disk spill）与临时存储执行器限制块 |
| `D04.1` | 认证与权限检查块（`tidb-privilege`、`mysql.*` 权限表） |
| `D05.2` / `D05.3` / `D05.4` | 会话变量（`SessionVars`）/ 会话（`tidb-session`）/ 事务上下文与 stale read（`tidb-sessiontxn`） |
| `D06.1`–`D06.7` | 元数据模型（`tidb-model`）/ meta 读取（`tidb-meta`）/ InfoSchema v2（`tidb-infoschema`）/ table 抽象 / **Domain 与 Schema 同步（本块 `tidb-domain`）** / 内存表 / systable 写入与 sysvar cache（`tidb-systable`） |
| `D07.0`–`D07.3` | KV 接口 / Store driver（`tidb-store`）/ Coprocessor 客户端（`D07.2-1` `buildTiDBMemCopTasks`）/ DistSQL |
| `D10.2` / `D10.8` / `D11.2` / `D12.1` / `D12.12` / `D12.13` / `D13.1` / `D13.2` / `D14.1` / `D14.2` | 路径选择 / 点查 / 统计信息加载 / 读执行器 / SIMPLE 与事务语句 / 内存表读取 / Plan Cache / SQL Binding / Metrics / 慢日志与诊断 |
| `DEF.MPP` / `N0` / `N3` / `N10` / `N11` / `A3` | 不支持特性（TiFlash/MPP）/ Crate 分层 / 运行时并发与内存控制 / Resource Control & Runaway / 集群成员与只读节点例外规范 / 缓存实现例外 |
| `VS1-14m` / `VS1-17` / `VS1-17b` | 垂直切片任务项：新栈 MDL 上报 / Schema 加载第 1 部分 / SchemaValidator & Checker & Loop 第 2 部分 |
| `ADR 0003` / `ADR 0005` / `ADR 0006` / `ADR 0008` | 逐语句历史 TS 读 schema 回退路径 / 加入集群 schema sync 协议 / Metrics 规范 / 事务可见性与 Safepoint |
| `R9` / `R13` / `R35` | `rulings.toml` 已确认裁决：`tidb_schema_cache_size=0` 无上限 / `#252` autocommit 读不锁 MDL 且不查 lease / 构建元数据版号格式 |
