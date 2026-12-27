# D06.5 schema 同步与 domain：spec

块 D06.5（ROADMAP P2 L4）：`pkg/domain`（tracker `func_blocks.tsv` 登记 `363` 个函数）与 `pkg/ddl/schemaver` 的节点侧同步协议。核心 crate 为 `tidb-domain`（`crates/domain`，N0 层级 `rank 12`）。

当前状态（更新至 2026-12-22，基线 `main@c3f6e3ef` / `tidb-rs-tracker@b2760b8`）：
- **第 1 部分（`VS1-17`）与第 2 部分（Part 2a–2g 主体）已合入 `main`**：`crates/domain` 已落地 `SchemaValidator`（12 函数）、`SchemaChecker`（4 函数）、`InfoSyncer`（47 函数）、`EtcdSchemaSyncer`、`loadSchemaInLoop`/`mustReload`、`mdlCheckLoop`、`UpgradeGuard`（L1–L4）、`ControlRuntime` + `ctrl_kv` 隔离、`TikvStore` 直连、`Domain::get_session_cache`/`get_global_var`、`InstancePlanCache` 与 `D14.2` TopN slow query、`D11.2` stats、`D13.2` bindinfo 挂载；`--schema-sync-engine=domain` 已为 `tidb-server-bin` 默认值，`converge.py --item VS1-17b` 已匹配 `20/20`。
- **`#560` Phase 2 → Phase 3 过关门槛已全部解除**：D06.3 S1–S5（`#1435`/`#1438`/`#1441`/`#1442`/`#1444`）在 700k 表 / 512 MiB 基准下已达 `VmRSS = 295.9 MiB`（`0.51×` Go v8.5.8，远低于 `≤ 1.2×` 门槛）、冷加载 `7.10s`（`1.24×` 快于 Go）、并发 reload `max_stall = 0.94 ms`（`15.7×` 低于 Go）。
- **第 3 部分（Phase 3 收口，本文新增 §8 增量规格）**：定义最终两片 **S1（`VS1-17b` 收口 + 控制面子循环迁入 `tidb-domain`）** 与 **S2（`D06.5-P3` 补齐 + 彻底删除 `crates/poc/domain` + `KILL` 入新栈与 `poc_unfit_error` 移除后未同步系统变量与 Go 一致性验收 + tracker 关块）**。

---

## 前置已确认决策与既有约束（非本 spec 待定项）

本节汇总已经由负责人或既定架构规范确认、本 spec 直接遵循的约束，**不列入** §7.1 的待定清单：

1. **新栈读语句不查 lease、autocommit 不登记 MDL、点查用 MaxTS（`#146` / `#252` `go-gap`，2026-11-15 负责人确认，[rulings.toml](../../docs/testing/rulings.toml) `R13`）**：新栈执行路径严格按 Go v8.5.8 移植，只读语句提交前不查 `SchemaChecker`，autocommit 读与 `EXECUTE` 不登记 MDL，PK / 唯一键点查使用 `MaxTS`；`SchemaValidator` / `SchemaChecker` 并非未接入死代码（Rule 11）——在 Phase 0 起通过 `--schema-sync-engine=domain` 挂入 `Domain::reload` 与主循环，服务于 `VS1-17b`（`20/20`）对齐、过渡期健康准入/诊断、`Restart` 后跨版本断档保护及未来读写写入校验。
2. **仅保留 InfoSchema v2 与 `tidb_schema_cache_size = 0`（[D06.3 spec](../D06.3-infoschema/spec.md) §1.2、§5.6，`rulings.toml` `R9`）**：v1 永不移植；`enableV2` 恒为真，无 v1/v2 切换分支；`tidb_schema_cache_size = 0` 表示 v2 缓存容量不设上限（SIEVE 仅在非零配置时淘汰表对象）。
3. **SysVar 缓存全模式启用与首载 fail-safe（`#539` / `#521`，2026-11-27 维护者确认，见 §2.0.4）**：在所有 `--new-stack` 模式（包括 `off`）启动 `SysVarSync`；启动时读不到 `mysql.global_variables` 不阻止节点启动；rebuild 阶段暂不执行带全局写/PD 副作用的 `SetGlobal` 钩子（`#537` 跟进）。
4. **运行时控制面设计、`/tidb/server_id` 租约与 Go 原生停机序（`#542` / `#545` `runtime-control.md` & 已合入 PR `#562`）**：
   - `#545`（`N3-A1` [runtime-control.md](../exceptions/N3-A1-concurrency-memory/runtime-control.md)）确立了：控制面与专用轻量 `ctrl_kv` 隔离至 2 线程 `ControlRuntime`（`tidb-rs-ctrl`）、`SysVarSync::rebuild` 对 5 个只读全局内存/OOM 原子量执行白名单同步、`/tidb/server_id/<id>`（12h TTL / 5m keepalive / 6h 失联全断连）与 `globalconn` 连接 ID 编码；并已同步采用 **Go 原生停机 5 步序**（先停接入并排空/强杀客户端连接，再由 `Domain::Close` 释放 etcd 与 `/tidb/server_id`，参见 §2.3.4）；
   - **PR `#562`（`#542` Part 1）已合入 `main`**：落地 `KILL` / `KillCancel` / `ExecType::TypeKill` RPC、`poc-domain` 的 `ServerIdLease`、even `globalconn` 分配与 panic 日志接线；`crates/server-bin/src/main.rs` 中 `#562` 暂留的先退 etcd 顺序将在 Part 2c / cutover 时随 `Domain::Close` 一并修正为 Go 原生停机序；
   - `ControlRuntime`、`ctrl_kv` 与 `SysVarSync::rebuild` 5 变量白名单属于后续 **`#542` Parts 2–4**（尚未在 `main` 落地，为本 spec Part 2f / `T2f` 的前置依赖）。
5. **版本字符串与 SemVer 协议兼容（`rulings.toml` `R35`）**：`ServerInfo.version` 使用 `8.0.11-TiDB-v8.5.8+tidb-rs.<short>` 构建元数据格式，确保 Go `detectAndUpdateJobVersionOnce`（`pkg/ddl/ddl.go:1002-1048`）识别为 `>= 8.4.0` 而维持集群 DDL job v2 协议正常运作。
6. **PoC 显式只读事务与 `#549` / `#550` 现状**：`#547` 在原型会话引入显式只读事务（`crates/poc/session/src/txn.rs:2`），已合入 `main` 的 `#550` 已经为原型与新栈的活跃只读事务/非 MaxTS 语句**完整实现了 `minstartts` 上报与 `9006`/`9001` 可见性检查**（`StartTsGuard`，[D05.4 spec](../D05.4-sessiontxn/spec.md) §6.5 第 2 条）；`#549` 目前**仅第 1 条（PoC 显式事务不向集群登记/上报 MDL）仍未关闭**，将在本 spec **Part 2e** 合并扫描及 `D12.12` 新栈接管显式事务后彻底消除。

---

## 1. 现状、范围、分层与全量函数分类

### 1.1 当前生产同步循环（`poc-domain`）与已接能力盘点

在 `crates/domain` 完全接管前，生产模式的集群同步由 `crates/poc/domain` 承担，并由 `crates/server-bin/src/main.rs` 编排启停。截至目前，已合入 `main` 的 5 项基础设施能力：

| 能力 | 对应来源 & 状态 | Rust 现有实现 | 核心机制、etcd 键与约束 |
|---|---|---|---|
| **Schema 同步、Lease 安全与路由兜底** | `ADR 0005`, `#136`, `#475`, `#483`（已合入） | `crates/poc/domain/src/{sync.rs,registry.rs,schema_validator.rs,serverinfo.rs,ported_domain.rs}`；`crates/poc/session/src/{lib.rs,router/mod.rs}` | • 注册 `/tidb/server/info/<ddl_id>` 与 `/tidb/ddl/all_schema_versions/<ddl_id>`（90s session lease，每 30s keepalive）；<br>• `SchemaValidator` 精简版（无 delta 队列，因 PoC 固定开启 MDL）：按 TSO 物理时钟计 `lease - 1ms`（默认 `45s`）；`watchdog` 每 `100ms` 检查 `max_staleness >= lease`，先置停准入并换 epoch，再 revoke lease；<br>• `#475`/`#483` 准入门控：`Registry::new_stack_schema_version(now)` 同时校验已注册、etcd lease 证明存活、已完成至少一轮完整周期、validator 运行中、schema lease 未过期、未达注销边缘且 `ported_reload_failed == false`（由 `ported_reloaded` 更新）。任一条件不满足时路由器第 0 步将普通与双边准备语句送回 PoC（`Reason::SchemaLease`），仅新栈准备的 `EXECUTE` 报 `1235` 并于恢复后自动回新栈（无需重连/重 PREPARE）；切换状态仅在 `running ↔ paused` 翻转时各记 1 行日志，避免按语句刷屏；<br>• 同步循环每轮取 1 个 TSO 同时加载 PoC schema 与调用 `Domain::reload_at(ts)`。 |
| **SysVar 缓存同步** | `#521` / `#539`（已合入） | `crates/poc/domain/src/sysvar_loader.rs`, `crates/systable/src/sysvar_cache.rs`, `crates/poc/session/src/router/newstack.rs` | • 在独立 OS 线程运行 `tidb_systable::session_io::load_sys_var_cache_loop`，搭配 tokio 任务 watch `/tidb/sysvars`（1–30s 退避重连）+ `30s` 定时兜底；<br>• 单次快照扫描 `mysql.global_variables` 与 `mysql.tidb`，填充 `SysVarCache` 与 `tidb_table`；<br>• 启动首载失败不致命（`tidbrs_sysvar_cache_loaded = 0`），新栈会话在首次加载前退回 PoC；`off` 模式在缓存未建立前使用编译默认值。详见 §2.0.4。 |
| **权限表加载与实时重载** | `#480`（D04.1 Part 5，已合入） | `crates/poc/domain/src/privilege_loader.rs`, `crates/privilege/` | • 启动时在单一 TSO 快照加载 **9 张表**（8 张权限表：`mysql.user`、`mysql.global_priv`、`mysql.db`、`mysql.tables_priv`、`mysql.columns_priv`、`mysql.global_grants`、`mysql.default_roles`、`mysql.role_edges`，外加 `mysql.global_variables` 的 `default_password_lifetime`，`privilege_loader.rs:408-417`），首载失败即中止启动（fail-closed）；<br>• 监听 `/tidb/privilege`（连接/重连后立即重载；5ms 窗口最多 128 事件合并；重连指数退避 1–30s），并带 `600s`（有 etcd）/ `300s`（无 etcd）周期兜底及 `/tidb/sysvars` 30s 辅助刷新；<br>• 瞬时失败保留上一份 `ArcSwap<MySQLPrivilege>` 快照。 |
| **`minstartts` 上报与 `9006/9001` 可见性** | `#550`（N11 §4.1, ADR 0008，已合入） | `crates/poc/domain/src/min_start_ts.rs`, `crates/poc/domain/src/sync.rs:756-809`, `crates/store/src/driver/safepoint.rs`, `crates/poc/session/src/router/newstack.rs:186` | • `MinStartTsTracker` + RAII `StartTsGuard` 追踪活跃 `start_ts`（排除 `0` 和 `u64::MAX`），覆盖 PoC 显式只读事务、PoC 活跃读语句与新栈 `TrackedOracle`；<br>• 注册后每 `30s` 上报 `/tidb/server/minstartts/<ddl_id>`（绑定同个 90s session lease），按 Go `now_ms - tidb_gc_max_wait_time * 1000`（默认 `86400s`，从 `SysVarCache` 实时读取）截取下界；<br>• `SafePointCache` 每 `10s`（失败 `1s`）拉取 `/tidb/store/gcworker/saved_safe_point`，`check_visibility` 对早于 safepoint 报 `9006`、缓存超 `99s` 未刷新报 `9001`。 |
| **`server_id` 租约与 6h 看门狗** | `#542` Part 1 / PR `#562`（已合入 `main`） | `crates/poc/domain/src/server_id.rs`（`main`） | • 抢占 `/tidb/server_id/<id>`（`CreateRevision == 0`，12h TTL，5m keepalive，优先在 `[1, 2047]` 选 32 位 ID，耗尽或冲突 3 次升级 64 位；对应 Go `server_id` 11 个方法中的 **10** 个，省略 Go ldflag 测试函数 `initByLDFlagsForGlobalKill`）；<br>• 连续 `6h`（`lostConnectionToPDTimeout`）失联触发 `KillAllConnections()` 并标记 `lost_connection_to_pd = true` 拒绝新连接 accept，每 `10s` 探测恢复；停机显式 `lease_revoke` 释放 `/tidb/server_id/<id>`；同时支持 `ServerInfo.disable_rpc = !has_status_server`。 |

### 1.2 `D06.5` 全量 363 函数（21 个文件）分类与 Phase 3 `converge` 目标

依据 tracker `data/func_blocks.tsv`（`block = D06.5`），共登记 **363** 个 Go v8.5.8 函数，分布于 21 个源码文件。为确保 `A + C` 与 Phase 3 实际可实现的 `converge.py` 目标严格一致，凡在 `D06.5` 中暂缓移植或归属后续/写路径的函数（如 `BindHandle`/`LoadBindInfoLoop` 归 `D13.2`、stats 加载 8 函数归 `D11.2`、`closestReplicaReadCheckLoop`/`checkReplicaRead` 因 `N11 D10` 暂拒 `closest-adaptive` 归延迟、`SysSessionPool` 归 `D12.12`、`DDL` 归 `X` 等）均**归入 `(D)` 并注明迁移/阻塞归属**，不虚增 `(C)`。下表实现 **`21 (A) + 123 (C) + 219 (D) = 363`** 的无重叠精确闭合（Phase 3 `converge.py` 总目标 **`A + C = 144`**），并同步标出当前 `crates/poc/domain` 原型 `(B)` 与 `(C)` 的替代关系：

| Go 文件 | 总数 | `(A)` 已在 `crates/domain` | `(C)` 本 spec 移植到 `crates/domain` | `(D)` `X` / 延迟块 / 豁免 | 说明（`(B)` 原型与逐项拆分明细） |
|---|--:|--:|--:|--:|---|
| `pkg/domain/domain.go` | 144 | **21** | **49** | **74** | • **`(A)` 21**：schema load **17**（`NewDomain` + `VS1-17` 已配对 `15` 个 + `getFlashbackStartTSFromErrorMsg`）+ `plan_cache.rs` **4**（`InitInstancePlanCache`, `GetInstancePlanCache`, `planCacheMetricsAndVars`, `planCacheEvictTrigger`）；<br>• **`(C)` 49**（全部在 Part 2 落地 `crates/domain`）：<br>  - `getTimestampForSchemaVersionWithNonEmptyDiff` 去桩 **1**（Part 2g）；<br>  - schema loop/lifecycle **9**（`loadSchemaInLoop`, `mustRestartSyncer`, `mustReload`, `isClose`, `Close`, `Init`, `Start`, `GetSchemaLease`, `IsLeaseExpired`）；<br>  - MDL loop **2**（`refreshMDLCheckTableInfo`, `mdlCheckLoop`）；<br>  - 句柄与生命周期助手 **10**（`EtcdClient`, `GetEtcdClient`, `GetPDClient`, `GetPDHTTPClient`, `InfoSyncer`, `GetScope`, `SysProcTracker`, `SetOnClose`, `deferFn.add`, `deferFn.check`）；<br>  - keepers **2**（`infoSyncerKeeper`, `topologySyncerKeeper`）；<br>  - 权限加载 **5**（`LoadPrivilegeLoop`, `decodePrivilegeEvent`, `batchReadMoreData`, `privReloadEvent`, `PrivilegeHandle`）；<br>  - server ID **11**（`ServerID`, `IsLostConnectionToPD`, `NextConnID`, `ReleaseConnID`, `initByLDFlagsForGlobalKill` [Rust 中作 L2 no-op], `retrieveServerIDSession`, `acquireServerID`, `releaseServerID`, `proposeServerID`, `refreshServerIDTTL`, `serverIDKeeper`）；<br>  - 运行时看门狗与系统进程追踪 **7**（`ExpensiveQueryHandle`, `MemoryUsageAlarmHandle`, `ServerMemoryLimitHandle`, `SysProcesses.{Track,UnTrack,GetSysProcessList,KillSysProcess}`）；<br>  - Plan Cache 过期时间戳 **2**（`ExpiredTimeStamp4PC`, `SetExpiredTimeStamp4PC`）；<br>• **`(B)` PoC 原型已覆盖其中**：`loadSchemaInLoop`/`mustRestartSyncer`/`mustReload`/`refreshMDLCheckTableInfo`/`mdlCheckLoop`/`LoadPrivilegeLoop`/`decodePrivilegeEvent`/`batchReadMoreData` 与 `server_id.rs` 的 **10/11** `server_id` 方法（不含 `initByLDFlagsForGlobalKill`）；<br>• **`(D)` 74 精确明细（`4 + 2 + 25 + 3 + 2 + 13 + 3 + 3 + 19 = 74`）**：<br>  - DDL 执行与 owner **4**（`DDL`, `DDLExecutor`, `SetDDL`, `DDLNotifier` → `X`）；<br>  - DistTask **2**（`InitDistTaskLoop`, `distTaskFrameworkLoop` → `X`）；<br>  - Stats **25**（严禁把只读统计信息加载标 `X`，违反 `CONSTITUTION §9.1(c)`）：**8** 个 stats 加载与只读句柄延迟归 **`D11.2`**（`StatsHandle`, `CreateStatsHandle`, `initStats`, `loadStatsWorker`, `asyncLoadHistogram`, `UpdateTableStatsLoop`, `LoadAndUpdateStatsLoop`, `StartLoadStatsSubWorkers`，`domain.go:2465-2740`）+ **17** 个 stats 写路径/Owner/AutoAnalyze/Dump 归 **`X`**（`StatsUpdating`, `SetStatsUpdating`, `enableStatsOwner`, `disableStatsOwner`, `quitStatsOwner`, `newOwnerManager`, `indexUsageWorker`, `gcStatsWorker`, `gcStatsWorkerExitPreprocessing`, `deltaUpdateTickerWorker`, `deltaUpdateTickerWorkerExitPreprocessing`, `dumpColStatsUsageWorker`, `autoAnalyzeWorker`, `analyzeJobsCleanupWorker`, `CheckAutoAnalyzeWindows`, `StopAutoAnalyze`, `isAnalyzeTableSQL`）；<br>  - SQL Binding **3** 延迟归 **`D13.2`**（`BindHandle`, `LoadBindInfoLoop`, `globalBindHandleWorkerLoop`）；<br>  - Replica Read 区域自适应检查 **2** 延迟 / **`blocked-by: N11 D10`**（`closestReplicaReadCheckLoop`, `checkReplicaRead`, `domain.go:1622-1746`；因 `N11 D10` 当前暂拒 `closest-adaptive`，在 `D10` + `tidb-store` 就绪前不虚增入 `(C)`）；<br>  - Plan Replayer / Extract / Historical Stats / Dump GC **13**（`Setup*`×4, `Get*Handle/Worker/Checker`×4, `Start*`×2, `DumpFileGcCheckerLoop`, `DisablePlanReplayerBackgroundJob4Test`, `DisableDumpHistoricalStats4Test` → `X`）；<br>  - 权限写路径广播 **3**（`NotifyUpdateAllUsersPrivilege`, `NotifyUpdatePrivilege`, `notifyUpdatePrivilege` → `X`）；<br>  - TopN 慢查询内存环 **3** 归 **`D14.2`**（`LogSlowQuery`, `ShowSlowQuery`, `topNSlowQueryLoop`，见 §7.2 `D06.5-SlowQ` 维护者已定）；<br>  - 其余 **19**：**1** 个延迟归 **`D12.12`**（`SysSessionPool`）+ **18** 个 `X`/豁免（`AutoIDClient`, `GetGlobalConfigSyncer`, `globalConfigSyncerKeeper`, `RunawayManager`, `ResourceGroupsController`, `SetResourceGroupsController`, `StartTTLJobManager`, `TTLJobManager`, `TelemetryLoop`, `LoadSigningCertLoop`, `initLogBackup`, `WatchTiFlashComputeNodeChange`, `sysFacHack`, `InitInfo4Test`, `NewMockDomain`, `init` ×3；注：`NotifyGlobalConfigChange` 属 `D06.7`，不在 `D06.5` 内）。 |
| `pkg/domain/schema_validator.go` | 12 | 0 | **12** | 0 | 全部在 Part 2a（VS1-17b）L1 移植；`(B)` PoC 已有其中 8 个（缺 `enqueue`, `containIn`, `findNewerDeltas`, `isRelatedTablesChanged`）。 |
| `pkg/domain/schema_checker.go` | 4 | 0 | **4** | 0 | 全部在 Part 2a（VS1-17b）L1 移植；`(B)` PoC 已有错误类型与重试常量。 |
| `pkg/domain/domainctx.go` | 1 | 0 | **1** | 0 | `GetDomain`（通过 `tidb-sessionctx` / `tidb-domain` 接口倒置在 Part 2c 落地，解除 `SessionCore::get_domain` 桩）。 |
| `pkg/domain/sysvar_cache.go` | 2 | 0 | **2** | 0 | `Domain.GetSessionCache`、`Domain.GetGlobalVar`（Part 2c 从 `ClusterGlobals` 迁入 `Domain`）；该文件其余 3 个解码/重建函数在 tracker 中属 `D06.7`。 |
| `pkg/domain/domain_sysvars.go` | 10 | 0 | **8** | **2** | • **`(C)` 8**：`initDomainSysVars`, `setStatsCacheCapacity`（未开 stats 时安全 no-op）, `setPDClientDynamicOption`, `setGlobalResourceControl`, `setLowResolutionTSOUpdateInterval`, `updatePDClient`, `getExternalTimestamp`, `changePDMetadataCircuitBreakerErrorRateThresholdRatio`；<br>• **`(D)` 2 归 `X`（只读写围栏）**：`setExternalTimestamp`（写 PD）、`changeSchemaCacheSize`（TiKV `meta.Mutator::set_schema_cache_size` 写路径半边归 `X`；按 `SwitchMDL` 同型拆分，本地 `info_cache.data.set_cache_capacity(size)` 容量生效随 `SysVarCache` 同步在 `tidb-domain` 落地，见 §2.3.3）。 |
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
| `pkg/domain/metrics/metrics.go` | 2 | 0 | 0 | **2** | **`X` / 豁免**：Go 内部仅初始化 historical stats & plan replayer metrics（domain 实际指标在 `pkg/metrics/domain.go` 与 `pkg/metrics/ddl.go`，见 §4.4）。 |
| `pkg/domain/optimize_trace.go` | 1 | 0 | 0 | **1** | **`X` / `D14.2` 豁免**：`GetOptimizerTraceDirName` 本地临时文件目录。 |
| `pkg/domain/test_helper.go` | 5 | 0 | 0 | **5** | **测试豁免**（单测使用 `tests/common/mod.rs`）。 |
| `pkg/domain/topn_slow_query.go` | 17 | 0 | 0 | **17** | 移出 `D06.5`，统一归入 **`D14.2`**（见 §7.2 `D06.5-SlowQ` 维护者已定）。 |
| **合计（`D06.5` 全量）** | **363** | **21** | **123** | **219** | **`21 + 123 + 219 = 363`**；**Phase 3 可达 `converge` 目标 = `144`（`A + C`）**。 |

补充说明紧密相邻但**不计入 363 总数**的关联文件与 tracker 溯源（`converge.py` / `check_one_translation.py`）：
1. **`D06.7` 归属在 `pkg/domain/` 的 6 个函数**（已由 `tidb-systable` 承接）：`pkg/domain/domain.go` 的 `LoadSysVarCacheLoop` (`:2034`)、`NotifyGlobalConfigChange` (`:764`)、`NotifyUpdateSysVarCache` (`:3065`)，与 `pkg/domain/sysvar_cache.go` 的 `fetchTableValues` (`:85`)、`rebuildSysVarCache` (`:104`)、`rebuildSysVarCacheIfNeeded` (`:44`)。只读节点不触发 `Notify*` 写通知，其余已在 `tidb-systable` 完成，Part 2c 将调度循环与 `GetSessionCache`/`GetGlobalVar` 收拢到 `crates/domain`。
2. **`pkg/ddl/schemaver/syncer.go`、`pkg/ddl/util/util.go`、`pkg/owner/manager.go` 与 `pkg/ddl/systable/`**（tracker 当前均全文件标 `X`）：
   - `syncer.go`（`Init`, `Restart`, `Done`, `GlobalVersionCh`, `WatchGlobalSchemaVer`, `UpdateSelfVersion`, `removeSelfVersionPath`, `Close`）、`util.go`（`PutKVToEtcd`, `PutKVToEtcdMono`）、`owner/manager.go`（`getOwnerInfo`, `splitOwnerValues`）与 `ddl/systable/{manager.go::GetMinJobID, min_job_id.go::MinJobIDRefresher}` 在 `func_blocks.tsv` 中整文件标 `X`（主要对应 DDL owner）；
   - `tidb-domain` 仅移植其**节点侧只读/参与者协议子集**（绝不移植 DDL owner 的 `OwnerUpdateGlobalVersion`、`WaitVersionSynced`、`SyncJobSchemaVerLoop`、`nodeVersions`），因此在对应 tracker PR 须明确**拆出这批节点侧符号改归 `D06.5` 或在 Rust 侧规范标明溯源胶水（避免 `check_one_translation.py` / `converge.py` 将其误统计为移植了 `X` 块 DDL 写路径函数）**。
3. **`pkg/session/session.go` 的 `InitMDLVariable`、`RemoveLockDDLJobs` 与 `pkg/server/server.go:1148` 的 `CheckOldRunningTxn`**：前者在 tracker 归属 **`D05.3`**（`crates/session`），后者归属 **`D03.1`**（`crates/server` / `tidb-sessionctx::session_mgr`）；Part 2e 在各自所属块及 trait 边界中完成去桩和对接。
4. **`pkg/domain/infosync/tiflash_manager.go`（63 函数）**：tracker 已明确归 `DEF.MPP`，不在 `D06.5` 范围内。

### 1.3 `tidb-domain` 分层约束（`N0` rank 12）与接口倒置

依据 `layers.toml:152-155` 与 [N0 crate 分层规范](../exceptions/N0-crate-layering/spec.md)：

- **`tidb-domain` 位于 rank 12**（`blocks = ["D06.5"]`），只允许依赖 `rank < 12` 的一等公民 crate：
  - `tidb-base` (0)、`tidb-metrics` (0)、`tidb-parser` (1)、`tidb-memory` (1)、`tidb-runtime` (1)、`tidb-log` (1)、`tidb-types` (2)、`tidb-model` (3)、`tidb-chunk` (3)、`tidb-execdetails` (4)、`tidb-codec` (4)、`tidb-kv` (5)、`tidb-tablecodec` (6)、`tidb-sessionctx` (7)、`tidb-systable` (8)、`tidb-privilege` (8)、`tidb-expression` (8)、`tidb-infoschema` (9)、`tidb-statistics` (10)、`tidb-store` (11)、`tidb-sessiontxn` (11)。
  - 允许外部 crate：`etcd-client = "0.14"`、`tokio`、`futures`、`parking_lot`、`serde` / `serde_json`、`uuid`、`arc-swap`。
- **绝对禁止**：依赖任何 `rank >= 12` 的 crate（`tidb-expr-pushdown`、`tidb-planner`、`tidb-executor`、`tidb-session`、`tidb-server`）或任何 `[legacy]` crate（`poc-*`）。在退役过渡期内，仅允许 `crates/poc/domain` 或 `crates/server-bin` 向上适配 `tidb-domain`，绝不允许 `crates/domain` 反向依赖 `poc-*`。
- **接口倒置（N0 §4 原则 2）**：针对 Go 中 `Domain` 与 `Session` / `Planner` / `Executor` / `Store` / `SessionTxn` 的跨层回调，分别定义在 `rank <= 11` 对应边界层（绝不向 `tidb-sessionctx` rank 7 反向引入 `tidb-infoschema` rank 9 依赖），由 `tidb-domain`（rank 12）或 `tidb-server`（rank 16）注入实现：

| 上行/跨层回调需求 | Trait 定义位置 & 返回类型 | 实现注入方 | 用途 |
|---|---|---|---|
| 遍历全部会话检查旧版本 MDL 锁、`ShowProcessList`、`GetInternalSessionStartTSList`、`KillAllConnections`、`KillNonFlashbackClusterConn` | **`tidb-sessionctx::session_mgr::SessionManager`**（已在 `#562` 合入 `main`，直接扩展现有 trait，不另立平行 trait） | `tidb-server`（rank 16 `ServerSessionManager`） | `mdlCheckLoop`（Part 2e）、`ReportMinStartTS`（Part 2b）、`serverIDKeeper` 6h 失联全断连、`ActionFlashbackCluster` 断连 |
| 获取/查询语句所属 `Domain` / 最新表与索引 (`tidb_model::TableInfo`) | `tidb-sessionctx::context`（`DomainAccessor`：仅暴露 `tidb_model::TableInfo` / `tidb_kv` / `Option<u64>` 等 `rank <= 5` 类型，不引入 `tidb-infoschema`） | `tidb-domain`（rank 12）注入 `SessionShared` | 解除 `SessionCore::get_domain`、`point_get_plan::check_tbl_index_for_point_plan` 与 `planbuilder::get_possible_access_paths` (`GetLatestIndexInfo`) |
| 历史时间戳 `InfoSchemaRef` 查询（`GetSnapshotInfoSchema(ts)`） | **`tidb-sessiontxn`（rank 11，`Cargo.toml` 已依赖 `tidb-infoschema` rank 9）**内定义窄 `SnapshotSchemaProvider` trait（`tidb-sessionctx` 不触碰 `InfoSchemaRef`） | `tidb-domain`（rank 12 `Domain::get_snapshot_info_schema`）注入会话事务上下文 | 解除 `session::get_snapshot_info_schema` 与 `crates/sessiontxn/src/staleread/provider.rs` 的 7 处 `D05.4` 桩 |
| `GetAllServerInfo`（`CLUSTER_*` 内存表扇出） | `tidb-kv`（rank 5 `ServerInfoProvider` trait，供 `tidb-store` rank 11 调用） | `tidb-domain`（rank 12 `InfoSyncer`）在初始化 `TikvStore` 时注入 | 解除 `D07.2-1` `crates/store/src/copr/coprocessor.rs:587` |
| `InstancePlanCache` 构造与定期淘汰 | `tidb-sessionctx::context::InstancePlanCache`（已接） | `tidb-planner`（rank 13）启动注册 `set_new_instance_plan_cache` | `InitInstancePlanCache` / `planCacheEvictTrigger`（已完成） |
| 统计信息 / SQL 绑定只读句柄（未来 P3/P5） | `tidb-sessionctx` / `tidb-domain` 窄 trait 占位（对应 `D11.2`/`D13.2`） | `D11.2` / `D13.2` 启动注册 | 防止提前引入 P3/P5 循环依赖 |

### 1.4 全部 `blocked-by:D06.5` 边界桩与解除分期总表

依据工作区代码与 tracker `data/stubs.tsv`，当前直接标注 `blocked-by:D06.5` 的边界桩共 **14 处**（归纳为下表第 1–9、11–12 组功能点；另含关联阻塞的 `D05.4` `staleread/provider.rs` **7 处**、`D10.2` `planbuilder` **1 处**、`D07.1` `domain.rs` **1 处**及 `D06.2` `cache.rs` **1 处**），按 Part 2a–2g 逐一消除：

| # | 位置与符号（`crates/`） | 桩语义与 `stubs.tsv` 计数 | 解除分期与方案 |
|---|---|---|---|
| 1 | `crates/store/src/copr/coprocessor.rs:587` `build_tidb_mem_cop_tasks` | **1 处 `D06.5` 桩**：`kv.TiDB` 集群内存表请求需 `infosync.GetAllServerInfo`（继承任务 `D07.2-1`） | **Part 2b**：通过 `tidb-kv::ServerInfoProvider` 接入 `InfoSyncer::get_all_server_info`（5×1s etcd 前缀扫描），生成每实例一个 `CopTask`（`ip:status_port`），移除 `tidb_store_type_is_a_boundary_stub` 与 govec `copr` 豁免。 |
| 2 | `crates/session/src/session.rs` `SessionCore::get_domain` | **1 处 `D06.5` 桩**：返回 `blocked("D06.5", "the domain of the new session")` | **Part 2c**：在 `SessionShared` 注入 `Arc<dyn DomainAccessor>`（指向 `tidb_domain::Domain`），返回真实句柄。 |
| 3 | `crates/session/src/session.rs` `get_snapshot_info_schema` | **1 处 `D06.5` 桩**（**联动 `crates/sessiontxn/src/staleread/provider.rs` 的 7 处 `D05.4` 桩**）：返回 `blocked("D06.5", "the InfoSchema at tidb_snapshot")` | **Part 2c**（真实 MVCC 时间戳命中缓存随 **Part 2g**）：在 `tidb-sessiontxn`（rank 11）定义窄 snapshot schema lookup trait，由 `Domain::get_snapshot_info_schema(snapshot_ts)` 注入实现。**2026-12-04 VS2 收口（VS2-11）更新**：`Domain::get_snapshot_info_schema` 已移植，但 `SnapshotSchemaProvider` 接线与 `staleread/provider.rs` 的 7 处 `D05.4` 桩是同一件事，本桩改标 `blocked-by:D05.4`，随 `VS-StaleRead` 一并解除。 |
| 4 | `crates/session/src/session.rs` `report_metadata_locks`（含 `remove_lock_ddl_jobs` 长事务日志控制） | **1 处 `D06.5` 桩**：仅返回 `blocked("D06.5", ...)`，导致新栈不报 `PREPARE`/事务 MDL | **Part 2e**：启用 `Domain::mdl_check_loop` + `SessionManager::check_old_running_txn`，移除 `report_metadata_locks` 桩并在 `remove_lock_ddl_jobs` 启用 1m `INFO`/高频 `DEBUG` 日志（保留 `R13` autocommit 不锁行为）。 |
| 5 | `crates/session/src/session.rs` `init_mdl_variable` | **1 处 `D06.5` 桩**：硬编码 `EnableMDL.store(true)` | **Part 2e**：启动时由 `Domain::init` 经 `tidb_infoschema::meta::Mutator::get_metadata_lock` 从 TiKV meta 读取真实 `MetadataLock` 键（只读节点不执行写 `true` 初始化）。 |
| 6 | `crates/planner/src/core/preprocess.rs:1030` `check_not_in_repair` | **1 处 `D06.5` 桩**：返回 `blocked("D06.5", "repair mode (domainutil.RepairInfo)")` | **Part 2c**：`tidb-rs` 永久不支持 TiDB repair mode（§2.0.1）；移除临时桩改为直接返回 `Ok(())`（或 `in_repair_mode()` 恒返回 `false`），`check_stub_ratchet` 消减 1 项。 |
| 7 | `crates/planner/src/core/preprocess.rs:1113` `try_lock_mdl_inner` | **1 处 `D06.5` 桩**：未从上层传入 `domain_is` 时报 `blocked("D06.5")` | **Part 2c / 2e**：保留上层传入优化，当 `domain_is` 为 `None` 时通过 `SessionContext::domain_accessor()` 兜底读取当前 `InfoSchema`。 |
| 8 | `crates/planner/src/core/point_get_plan.rs:1145` `check_tbl_index_for_point_plan`（**联动 `crates/planner/src/core/planbuilder.rs:713` `get_possible_access_paths` 的 1 处 `D10.2` 桩**） | **1 处 `D06.5` 桩**（`govec_fastplan` 26 条 + `FOR UPDATE`/`RC` 下调用 `domainmisc.GetLatestIndexInfo`） | **Part 2c**：通过 `SessionContext`（rank 7）的同步回调返回 `Option<Arc<tidb_model::TableInfo>>` 与当前版本号（**仅依赖 `tidb-model` rank 3**）；若并发 DDL 后版本前进且目标表尚未驻留 SIEVE（cache miss），由会话在进入规划前触发异步预加载或允许规划层触发一次受控预热重试，不假失败合法查询。 |
| 9 | `crates/executor/src/table_reader.rs:622` `TableReaderExecutor::build_kv_req` | **1 处 `D06.5` 桩**：集群内存表目的为 `DDLOwner` 时，同步 `GetDDLOwnerFn` 为 `None`，报 `blocked-by:D06.5` | **Part 2b / `D12.13`**：因 `build_kv_req` 是**同步**函数（绝不可在其中阻塞调用 etcd，违背 `N3 M-BLOCK`）且要求返回 **`Result<u64, Error>`（`server_id`）** 供 `builder.set_tidb_server_id(server_id)` 使用，由 `InfoSyncer` 在 `ControlRuntime` 异步后台缓存最新 `ddl_owner_server_id: Option<u64>`（watch/轮询选举前缀 `/tidb/ddl/fg/owner` `WithFirstCreate()` + `splitOwnerValues` 并经 `GetAllServerInfo` 映射 `server_id`），注入同步无阻塞 `GetDDLOwnerFn` 读取内存缓存。 |
| 10 | `crates/executor/src/internal/exec/executor.rs:590,596` `BaseExecutor::{get_sys_session, release_sys_session}` | **2 处 `D06.5` 桩**：返回 `blocked("D06.5", "the domain's system session pool")` | **`D12.12` / 暂缓（对应 `(D)` `Domain.SysSessionPool`）**：只读节点不启用写入型内部 SQL 执行器；`D06.5` 元数据/系统表/MDL 扫描统一走无内部 SQL 的 `tidb-tablecodec` 路径。 |
| 11 | `crates/poc/session/src/router/newstack.rs:157,161,170` `ClusterGlobals::{set_global_sys_var_only, get_tidb_table_value, set_tidb_table_value}` | **3 处 `D06.5` 桩**：`get_tidb_table_value` 暂读自 PoC；`set_*` 在新会话中拦写 | **Part 2c**：`get_tidb_table_value` 迁由 `Domain` 统一提供；`set_global_sys_var_only` 与 `set_tidb_table_value` 随路由器退役或保留为只读节点永久写围栏（不可写 TiKV 系统表）。 |

> 关联非 `D06.5` 桩总览（同受本 spec 解锁）：`crates/sessiontxn/src/staleread/provider.rs` 的 **7 处 `D05.4` 桩**随 Part 2c/2g `Domain::get_snapshot_info_schema` 解锁；`crates/planner/src/core/planbuilder.rs:713` `get_possible_access_paths` 的 **`D10.2` 桩**随 Part 2c `GetLatestIndexInfo` 解锁（`crates/planner/src/logicalop/logical_datasource.rs` 亦涉 `GetLatestIndexInfo` / `D09.13`）；`crates/domain/src/domain.rs:359` `get_timestamp_for_schema_version_with_non_empty_diff`（`blocked-by:D07.1`）与 `crates/infoschema/src/cache.rs:356` `gc_old_version`（`blocked-by:D06.2`）随 **Part 2g** 消除；`crates/planner/src/core/optimizer.rs:1059` 注记的 `mysql.opt_rule_blacklist` 加载将在 Part 2c 之后按系统表规则加载项在 `D06.5` / `D13` 协同跟进。

---

## 2. 分期架构与严格落地顺序（Part 1 → Part 2a–2g）

整个 `D06.5` 围绕"先打牢单节点校验与集群成员协议，再切换控制面运行时与主循环，最后清除 PoC 胶水与打通历史 MVCC"的严格顺序推进；且依据 **`CLAUDE.md` Rule 11（禁止无调用方死代码）**：从 **Phase 0** 起，Part 2a、2c、2e 均通过 opt-in 启动参数 `--schema-sync-engine=domain` 实际接入 `crates/server-bin/src/main.rs` 生产调度路径（与 `poc` 路径互斥注册），确保每一段代码均有生产调用方，绝不合入仅测试可见的孤儿代码。

```
Part 1 (Done: VS1-17 Schema Load + PlanCache) & Part 3 (Done: #539 SysVarSync in poc-domain)
  │
  ▼
Part 2a: SchemaValidator + SchemaChecker (L1, 16 funcs, delta queue + Flashback)
  │
  ▼
Part 2b: InfoSyncer (ServerInfo + GetAllServerInfo[D07.2-1] + Cached DDLOwner + 4-way minstartts + Topology[off] + /labels)
  │
  ▼
Part 2c: loadSchemaInLoop + Syncer + 3+1 Etcd Watches + SysVar/Priv/ServerID 迁入 + Go 原生 Domain::Close
  │
  ├──► Part 2d: 混合集群滚动升级 4 层防护 (N11 §4.3 / D06.3 §6)
  │
  ├──► Part 2e: 新栈与 PoC 双轨 MDL 合并上报循环 (#252 / #549 / VS1-14m) + MinJobIDRefresher
  │
  ▼
Part 2f: ControlRuntime (2 threads) + ctrl_kv (#542 Parts 2-4) + #481 Item 2 Meta 读隔离 (+ Item 3 Stale 降级开关待定)
  │
  ▼
Part 2g: 去 PocStorage → D07.1 TikvStore 流式迭代 + MVCC diff commit ts + InfoCache::gc_old_version
```

---

### 2.0 已完成基线：第 1 部分（VS1-17 Schema 加载、PlanCache）与第 3 部分（`#539` SysVar 缓存）

本节完整保留并确认原 `D06.5 spec` 中已实现并合并的权威设计契约，在 Part 2 演进过程中不得破坏以下既有行为：

#### 2.0.1 第 1 部分：`Domain` 与 schema 加载器（`crates/domain/src/domain.rs`，`VS1-17`）
- **移植范围（`VS1-17` 15 个函数 + `NewDomain` + `getFlashbackStartTSFromErrorMsg`，`17` 个）**：`loadInfoSchema`、`tryLoadSchemaDiffs`、`fetchAllSchemasWithTables`、`splitForConcurrentFetch`、`fetchSchemasWithTables`、`fetchPolicies`、`fetchResourceGroups`、`shouldUseV2`、`canSkipSchemaCheckerDDL`、`Reload`、`InfoSchema`、`InfoCache`、`Store`、`GetSnapshotInfoSchema`、`GetSnapshotMeta`、`NewDomain`、`getFlashbackStartTSFromErrorMsg`（另辅助依赖 `mathutil.Divide2Batches`；`InfoCache` 本身属 `D06.3` 第 2 部分 `T8`）。
- **`Domain` 核心结构**：`store: Arc<dyn Storage>`、`requirement: Arc<dyn Requirement>`（`StoreRequirement`，对应 Go `do` 作为 `autoid.Requirement`）、`info_cache: InfoCache`（初始容量 `tidb_schema_version_cache_limit`，默认 `16`）、`m: tokio::sync::Mutex<()>`（允许跨 `.await` 持有，仅串行化"同一时刻至多一个 reload"）。
- **PoC 驱动契约（`VS1 plan §4.1`）**：在 Part 2c 正式接管前，仅 `--new-stack != off` 时建立 `tidb_domain::Domain`（测试 `off_mode_creates_no_ported_domain`、`ported_domain_only_with_the_new_stack_on`）。PoC 每次 reload 取 1 个 TSO 并先加载 PoC schema，再在**同一时间戳**调用 `Domain::reload_at(ts)`（返回 `ReloadResult { is, hit_cache, old_schema_version, changes, version }`）。`reload_at` 是 `Reload` 在 `store.CurrentVersion` 之后的部分；完整 `Reload` 自己取 TSO 留给 Part 2c 自有同步循环（`Reload` 中对 `"in flashback progress"` 的恢复严格遵循 Go `domain.go:818-822`：**利用 `get_flashback_start_ts_from_error_msg` 解析时间后以 `version - 1` 仅原地重试 1 次、无 200ms 退避**；200ms 退避属于 `mustReload` `domain.go:1226-1241`）。新栈会话在每条命令开始由路由器刷新一次 `InfoSchema`（"比较一次，之后固定"）；加载失败仅记日志并置 `Registry::ported_reloaded(false)`，由路由器送回 PoC。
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

**`SchemaChecker`（`8027` / `8028`）在 `R13` 下的定位（Rule 11 无死代码证明）**：
在 `R13`（`#252`）下，新栈只读语句路径遵守 Go v8.5.8 行为，提交时不调用 `SchemaChecker::check`。但 `SchemaValidator` 与 `SchemaChecker` 在 `tidb-domain` 中**并非死代码**：(1) Phase 0 起即通过 `--schema-sync-engine=domain` 接通 `Domain::reload` 与 `load_schema_in_loop` 主路径驱动；(2) `SchemaValidator` 为过渡期 PoC 路由健康度（`DomainHealth`）、`Restart` 后防跨版本间隙（`restart_schema_ver`）、`ActionFlashbackCluster` 断连以及 `DDL` / 未来写入提交路径维护完整状态机；(3) `SchemaChecker` 保持真实可调用生产入口，覆盖 `VS1-17b` 对等、诊断/健康检查及未来 DML/写入事务提交校验。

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
     - 精确处理哨兵 `-1`：按 Go `schema_validator.go:202-205` 检查**事务自身传入的 `table_ids` 切片**中是否存在 `related_tbl_id == -1`（即未跟踪细粒度表 ID 的事务命中任意非空变更即返回 `true`）；同时注意 `crates/infoschema/src/builder.rs:142` 对 `ActionFlashbackCluster` 产生的 diff `phy_tbl_ids` 亦为 `vec![-1]`，且 `Update`（`:163-167`）已直接触发 `kill_non_flashback_cluster_conn()`（若历史队列出现 `tbl_id == -1` 且表集合检查需要兜底保守判冲突，亦可确保与 `Update` 断连协同）；命中任何表返回 `true` 并按表 ID 排序记 `INFO`。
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

### 2.2 Part 2b：`InfoSyncer`（`ServerInfo`、`GetAllServerInfo`、`POST /labels`、Cached `DDLOwner`、4 路 `minstartts`、拓扑）

**说明**：Go v8.5.8 不存在独立的 `serverinfo/` 或 `toposyncer/` 包，上述职责全部集中于 `pkg/domain/infosync/info.go`（Part 2b 覆盖该文件中 47 个节点成员相关函数，含 `UpdateServerLabel`）。

在 `crates/domain/src/infosync.rs`（或子模块 `infosync/`）建立 `InfoSyncer`：

1. **`/tidb/server/info/<ddl_id>` 与 `POST /labels`（90s session lease，`info.go:68,139-211,466-500,710-738,927-938`）**：
   - 复用并迁入 `poc-domain/src/serverinfo.rs` 的 JSON wire schema（字段顺序：`version`, `git_hash`, `ddl_id`, `ip`, `listening_port`, `status_port`, `lease`, `start_timestamp`, `server_id`, `labels`, `disable_rpc`）。
   - `version` 严格维持 `R35` 语义（`8.0.11-TiDB-v8.5.8+tidb-rs.<short>`）；`ddl_id` 为启动生成一次的 UUIDv4；`server_id` 初始由 `ServerIdLease` 写入（§2.3），支持动态变更后触发 `StoreServerInfo` 刷新。
   - **对齐 `#562`（`serverinfo.rs:93`）设定 `disable_rpc`**：`disable_rpc = !has_status_server`（当 status 端口的 gRPC `Coprocessor` 服务启动时设为 `false`，以便集群中其他节点向本机转发 `ExecType::TypeKill` 与 `CLUSTER_*` 内存表请求 `D07.2-1`）。明确标注：**`disable_rpc` 是 `tidb-rs` 在 ADR 0005 中新增的字段**，Go v8.5.8 `ServerInfo`（`pkg/domain/infosync/info.go:139-211`）本身不含该字段；而 TiProxy 的后端发现依赖 `/topology/tidb`（见第 4 项），不看 `ServerInfo.disable_rpc`。
   - `DynamicServerInfo`（含 `labels`）受读锁保护并供 `get_local_server_info` / `update_server_label` 更新并重新 PUT 至 `/tidb/server/info/<ddl_id>`；同步在 HTTP status 端口提供 `POST /labels` 路由（对齐 Go `pkg/server/http_status.go:249` & `tikv_handler.go:1988-2022`，合并更新全局 `labels` 并调用 `InfoSyncer::update_server_label`，见 §4.2）。
2. **`GetAllServerInfo`、集群查找与缓存 `DDLOwner`（`info.go:412-463,695-707,1055-1087`）**：
   - 完整实现 `get_info` / `get_all_server_info` / `get_server_info_by_id`：前缀扫描 `/tidb/server/info`，遵循 Go `keyOpDefaultRetryCnt = 5` 次重试 × `keyOpDefaultTimeout = 1s` 超时（重试间隔 `200ms`），严格反序列化单节点 JSON，任一条解析失败返回显式错误。
   - **解除 `D07.2-1` 边界桩**：`crates/store/src/copr/coprocessor.rs:587` `build_tidb_mem_cop_tasks` 通过 `tidb-kv::ServerInfoProvider`（rank 5）注入 `InfoSyncer::get_all_server_info` 实现，按返回的每个 `ServerInfo` 生成 `ip:status_port` 的 `CmdCop` 任务，正式删除 `tidb_store_type_is_a_boundary_stub` 并移出 govec `copr` 豁免。
   - **同步无阻塞缓存的 `GetDDLOwnerFn`（`crates/executor/src/table_reader.rs:115, 138-143, 647-656`）**：`TableReaderExecutor::build_kv_req` 是同步路径，因此 `GetDDLOwnerFn` 要求同步签名 `Fn(&tidb_kv::Context) -> Result<u64, Error>` 返回 **`server_id: u64`** 写入 `builder.set_tidb_server_id(server_id)`。严禁在 `build_kv_req` 内阻塞读 etcd（`N3 M-BLOCK`）。`InfoSyncer` 在 `ControlRuntime` 上异步 watch `/tidb/ddl/fg/owner` 前缀 + 定期校验兜底（按 Go `pkg/owner/manager.go:485,502,526` 使用 `WithFirstCreate()` 获取领导者键值并用 `splitOwnerValues` 从 `<ddl_id>_<op>` 解析 `ddl_id`），结合内存缓存的 `GetAllServerInfo` 映射为 `ddl_owner_server_id: AtomicU64`（或 `Option<u64>`），供 `get_ddl_owner` 以零 I/O 同步读取（与 Go `pkg/executor/table_reader.go:110-120` 每次查询实时调 etcd 相比的已知微窗口差异见 §6）。
3. **`/tidb/server/minstartts/<ddl_id>`（90s lease，30s 周期，`info.go:78,788-878`）**：
   - 完整移植 `ReportMinStartTS`，在 `#550` `MinStartTsTracker` 基础上补齐 Go 的 **4 路归并**：
     1. **用户会话活跃事务与游标**：经 `SessionManager::show_process_list()` 收集每个非 DDL 会话的 `cur_txn_start_ts` 及活跃 `CursorTracker` `start_ts`；
     2. **内部会话追踪**：移植 `StoreInternalSession` / `DeleteInternalSession` 与 `GetInternalSessionStartTSList`（`info.go:1357-1384`）；
     3. **`InfoCache` 最近加载 TS**：调用已于 `D06.3` 移植的 `info_cache.get_and_reset_recent_info_schema_ts(current_ver)`（`crates/infoschema/src/cache.rs:95`），防止刚加载完的 InfoSchema 被 GC 提前回收；
     4. **KV 层内部事务最小 TS**：调用 `tidb-kv` 模块自由函数 **`tidb_kv::txn::get_min_inner_txn_start_ts(now, start_ts_lower_limit, min_ts)`**（`crates/kv/src/txn.rs:82-88`；非 `Storage` 方法）。
   - **下界与忽略集**：保持 `#550` 已对齐逻辑，`now_ms = current_ts >> 18`，`lower_limit = now_ms.saturating_sub(gc_max_wait_secs * 1000) << 18`（读取全局 `tidb_gc_max_wait_time`，默认 `86400s`），仅计入 `lower_limit < ts < (now_ms << 18)`（自动忽略 `0` 和 `u64::MAX` MaxTS 点查）。
   - 同时把 `#550` 的 `SafePointCache` 定时更新（每 10s 读 `/tidb/store/gcworker/saved_safe_point`，失败 1s 重试）纳入控制面统一管理。
4. **拓扑注册 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`（`info.go:80-84,745-784,906-924,941-966`，已决 `D1`，`zhigang-du` 2026-11-29）**：
   - 按 Go 精确移植 `asTopologyInfo`（设置 `Version = TiDBReleaseVersion`，`info.go:753`）、`StoreTopologyInfo`（注意键名采用 **`<ip>:<listening_port>`** 而非 `status_port`，`info.go:776,962`；`info` 无 lease，`ttl` 绑 45s lease 每 `30s` 刷新）、`GetAllTiDBTopology`、`TopologyDone`、`RestartTopology` 及 `topologySyncerKeeper` 协程结构。
   - **默认启用注册并注入只读角色标签（`D1` 已决）**：默认将本节点写入 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`，并在 `labels`（同步写入 `/tidb/server/info/<ddl_id>` 与 `/topology/tidb/.../info` 的 `labels` map）自动附带只读节点标识标签 **`"role": "read-only"`**（与用户配置 `labels` 及 `POST /labels` 合并，保留 `role=read-only` 不可被普通 label 覆盖；运维仍可通过 `skip-register-to-dashboard = true` 显式关闭拓扑注册）。
   - **TiProxy 侧读写分流配置要求**：TiProxy 须在全局配置 `balance.label-name = "role"`，并为读写节点（Go TiDB 与写入口 TiProxy 实例）配置 `labels = {"role": "read-write"}`、为只读入口 TiProxy 实例配置 `labels = {"role": "read-only"}`，由 TiProxy 按 `role` 标签将写连接与只读连接隔离到不同后端组（同时 Dashboard / NG Monitoring / `information_schema.cluster_info` 均可自动发现 `tidb-rs`）。注意：TiProxy `v1.1.0–v1.3.0` 的标签路由仅为偏好级（preference-only，匹配后端不可用时仍可能回退至 `tidb-rs`），**严格的标签隔离要求 TiProxy >= v1.3.3**。
   - **未配置 TiProxy 标签时的风险**：若集群中运行了 TiProxy 但未配置 `balance.label-name = "role"` 与两端匹配标签（或所有带 `role=read-write` 的 Go TiDB 全部不可用触发 TiProxy 偏好回退），TiProxy 会把普通写连接按整条 TCP 连接路由到 `tidb-rs`，导致写语句在只读节点报 `1290`/`1836`/`1792`。部署只读节点到已有 TiProxy 集群前必须先配好 `balance.label-name` 或显式开启 `skip-register-to-dashboard = true`。
5. **其余发现助手**：`get_prometheus_addr`、`get_tiproxy_server_info`、`get_ticdc_server_info` 按同模式实现。

---

### 2.3 Part 2c：Schema Reload 循环、Syncer 生命周期、3+1 Etcd Watch、辅助同步迁移与 Go 原生停机序

**目标**：建立以 `tidb_domain::Domain` 为中心的完整后台生命周期控制与 `Init` / `Start` / `Close` 状态机，通过 `--schema-sync-engine=domain` 在 Phase 0 即接入 `crates/server-bin/src/main.rs`，在 Phase 1–2 逐步取代 `poc-domain` 的 `SchemaSync`、`SysVarSync`、`PrivilegeSync` 与 `ServerIdLease`，使 `VS1-17b` 在 `converge.py` 达到 `20/20`。

#### 2.3.1 `SchemaSyncer` 节点侧协议与 `loadSchemaInLoop` 状态机
在 `crates/domain/src/syncer.rs` 实现 `EtcdSchemaSyncer`（对应 `pkg/ddl/schemaver/syncer.go` 节点侧 8 个函数）：
- **`init`**：
  - 创建 90s TTL etcd session，启动 `/tidb/ddl/global_schema_version` watch（`WatchGlobalSchemaVer`），并**无条件将 `InitialVersion` (`"0"`) 写入带该 session lease 的 `/tidb/ddl/all_schema_versions/<ddl_id>`**（严格对齐 Go `syncer.go:217-218`，无论 `EnableMDL` 开或关均须写入）；
  - **重要只读安全差异**：Go `syncer.go:201-204` 启动会用 CAS 把不存在的 `/tidb/ddl/global_schema_version` 初始化为 `"0"`；只读节点 **绝不执行该 global key 的 CAS 写操作**，仅只读监听该键，若键尚未存在则由 DDL 集群创建并在 watch 与后台定时重载（默认 `45s` lease 下每 `15s`）轮询中自然同步。
- **`restart`**：
  - 重建 90s TTL etcd session，并同样**无条件（不论 `EnableMDL` 真假）将 `InitialVersion` (`"0"`) 写入带新 lease 的 `/tidb/ddl/all_schema_versions/<ddl_id>`**（对齐 Go `syncer.go:258-261`，随后立即由 `must_reload()` 推进更新）；
  - **为什么 `Init` 与 `Restart` 在 `EnableMDL == true` 时也必须写 `/tidb/ddl/all_schema_versions/<ddl_id>`**：当 Go DDL 节点在线执行 `SET GLOBAL tidb_enable_metadata_lock = OFF` 时，DDL owner 的 `WaitVersionSynced`（`syncer.go:410-430`）会立刻切回前缀扫描 `/tidb/ddl/all_schema_versions/`，如果只读节点在 `Init` 或 `Restart` 时因当时 `EnableMDL == true` 而漏写该键，`ON -> OFF` 切换将丧失等待键！
- **`update_self_version(job_id, version)`**（对齐 Go `syncer.go:277-293` & `domain.go:831-841`）：
  - `EnableMDL == true`：`PutKVToEtcdMono`（`Get` `mod_revision` + etcd `Txn(Compare(ModRevision == rev), Put)`，最多重试 3 次间隔 30ms）写入 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`（**无 lease**）；注意在 `Reload()` 非缓存加载成功且 `old_ver < new_ver` 时，Go `domain.go:835` 即使在 `EnableMDL == true` 下亦调用 `UpdateSelfVersion(0, new_ver)`（写入 `<job_id=0>/<ddl_id>`）；
  - `EnableMDL == false`：使用当前 syncer session lease 写入 `/tidb/ddl/all_schema_versions/<ddl_id>`；
  - 每次执行按 `pkg/metrics/ddl.go:113` 更新 `tidb_ddl_update_self_ver_duration_seconds{result}`（`Init`/`Restart`/`remove_self_version_path` 更新 `tidb_ddl_deploy_syncer_duration_seconds{type, result}`）。
- **`remove_self_version_path()`**：删除 `/tidb/ddl/all_schema_versions/<ddl_id>`。
- **`load_schema_in_loop`（`domain.go:1138-1203`）事件循环**：
  - `ticker = min(schema_lease / 2, 15s)`（按 2026-12-02 负责人修订后的 `D5`，默认 `--lease = 45s` 对齐 Go，后台每 `15s` 重载一次并从该轮重载起始 TSO 起续期 `45s`（`lease_grant_ts + 45s`）；更短 lease 仍按 `lease / 2`）；
  - `tokio::select!` 并发监听：
    1. `ticker.tick()` → 调用 `reload()`；
    2. `syncer.global_version_ch()` → 调用 `reload()`；若 channel 关闭（`!ok`）记 WARN `"reload schema in loop, schema syncer need rewatch"`，并在 **`ControlRuntime` 上携带 Domain 的退出令牌（exit token）异步重建 watch**（不使用无边界 `context.Background()`）；
    3. `syncer.done()`（etcd session 丢失）→ `INFO "reload schema in loop, schema syncer need restart"` → `schema_validator.stop()` → `must_restart_syncer()` → `must_reload()` → `schema_validator.restart()` → `INFO "schema syncer restarted"`；
    4. `exit` 取消信号 → 立刻退出并打印 `INFO "loadSchemaInLoop exited."`。
  - **`must_restart_syncer`（1s 重试）与 `must_reload`（200ms 重试）**：用 `tokio::select!` 同步等待退避定时器与 `exit` 取消令牌（替代 Go 阻塞 `time.Sleep` + `isClose()` 轮询，保证停机秒级响应且不占异步线程）。
  - 每次循环唤醒后触发 `refresh_mdl_check_table_info()` 并尝试非阻塞通知 `mdl_check_ch`（Part 2e）。
- **`reload` 失败语义（吸收 `#475`/`#483`）与 `loadInfoSchema` 超时**：
  - `reload` / `reload_at` 失败保留上一份合法 `InfoSchema`，将失败精确记录至 `DomainHealth` 状态（同步更新 `LoadSchemaCounter` 与 **`tidbrs_schema_healthy`**），并仅在"健康 ↔ 不健康"边沿切换时记 1 次 `WARN`/`INFO`（杜绝单语句风暴刷屏）；在 PoC 仍在线的过渡期，继续同步 `Registry::ported_reloaded`；
  - `load_info_schema` 在构造 `KvSnapshot` 时通过 `snapshot.set_option(TiKVClientReadTimeout, 3000u64)` 对齐 Go `domain.go:301` 的 3 秒 TiKV 元数据读超时；`Reload` 在 `"in flashback progress"` 下按 `get_flashback_start_ts_from_error_msg` 解析时间并以 `version - 1` 原地重试 1 次（无退避）。
- **`Domain::init` 启动安全检查（`domain.go:1384-1515`）**：
  - 初始化 etcd 客户端、生成并注册 `InfoSyncer`、初始化 `SchemaSyncer`；
  - **单一所有权不变量（切流防双写）**：同一节点进程内仅允许 `--schema-sync-engine` 选定的一套引擎向 etcd 写入 `/tidb/server/info/<ddl_id>`、`/tidb/ddl/*`、`/tidb/server/minstartts/<ddl_id>` 与 `/tidb/server_id/<id>`；启用 `domain` 引擎时 `poc-domain` 严禁另建独立注册会话；
  - 启用 `EnableGlobalKill` 时对齐 Go `domain.go:1472-1482`：**`acquire_server_id` 失败为非致命**（打印 `ERROR "acquire serverID failed"`，置 `is_lost_connection_to_pd = true` 由 `serverIDKeeper` 后台重试，同时 accept 循环按 `#562` 拒绝客户端新连接）；但一旦 `acquire_server_id` 成功，紧随的 `info.store_server_info` 失败则**致命返回 `Err`**；
  - 执行首次 `Reload()`；若首载耗时超过 `schema_lease / 2`，按 Go `domain.go:1504-1513` 打 WARN 并立即二次 `Reload()` 确保 `latestSchemaExpire` 处于新鲜窗口。
  - **禁止选主启动硬断言（N11 §4.1）**：在 `Domain::init` / `Domain::start` 与类型系统层面，**`tidb-domain` 不构造任何 `OwnerManager` 实例，也不注册或竞选 `/tidb/ddl/fg/owner`、`/tidb/stats/owner`、`/tidb/bindinfo/owner` 或 AutoID 服务选举键**，启动构建阶段直接断言无任何选举任务/键句柄存在。

#### 2.3.2 集群 3 条 Go 原生 Etcd Watch 与 1 条缓存辅助 Watch 统一治理
将分散在不同模块的 etcd 监听收拢为单一 `EtcdClient` 复用连接下的事件通道，统一超时（2s/5s）、etcd TLS 配置传递（修复 `#539` 第 8 条未传 TLS 问题）与指数退避重连：

| # | Etcd 键 / 前缀 | 触发动作 | 合并 / 兜底机制 | 所属模块 / 备注 |
|---|---|---|---|---|
| 1 | `/tidb/ddl/global_schema_version` | 驱动 `load_schema_in_loop` 执行增量 `Reload()` | `syncer.GlobalVersionCh`；`min(lease/2, 15s)`（默认 `15s`）定时兜底 | **Part 2c**（`EtcdSchemaSyncer`，Go 原生 Watch 1） |
| 2 | `/tidb/privilege` | `LoadPrivilegeLoop` 重载 9 张表（8 张 `mysql.*` 权限表 + `mysql.global_variables` 的 `default_password_lifetime`） | **5ms 窗口最多 128 事件合并**（`batchReadMoreData`），跳过本机 `ServerID` 事件；`600s`（有 etcd）/ `300s`（无 etcd）定时兜底 | **Part 2c**（迁入 `crates/domain/src/privilege.rs`，Go 原生 Watch 2） |
| 3 | `/tidb/sysvars` | `LoadSysVarCacheLoop` 重建 `mysql.global_variables` 与 `mysql.tidb` 缓存，同时向 `PrivilegeSync` 广播刷新 `default_password_lifetime` | Watch 关闭报 `WatchClosed` 触发重建；1–30s 退避重连；`30s` 定时兜底。**合并当前 `sysvar_loader.rs` 与 `privilege_loader.rs` 中重复的两个 `/tidb/sysvars` watcher 为单一监听源** | **Part 2c**（迁入 `crates/domain/src/sysvar.rs`，Go 原生 Watch 3） |
| 4 | `/tidb/ddl/fg/owner`（前缀） | **`tidb-rs` 缓存辅助 watch**：维护内存缓存 `ddl_owner_server_id` 供同步 `GetDDLOwnerFn` 零阻塞读取（替代 Go 每次查询阻塞访问 etcd） | `WithFirstCreate()` + `splitOwnerValues` 映射 `GetAllServerInfo`；带周期校正兜底 | **Part 2b / 2c**（`InfoSyncer` 缓存助手，见 §1.4 #9） |

> 说明：Go 中还有两类只读节点**不监听**的 etcd watch：(a) `/tidb/ddl/all_schema_by_job_versions/` 在 Go 中仅由 **DDL owner** 监听（`syncer.go:438` `SyncJobSchemaVerLoop`），只读节点仅写 `<job_id>/<ddl_id>` 不 watch 该前缀；(b) `/tiflash/new_tiflash_compute_nodes` 属 **`DEF.MPP`**（`WatchTiFlashComputeNodeChange` 不移植）。因此 `tidb-rs` 实际维护 **3 条 Go 原生 Watch + 1 条缓存辅助 Watch**。

#### 2.3.3 辅助后台循环与方法迁入 `crates/domain`（含 `domain_sysvars.go`）
1. **`SysVarSync` 迁入**：
   - `Domain` 直接持有 `Arc<SysVarCache>`（通过 `ArcSwap` 暴露只读无锁访问），实现 `Domain::get_session_cache()` 与 `Domain::get_global_var(name)`（`sysvar_cache.go:60-84`），移除 `poc_session` 中的 `ClusterGlobals` 胶水中转并解除 `newstack.rs` `get_tidb_table_value` 胶水。
   - 保持 `#542` 5 个只读全局内存/OOM 原子量白名单实时同步：`tidb_server_memory_limit`、`tidb_server_memory_limit_sess_min_size`、`tidb_mem_oom_action`、`tidb_enable_tmp_storage_on_oom`、`tidb_query_log_max_len`。
   - 对照 `pkg/domain/domain_sysvars.go:36-169` 的 10 个函数分类挂载：
     - **接入（只读/本地生效，8 个）**：`init_domain_sysvars` 注册钩子；`set_pd_client_dynamic_option`（同步更新 `tidb_tso_client_batch_max_wait_time`、`tidb_enable_tso_follower_proxy`、**`pd_enable_follower_handle_region`**、`tidb_tso_client_rpc_mode`、`tidb_enable_batch_query_region` 至 `tidb-store` PD/TSO client，不支持参数按现有契约显式报错）；`set_global_resource_control`；`set_low_resolution_tso_update_interval`（转给 `tidb-store` oracle 周期设置）；`update_pd_client`；`get_external_timestamp`（只读查询 PD；已接入 #808：`init_domain_sysvars` 注册 `hook_state::GetExternalTimestamp`，经 `store.get_oracle()` 的 `Oracle::get_external_timestamp` → `tidb-store` `PdOracle` → client-rust 分支 `TransactionClient::get_external_timestamp`（client-rust#124）向 PD leader 发 `pdpb.PD/GetExternalTimestamp`；同步的 GetGlobal 钩子把请求放到 `ControlRuntime`（domain 的 `ctrl_handle`）上执行并阻塞等待，未启动的 domain 用临时线程上的单线程 runtime；PD 响应头错误按 Go PD client 的 `"[pd]" + message` 返回 `1105`，见 §6 #16）；`change_pd_metadata_circuit_breaker_error_rate_threshold_ratio`；`set_stats_cache_capacity`（未启用统计模块时安全 no-op）。
     - **写围栏与同型拆分（2 个归 `(D)`/`X`）**：`set_external_timestamp`（写 PD，归 `X`）；`change_schema_cache_size`（`domain_sysvars.go:153-163`）按与 `SwitchMDL` 相同的拆分方式处理——**只读节点仅随 `SysVarCache::rebuild` 在本地调用 `info_cache.data.set_cache_capacity(size)`（`domain_sysvars.go:161`）动态调整 `InfoSchema` 表缓存容量，绝不执行前半段的 TiKV `meta.Mutator::set_schema_cache_size` 写入事务**（写入半边保持在 `(D)`/`X` 并拒绝局部 `SET GLOBAL` 写入）。
   - 跟进 `#537` 中的 `SwitchMDL`（`tidb_enable_metadata_lock`）：只在 `SysVarCache::rebuild` 检测到集群变化时更新本地只读 `EnableMDL` 原子量并唤醒 `mdlCheckCh`，**绝不**写 TiKV meta。
2. **`PrivilegeSync` 迁入**：迁入 `crates/domain/src/privilege.rs`，实现 `Domain::load_privilege_loop`、`decode_privilege_event`、`batch_read_more_data`、`priv_reload_event`、`privilege_handle`（`domain.go:1891-2032,2152`），保留 `#480` 首载失败即退出（fail-closed）规则，并在 decode 时使用 `Domain::server_id()` 跳过本机自发事件，接入指标 `tidb_domain_load_privilege_total`。
3. **`ServerIdLease` 迁入（源自 `#562`）**：迁入 `crates/domain/src/server_id.rs`，完整接管 `ServerID`、`IsLostConnectionToPD`、`NextConnID`、`ReleaseConnID`（借用 `tidb-sessionctx::globalconn`）、`init_by_ldflags_for_global_kill`（L2 no-op）、`retrieve_server_id_session`、`acquire_server_id`、`release_server_id`、`propose_server_id`、`refresh_server_id_ttl`、`server_id_keeper`（12h TTL / 5m keepalive / 10s 重试 / 6h 失联全断连 / accept 拒连）。
4. **`closestReplicaReadCheckLoop` / `checkReplicaRead` 暂缓归属（`N11 D10`）**：因 `N11 D10` 当前对非 `leader` 的 `tidb_replica_read`（含 `closest-adaptive`）明确采取暂不支持/报错策略，这两个函数（`domain.go:1622-1746`）随 `N11 D10` 与 `tidb-store` 副本选择能力一并延后（计入 §1.2 `(D)`），不在 Part 2c 虚装或空转。**已于 2026-12-27 移植（#1642）**：`closest-adaptive` 早已放开，见 `crates/domain/src/replica_read_check.rs`。
5. **其余 `domain.go` `(C)` 生命周期与看门狗接口**：接入 `SysProcesses.{track, untrack, get_sys_process_list, kill_sys_process}`、`SysProcTracker`、`ExpensiveQueryHandle` / `MemoryUsageAlarmHandle` / `ServerMemoryLimitHandle` 访问与注册、`ExpiredTimeStamp4PC` / `SetExpiredTimeStamp4PC`、`GetScope`、`SetOnClose` 与 `deferFn.{add, check}`（在 `load_schema_in_loop` tick 后触发 `check`）。
6. **边界桩解除（Part 2c）**：在 `SessionShared` 接入 `Arc<dyn DomainAccessor>` 与 `tidb-sessiontxn` 接入 `SnapshotSchemaProvider` 后，正式解除 `SessionCore::get_domain`、`get_snapshot_info_schema`、`try_lock_mdl_inner`、`check_not_in_repair`（恒返回未启用 repair）、`GetLatestIndexInfo`（`point_get_plan::check_tbl_index_for_point_plan` 及联动 `planbuilder::get_possible_access_paths` `blocked-by:D10.2`，通过 `SessionContext` 返回 `tidb_model::TableInfo` 同步回调并含并发 DDL miss 重试保护）与 `ClusterGlobals::get_tidb_table_value`。

#### 2.3.4 严格对齐 Go 原生优雅停机 5 步时序
全面采用 Go TiDB v8.5.8 原生停机序（`cmd/tidb-server/main.go:327-334, 915-932` & `pkg/domain/domain.go:1254-1321`，已同步更新 `#545` [runtime-control.md](../exceptions/N3-A1-concurrency-memory/runtime-control.md) §3.6），因此该顺序不再属于需负责人裁决的 Go 偏离项：

1. **Step 1（停接入与对外探针，`svr.Close()`）**：收到退出信号后置节点 `shutting-down`，立即关闭 TCP listener 停止接受新 SQL 连接，并停止 HTTP `/status` 与 status-port gRPC 服务（等待至多 `5s`）。
2. **Step 2（排空与强杀客户端连接，保持 etcd 成员活性，`DrainClients` → `KillAllConnections`）**：
   - `Server::serve` 执行 `DrainClients`（≤ `15s`）与 `KillSysProcesses()` / `KillAllConnections()`（≤ `1s`）；
   - **关键不变量**：在全部客户端连接彻底退出之前，**必须保持 `/tidb/server/info/<ddl_id>`、`/tidb/server/minstartts/<ddl_id>`、`/tidb/ddl/all_schema_versions/<ddl_id>`、`mdlCheckLoop` 与 `/tidb/server_id/<id>` 全部存活**！原因有三：(i) 若先从 etcd 摘除节点而排空期仍有长达 ≤ 15s 的语句未结束，DDL owner 会提前推进 `DROP INDEX`/`DROP COLUMN` 破坏在途事务的一致性；(ii) 若先删 `minstartts`，GC Worker 可能越过排空查询的 `start_ts` 引发 `9006`；(iii) 若连接尚存时释放 `/tidb/server_id/<id>`，新节点重用同一 `server_id` 将导致跨节点 `KILL` 误杀。
3. **Step 3（停止运行时看门狗）**：客户端连接全部退出、`Server::serve` 返回后，停止并 join `ExpensiveQueryHandle` 与 `ServerMemoryLimitHandle`。
4. **Step 4（`Domain::Close()` 停止同步循环并撤销集群状态）**：
   - 严格对齐 `pkg/domain/domain.go:1254-1321`：**`Domain::Close` 绝不触碰 listener 或客户端连接**；
   - 取消各同步协程并 wait 退出（`loadSchemaInLoop`、`mdlCheckLoop`、`LoadPrivilegeLoop`、`LoadSysVarCacheLoop`、`infoSyncerKeeper`、`topologySyncerKeeper`、`serverIDKeeper`）；
   - 显式调用 `InfoSyncer::remove_server_info()`（删除 `/tidb/server/info/<ddl_id>`）、`InfoSyncer::remove_min_start_ts()`（删除 `/tidb/server/minstartts/<ddl_id>`）、撤销 schema syncer etcd session lease（及删除 `/tidb/ddl/all_schema_versions/<ddl_id>`）、调用 `release_server_id()`（撤销 `/tidb/server_id/<id>` lease 并删除键，含启用时的 `/topology/tidb/.../ttl`）、执行 `onClose` 并打 `INFO "domain closed"`。
5. **Step 5（释放基础设施）**：停止 `StoreLiveness`、关闭 `EtcdClient`、Drop 控制面 `ctrl_kv`、调用 `ControlRuntime::shutdown_timeout(5s)`、析构 `ExecPool` 并 `tidb_log::sync()` 退出。（注：该 5 步 Go 原生停机序与 `ControlRuntime` 已由 `#570`/`#571` 与 `#572` 先行合入 `tidb-server-bin/src/main.rs`，Phase 2 / cutover 迁入 `Domain::Close` 时严格保持一致。）

---

### 2.4 Part 2d：混合集群滚动升级防护（N11 §4.3 与 D06.3 §6）

Go TiDB v8.5.8 在滚动升级时假定自己最终会被升级替换，因此对更高版本写入的未知元数据一概忽略。**`tidb-rs` 作为在升级后集群中可能长期驻留的只读节点，绝不能沿用旧规则错误解析新版本元数据**。按影响范围实行 4 级分层精确防护：

| 层级 | 检测位置 | 触发条件 | 动作与用户/集群影响 | 指标与错误码 |
|---|---|---|---|---|
| **L1：全局基线告警（仅告警）** | 启动与每轮 `Reload` / `InfoSync` | `mysql.tidb.tidb_server_version > 232`（`currentBootstrapVersion = version232`, `bootstrap.go:1323`），或 `/tidb/server/info/*` 中对端存在高于 `v8.5.x` 大版本的 `version` | **继续正常服务，不拒绝**。同一大版本的 patch 升级也可能递增 bootstrap 版本号；节点真正的语法/结构不兼容由 L2–L4 精确拦截 | Gauge `tidbrs_unknown_metadata{kind="bootstrap"} = 1`（对端为 `{kind="peer"}`）；进程内去重 `WARN` |
| **L2：未知 DDL Diff 与一致全量重载守卫（节点级拒服）** | `Domain::try_load_schema_diffs` 与 **`load_info_schema`**（`crates/domain/src/domain.rs:293-322`） | 开启 `Builder::set_refuse_unknown_actions(true)`（`crates/infoschema/src/builder.rs:160`）后，`ApplyDiff` 遇到不在 `model.ActionMap` 中的 `diff.type_` 返回 `UnknownSchemaDiffAction(ActionType)` | **消除回退漏洞且保证回滚自愈（统一 L2 + 冷启动 + `gap >= 10000` 行为）**：<br>1. **禁止回退宽松全量加载**：`crates/domain/src/domain.rs:314-316` 目前对 `try_load_schema_diffs` 的任何 `Err` 均退回普通 `fetch_all_schemas_with_tables`；Part 2d 必须显式识别 `UnknownSchemaDiffAction` 错误，**禁止静默走普通回退全量加载**；<br>2. **触发严格全量重检（Strict Full Reload）**：无论触发源是未知 `SchemaDiff.Type`、冷启动 `Init`、`Syncer::Restart` 还是 `needed - current >= 10000` 大版本差，统一执行开启 L3 `TableInfo.Version > 5` + `strict_meta_decode` 与 L4 核心系统表检查的**严格全量加载**；<br>   - 若严格全量通过（例如触发未知 diff 的表随后被删除，或高版本集群兼容回滚、现存活跃对象全部可安全解码，解决"未知 diff 滞留历史窗口导致节点无法自愈"的矛盾）：刷新至干净 schema、记 `WARN` 跳过该历史 diff 并继续/恢复服务；<br>   - 若严格全量仍失败（集群仍存在未知表结构/系统表不兼容，或无法确认安全）：立即触发**节点级拒服**！<br>3. **节点级拒服动作**：停止新语句准入，请求返回明确错误 **`1105 (HY000)`**（`"tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: ..."`），**同时撤销 `/tidb/server/info/<ddl_id>` 租约与 syncer etcd session**（防止在拒服期间卡死集群 DDL `WaitVersionSynced`）；后台低频重跑严格全量探测，直至通过后自动重注册恢复 | `ERROR` 日志；Gauge `tidbrs_unknown_metadata{kind="diff"} = 1` |
| **L3：表元数据不兼容（表级拒服）** | `Domain::load_info_schema` 全量表列表与 `try_load_schema_diffs` / `loadTableInfo`（`InfoSchemaV2` reload/回填路径） | • `table_info.version > 5`（`CurrLatestTableInfoVersion = 5`, `pkg/meta/model/table.go:85`）；或<br>• `tidb-model`（`D06.1`）在 **reload 严格 JSON 模式**下检测到不兼容未知字段 | **精准隔离到单表，其余表照常服务**：<br>1. 为该 `table_id` / `(db, table)` 存入不可用占位错误标记（不将该表写入可用缓存，亦不退化为 `1146 Table doesn't exist`）；<br>2. 仅访问该表的 SQL 返回明确错误 **`1105 (HY000)`**（消息模板 `"tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for <db>.<table> (version <v>)"` 或未知字段明细）；不访问该表的其他库表零影响；<br>3. 本节点照常上报其余版本的 DDL ACK，不无故离线 | `ERROR` 日志（按 `(table_id, version)` 去重 1 次）；Gauge `tidbrs_unknown_metadata{kind="table"}` **记录当前受影响的不兼容表总数（`> 0` 即触发告警）** |
| **L4：核心系统表结构不兼容（节点级拒服）** | `SysVarSync`（`mysql.global_variables`, `mysql.tidb`）、`PrivilegeSync`（8 张 `mysql.*` 权限表）、`mdlCheckLoop`（`mysql.tidb_mdl_info`）与严格全量重检 | 区分两类异常：<br>• **瞬时读错/网络抖动**（遵循 `#539 §8.3`）：保留上一份有效快照（或启动首载失败保持 `tidbrs_sysvar_cache_loaded = 0` 不终止服务）；<br>• **真正系统表架构不兼容**：上述核心系统表本身出现 `TableInfo.Version > 5`、严格 JSON 不兼容未知字段、或必需列缺失/核心列类型无法解码（无关 `mysql.*` 表按 L3 隔离，不误杀节点） | **真正元数据不兼容触发节点级拒服并注销全部 etcd 租约（N11 §4.3，在 Phase 3 退役 PoC 前后语义一致）**：<br>1. 保留启动期 `mysql.user` 等权限表首载失败立即中止启动的 fail-closed 策略（`#480`）；<br>2. 运行期检测到上述核心系统表架构或必需列不兼容时，因无法安全执行权限验证、全局变量同步或旧事务 MDL 检查，统一触发**节点级拒服（报 `1105 (HY000)`）+ 同时撤销 `/tidb/server/info/<ddl_id>` 与 syncer etcd session + 停止准入**，绝不带着破损的系统表或未知 MDL 协议继续对外提供服务 | `ERROR` 日志；Gauge `tidbrs_unknown_metadata{kind="systable"} = 1` |

**L3/L4 严格 JSON 解码技术界限与小版本（Patch Upgrade）可用性风险缓解**：
- **技术机制**：`crates/base/src/gostd/json.rs:910-934` 中 `Decoder::object_promoted` 是 `tidb-model` `decode_json` 的唯一入口（传入精确 `Self::JSON_FIELDS`）。在 `D06.1` 为 `Decoder` 新增严格开关及 `unmarshal_json_strict`，在 `tidb-infoschema::meta::Mutator` 增加 `strict_meta_decode: bool`（默认 `false`），**仅在 `Domain` 元数据加载与 SIEVE `load_table_info` 置 `true`**；普通单元测试、`D06.3` 1,760 条 `govec_infoschema` 向量与 **对端 `ServerInfo` JSON 解码**继续维持宽松模式，确保零误杀与零回归。
- **v8.5.x 小版本升级可用性风险（必审点，已同步写入 §7.1 D7）**：Go TiDB 结构体序列化字段绝大多数**未标 `omitempty`**；即使是同大版本的 v8.5.x 小补丁发布，只要上游为某张权限/系统表结构或内部结构新增一个默认关/零值的字段，序列化进 `TableInfo` JSON 时就会显式出现该新字段的**零值**（`false`、`0`、`""`、`null`、`[]`、`{}`）。若 L4 对所有未知字段一律无条件节点级拒服，同大版本的一次例行 patch `mysql.user` ALTER 就可能令全部 `tidb-rs` 节点集体停服！因此本 spec 建议（随 §7.1 `D7` 由负责人拍板）：在 `unmarshal_json_strict` 中增加**"零值容忍"策略**——仅当未知字段的值为**非零/非空语义（可能开启了 `tidb-rs` 不懂的新语义）**时才拒绝（L3 拒表 / L4 拒节点），对仅携带 JSON 零值（`null`/`0`/`""`/`false`/`[]`/`{}`）的未知字段仅打去重 `WARN` 放行，兼顾安全性与同版本补丁滚动升级的高可用；并在实装前用真实 TiDB v8.5.8 导出全特性表做全字段零误报基线校验。
- **Phase 2 双引擎覆盖范围说明（`--schema-sync-engine=poc --new-stack=off` 与 `--schema-sync-engine=domain`）**：
  - 启用 `--schema-sync-engine=domain` 或任意非 `off` 的 `--new-stack` 模式时，`Domain` 全量运行 L1–L4（含未知 `SchemaDiff` 拒服、统一严格全量重载、用户表 L3 严格 JSON + `version > 5` 隔离及全部 11 张核心系统表 L4 守卫）；
  - 若在 Phase 2 过渡期仍使用默认 `--schema-sync-engine=poc --new-stack=off`，则不构建 `Domain` 实例：此时 L1（`SysVarSync` / `PocSession` / `InfoSyncer` peer 检查）与 L4（`SysVarSync`、`PrivilegeSync` 以及 `SchemaSync::read_mdl_jobs` 对 `mysql.tidb_mdl_info` 的 `decode_and_validate_core_systable` 严格校验）照常生效，但用户表 L2 diff 守卫与 PoC `InfoSchema::load` 宽松 JSON 阶段的用户表严格 JSON 隔离暂不涵盖任意用户表（仅对 PoC `SELECT` 拦截 `version > 5`），见 [`docs/compatibility.md`](../docs/compatibility.md)。
- **启动拒服入口与后台恢复状态机不变量（`Domain::init` / 退避 / 防丢唤醒 / 并发互斥）**：
  - **启动期 L2/L4 拒服平滑进入**：`Domain::init` 首轮 `Reload` 若触发 L2/L4 节点级拒服（`is_incompatible_metadata(err) && is_node_refused()`），不中止进程启动，而是告警并直接以拒服态完成初始化（吊销或阻止注册 etcd 租约、停止准入），等待后台探测在集群回滚后自动自愈（L3 仅单表隔离并继续正常启动；瞬时 KV/网络错误仍按原语义 fail-fast 报错退出）；
  - **指数退避、免无关扫描与防抖动保留**：Schema/Diff 与 PoC `Mdl` 拒服的恢复探测从 `schema_lease` 起步按指数退避并封顶于 `probe_max = max(schema_lease, 60s)`；纯 `SysVar`/`Privilege` 拒服期间跳过周期性 Schema 探测（仅由 `SysVarSync` / `PrivilegeSync` 自身定时及 etcd watch 负责清理）。若恢复后在不足 `1 × schema_lease` 内再次触发拒服（如 `tidb_mdl_info` 缺失或频繁震荡），保留当前退避指数，仅当稳定非拒服持续时长 `>= schema_lease` 时才重置退避回 `schema_lease`；
  - **防唤醒丢失与兜底定时器**：`UpgradeGuard::notified_refusal()` / `notified_recovered()` 直接返回 `Notified` 供 `Domain::load_schema_in_loop`、`Domain::info_syncer_keeper` 与 `SchemaSync::sync_loop` 在评估 `is_refused()` 前先 `pin` 并 `.enable()`，并在状态于吊销/恢复窗口翻转时立即 `continue` 重试；无主动探测的拒服等待期恒定挂接 `probe_max` 兜底定时器，避免任何窗口下循环永久阻塞；
  - **吊销与恢复生命周期互斥（`session_lifecycle_lock`）**：`Domain` 与 `SchemaSync` 对拒服吊销（`revoke_sessions_for_refusal` / `revoke_and_deregister_for_refusal`）与恢复重注册（`recover_sessions_after_refusal` / `register` / `infoSyncer` 重启 / `mustRestartSyncer`）加异步互斥锁（仅覆盖租约撤销与重建操作本身，绝不跨 `notified_*` 或等待分支持有），并在恢复重注册释放锁前复检 `is_refused()`，若等待期产生新拒服则在锁内立即重吊销，彻底消除“节点处于拒服态却仍持 etcd 注册键或开启 `SchemaValidator`”的竞态窗口。

---

### 2.5 Part 2e：新栈与 PoC 双轨 MDL 合并上报循环（`#252` / `#549` / `VS1-14m`）

**目标**：打通 Go `refreshMDLCheckTableInfo`（`domain.go:1019-1054`）、`mdlCheckLoop`（`domain.go:1056-1136`）与只读 `MinJobIDRefresher`（`pkg/ddl/systable/min_job_id.go:40-73`），正式接管节点全部活跃 MDL 锁的集群上报，消除 `crates/session/src/session.rs` 中 `report_metadata_locks` 与 `init_mdl_variable` 桩并启用 `remove_lock_ddl_jobs` 长阻塞日志。

1. **`InitMDLVariable` 启动读取（解除 `session.rs::init_mdl_variable` 桩）**：
   - 在 `Domain::init` 期间经 `tidb_infoschema::meta::Mutator` 读取 TiKV meta 键 `MetadataLock`（对应 Go `meta.GetMetadataLock`）。
   - 若键已存在，同步更新全局 `EnableMDL` 原子量；若不存在（只读节点严禁写 meta），维持默认值并记录告警。
2. **`MinJobIDRefresher` 与 `refresh_mdl_check_table_info`（无 `min_job_id=0` 硬编码、无 Restricted SQL 依赖）**：
   - Go 原版通过 `MinJobIDRefresher`（`pkg/ddl/systable/min_job_id.go:40-73`、`manager.go:128-145`）后台每 `10s` 查询 `MIN(job_id) FROM mysql.tidb_ddl_job WHERE job_id >= prev_min` 以免扫描已被删除的大量历史任务；再由 `refreshMDLCheckTableInfo` 查 `mysql.tidb_mdl_info WHERE job_id >= %d AND version <= %d`。
   - **不可长期硬编码 `min_job_id = 0`**：硬编码 `0` 会导致随运行时间推移不断全扫/解析并缓存历史死区行，且可能向 `/tidb/ddl/all_schema_by_job_versions/` 写入带不掉租约的无用残留键。`tidb-domain`（rank 12，不能依赖 `tidb-executor`）与 `privilege_loader` 同样采用 **`tidb-tablecodec` 只读直解路径**，在 `ControlRuntime` 实现只读版 `MinJobIDRefresher`（每 `10s` Seek `mysql.tidb_ddl_job` 中 `>= prev_min` 的最小有效 `job_id`，`curr_min = max(curr_min, next_min)`；若表无活跃行则结合 `job_id` 单调上界推进），随后在当前 `InfoSchema` 下取新 TSO 快照直读 `mysql.tidb_mdl_info`（过滤 `job_id >= min_job_id && version <= domain_schema_ver`），更新 `MdlCheckTableInfo { newest_ver, jobs_ver_map, jobs_ids_map }` 并同步接受 Part 2d L4 列结构检查。
3. **`mdl_check_loop`（`50ms` tick + `mdlCheckCh` 事件驱动）**：
   - 当 `!EnableMDL.load()` 时跳过检查（节点在 `reload` 后走 `EtcdSchemaSyncer::update_self_version` 写带 lease 的 `/tidb/ddl/all_schema_versions/<ddl_id>`）。
   - 当 `EnableMDL.load() == true` 时，检查 `newest_ver > save_max_schema_ver || job_need_to_sync`；若本机 `jobs_ver_map` 非空，拷贝工作集并按以下 **Phase 2 双栈不变量**执行确认；
   - 保留 `job_cache: HashMap<i64, i64>`（超 `1000` 条即清空），仅对不被任何本机旧事务阻塞且双栈版本均就绪的 job 写 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`（`PutKVToEtcdMono`，无 lease），按 `D00.3 §4.4` 输出 `"mdl gets lock, update self version to owner"` / `"mdl gets lock, update self version to owner failed"`。
4. **Phase 2 双栈共存期 MDL 严格不变量（闭环 `#136`/`#475`/`#483`/`#549`）**：
   在 PoC 仍在线且部分显式只读事务暂由 `poc-session` 承接的 Phase 2 过渡期内，`Domain::mdl_check_loop` **独占向 etcd 上报集群 MDL 版本**，且必须同时满足两条硬性不变量：
   1. **双路锁扫描**：同时扫描并扣留阻塞——(a) **PoC 在途语句注册表**（`crates/poc/domain/src/registry.rs:635` `Registry::jobs_ready`，覆盖 PoC autocommit 语句与 PoC 显式只读事务锁集）与 (b) **新栈会话注册表** `tidb_sessionctx::session_mgr::SessionManager::check_old_running_txn`（在原有 `#562` `SessionManager` trait 上扩展，内部对每个 `Session` 调 `tidb_session::session::remove_lock_ddl_jobs`，覆盖新栈 `PREPARE` 及后续接管的显式事务；同时启用 `elapsed_time > 1m` 的 `INFO`/高频 `DEBUG` 长阻塞日志）；
   2. **全活跃消费者版本齐平**：对任一 job（版本 `job.ver`），只有在 **本机所有活跃 schema 消费者**（即 PoC schema 缓存与 `Domain` `InfoCache` 两者）均已加载 `>= job.ver`，且上述双路均无旧版本事务/语句锁定相关表时，才允许向 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>` 提交确认（同样地，在 `EnableMDL == false` 模式下，仅当 PoC `Registry::drained_below` 与 `Domain` 均已跨过旧版本后才推进 `/tidb/ddl/all_schema_versions/<ddl_id>`）。
   - 待 `D12.12` 上线并进入 Phase 3 彻底退役 `poc-domain`/`poc-session` 后，双路自动收敛为 `SessionManager::check_old_running_txn` + `Domain::InfoCache` 单路集合。**保留 `R13` 不变**：新栈 autocommit 读与 `EXECUTE` 继续不登记 MDL、读语句不查 schema lease。

---

### 2.6 Part 2f：控制面运行时与元数据读隔离（`#542` Parts 2–4 & `#481` 可用性设计）

#### 2.6.1 `ControlRuntime` 与专用 `ctrl_kv`（消除线程泄漏与数据面饿死）
依据 `#542` / `#545` [runtime-control.md](../exceptions/N3-A1-concurrency-memory/runtime-control.md) §3.6（具体实现由 **`#542` Parts 2–4** 提供）：
- `Domain::start` 显式接收控制面句柄 `ctrl_handle: &tokio::runtime::Handle`（绑定至 `tidb_runtime::ControlRuntime`，固定 `2` 线程 `tidb-rs-ctrl`）及控制面专用轻量 `ctrl_kv`（与业务 `KvClient` 隔离，对每个 TiKV store 仅建 1 条轻量 gRPC 连接，专供 TSO/元数据/系统表扫描使用），从而消除 `sysvar_loader.rs:89` 的独立 OS 线程和 `plan_cache.rs:73` 对 `Handle::current()` 的隐式捕获。
- **迁入 `ControlRuntime` 的全部任务**：`load_schema_in_loop`、`mdl_check_loop`、`min_job_id_refresher`、`info_syncer_keeper`、`ddl_owner_watch_loop`、`topology_syncer_keeper`、`report_min_start_ts_loop`、`server_id_keeper`、`load_privilege_loop`、`load_sysvar_cache_loop`、`plan_cache_metrics_and_vars`、`plan_cache_evict_trigger`、`safe_point_update_loop` 及 `InfoCache` GC 异步执行任务。
- **跨面隔离红线**：控制面任务严禁 `.await` 数据面执行器/会话 future，亦严禁跨 `.await` 持有数据面业务锁；所有结果通过 `ArcSwap`、无锁原子变量或极短无 `.await` 临界区传递给数据面读路径。

#### 2.6.2 `#481` 第 2 项：Meta Region 读隔离方案设计（维护者可定，不改用户可见语义）
针对 `#481` 指出的瓶颈（TiKV `m` 前缀元数据集中在 1–2 个 meta region，当持有其 leader 的 TiKV 被重查询打满时，`Reload` 与用户查询共用通道和优先级导致全集群集体失效），下表系统对比 4 项隔离机制：

| 手段 | Go v8.5.8 现状 | TiKV v8.5.8 支持情况 | 混合集群风险与限制 | 预期收益与选型建议 |
|---|---|---|---|---|
| **1. 高请求优先级 `CommandPri::High` + 独立 `RequestSource`（豁免 RU）** | `Domain` 元数据与内部系统读在 `ctx` 注入 `kv.InternalTxnMeta` / `InternalTxnPrivilege`；`client-go` 支持请求优先级但普通 meta `Snapshot` 仍未强制置最高优或全局配额白名单 | TiKV v8.5.8 原生支持 RPC `Priority::High`（优先调度进 Raft/gRPC 队列）与 `ResourceControlContext` 豁免 | 无元数据语义风险，与 Go DDL owner 100% 兼容 | **立刻采用（必选）**：在 `Domain::reload` / `load_table_info` / `PrivilegeSync` / `SysVarSync` 的快照 option 固定置 `Priority::High` 与内部 `RequestSource`，隔离业务租户流控/RU 限流排队。 |
| **2. `lease` 预算内短单次超时 + 快速退避重试** | Go `loadInfoSchema` 使用固定 `3s` read timeout（`domain.go:301`），`loadSchemaInLoop` 每 `lease / 2` 轮询，若某次因慢节点等满长超时才失败，紧接着很快接近 lease 边界 | 全版本 TiKV 支持单次 RPC / KvGet 超时取消 | 若超时设得太短（如 `< 200ms`）在跨 AZ 或大规模全量扫描 `list_tables` 时可能误杀全量加载 | **立刻采用（分级超时）**：增量 `diff` 读与 `SchemaVersion` 探测采用短单次超时（如 `1s`）+ 抖动快速退避重试（`200ms → 500ms → 1s`），在 `15s`（默认）租期内仍可容纳多次快速重试；全量加载（~100k–700k 表 `list_tables`）单独保持或放宽至 `3s–10s` 流式分页超时。 |
| **3. Leader 繁忙时的 Follower Replica Read / Stale Read** | Go DDL 与 Domain schema 读固定走 Leader 普通快照读，以确保读到最新已提交版本 | TiKV v8.5.8 支持 `FollowerRead` / `Mixed` 与 `StaleRead`（基于 resolved-ts） | **两类核心风险**：<br>(a) **`FollowerRead` 无法绕过完全卡死的 Leader**：TiKV `FollowerRead` 在服务读之前**仍必须向 Raft Leader 发起 `ReadIndex` 确认**；因此若持有 meta region Leader 的 TiKV 被完全 `SIGSTOP` 或网络孤立，Follower `ReadIndex` 仍会一并卡住，**唯有 `StaleRead` 才能完全绕过 Leader（基于 follower resolved-ts 本地直接读）**；<br>(b) **Stale Read 风险**：etcd `/tidb/ddl/global_schema_version` 仅存整数版本号而不存提交时间戳，且在并发 DDL 窗口 `SchemaVersionKey` 更新可能伴随 diff 事务未完全提交，直接用外部估算 TS 执行 `StaleRead` 可能多退回 `v - 1` 或在 follower resolved-ts 尚未推进时报错退回 Leader | **谨慎分级回退**：主路径走 Leader 以保证实时一致性；**仅在连续短超时失败时**，按策略依次试探 `FollowerRead`（应对单机磁盘 I/O 或慢响应但尚能回 `ReadIndex` 的 Leader），若仍失败则维持原有退避等待直到切入 §2.6.3 降级（如果获批启用）。 |
| **4. 独立 gRPC 通道 `ctrl_kv` + `ControlRuntime`** | Go 的 `kv.Storage` 按 store 共用同一组 gRPC conn pool（受 `tikv-client` max connections 复用） | TiKV gRPC 服务端无限制接受每 TiDB 节点多一条 HTTP/2 连接（增加极微弱内存开销） | 无一致性风险；全节点仅增加**每 TiKV 1 条**控制面通道（`#545` 已定） | **立刻采用（必选）**：配合 `ControlRuntime`，彻底隔离数据面慢查询导致的 client-rust `BatchConn` 拥堵、TSO batch 排队和 tokio runtime 线程抢占（以 `T4b` `#481` 第 1 项实测前后对比验证）。 |

**默认组合建议（维护者决定）**：默认启用 **1 + 2（分级短超时与快速重试）+ 4（`ControlRuntime` + `ctrl_kv`）**，并把 **3（连续失败后可控降级）** 作为 `Domain` 可配置读策略，经 `T4b` `#481` 第 1 项实测结果校准阈值。

> **Part 2f 落地细则与日志口径补充**：
> - **第 1 项全路径透传**：通过 `dulao5/client-rust#31` 在 `TransactionOptions` 增加 `priority` 与 `request_source`，默认快照路径的 `get`/`get_at_max_ts`/`batch_get`/`scan`/`scanner` 以及 coprocessor 请求均把 `CommandPri::High` 与内部 `RequestSource`（`InternalTxnMeta` / `InternalTxnPrivilege` / `InternalTxnSysVar`，按 Go TiDB v8.5.8 常量映射为 `internal_others`）真实写入 `kvrpcpb::Context` 发往 TiKV；用户正常数据面快照不设置上述隔离字段。
> - **面向用户的历史快照路径保持 Go 行为**：`Domain::get_snapshot_meta` 与 `load_info_schema(..., is_snapshot = true)`（服务 `tidb_snapshot` / `AS OF`）保持 Go `domain.go:301` 的单次 `3s` 超时与普通数据面优先级/来源，不进入控制面重试循环。
> - **MDL / `MinJobIDRefresher` 循环内单次尝试**：`refresh_mdl_check_table_info` 与 `MinJobIDRefresher::refresh` 携带 `PriorityHigh`、`InternalTxnMeta` 与 `1s` Probe 超时，但单次失败即按 Go（`domain.go:1039-1042`、`min_job_id.go`）打日志返回，由外层主循环下一拍重试，避免在 `load_schema_in_loop` 内同步退避拖慢 schema reload 节拍。
> - **本地单次超时错误文本**：`poc-kv` 在单次尝试触发 `tokio::time::timeout` 时返回 `KV read timed out after <N>ms`；当预算内全部重试耗尽时，该文本会出现在控制面失败日志（如 `reload schema in loop failed`、`sysvar cache rebuild failed`、`privilege reload failed`）中。

#### 2.6.3 `#481` 第 3 项：Schema Lease 失效后的只读降级（已决 `D4 = (a)`：`zhigang-du` 2026-11-29，**不启用**）

负责人已于 2026-11-29 裁决 **`D4 = (a)`**：维持已决裁决 **`R13`（`#252`）** 不变，与 Go v8.5.8 保持一致——**不在后 PoC 只读路径实现 schema lease 失效后的自动 Stale Read 降级**（亦不新增 `--schema-stale-degrade` 或 `tidbrs_schema_stale_degraded` 指标）；过渡期 PoC 沿用既有 `500ms × 10` 重试后回退 `ADR 0003` 的行为。以下原方案 5 项不变量仅作历史设计归档，Part 2f **不予实施**（如未来重新立项，须重新走 §9.1 审批并修订 `R13`）：

1. **严格读时间戳锁定（Old Schema + Old Snapshot）**：
   - 假设节点上一次成功完成并验证通过的有效 schema 为 **`(V_safe, TS_safe)`** —— **`TS_safe` 必须是该次成功 `Reload` 自身所持有的快照 TSO**，**绝不能使用 `lease_expire_ts`**（因 `lease_expire_ts = TS_safe + lease - 1ms` 晚于校验时刻，期间集群可能已经提交不兼容 `V_safe` 的 DDL，例如删索引后写入的新行！）。
   - 任何时间戳 **`<= TS_safe`** 的事务均严格发生在该次合法 schema 验证之前或当时，因此集群在 `TS_safe` 时刻持久化在 TiKV 中的数据与索引必然 100% 满足 `V_safe` 的结构定义（无任何漏索引或列编码不匹配风险）。
2. **明确区分 `45s` Schema Lease 与 `90s` Etcd Session 的 GC / DDL 边界**：
   - **情形 A：仅 TiKV Meta Region 拥堵/失联、PD/Etcd 自身健康**：此时节点的 **etcd session 仍然有效**，节点**继续注册于 `/tidb/server/info/<ddl_id>` 并继续保持 `/tidb/server/minstartts/<ddl_id>` 上报活跃**，集群 DDL 仍在等待本节点且 GC safepoint 仍被本节点阻塞；一旦降级固定使用 `TS_safe`，`ReportMinStartTS` 也继续保护 `TS_safe`（直到超过 `tidb_gc_max_wait_time` 或主动退网）。
   - **情形 B：Etcd Session 本身丢失（90s lease 失效或 L2/L4 主动注销）**：只有在 etcd session 失效之后，`/tidb/server/info/<ddl_id>` 与 `/tidb/server/minstartts/<ddl_id>` 才会从 etcd 消失、集群 DDL 与 GC Worker 才不再等待本节点。此时降级读的 GC 安全性完全依赖本地 `SafePointCache` + 下述动态安全上界。**严禁混淆 `45s` schema lease 与 `90s` etcd session 两种不同故障面**。
3. **显式事务 `start_ts` 校验与特征交互**：
   - **用户显式时间点读（`tidb_snapshot`、`AS OF TIMESTAMP`、`tidb_read_staleness`）**：用户显式指定优先于自动降级，仍按用户参数执行并在超出 GC safepoint 时正常报 `9006`/`8055`。
   - **进行中显式只读事务（RR / Optimistic vs RC）**：**绝不能假定降级前已 `BEGIN` 的事务均满足 `start_ts <= TS_safe`**（在 `[TS_safe, TS_safe + 45s]` 失效窗口内开启的新事务拥有 **`start_ts > TS_safe`**，它们可能已观测到晚于 `V_safe` 的提交版本！）。因此必须显式逐个校验：仅 **`txn.start_ts() <= TS_safe`** 的既有 RR/Optimistic 事务可无缝继续读取原快照；对 **`txn.start_ts() > TS_safe`** 的在途事务及 **Pessimistic RC** 后续语句（要求最新实时 TSO），必须**直接报错拒服**，绝不让其混用早于自身起点的旧 schema `V_safe`。
   - **降级期间新发起语句 / 新事务**：固定读 **`TS_safe`** 并**强制禁用 `MaxTS` 点查优化**（因 `MaxTS` 会读到晚于 `TS_safe` 的最新写入，与 `V_safe` 冲突）。
4. **安全动态最大滞后上界与开关（严禁硬编码 `10m`）**：
   - 默认开关 `--schema-stale-degrade=false`。
   - **严禁硬编码 `--schema-max-degrade-staleness=10m`**：因为典型 `tidb_gc_life_time` 正是 `10m`，而 `SafePointCache` 刷新与过期窗口允许滞后长达 **`99s`**；若允许降级滞留满 `10m`，节点可能在尚未被本地 `SafePointCache` 感知前即处于 GC 竞争悬崖！
   - 有效最大滞后上界**必须从实时 `SysVarCache` 中的 `tidb_gc_life_time` 动态衍生**：`effective_max_staleness = min(opt_cap, max(0, tidb_gc_life_time - safepoint_cache_staleness_margin))`，其中 `safepoint_cache_staleness_margin >= 120s`（覆盖 `99s` `SafePointCache` 过期上界 + TSO/时钟余量）；当 `tidb_gc_life_time <= 120s` 时自动闭合不降级。
5. **可观测性与 Fail-Closed 终止线**：
   - **SQL Warning & 日志 & 指标**：追加 Session Warning `"schema lease expired, automatically reading stale snapshot"`；状态边沿各记 1 条结构化 `WARN`/`INFO`；更新 Gauge **`tidbrs_schema_stale_degraded`**（`0` / `1`）。
   - **Fail-Closed 退场**：一旦 `SafePointCache` 发现 GC safepoint 逼近或越过 `TS_safe`（报 **`9006 ErrGCTooEarly`**）、`SafePointCache` 超 **`99s`** 未刷新（立即报 **`9001 ErrPDServerTimeout`**），或已超过动态计算的 `effective_max_staleness`——**立即中止降级服务并返回显式错误（`8027` 或依 `D4` 决定）**。

---

### 2.7 Part 2g：清除 `PocStorage`，接入 `D07.1` `TikvStore`、MVCC Commit TS 与 `GCOldVersion`

当 `D07.1` 第 2 部分（`tikv::Storage` 与流式快照迭代器）与 `D06.2` 第 2 部分（`GetOldestSchemaVersion`）就绪后，执行最终收口：
1. **彻底移除 `crates/poc/domain/src/ported_domain.rs` 的 `PocStorage`**：
   - `Domain` 直接挂载 `tidb_store::driver::TikvStore`（实现完整 `tidb_kv::kv::Storage` / `Snapshot` / `Client`），同时消除 `NoCoprClient` 胶水。
   - **流式迭代器消除大表峰值 RSS（`#560` 关键点）**：`PocSnapshot::iter`（`ported_domain.rs:207-212`）目前对 `list_tables` 整段范围做 `scan_all` 一次性拉入全量 `Vec<KvPair>` 再迭代；切换至 `D07.1` 真正的流式分批 `KvIterator`，在大表集群（100k–700k 表）全量加载时不产生双倍全量字节缓冲峰值，并支持 `KvSnapshot::set_option` 传入 `CommandPri::High` 与分级超时。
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
| **Phase 0（基线 + opt-in 接线）** | 默认 `poc-domain::SchemaSync` 主导；**Part 2a/2c/2e 起新增 opt-in `--schema-sync-engine=domain`** 在 `tidb-server-bin/main.rs` 提供真实生产调用方（满足 Rule 11） | `--new-stack=off` 仅跑 PoC；`fallback`/`strict` 下默认由 `poc-domain` 同步驱动 `Domain::reload_at(ts)`；启用 `--schema-sync-engine=domain` 时切换由 `Domain` 统管注册与循环，断言**绝不双写 etcd** | 默认参数保持 `poc` 路径；任意异常可切回 `--schema-sync-engine=poc` | Part 2a–2e 代码合入并通过本地单测、双栈 MDL 测试与故障单测 |
| **Phase 1（控制面与辅助同步收拢）** | `Domain` 在后台统一承接 `InfoSyncer` / `GetAllServerInfo`（`D07.2-1`）、`POST /labels`、`SysVarSync`、`PrivilegeSync`、`ServerIdLease` 与 `ControlRuntime` | 全部模式共享单一 `EtcdClient` + `ctrl_kv`；`SchemaSync` 暂继续管 PoC 元数据缓存与第 0 步路由直到双轨收敛 | `--schema-sync-engine=poc`（临时启动参数）一键切回旧 `poc-domain` 全独立循环 | `tools/ab` 全量无回归；`kill_tikv_meta` / `pd_etcd_pause` 故障场景过关；控制面不因 SQL 饱和饿死 |
| **Phase 2（`tidb-domain` 主循环灰度切流）** | `--schema-sync-engine=domain` 默认启用 `Domain::load_schema_in_loop` 与 `Domain::mdl_check_loop`（**严格执行 §2.5 双栈 MDL 合并扫描与双缓存对齐不变量**） | `tidb-domain` **唯一**向 etcd 写 `/tidb/server/info`、`/tidb/ddl/*`、`/tidb/server/minstartts`、`/tidb/server_id`；`tidb-server-bin/main.rs` 统一切换至 **Go 原生 5 步停机序**（先停接入排空后再关 `Domain`）；过渡期内向轻量只读适配器发布版本号供尚在使用的原型/路由对照 | 若异常，保留启动参数 **`--schema-sync-engine=poc`**（确认无不兼容状态变更后重启回切，见 §5.1 专项回切测试）；紧急可用性问题亦可配置关闭新栈回落原型 | `meta_region_saturate`、`pd_etcd_pause`、`ddl_churn_read_load` 与 `#560` 100k–700k 大表基准验证全过关（达标门槛见 §7.1 候选阈值）；Go 原生停机 5 步零卡死集群 DDL |
| **Phase 3（彻底退役 `poc-domain`）**（2026-12-04 VS2 收口：评审实测新 crate 中仅 116 个 D06.5 函数带 `go:` 标注，另有 34 个 §1.2 标 (C) 的函数——权限加载循环、server ID / 连接 ID、watchdog、`SysProcesses`、PD/etcd 句柄、8 个 `domain_sysvars` 设置函数、`GetDomain`——仍只在 `crates/poc/domain` 或未移植；它们登记为 tracker 的 `D06.5-P3` 部分，归入命名后续切片 `VS-PocDomain-Retire`，D06.5 保持在途） | 仅 `crates/domain`（`tidb-domain`）存在；`poc-domain` 删除 | 在路由器与 PoC 会话下线（或确认全部读写/元数据已由 `crates/domain` 与 `D07.1` 接管）后，删除 `crates/poc/domain` 与 `PocStorage`，去掉 `--schema-sync-engine` 临时切换参数；**保留** `ADR 0003` 单语句/历史 TS 元数据按需加载路径于 `tidb-domain` + `tidb-infoschema`（供 `tidb_snapshot` / stale read 使用） | 回退方式改为常规版本发布回滚 | `D06.5` 全部 **144** 个目标函数（21+123）`converge.py` 清零、`blocked-by:D06.5` 桩全数解除、`check_layers.py` 中对应 legacy 依赖清理 |

---

## 4. 外部契约与可观测性（External Contract，`CLAUDE.md` §4）

本节集中锁定 `D06.5` 涉及的全部跨进程/跨协议、etcd 键值与停机契约、HTTP/gRPC 路由、错误码阈值及 Prometheus / 结构化日志规范。

### 4.1 Etcd 键、租约/TTL 与 Go 原生停机顺序

| Etcd 键 / 前缀 | 值协议与创建/写入条件 | Lease / 刷新周期 | 停机释放时序与只读差异 |
|---|---|---|---|
| `/tidb/server/info/<ddl_id>` | JSON `ServerInfo`（含 `R35` SemVer 与 ADR 0005 扩展 `disable_rpc = !has_status_server`，见 §2.2）；`InfoSyncer` 启动写入 | `90s` TTL，`30s` keepalive（`infoSyncerKeeper`）；L2/L4 节点级拒服时立即撤销 | 在 `DrainClients` / `KillAllConnections` **完全结束之后**，由 `Domain::Close()` 调用 `RemoveServerInfo()` 显式撤销释放 |
| `/tidb/server/minstartts/<ddl_id>` | Decimal string `min_start_ts`（`#550` + Part 2b 4 路归并并按 `tidb_gc_max_wait_time` 截界） | 绑定 `/tidb/server/info` 同一 `90s` session lease，每 `30s` 上报 | 在 `DrainClients` / `KillAllConnections` **完全结束之后**，由 `Domain::Close()` 调用 `RemoveMinStartTS()` 删除（保障排空期 GC 安全） |
| `/tidb/ddl/all_schema_versions/<ddl_id>` | `Init` (`syncer.go:217-218`) 与 `Restart` (`syncer.go:260-261`) **无论 `EnableMDL` 开或关均无条件写 `InitialVersion = "0"`**；`!EnableMDL` 下每次 `update_self_version` 写当前版本 | 绑定 `EtcdSchemaSyncer` `90s` session lease；L2/L4 节点级拒服时**一并撤销该 session** | 停机排空期间**保持存活**；`Domain::Close()` 调用 `remove_self_version_path()` 并撤销 syncer lease |
| `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>` | `EnableMDL == true` 时由 `mdl_check_loop`（或非 cache `Reload` 写 `job_id=0`）通过 `PutKVToEtcdMono` CAS 写入加载版本 | **无 lease** | 由集群 DDL owner 在任务完成后清理 |
| `/tidb/server_id/<server_id>` |抢占空位创建（`CreateRevision == 0`），优选 `[1, 2047]`，冲突 3 次或耗尽进 64 位（`#562`） | `12h` TTL，`5m` keepalive；连续 `6h` 与 PD 失联触发 `KillAllConnections()` 并拒连 accept | **严禁在连接退出前释放**：须待 `DrainClients` + `KillAllConnections` 全清后由 `Domain::Close()` 调 `release_server_id()` 撤销 |
| `/topology/tidb/<ip>:<listening_port>/{info,ttl}` | JSON `TopologyInfo`（注意键为 `<ip>:<listening_port>`，非 `status_port`，`labels` 自动附带 `"role": "read-only"`） | `info` 无 lease；`ttl` 绑定 `45s` lease 每 `30s` 刷新 | **默认启用**（已决 `D1`，可用 `skip-register-to-dashboard = true` 关闭）；在 `Domain::Close()` 清除 |
| **禁写与不监听键（只读边界）** | **绝不**在 `init` CAS 创建 `/tidb/ddl/global_schema_version`（只 watch）；**绝不**竞争 `/tidb/ddl/fg/owner`、`/tidb/stats/owner`、`/tidb/bindinfo/owner` 或 AutoID 选举键 | — | 启动构建阶段硬断言（N11 §4.1） |

### 4.2 HTTP / gRPC 路由与混合集群跨节点交互

1. **HTTP Status Port `/labels` 路由（`pkg/server/http_status.go:249`, `tikv_handler.go:1988-2022`）**：
   - 支持 `POST /labels`（非 `POST` 返回错误；解析 JSON `map[string]string` 与既有全局 `labels` 合并后调用 `InfoSyncer::update_server_label` 更新本地与 `/tidb/server/info/<ddl_id>`，打 `"update server labels"` 并返回最新标签 JSON）。
2. **Go 节点对 `tidb-rs` `status_port` 的 RPC 扇出与 `mysql.tidb_mdl_view` 可见性差异**：
   - 当 `tidb-rs` 注册入 `/tidb/server/info/<ddl_id>` 且置 `disable_rpc = false` 时，同集群 Go TiDB 节点执行 `CLUSTER_*` 系统表、`mysql.tidb_mdl_view` 与 `FLUSH STATS_DELTA` 会通过 `status_port` 的 gRPC `Coprocessor` 向本机扇出 `TypeTableScan` / `TypeKill` 请求；
   - 当前 `crates/server-bin/src/rpc.rs`（`#562`）已实现 `ExecType::TypeKill`（支持跨节点 Global KILL）及合法 RPC 应答外壳，但对 **`TypeTableScan` 返回空表**；因此：**正在阻塞 Go DDL 的 `tidb-rs` 事务与 MDL 锁在 `mysql.tidb_mdl_view` 中不可见**，直至 `D12.13` / `D03.2` 补齐集群内存表 `status_port` RPC（已记入 §6 已知差异）。
3. **HTTP `/status` 与 L2/L4 节点级拒服健康检查（`#589 Option A`，对照 `pkg/server/http_status.go:590-593`）**：
   - `StatusInfo` 共享节点唯一的 `Arc<UpgradeGuard>`（`--schema-sync-engine=domain` 与 `--schema-sync-engine=poc` 均生效）：当 `UpgradeGuard::is_refused()` 为真（L2 或 L4 节点级拒服生效）时，`GET /status` 返回 **`500 Internal Server Error`**（`content-type: application/json`，空响应体），供 TiProxy 与负载均衡器即时摘除流量；待自愈清除节点级拒服后自动恢复 `200 OK` JSON；
   - `GET /metrics` 保持 **`200 OK`**（持续导出 `tidbrs_unknown_metadata` 指标供监控采集），`/topology/tidb/<ip>:<listening_port>` 亦保持活跃不变。

### 4.3 Wire 错误码、Warning 与超时阈值

- **核心错误码**：
  - `1105 (HY000)`：Part 2d L2/L3/L4 混合集群不兼容元数据显式拒服错误；
  - `8027 (HY000)`：`ErrInfoSchemaExpired`；`8028 (HY000)`：`ErrInfoSchemaChanged`（`SchemaChecker`，`500ms × 10` 次重试）；
  - `9001 (HY000)`：`ErrPDServerTimeout`（`SafePointCache` 超 `99s` 未刷新）；`9006 (HY000)`：`ErrGCTooEarly`（早于 GC safepoint）。
- **核心默认时间参数**：schema lease 默认 **`45s`**（2026-12-02 负责人修订 `D5`，对齐 Go `DefSchemaLease`，启动校验 `max_staleness >= lease`），后台重载周期 `min(lease / 2, 15s) = 15s`（每次成功重载从该轮重载起始 TSO 起续期 `45s`，即 `lease_grant_ts + 45s`），TiKV 元数据读超时 `3s`（增量探测可在 Part 2f 收窄为 `1s` 短超时快速重试），`MinJobIDRefresher` `10s`，`mdlCheckLoop` `50ms`，`minstartts` / `info` / `topology` keepalive `30s`（session lease `90s`），`/tidb/privilege` 5ms 窗口合并（最多 128 事件）+ `600s`/`300s` 兜底，`/tidb/sysvars` `30s` 兜底，`/tidb/server_id` `12h` TTL / `5m` keepalive / `6h` 失联看门狗。

### 4.4 Prometheus 指标

`crates/metrics/src/lib.rs` 严格遵守 `ADR 0006`：Go 原生指标保留原名（覆盖 `pkg/metrics/domain.go:22-113`、`pkg/metrics/session.go:84-90` 与 `pkg/metrics/ddl.go:46-47, 104-120` 节点 syncer 指标），`tidb-rs` 新增健康与扩展指标统一用 `tidbrs_*` 前缀（在 `R13` 下只读语句不调 `SchemaChecker`，`tidb_session_schema_lease_error_total` 维持 `0` 但完整保留注册兼容性）：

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
| **`tidb_ddl_deploy_syncer_duration_seconds`** | HistogramVec `{type, result}` | `pkg/metrics/ddl.go:46,104-111` / `syncer.go:198,247,311`：`type ∈ {init, restart, clear}`，buckets `[1ms .. 524s]` | Part 2c（Go syncer 对齐） |
| **`tidb_ddl_update_self_ver_duration_seconds`** | HistogramVec `{result}` | `pkg/metrics/ddl.go:47,113-120` / `syncer.go:291` / `metrics.go:53-54`：`ok` / `err`（`RetLabel`），buckets `[1ms .. 524s]` | Part 2c（Go syncer 对齐） |
| `tidbrs_sysvar_cache_loaded` | Gauge（已有） | `crates/metrics/src/lib.rs:619`：`1` 已建 / `0` 未建 | 保留兼容 `#539` |
| `tidbrs_route_total{reason="schema_lease"}` | CounterVec（已有） | `#483`：过渡期内路由因 lease 回退或仅新栈报 `1235` 统计 | PoC 退役前保留 |
| `tidbrs_schema_healthy` | Gauge（新增） | Part 2c：`1` 当前 schema sync/reload 处于健康窗口，`0` 最近 reload 失败或 lease/syncer 异常 | Part 2c（替代 `DomainHealth` 状态导出） |
| `tidbrs_unknown_metadata` | GaugeVec `{kind}`（新增） | Part 2d 混合集群检测：`bootstrap` / `peer` / `diff` / `systable` 为 `0|1`；**`table` 为当前检测到的不兼容表总数（`> 0` 告警）** | Part 2d（N11 §4.3） |

### 4.5 结构化运行日志（`tidb-log` / `D00.3` §4.4 与 `check_log_parity.py` Rule B 合规）

严格遵守 `check_log_parity.py` Rule B（消息字面量**绝不包含 `{}`、`key=` 或动态拼接**，全部动态信息放入结构化 key-value 字段）：

| 事件与级别 | 日志静态消息字面量与有序结构化字段 | Go 来源位置与备注 |
|---|---|---|
| Schema 增量加载成功 `INFO` | `"diff load InfoSchema success"`, `[isV2, currentSchemaVersion, neededSchemaVersion, elapsed time, gotSchemaVersion, phyTblIDs, actionTypes, diffTypes]` | `domain.go:355`（已在 `crates/domain/src/domain.rs:302-311`） |
| Schema 增量加载失败 `ERROR` | `"failed to load schema diff"`, `[error]` | `domain.go:368`（非 `UnknownSchemaDiffAction` 错误时退回严格全量 reload） |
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
| Part 2d L2 未知 diff 拒服 `ERROR` | `"cannot read metadata written by a newer TiDB: unknown schema diff type"` `[diffType, schemaVersion]` | Part 2d L2（触发严格全量重检；未通过则停准入与撤销双租约） |
| Part 2d L3/L4 表/系统表不兼容 `ERROR` | `"cannot read metadata written by a newer TiDB: incompatible table metadata"` `[kind, db, table, tableID, tableVersion, error]` | Part 2d L3/L4（按 `(tableID, version)` 去重） |

---

## 5. 测试、故障演练与大表规模验证计划（`#483` / `#481` / `#560`）

> 说明（`CONSTITUTION.md §9.1(c)`）：本节中的 Phase 2 → Phase 3 验收门槛（`#560` 大表 RSS/P99 与 `#481` 过载存活指标）已由负责人 `zhigang-du` 于 2026-11-29 正式核准（见 §7.1），并在 `T4b` / `T4c` 真实集群基线实测中作为准出闸门执行（未达标即保留 PoC 循环继续优化）。

### 5.1 单元测试、集成测试与 `converge` 验证矩阵

1. **既有基线保持绿灯**：Part 1 的 `load_info_schema.rs`、`schema_ts_warning.rs`、`crates/domain` 单测与路由器 `real_prepare_is_blocked_and_restored`；Part 3（`#539`）的 `sysvar_cache_unit.rs`、`sysvar_loader.rs`、4 项路由器 sysvar 测试；`#480` 的 `privilege_loader.rs`；`#550` 的 `min_start_ts.rs`、`safepoint.rs`；`#562` 的 `server_id.rs` 状态机测试。
2. **Part 2a–2g 新增核心单测与集成测试（无需外部集群即可 CI 运行）**：
   - **Part 2a**：`enqueue`（索引 `0` 不合并、`max_cnt` 截断与 `<= 0` 禁用）、`contain_in` 子集匹配、事务 `table_ids` `-1` 哨兵与 `ActionFlashbackCluster` `kill_non_flashback_cluster_conn` 调用、`Restart` 阻断旧版本 `ResultFail`（`8028`）与 `500ms × 10` 重试耗尽返回 `8027`；
     - `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17b crates/domain/src/schema_validator.rs crates/domain/src/schema_checker.rs`：验证 `schema_validator.go + schema_checker.go` **`16/16`**（总计 `VS1-17b` `16/20`）。
   - **Part 2b**：`ServerInfo` JSON 与 Go bytes **在剥离 `disable_rpc` 字段后逐字节一致**（迁入 `serverinfo.rs` 并对齐 `disable_rpc = !has_status_server`）、`POST /labels` 解析与写入 `UpdateServerLabel`、`GetAllServerInfo`（5 次重试与单节点格式损坏立即报错）、`GetDDLOwnerFn` 缓存同步读取零阻塞、`ReportMinStartTS` 四路最小合并（processlist + cursor + internal session + `InfoCache.recent_min_ts` + `get_min_inner_txn_start_ts` + `gc_max_wait_time` 下界）及 `D07.2-1` `build_tidb_mem_cop_tasks` 基于 mock server list 的真实端到端测试（移出 govec 豁免）。
   - **Part 2c**：`load_schema_in_loop` 状态机测试（验证 `VS1-17b` **`20/20`**）、`WatchGlobalSchemaVer` 退出令牌可控取消、`init` 只读不写 global key `"0"` 且 **`Init` 与 `Restart` 在 `EnableMDL = true|false` 下均无条件写 `/tidb/ddl/all_schema_versions/<ddl_id>`**；`/tidb/privilege` 5ms/128 事件合并与自发 `ServerID` 过滤；`/tidb/sysvars` 单 watcher 联动与 `change_schema_cache_size` 本地容量更新不写 TiKV meta；**Go 原生 5 步优雅停机严格时序断言**（listener 先停 + 排空期间 etcd 与 `server_id` 存活 + `Domain::Close` 最后删键）；**单一注册所有权断言**（启用 `--schema-sync-engine=domain` 时 PoC 不产生重复注册租约）。
   - **Part 2d**：L1–L4 混合集群升级模拟测试：`bootstrap > 232` 仅告警；未知 `SchemaDiff.Type` 验证 **`load_info_schema` 触发严格全量重检而非退回宽松全量**（表已删或回滚场景可自愈恢复；仍不兼容则节点立即停服 `1105` 且**同时撤销 `/tidb/server/info` 租约与 syncer etcd session**）；冷启动 / `Restart` / `gap >= 10000` 走同等严格全量路径；`TableInfo.Version > 5` 及 `unmarshal_json_strict` 未知字段仅阻断对应单表（对比含零值新字段的 patch 升级行为）；核心系统表缺列触发 L4 节点级拒服并注销双租约。
   - **Part 2e**：`mdl_check_loop` + `MinJobIDRefresher`（`10s` 前进 `min_job_id` 不读已删除死区）+ mock `SessionManager` 与 `Registry::jobs_ready` 验证**双栈 MDL 不变量**（任一栈持锁或任一消费者未齐平版本时 `PutKVToEtcdMono` 被精准扣留，双路均就绪后立即写 `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`）、`jobCache > 1000` 清空、`EnableMDL = false` 写带 lease 路径、`report_metadata_locks` 等 3 桩移除且 stub ratchet 下降。
   - **Part 2f**：`ControlRuntime` 独立调度证明（模拟 `ExecPool` 全核忙等下，控制面 `/status` 与 schema sync 心跳维持毫秒级零饿死）；`ctrl_kv` 短超时快重试测试（已决 `D4 = (a)` 不实现 stale read 降级）。
   - **Part 2g**：`gc_old_version` 多版本并发读取安全性（复现并扩展 D06.3 `readers_at_a_fixed_version_while_the_builder_writes` 压测）。
3. **跨进程端到端混部必测场景（Go v8.5.8 + TiKV + `tidb-rs`，排期随 `T2c`/`T2e`/`T3a`/`T4b` 落地）**：
   1. **真实 Go DDL owner 阻塞与释放**：在 `tidb-rs` 持有新栈 `PREPARE`（或显式只读事务）期间由 Go 执行 `ALTER TABLE` 验证 DDL 精准等待，执行 `DEALLOCATE PREPARE` / `COMMIT` 后 DDL 立即完成；
   2. **在线 `SET GLOBAL tidb_enable_metadata_lock` `ON -> OFF` 切换**：验证切换后 `tidb-rs` 立即切换上报 `/tidb/ddl/all_schema_versions/<ddl_id>` 且之前 `Init`/`Restart` 已无条件建好该键，无 DDL 卡死；
   3. **Etcd Session 丢失恢复**：注断/过期 syncer etcd session 触发 `Syncer::Done()` → `SchemaValidator::Stop()` → `must_restart_syncer()` → `Syncer::Restart`（写 `InitialVersion` 后被 `must_reload()` 推至当前版本）→ `SchemaValidator::Restart` 全自动闭环；
   4. **DDL 进行中优雅停机**：在 Go 并发执行 DDL 期间对带长排空查询的 `tidb-rs` 发 `SIGTERM`，验证排空期内 `minstartts`、`all_schema_versions` 与 `server_id` 保持存活不发生泄漏/GC 越界，排空结束 `Domain::Close` 立刻撤键后集群 DDL 立即通过；
   5. **Go 节点查询 `CLUSTER_*` 兼容**：在 `tidb-rs` 注册在线且开放 `status_port` 时由 Go 查询 `CLUSTER_PROCESSLIST`、`CLUSTER_MEMORY_USAGE`、`CLUSTER_TIDB_TRX`，验证零 RPC 错误（且明确验证当前 `mysql.tidb_mdl_view` 返回空不报错）；
   6. **DDL 进行中 `--schema-sync-engine=domain -> poc` 回退**：验证在 DDL 窗口内按运维切流步骤回切 `poc` 重启后版本对齐无撕裂、无残留垃圾键；
   7. **单节点单一注册所有权验证**：启动 `--schema-sync-engine=domain` 检查 etcd 仅存在 1 组 `<ddl_id>` 注册与 1 组 `server_id` 租约，绝不与 PoC 同步循环双重注册。
4. **`converge.py` 全块收口**：随 Part 2 各分期推进，最终以 `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/domain/src/*.rs` 使 `D06.5` 全部 **144 个目标函数（21 已移植 + 123 分期移植）**达到 `100%` 匹配，219 个 `X`/延迟/豁免函数在 tracker 精确标明理由。

### 5.2 集群故障演练扩展（`tools/ab/faults/`，`#483` & `#481` 第 1 项）

**基线状态**：`#481` 第 1 项要求在真实 3-TiKV + Go v8.5.8 集群采集的基线对比数值**尚未在当前阶段实测，排期归入 `T4b` 执行并回写本文档**。在 `tools/ab/faults/faults.py` 基础上新增 4 个场景（均采用 **Go v8.5.8 (A) vs tidb-rs (B)** 并跑校验）：

| 场景名 | 故障注入方法 | 核心观测指标（A vs B）与目标预期 |
|---|---|---|
| **`meta_region_saturate`**（`#481` 第 1 项） | 通过 `faults.py` 已有的 `meta_region(pd)` 定位 `mSchemaVersionKey` 所在 TiKV Store，利用 cgroup CPU 压紧或重并发压满该 TiKV 的工作池，持续超过 `2 × lease`（如 `90s`），而后解除 | **实测记录（待 `T4b` 填入基线数据）**：<br>1. 从注入故障到首次出现 statement 报错（`8027` 或 timeout）的时间；<br>2. 累计失败 `Reload` 次数与切回回退/降级时间点（验证 etcd 仍存活时 `minstartts` 未消失）；<br>3. 故障解除后服务 P99 恢复正常的时间。<br>**目标**：Part 2f 上线后，tidb-rs 在高优 `ctrl_kv` + 短超时快重试保护下，对同等 TiKV 拥堵的抗过载存活时间不劣于 Go 基线（详见 §7.1 Phase 2 门槛）。 |
| **`pd_etcd_pause`**（`#483`） | 对 PD 进程或内嵌 etcd 网络做 `SIGSTOP` / `iptables DROP` 持续 `70s`（覆盖 `45s` lease 与 `90s` serverinfo session 边界），期间混合发送普通文本 SELECT、双边 PREPARE/EXECUTE 与仅新栈 PREPARE 的 EXECUTE | 验证 45s 边界无错结果；Go DDL 不因误判释放数据；恢复后，仅新栈预处理语句无需客户端重连/重 PREPARE 即自动回到新栈，日志切换仅记 1 对 `WARN`/`INFO`。 |
| **`ddl_churn_read_load`** | 后台持续执行高频率 `ADD/DROP INDEX`、`ADD/DROP COLUMN`、`TRUNCATE`、`EXCHANGE PARTITION`、`FLASHBACK CLUSTER`，同时 A/B 双边执行点查、范围扫、`PREPARE/EXECUTE` 与持续跨 DDL 的显式只读长事务 | 1. 双栈均不阻塞/不漏掉 MDL（长事务期间 DDL 被预期阻塞直至事务结束，`SELECT` 读不到未提交/已删旧结构）；<br>2. 跨批 diff 与 `gap >= 10000` 触发严格全量重检时无 `8028` 误报、无漏行或幻读数据；<br>3. `FlashbackCluster` 正确触发清理非 flashback 连接。 |
| **`mixed_cluster_upgrade_guard`**（N11 §4.3） | 使用带高版本元数据的测试集群/注入写入（`tidb_server_version = 233`、未知 `SchemaDiff.Type = 250`、`TableInfo.Version = 6`、表 JSON 增加非零/零值未知测试字段），运行读写混合查询 | 确认 L1 仅记 WARN 不中断服务；L2 经严格全量重检确认不兼容后立即停准入且主动摘除 `/tidb/server/info` 与 syncer session（同集群 Go TiDB 的下一次正常 DDL 不被该节点无限卡死），并在回滚/清表后自动自愈；L3 仅阻断受影响表（报 `1105`），其他库表 0 错误与 P99 0 抖动。 |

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
| 1 | **拓扑注册 `/topology/tidb` 附带只读标签与 `ServerInfo.disable_rpc` 扩展** | 永久（**`D1` 已决**，`zhigang-du` 2026-11-29） | 默认写 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`（`domain.go:1555-1558`, `info.go:765-784,962`）；Go `ServerInfo` 无 `disable_rpc` 字段（`info.go:139-211`） | 默认注册 `/topology/tidb/<ip>:<listening_port>/{info,ttl}`，并在 `labels` 中自动附带只读标识 `"role": "read-only"`，读写分流由 TiProxy 通过 `balance.label-name = "role"` 与两端匹配标签保证（注意：TiProxy `v1.1.0–v1.3.0` 标签路由仅为偏好级、仍可能回退至 `tidb-rs`，**严格标签隔离须使用 TiProxy >= v1.3.3**；若未配 TiProxy 标签存在写连接误路由至只读节点报 `1290`/`1836`/`1792` 的风险，可用 `skip-register-to-dashboard = true` 关闭）。`ServerInfo.disable_rpc` 是 ADR 0005 扩展字段（`!has_status_server`，开 gRPC status port 时为 `false` 以便接收跨节点 `TypeKill` 与 `CLUSTER_*` 请求）。 |
| 2 | **禁止参选任何 Owner 与写路径后台循环，且 `syncer.init` 不 CAS 初始化版本键** | 永久 | 默认参选 DDL / stats / bindinfo / autoid owner，运行 disttask、TTL、RU writer、AutoAnalyze（`domain.go:1519-1570`）；`syncer.go:201-204` CAS 初始化 `/tidb/ddl/global_schema_version` 为 `"0"` | 启动硬断言不构造任何 `OwnerManager`、不参选任何 owner；`EtcdSchemaSyncer::init` 不主动 CAS 初始化 global schema 版本键（但 `Init` 与 `Restart` 仍同 Go 无条件写自身带 lease `/tidb/ddl/all_schema_versions/<ddl_id>`）。 |
| 3 | **混合集群遇到未知升级元数据主动拒服** | 永久（**`D7 = (a1)` 已决**，`zhigang-du` 2026-11-29） | 忽略 `TableInfo.Version > 5`（`pkg/meta/model/table.go:85`）、未知 `SchemaDiff.Type` 按 default 更新单表（`pkg/infoschema/builder.go:65-110`）、高 bootstrap 版本仅跳过升级（`bootstrap.go:1611-1616`）、JSON 忽略未知字段 | 见 Part 2d：未知 `SchemaDiff.Type` 不回退宽松加载而跑严格全量重检，确认不兼容触发节点级拒服（`1105`）并撤销双 etcd 租约；`TableInfo.Version > 5` 与非零未知 JSON 字段触发单表拒服（`1105`），零值未知字段放行并去重告警；高 bootstrap 仅告警；核心系统表架构不兼容节点级拒服。 |
| 4 | **`SchemaCacheSize = 0`（无上限 v2）与无 v1/v2 切换；`changeSchemaCacheSize` 仅本地生效** | 永久（`R9`） | v8.5.8 允许 v1（`domain.go:602`）；`changeSchemaCacheSize`（`domain_sysvars.go:153-163`）先写 TiKV meta 再改内存容量 | 仅存在 v2 且 `0` 代表无上限缓存（D06.3 §5.6），已记 `docs/compatibility.md`；`tidb-rs` 仅随 `SysVarCache` 本地更新 `InfoCache` 容量，绝不写 TiKV meta。 |
| 5 | **禁用 `domainutil.RepairInfo`、`ActionUnlockTable` memcache 与 `schemaFilter`；暂缓 `closestReplicaRead`** | 永久 / 阶段阻塞（`N11 D10`） | 支持 repair mode、`mem_cache.Delete`（`schema_validator.go:160-162`）、`schemaFilter`（`domain.go:293-420`）与 `closestReplicaReadCheckLoop`（`domain.go:1622-1746`） | 只读节点不修复元数据、不开启写路径 memcache（`ActionUnlockTable` 清理为 no-op/`X`）、不支持 keyspace（N11 §1）；`closestReplicaReadCheckLoop` 当时因 `N11 D10` 暂拒 `closest-adaptive` 而暂缓，已于 2026-12-27 移植（#1642）。 |
| 6 | **读路径不因 schema lease 过期而回退 PoC / TSO（对齐 Go，`#252` `go-gap`）** | 跟随 Go（`R13`、`D4 = (a)` & 2026-12-02 负责人修订） | 只在写事务提交查 lease（`base.go:577`），只读语句与 autocommit MaxTS 点查（`optimistic.go:128-171`, `common_plans.go:1450-1495`）不查 lease 也不锁 MDL，PD 失联期间持续在缓存 `InfoSchema` 上服务直至 `SafePointCache::CheckVisibility` 约 `99s` 过期报 `9001` | 无论新栈路由器还是 PoC 路径，完成初始同步后均不再因 schema lease 过期或 PD 失联将 Go 可服务的缓存读（含 autocommit MaxTS 点查）踢回 TSO 回退路径，持续服务至 `SafePointCache` 约 `99s` 过期报 `9001`，与 Go v8.5.8 行为完全一致。 |
| 7 | **PoC 显式只读事务首次访问表按事务快照 schema 规划（`#549` 剩余差异；`minstartts` 与 MDL 阻塞已分别由 `#550` / Part 2e 解决）** | 临时（至 `D12.12` 接管显式事务） | 显式事务首次访问某表时，Go `tryLockMDLAndUpdateSchemaIfNecessary`（`preprocess.go:2104-2175`）先记 0 再用 **domain 最新**表结构规划并按 `domainSchemaVer` 上锁：`BEGIN;` 后另一节点 `ADD COLUMN c` 再 `SELECT * FROM t` 可看到新列 `c`；若已公开列被改动则报 `8028` | `#550` 已解决 `minstartts`，Part 2e 已补齐 PoC 显式只读事务的 MDL 持锁与阻塞 DDL（按 `start_ts` 读受 `min_start_ts` 保护数据一致），但 PoC 路径仍按事务快照 schema 规划并按该版本加锁，存在上述可见列/`8028` 差异，继续由 `#549` 跟踪并随 `D12.12` 迁入新栈后消除。 |
| 8 | **`getTimestampForSchemaVersionWithNonEmptyDiff` 与 `gc_old_version` 暂时为桩** | 临时（Part 2g 消除） | TiKV store 下取真实 MVCC 提交 TS 并异步 GC 旧条目（`domain.go:432`） | Part 2g 前取 `0`（仅首次记 WARN `#484`）且不清理 `Data` 旧 version 索引项（SIEVE 仍受控）。 |
| 9 | **`SysVarSync` 首载失败不终止启动、不跑写钩子与非阻塞读取（`#539` §8.4 合集）** | 永久/局部临时 | 启动首载失败进程直接退出（`session.go:3723`）；`rebuild` 跑全量 `SetGlobal` 钩子；新会话缓存空时同步阻塞 rebuild；校验告警进语句；无 `tidbrs_sysvar_cache_loaded` | 首载失败不终止节点、路由挡回 PoC（`off` 用默认）；不跑写 meta/写 PD 钩子，仅同步只读原子量与 `domain_sysvars` 只读项；新会话不阻塞读 TiKV；Part 2c 起补全 `tidb_domain_load_sysvarcache_total` 与 etcd TLS。 |
| 10 | **PoC 回退 `SET x = DEFAULT` 用编译默认、ControlRuntime 隔离与无内部 SQL** | 临时 / 架构优化 | 统一共用连接池、`SysSessionPool` 跑 restricted SQL；无 PoC/新栈两份会话状态 | PoC 退役后 `SET x = DEFAULT` 统一读集群全局变量；`ControlRuntime` + `ctrl_kv`（Part 2f）提供比 Go 更强的控制面隔离；MDL 扫描直读 `tidb-tablecodec`（Part 2e）。 |
| 11 | **缓存的 `DDLOwner` `server_id` 读取 vs Go 每次查询访问 etcd** | 内部优化（微窗口差异） | `newTableReaderExecutorContext`（`pkg/executor/table_reader.go:110-120`）构造闭包在每次查询实时调 `ownerManager.GetOwnerID` + `GetServerInfoByID` 查 etcd | `tidb-rs` 在 `ControlRuntime` 异步 watch/刷新 `/tidb/ddl/fg/owner` 并缓存 `ddl_owner_server_id` 供同步 `build_kv_req` 零阻塞读取（遵守 `N3 M-BLOCK`）；在 DDL owner 刚切换的亚秒级 watch 滞后窗口内可能发向旧 owner 并通过错误重试收敛。 |
| 12 | **Go 非缓存 `Reload` 在 `EnableMDL == true` 下仍写 `/tidb/ddl/all_schema_by_job_versions/0/<ddl_id>`** | 跟随 Go 对齐说明 | `pkg/domain/domain.go:831-840` 在 `!hitCache && oldSchemaVersion < cur` 时固定调用 `UpdateSelfVersion(0, cur)`（`syncer.go:282-284` 落入 `.../0/<ddl_id>`，无租约） | `tidb-rs` `Reload` 与 `Init`/`Restart` 严格保持同构，既在 `Init`/`Restart` 无条件写 `/tidb/ddl/all_schema_versions/<ddl_id>` 支持在线 `ON -> OFF` 切换，也在 `Reload` 照 Go 逻辑调用 `update_self_version(0, cur)`（并计入 `tidb_ddl_update_self_ver_duration_seconds`）。 |
| 13 | **`mysql.tidb_mdl_view` 对 `tidb-rs` 阻塞者暂不可见** | 临时（至 `D12.13` / `D03.2` 补齐 `status_port` 内存表 RPC） | Go 节点 `status_port` gRPC 响应 `CLUSTER_TIDB_TRX` / `mysql.tidb_mdl_view` 扇出查询（`cluster_tables_test.go:949`） | `crates/server-bin/src/rpc.rs` 当前仅执行 `TypeKill` 且对 `TypeTableScan` 返回空表；正在阻塞 Go DDL 的 `tidb-rs` 会话与锁在 `mysql.tidb_mdl_view` 视图中不可见（仍可经 `tidb-rs` 结构化 `"old running transaction block DDL"` 日志排查）。 |
| 14 | **后台 schema 重载周期 `15s`（默认 `--lease = 45s` 对齐 Go）** | 内部优化（2026-12-02 负责人修订 `D5`，无 SQL 可见差异，不设 ruling） | 默认 `--lease = 45s`（`DefSchemaLease = 45 * time.Second`），`loadSchemaInLoop` 周期 `lease / 2 = 22.5s` | 默认 `--lease = 45s` 对齐 Go，后台每 `15s`（`min(lease / 2, 15s)`）重载一次且每次成功从该轮重载起始 TSO 起续期 `45s`（`lease_grant_ts + 45s`）；启动仍强制校验 `max_staleness >= lease`。原 `D5 = (b)` 的 `15s` 默认值与 `R42` 已撤回。 |
| 15 | **优雅停机同时删除 `/topology/tidb/<addr>/{ttl,info}`** | 永久（运维清洁增强） | `Domain.Close` 仅关闭 `topologySession`（撤销 45s lease 使 `/ttl` 失效），保留无 lease 的 `/topology/tidb/<ip>:<listening_port>/info` 键（`domain.go:1254-1321`, `info.go:765-784`） | `tidb-rs` 优雅停机（`InfoSyncer::remove_topology_info`）先撤销拓扑 session 租约，再主动尽力删除 `/topology/tidb/<ip>:<listening_port>/ttl` 与 `/info` 两个键，使干净停机的节点不在 etcd 与 TiDB Dashboard 中遗留陈旧拓扑条目。 |
| 16 | **`tidb_external_ts` 读取 PD 的错误文字与重试**（#808） | 永久（内部 / 错误文字，不设 ruling） | Go PD client `GetExternalTimestamp` 单次 RPC、不重试；PD 响应头错误返回 `errors.New("[pd]" + resErr.Message)`；gRPC 错误返回 `errors.WithStack(err)`（文字 `rpc error: code = … desc = …`）；`Domain.getExternalTimestamp`（`domain_sysvars.go:149-150`）与 client-go `pdOracle.GetExternalTimestamp`（`oracles/pd.go:638-640`）都不包装 | 值与 Go 相同（同一个 PD 键）。PD 响应头错误：client-rust 分支返回不带前缀的 `PdClientError(message)`，`tidb-store` 的 `external_timestamp_err` 补上 `[pd]`，文字与错误码（`1105`）与 Go 相同；只有响应头 message 为空时分支给出 `PD error: <type>`，tidb-rs 为 `[pd]PD error: <type>`，Go 为 `[pd]`。传输错误：分支按 leader 切换重试（Go 不重试），其余 client-rust 错误经 `to_tidb_err`（保留消息，PD 退避耗尽时为 `9001`），文字与 Go 的 gRPC 错误文字不同。 |

---

## 7. 决策（严格遵守 `CONSTITUTION.md` 第九章）

### 7.1 负责人决定（`CONSTITUTION.md` §9.1）

> **与 [N11 spec](../exceptions/N11-cluster-readts/spec.md) 的对账状态说明**：
> - **此前已决**：**`D2`**（`server_id` + global KILL，已由 `#542` 决策 7 确认并合入 `#562`）、**`D3`**（新栈只读语句不查 lease，已由 `#146`/`#252` `R13` 确认）、**`D8`**（显式只读事务语法与错误码，已由 `#146`/`#547` 确认）。
> - **2026-11-29 全部已决（`approver: zhigang-du`）**：**`D1`**、**`D4`（`#481-D3`）**、**`D5`**、**`D6`**、**`D7`** 与 **`#560` / `#481` Phase 2 → Phase 3 过关门槛** 6 项均已正式确认，详见下表。`D9–D11` 归属 `D05.4` / `D07.1`；优雅停机顺序因全面采用 Go 原生 5 步时序（§2.3.4，`#570`/`#571` 已合入）不再列入待定；`Stats` 8 个加载函数归 `D11.2`（§1.2）。

| # | 议题 | 结论 / 状态 | 决策细节与依据 |
|---|---|---|---|
| **D1**（继承 N11 D1） | **是否向 etcd `/topology/tidb/<ip>:<listening_port>` 注册** | **已决：默认注册并带只读标签**（`approver: zhigang-du`, 2026-11-29） | 默认注册 `/topology/tidb/<ip>:<listening_port>/{info,ttl}` 并在 `labels` 自动携带 `"role": "read-only"`；读写分流由 TiProxy 配置 `balance.label-name = "role"` 与两端匹配标签保证（详见 §2.2 #4 与 §6 #1，并注明未配 TiProxy 标签时的误路由风险与 `skip-register-to-dashboard = true` 退出开关）。 |
| **D4 + `#481-D3`**（继承 N11 D4 & `#481` 第 3 项） | **Schema Lease 失效后的只读行为与是否新增自动 Stale Read 降级** | **已决：选 (a) 并于 2026-12-02 统一对齐 Go 读路径**（`approver: zhigang-du`, 2026-11-29 / 2026-12-02） | 与 Go v8.5.8 保持一致，**不修改 `R13`**，**不做 lease 失效后的自动 Stale Read 降级**；2026-12-02 负责人明确修正：在节点仍注册或因 PD/etcd 失联注销时，路由器与 PoC 路径均不再因 lease 过期将 Go 可服务的读（尤其是 autocommit MaxTS 点查）回退至 TSO 路径，统一持续服务至 `SafePointCache::check_visibility`（约 `99s`）过期报 `9001`；若 PD/etcd 健康而本节点因本地卡死/落后触发自注销，则立即退出缓存读并回退至 ADR 0003，避免跳过已提交 DDL。 |
| **D5**（继承 N11 D5） | **默认 `--schema-lease` 与后台重载周期、`--schema-sync-max-staleness` 约束** | **已决：默认 `45s` lease、每 `15s` 重载续期**（`approver: zhigang-du`, 2026-12-02 替代 2026-11-29 的 `15s` 方案） | `--lease` 默认回归 **`45s`**（对齐 Go `DefSchemaLease`，撤回 `R42`）；唯一内部改进为后台每 **`15s`**（`min(lease / 2, 15s)`）重载一次，每次成功从该轮重载起始 TSO 起续期 `45s`（`lease_grant_ts + 45s`，不影响 SQL 结果，不设 ruling）；启动仍强制校验 `max_staleness >= lease`。 |
| **D6**（继承 N11 D6） | **显式只读事务与 `PREPARE` 对集群 DDL 的阻塞上限** | **已决：选 (a)**（`approver: zhigang-du`, 2026-11-29） | 照 Go v8.5.8 不设强制超时上限（无限期阻塞集群 DDL 直至只读事务提交/断开/退出），超 1 分钟通过 `remove_lock_ddl_jobs` 打 `INFO` 日志与指标告警。 |
| **D7**（继承 N11 D7） | **混合集群滚动升级 4 层防护（Part 2d）及 JSON 未知字段策略** | **已决：选 (a1)**（`approver: zhigang-du`, 2026-11-29） | 采用 Part 2d 4 层防护：`unmarshal_json_strict` 对零值未知字段放行并去重告警，非零未知字段 / `TableInfo.Version > 5` / 未知 `SchemaDiff.Type` / 核心系统表缺失列触发 `1105` 表级或节点级拒服（对端 `ServerInfo` 解码保持宽松）。 |
| **`#560` / `#481` Phase 2 → Phase 3 过关门槛**（`§9.1(c)`） | **进入 Phase 3（彻底退役 `poc-domain`）的资源与稳定性基准验收门槛** | **已决：全部按方案核准**（`approver: zhigang-du`, 2026-11-29） | 1. **大表内存（`#560`）**：700k 表（低配环境至少 100k 表）全量加载与 DDL 持续进行稳态下，`tidb-rs` 内存峰值与 RSS 增量 **≤ Go v8.5.8 的 1.2 倍**，且不发生无界增长；<br>2. **延迟与卡顿（`#560`）**：全量 `Reload` 耗时、DDL 期间点查 / 短范围查询 P99 延迟与最长单次卡顿 `max_stall_ms` **不劣于 Go v8.5.8 基线**；<br>3. **Meta Region 抗过载（`#481`）**：`meta_region_saturate` 打满时可用性与自动恢复能力 **不劣于 Go v8.5.8 基线**，且 `/status` 心跳不超时。<br>**未达标处理**：任一项未达标即保留 PoC 同步循环继续优化，不进入 Phase 3 退役。 |

### 7.2 维护者已定（`CONSTITUTION.md` §9.2，不改用户可见语义）

1. **Part 2a–2g 七段落地顺序、Rule 11 全程接线与 PoC Phase 0–3 渐进退役策略（§2、§3）**：从 Phase 0 起以 `--schema-sync-engine=domain|poc` 在 `tidb-server-bin/main.rs` 真实调用且互斥注册，对 SQL 客户端透明；Phase 3 `converge.py` 目标为 **`144`（21 已移植 + 123 分期移植）**。
2. **全面采用 Go 原生 5 步停机序（§2.3.4 & [runtime-control.md](../exceptions/N3-A1-concurrency-memory/runtime-control.md)）**：`svr.Close()` 停接入 → `DrainClients` / `KillAllConnections`（全程保活 etcd 成员与 `server_id`）→ 停看门狗 → `Domain::Close()` 释 etcd/租约/ID → 停 `ControlRuntime` 与基础设施。
3. **`D06.5-SlowQ` 归属调整（移出 `D06.5` 归入 `D14.2`）**：`pkg/domain/topn_slow_query.go`（17 函数）及 `Domain.{LogSlowQuery, ShowSlowQuery, topNSlowQueryLoop}`（3 函数）共 20 个函数归属 **`D14.2`**（slow log / `SLOW_QUERY` 诊断模块整体处理，属 `§9.2` 内部块划分，不改用户可见语义；若未来 `D14.2` 提议完全删除 `ADMIN SHOW SLOW` 内存环标 `X`，届时再按 `§9.1` 上报负责人决定）。
4. **`#481` 第 2 项 Meta Region 读隔离方案（§2.6.2）**：优先落地 `ControlRuntime` + 独立 `ctrl_kv` + `CommandPri::High` + 专用 `RequestSource` + `lease` 预算内分级短超时快重试；连续失败后可先试 `FollowerRead`（仅降慢响应但未卡死的 Leader），已决 `D4 = (a)` 不做自动 Stale Read 降级。
5. **Etcd Watch 收拢（3+1）、`MinJobIDRefresher` 只读扫描与 `changeSchemaCacheSize` 本地半边拆分（§2.3.2、§2.3.3、§2.5）**：单一 `EtcdClient` 复用 3 条 Go 原生 watch + 1 条 `/tidb/ddl/fg/owner` 缓存辅助 watch（消除重复 `/tidb/sysvars` watcher 并补齐 etcd TLS）；`refreshMDLCheckTableInfo` 搭配 `10s` `MinJobIDRefresher` 均走 `tidb-tablecodec`（不硬编码 `0`、不依赖 Restricted SQL）；`changeSchemaCacheSize` 照 `SwitchMDL` 仅同步本地 `InfoCache` 容量而不写 TiKV meta。
6. **L3/L4 `unmarshal_json_strict` 仅对 `Domain` reload 启用（§2.4）**：保障 L1 测试、`govec` 向量及对端 `ServerInfo` 解码零变动；统一 L2 未知 diff、冷启动、`Restart`、`gap >= 10000` 执行严格全量重检逻辑。
7. **`#539`（`#521`）既定内部规则（§2.0.4）**：`SysVarSync` 全模式启用、首载失败不致命、后续命令重试加载、`off` 模式默认兜底、`SetGlobal` 写副作用钩子留由 `#537` 分类跟进。
8. **HTTP `/status` 联动 `UpgradeGuard::is_refused()` 返回 500（`#589 Option A`，§4.2 #3）**：`StatusInfo` 共享节点 `Arc<UpgradeGuard>`（`domain` 与 `poc` 引擎均生效），在 L2/L4 节点级拒服期间对 `GET /status` 返回 `500 Internal Server Error`（`content-type: application/json`，空响应体，对齐 Go `pkg/server/http_status.go:590-593`），恢复后即时还原 `200 OK` JSON；`/metrics`（`200 OK`）与 `/topology/tidb` 保持不变。

### 7.3 本文所用 ID

| ID | 含义 |
|---|---|
| `D00.3` | 运行时日志（`tidb-log`）与运维可观测格式规范（含黄金日志字段契约） |
| `D01.10` | 磁盘溢写（disk spill）与临时存储执行器限制块 |
| `D03.1` / `D03.2` | MySQL 协议服务端、会话管理与集群状态/信息系统表 |
| `D04.1` | 认证与权限检查块（`tidb-privilege`、`mysql.*` 权限表） |
| `D05.2` / `D05.3` / `D05.4` | 会话变量（`SessionVars`）/ 会话（`tidb-session`）/ 事务上下文与 stale read（`tidb-sessiontxn`） |
| `D06.1`–`D06.7` | 元数据模型（`tidb-model`）/ meta 读取（`tidb-meta`）/ InfoSchema v2（`tidb-infoschema`）/ table 抽象 / **Domain 与 Schema 同步（本块 `tidb-domain`）** / 内存表 / systable 写入与 sysvar cache（`tidb-systable`） |
| `D07.0`–`D07.3` | KV 接口 / Store driver（`tidb-store`）/ Coprocessor 客户端（`D07.2-1` `buildTiDBMemCopTasks`）/ DistSQL |
| `D09.13` / `D10.2` / `D10.8` / `D11.2` / `D12.1` / `D12.12` / `D12.13` / `D13.1` / `D13.2` / `D14.1` / `D14.2` | 逻辑算子关键键 / 路径选择 / 点查 / 统计信息加载 / 读执行器 / SIMPLE 与事务语句 / 内存表读取 / Plan Cache / SQL Binding / Metrics / 慢日志与诊断 |
| `DEF.MPP` / `N0` / `N3` / `N10` / `N11` / `A3` | 不支持特性（TiFlash/MPP）/ Crate 分层 / 运行时并发与内存控制 / Resource Control & Runaway / 集群成员与只读节点例外规范 / 缓存实现例外 |
| `VS1-14m` / `VS1-17` / `VS1-17b` | 垂直切片任务项：新栈 MDL 上报 / Schema 加载第 1 部分 / SchemaValidator & Checker & Loop 第 2 部分 |
| `ADR 0003` / `ADR 0005` / `ADR 0006` / `ADR 0008` / `ADR 0009` | 逐语句历史 TS 读 schema 回退路径 / 加入集群 schema sync 协议 / Metrics 规范 / 事务可见性与 Safepoint / 流量接入 |
| `R9` / `R13` / `R35` | `rulings.toml` 已确认裁决：`tidb_schema_cache_size=0` 无上限 / `#252` autocommit 读不锁 MDL 且不查 lease / 构建元数据版号格式 |

---

## 8. Phase 3 增量规格：S1（`VS1-17b` 收口）与 S2（`D06.5-P3`、`crates/poc/domain` 退役与关块）

> 本节为 2026-12-22 增量规格（评审：Lucky），基于 `tidb-rs@c3f6e3ef` 与 `tidb-rs-tracker@b2760b8` 实测代码盘点编写。前置条件 `#560`（700k 表 RSS/延迟/卡顿门槛）已由 D06.3 S1–S5 全面解除，现正式推进 Phase 3 彻底删除 `crates/poc/domain` 并关闭 `D06.5`（P2）。

### 8.1 基线核对（`main@c3f6e3ef` 实测）

1. **函数收敛现状（`func_blocks.tsv` 共 `363` 个 `D06.5` 函数）**：
   - `crates/domain` 已带 `// go:` 匹配 **`136`** 个（已包含 `VS1-17b` 全部 `20/20`、`VS1-17` `16/16`、`VS2-06b` `8/8`、`TOPN-SLOW-QUERY` `20/20`、`infosync/info.go` `47` 个以及 `D06.5-P3` 中的 `Domain.getExternalTimestamp`）；
   - `crates/domain` 已带 `// go-exception:` **`48`** 个；
   - 剩余未匹配/未重分类 **`179`** 个：包含 `D06.5-P3` 待移植的 **`32`** 个（34 个减去已移植的 `Domain.getExternalTimestamp` 1 个与只读禁止写的 `Domain.setExternalTimestamp` 1 个）+ `Domain.GetEtcdClient`（`1` 个）+ 已在其他文件/循环落地但尚未标 `// go:` 的 **`5`** 个（`domain.rs` `D13.2` 绑定循环 3 个、`crates/server/src/tls.rs` `Domain.LoadSigningCertLoop` 1 个、`crates/executor/src/infoschema_reader.rs` `PDLabelManager.GetAllLabelRules` 1 个）+ 应归属其他只读块或 `X`/`DEF` 的 **`141`** 个（含 `setExternalTimestamp`，`32 + 1 + 5 + 141 = 179`，详见 §8.5）；
   - 另发现 `crates/domain/src/{analyze_jobs.rs,bind_info_capture.rs,meta_policy.rs,plan_cache.rs}` 存在 **`19`** 个内部辅助 `fn` 缺少溯源标注（导致 `converge.py` 报错退出），须在 S1 补齐。
2. **`crates/poc/domain` 现存依赖面（11 文件，13,299 行）**：
   - Workspace 中只有 **`crates/poc/session`** 与 **`crates/server-bin`** 依赖 `poc-domain`（`crates/store/Cargo.toml` 仅有注释提及、0 处代码引用）；
   - `tidb-server-bin/src/main.rs` 虽已默认 `--schema-sync-engine=domain`，但外层仍经 `poc_domain::SchemaSync::start_on` 编排，且 `poc_domain::SysVarSync`（`sysvar_loader.rs`, 1,800 行）、`poc_domain::PrivilegeSync`（`privilege_loader.rs`, 2,802 行）、`poc_domain::ServerIdLease`（`server_id.rs`, 729 行）、`poc_domain::MinStartTsTracker`（`min_start_ts.rs`, 258 行）仍留在 `poc-domain`，且前两者仍依赖 `poc-kv` 与 `tidb-meta`；
   - `tidb-server-bin/src/rpc.rs` 的 `send_remote_kill` 仍接收 `&poc_domain::SchemaSync`；
   - `scripts/meta-mixed.sh` 与 `scripts/systable-mixed.sh` 仍编译 `poc-domain` 的 `examples/{meta_cli,systable_cli}.rs`；
   - `crates/poc/session` 在 `--new-stack=off`/`fallback` 模式仍使用 `poc_domain::Registry`（`Admission`/`ResultCheck`/`StmtGuard`/`TxnMdlGuard`/`MdlJob`）维护原型内存表结构视图与语句准入。
3. **唯一剩余 `blocked-by:D06.5` 边界桩**：
   - `tidb-rs-tracker/data/stubs.tsv` 与 `scripts/stub_ratchet.tsv` 全仓仅剩 **1 处 `D06.5` 桩**：`crates/poc/session/src/router/mod.rs:1456` `Router::poc_unfit_error`（在会话修改未同步系统变量后拦截 PoC 回退并报 `1235 blocked-by:D06.5`）。

---

### 8.2 切片划分：S1 与 S2

| 切片 | 目标与范围 | 预计非测试代码变动 | 依赖 | 产出与 tracker 状态 |
|---|---|---|---|---|
| **S1**（可按审查体量拆为 **S1a + S1b**） | **`VS1-17b` 收口 + 控制面子循环迁入 `tidb-domain`**：<br>• **S1a（子循环迁入 + 去 `poc_kv`）**：将 `keys.rs`、`min_start_ts.rs`、`server_id.rs`（`D06.5-P3` 9 函数 + `initByLDFlagsForGlobalKill` L2 no-op）、`privilege.rs`（`D06.5-P3` 5 函数）与 `sysvar_sync.rs`（`SysVarSync`）迁入 `crates/domain`（在 `crates/domain/Cargo.toml` 增加 `tidb-privilege` [rank 8 < 12]，符合 N0 分层），全部改走 `tidb_kv::kv::Storage` + `tidb_infoschema::meta`（消除 `poc-kv`/`tidb-meta` 依赖），挂入 `Domain::{start, close}` 与 `ControlRuntime`；<br>• **S1b（切直连 `Domain` + 删 `--schema-sync-engine=poc`）**：`tidb-server-bin/src/main.rs` 去掉 `--schema-sync-engine=poc` 遗留分支，改由 `tidb_domain::Domain` 直接统筹 schema reload loop、`SchemaValidator`/`SchemaChecker`、`InfoSyncer`、`EtcdSchemaSyncer`、`mdlCheckLoop`、`SysVarSync`、`PrivilegeSync`、`ServerIdLease`；补齐 `crates/domain` 19 处缺失 `// glue:` 标注。 | 净增 ~400 行（主体为文件迁移与 `poc_kv → tidb_kv::Storage` 适配；同时删去 `poc-domain` 的 `schema_validator.rs`、`serverinfo.rs` 与 `sync.rs` 中 `poc` 分支） | D06.3 S1–S5（已就绪，S2/S3/S4/S5 按队合入） | `VS1-17b` 在 `tidb-rs-tracker/data/block_parts.tsv` 标 **`done`**（`20/20` + 0 unannotated）；`D06.5-P3` 推进 **14/34**。 |
| **S2** | **`D06.5-P3` 补齐 + 彻底退役 `crates/poc/domain` + `KILL`/`SHOW VARIABLES` 入新栈与 `poc_unfit_error` 收口 + 关块**：<br>1. 补齐剩余 **19 个生产函数**（`domain_sysvars.go` 6 个、`SysProcesses` & 看门狗 8 个、客户端句柄 4 个、`GetDomain` 1 个），并为 **5 个已在仓内落地的函数**补加 `// go:` 标注（`domain.rs` `D13.2` 绑定循环 3 个、`crates/server/src/tls.rs:544` `Domain.LoadSigningCertLoop` 1 个、`crates/executor/src/infoschema_reader.rs:2511` `PDLabelManager.GetAllLabelRules` 1 个，共 +24 `// go:`）；<br>2. **彻底删除 `crates/poc/domain` 目录**、从根 `Cargo.toml` 与 `layers.toml` 移除 `poc-domain`；`rpc::send_remote_kill` 改接 `Arc<tidb_domain::InfoSyncer>`；`examples/{meta_cli,systable_cli}.rs` 迁至 `crates/domain/examples/`（改用 `TikvStore`）并更新 `scripts/{meta,systable}-mixed.sh`；`tests/{meta_store_isolation,server_id_cluster}.rs` 迁至 `crates/domain/tests/`；`crates/poc/session` 仅保留极薄纯内存适配器 `poc_registry.rs`（订阅 `Domain` 重载回调提供过渡期 PoC `InfoSchema` 与 `TxnMdlGuard`，0 etcd / 0 后台线程 / 0 独立 `SchemaValidator`）；<br>3. `Router::candidate_with_detail` 放行 `ast::Stmt::Kill(_)`、`precheck::show_precheck` 放行 `SHOW [GLOBAL\|SESSION] VARIABLES`（走已移植的 `ShowExec::fetch_show_variables`）；按 §8.4 收口 `poc_unfit_error`（`blocked-by:D06.5` 归零，下调 `stub_ratchet.tsv`）；<br>4. 配套 `tidb-rs-tracker` PR：按 §8.5 完成 141 个剩余函数的精确归类，`D06.5-P3` 标 **`done`**，`D06.5` 加入 **`blocks_done.tsv`**。 | 净删 **> 8,000 行**（删除整个 `crates/poc/domain`；新增 ~500 行 `D06.5-P3` + 适配 + 回归测试） | S1 合入 | `D06.5` 全块 **`222/222` 收敛**（174 `go:` + 48 `go-exception:`），`0` `D06.5` 桩，**`D06.5` 关块（WIP -1）**。 |

---

### 8.3 S2 剩余生产函数规格（`D06.5-P3` 19 函数 + 既有实现 5 处补标）

1. **`pkg/domain/domain_sysvars.go`（剩余 7 函数：6 移植 + 1 `X`）**：
   - `Domain.changeSchemaCacheSize`（L2）：随 `SysVarCache` / `Domain` 更新本地 `self.info_cache.data().set_cache_capacity(size)`（`0` 保持 `R9` 无上限语义），**绝不**写 TiKV meta（§6 #4）。
   - `Domain.setStatsCacheCapacity`（L2）：转发至 `self.stats_handle()` 更新统计缓存上限；未开启 stats 时安全 no-op。
   - `Domain.setPDClientDynamicOption`、`Domain.updatePDClient`、`changePDMetadataCircuitBreakerErrorRateThresholdRatio`（L2）：同步只读节点支持的 PD 客户端动态读选项（如低分辨率 TSO、元数据读取策略）；对 `client-rust` 未暴露或涉及写路径的选项安全记录 `DEBUG`/`WARN` no-op，不触发写 RPC。
   - `Domain.setGlobalResourceControl`（L2）：更新本节点只读资源控制全局开关原子量，不写 PD/TiKV。
   - `Domain.setExternalTimestamp`（标 `X`）：写 PD external timestamp，只读节点严禁写入（§1.2 已定）。
2. **`SysProcesses` 与运行时看门狗句柄（8 函数，`crates/domain/src/domain.rs`）**：
   - `SysProcesses.{Track, UnTrack, GetSysProcessList, KillSysProcess}` + `Domain.SysProcTracker`（L1/L2）：维护本节点内部后台进程追踪表，与 `Domain::close` / `ServerSessionManager` 衔接，确保停机 Step 2 排空/终止路径一致。
   - `Domain.{ExpensiveQueryHandle, MemoryUsageAlarmHandle, ServerMemoryLimitHandle}`（L2）：通过 `tidb-sessionctx` 窄句柄 trait（遵守 N0 rank 12 不反向依赖 `tidb-server` rank 16）持有并暴露已有看门狗句柄，供 `tidb-server-bin/src/main.rs` 启停接线（Rule 11 有真实生产调用方）。
3. **客户端访问器（4 函数，`crates/domain/src/domain.rs`）**：
   - `Domain.{EtcdClient, GetEtcdClient, GetPDClient, GetPDHTTPClient}`（L2）：返回 `Domain` 持有的只读 etcd / PD 客户端句柄或配置地址，供 `InfoSyncer`、`ServerIdLease`、`PrivilegeSync`、`SysVarSync` 与后续 `D12.15` 复用。
4. **`pkg/domain/domainctx.go`（1 函数，`crates/domain/src/domainctx.rs`）**：
   - `GetDomain`（L2）：通过 `tidb_sessionctx::context::DomainAccessor` 与 `Domain` 映射表提供与 Go `domain.GetDomain(sctx)` 等价的取回入口，供 `tidb-session` / `tidb-server` 生产调用。
5. **既有实现 5 处 `// go:` 补标（纳入 `D06.5` 收敛，不误标 `X` / 不虚报未移植）**：
   - `Domain.BindHandle`、`Domain.LoadBindInfoLoop`、`Domain.globalBindHandleWorkerLoop`（3 函数）：已在 `D13.2`（`blocks_done.tsv` 已关块）落地于 `crates/domain/src/domain.rs:2995`，S2 在对应方法补加 `// go:` 标注纳入 `D06.5` 收敛，不回改已关块的 `D13.2`。
   - `Domain.LoadSigningCertLoop`（1 函数）：已在 `crates/server/src/tls.rs:544`（`init_session_token_cert_reload`）实现并由 TiProxy `tidb_session_token` 认证依赖，为纯只读节点能力，S2 改 `// glue:` 为 `// go: pkg/domain/domain.go Domain.LoadSigningCertLoop L2` 纳入 `D06.5` 收敛（不标 `X`）。
   - `PDLabelManager.GetAllLabelRules`（1 函数）：默认读路径 `SELECT * FROM information_schema.ATTRIBUTES` 可达（Go `infoschema_reader.go:3687`），Rust 侧已在 `crates/executor/src/infoschema_reader.rs:2511`（`memtableRetriever::set_data_for_attributes`）经 PD HTTP 客户端内联实现，S2 在该处补加 `// go: pkg/domain/infosync/label_manager.go PDLabelManager.GetAllLabelRules L2`（并同步修正 `crates/domain/src/infosync.rs:92` 对应注释），避免把已工作的 `I_S.ATTRIBUTES` 误报为 `D12.15` 未移植。

---

### 8.4 `poc_unfit_error` 移除与未同步系统变量会话行为与 Go 一致性契约（必验）

`Router::poc_unfit_error`（`crates/poc/session/src/router/mod.rs:1456`）最初在 `D12.12-set`（SET1/SET2）作为 PoC 回退护栏加入，并以 `blocked("D06.5", ...)` 挂在 `stubs.tsv`。S2 退役 `crates/poc/domain` 并关闭 `D06.5` 时，**禁止**简单删掉护栏而放任未同步系统变量回退到 PoC 静默忽略——必须同时落实以下四项契约，确保修改未同步系统变量后的会话行为与 Go v8.5.8 严格一致（且不新增任何用户可见 `1235`）：

1. **新栈已移植语句全部直走新栈（补齐 `KILL` 与 `SHOW VARIABLES` 路由缺口）**：
   - **`KILL`**：当前 `Router::candidate_with_detail`（`router/mod.rs:1158`）漏掉了 `ast::Stmt::Kill(_)`，导致修改未同步系统变量后 `KILL QUERY <id>` 误落 PoC 撞 `poc_unfit_error` 报 `1235`。S2 放行 `ast::Stmt::Kill(_)`（走已移植的 `PlanBuilder::build_kill` + `SimpleExec::execute_kill_stmt` + `ServerSessionManager::kill_remote_conn`，跨节点 RPC 经 `tidb_domain::InfoSyncer` 发出）；
   - **`SHOW VARIABLES`**（维护者 2026-12-22 裁定）：当前 `precheck::show_precheck`（`router/precheck.rs:258`）仍将 `SHOW [GLOBAL|SESSION] VARIABLES` 留在 PoC（在 `fallback` 全量 integrationtest 中造成 17 条 `SET tidb_cost_model_version = 1; SHOW VARIABLES LIKE ...` 报 `1235`），而新栈已完整实现 `ShowExec::fetch_show_variables`（`crates/executor/src/show.rs:1554`）。S2 从 `show_precheck` 移除 `show.tp == T::Variables` 拦截，将 `SHOW [GLOBAL|SESSION] VARIABLES`（含 `LIKE`/`WHERE`）路由至新栈，直接消除该 17 条 `1235`；
   - **明确仍留 PoC 的 `SHOW` 边界**：仅非 `COUNT(*)` 的 `SHOW WARNINGS`/`SHOW ERRORS`（已在 `router/mod.rs:2045` 显式豁免于 `poc_unfit_error`，继续服务上一条语句诊断）与带参数的预处理 `SHOW`（`allow_params == true`）留在 PoC；
   - 至此，全部常规已支持语句（`SELECT`、除上述两项外的 `SHOW` [含 `SHOW VARIABLES`]、`ADMIN SHOW`、`EXPLAIN`、`BEGIN`/`COMMIT`/`ROLLBACK`、`USE`、`PREPARE`/`EXECUTE`/`DEALLOCATE`、`CREATE|DROP|SET BINDING`、`KILL`、`SET`、`SHOW WARNINGS`）均在 **`Engine::New`** 上执行（或对 `SHOW WARNINGS` 豁免），**直接消费 `SessionVars` 中修改后的未同步系统变量值**（含会话 `SET`、集群 `mysql.global_variables` 非默认全局值、`SET x = DEFAULT`、`COM_RESET_CONNECTION`、`SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'` 与非原型 `SET NAMES` 字符集），行为与 Go v8.5.8 **100% 一致**。
2. **`--new-stack=strict` 模式（目标生产模式）**：
   - 无 PoC 回退路径；修改任意未同步系统变量后，新栈支持的语句按新值给出与 Go 相同结果，未移植特性直接返回其真实归属块的 `1235`；`poc_unfit_error` 不可达。
3. **`--new-stack=fallback` 模式（`poc-session` 退役前的过渡模式，Fail-Closed，绝不静默降级）**：
   - **默认变量时回退行为不变**：当会话不存在非默认未同步变量（且 `self.poc_unfit` 为空）时，`fallback` 照常将新栈未支持的语句回退至 PoC 执行（既有 300 条 PoC 命中的语句不受影响）；
   - **当会话持有 PoC 不适格变量且 `try_new` 已运行并返回真实 `Blocked(<owner>, <what>)`**（例如 `EXC.B`、`D09.17`、`D10.1`、`D12.6`、`D12.15` 等）：**禁止回退 PoC，直接返回 `try_new` 的真实 `Blocked(<owner>, <what>)` `1235` 错误**（精准归因真实未移植块，与 `strict` 一致，不再伪装为 `blocked("D06.5", ...)`）；
   - **当会话持有 PoC 不适格变量且语句在 `try_new` 前即被 precheck 拦截（`Reason::Ast`/`Reason::Kind`）或属于 PoC 拥有/双边预处理语句的 `COM_STMT_EXECUTE`**：**同样禁止在 PoC 上以过期/编译默认值静默执行**，返回与 `nothing_to_fall_back`（`router/mod.rs:812`）同型的普通 `SqlError::new(1235, ...)`，**精确消息文本**锁定为：
     ```
     This version of TiDB doesn't yet support 'this statement on the PoC while the session variable '<name>' has a value the PoC cannot honour'
     ```
     （保留 `"has a value the PoC cannot honour"` 供 census 与 comparator 识别，仅去除 `(blocked-by:D06.5)`，因该限制属于冻结的 legacy PoC 引擎而非 `D06.5`）；
   - **恢复行为与 Go/既有语义一致**：将变量改回编译默认（或 `SET x = DEFAULT` 回到默认全局值、`COM_RESET_CONNECTION` 清除会话覆盖）后，若不再存在非默认未同步变量，fallback 路径自动恢复可用；`SET` 本身与 `SHOW WARNINGS`/`SHOW ERRORS` 始终正常执行。
4. **`SysVarSync` 迁入 `tidb-domain` 后的全局/会话一致性**：
   - 集群 `mysql.global_variables` 修改未同步变量（例如 Go 节点执行 `SET GLOBAL tidb_cost_model_version = 1` 或 `SET GLOBAL tidb_max_chunk_size = 512`）后，`Domain` 的 `SysVarSync` 经 `/tidb/sysvars` watch / 30s 兜底刷新 `SysVarCache`，新会话通过 `Domain::get_session_cache` 立即继承新全局值并在新栈生效；`SET x = DEFAULT` 通过 `Domain::get_global_var` 读回同一集群全局值（与 Go `session.GetGlobalSystemVar` 字节级一致）。

---

### 8.5 `D06.5` 全量 363 函数最终收口账表（S2 配套 `tidb-rs-tracker` PR）

严格遵守 `CONSTITUTION.md §9.1(c)`：**凡默认只读 SQL 或只读节点控制面可达的函数绝不误标 `X`**，精确分流至所属只读块（总计 **`136 + 48 + 14 + 24 + 20 + 4 + 1 + 2 + 114 = 363`**，无一遗漏、无一重复）：

| 类别 | 函数数 | 归属目标 | 明细 |
|---|--:|---|---|
| 已在 `crates/domain` 带 `// go:` | **136** | 留 `D06.5`（已匹配） | `VS1-17` 16、`VS1-17b` 20、`VS2-06b` 8、`TOPN-SLOW-QUERY` 20、`infosync/info.go` 47、`domain_sysvars.go` 3（含 `getExternalTimestamp`）、`sysvar_cache.go` 2、`domain.go` 其余 20 |
| 已在 `crates/domain` 带 `// go-exception:` | **48** | 留 `D06.5`（已豁免） | `domain.go` 5、`infosync/info.go` 43（`DEF.MPP` 17 + `X` 26；`info.go:GetAllLabelRules` 注释同步指向内联实现） |
| **S1 新移植**（迁出 `poc-domain`） | **14** | 留 `D06.5`（匹配） | `PrivilegeSync` 5（`LoadPrivilegeLoop`, `PrivilegeHandle`, `batchReadMoreData`, `decodePrivilegeEvent`, `privReloadEvent`）+ `ServerIdLease` 9（`NextConnID`, `ReleaseConnID`, `acquireServerID`, `proposeServerID`, `refreshServerIDTTL`, `releaseServerID`, `retrieveServerIDSession`, `serverIDKeeper`, `initByLDFlagsForGlobalKill`） |
| **S2 新移植 + 既有实现补标** | **24** | 留 `D06.5`（匹配） | 新移植 19（`domain_sysvars.go` 6、`SysProcesses` 4、看门狗句柄 4、客户端访问器 4 [含 `GetEtcdClient`]、`GetDomain` 1）+ 既有实现补标 5（`domain.rs` 已有 `D13.2` 绑定循环 3 处、`crates/server/src/tls.rs:544` `Domain.LoadSigningCertLoop` 1 处、`crates/executor/src/infoschema_reader.rs:2511` `PDLabelManager.GetAllLabelRules` 1 处） |
| 重标至 **`D12.15`**（只读 PD 查询） | **20** | `func_blocks.tsv → D12.15` | 供 `SHOW AFFINITY`/`SHOW PLACEMENT`/`SHOW TABLE REGIONS`/`SHOW DISTRIBUTIONS` 使用的纯读 PD 函数：`affinity/{interface,manager}` 读路径 13 个、`infosync/label_manager.go` `PDLabelManager.GetLabelRules` 1 个、`infosync/placement_manager.go` `PDPlacementManager.{GetAllRuleBundles,GetRuleBundle}` 2 个、`infosync/region.go` `{GetRegionDistributionByKeyRange,GetReplicationState,GetSchedulerConfig,PlacementScheduleState.String}` 4 个 |
| 重标至 **`D15.2`**（资源控制） | **4** | `func_blocks.tsv → D15.2` | `Domain.{RunawayManager, ResourceGroupsController, SetResourceGroupsController}` + `runaway.go:Domain.initResourceGroupsController` |
| 重标至 **`DEF.MPP`** | **1** | `func_blocks.tsv → DEF.MPP` | `Domain.WatchTiFlashComputeNodeChange` |
| 重标至 **`DEF`**（`N11 D10`） | **2** | `func_blocks.tsv → DEF` | `Domain.{closestReplicaReadCheckLoop, checkReplicaRead}`（`closest-adaptive` 副本读暂缓；2026-12-27 已移植，#1642） |
| 重标至 **`X`**（写路径/DDL/Owner/Mock/Test） | **114** | `func_blocks.tsv → X` | `domain.go` 53（DDL 4、DistTask 2、Stats 写/Owner/AutoAnalyze 17、PlanReplayer/Extract/HistoricalStats/DumpGC 13、Privilege 写通知 3、TTL 2、SysSessionPool 1、Telemetry/AutoID/GlobalConfig/LogBackup/sysFacHack/Mock/Test/init 11；不含已转入 S2 补标的 `LoadSigningCertLoop`）、`domain_sysvars.go:setExternalTimestamp` 1、`globalconfigsync` 3、`ru_stats.go` 12、`metrics/metrics.go` 2、`test_helper.go` 5、`affinity` 写/Mock 12、`infosync/{label,placement,region,resource_manager_client,schedule_manager}` 写/Mock 26 |
| **合计** | **363** | — | S2 完成后 `D06.5` 保留 **`222`** 函数（**`174` `go:` + `48` `go-exception:` = `100%`**），`0` 缺失，`0` 未标，`0` `D06.5` 桩 |

---

### 8.6 验收标准（S1 / S2）

1. **S1 验收**：
   - `cargo test --locked -p tidb-domain -p poc-session -p tidb-server-bin` 全绿（含迁入的 `privilege`、`sysvar_sync`、`server_id`、`min_start_ts` 全部原单测与集成测试）；
   - `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17b crates/domain/src/*.rs` 输出 **`matched 20/20, missing 0, extra 0, duplicated 0`** 且 **0 unannotated error**；
   - `tidb-server-bin` CLI 移除 `--schema-sync-engine=poc`，仅走 `tidb_domain::Domain` 唯一控制面循环；`check_layers.py`（`tidb-domain` 零 legacy 依赖）及全部 8 项 `scripts/check_*.py` 全绿；
   - `tidb-rs-tracker/data/block_parts.tsv` 将 `VS1-17b` 标 `done`。
2. **S2 验收**：
   - `crates/poc/domain` 目录及 workspace / `layers.toml` 中 `poc-domain` 条目完全删除；`cargo check --workspace --all-targets --locked`、`scripts/meta-mixed.sh`、`scripts/systable-mixed.sh` 均正常构建通过；
   - **未同步系统变量会话行为与 Go 一致性测试矩阵（必含）**：
     1. 会话执行 `SET tidb_max_chunk_size = 64`、`SET tidb_cost_model_version = 1`、`SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'`、`SET NAMES latin1`（及经 `SysVarSync` 注入集群非默认全局 `tidb_cost_model_version = 1`）后，在 `strict` 与 `fallback` 两种模式下验证 `SELECT`、`SHOW`（**特别包含 `SHOW [GLOBAL|SESSION] VARIABLES LIKE/WHERE ...`**）、`EXPLAIN`、`PREPARE`/`EXECUTE`、**`KILL [QUERY|CONNECTION]`** 均走 `Engine::New` 正确生效且输出与 Go 一致；
     2. 在 `fallback` 模式下设置上述未同步变量后，触发未移植特性（如 `EXC.B`、`D09.17`、`D10.1`、`D12.6`、`D12.15`）验证**绝不静默回退 PoC**，且返回真实归属块的 `1235`（不含 `D06.5`）；对 precheck 拦截或 PoC 预处理语句验证返回 §8.4.3 锁定的精确非 `D06.5` `1235` 消息并在 `SET x = DEFAULT` / `COM_RESET_CONNECTION` 恢复默认后自动解封；默认变量下验证 PoC fallback 仍正常运行；
     3. 验证 `Domain::change_schema_cache_size` 实时更新本地 `InfoCache` 容量且绝不写 TiKV meta；`SysProcesses`、`GetDomain`、看门狗与客户端访问器均有真实生产接线与单测；
   - **退役 `poc-domain` 后 PoC 过渡路径（`--new-stack=off` 与 `fallback`）不退化基线验收**：
     1. **周度 `ab` 套件**（`workload` 含 `--new-stack=off` 1,423 条 sysbench 及全部其余 workload 层 + `imported-fallback`）全跑通过，对照 `493e763e`（2026-12-21）基线零退化；
     2. **`scripts/integrationtest.sh -n fallback` 全量普查**（246 文件 / 49,875 条语句），对照 `main@c64c0d3e` 基线零退化（`new_stack_equal >= 15,482`；原 PoC 承接的 `kind/match` `300` 条中迁移到新栈的 `SHOW VARIABLES`/`KILL` 计入 `new_stack_equal`，合并 `equal_to_go` 不低于 `15,782`；`B rejected session statements <= 33`；`SHOW VARIABLES` 与 `KILL` 在非默认未同步变量下 `0` 条误拒 `1235`）；
     3. **DDL-during-fallback 专项验证**：验证 `poc_registry.rs` 订阅 `Domain` 重载回调后，在并发 DDL（`ADD/DROP COLUMN`、`ADD/DROP INDEX`、`TRUNCATE`）期间 `--new-stack=off` 与 `fallback` 路径的 PoC schema 视图与 `TxnMdlGuard` 均与 `Domain` 保持同步，无陈旧 schema 读或漏锁 MDL；
   - `scripts/check_stub_ratchet.py` 通过且全仓 `blocked-by:D06.5` 桩数 **`= 0`**；
   - `scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --blocks-done ../tidb-rs-tracker/data/blocks_done.tsv crates/domain/src/*.rs crates/server/src/tls.rs crates/executor/src/infoschema_reader.rs` 退出码 `0`（**`222/222`** 全匹配 + 豁免）；
   - 8 项 `scripts/check_*.py` + `scripts/prototype_not_supported.py --check` 全绿；`tidb-rs-tracker` 将 `D06.5-P3` 标 `done` 并将 `D06.5` 写入 `blocks_done.tsv` 关块。
3. **需要负责人决定的事项**：无（`#560` 门槛、只读围栏、`R9`/`R13`/`R35`、`D1`/`D4`/`D5`/`D6`/`D7` 均已在 §7.1 确认；Lucky 已实测确认 §8.4 不新增任何用户可见 `1235`；将 20 个只读 PD 函数转归 `D12.15`、4 个转归 `D15.2` 属于 §9.2 内部块归属整理，不改变任何用户可见语义）。
