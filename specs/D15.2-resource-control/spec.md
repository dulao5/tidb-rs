# D15.2：资源控制（Resource Control / Runaway Queries）—— 规格说明

> **状态**：**修订草案（S0 Spec R2，已响应评审 B1/B2/B3/N1/N2 并补齐 D1-C 与新版 D2 A/B/C，待复审与 Owner 决策）**（2026-12-23）。
> **基线**：Go TiDB v8.5.8（`8b857efa2036`）、`dulao5/tidb-rs` `main`（`ffdc84b2`）、`dulao5/tidb-rs-tracker` `main`（`00f5026a`）、`dulao5/client-rust`（`7049ae14`）。
> **前置协同**：`D04.1`（权限检查与认证，`#1492`/`#1496`）完成后 `RESOURCE_GROUP_ADMIN` / `RESOURCE_GROUP_USER` 动态权限校验已完整就绪；承接 `specs/D15.2-resource-control/tasks.md` 中由 `D14.2` 移交的 3 个语句摘要 RU 统计函数（`StmtRUSummary.{Add,Merge}`、`avgSumFloat`）。

---

## 1. 目标与背景

在共享 TiKV/PD 集群中，资源控制（Resource Control）为只读 SQL 节点提供四个用户可见能力：

1. **会话与语句级资源组绑定**：支持 `SET RESOURCE GROUP <name>` 与 `/*+ RESOURCE_GROUP(<name>) */` 优化器提示（消除当前 `crates/planner/src/optimize.rs::optimize_stmt_on_success` 的唯一 `D15.2` 边界 stub），按 `tidb_enable_resource_control` / `tidb_resource_control_strict_mode` 全局系统变量和 `RESOURCE_GROUP_ADMIN` / `RESOURCE_GROUP_USER` 动态权限生效，并将有效资源组名透传至 TiKV `ResourceControlContext.resource_group_name`、`CURRENT_RESOURCE_GROUP()`、慢查询日志与语句摘要。
2. **Runaway 查询识别与治理（`pkg/resourcegroup/runaway/`）**：同步集群 `mysql.tidb_runaway_watch` / `mysql.tidb_runaway_watch_done` 观察名单并结合 `ResourceGroupInfo.RunawaySettings`，在语句执行前（`BeforeExecutor`）、Coprocessor 请求发送前（`BeforeCopRequest`）及返回后（`CheckThresholds` / `CheckRuleKillAction`）执行 `KILL`（`8253`/`8254`）、`COOLDOWN`（`override_priority = 1`）、`SWITCH_GROUP` 与 `DRYRUN`，并将 `INFORMATION_SCHEMA.RUNAWAY_WATCHES` 切换为读取 `RunawayManager` 内存列表。
3. **RU 统计与语句摘要收尾**：完成 `D14.2` 移交的 `StmtRUSummary.{Add,Merge}` 与 `avgSumFloat` 移植；是否在本块内移植 PD 控制器侧 RU 计算器、PD 系数加载与客户端组优先级覆盖（或全量令牌桶限速），由 **Owner 决策 D2** 确定。
4. **Runaway 审计与观察表写入策略**：只读节点是否追加写 `mysql.tidb_runaway_queries`、保持零 KV 写入或全量持久化三张系统表，由 **Owner 决策 D1** 确定。

---

## 2. 现状盘点（源码核验）

### 2.1 `tidb-rs` 已具备的基础设施

| 能力 | 现有实现位置 | 现状 |
|---|---|---|
| `ResourceGroupInfo` 元数据加载与展示 | `crates/domain/src/domain.rs:1851`、`crates/infoschema/`、`crates/executor/src/infoschema_reader.rs`、`crates/executor/src/show.rs:2803` | 已从 TiKV meta 加载全量 `ResourceGroupInfo`（含 `ru_per_sec`、`priority`、`burstable`、`runaway`、`background`），`INFORMATION_SCHEMA.RESOURCE_GROUPS` 与 `SHOW CREATE RESOURCE GROUP` 已可用。 |
| `mysql.tidb_runaway_watch` 解码 | `crates/domain/src/runaway_watches.rs`、`crates/executor/src/infoschema_reader.rs:3497` | 已有 `RawRunawayWatch`、`RunawayWatchRow`、`decode_runaway_watch_row`、`MAX_WATCH_LIST_CAP = 10_000` 及 R97 结构化 `(resource_group_name, watch_text)` 去重；当前 `INFORMATION_SCHEMA.RUNAWAY_WATCHES` 直接扫描 KV 表（S2 须切换为读取 `RunawayManager` 内存列表，见 §5.4.5）。 |
| 会话 / 语句状态与透传 | `crates/sessionctx/src/variable/session_fields.rs:825`、`crates/executor/src/select.rs:811`、`crates/executor/src/builder.rs:3548`、`crates/store/src/driver/tikv.rs:583,993,1296` | `SessionVars.resource_group_name`、`StmtCtx.resource_group_name`、`CURRENT_RESOURCE_GROUP()`、慢查询 `Resource_group`、`SESSION_STATES` 与 TiKV `Context.resource_control_context.resource_group_name` 均已打通；用户登录时若 `EnableResourceControl` 开启已读取 `mysql.user` 的默认资源组（`crates/poc/session/src/server_driver.rs:1993`）。 |
| `RESOURCE_GROUP(...)` hint 解析 | `crates/planner/src/hint/hint.rs:533-540` | 已解析并写入 `StmtHints.{has_resource_group, resource_group}`（含重复定义告警），但在 `crates/planner/src/optimize.rs:438-445` 命中 `blocked("D15.2", "the RESOURCE_GROUP hint")` 边界 stub。 |
| `RUDetails` 与 `stmtsummary/v2` 字段 | `crates/execdetails/src/clientgo.rs:689`、`crates/observe/src/stmtsummary/v2/record.rs:23-45` | `RUDetails` 结构体与 `stmtsummary/v2` 的 `StmtRuSummary` 序列化列已就绪；`stmtsummary/v1`（`statement_summary.rs` / `evicted.rs:462` / `reader.rs:415`）及慢查询 `adapter_slow_log.rs:406` 仍停留在 `N10` 边界。 |
| 全局系统变量定义 | `crates/sessionctx/src/variable/tidb_vars.rs:388-390`、`sysvar_data.rs:884-888`、`crates/domain/src/sysvar_sync.rs:383-437` | `EnableResourceControl`（当前静态默认 `false`，与 Go v8.5.8 默认 `ON` 不一致，且尚未接入 `SysVarSync` 集群同步）与 `EnableResourceControlStrictMode`（默认 `true`，同样尚未接入 `SysVarSync`）原子开关已定义。 |

### 2.2 `dulao5/client-rust`（`7049ae14`）现状

- **已有**：
  - `src/generated/resource_manager.rs` 已生成完整 `ResourceManagerClient`（`ListResourceGroups`、`GetResourceGroup`、`AcquireTokenBuckets` 等）及 `Consumption` / `RunawaySettings` proto 类型。
  - `src/generated/kvrpcpb.rs:1292-1345` 已生成 `ResourceControlContext.{resource_group_name, penalty, override_priority}`。
  - `src/pd/cluster.rs:205` 已挂载 `resource_manager_client` 并封装 `list_resource_groups`。
  - `src/transaction/transaction.rs:1565,2118` 已透传 `resource_group_name` 到 `Context.resource_control_context`；`src/util/exec_details.rs:217` 已有 `extract_exec_details_v2`。
- **缺失**：
  - `TransactionOptions` / `Snapshot` / `Coprocessor` 请求尚未透传 `override_priority: u64`（`COOLDOWN` 设 `1` 与组优先级覆盖必需）与 `penalty: Option<Consumption>`。
  - 尚未封装 PD RU 系数加载与监听热更新（PD etcd `resource_group/controller`，默认值兜底）、`KVCalculator`（`OnRequestWait` / `OnResponseWait` 计算 `RRU` 并更新 `RUDetails`）以及客户端侧组优先级覆盖（`OverridePriority = group.priority`）。
  - 尚未封装 PD `AcquireTokenBuckets` 双向流令牌桶限速与等待队列（最长 30s）及跨节点 `penalty` 上报。

### 2.3 当前缺失的用户可见能力

1. `SET RESOURCE GROUP <name>`：`crates/parser/grammar/tidb_typed.y:3584` 仍为占位符 `ph("SetStmt#9", ...)`，`SimpleExec.executeSetResourceGroupName` 误标在 `X`。
2. `/*+ RESOURCE_GROUP(<name>) */`：在 `optimize_stmt_on_success` 返回 `1235`（`blocked-by:D15.2`）。
3. `tidb_enable_resource_control` / `tidb_resource_control_strict_mode` 未接入 `SysVarSync` 集群同步（Go v8.5.8 默认 `ON`；当前 `EnableResourceControl` 静态初始化为 `false`，导致登录默认资源组和严格模式检查行为与 Go 集群脱节）。
4. `RunawayManager` 与 `Checker` 未实现：集群配置的 runaway 阈值与 `mysql.tidb_runaway_watch` 隔离名单在 `tidb-rs` 上完全不生效。
5. `StmtRUSummary.{Add,Merge}` / `avgSumFloat` 与 `RUDetails` 统计未接入语句摘要与慢查询日志。

---

## 3. 函数全量盘点与重分类（`func_blocks.tsv`）

当前 `data/func_blocks.tsv` 中 `D15.2` 共 **163 个** Go 函数，经逐文件核验，建议如下调整：

### 3.1 重分类 `D15.2 -> X`（83 个函数：`pkg/resourcemanager/*`）

`pkg/resourcemanager/`（11 个文件，83 个函数）是 Go 侧 goroutine 协程池（`workerpool` / `spool` / `poolmanager`）与 Go 运行时 `GOMAXPROCS` 调度器（`cpu_scheduler`）。经全库调用核验：
- **读侧 SQL 消费者**：`ADMIN CHECK TABLE` 在默认 `tidb_enable_fast_table_check = ON` 下走 `FastCheckTableExec`（`pkg/executor/check_table_index.go:32-33,302-305,327,353`，归属 **`D12.14`**），使用 `workerpool.NewWorkerPool("checkIndex", poolutil.CheckTable, 3, ...)` 与 `workerpool.NewContext`；此外 `cmd/tidb-server/main.go:322,331` 启停全局 `InstanceResourceManager`。
- **其余调用方**：`pkg/disttask` / `importinto`、DDL backfilling 与 `lightning`，均为写路径。

这 83 个函数仍建议重分类为 **`D15.2 -> X`**，**重分类理由**：Go goroutine 协程池与运行时调度器，在 Rust 中由 Tokio 原生替代；若后续移植 **`D12.14`** 的 `FastCheckTableExec`（`ADMIN CHECK TABLE`），需在 Rust 侧基于 Tokio 原生实现并发度 3 的 worker pool，并保持 Go `workerpool` 的语义（单任务 panic 恢复 + 首错即取消）。此依赖同步记录在 `specs/D15.2-resource-control/tasks.md` 供 `D12.14` 承接。

| Go 文件 | 函数数 | 归类理由 |
|---|---:|---|
| `pkg/resourcemanager/pool/basepool.go` | 6 | Go goroutine 协程池抽象，由 Tokio 原生替代 |
| `pkg/resourcemanager/pool/spool/option.go` | 3 | Go 协程池配置，由 Tokio 原生替代 |
| `pkg/resourcemanager/pool/spool/spool.go` | 12 | Go 协程池实现，由 Tokio 原生替代 |
| `pkg/resourcemanager/pool/workerpool/workerpool.go` | 20 | Go 工作池实现（读侧消费者为 `D12.14` `FastCheckTableExec`，需保留并发 3 / panic 恢复 / 首错即取消语义），由 Tokio 原生替代 |
| `pkg/resourcemanager/poolmanager/task_manager.go` | 13 | Go 协程池任务管理器，由 Tokio 原生替代 |
| `pkg/resourcemanager/poolmanager/task_manager_iterator.go` | 5 | 任务迭代器，由 Tokio 原生替代 |
| `pkg/resourcemanager/poolmanager/task_manager_scheduler.go` | 2 | 任务调度器，由 Tokio 原生替代 |
| `pkg/resourcemanager/rm.go` | 8 | Go 协程池资源管理器入口，由 Tokio 原生替代 |
| `pkg/resourcemanager/schedule.go` | 3 | Go 协程池调度循环，由 Tokio 原生替代 |
| `pkg/resourcemanager/scheduler/cpu_scheduler.go` | 2 | Go `GOMAXPROCS` 调度器，由 OS/Tokio 调度替代 |
| `pkg/resourcemanager/util/shard_pool_map.go` | 9 | Go 协程池分片表，由 Tokio 原生替代 |
| **合计** | **83** | **全部 `D15.2 -> X`** |

### 3.2 重分类 `X -> D15.2`（1 个函数）

| Go 文件 | 函数 | 归类理由 |
|---|---|---|
| `pkg/executor/simple.go` | `SimpleExec.executeSetResourceGroupName`（L3176） | 纯会话级只读操作（校验 `InfoSchema.ResourceGroupByName` + 更新 `SessionVars.resource_group_name`，无任何 KV 写入），属读路径用户可见资源控制语句。 |

### 3.3 调整后 `D15.2` 活跃函数分布（81 个函数，待 D1 裁决写表函数归属）

| 模块 / Go 文件 | 函数数 | 说明 |
|---|---:|---|
| `pkg/executor/simple.go` | 1 | `SimpleExec.executeSetResourceGroupName`（`X -> D15.2`） |
| `pkg/util/stmtsummary/statement_summary.go` | 3 | `StmtRUSummary.Add`、`StmtRUSummary.Merge`、`avgSumFloat`（`D14.2` 移交项） |
| `pkg/domain/domain.go` | 3 | `Domain.{RunawayManager, ResourceGroupsController, SetResourceGroupsController}` |
| `pkg/domain/runaway.go` | 1 | `Domain.initResourceGroupsController` |
| `pkg/resourcegroup/runaway/checker.go` | 18 | Runaway 阈值判定、watch 匹配、Cop 前后钩子与动作执行（全只读/内存 + RPC 头） |
| `pkg/resourcegroup/runaway/syncer.go` | 13 | `mysql.tidb_runaway_watch` / `tidb_runaway_watch_done` 增量读取同步（纯只读） |
| `pkg/resourcegroup/runaway/manager.go` | 21 | 内存 TTL `watchList`（上限 10,000）、`activeGroup` 无锁计数、`RunawayWatchSyncLoop`、`UpdateNewAndDoneWatch`、`examineWatchList`、`AddWatch`/`removeWatch`；其中 `RunawayRecordFlushLoop` 及 3 个 flush channel 依赖 **决策 D1** |
| `pkg/resourcegroup/runaway/flusher.go` | 5 | `batchFlusher` 批量刷表（写 `mysql.tidb_runaway_*`，依赖 **决策 D1**） |
| `pkg/resourcegroup/runaway/record.go` | 16 | **4 个**读侧 `QuarantineRecord` 辅助（`GetActionString` / `GetExceedCause` / `getRecordKey` / `getSwitchGroupName`）+ **1 个**读侧同步器辅助（`ExecRCRestrictedSQL`，L383，由直接 tablecodec 扫描替代，归 `X`）+ **11 个**写侧 SQL / DDL / GC 函数（`AddRunawayWatch`、`RemoveRunawayWatch`、`deleteExpiredRows`、`genDeletionStmt`、`genInsertionDoneStmt`、`genInsertionStmt`、`genBatchDeleteWatchByIDStmt`、`genBatchInsertWatchStmt`、`genRunawayQueriesStmt`、`handleRunawayWatchDone`、`writeInsert`，依赖 **决策 D1**） |
| **合计** | **81** | 写侧函数按 **决策 D1** 分类：<br>• **D1-A（推荐）**：`flusher.go` 5 + `record.go` 12（11 写侧 + 1 读表辅助 `ExecRCRestrictedSQL`）+ `manager.go` flush 相关 4 归 `X`，读侧核心 **60 个** 全部收敛。<br>• **D1-C**：保留 `flusher.go`（5）+ `RunawayRecordFlushLoop`/`runawayRecordChan` + `genRunawayQueriesStmt`/`writeInsert`（写 `tidb_runaway_queries`）收敛；`watch`/`watch_done` 写表、手动 DDL、7 天 GC（`record.go` 9 个写表 + `ExecRCRestrictedSQL` 1 个读表辅助 + `manager.go` 2 个 watch flush channel）归 `X`。<br>• **D1-B**：仅手动 DDL（`AddRunawayWatch`、`RemoveRunawayWatch`）与 `ExecRCRestrictedSQL` 归 `X`，其余 78 个全部收敛。 |

> **边界 stub 盘点**：全库仅 1 个 `D15.2` stub —— `crates/planner/src/optimize.rs::optimize_stmt_on_success`（`RESOURCE_GROUP` hint），将在 Slice S1 彻底清除；另 `observe` / `store` / `executor` 中遗留的 `N10` 边界（`stmtsummary/reader.rs`、`adapter_slow_log.rs`、`distsql/request_builder.rs`）随 S1/S2 一并按 D2 决议清理。

---

## 4. 待 Owner 拍板的两个决策点（D1 / D2）

### 决策 D1：只读节点上 `mysql.tidb_runaway_queries` / `tidb_runaway_watch` / `tidb_runaway_watch_done` 的写入策略

**背景**：
- 在 Go TiDB v8.5.8 中，Runaway 查询的**检测与拦截**（`BeforeExecutor`、`BeforeCopRequest`、`CheckThresholds`、`KILL` / `COOLDOWN` / `SWITCH_GROUP` / `DRYRUN`）完全是内存计算 + TiKV RPC 头修改，不写任何系统表。
- Go 在检测到 runaway 查询后会异步执行三类系统表写操作：
  1. 每 30s 批量 `INSERT INTO mysql.tidb_runaway_queries` 记录历史，并每 24h `DELETE` 7 天前过期行；
  2. 当资源组配置了 `WATCH` 策略时，每秒批量 `INSERT INTO mysql.tidb_runaway_watch` 将命中查询加入集群自动隔离名单；
  3. 当 watch 记录过期淘汰时，事务性 `INSERT INTO mysql.tidb_runaway_watch_done` + `DELETE FROM mysql.tidb_runaway_watch`。
- 手动 DDL `QUERY WATCH ADD ...` / `QUERY WATCH REMOVE ...`（`AddRunawayWatch` / `RemoveRunawayWatch`）属于显式写路径 DDL，无论选哪个方案均保持只读围栏（`X`）。

| 选项 | 方案说明 | 优点 | 缺点 / 代价 |
|---|---|---|---|
| **D1-A（推荐）** | **严格只读，零系统表写入**：仅 1s 只读增量同步 `mysql.tidb_runaway_watch` / `tidb_runaway_watch_done`；检测与动作（`KILL`/`COOLDOWN`/`SWITCH_GROUP`/`DRYRUN`）、Prometheus 指标、告警日志与 Go 一致；自动 `WATCH` 仅写本节点内存 TTL；写表/GC 函数全部归 `X` 并写入 `docs/compatibility.md`。 | 恪守只读节点零 KV 写入不变量；无自增 `_tidb_rowid` 分配、二级索引写入、后台写事务或表 schema 演进耦合，实现最简且零写冲突风险。 | 1. 仅在 `tidb-rs` 节点触发的 runaway 查询不写入 `mysql.tidb_runaway_queries`（仅见于本节点日志与 Prometheus）；<br>2. 本节点自动发现的 `WATCH` 记录仅出现在该 `tidb-rs` 节点的 `INFORMATION_SCHEMA.RUNAWAY_WATCHES` 且 `ID` 恒为 `0`，Go 节点看不到。 |
| **D1-C** | **只追加写 `mysql.tidb_runaway_queries`，其余保持只读**：`tidb-rs` 通过 30s 批量刷盘追加写 `mysql.tidb_runaway_queries`，让 DBA 能统一查到 `tidb-rs` 触发的 runaway 历史；`mysql.tidb_runaway_watch` / `tidb_runaway_watch_done` 仍保持 1s 只读增量同步；自动 `WATCH` 隔离仅写入本节点内存 TTL 缓存；7 天历史 GC 与 watch 过期清理留给集群内 Go TiDB 节点。 | DBA 在混合集群中可直接通过 `mysql.tidb_runaway_queries` 看到所有节点的 runaway 审计历史；不写 `watch`/`watch_done` 也无 GC 删表逻辑。 | 1. **实际写入代价并不轻**：`mysql.tidb_runaway_queries` 无显式主键，且有**两个二级索引（其中一个是前缀索引）**——每写一行须从表自增 ID 元数据键与 Go 节点协同分配隐式 `_tidb_rowid`，同时写 1 个记录键 + 2 个二级索引键（含前缀截断编码），且每批 flush 须像 Go 一样按记录去重合并并累计 `repeats`；<br>2. 打破只读节点零 KV 写入原则，依赖 `tidb_runaway_queries` schema 校验与共享自增 ID 事务；<br>3. 因 `INFORMATION_SCHEMA.RUNAWAY_WATCHES` 在 S2 改为读内存列表（对齐 Go），本节点自动发现的 `WATCH` 记录仅出现在该 `tidb-rs` 节点且 `ID` 恒为 `0`，Go 节点看不到；<br>4. 若集群中完全没有 Go TiDB 节点，需外部/后续处理 7 天过期清理。 |
| **D1-B** | **三张系统表全量 direct-KV 持久化**：为 `mysql.tidb_runaway_queries` / `tidb_runaway_watch` / `tidb_runaway_watch_done` 全部实现 direct-KV 写引擎与后台 flush/GC 循环（`QUERY WATCH ADD/REMOVE` DDL 仍保持 `X`）。 | 混合集群中历史表与自动 `WATCH` 100% 跨节点一致。 | 除 D1-C 全部代价外，还需为三表实现自增 ID 分配、并发去重、事务性 watch->done 搬迁与并发 GC 协调，工程与运维复杂度最高。 |

---

### 决策 D2：`client-rust` PD 资源组控制器（RU 计算、PD 系数加载、优先级覆盖与令牌桶流控）的交付边界

**背景（源码核验）**：
- 在 Go TiDB v8.5.8 中，`RUDetails`（`RRU` / `WRU` / `RUWaitDuration`）、客户端组优先级覆盖与 `penalty` **完全由 PD 资源组控制器拦截器产出**（`client-go/internal/client/client_interceptor.go:46-85` 的 `OnRequestWait` / `OnResponseWait` -> `ruDetails.Update(...)`，在 `pkg/domain/runaway.go:50` 通过 `tikv.SetResourceControlInterceptor(control)` 挂载）。若未安装该拦截器，语句的 `RUDetails` 恒为 0。
- **RU 系数并非硬编码常量**：控制器启动时从 PD 加载集群级 RU 配置（`pd/client/resource_group/controller/controller.go:205` `loadServerConfig` 读取配置键 `resource_group/controller`，并监听该键变更以热更新），仅当 PD 未存储配置时才回退至 `DefaultConfig()`：
  - `ReadBaseCost = 1/8 = 0.125`
  - `ReadPerBatchBaseCost = 1/2 = 0.5`（乘以 `defaultAvgBatchProportion = 0.7`，单次读 RPC 基础成本 `0.125 + 0.5 * 0.7 = 0.475`）
  - `ReadCostPerByte = 1 / (64 * 1024)`（1 RU = 64 KiB 读字节，优先取 `ScanDetailV2.processed_versions_size`，缺失时回退响应字节数）
  - `CPUMsCost = 1/3`（1 RU = 3 ms KV CPU，取 `TimeDetailV2.process_wall_time_ns` 或 `TimeDetail.process_wall_time_ms`）
- 同一拦截器在请求未显式指定 `override_priority`（为 `0`）时，会将当前资源组的 `priority` 填入 `ResourceControlContext.override_priority`（避免 TiKV 侧额外查表开销），并上报 `penalty`。

因此，要让语句摘要、慢查询日志与 Runaway `RU` 阈值与 Go 一致，**至少**需要移植：① `KVCalculator` 精确公式、② 从 PD 加载 RU 系数（默认兜底）、③ 客户端侧组优先级覆盖（含 `COOLDOWN` 覆盖为 `1`）；仅有 **PD `AcquireTokenBuckets` 双向流令牌桶等待与 `penalty` 上报** 可以独立推迟。

| 选项 | 方案说明 | 优点 | 缺点 / 代价 |
|---|---|---|---|
| **D2-A（推荐）** | **本块移植 RU 计算器 + PD 系数加载（含热更新）+ 客户端组优先级覆盖，仅推迟令牌桶限速**：在 `client-rust` / `tidb-rs` 实现 PD `resource_group/controller` 系数加载与监听热更新（默认兜底）、`KVCalculator` 读侧 RRU 精确计算（写入 `RUDetails`、语句摘要、慢查询与 Runaway `RequestUnit` 阈值）以及 `ResourceControlContext.override_priority`（常规填组优先级、`COOLDOWN` 填 `1`）；仅推迟 `AcquireTokenBuckets` 双向流令牌桶等待与 `penalty` 上报（`RU_WAIT_DURATION` / `AVG_QUEUED_RC_TIME` / `MAX_QUEUED_RC_TIME` 恒为 0，在 `docs/compatibility.md` 记录并单开追踪 issue）。 | 语句摘要 RU 列、慢查询 `Request_unit_read`、`EXPLAIN ANALYZE` RU 统计、Runaway `RU` 阈值及 TiKV 优先级下推全部与 Go v8.5.8 精确一致；同时避开高复杂度的异步令牌桶流控状态机，交付风险可控。 | 客户端侧不在发往 TiKV 前主动 sleep 限速（超额突发流量依赖 TiKV 侧调度与 Runaway 阈值保护）；`RU_WAIT_DURATION` 与 `penalty` 暂为 0。 |
| **D2-B** | **全部推迟控制器/计算器，RU 列保持为 0**：仅在 `client-rust` 透传 `COOLDOWN` 的 `override_priority = 1`；常规请求发送 `override_priority = 0`（由 TiKV 侧自行解析组优先级，需记入 `docs/compatibility.md`）；语句摘要/慢查询 RU 列保持为 0（解除或保留 `N10` 边界），Runaway `RU` 阈值不生效（仅 `EXEC_ELAPSED` 与 `PROCESSED_KEYS` 生效）。 | 改动最小、周期最短。 | 慢查询与语句摘要 RU 列恒为 0，且集群配置的 Runaway `RU` 阈值在 `tidb-rs` 上无法触发。 |
| **D2-C** | **本块全量交付（含 PD `AcquireTokenBuckets` 双向流令牌桶限速与 `penalty` 上报）**：在 `D2-A` 基础上同步在 `client-rust` 完成 `AcquireTokenBuckets` 流控控制器、本地令牌桶等待（最长 30s）与 `penalty` 上报并接入 `Domain.initResourceGroupsController` 后关块。 | 单块端到端 100% 完整，无客户端限速缺口。 | `D15.2` 周期明显拉长（需跨仓设计与压测异步 gRPC 双向流状态机）。 |

---

## 5. 详细技术设计与关键语义对齐

### 5.1 全局系统变量同步（`tidb_enable_resource_control` / `tidb_resource_control_strict_mode`）

- Go TiDB v8.5.8 默认值：
  - `tidb_enable_resource_control` = `ON`（`pkg/sessionctx/variable/sysvar.go:3112`）
  - `tidb_resource_control_strict_mode` = `ON`（`pkg/sessionctx/variable/sysvar.go:3122`）
- 当前 `crates/sessionctx/src/variable/tidb_vars.rs:388` 将 `EnableResourceControl` 初始化为 `false`，且两个变量均未在 `crates/domain/src/sysvar_sync.rs` 中纳入集群同步。
- **S1 修复**：
  1. 将 `EnableResourceControl` 默认值对齐 Go 为 `true`（`ON`）；
  2. 在 `SysVarSync`（`crates/domain/src/sysvar_sync.rs`，etcd `/tidb/sysvars` + `mysql.global_variables` 30s 定期回退）每次 rebuild 后同步 `tidb_enable_resource_control` 与 `tidb_resource_control_strict_mode` 至 `EnableResourceControl` 与 `EnableResourceControlStrictMode` 原子开关，确保登录绑定用户默认资源组、`SET RESOURCE GROUP`、`RESOURCE_GROUP(...)` hint 与集群全局配置实时一致。

### 5.2 `SET RESOURCE GROUP <name>` 与 `/*+ RESOURCE_GROUP(<name>) */`

1. **AST 与语法（`crates/parser`）**：
   - 将 `SetResourceGroupStmt` 提升为正式类型化 AST 节点（`pub struct SetResourceGroupStmt { pub name: CIStr }`，`Stmt::SetResourceGroup(Box<SetResourceGroupStmt>)`），替换 `crates/parser/grammar/tidb_typed.y:3584` 占位符，并补齐 `SetResourceGroupStmt::restore`（`SET RESOURCE GROUP <name>`，对齐 `pkg/parser/ast/misc.go:4158`）。
2. **`PlanBuilder.buildSimple` 权限校验（`pkg/planner/core/planbuilder.go:3988-3993`）**：
   - 当 `EnableResourceControlStrictMode.load()` 为 `true` 时，追加动态权限 `VisitInfo`：`["RESOURCE_GROUP_ADMIN", "RESOURCE_GROUP_USER"]`（`with_grant = false`，拒绝报错 `ErrSpecificAccessDenied("SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER")`，错误码 `1227`）。
   - 注意：`SET RESOURCE GROUP` 在 Go 中不受 `tidb_enable_resource_control = OFF` 阻止（只要组存在且有权限即可切换 `SessionVars.resource_group_name`）；且 `ast.IsReadOnly` 为 `false`、`allowInReadOnlyMode` 未放行（在 `tidb_restricted_read_only = ON` 下与 `SET ROLE` 相同返回 `1836`，除非持有 `RESTRICTED_REPLICA_WRITER_ADMIN`）。
3. **`SimpleExec.executeSetResourceGroupName`（`pkg/executor/simple.go:3176-3188`）**：
   - 若 `s.name.l != ""`：检查 `is.resource_group_by_name(&s.name)`；不存在返回 `ErrResourceGroupNotExists`（`8249`，`Unknown resource group '<name>'`）；存在则设 `name = s.name.l`（小写规范名）。
   - 若 `s.name.l == ""`：设 `name = "default"`。
   - 调用 `vars.set_resource_group_name(&name)`；在 `poc-session` 路由接入（并回同步 PoC 会话的 `resource_group_name`）且支持 `PREPARE`/`EXECUTE`。
4. **`/*+ RESOURCE_GROUP(<name>) */` 优化器提示（`pkg/planner/optimize.go:162-191`、`pkg/session/session.go:2115-2124`）**：
   - 移除 `crates/planner/src/optimize.rs::optimize_stmt_on_success` 的 `blocked("D15.2", ...)` 边界 stub。
   - 当 `stmt_hints.has_resource_group` 为 `true`：
     - 若 `!EnableResourceControl.load()`：追加告警 `ErrResourceGroupSupportDisabled`（`8250`），不修改 `stmt_ctx.resource_group_name`。
     - 若 `EnableResourceControl.load()`：
       - 若 `EnableResourceControlStrictMode.load()` 且绑定了 `PrivilegeManager`，校验 `RESOURCE_GROUP_ADMIN` 或 `RESOURCE_GROUP_USER`（考虑 `active_roles`）；无权限则追加告警 `ErrSpecificAccessDenied("SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER")`（不报错中断，匹配 Go `AppendWarning`）。
       - 有权限则在 `optimize` 尾声写入 `stmt_ctx.resource_group_name = stmt_hints.resource_group` 并同步当前活跃事务/快照的资源组；随后在编译完成阶段校验 `is.resource_group_by_name(stmt_ctx.resource_group_name)`（对齐 `pkg/session/session.go:2115-2124`），若目标资源组不存在则仅打 warn 日志并回退 `stmt_ctx.resource_group_name`（及活跃事务资源组）到 `sess_vars.resource_group_name`（不追加 SQL warning，不报错）。
       - 同步核对 `CURRENT_RESOURCE_GROUP()` 求值逻辑（对齐 `pkg/expression/builtin_info.go:335-341` `getHintResourceGroupName`：常量折叠阶段若 `HasResourceGroup` 为真须考虑 hint 值）。

### 5.3 `StmtRUSummary`、PD 系数加载与读路径 `RUDetails` 计算

1. **`StmtRUSummary`（`D14.2` 移交项，无条件在 S1 交付）**：
   - 按 `pkg/util/stmtsummary/statement_summary.go:999-1058` 在 `crates/observe/src/stmtsummary/` 补齐 `avgSumFloat`、`StmtRUSummary.Add`、`StmtRUSummary.Merge`（同时清理 `tidb-rs-tracker/govec/domains/explain_stmtsummary.go` 中 3 条 `"owned by D15.2"` 豁免并勾选 `specs/D15.2-resource-control/tasks.md`）。
2. **RU 系数加载与 `KVCalculator`（按 D2 决议落地，D2-A 推荐）**：
   - **PD 系数加载与热更新**：启动时从 PD etcd 读取 `resource_group/controller` 并监听热更新，解析 `RequestUnitConfig`（`read-base-cost`、`read-per-batch-base-cost`、`read-cost-per-byte`、`read-cpu-ms-cost`），PD 无配置时回退 `DefaultRequestUnitConfig()`：
     - `ReadBaseCost = 1.0 / 8.0`（`0.125`）
     - `ReadPerBatchBaseCost = 1.0 / 2.0`（`0.5`），`defaultAvgBatchProportion = 0.7`
     - `ReadCostPerByte = 1.0 / (64.0 * 1024.0)`（1 RU = 64 KiB）
     - `CPUMsCost = 1.0 / 3.0`（1 RU = 3 ms KV CPU）
   - **单次读 KV RPC 消耗公式**（对齐 `pd/client/resource_group/controller/model.go:81-135` 与 `client-go/internal/resourcecontrol/resource_control.go:110-164`）：
     - 请求前（`BeforeKVRequest`，仅在 `EnableResourceControl` 为 `true` 时计费）：`RRU += ReadBaseCost + ReadPerBatchBaseCost * 0.7`；若请求 `override_priority == 0`，填入所属资源组的 `priority`（D2-A）。
     - 响应后（`AfterKVRequest`）：
       - `read_bytes`：优先取 `ExecDetailsV2.scan_detail_v2.processed_versions_size`；无 `scan_detail_v2` 时 Coprocessor/CopStream 取 `resp.data.len()`，Scan 取响应字节大小；`RRU += ReadCostPerByte * read_bytes`。
       - `kv_cpu_ns`：优先取 `ExecDetailsV2.time_detail_v2.process_wall_time_ns`，其次 `ExecDetailsV2.time_detail.process_wall_time_ms * 1_000_000`，再次 `ExecDetails.time_detail.process_wall_time_ms * 1_000_000`；`RRU += CPUMsCost * (kv_cpu_ns / 1_000_000.0)`。
   - **消费端接线**：将语句级 `AtomicRUDetails` 透传至 `Coprocessor`、`Get`、`BatchGet`、`Scan`（`client-rust` + `tidb-store`），并在语句结束时写入 `stmtsummary` v1/v2、`slow_log`（`Request_unit_read`）、`EXPLAIN ANALYZE`（`RURuntimeStats`）以及 `RunawayChecker.CheckThresholds`（移除 `stmtsummary/reader.rs:415` 与 `adapter_slow_log.rs:406` 的 `N10` 边界）。

### 5.4 Runaway 查询检测、增量同步与动作执行（`pkg/resourcegroup/runaway/`）

#### 5.4.1 `tidb_runaway_watch` / `tidb_runaway_watch_done` 增量同步语义（`syncer.go` + `manager.go`）

为保证与 Go v8.5.8 行为 0 diff，同步器严格遵守以下 5 条规则：

1. **扫描键与半开区间**：
   - `mysql.tidb_runaway_watch` 按 `start_time` 扫描；`mysql.tidb_runaway_watch_done` 按 `done_time` 扫描。
   - 每次同步前先捕获 `UpperBound = now()`，读取半开区间 `[CheckPoint, UpperBound)`，按对应时间键升序排列，单批上限 `watchSyncBatchLimit = 2048`（复用 `crates/domain/src/runaway_watches.rs` tablecodec 解码，无需内部 SQL 池）。
2. **`CheckPoint` 推进规则（`watchSyncOverlap = 3s`）**：
   - **满批（`rows.len() == 2048`）**：推进到末行的扫描键时间；若整批所有行的时间戳完全相同，则推进到 `UpperBound - 3s`（避免死循环停滞）。
   - **非满非空批（`0 < rows.len() < 2048`）**：推进到 `UpperBound - 3s`。
   - **空批（`rows.is_empty()`）**：**`CheckPoint` 保持不变**（不前进）。
3. **首次同步与缺表处理**：
   - 首次同步跳过历史 `tidb_runaway_watch_done` 行：先执行 `watch` 同步，再将 `watch_done` reader 的 `CheckPoint` 初始化为 `watch` reader 本次的 `UpperBound - 3s`。
   - 若 `mysql.tidb_runaway_watch` 或 `mysql.tidb_runaway_watch_done` 不存在（`checkWatchTableExist` / `checkWatchDoneTableExist`），同步静默返回（不报错、不刷告警）。
4. **`AddWatch` 与 `removeWatch` 规则**：
   - `watchList` 按 `(resource_group_name, watch_text)` 结构化元组键去重（对齐 R97），容量上限 `10_000`，并维护按资源组维度的 `activeGroup` 原子计数（无规则且 `activeGroup[rg] == 0` 时 `DeriveChecker` 无锁短路返回 `None`）。
   - 若 `end_time` 非空且已过期（`<= now()`），**不加入** `watchList`（Go 发往 stale channel 搬迁至 `watch_done`；在 D1-A / D1-C 下直接丢弃）。
   - 若 `end_time` 为 `NULL`（`NullTime`），永不过期（TTL = 0）。
   - `ManualSource` 记录**强制替换**同键既有记录。
   - 来自集群同步且 `ID != 0` 的记录**替换**同键本地记录（`ID == 0`）。
   - `removeWatch` 仅在 `ID` 匹配时删除对应记录。
5. **`INFORMATION_SCHEMA.RUNAWAY_WATCHES` 数据源切换**：
   - Go `executor/infoschema_reader.go:3818-3846`（`setDataFromRunawayWatches`）先调用 `do.RunawayManager().UpdateNewAndDoneWatch()` 强制增量拉取一次，再直接输出 `RunawayManager.GetWatchList()` 内存列表（`end_time == NullTime` 时格式化为 `"UNLIMITED"`）。
   - S2 将 `tidb-rs` 当前直接扫描 KV 表的实现切换为调用 `RunawayManager` 内存列表（D1-A / D1-C 下本地自动发现的 `ID == 0` watch 仅本节点可见的差异写入 `docs/compatibility.md`）。

#### 5.4.2 执行期钩子与动作（`checker.go` + `executor/adapter.go` + `store/copr`）

- **编译后 / 执行前（`BeforeExecutor`）**：`DeriveChecker(rg, original_sql, sql_digest, plan_digest, start_time)` 匹配 `[original_sql, sql_digest, plan_digest]` 对应的 watch 规则：
  - `Kill` -> 立即返回 `ErrResourceGroupQueryRunawayQuarantine`（`8254`）；
  - `SwitchGroup(target)` -> 若 `target` 存在且有效，切换本语句 `stmt_ctx.resource_group_name = target`；
  - `CoolDown` -> 标记 `marked_by_query_watch_rule = true`、`watch_action = CoolDown`，留待 `BeforeCopRequest` 设置 `override_priority = 1`；
  - `DryRun` -> 仅记录指标/日志，不拦截。
- **发送 Coprocessor 请求前（`BeforeCopRequest`）**：
  - 若已被 watch 标记 `CoolDown`，设置 `req.resource_control_context.override_priority = 1`；
  - 若组有 `RunawaySettings`：检查 `deadline`（`exec_elapsed_time_ms`）：未超限时若动作是 `Kill` 且剩余时间 `< ReadTimeoutMedium`，收紧 `req.context.max_execution_duration_ms`；超限时按设置动作执行 `Kill`（返回 `8253` `ErrResourceGroupQueryRunawayInterrupted` + `exceedCause`）、`CoolDown`（`override_priority = 1`）、`SwitchGroup`（修改 `req.resource_control_context.resource_group_name`）或 `DryRun`。
- **Coprocessor 响应返回后（`CheckThresholds`）** 与 **执行器轮询（`CheckRuleKillAction`）**：
  - 累加 `total_processed_keys`，检查三类阈值（`ElapsedTime`、`RequestUnit`、`ProcessedKeys`）；超限时触发 `markRunawayByIdentifyInRunawaySettings`（指标 + 告警 + 按 D1 决定是否刷 `tidb_runaway_queries` 与本地/集群 quarantine）并在动作是 `Kill` 时返回 `8253` 中断语句。

#### 5.4.3 `D1-C` `mysql.tidb_runaway_queries` 追加写（若采用 D1-C）

- 复用 `D13.2` 验证过的 direct-KV 写事务模式：启动前校验 `mysql.tidb_runaway_queries` 表结构（列集/类型不匹配时仅告警并降级为不写表，绝不阻塞读路径或拒绝节点）。
- 30s 定时或达到 `flushThreshold` 批量 `INSERT`：先按记录去重合并并累计 `repeats`，再从该表自增 ID 元数据键（与集群 Go 节点共享）分配隐式 `_tidb_rowid`，同时写入行记录键与 2 个二级索引键（含前缀索引截断编码），纯追加无 `DELETE`/`UPDATE`，7 天历史 GC 留给集群内 Go TiDB 节点。

---

## 6. 切片计划与验收标准

| 切片 | 内容 | 依赖 | 验收标准 |
|---|---|---|---|
| **S0（本 PR）** | `specs/D15.2-resource-control/spec.md`；确认 Owner 决策 **D1 / D2** | — | 评审通过 + D1/D2 拍板定案。 |
| **S1** | `tidb_enable_resource_control` / `tidb_resource_control_strict_mode` 集群同步与默认值对齐；`ast::SetResourceGroupStmt` + `SimpleExec.executeSetResourceGroupName`；`RESOURCE_GROUP(...)` hint（清除唯一 `D15.2` stub）；`StmtRUSummary.{Add,Merge}` / `avgSumFloat`（收尾 `D14.2` 3 个移交项并清豁免）；`func_blocks.tsv` 重分类（`pkg/resourcemanager/*` 83 -> `X`，`executeSetResourceGroupName` `X -> D15.2`） | S0 | `SET RESOURCE GROUP` 与 `/*+ RESOURCE_GROUP(...) */` 实机对照 Go v8.5.8 0 diff（含 strict mode `1227`、禁用 `8250`、不存在组 `8249`、`CURRENT_RESOURCE_GROUP()`）；`D15.2` stub 清零（`1 -> 0`）；`D14.2` 3 个移交项勾选并清豁免。 |
| **S2a（`client-rust`）** | 按 **D2**：<br>• 若 **D2-A**：透传 `override_priority`（常规填组优先级、`COOLDOWN` 填 `1`）、暴露 PD `resource_group/controller` 读取与监听热更新，以及 KV/Cop 响应 `ExecDetailsV2` RU 计算挂点（`KVCalculator` + `AtomicRUDetails`）；<br>• 若 **D2-B**：仅透传 `override_priority`（`COOLDOWN` 填 `1`，常规填 `0`）；<br>• 若 **D2-C**：完整 PD `AcquireTokenBuckets` 双向流令牌桶控制器 + `penalty`。 | D2 | `client-rust` 单元测试（D2-A/C 须含 `resource_group/controller` 系数热更新测试）与 CI 绿并合入。 |
| **S2b（Runaway + RU 接线）** | 接入 S2a `client-rust`（若 D2-A/C：启用读侧 RRU 精确计算、PD 系数加载、组优先级覆盖，清理 `stmtsummary`/`slow_log` `N10` 边界）；实现 `RunawayManager` + 1s 只读增量同步器（严格遵守 §5.4.1 五条规则）+ `Checker` 全套执行期钩子 + `Domain` 接线；将 `INFORMATION_SCHEMA.RUNAWAY_WATCHES` 切换为 `RunawayManager` 内存列表；清理 `distsql/request_builder.rs` `N10` 边界。 | S1 + S2a | 混合集群实机对照 Go v8.5.8：配置资源组 runaway 规则与 `QUERY WATCH ADD/REMOVE`，在 `tidb-rs`（`--new-stack strict`）验证 `KILL`（`8253`/`8254`）、`COOLDOWN`（`override_priority = 1`）、`SWITCH_GROUP`、`DRYRUN`、同步器边界（空批/满批/首次跳过 `watch_done`/手动覆盖/ID 删除）及 `RUNAWAY_WATCHES` 与 RU 列（D2-A/C）0 diff。 |
| **S3（条件，按 D1）** | • 若 **D1-C**：实现 `mysql.tidb_runaway_queries` 30s 批量 direct-KV 追加写，其余写侧函数标 `X`，补齐 `docs/compatibility.md` 后关块；<br>• 若 **D1-A**：跳过写表，写侧函数标 `X`、补齐 `docs/compatibility.md` 后随 S2b 关块；<br>• 若 **D1-B**：三张系统表全量 direct-KV 写入 + GC 后关块。 | S2b + D1 | 视 D1 决定（D1-C：实机触发 runaway 后在 Go 节点 `SELECT * FROM mysql.tidb_runaway_queries` 可见 `tidb-rs` 写入行，列格式与 Go 一致）；`converge.py --block D15.2` 全绿并关闭 `D15.2`。 |

---

## 7. 风险与注意事项

1. **热路径零回退**：`DeriveChecker` 在资源组未配置 `RunawaySettings` 且 `activeGroup[rg] == 0` 时必须走无锁快路径返回 `None`，不得在普通 OLTP 点查中引入锁竞争或额外堆分配回归。
2. **只读事务与 `RESOURCE_GROUP` hint**：`SELECT /*+ RESOURCE_GROUP(rg1) */ ...` 仅作用于当前语句（`StmtCtx.resource_group_name`），不得污染后续语句的 `SessionVars.resource_group_name`；语句结束后须保持会话默认组不变。
3. **非致命 Go bug 策略**：若 `RESOURCE_GROUP(<unknown>)` 或 `RunawayWatch` 存在非致命 Go quirk，按 owner 2026-12-18 策略如实对齐并在实机对比中验证；已知 R97（tuple key 避免资源组名含 `/` 冲突）继续保持。
4. **文档与规则自检**：本块引入的任何可见差异均须同步写入 `docs/compatibility.md`（并按需登记 `docs/testing/rulings.toml`）：
   - D1-C / D1-A：本地自动发现的 `WATCH` 仅本节点 `INFORMATION_SCHEMA.RUNAWAY_WATCHES` 可见且 `ID = 0`（Go 节点不可见）；D1-A 另注不写 `mysql.tidb_runaway_queries`；D1-C 另注 7 天历史 GC 留给 Go 节点；
   - D2-A：无客户端侧令牌桶限速等待与 `penalty` 上报，由 #1518 补上（见 §8）；
   - D2-B：除上述外，RU 列恒为 0、Runaway `RU` 阈值不生效、常规请求发送 `override_priority = 0` 由 TiKV 解析组优先级。

---

## 8. 资源组限额（令牌桶，#1518，2026-12-28）

D2-A 推迟的部分现在完成：资源组的 `RU_PER_SEC` 在 tidb-rs 上也生效。目标是和 Go v8.5.8 相同，不做 `specs/exceptions/N10-resource-control/spec.md`（资源控制的改进设计）里的改进。

### 8.1 行为

1. 每个发往 TiKV 的请求，先从所属资源组的令牌桶里取 RU，不够就等；收到响应后，再按读取的字节数和 TiKV 的 CPU 时间扣一次。
2. 令牌由 PD 发放（`AcquireTokenBuckets`）。使用中的组每 5 秒上报一次用量，令牌快用完时立刻再要。PD 按“正在使用这个组的 TiDB 数”分配，所以混合集群里 Go 和 tidb-rs 共用同一份限额。
3. 要等超过 30 秒时不等，语句报错 `8252`（`Exceeded resource group quota limitation`）；资源组没有 RU 设置时报 `8251`。两种错误都不重试。
4. `BURSTABLE` 的组和默认组（没有限额）不等待。
5. 等待期间收到 `KILL` 或超过 `max_execution_time`，语句马上结束，已取的令牌退还。
6. 等待时间写入慢日志的 `Time_queued_by_rc` 和语句摘要的 `AVG_QUEUED_RC_TIME` / `MAX_QUEUED_RC_TIME`；同时把其他 store 上的用量（`penalty`）带给 TiKV。

### 8.2 实现位置

| 部分 | 位置 | 对应的 Go |
|---|---|---|
| 令牌桶、每个组的用量、和 PD 的循环 | `client-rust` `src/resource_control/{limiter,group_cost}.rs`、`src/resource_control.rs` | PD client `resource_group/controller/{limiter,controller,config,model}.go` |
| PD 的令牌流 | `client-rust` `src/pd/{cluster,retry}.rs` | PD client `resource_manager_client.go` |
| 发请求前后的扣减 | `client-rust` `src/request/{plan,region_request}.rs` | client-go `internal/client/client_interceptor.go` |
| 错误 `8251` / `8252` | `crates/store/src/driver/error.rs` | `pkg/store/driver/error/error.go` `ToTiDBErr` |
| 用服务器 ID 作为 PD 的客户端 ID | `crates/domain/src/domain_runaway.rs` | `pkg/domain/runaway.go` `initResourceGroupsController` |

### 8.3 和 Go 的已知差异

- **等待期间被 `KILL` 或超时**：Go 返回 `1105 context canceled`（PD client `limiter.go:563` 返回 `ctx.Err()`，`ToTiDBErr` 没有对应的分支）；tidb-rs 返回平时的 `1317` / `3024`。见 #1737，负责人 2026-12-28 决定保持 `1317` / `3024`（裁定 R125）。
- PD 的应答里带错误时，tidb-rs 结束这次请求，下一秒再试；Go 会一直等到流断开（`resource_manager_client.go`）。
- PD 上的 RU 系数变化后，tidb-rs 对所有组马上生效；Go 中已在使用的组要等重新创建控制器才生效。
- 没有移植 Go 的 `resource_manager_client_*` 指标和 `enable-controller-trace-log`。

### 8.4 验证

- 单元测试在 `client-rust`（假时钟，包含从 Go 移植的 limiter / controller 测试）。
- 同一个集群上和 Go v8.5.8 对照（结果写在 PR 里）：限额组的实际速度、`BURSTABLE`、`8252`、等待中的 `KILL` 和 `max_execution_time`、语句摘要的等待时间；以及点查的性能。
