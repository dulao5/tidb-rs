# D15.2：资源控制（Resource Control / Runaway Queries）—— 规格说明

> **状态**：**草案（S0 Spec，待评审与 Owner 决策 D1 / D2）**（2026-12-23）。
> **基线**：Go TiDB v8.5.8（`8b857efa2036`）、`dulao5/tidb-rs` `main`（`cd3ca267`）、`dulao5/tidb-rs-tracker` `main`（`a909578`）、`dulao5/client-rust`（`7049ae14`）。
> **前置协同**：`D04.1`（权限检查与认证，`#1492`/`#1496`）完成后 `RESOURCE_GROUP_ADMIN` / `RESOURCE_GROUP_USER` 动态权限校验已完整就绪；承接 `specs/D15.2-resource-control/tasks.md` 中由 `D14.2` 移交的 3 个语句摘要 RU 统计函数（`StmtRUSummary.{Add,Merge}`、`avgSumFloat`）。

---

## 1. 目标与背景

在共享 TiKV/PD 集群中，资源控制（Resource Control）为只读 SQL 节点提供四个用户可见能力：

1. **会话与语句级资源组绑定**：支持 `SET RESOURCE GROUP <name>` 与 `/*+ RESOURCE_GROUP(<name>) */` 优化器提示（消除当前 `crates/planner/src/optimize.rs::optimize_stmt_on_success` 的唯一 `D15.2` 边界 stub），按 `tidb_enable_resource_control` / `tidb_resource_control_strict_mode` 全局系统变量和 `RESOURCE_GROUP_ADMIN` / `RESOURCE_GROUP_USER` 动态权限生效，并将有效资源组名透传至 TiKV `ResourceControlContext.resource_group_name`、`CURRENT_RESOURCE_GROUP()`、慢查询日志与语句摘要。
2. **Runaway 查询识别与治理（`pkg/resourcegroup/runaway/`）**：同步集群 `mysql.tidb_runaway_watch` / `mysql.tidb_runaway_watch_done` 观察名单并结合 `ResourceGroupInfo.RunawaySettings`，在语句执行前（`BeforeExecutor`）、Coprocessor 请求发送前（`BeforeCopRequest`）及返回后（`CheckThresholds` / `CheckRuleKillAction`）执行 `KILL`（`8253`/`8254`）、`COOLDOWN`（`override_priority = 1`）、`SWITCH_GROUP` 与 `DRYRUN`。
3. **RU 统计与语句摘要收尾**：完成 `D14.2` 移交的 `StmtRUSummary.{Add,Merge}` 与 `avgSumFloat` 移植，将读路径 RU 消耗（`RRU` / `WRU` / `RUWaitDuration`）接入语句摘要（v1/v2）、慢查询日志与 runaway `RequestUnit` 阈值判定。
4. **PD RU 令牌桶流控（与 `client-rust` 协同）**：是否在本块内同步落地 `client-rust` 的 PD `AcquireTokenBuckets` 双向流令牌桶限速与 `penalty` 上报，由 **Owner 决策 D2** 确定。

---

## 2. 现状盘点（源码核验）

### 2.1 `tidb-rs` 已具备的基础设施

| 能力 | 现有实现位置 | 现状 |
|---|---|---|
| `ResourceGroupInfo` 元数据加载与展示 | `crates/domain/src/domain.rs:1851`、`crates/infoschema/`、`crates/executor/src/infoschema_reader.rs`、`crates/executor/src/show.rs:2803` | 已从 TiKV meta 加载全量 `ResourceGroupInfo`（含 `ru_per_sec`、`priority`、`burstable`、`runaway`、`background`），`INFORMATION_SCHEMA.RESOURCE_GROUPS` 与 `SHOW CREATE RESOURCE GROUP` 已可用。 |
| `mysql.tidb_runaway_watch` 解码与只读查询 | `crates/domain/src/runaway_watches.rs`、`crates/executor/src/infoschema_reader.rs:3497` | 已有 `RawRunawayWatch`、`RunawayWatchRow`、`decode_runaway_watch_row`、`MAX_WATCH_LIST_CAP = 10_000` 及 R97 结构化 `(resource_group_name, watch_text)` 去重；`INFORMATION_SCHEMA.RUNAWAY_WATCHES` 已可用。 |
| 会话 / 语句状态与透传 | `crates/sessionctx/src/variable/session_fields.rs:825`、`crates/executor/src/select.rs:811`、`crates/executor/src/builder.rs:3548`、`crates/store/src/driver/tikv.rs:583,993,1296` | `SessionVars.resource_group_name`、`StmtCtx.resource_group_name`、`CURRENT_RESOURCE_GROUP()`、慢查询 `Resource_group`、`SESSION_STATES` 与 TiKV `Context.resource_control_context.resource_group_name` 均已打通；用户登录时若 `EnableResourceControl` 开启已读取 `mysql.user` 的默认资源组（`crates/poc/session/src/server_driver.rs:1993`）。 |
| `RESOURCE_GROUP(...)` hint 解析 | `crates/planner/src/hint/hint.rs:533-540` | 已解析并写入 `StmtHints.{has_resource_group, resource_group}`（含重复定义告警），但在 `crates/planner/src/optimize.rs:438-445` 命中 `blocked("D15.2", "the RESOURCE_GROUP hint")` 边界 stub。 |
| `RUDetails` 与 `stmtsummary/v2` 字段 | `crates/execdetails/src/clientgo.rs:689`、`crates/observe/src/stmtsummary/v2/record.rs:23-45` | `RUDetails` 结构体与 `stmtsummary/v2` 的 `StmtRuSummary` 序列化列已就绪；`stmtsummary/v1`（`evicted.rs:462`）与 `D14.2` 遗留的 3 个 `statement_summary.go` 函数尚未接入/收尾。 |
| 全局系统变量定义 | `crates/sessionctx/src/variable/tidb_vars.rs:388-390`、`sysvar_data.rs:884-888`、`crates/domain/src/domain_sysvars.rs:386` | `EnableResourceControl`（当前静态默认 `false`，与 Go v8.5.8 默认 `ON` 不一致，且尚未接入 `SysVarSync` 集群同步）与 `EnableResourceControlStrictMode`（默认 `true`）原子开关已定义。 |

### 2.2 `dulao5/client-rust`（`7049ae14`）现状

- **已有**：
  - `src/generated/resource_manager.rs` 已生成完整 `ResourceManagerClient`（`ListResourceGroups`、`GetResourceGroup`、`AcquireTokenBuckets` 等）及 `Consumption` / `RunawaySettings` proto 类型。
  - `src/generated/kvrpcpb.rs:1292-1345` 已生成 `ResourceControlContext.{resource_group_name, penalty, override_priority}`。
  - `src/pd/cluster.rs:205` 已挂载 `resource_manager_client` 并封装 `list_resource_groups`。
  - `src/transaction/transaction.rs:1565,2118` 已透传 `resource_group_name` 到 `Context.resource_control_context`。
- **缺失**：
  - `TransactionOptions` / `Snapshot` / `Coprocessor` 请求尚未透传 `override_priority: u64`（`COOLDOWN` 必需）与 `penalty: Option<Consumption>`。
  - 尚未封装 PD `ResourceGroupsController`（后台 `AcquireTokenBuckets` 双向流令牌桶、突发/补充/等待最长 30s）与 `client-go` 风格的 `ResourceControlInterceptor`（基于 `ExecDetailsV2` 计算 `RRU`/`WRU`/`RUWaitDuration`）。

### 2.3 当前缺失的用户可见能力

1. `SET RESOURCE GROUP <name>`：`crates/parser/grammar/tidb_typed.y:3584` 仍为占位符 `ph("SetStmt#9", ...)`，`SimpleExec.executeSetResourceGroupName` 误标在 `X`。
2. `/*+ RESOURCE_GROUP(<name>) */`：在 `optimize_stmt_on_success` 返回 `1235`（`blocked-by:D15.2`）。
3. `tidb_enable_resource_control` / `tidb_resource_control_strict_mode` 未接入 `SysVarSync` 集群同步（Go v8.5.8 默认 `ON`；当前 `EnableResourceControl` 静态初始化为 `false`，导致登录默认资源组和严格模式检查行为与 Go 集群脱节）。
4. `RunawayManager` 与 `Checker` 未实现：集群配置的 runaway 阈值与 `mysql.tidb_runaway_watch` 隔离名单在 `tidb-rs` 上完全不生效。
5. `StmtRUSummary.{Add,Merge}` / `avgSumFloat` 与读路径 `RUDetails` 统计未接入语句摘要与慢查询日志。

---

## 3. 函数全量盘点与重分类（`func_blocks.tsv`）

当前 `data/func_blocks.tsv` 中 `D15.2` 共 **163 个** Go 函数，经逐文件核验，建议如下调整：

### 3.1 重分类 `D15.2 -> X`（83 个函数：`pkg/resourcemanager/*`）

`pkg/resourcemanager/`（11 个文件，83 个函数）是 Go 侧 goroutine 协程池（`workerpool` / `spool` / `poolmanager`）与 Go 运行时 CPU 调度器（`cpu_scheduler`）。经全库 grep 核验，在 Go TiDB v8.5.8 中仅被写路径分布式任务框架 `pkg/disttask`（`IMPORT INTO` / 分布式 DDL reorg）引用，**读路径 SQL 执行零调用**，且在 Rust 中由 Tokio 与 OS 线程池原生承担：

| Go 文件 | 函数数 | 归类理由 |
|---|---:|---|
| `pkg/resourcemanager/pool/basepool.go` | 6 | Go goroutine 协程池抽象（`disttask` / 写路径专用） |
| `pkg/resourcemanager/pool/spool/option.go` | 3 | Go 协程池配置 |
| `pkg/resourcemanager/pool/spool/spool.go` | 12 | Go 协程池实现 |
| `pkg/resourcemanager/pool/workerpool/workerpool.go` | 20 | `pkg/disttask` 专用工作池 |
| `pkg/resourcemanager/poolmanager/task_manager.go` | 13 | Go 协程池任务管理器 |
| `pkg/resourcemanager/poolmanager/task_manager_iterator.go` | 5 | 任务迭代器 |
| `pkg/resourcemanager/poolmanager/task_manager_scheduler.go` | 2 | 任务调度器 |
| `pkg/resourcemanager/rm.go` | 8 | Go 协程池资源管理器入口 |
| `pkg/resourcemanager/schedule.go` | 3 | Go 协程池调度循环 |
| `pkg/resourcemanager/scheduler/cpu_scheduler.go` | 2 | Go `GOMAXPROCS` 调度器 |
| `pkg/resourcemanager/util/shard_pool_map.go` | 9 | Go 协程池分片表 |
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
| `pkg/resourcegroup/runaway/record.go` | 16 | `QuarantineRecord` 键/动作辅助（4 个读侧：`GetActionString` / `GetExceedCause` / `getRecordKey` / `getSwitchGroupName`）+ `mysql.tidb_runaway_{queries,watch,watch_done}` 写 SQL / GC / `AddRunawayWatch` / `RemoveRunawayWatch`（12 个写侧，依赖 **决策 D1**） |
| **合计** | **81** | 若采用 **D1-A**，其中写表/DDL/GC 辅助（17 个：`flusher.go` 5 + `record.go` 12 个写 SQL 函数；另 `manager.go` 4 个 flush loop/channel 函数可为 no-op 或归 `X`）重分类为 `X`，读侧核心 **60–64 个** 全部收敛。 |

> **边界 stub 盘点**：全库仅 1 个 `D15.2` stub —— `crates/planner/src/optimize.rs::optimize_stmt_on_success`（`RESOURCE_GROUP` hint），将在 Slice S1 彻底清除。

---

## 4. 待 Owner 拍板的两个决策点（D1 / D2）

### 决策 D1：只读节点上 `mysql.tidb_runaway_queries` / `tidb_runaway_watch` / `tidb_runaway_watch_done` 的写入策略

**背景**：
- 在 Go TiDB v8.5.8 中，Runaway 查询的**检测与拦截**（`BeforeExecutor`、`BeforeCopRequest`、`CheckThresholds`、`KILL` / `COOLDOWN` / `SWITCH_GROUP` / `DRYRUN`）完全是内存计算 + TiKV RPC 头修改，不写任何系统表。
- 但 Go 在检测到 runaway 查询后会异步执行三类系统表写操作：
  1. 每 30s 批量 `INSERT INTO mysql.tidb_runaway_queries` 记录历史，并每 24h `DELETE` 7 天前过期行；
  2. 当资源组配置了 `WATCH` 策略时，每秒批量 `INSERT INTO mysql.tidb_runaway_watch` 将命中查询加入集群自动隔离名单；
  3. 当 watch 记录过期淘汰时，事务性 `INSERT INTO mysql.tidb_runaway_watch_done` + `DELETE FROM mysql.tidb_runaway_watch`。
- 手动 DDL `QUERY WATCH ADD ...` / `QUERY WATCH REMOVE ...`（`AddRunawayWatch` / `RemoveRunawayWatch`）属于显式写路径 DDL，无论选哪个方案均保持只读围栏（`X`）。

| 选项 | 方案说明 | 优点 | 缺点 / 代价 |
|---|---|---|---|
| **D1-A（推荐）** | **严格只读，零系统表写入**：`tidb-rs` 只从 TiKV 读取 `mysql.tidb_runaway_watch` 与 `mysql.tidb_runaway_watch_done`（1s 增量同步，复用 `runaway_watches.rs` tablecodec 解码与 R97 去重）；检测与动作（`KILL`/`COOLDOWN`/`SWITCH_GROUP`/`DRYRUN`）、Prometheus 指标、告警日志与 Go 一致；自动 `WATCH` 隔离仅写入本节点内存 TTL 缓存，不回写 `mysql.tidb_runaway_*`；写表与 GC 函数（`flusher.go` 5 + `record.go` 写侧 12 + `manager.go` flush 相关 4）归 `X` 并写入 `docs/compatibility.md`。 | 恪守只读节点零 KV 写入不变量；无后台写事务/自增 ID 分配/与 Go 节点并发 GC 冲突风险；实现简洁稳定。 | 仅在 `tidb-rs` 节点触发的 runaway 查询不写入集群级 `mysql.tidb_runaway_queries`（仅见于本节点日志与 Prometheus）；由 `tidb-rs` 自动发现的 `WATCH` 隔离仅对本节点生效（跨节点隔离需由 Go TiDB 发现或通过 Go TiDB 执行 `QUERY WATCH ADD`）。 |
| **D1-B** | **直写 KV 持久化（参考 `D13.2` `mysql.bind_info` 模式）**：为 `mysql.tidb_runaway_queries` / `tidb_runaway_watch` / `tidb_runaway_watch_done` 实现 direct-KV 写引擎与后台 flush/GC 循环，跨节点共享历史记录与自动隔离名单（`QUERY WATCH ADD/REMOVE` DDL 仍保持 `X`）。 | `mysql.tidb_runaway_queries` 与自动 `WATCH` 在混合集群中 100% 跨节点一致。 | 打破只读节点零 KV 写入原则；需引入后台事务写引擎、自增 ID 分配与并发去重/GC 协调，工程与运维复杂度显著增加。 |

> **建议**：选择 **D1-A**。`tidb-rs` 定位为只读 SQL 节点，runaway 的核心生产价值是保护集群不被慢/大查询拖垮（同步集群 watch 名单 + 实时 `KILL`/`COOLDOWN`/`SWITCH_GROUP` 拦截），日志与 Prometheus 指标已足以支撑告警与排查；不值得为审计表写入打破只读节点零 KV 写入约束。

---

### 决策 D2：`client-rust` PD RU 令牌桶流控（`AcquireTokenBuckets`）与读侧资源控制的交付边界

**背景**：
- TiDB 资源控制分两层：
  1. **TiKV 侧调度 + TiDB 读侧治理**：携带 `ResourceControlContext.{resource_group_name, override_priority}`（TiKV 原生按资源组 `RU_PER_SEC` / `PRIORITY` / `BURSTABLE` 和 `override_priority` 调度）、基于 `ExecDetailsV2` 计算 `RRU`/`WRU`（写入语句摘要、慢查询日志并驱动 runaway `RequestUnit` 阈值）、执行 `SET RESOURCE GROUP`、`RESOURCE_GROUP()` hint 与 Runaway 全套动作。此层只需对 `dulao5/client-rust` 做极小改动（透传 `override_priority` 与读 `ExecDetailsV2` 统计）。
  2. **TiDB 客户端侧 PD 令牌桶限速**：移植 `pd/client/resource_group/controller`（维护 `AcquireTokenBuckets` gRPC 双向流、按组本地令牌桶扣除/补充、超额时在发往 TiKV 前客户端侧阻塞等待最长 30s、按 TiKV 维度计算跨节点 `penalty` 填入 `ResourceControlContext.penalty`）。需在 `dulao5/client-rust` 中新增完整异步控制器（约 1.5k–2.5k 行）并做跨仓库联调与压测。

| 选项 | 方案说明 | 优点 | 缺点 / 代价 |
|---|---|---|---|
| **D2-A1** | **分阶段落地，且在本块（S4）内补齐 `client-rust` PD 令牌桶流控后关块**：S1–S3 先交付 `SET RESOURCE GROUP` / `RESOURCE_GROUP()` hint / sysvar 同步 / `StmtRUSummary` + `RRU` 统计 / Runaway 全部治理（含 `client-rust` 透传 `override_priority`）；S4 在 `client-rust` 实现 PD `AcquireTokenBuckets` 令牌桶控制器与 `penalty` 上报并接入 `tidb-rs`，完成后关闭 `D15.2`。 | 单块端到端完整，无客户端限速缺口；同时不阻塞 S1–S3 早期交付用户可见能力。 | `D15.2` 周期拉长（需额外完成 `client-rust` 令牌桶流控设计与压测）。 |
| **D2-A2（推荐）** | **本块先交付读侧全量资源控制 + TiKV 侧调度 + RRU 统计 + Runaway 治理并关块；PD 客户端令牌桶限速另建后续 issue/子块**：S1–S3 交付全部 SQL/Hint/Sysvar/RU 统计/Runaway 能力与 `client-rust` `override_priority` 透传，TiKV 侧已按 `resource_group_name` 与 `override_priority` 执行隔离调度，客户端侧 `AcquireTokenBuckets` 限速与 `penalty` 在 `docs/compatibility.md` 明确记录并单开追踪 issue（供需要客户端硬限速时再排期）。 | 交付快、风险低，立即消除 `D15.2` 唯一边界 stub、关闭 `D14.2` 移交项并实现混合集群 Runaway 保护；避免在无硬性客户端限速需求时引入高复杂度 gRPC 流状态机。 | 超额突发流量仅受 TiKV 侧资源组调度与 Runaway 阈值保护，尚未在 `tidb-rs` 发送请求前主动 sleep 限速（`RU_WAIT_DURATION` 恒为 0）。 |
| **D2-B** | **先在 `client-rust` 做完 PD 令牌桶流控，再做 `tidb-rs` 侧切片**。 | — | 前置阻塞 `SET RESOURCE GROUP`、`RESOURCE_GROUP()` hint 与 Runaway 治理的交付，不推荐。 |

> **建议**：请 Owner 在 **D2-A2（推荐）** 与 **D2-A1** 之间拍板。

---

## 5. 详细技术设计与关键语义对齐

### 5.1 全局系统变量同步（`tidb_enable_resource_control` / `tidb_resource_control_strict_mode`）

- Go TiDB v8.5.8 默认值：
  - `tidb_enable_resource_control` = `ON`（`pkg/sessionctx/variable/sysvar.go:3112`）
  - `tidb_resource_control_strict_mode` = `ON`（`pkg/sessionctx/variable/sysvar.go:3122`）
- 当前 `crates/sessionctx/src/variable/tidb_vars.rs:388` 将 `EnableResourceControl` 初始化为 `false`，且未在 `crates/domain/src/sysvars.rs` 中纳入集群同步。
- **S1 修复**：
  1. 将 `EnableResourceControl` 默认值对齐 Go 为 `true`（`ON`），并由 `SysVarSync`（etcd `/tidb/sysvars` + `mysql.global_variables` 定期回退，同 `default_password_lifetime` / `tidb_enable_non_prepared_plan_cache` 模式）同步 `tidb_enable_resource_control` 与 `tidb_resource_control_strict_mode`；
  2. 同步更新 `EnableResourceControl` 与 `EnableResourceControlStrictMode` 原子开关，确保登录绑定用户默认资源组、`SET RESOURCE GROUP` 与 `RESOURCE_GROUP(...)` hint 与集群全局配置实时一致。

### 5.2 `SET RESOURCE GROUP <name>` 与 `/*+ RESOURCE_GROUP(<name>) */`

1. **AST 与语法（`crates/parser`）**：
   - 将 `SetResourceGroupStmt` 提升为正式类型化 AST 节点（`pub struct SetResourceGroupStmt { pub name: CIStr }`，`Stmt::SetResourceGroup(Box<SetResourceGroupStmt>)`），替换 `crates/parser/grammar/tidb_typed.y:3584` 占位符，并补齐 `SetResourceGroupStmt::restore`（`SET RESOURCE GROUP <name>`，对齐 `pkg/parser/ast/misc.go:4158`）。
2. **`PlanBuilder.buildSimple` 权限校验（`pkg/planner/core/planbuilder.go:3988-3993`）**：
   - 当 `EnableResourceControlStrictMode.load()` 为 `true` 时，追加动态权限 `VisitInfo`：`["RESOURCE_GROUP_ADMIN", "RESOURCE_GROUP_USER"]`（`with_grant = false`，拒绝报错 `ErrSpecificAccessDenied("SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER")`，错误码 `1227`）。
   - 注意：`SET RESOURCE GROUP` 在 Go 中不受 `tidb_enable_resource_control = OFF` 阻止（只要组存在且有权限即可切换 `SessionVars.resource_group_name`）；且 `ast.IsReadOnly` 为 `false`、`allowInReadOnlyMode` 未放行（在 `tidb_restricted_read_only = ON` 下与 `SET ROLE` 相同返回 `1836`，除非持有 `RESTRICTED_REPLICA_WRITER_ADMIN`）。
3. **`SimpleExec.executeSetResourceGroupName`（`pkg/executor/simple.go:3176-3188`）**：
   - 若 `s.name.l != ""`：检查 `is.resource_group_by_name(&s.name)`；不存在返回 `ErrResourceGroupNotExists`（`8249`，`Unknown resource group '<name>'`）；存在则设 `name = s.name.l`（小写规范名）。
   - 若 `s.name.l == ""`：设 `name = "default"`。
   - 调用 `vars.set_resource_group_name(&name)`；在 `poc-session` 路由接入并支持 `PREPARE`/`EXECUTE`。
4. **`/*+ RESOURCE_GROUP(<name>) */` 优化器提示（`pkg/planner/optimize.go:162-191`、`pkg/session/session.go:2115-2124`）**：
   - 移除 `crates/planner/src/optimize.rs::optimize_stmt_on_success` 的 `blocked("D15.2", ...)` 边界 stub。
   - 当 `stmt_hints.has_resource_group` 为 `true`：
     - 若 `!EnableResourceControl.load()`：追加告警 `ErrResourceGroupSupportDisabled`（`8250`），不修改 `stmt_ctx.resource_group_name`。
     - 若 `EnableResourceControl.load()`：
       - 若 `EnableResourceControlStrictMode.load()` 且绑定了 `PrivilegeManager`，校验 `RESOURCE_GROUP_ADMIN` 或 `RESOURCE_GROUP_USER`（考虑 `active_roles`）；无权限则追加告警 `ErrSpecificAccessDenied("SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER")`（不报错中断，匹配 Go `AppendWarning`）。
       - 有权限则在 `optimize` 尾声写入 `stmt_ctx.resource_group_name = stmt_hints.resource_group` 并同步当前活跃事务/快照的资源组；随后在编译完成阶段校验 `is.resource_group_by_name(stmt_ctx.resource_group_name)`（对齐 `pkg/session/session.go:2115-2124`），若目标资源组不存在则仅打 warn 日志并回退 `stmt_ctx.resource_group_name`（及活跃事务资源组）到 `sess_vars.resource_group_name`（不追加 SQL warning，不报错）。
       - 同步核对 `CURRENT_RESOURCE_GROUP()` 求值逻辑（对齐 `pkg/expression/builtin_info.go:335-341` `getHintResourceGroupName`：常量折叠阶段若 `HasResourceGroup` 为真须考虑 hint 值）。

### 5.3 `StmtRUSummary` 与读路径 `RUDetails` 计算（`D14.2` 移交项）

- 按 `pkg/util/stmtsummary/statement_summary.go:999-1058` 移植 `avgSumFloat`、`StmtRUSummary.Add`、`StmtRUSummary.Merge`（同时清理 `tidb-rs-tracker/govec/domains/` 中 3 条 `"owned by D15.2"` 豁免并补齐 `tasks.md` 勾选）。
- 读路径 `RUDetails` 计算（对齐 PD `client/resource_group/controller/config.go` 的 `DefaultRUConfig` 读成本公式）：
  - `RRU = readBaseCost * num_read_rpcs + readBytesCost * read_bytes / 1024 + readCPUMsCost * kv_cpu_ms`（精确常量在 S1 对照 Go v8.5.8 `pd/client` 源码确认并单测验证）；
  - 每个 Coprocessor / PointGet / BatchPointGet 响应累加 `RUDetails` 到 `StmtCtx`（以及 `stmtsummary` v1/v2、`slow_log` `Request_unit_read`、`EXPLAIN ANALYZE` 相关字段和 `RunawayChecker.CheckThresholds`）。

### 5.4 Runaway 查询检测、同步与动作执行（`pkg/resourcegroup/runaway/`）

1. **Watch 同步（`syncer.go` + `manager.go`）**：
   - `RunawayManager` 持有内存 `watchList`（按 `(resource_group_name, watch_text)` 结构化元组键去重，对齐既有 R97；容量上限 `10_000`；带到期时间 `end_time` 过滤）与按资源组维度的 `activeGroup` 原子计数器（读热路径无锁短路：当组无 `RunawaySettings` 且 `activeGroup[rg] == 0` 时 `DeriveChecker` 直接返回 `None`，零额外开销）。
   - `RunawayWatchSyncLoop` 每 1s 执行一次增量同步（`watchSyncOverlap = 3s`，`watchSyncBatchLimit = 2048`）：
     - 复用 `crates/domain/src/runaway_watches.rs` 的 tablecodec 直接扫描（不依赖内部 SQL 池），读取 `mysql.tidb_runaway_watch` 新增记录与 `mysql.tidb_runaway_watch_done` 删除记录，更新内存 `watchList` 与 `activeGroup`。
     - 过期记录在查询或定期清理时从内存 `watchList` 移出并递减 `activeGroup`（若选 D1-A 则不回写 `tidb_runaway_watch_done`；若选 D1-B 则按 Go 事务性搬迁）。
2. **执行期钩子（`checker.go` + `executor/adapter.go` + `store/copr`）**：
   - **编译后 / 执行前（`BeforeExecutor`）**：`DeriveChecker(rg, original_sql, sql_digest, plan_digest, start_time)` 匹配 `[original_sql, sql_digest, plan_digest]` 对应的 watch 规则：
     - `Kill` -> 立即返回 `ErrResourceGroupQueryRunawayQuarantine`（`8254`）；
     - `SwitchGroup(target)` -> 若 `target` 存在且有效，切换本语句 `stmt_ctx.resource_group_name = target`；
     - `CoolDown` -> 标记 `marked_by_query_watch_rule = true`、`watch_action = CoolDown`，留待 `BeforeCopRequest` 设置 `override_priority = 1`；
     - `DryRun` -> 仅记录指标/日志，不拦截。
   - **发送 Coprocessor 请求前（`BeforeCopRequest`）**：
     - 若已被 watch 标记 `CoolDown`，设置 `req.resource_control_context.override_priority = 1`；
     - 若组有 `RunawaySettings`：检查 `deadline`（`exec_elapsed_time_ms`）：未超限时若动作是 `Kill` 且剩余时间 `< ReadTimeoutMedium`，收紧 `req.context.max_execution_duration_ms`；超限时按设置动作执行 `Kill`（返回 `8253` `ErrResourceGroupQueryRunawayInterrupted` + `exceedCause`）、`CoolDown`（`override_priority = 1`）、`SwitchGroup`（修改 `req.resource_control_context.resource_group_name`）或 `DryRun`。
   - **Coprocessor 响应返回后（`CheckThresholds`）** 与 **执行器轮询（`CheckRuleKillAction`）**：
     - 累加 `total_processed_keys`，检查三类阈值（`ElapsedTime`、`RequestUnit`、`ProcessedKeys`）；超限时触发 `markRunawayByIdentifyInRunawaySettings`（指标 + 告警 + 按 D1 决定本地/集群 quarantine）并在动作是 `Kill` 时返回 `8253` 中断语句。
3. **`client-rust` 最小扩展（S2 前置）**：
   - 在 `dulao5/client-rust` 的 `TransactionOptions` / `Coprocessor` 请求构建中增加 `override_priority: u64`（透传至 `kvrpcpb::ResourceControlContext.override_priority`），支持 `COOLDOWN` 端到端下推至 TiKV。

---

## 6. 切片计划与验收标准

| 切片 | 内容 | 依赖 | 验收标准 |
|---|---|---|---|
| **S0（本 PR）** | `specs/D15.2-resource-control/spec.md`；确认 Owner 决策 **D1 / D2** | — | 评审通过 + D1/D2 拍板定案。 |
| **S1** | `tidb_enable_resource_control` / `tidb_resource_control_strict_mode` 集群同步；`ast::SetResourceGroupStmt` + `SimpleExec.executeSetResourceGroupName`；`RESOURCE_GROUP(...)` hint（清除唯一 `D15.2` stub）；`StmtRUSummary.{Add,Merge}` / `avgSumFloat` + 读侧 `RUDetails` 统计；`func_blocks.tsv` 重分类（`pkg/resourcemanager/*` 83 -> `X`，`executeSetResourceGroupName` `X -> D15.2`） | S0 | `SET RESOURCE GROUP` 与 `/*+ RESOURCE_GROUP(...) */` 实机对照 Go v8.5.8 0 diff（含 strict mode `1227`、禁用 `8250`、不存在组 `8249`、`CURRENT_RESOURCE_GROUP()`、慢日志/语句摘要 RU 列）；`D15.2` stub 清零（`1 -> 0`）；`D14.2` 3 个移交项勾选并清豁免。 |
| **S2** | `dulao5/client-rust` 最小 PR（透传 `override_priority`）；`RunawayManager` + 只读 `RunawayWatchSyncLoop`（1s 增量同步 `tidb_runaway_watch` / `tidb_runaway_watch_done`）+ `Checker` 全套执行期钩子（`BeforeExecutor` / `BeforeCopRequest` / `CheckThresholds` / `CheckRuleKillAction`）与 `Domain` 接线 | S1 + D1 | 混合集群实机对照 Go v8.5.8：在 Go TiDB 配置资源组 runaway 规则与 `QUERY WATCH ADD/REMOVE`，在 `tidb-rs`（`--new-stack strict`）验证 `KILL`（`8253`/`8254`）、`COOLDOWN`（`override_priority = 1`）、`SWITCH_GROUP`、`DRYRUN` 及超阈值（`EXEC_ELAPSED` / `PROCESSED_KEYS` / `RU`）行为 0 diff。 |
| **S3（条件）** | 若 **D1-B**：direct-KV 写入 `mysql.tidb_runaway_{queries,watch,watch_done}` 及 GC；若 **D1-A**：跳过并直接将写侧函数标 `X`、文档化到 `docs/compatibility.md` 后关块。 | D1 | 视 D1 决定。 |
| **S4（条件）** | 若 **D2-A1**：在 `dulao5/client-rust` 实现 PD `AcquireTokenBuckets` 令牌桶控制器与 `penalty` 上报并接入 `Domain.initResourceGroupsController`；若 **D2-A2**：记录 `docs/compatibility.md` 并另开 issue 跟踪，随 S2 关块 `D15.2`。 | D2 | 视 D2 决定。 |

---

## 7. 风险与注意事项

1. **热路径零回退**：`DeriveChecker` 在资源组未配置 `RunawaySettings` 且 `activeGroup[rg] == 0` 时必须走无锁快路径返回 `None`，不得在普通 OLTP 点查中引入任何锁竞争、堆分配或时间系统调用回归。
2. **只读事务与 `RESOURCE_GROUP` hint**：`SELECT /*+ RESOURCE_GROUP(rg1) */ ...` 仅作用于当前语句（`StmtCtx.resource_group_name`），不得污染后续语句的 `SessionVars.resource_group_name`；语句结束后须保持会话默认组不变。
3. **非致命 Go bug 策略**：若 `RESOURCE_GROUP(<unknown>)` 或 `RunawayWatch` 存在非致命 Go quirk，按 owner 2026-12-18 策略如实对齐并在实机对比中验证；已知 R97（tuple key 避免资源组名含 `/` 冲突）继续保持。
4. **文档与规则自检**：本块新增的任何只读行为差异（如 D1-A 不回写 `mysql.tidb_runaway_queries`、D2-A2 无客户端侧令牌桶 sleep）均须同步写入 `docs/compatibility.md` 并按需登记 `docs/testing/rulings.toml`。
