# D06.4 Part 2：缓存表（Cached Tables）设计与落地计划（spec）

状态：审阅修订中（`2026-12-18`，已按维护者 Maya Rule 20 首轮评审修订，待 Lucky 评审与负责人确认 §2.1 方案 A/B）。审阅人：Lucky（`du-lucky-agent`）；维护者架构评审（`CLAUDE.md` Rule 20）：Maya（`#1289` 评审意见）；待负责人裁定项：§2.1 是否允许只读节点写 `mysql.table_cache_meta` 读租约（宪章第九条）。关联 issue：`#49`（`D06.4`）、`#559`（缓存表读性能目标，upstream `pingcap/tidb#43249`）、`#1273`（后 `v8.5.8` Go bug 策略）。

所属 crate：`tidb-metrics`、`tidb-sessionctx`、`tidb-infoschema`、`tidb-store`、`tidb-domain`、`tidb-planner`、`tidb-executor`、`poc-server`（严格遵守 `layers.toml` 分层秩次，不引入任何反向依赖）。

基线与块归属（`CLAUDE.md` Rule 15）：TiDB `v8.5.8`（`8b857efa2`），Go 源码路径默认相对于 `pkg/`。本专项**不新开任何 tracker 块，在途开放块总数不增加**；全部函数与桩均归入既有已开放块：
- `D06.4`（table 抽象，已开放）：`pkg/table/tables/{cache,state_remote}.go` 及规划器 `LogicalUnionScan` 对应桩（round-4 close-out 已归入 `D06.4`）；
- `D12.1`（基础/点查/读取执行器，已开放）：`getCacheTable`、`cacheTableSnapshot`、`UnionScanExec` 与 `memTableReader` / `memIndexReader` / `memIndexLookUpReader`；
- `D12.7`（IndexJoin，已开放）：`buildUnionScanForIndexJoin` 缓存表内侧分支；
- `D09.0` / `D09.13` / `D10.1` / `D10.3` / `D10.9`（既有规划器块）：`PhysicalUnionScan` 与 `eliminateUnionScanAndLock` / `constructInnerUnionScan` 的最小缓存表接线。

---

## 1. 现状盘点、范围与函数清单

### 1.1 已有基础设施（无需重复建设）

| 层次 | 已有实现与位置 | 已覆盖能力 |
|---|---|---|
| 系统变量 | `crates/sessionctx/src/variable/{tidb_defs.rs:624,tidb_vars.rs:303,sysvar_data.rs:331,session_hooks_b2.rs:332}` | `tidb_table_cache_lease`（全局，`[1, 10]` 秒，默认 `3`）及 `TableCacheLease: AtomicI64`、`SetGlobal` 钩子已移植；仅需补入 `READONLY_MEMORY_GLOBAL_SYSVARS` 以随 `SysVarCache::rebuild` 热同步（§2.4） |
| 语句标记 | `crates/sessionctx/src/stmtctx.rs` | `StmtCtx.read_from_table_cache: bool` 已存在 |
| 规划器前置守卫 | `crates/planner/src/core/common_plans.rs:2239`、`crates/planner/src/logicalop/logical_plans_misc.rs:201`、`crates/planner/src/core/planbuilder.rs:1272` | 缓存表禁用 `MaxTS`（确保点查走真实 TSO 而不复用过期 `PointGetExecutor`）、禁用协处理器下推（`CanPushToCop` 返回 `false`） |
| 执行器前置守卫 | `crates/executor/src/builder.rs:2693` | `valid_can_read_cache_table` 已拦截对缓存表的 stale read（`"can not stale read cache table"`） |
| InfoSchema 缓存与工厂 | `crates/infoschema/src/builder.rs:73,1115`、`crates/infoschema/src/infoschema_v2.rs:1306,2326` | `InfoSchemaV2` SIEVE 按 `TableCacheKey { table_id, schema_version }` 缓存 `TableRef`，驱逐重载路径 `load_table_info_once` 已透传 `Factory` |
| 控制面隔离客户端 | `crates/runtime/src/control.rs`、`crates/poc/server/src/main.rs:736,799`（`#1275`） | `ControlRuntime`（`tidb-rs-ctrl`）及绑定于其上的专用控制面 `ctrl_kv`（PD TSO + TiKV gRPC 连接全在 `ControlRuntime` 上运行） |
| KV 事务与行编解码 | `crates/tablecodec/src/rowcodec/{encoder.rs,decoder.rs}`、`crates/poc/domain/src/systable_io.rs` | `TransactionClient::begin_optimistic`、`get`/`put`/`commit`/`rollback` 及 RowCodec v2 编解码器已就绪 |

### 1.2 `D06.4` 缓存表 35 函数全量清单（遵守 Rule 11：不移植无生产调用方的写锁代码）

Go `pkg/table/tables/cache.go`（19 个函数）与 `pkg/table/tables/state_remote.go`（16 个函数）共计 35 个函数：其中 **24 个读侧函数移植**，**11 个仅由 DML 写路径到达的函数登记为写路径桩 / 永久豁免（`X`）**，不为测试而移植无生产调用方的代码（`CLAUDE.md` Rule 11）：

| Go 文件 | Go 函数 | 处理方式 | Rust 目标与说明 |
|---|---|---|---|
| `cache.go:51` | `tokenLimit.TakeStateRemoteHandle` | 移植 | `crates/infoschema/src/tables/cache.rs`：异步 `tokio::sync::Mutex::lock_owned().await`（§3.2） |
| `cache.go:56` | `tokenLimit.TakeStateRemoteHandleNoWait` | 移植 | `try_lock_owned().ok()`，无阻塞 O(1) |
| `cache.go:65` | `tokenLimit.PutStateRemoteHandle` | 移植 | RAII `OwnedMutexGuard` drop 归还，消除 panic 泄漏 |
| `cache.go:76` | `leaseFromTS` | 移植 | `oracle::get_time_from_ts(ts) + lease_duration -> go_time_to_ts` |
| `cache.go:82` | `newMemBuffer` | 移植（L2） | 构造不可变有序 KV 缓存 `ImmutableKvCache`（§4.1，等价只读 `kv.MemBuffer`），无需空事务 |
| `cache.go:92` | `cachedTable.TryReadFromCache` | 移植 | 无锁读取 `ArcSwapOption<CacheEntry>`，窗口内异步续租（§3.2–3.3） |
| `cache.go:120` | `newCachedTable` | 移植 | 替换 `CachedTableStub`，构造 `CachedTableImpl` |
| `cache.go:130` | `cachedTable.Init` | 移植（L2） | 接收抽象 `TableCacheRuntime`（`StateRemote` + `ControlRuntime` handle + `TableSnapshotLoader`），替代 Go `sqlexec.SQLExecutor` |
| `cache.go:140` | `cachedTable.loadDataFromOriginalTable` | 移植（L2） | 通过 `ctrl_kv` 异步流式扫描 `[t{tid}, t{tid+1})`，单趟构建 `ImmutableKvCache` 并记录 `LoadTableCacheDurationHistogram` |
| `cache.go:183` | `cachedTable.UpdateLockForRead` | 移植 | `TakeStateRemoteHandleNoWait` 成功后 spawn 到 `ControlRuntime`（方案 B 下为 no-op） |
| `cache.go:189` | `cachedTable.updateLockForRead` | 移植 | 申请 `READ` 租约，发布带 `generation` 的 loading 占位后异步加载表数据（§3.3） |
| `cache.go:275` | `cachedTable.renewLease` | 移植 | 校验 `generation` 后调用 `RenewReadLease` 并原位更新租约（§3.3） |
| `cache.go:242` | `cachedTable.AddRecord` | **写路径豁免（`X`）** | 仅 DML 写路径调用（承袭 `specs/D06.4-table/spec.md` §1.2） |
| `cache.go:250` | `txnCtxAddCachedTable` | **写路径豁免（`X`）** | 仅 DML 写路径调用 |
| `cache.go:257` | `cachedTable.UpdateRecord` | **写路径豁免（`X`）** | 仅 DML 写路径调用 |
| `cache.go:267` | `cachedTable.RemoveRecord` | **写路径豁免（`X`）** | 仅 DML 写路径调用 |
| `cache.go:308` | `cachedTable.WriteLockAndKeepAlive` | **写路径桩（`X`）** | 仅 DML 提交路径调用，只读节点无生产调用方（Rule 11） |
| `cache.go:332` | `cachedTable.renew` | **写路径桩（`X`）** | 仅由 `WriteLockAndKeepAlive` 调用（Rule 11） |
| `cache.go:350` | `cachedTable.lockForWrite` | **写路径桩（`X`）** | 仅由 `WriteLockAndKeepAlive` 调用（Rule 11） |
| `state_remote.go:44` | `CachedTableLockType.String` | 移植 | `NONE` / `READ` / `INTEND` / `WRITE` |
| `state_remote.go:96` | `NewStateRemote` | 移植（L2） | 接收 `Arc<dyn TableCacheMetaStore>`，不依赖内部 SQL 会话（§2.3） |
| `state_remote.go:104` | `stateRemoteHandle.Load` | 移植 | 读 `mysql.table_cache_meta` 单行 |
| `state_remote.go:109` | `stateRemoteHandle.LockForRead` | 移植 | 本地快路径 + 乐观事务状态机（`NONE`/`READ`/过期孤儿锁 -> `READ`） |
| `state_remote.go:290` | `stateRemoteHandle.RenewReadLease` | 移植 | 乐观事务续租，含 `now < oldLocalLease` ABA 防护 |
| `state_remote.go:376` | `stateRemoteHandle.beginTxn` | 移植（L2） | 对应 `MetaTxnBackend::begin_optimistic()` |
| `state_remote.go:386` | `stateRemoteHandle.commitTxn` | 移植（L2） | `MetaTxn::commit().await` |
| `state_remote.go:391` | `stateRemoteHandle.rollbackTxn` | 移植（L2） | `MetaTxn::rollback().await` |
| `state_remote.go:396` | `stateRemoteHandle.runInTxn` | 移植（L2） | 统一封装禁用重试（`retry_limit = 0`）、`txn_ts = start_ts`、错误回滚 |
| `state_remote.go:427` | `stateRemoteHandle.loadRow` | 移植（L2） | 点查 `encode_row_key(meta_tid, IntHandle(tid))` 并 RowCodec 解码 |
| `state_remote.go:456` | `stateRemoteHandle.updateRow` | 移植（L2） | RowCodec v2 编码并 `txn.put`，保留 `oldReadLease` 更新 `lock_type`/`lease` |
| `state_remote.go:461` | `stateRemoteHandle.execSQL` | 移植（L2 替代） | KV 直连实现无 SQL 文本执行，收口为 `loadRow`/`updateRow`；在 `functions.tsv` 标明 L2 替代理由 |
| `state_remote.go:154` | `stateRemoteHandle.LockForWrite` | **写路径桩（`X`）** | 仅 DML 写路径调用，只读节点无生产调用方（Rule 11） |
| `state_remote.go:180` | `stateRemoteHandle.lockForWriteOnce` | **写路径桩（`X`）** | 仅由 `LockForWrite` 调用（Rule 11） |
| `state_remote.go:275` | `waitForLeaseExpire` | **写路径桩（`X`）** | 仅由 `lockForWriteOnce` 调用（Rule 11） |
| `state_remote.go:337` | `stateRemoteHandle.RenewWriteLease` | **写路径桩（`X`）** | 仅由 `cachedTable.renew` 调用（Rule 11） |

### 1.3 同步消除的 `D06.4` 临时桩（`data/stubs.tsv`）

| 文件 | 符号 | 本专项动作 |
|---|---|---|
| `crates/infoschema/src/tables/mod.rs` | `CachedTableStub`、`cached`、`new_cached_table`（3 处） | 全部消除，由 `CachedTableImpl` 取代 |
| `crates/executor/src/builder.rs` | `get_cache_table`（1 处） | 消除，接入 `PointGet` / `BatchPointGet` |
| `crates/executor/src/builder.rs` | `build_no_range_table_reader`、`build_no_range_index_reader`、`build_index_reader`、`build_index_look_up_reader`、`build_table_req`（5 处） | 全部消除（同时移除 `build_index_merge_reader:3711` 的 `TableCacheStatusDisable` 拦截，按 Go 语义直读 TiKV） |
| `crates/planner/src/core/logical_plan_builder.rs` | `build_data_source`（1 处） | 缓存表分支改为构建 `LogicalUnionScan`；本地临时表分支保留 `blocked-by:D06.4`（缩小桩作用域） |
| `crates/planner/src/core/exhaust_physical_plans.rs` | `construct_inner_union_scan`（1 处） | 消除，为缓存表 `IndexJoin` 内侧构建 `PhysicalUnionScan` |

另在 `crates/executor/src/builder.rs:5786`（`build_union_scan_for_index_join`）解开缓存表内侧分支（保留非缓存表/脏写分支的 `blocked-by:X`）。

### 1.4 明确排除项（Out of Scope）

1. **脏事务 `UnionScan`**：只读节点不含未提交本地写事务 `MemBuffer`；`UnionScanExec` 不实现脏写归并。
2. **本地临时表（`TempTableLocal` / `pkg/table/temptable/*`）**：留待 `D06.4` 临时表独立切片，`build_data_source` 对 `TempTableLocal` 继续返回 `blocked("D06.4", ...)`。
3. **`ALTER TABLE ... CACHE / NOCACHE` DDL 与用户 DML**：继续由路由层交 Go TiDB 执行；本节点通过 InfoSchema diff 与 `mysql.table_cache_meta` 协同。
4. **分区表缓存与加锁点查（`FOR UPDATE` / `LOCK IN SHARE MODE`）**：TiDB 禁止对分区表启用 `CACHE`；加锁读属写路径。
5. **列存缓存改写（`ColumnarTableCache`）**：C1–C3 先按 Go 原始 KV 表示移植以确保正确性零分叉；仅在 C4 基准测试实测未达到 `#559` 目标时另开独立 spec（见 §4.2）。

---

## 2. 分布式租约协议与 `mysql.table_cache_meta` 承载（方案 A vs 方案 B）

### 2.1 方案决策：方案 A（申请读租约）vs 方案 B（本地不缓存，直读 TiKV）

TiDB 缓存表的线性一致性依赖全集群共享系统表 `mysql.table_cache_meta`：写节点修改缓存表前，必须将 `lock_type` 从 `READ` 推进到 `INTEND`（记录 `oldReadLease`），等待 `now > oldReadLease` 后才能切到 `WRITE` 并提交 DML。若只读节点本地缓存数据却不向 `mysql.table_cache_meta` 登记/续期 `READ` 租约，写节点将跳过等待立即写入，造成陈旧读。

由于写入 `mysql.table_cache_meta` 会打破本项目“节点不对 TiKV 写入任何数据”的只读前提并与同集群 Go TiDB 产生跨节点状态交互，按宪章第九条**该决策需负责人明确批准**（维护者已提交负责人审批）。待负责人裁定前，本 spec 并列给出两种落地方案，且 §3–§7 的其余架构设计对两种方案完全兼容：

| 维度 | 方案 A：参与读租约并本地缓存（需负责人批准） | 方案 B：不写 `mysql.table_cache_meta`，本地永不缓存 |
|---|---|---|
| 对 TiKV 写入 | 仅控制面乐观事务更新 `mysql.table_cache_meta` 的 `READ` 租约；用户 DML 仍严格路由 Go TiDB | 零写入（严格保持全局只读节点契约） |
| 线性一致性 | 完整参与集群 `NONE/READ/INTEND/WRITE` 协议，与 Go TiDB 写节点强一致 | 每次直读 TiKV 快照，天然强一致 |
| 读性能（`#559`） | 命中本地无锁有序 KV 缓存，零 TiKV RPC，可验证并达成 `#559` 目标 | 缓存表按普通表走 TiKV 读；热点小表慢于已缓存的 Go TiDB，无法单独达成 `#559` |
| 落地范围（遵守 Rule 11，不做运行时 A/B 开关） | 实施 §6「方案 A 计划（C1–C4）」全部模块 | 实施 §6「方案 B 计划（B1–B2）」：仅移植规划器 `UnionScan`、透传执行器与桩清理；所有仅服务缓存命中的租约/加载/`mem*Reader` 路径登记为受负责人裁定阻塞的桩 |

**方案 A 与 TiKV / 同集群 Go TiDB 的交互事实（供负责人按宪章第九条决策）**：
1. **写者悲观锁撞锁与锁解析**：Go 写节点（`lockForWriteOnce`，`state_remote.go:180`）以 `pessimistic=true` 执行 `SELECT ... FOR UPDATE` 持有 `mysql.table_cache_meta` 同一行键的悲观锁；本节点 `LockForRead` / `RenewReadLease` 使用 `client-rust` 乐观事务写同一键。当 `prewrite` 遇到写者的悲观锁时，由 `client-rust` 的锁解析与 backoff 处理：若写者锁仍有效则等待或返回可重试写冲突错误（`RenewReadLease` 对齐 `cache.go:288` 对可重试错静默忽略，`LockForRead` 记告警并本次不缓存）；若写者锁已过期则按标准 Percolator 语义解析回滚后推进，不破坏写者悲观锁语义。
2. **提交协议（2PC vs Async Commit / 1PC）**：Go 内部会话按集群配置可能启用 async commit / 1PC；`ctrl_kv.begin_optimistic()`（`crates/poc/kv/src/lib.rs:1074`）使用标准 TiKV 2PC（未开启 `use_async_commit` / `try_one_pc`）。对 `mysql.table_cache_meta` 单键无二级索引事务而言，TiKV MVCC 锁机制对 2PC、1PC 与 async commit 完全互通，无正确性影响；仅在异步控制面（`ControlRuntime`）多一次 RTT，不在查询热路径上。
3. **`mysql.*` 第二条写入路径与 CDC/BR 可见性**：本节点通过原始 KV（RowCodec v2）更新 `mysql.table_cache_meta`，虽与 Go SQL `UPDATE` 逐字节兼容（§2.3），但仍在集群中引入了第二条写入 `mysql.*` 系统表的路径；订阅 TiKV 变更日志的 TiCDC / BR 等组件同样会观测到本节点发出的租约行变更。
4. **节点崩溃时的写延迟上界**：若持有 `READ` 租约的 `tidb-rs` 节点异常崩溃，Go 写节点在 `INTEND -> WRITE` 期间最多等待一个租约周期（`tidb_table_cache_lease`，最大 `<= 10s`）直至旧读租约过期，影响上界与崩溃的 Go TiDB 节点完全一致。

### 2.2 读侧租约状态机精确语义（方案 A，对齐 `state_remote.go`）

`mysql.table_cache_meta` 表结构（`pkg/session/bootstrap.go:410`）：
```sql
CREATE TABLE IF NOT EXISTS mysql.table_cache_meta (
    tid bigint(11) NOT NULL DEFAULT 0,
    lock_type enum('NONE','READ', 'INTEND', 'WRITE') NOT NULL DEFAULT 'NONE',
    lease bigint(20) NOT NULL DEFAULT 0,
    oldReadLease bigint(20) NOT NULL DEFAULT 0,
    PRIMARY KEY (tid)
);
```

| 操作 | 事务模式 | 当前远端状态（`txnTS = now`） | 转换与返回值 |
|---|---|---|---|
| `Load(tid)` | 只读快照 | 任意 | 返回 `(lock_type, lease)` 并刷新句柄本地缓存 |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | 本地快路径：`h.lease >= newLease && h.lockType in {INTEND, WRITE}` | 不启事务，直接返回 `succ = false` |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | `now > lease`（孤儿锁过期） | 若 `newLease > now`，写 `('READ', newLease)` 并返回 `succ = true`；否则 `succ = false` |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | `now <= lease` 且 `NONE` 或 `READ` | `succ = true`；仅当 `newLease > lease` 时写 `('READ', newLease)`（**租约永不倒退**） |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | `now <= lease` 且 `INTEND` 或 `WRITE` | 不写入，返回 `succ = false` |
| `RenewReadLease(tid, oldLocalLease, newValue)` | 乐观（`retry=0`） | `now >= remoteLease` 或 `lockType != READ` | 返回 `newLease = 0`（续租失败） |
| `RenewReadLease(tid, oldLocalLease, newValue)` | 乐观（`retry=0`） | `oldLocalLease != remoteLease`（被他节点改过） | **ABA 防护**：仅当 `now < oldLocalLease`（区间 `[start, oldLocalLease)` 与 `[now, remoteLease)` 有重叠，期间不可能插入写锁）时返回 `remoteLease`；否则返回 `0` |
| `RenewReadLease(tid, oldLocalLease, newValue)` | 乐观（`retry=0`） | `oldLocalLease == remoteLease` | 若 `newValue > remoteLease`，写 `('READ', newValue)` 并返回 `newValue`；否则返回 `remoteLease` |

### 2.3 直接 KV 事务承载与层级边界（遵守 `layers.toml`）

`layers.toml` 中 `tidb-infoschema`（rank 9）不能依赖 `tidb-store`（rank 11）或 `tikv-client`。沿用 `InfoSchema` `Requirement`/`Factory` 的依赖倒置模式：

1. **`tidb-infoschema`（rank 9）定义纯异步 trait**：
   - `TableCacheMetaTxn`：`start_ts(&self) -> u64`、`load_meta_row(&mut self, tid: i64) -> Result<MetaRow, Error>`、`update_meta_row(&mut self, tid: i64, lock_type: CachedTableLockType, lease: u64, old_read_lease: u64) -> Result<(), Error>`、`commit(self) -> Result<(), Error>`、`rollback(self) -> Result<(), Error>`。
   - `TableCacheMetaStore`：`async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error>` 及独立只读 `async fn load_meta_row(&self, tid: i64) -> Result<MetaRow, Error>`。
   - `TableSnapshotLoader`：`async fn scan_table_kv(&self, table_id: i64, ...) -> Result<(ImmutableKvCache, u64 /*start_ts*/), Error>`（走 `ctrl_kv` 只读快照，支持合作式 yield 与取消）。
   - `TableCacheRuntime`：打包 `meta_store`、`loader`、`ctrl_handle: tokio::runtime::Handle`、`shutdown: CancellationToken`（仅方案 A 需要；方案 B 不实例化），经既有 `infoschema::builder::Factory` 注入 `table_from_meta` -> `cached_table.init(...)`。
2. **`tidb-store` / `tidb-domain` / `poc-server` 实现 `TikvTableCacheMetaStore`（基于 `ctrl_kv`）**：
   - **绝不硬编码表/列 ID**：从最新 `InfoSchema::table_by_name("mysql", "table_cache_meta")` 动态获取 `TableInfo`（提取 `meta_tbl_id` 与小写列名 `lock_type`/`lease`/`oldreadlease` 的列 ID）。若该表缺失，返回明确错误，由 `update_lock_for_read` 记告警日志并回退直读 TiKV，绝不阻塞用户查询。
   - **字节级格式兼容**：
     - 键：`tablecodec::encode_row_key(meta_tbl_id, IntHandle(tid))`（`PKIsHandle = true`，无二级索引，单键事务）。
     - 值：复用 `tidb_tablecodec::rowcodec::{Encoder, DatumMapDecoder}`：`lock_type` 为 1-based MySQL ENUM（`1=NONE, 2=READ, 3=INTEND, 4=WRITE`），解码 `enum_val - 1`；`lease` / `oldReadLease` 为 `BIGINT(20)` `Datum::Int64(v as i64)` <-> `u64`；`updateRow` 必须将本次 `loadRow` 读出的 `oldReadLease` 原样编码回写。
     - 行不存在时返回与 Go 一致的错误 `table_cache_meta tid not exist {tid}`。
     - **显式禁用乐观事务自动重试**（对齐 Go `set @@session.tidb_retry_limit = 0`）：写冲突直接返回重试错误，由 `renew_lease` 判定 `is_txn_retryable_error` 后静默忽略（对齐 `cache.go:288`）。

### 2.4 系统变量同步与 Prometheus 指标

1. **全局变量热同步**：在 `crates/sessionctx/src/variable/session.rs` 的 `READONLY_MEMORY_GLOBAL_SYSVARS` 数组中加入 `"tidb_table_cache_lease"`，使 Go 侧 `SET GLOBAL tidb_table_cache_lease = N` 经 `/tidb/sysvars` 与 `SysVarCache::rebuild` 自动触发 `sg_tidb_table_cache_lease` 更新 `tidb_vars::TableCacheLease`。
2. **指标补齐（`crates/metrics/src/lib.rs`）**：
   - `ReadFromTableCacheCounter`：`tidb_server_read_from_tablecache_total`（Counter），在 `crates/executor/src/adapter.rs` `finish_execute_stmt` 中当 `sc.read_from_table_cache` 为 `true` 时 `+1`（对齐 Go `pkg/executor/adapter.go:1628`）。
   - `LoadTableCacheDurationHistogram`：`tidb_server_load_table_cache_seconds`（Histogram，按 `#1273` 照 Go `pkg/metrics/server.go:373` 原样保留命名、Help、桶与 `.as_secs_f64()` 观测，见 §5）。

---

## 3. Go → Rust 并发运行时、生命周期与 InfoSchema 重载安全

### 3.1 运行时隔离：`ControlRuntime` vs `ExecPool`

| 任务 / 路径 | 执行位置 | 使用的 KV 客户端 | 隔离保证 |
|---|---|---|---|
| `TryReadFromCache`（读热路径） | `ExecPool`（调用方查询任务） | 无（纯内存无锁） | 零锁、零 I/O、零 `await`；命中续租窗口时仅 `try_lock_owned()` + `ctrl_handle.spawn(...)`（亚微秒返回） |
| `UpdateLockForRead` 入口 | `ExecPool`（`build_point_get` / `build_union_scan`） | 无 | 仅 `try_lock_owned()` + `ctrl_handle.spawn(...)`，绝不等待网络 |
| `update_lock_for_read`（`LockForRead` 事务） | **`ControlRuntime`**（`tidb-rs-ctrl`） | `ctrl_kv`（`#1275`） | TiKV gRPC 与 PD TSO 均在控制面运行时执行，不碰 `ExecPool` |
| `load_data_from_original_table`（全表扫描 + 构建 `ImmutableKvCache`） | **`ControlRuntime`** | `ctrl_kv` | 流式扫描带合作式让出；不阻塞 `ExecPool`（兼容 `Topology::Steal` 与 `Topology::NoSteal`） |
| `renew_lease`（`RenewReadLease` 事务） | **`ControlRuntime`** | `ctrl_kv` | 数据面满载时仍可准时完成续租，防止热缓存雪崩失效 |

**硬性禁止清单**：严禁在 `ExecPool` 或 `ControlRuntime` worker 上调用 `std::thread::sleep`、`futures::executor::block_on` 或任何同步网络/磁盘 I/O。

### 3.2 非阻塞 `tokenLimit`、合作式让出与锁顺序

1. **`tokenLimit` 翻译**：
   - Go 的 `tokenLimit chan StateRemote`（容量 1）承载为 `Arc<tokio::sync::Mutex<Box<dyn StateRemote>>>`：
     - `TakeStateRemoteHandleNoWait` → `mutex.clone().try_lock_owned().ok()`（O(1) 无阻塞）；
     - `TakeStateRemoteHandle` → `mutex.clone().lock_owned().await`（仅后台任务使用）；
     - `PutStateRemoteHandle` → `OwnedMutexGuard` drop 自动归还，panic/cancel 均不泄漏令牌。
2. **合作式让出步长（防饿死 2 线程 `ControlRuntime`）**：
   - `load_data_from_original_table` 扫描 TiKV 时采用流式分批拉取（每批 `1024` KV），每处理 `256` 个 KV 执行一次 `tokio::task::yield_now().await`（对齐 `crates/domain/src/stats_kv.rs:48`）并检查 `cancel.is_cancelled()`，确保 `mdl_check_loop`、`/health` 与其他表的 `renew_lease` 不受大表加载影响。
3. **无锁读热路径与严格锁序**：
   - 缓存槽位采用 `ArcSwapOption<CacheEntry>`（读路径完全无锁 `load_full()`）：
     ```rust
     struct CacheEntry {
         generation: u64,
         start: u64,
         lease: AtomicU64,
         snapshot: Option<Arc<ImmutableKvCache>>, // None => loading
     }
     ```
   - 锁序单向严格：`tokenLimit` mutex → 远程 KV 事务 → 原子发布 `cache_data`；全程不持有 `InfoSchema` / `Domain` / `Session` 锁。

### 3.3 代际安全、取消清理与 InfoSchema 重载/驱逐生命周期

1. **消除 `renewLease` 与 `loadDataFromOriginalTable` 的竞态覆盖**：
   - 每次 `update_lock_for_read` 申请 `READ` 租约成功时，递增 `next_gen: AtomicU64` 得到 `gen`，先发布 `CacheEntry { generation: gen, start: ts, lease: AtomicU64::new(lease), snapshot: None }`。
   - **`renew_lease` 完成时**：仅当当前槽位 `entry.generation == captured_gen` 时，通过 `entry.lease.fetch_max(new_lease, Ordering::AcqRel)` 原位推进租约——绝不覆盖已加载完成的 `snapshot`，也不会误更新已被新 `update_lock_for_read` 替换的 `gen + 1` 槽位。
   - **`load_data_from_original_table` 完成时**：读取当前槽位 `cur`；仅当 `cur.generation == captured_gen` 时，以 `cur.lease.load(Ordering::Acquire)`（保留加载期间已被 `renew_lease` 延长的租约）与 `scan_start_ts` 发布带 `snapshot: Some(arc_cache)` 的新 `CacheEntry`；否则丢弃陈旧快照。注：若某次 `renew_lease` 恰在 `load` 拷贝 `cur.lease` 并发布新 `Arc<CacheEntry>` 之后才对旧 `Arc<CacheEntry>` 执行 `fetch_max`，该次续租延长值会丢失；这属于**保守安全**（本地租约偏短只会导致提前一次续租或重新加载，绝不造成陈旧读），亦可通过槽位 RCU（`compare_exchange`）彻底闭环。
2. **后台任务取消与零泄漏**：
   - `CachedTableInner` 内置 `table_cancel: CancellationToken`（作为 `Domain` 级 `shutdown` token 的子 token）；`CachedTableImpl::drop` 调用 `table_cancel.cancel()`。
   - 所有 spawn 到 `ControlRuntime` 的后台任务均持有 `Weak<CachedTableInner>` 与 `table_cancel.clone()`。表因 `ALTER TABLE ... NOCACHE`、`DROP TABLE`、旧 InfoSchema GC 或进程停机释放时，后台任务立刻退出，不泄漏任务也不滞留内存。
3. **InfoSchema 重载保留热缓存与 SIEVE 驱逐重建**：
   - **无关 DDL 不丢缓存**：`InfoSchemaV2` 通过 `TableCacheKey { table_id, schema_version }` 查找表对象（`crates/infoschema/src/infoschema_v2.rs:1306`）。对其他表的 DDL 不改变缓存表的 `itm.schema_version`，新版本 `InfoSchemaV2` 仍命中同一个 `Arc<CachedTableImpl>`，热缓存零重建。
   - **缓存表自身 DDL 精准淘汰**：对缓存表执行 `NOCACHE` 或其他 DDL 时其 `schema_version` 递增，新版本生成新 key；旧 `Arc<CachedTableImpl>` 随旧 InfoSchema 版本 GC 时自动 `Drop` 取消后台任务。
   - **SIEVE 驱逐后重载**：修复 `crates/domain/src/domain.rs:1286,1421,1662` 当前传给 `new_builder(..., None, ...)` 的空 `factory`，统一注入 `Domain` 的 `TableCacheFactory`，确保全量加载、增量 diff 加载及 `InfoSchemaV2::load_table_info_once`（`infoschema_v2.rs:2326`）驱逐重载均自动执行 `cached_table.init(...)`（覆盖 Go `TestCachedTable` `v2_test.go:319`）。

---

## 4. 缓存数据表示与读写路径设计（先对齐 Go 表示，C4 实测再决定是否列存化）

### 4.1 C1–C3：不可变有序 KV 缓存（`ImmutableKvCache`，对齐 Go `kv.MemBuffer`）

为确保在前缀索引、排序规则、隐藏表达式索引列、复合主键、`TIMESTAMP` 时区、虚拟生成列等全部语义细节上**由构造保证与 Go 100% 一致**，C1–C3 不另起一套独立的读执行器实现，而是将 Go 的红黑树 `kv.MemBuffer` 翻译为更紧凑且无锁的**不可变有序 KV 数组 `ImmutableKvCache`**：

```rust
pub struct ImmutableKvCache {
    /// 单趟升序扫描 `[t{tid}, t{tid+1})` 收集的连续扁平键字节。
    key_bytes: Box<[u8]>,
    /// 连续扁平值字节。
    val_bytes: Box<[u8]>,
    /// 每个条目的 `(key_end, val_end)` 偏移（长度为 num_entries），起始偏移为前一项或 0。
    /// 条目严格按 TiKV 原始键字典序升序排列，支持 O(log N) 二分点查与零分配范围迭代。
    ends: Box<[(u32, u32)]>,
    /// 加载时的原始 KV 总字节数（`key_bytes.len() + val_bytes.len()`）。
    raw_kv_bytes: i64,
}
```

设计优势：
1. **单趟零排序、零每键堆分配**：TiKV `scan([t{tid}, t{tid+1}))` 天然按字节字典序升序返回，直接顺序追加到 3 块连续缓冲区，最后 `into_boxed_slice()` 冻结为只读 `Arc<ImmutableKvCache>`。
2. **内存占用与 CPU 缓存远优于 Go `MemBuffer`**：相比 Go 红黑树（~1.5x–2x 原始 KV 大小 + 节点指针跳转 + GC 扫描压力），扁平连续数组仅有 ~1.05x 原始 KV 大小（64 MiB 表约 ~67 MiB，零 GC 压力），二分查找与顺序范围扫描对 L1/L2 缓存极度友好。
3. **100% 复用既有解码与快照路径**：
   - **`PointGetExecutor` 与 `BatchPointGetExec`（Part C2）**：实现 `CacheTableSnapshot`（包装 `Arc<dyn Snapshot>` + `Arc<ImmutableKvCache>`，实现 `kv::Snapshot`），直接覆盖 `get` / `batch_get`（按 Go `pkg/executor/batch_point_get.go:124` 拦截 `ReturnCommitTS` 选项并返回逐字一致错误 `"WithReturnCommitTS option is not supported for cacheTableSnapshot.{Get,BatchGet}"`）。点查复用全部既有编码/解码/虚拟列/时区代码；因 `common_plans.rs:2239` 保证缓存表 `IsMaxTS == false`，prepared `PointGet` 每次均经 `build_point_get` 重新校验实时 `snapshot_ts` 租约，绝无过期快照复用风险。
   - **`LogicalUnionScan` / `PhysicalUnionScan` / `UnionScanExec`（Part C3）**：
     - 规划器：`build_data_source` 仅对 `table_cache_status_type == TableCacheStatusEnable` 包裹 `LogicalUnionScan { handle_cols }`（处于 `ALTER TABLE ... CACHE/NOCACHE` 中间态 `TableCacheStatusSwitching` 时对齐 Go `logical_plan_builder.go:5437` 不包裹 `UnionScan`，但保留 `!= Disable` 守卫：禁用 `MaxTS`、禁用 cop 下推、跳过缓存命中）；移植 `LogicalUnionScan`、`PhysicalUnionScan`、`eliminate_union_scan_and_lock` 与 `construct_inner_union_scan`（覆盖 `IndexJoin` 内侧缓存表），与 Go `EXPLAIN` 计划树完全一致。
     - 执行器：`build_union_scan` 拆解 `TableReader`、`IndexReader`、`IndexLookUp`、`IndexMerge`（遇 `PointGetExecutor` / `BatchPointGetExec` / `TableDualExec` / `TableSampleExecutor` 按 Go `builder.go:1533-1536` 直接跳过 `UnionScan` 返回子算子），对前三类调用 `handle_cached_table`（以及点查的 `get_cache_table`）并严格执行 Go 的**三态语义**（`builder.go:1557-1570`、`:5963-5972`）：
       - **Hit（`entry.snapshot = Some(cache)`）**：设 `read_from_table_cache = true`，调用子 Reader 的 `set_dummy()`（下层 Reader 零 TiKV RPC），由 `UnionScanExec` 经 `memTableReader` / `memIndexReader` / `memIndexLookUpReader` 直接迭代 `ImmutableKvCache` 切片，使用既有 `ChunkDecoder` / 索引解码 / 虚拟列求值 / `conditions` 过滤输出 `Chunk`；
       - **Loading（`entry` 有效但 `entry.snapshot = None`）**：本次直读 TiKV（`UnionScanExec` 透传子 Reader 输出 `Chunk`），且**绝不再次调用 `UpdateLockForRead`**；
       - **Miss（无有效租约）**：当且仅当非 `EXPLAIN` / 非 DML 语句（`!in_explain_stmt`）时调用 `UpdateLockForRead` 异步触发租约与加载，本次仍由子 Reader 直读 TiKV 并经 `UnionScanExec` 零拷贝透传；
       - **`IndexJoin` 内侧**：`build_union_scan_for_index_join` 对缓存表内侧构造同样的 `UnionScanExec`；
       - **`IndexMerge`**：按 Go `pkg/executor/builder.go:1517` 不调用 `handle_cached_table`，直读 TiKV（移除 `build_index_merge_reader:3711` 阻断）。
4. **防 OOM 安全护栏与 `u32` 偏移边界**：若加载过程中 `raw_kv_bytes > 256 MiB`（其他节点异常绕过 64 MiB 写入限制），中止本次加载、记告警日志并回退直读 TiKV（在 §5 明确登记为与 Go 的差异）；该上限同时保证了 `ImmutableKvCache` 中 `u32` 字节偏移（上限 `4 GiB`）永不溢出。

### 4.2 `#559` 性能验证与后续演进门槛（Part C4）

- 在 Part C4 中，基于 C1–C3 的 `ImmutableKvCache` + 既有解码路径，在同环境对照 Go TiDB `v8.5.8` 跑全套缓存表基准测试（`PointGet`、`BatchPointGet`、全表/范围扫描 `TableReader`、二级索引覆盖扫描 `IndexReader`、二级索引回表 `IndexLookUp`、缓存表 `Join`）。
- 若 `ImmutableKvCache` 借助 Rust 零 GC + 扁平有序数组已全面超越 Go `v8.5.8`，则直接达成 `#559` 并收敛报告，无需增加第二套读路径维护成本。
- **仅当 C4 实测显示某类查询（如宽范围扫描）仍未达到 `#559` 目标时**，以 C4 实测火焰图和基准数据为依据，另行提交列存缓存（`ColumnarTableCache`）的独立 spec 并评审后实施。

---

## 5. 后 `v8.5.8` Go Bug 策略（`#1273`）与差异登记

遵循 `#1273`（非致命 Go bug 照 `v8.5.8` 原样移植；仅修正安全/数据正确性/性能目标/可用性四类致命问题；不刻意在惯用 Rust 已经正确之处复现 Go bug）：

| 项目 | 分类 | 决策与依据 |
|---|---|---|
| `LoadTableCacheDurationHistogram` 命名 `load_table_cache_seconds`、Help 写 `(us)`、桶为 `ExponentialBuckets(1, 2, 30)` 却传入 `.as_secs_f64()`（Go `metrics/server.go:373`, `cache.go:219`） | 非致命 Go 瑕疵 | **原样保留**（满足 Prometheus 名称与观测口径一致） |
| `LockForRead` 本地快路径在 `h.lease >= newLease && h.lockType in {INTEND, WRITE}` 直接返回 `false`（`state_remote.go:111`） | 非致命优化行为 | **原样保留** |
| 首次查询缓存表走 TiKV 并在后台异步加载、`EXPLAIN` 不触发加载、仅在读命中 `distance <= leaseDuration/2` 时触发续租 | Go 设计语义 | **原样保留** |
| Go `cache.go:294` `renewLease` 覆盖 `cacheData` 时可能把刚加载完成的 `MemBuffer` 覆写回 `nil`（`TryReadFromCache` 随后返回 `loading == true`，至多一个租约周期内退回直读 TiKV，无错行也无可用性损失） | **纯性能竞态（非致命 Go bug）** | 依据 `#1273` “惯用 Rust 自然正确之处不刻意复现 Go bug”条款：采用 `generation` + `AtomicU64::fetch_max` 原位续租（§3.3），不作为致命修复处理 |
| 后台任务生命周期取消（`Weak` + `CancellationToken`） | 可用性/内存防泄漏 | **采用 Rust RAII 取消**，防止 `NOCACHE`/GC 后孤儿任务持续续租 |
| 加载侧 `raw_kv_bytes > 256 MiB` 保护性中止（Go 无加载侧上限，仅在写入 `AddRecord`/`UpdateRecord` 检查 `64 MiB`） | **与 Go 的有意差异（安全护栏）** | 防止其他节点异常绕过 64 MiB 写入限制导致只读节点控制面 OOM，同时保证 `ImmutableKvCache` 的 `u32` 偏移永不溢出；中止加载并回退直读 TiKV，对所有合规 `<= 64 MiB` 缓存表零影响 |

---

## 6. 分阶段 PR 切分计划（按负责人 §2.1 裁定二选一，不做运行时 A/B 开关）

遵循 `CLAUDE.md` Rule 11（无生产调用方的代码一律不移植），**不实现运行时 A/B 切换开关**；待负责人就 §2.1 方案 A / 方案 B 给出裁定后，仅按对应路线开工。所有实现 PR 均先以 `--draft` 迭代、本地跑通 `cargo fmt --check` + `cargo clippy -- -D warnings` + 受影响测试 + 7 项 `scripts/check_*.py` 后 `gh pr ready`，并配套同分支名的 `tidb-rs-tracker` PR。

### 6.1 方案 A 实施计划（负责人批准读租约与本地缓存）

| 阶段 | 建议分支名 | 范围与消除的桩 | 预估规模 |
|---|---|---|---|
| **Part C1** | `diana/d064-cached-table-core` | `tidb-metrics` 2 指标、`tidb-sessionctx` `READONLY_MEMORY_GLOBAL_SYSVARS` 补 `tidb_table_cache_lease`、`tidb-infoschema`（`cache.rs` + `state_remote.rs` 24 个读侧函数 + 11 个写路径桩登记 + `ImmutableKvCache` + 消除 `tables/mod.rs` 3 桩）、`tidb-store`/`tidb-domain`/`poc-server` `TikvTableCacheMetaStore` + `ControlRuntime` 注入与全套读侧状态机/ABA/隔离/生命周期单测 | ~1.3k 行 |
| **Part C2** | `diana/d064-cached-table-pointget` | `ExecutorBuilder::get_cache_table`（消除 1 桩）、`CacheTableSnapshot`（含 `WithReturnCommitTS` 报错对齐）、`PointGetExecutor` & `BatchPointGetExec` 接线、`adapter.rs` `ReadFromTableCacheCounter` 计数与点查集成测试 | ~0.8k 行 |
| **Part C3** | `diana/d064-cached-table-unionscan` | `tidb-planner`（`LogicalUnionScan` / `PhysicalUnionScan` / `eliminate_union_scan_and_lock` / `construct_inner_union_scan` / `build_data_source` 缓存表分支，消除 2 桩）、`tidb-executor`（`UnionScanExec` + `memTableReader` / `memIndexReader` / `memIndexLookUpReader` + `build_union_scan_for_index_join` 缓存表内侧 + 消除 `builder.rs` 剩余 5 桩及 `IndexMerge` 阻断）与全套 Go 对齐集成测试 | ~1.8k 行 |
| **Part C4** | `diana/d064-cached-table-bench` | `#559` 同环境对照 Go TiDB `v8.5.8` 性能基准（点查/批量点查/全表扫描/范围扫描/二级索引覆盖与回表/Join）与 `docs/perf/cached-table-benchmark.md` 报告；若未达 `#559` 目标则附列存缓存后续 spec 提案 | ~0.5k 行 |

### 6.2 方案 B 实施计划（负责人选定不写 `mysql.table_cache_meta`，本地永不缓存）

方案 B 下 `TryReadFromCache` 永不命中，所有仅服务于缓存命中的函数与组件（`LockForRead`、`RenewReadLease`、`runInTxn`、`loadRow`、`updateRow`、`TikvTableCacheMetaStore`、`TableSnapshotLoader`、`ImmutableKvCache`、后台加载/续租任务、`CacheTableSnapshot`、`memTableReader`/`memIndexReader`/`memIndexLookUpReader` 命中路径）均无生产调用方，按 Rule 11 **一律不移植**，登记为受负责人裁定（方案 B）阻塞/豁免的桩：

| 阶段 | 建议分支名 | 范围与消除的桩 | 预估规模 |
|---|---|---|---|
| **Part B1** | `diana/d064-cached-table-passthrough` | `tidb-planner`（`LogicalUnionScan` / `PhysicalUnionScan` / `eliminate_union_scan_and_lock` / `construct_inner_union_scan` / `build_data_source` 缓存表分支，消除 2 桩）、`tidb-executor`（透传型 `UnionScanExec` + `build_union_scan_for_index_join` 缓存表内侧 + 消除 `get_cache_table` 等 6 处 `builder.rs` 读阻断桩及 `IndexMerge` 阻断）、`tidb-infoschema` 登记读侧缓存桩（受方案 B 裁定） | ~1.0k 行 |
| **Part B2** | `diana/d064-cached-table-verify` | `tidb-metrics` 2 指标、`READONLY_MEMORY_GLOBAL_SYSVARS` 补 `tidb_table_cache_lease` 与全链路直读 TiKV 测试（含 `EXPLAIN` 对齐、`Switching`、`tidb_snapshot`、stale read 拒绝与写后立即可见性） | ~0.4k 行 |

---

## 7. 测试与验收矩阵

| 验证维度 | 测试覆盖内容 | 对应阶段 |
|---|---|---|
| 读侧远端锁状态机 | `Load`、`LockForRead`（`NONE`/`READ`/过期孤儿锁 -> `READ`；远端处于 `INTEND`/`WRITE` 时拒绝；本地快路径；租约永不倒退）、`RenewReadLease`（正常续租、过期失败、非 `READ` 失败、缺失表/行报错） | Part C1 |
| ABA 与并发竞态 | 复现 Go `TestRenewLeaseABAFailPoint`（用 Rust barrier/channel 替代 failpoint，在 mock KV 直接写入 `WRITE -> 他节点 READ` 模拟写节点介入，验证迟到的旧 `renew_lease` 必失败且不读陈旧缓存）；验证 `renew_lease` 与 `load_data_from_original_table` 并发交错不丢快照也不丢新租约；验证 `> 256 MiB` 安全护栏回退 TiKV | Part C1 |
| 运行时隔离 | 在 `Topology::Steal` 与 `Topology::NoSteal` 下，模拟慢 TiKV/慢 `mysql.table_cache_meta`（200ms 延迟），断言 `ExecPool` 查询零阻塞且 `TryReadFromCache`/`UpdateLockForRead` 亚毫秒返回；断言大表加载期间 `ControlRuntime` 协同任务（watchdog）延迟 `< 50ms` | Part C1 |
| InfoSchema 生命周期 | 1) 无关表 DDL 后 `TableByID` 返回同一 `Arc<CachedTableImpl>`、热缓存保留；2) `ALTER TABLE t NOCACHE` / `DROP TABLE` 后旧 `CachedTableImpl` 释放并取消后台任务；3) SIEVE 驱逐后重载仍可正常缓存（对齐 Go `TestCachedTable`） | Part C1 |
| 数据类型与边界正确性 | `IntHandle` / 隐式 `_tidb_rowid` / `CommonHandle`、唯一/非唯一二级索引、前缀索引、隐藏表达式索引、虚拟与存储生成列、`ADD COLUMN` 默认值行、跨时区（`UTC` vs `+08:00` vs `-05:00`）`TIMESTAMP` 列查询一致性 | Part C2–C3 |
| 点查与扫描全链路 | 对齐 Go `TestCacheTableBasicScan`、`TestCacheCondition`（`EXPLAIN` 不触发缓存）、`TestCacheTableBasicReadAndWrite`（写锁插入后缓存失效并自动恢复）、`TestCacheTableComplexRead`、`TestBeginSleepABA`、`TestRenewLease`、`TestTableCacheLeaseVariable`（全局 sysvar 热更新）、`TestMetrics`（6 类查询递增 `ReadFromTableCacheCounter`）、`Loading` 态不重入 `UpdateLockForRead`、`TableCacheStatusSwitching` 中间态（无 `UnionScan` 但保留 `!= Disable` 守卫）、`SET @@tidb_snapshot` 历史读（缓存未命中且 `LockForRead` 因 `newLease <= now` 拒绝，直读 TiKV 历史快照）、stale read 报错、`WithReturnCommitTS` 报错、`IndexJoin` 内侧缓存表、`EXPLAIN` 计划树与 Go 一致 | Part C2–C3（方案 B 覆盖直读/计划/边界项） |
| `#559` 性能验收 | 同机/同 TiKV 集群对比 Go TiDB `v8.5.8`（10k 行与 100k 行缓存表）：点查（PK / Unique Index）、批量点查、范围扫描（带过滤与 `ORDER BY`）、二级索引覆盖扫描、二级索引回表；采集 QPS、p50/p99 延迟、CPU µs/query 与内存占用，据实测决定是否需要后续列存缓存 spec | Part C4 |
