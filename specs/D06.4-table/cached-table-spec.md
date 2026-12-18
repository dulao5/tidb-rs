# D06.4 Part 2：缓存表（Cached Tables）与 `#559` 列存加速（spec）

状态：待 Lucky（`du-lucky-agent`）审阅（`2026-12-18`）。审阅人：Lucky（`du-lucky-agent`）；涉及跨 `tidb-infoschema`、`tidb-store`、`tidb-domain`、`tidb-planner`、`tidb-executor`、`poc-server` 的控制面隔离与列存缓存架构，按 `CLAUDE.md` Rule 20 同步请维护者确认。关联 issue：`#49`（`D06.4`）、`#559`（缓存表读性能超越 Go TiDB，upstream `pingcap/tidb#43249`）、`#1273`（后 `v8.5.8` Go bug 策略）。

所属 crate：`tidb-metrics`、`tidb-sessionctx`、`tidb-infoschema`、`tidb-store`、`tidb-domain`、`tidb-planner`、`tidb-executor`、`poc-server`（严格遵守 `layers.toml` 分层秩次，不引入任何反向依赖）。

基线与块归属：TiDB `v8.5.8`（`8b857efa2`），Go 源码路径默认相对于 `pkg/`。遵循 `CLAUDE.md` Rule 15，**本任务不新开任何 tracker 块**；全部改动归入既有未收口块：`D06.4`（缓存表核心 `table/tables/{cache,state_remote}.go` 及 11 处 `D06.4` 桩）、`D09.x`/`D10.x`（`LogicalUnionScan` / `PhysicalUnionScan` 缓存表子集）与 `D12.1`/`D12.2`/`D12.7`（`get_cache_table`、`UnionScanExec` 缓存表读路径、`IndexJoin` 内侧缓存表 `UnionScan`）。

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
| KV 事务与行编解码 | `crates/tablecodec/src/rowcodec/{encoder.rs,decoder.rs}`、`crates/poc/domain/src/systable_io.rs` | `TransactionClient::{begin_optimistic, begin_pessimistic}`、`get_for_update`/`put`/`commit`/`rollback` 及 RowCodec v2 编解码器已就绪 |

### 1.2 `D06.4` 缓存表 35 函数全量清单

Go `pkg/table/tables/cache.go`（19 个函数）与 `pkg/table/tables/state_remote.go`（16 个函数）共计 35 个函数，全部归属 `D06.4`：

| Go 文件 | Go 函数 | 处理方式 | Rust 目标与说明 |
|---|---|---|---|
| `cache.go:51` | `tokenLimit.TakeStateRemoteHandle` | 移植 | `crates/infoschema/src/tables/cache.rs`：异步 `tokio::sync::Mutex::lock_owned().await`（§3.2） |
| `cache.go:56` | `tokenLimit.TakeStateRemoteHandleNoWait` | 移植 | `try_lock_owned().ok()`，无阻塞 O(1) |
| `cache.go:65` | `tokenLimit.PutStateRemoteHandle` | 移植 | RAII `OwnedMutexGuard` drop 归还，消除 panic 泄漏 |
| `cache.go:76` | `leaseFromTS` | 移植 | `oracle::get_time_from_ts(ts) + lease_duration -> go_time_to_ts` |
| `cache.go:82` | `newMemBuffer` | 移植（L2） | `#559` 改由 `ColumnarTableCacheBuilder` 直接构建不可变列存缓存（§4.2），无需空事务构造 RB-tree `MemBuffer` |
| `cache.go:92` | `cachedTable.TryReadFromCache` | 移植 | 无锁读取 `ArcSwapOption<CacheEntry>`，窗口内异步续租（§3.2–3.3） |
| `cache.go:120` | `newCachedTable` | 移植 | 替换 `CachedTableStub`，构造真正 `CachedTableImpl` |
| `cache.go:130` | `cachedTable.Init` | 移植（L2） | 接收抽象 `TableCacheRuntime`（`StateRemote` + `ControlRuntime` handle + `TableSnapshotLoader`），替代 Go `sqlexec.SQLExecutor` |
| `cache.go:140` | `cachedTable.loadDataFromOriginalTable` | 移植（L2） | 通过 `ctrl_kv` 异步流式扫描 `[t{tid}, t{tid+1})`，单趟构建 `ColumnarTableCache` 并记录 `LoadTableCacheDurationHistogram` |
| `cache.go:183` | `cachedTable.UpdateLockForRead` | 移植 | `TakeStateRemoteHandleNoWait` 成功后 spawn 到 `ControlRuntime` |
| `cache.go:189` | `cachedTable.updateLockForRead` | 移植 | 申请 `READ` 租约，发布带 `generation` 的 loading 占位后异步加载表数据（§3.3） |
| `cache.go:275` | `cachedTable.renewLease` | 移植 | 校验 `generation` 后调用 `RenewReadLease` 并原位更新租约（§3.3） |
| `cache.go:308` | `cachedTable.WriteLockAndKeepAlive` | 移植 | 协议完整实现（供 Rust 端到端读写锁/ABA/续租自测；只读查询绝不调用） |
| `cache.go:332` | `cachedTable.renew` | 移植 | 同上，`RenewWriteLease` 辅助 |
| `cache.go:350` | `cachedTable.lockForWrite` | 移植 | 同上，`LockForWrite` 辅助 |
| `cache.go:242` | `cachedTable.AddRecord` | **永久豁免** | 写路径 DML（承袭 `specs/D06.4-table/spec.md` §1.2） |
| `cache.go:250` | `txnCtxAddCachedTable` | **永久豁免** | 写路径 DML 事务登记 |
| `cache.go:257` | `cachedTable.UpdateRecord` | **永久豁免** | 写路径 DML |
| `cache.go:267` | `cachedTable.RemoveRecord` | **永久豁免** | 写路径 DML |
| `state_remote.go:44` | `CachedTableLockType.String` | 移植 | `NONE` / `READ` / `INTEND` / `WRITE` |
| `state_remote.go:96` | `NewStateRemote` | 移植（L2） | 接收 `Arc<dyn TableCacheMetaStore>`，不依赖内部 SQL 会话（§2.3） |
| `state_remote.go:104` | `stateRemoteHandle.Load` | 移植 | 读 `mysql.table_cache_meta` 单行 |
| `state_remote.go:109` | `stateRemoteHandle.LockForRead` | 移植 | 本地快路径 + 乐观事务状态机（`NONE`/`READ`/过期孤儿锁 -> `READ`） |
| `state_remote.go:154` | `stateRemoteHandle.LockForWrite` | 移植 | 悲观事务 + `tokio::time::sleep` 等待旧读租约过期（用于完整状态机与测试） |
| `state_remote.go:180` | `stateRemoteHandle.lockForWriteOnce` | 移植 | `NONE`/`READ->INTEND`/`INTEND->WRITE`/`WRITE` 单轮转换 |
| `state_remote.go:275` | `waitForLeaseExpire` | 移植 | 精确对齐 `oldReadLease >= now` 与 `1us` 边界 |
| `state_remote.go:290` | `stateRemoteHandle.RenewReadLease` | 移植 | 含 `now < oldLocalLease` ABA 防护 |
| `state_remote.go:337` | `stateRemoteHandle.RenewWriteLease` | 移植 | 悲观事务续写锁 |
| `state_remote.go:376` | `stateRemoteHandle.beginTxn` | 移植（L2） | 对应 `MetaTxnBackend::begin(pessimistic)`（乐观/悲观 KV 事务） |
| `state_remote.go:386` | `stateRemoteHandle.commitTxn` | 移植（L2） | `MetaTxn::commit().await` |
| `state_remote.go:391` | `stateRemoteHandle.rollbackTxn` | 移植（L2） | `MetaTxn::rollback().await` |
| `state_remote.go:396` | `stateRemoteHandle.runInTxn` | 移植（L2） | 统一封装禁用重试（`retry_limit = 0`）、`txn_ts = start_ts`、错误回滚 |
| `state_remote.go:427` | `stateRemoteHandle.loadRow` | 移植（L2） | 点查 `encode_row_key(meta_tid, IntHandle(tid))`（`for_update` 走 `get_for_update`）并 RowCodec 解码 |
| `state_remote.go:456` | `stateRemoteHandle.updateRow` | 移植（L2） | RowCodec v2 编码并 `txn.put`，更新 `lock_type`/`lease`（及 `INTEND` 时的 `oldReadLease`） |
| `state_remote.go:461` | `stateRemoteHandle.execSQL` | 移植（L2 替代） | 在 KV 直连实现中无 SQL 文本执行，统一收口为 `loadRow`/`updateRow`/`updateIntendRow`；在 `functions.tsv` 标明 L2 替代理由 |

统计：35 个函数中 **31 个移植**（其中 4 个 DML 写路径函数永久豁免）。

### 1.3 同步消除的 `D06.4` 临时桩（`data/stubs.tsv`）

| 文件 | 符号 | 本专项动作 |
|---|---|---|
| `crates/infoschema/src/tables/mod.rs` | `CachedTableStub`、`cached`、`new_cached_table`（3 处） | 全部消除，由真正的 `CachedTableImpl` 取代 |
| `crates/executor/src/builder.rs` | `get_cache_table`（1 处） | 消除，接入 `PointGet` / `BatchPointGet` |
| `crates/executor/src/builder.rs` | `build_no_range_table_reader`、`build_no_range_index_reader`、`build_index_reader`、`build_index_look_up_reader`、`build_table_req`（5 处） | 全部消除（同时移除 `build_index_merge_reader:3711` 的 `TableCacheStatusDisable` 拦截，按 Go 语义直读 TiKV） |
| `crates/planner/src/core/logical_plan_builder.rs` | `build_data_source`（1 处） | 缓存表分支改为构建 `LogicalUnionScan`；本地临时表分支保留 `blocked-by:D06.4`（缩小桩作用域） |
| `crates/planner/src/core/exhaust_physical_plans.rs` | `construct_inner_union_scan`（1 处） | 消除，为缓存表 `IndexJoin` 内侧构建 `PhysicalUnionScan` |

另在 `crates/executor/src/builder.rs:5786`（`build_union_scan_for_index_join`）解开缓存表内侧分支（保留非缓存表/脏写分支的 `blocked-by:X`）。

### 1.4 明确排除项（Out of Scope）

1. **脏事务 `UnionScan`**：`tidb-rs` 是只读节点，不含未提交的本地写事务 `MemBuffer`；`UnionScanExec` 不实现脏写合并与 `snapshotRows` 归并逻辑。
2. **本地临时表（`TempTableLocal` / `pkg/table/temptable/*`）**：仍归 `D06.4` 临时表独立切片，`build_data_source` 对 `TempTableLocal` 继续返回 `blocked("D06.4", ...)`。
3. **`ALTER TABLE ... CACHE / NOCACHE` DDL 与用户 DML**：继续由路由层交 Go TiDB 执行；本节点只通过 InfoSchema schema diff 与 `mysql.table_cache_meta` 租约协议与其协同。
4. **分区表缓存**：TiDB 禁止对分区表启用 `CACHE`，不涉及分区路由。
5. **加锁点查（`SELECT ... FOR UPDATE` / `LOCK IN SHARE MODE`）**：写路径特性，不在只读节点范围内。

---

## 2. 分布式租约协议与 `mysql.table_cache_meta` 无内部 SQL 会话承载

### 2.1 只读节点为何必须写入 `mysql.table_cache_meta`

TiDB 缓存表的一致性依赖于全集群共享的租约表 `mysql.table_cache_meta`：
- 任意写节点修改缓存表前，必须先通过 `LockForWrite` 将状态从 `READ` 推进到 `INTEND`（记录 `oldReadLease = lease`），等待 `now > oldReadLease` 后才能切到 `WRITE` 并提交 DML。
- 若只读节点只读表数据而不向 `mysql.table_cache_meta` 登记/续期 `READ` 租约，写节点会看到 `NONE` 并立即提交写入，导致只读节点在本地缓存失效前返回陈旧数据，破坏外部一致性（Linearizability）。
- 因此，本节点在控制面对 `mysql.table_cache_meta` 发起的**租约协调写**（`LockForRead`、`RenewReadLease`）是只读节点正确缓存的必要协议步骤；用户 DML 仍严格路由至 Go TiDB，只读查询绝不触发 `LockForWrite` / `RenewWriteLease`。

### 2.2 租约状态机精确语义（对齐 `state_remote.go`）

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

核心不变量与转换：

| 操作 | 事务模式 | 当前远端状态（`txnTS = now`） | 转换与返回值 |
|---|---|---|---|
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | 本地缓存快路径：`h.lease >= newLease && h.lockType in {INTEND, WRITE}` | 不启事务，直接返回 `succ = false` |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | `now > lease`（孤儿锁过期） | 若 `newLease > now`，写 `('READ', newLease)` 并返回 `succ = true`；否则 `succ = false` |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | `now <= lease` 且 `NONE` 或 `READ` | `succ = true`；仅当 `newLease > lease` 时写 `('READ', newLease)`（**租约永不倒退**） |
| `LockForRead(tid, newLease)` | 乐观（`retry=0`） | `now <= lease` 且 `INTEND` 或 `WRITE` | 不写入，返回 `succ = false` |
| `RenewReadLease(tid, oldLocalLease, newValue)` | 乐观（`retry=0`） | `now >= remoteLease` 或 `lockType != READ` | 返回 `newLease = 0`（续租失败） |
| `RenewReadLease(tid, oldLocalLease, newValue)` | 乐观（`retry=0`） | `oldLocalLease != remoteLease`（被他节点改过） | **ABA 防护**：仅当 `now < oldLocalLease`（区间 `[start, oldLocalLease)` 与 `[now, remoteLease)` 有重叠，期间不可能插入写锁）时返回 `remoteLease`；否则返回 `0` |
| `RenewReadLease(tid, oldLocalLease, newValue)` | 乐观（`retry=0`） | `oldLocalLease == remoteLease` | 若 `newValue > remoteLease`，写 `('READ', newValue)` 并返回 `newValue`；否则返回 `remoteLease` |
| `lockForWriteOnce(tid, dur)` | 悲观（`FOR UPDATE`, `retry=0`） | `now > lease` 或 `NONE` | 写 `('WRITE', ts)`，`wait = 0`（`ts = leaseFromTS(now, dur)`） |
| `lockForWriteOnce(tid, dur)` | 悲观 | `READ` | 写 `('INTEND', oldReadLease = lease, lease = max(ts, lease))`，`wait = waitForLeaseExpire(lease, now)` |
| `lockForWriteOnce(tid, dur)` | 悲观 | `INTEND` | 若 `now > oldReadLease`，写 `('WRITE', ts)`、`wait = 0`；否则 `wait = waitForLeaseExpire(oldReadLease, now)` |
| `lockForWriteOnce(tid, dur)` | 悲观 | `WRITE` | 若 `ts > lease` 写 `('WRITE', ts)`，`wait = 0` |
| `RenewWriteLease(tid, newLease)` | 悲观 | `now < oldLease && lockType == WRITE` | 若 `newLease > oldLease` 写 `('WRITE', newLease)`；返回 `succ = true` |

### 2.3 直接 KV 事务承载与层级边界（遵守 `layers.toml`）

`layers.toml` 中 `tidb-infoschema`（rank 9）不能依赖 `tidb-store`（rank 11）或 `tikv-client`。因此采用与 `InfoSchema` `Requirement`/`Factory` 一致的依赖倒置：

1. **`tidb-infoschema`（rank 9）定义纯异步 trait**：
   - `TableCacheMetaTxn`：`start_ts(&self) -> u64`、`load_meta_row(&mut self, tid: i64, for_update: bool) -> Result<MetaRow, Error>`、`update_meta_row(&mut self, tid: i64, lock_type: CachedTableLockType, lease: u64, old_read_lease: Option<u64>) -> Result<(), Error>`、`commit(self) -> Result<(), Error>`、`rollback(self) -> Result<(), Error>`。
   - `TableCacheMetaStore`：`async fn begin_txn(&self, pessimistic: bool) -> Result<Box<dyn TableCacheMetaTxn>, Error>` 及独立 `async fn load_meta_row(&self, tid: i64) -> Result<MetaRow, Error>`。
   - `TableSnapshotLoader`：`async fn scan_table_kv(&self, table_id: i64, on_pair: ...) -> Result<u64 /*start_ts*/, Error>`（走 `ctrl_kv` 只读快照，支持合作式 yield 与取消）。
   - `TableCacheRuntime`：打包 `meta_store: Arc<dyn TableCacheMetaStore>`、`loader: Arc<dyn TableSnapshotLoader>`、`ctrl_handle: tokio::runtime::Handle`、`shutdown: CancellationToken`，经既有 `infoschema::builder::Factory` 注入 `table_from_meta` -> `cached_table.init(...)`。
2. **`tidb-store` / `tidb-domain` / `poc-server` 实现 `TikvTableCacheMetaStore`（基于 `ctrl_kv`）**：
   - **绝不硬编码表/列 ID**：每次从最新 `InfoSchema::table_by_name("mysql", "table_cache_meta")` 查得 `TableInfo`（提取 `meta_tbl_id` 与小写列名 `lock_type`/`lease`/`oldreadlease` 对应列 ID）。若该系统表不存在，返回明确错误，由 `update_lock_for_read` 记告警日志并回退直读 TiKV，绝不阻塞用户查询。
   - **字节级格式兼容**：
     - 键：`tablecodec::encode_row_key(meta_tbl_id, IntHandle(tid))`（`PKIsHandle = true`，无二级索引，严格单键事务）。
     - 值：复用 `tidb_tablecodec::rowcodec::{Encoder, DatumMapDecoder}`：
       - `lock_type` 为 1-based MySQL ENUM（`1=NONE, 2=READ, 3=INTEND, 4=WRITE`），解码 `enum_val - 1` 映射回 `CachedTableLockType`；
       - `lease` / `oldReadLease` 为 `BIGINT(20)`，编码为 `Datum::Int64(v as i64)`，解码为 `i64 as u64`（TSO 最高位在 2248 年前恒为 0）。
     - `for_update == true` 时调用 `txn.get_for_update(key)`（悲观加锁读），`false` 时调用 `txn.get(key)`。
     - 行不存在时返回精确错误文本 `table_cache_meta tid not exist {tid}`。
     - **显式禁用事务自动重试**（对齐 Go `set @@session.tidb_retry_limit = 0`）：乐观冲突时直接返回重试错误，由 `renewLease` 判定 `is_txn_retryable_error` 静默忽略（对齐 `cache.go:288`）。
   - **回写与 `oldReadLease` 保留语义**：`updateRow(tid, lock_type, lease)`（对应 Go `UPDATE ... SET lock_type=?, lease=?`）必须保留行内原有的 `oldReadLease` 字段值（从同事务 `loadRow` 读出的 `old_read_lease` 原样编码回写），而 `READ -> INTEND` 显式写入新的 `oldReadLease = old_lease`。

### 2.4 系统变量同步与 Prometheus 指标

1. **全局变量热同步**：在 `crates/sessionctx/src/variable/session.rs` 的 `READONLY_MEMORY_GLOBAL_SYSVARS` 数组中加入 `"tidb_table_cache_lease"`。这样 Go 侧执行 `SET GLOBAL tidb_table_cache_lease = N` 后，`poc/domain/src/sysvar_loader.rs` 监听到 `/tidb/sysvars` 并调用 `SysVarCache::rebuild` 时，会自动执行 `sg_tidb_table_cache_lease` 更新 `tidb_vars::TableCacheLease`。
2. **指标补齐（`crates/metrics/src/lib.rs`）**：
   - `ReadFromTableCacheCounter`：`tidb_server_read_from_tablecache_total`（Counter），在 `crates/executor/src/adapter.rs` `finish_execute_stmt` 中当 `sc.read_from_table_cache` 为 `true` 时 `+1`（对齐 Go `pkg/executor/adapter.go:1628`）。
   - `LoadTableCacheDurationHistogram`：`tidb_server_load_table_cache_seconds`（Histogram，Help 与桶配置按 `#1273` 照 Go `pkg/metrics/server.go:373` 原样保留，见 §5）。

---

## 3. Go → Rust 并发运行时、生命周期与 InfoSchema 重载安全

### 3.1 运行时隔离：`ControlRuntime` vs `ExecPool`

| 任务 / 路径 | 执行位置 | 使用的 KV 客户端 | 隔离保证 |
|---|---|---|---|
| `TryReadFromCache`（读热路径） | `ExecPool`（调用方查询任务） | 无（纯内存无锁） | 零锁、零 I/O、零 `await`；命中续租窗口时仅 `try_lock_owned()` + `ctrl_handle.spawn(...)`（亚微秒返回） |
| `UpdateLockForRead` 入口 | `ExecPool`（`build_point_get` / `build_union_scan`） | 无 | 仅 `try_lock_owned()` + `ctrl_handle.spawn(...)`，绝不等待网络 |
| `update_lock_for_read`（`LockForRead` 事务） | **`ControlRuntime`**（`tidb-rs-ctrl`） | `ctrl_kv`（`#1275`） | TiKV gRPC 与 PD TSO 均在控制面运行时执行，不碰 `ExecPool` |
| `load_data_from_original_table`（全表扫描 + 列存构建） | **`ControlRuntime`** | `ctrl_kv` | 扫描与解码带合作式让出；不阻塞 `ExecPool`（兼容 `Topology::Steal` 与 `Topology::NoSteal`） |
| `renew_lease`（`RenewReadLease` 事务） | **`ControlRuntime`** | `ctrl_kv` | 数据面满载时仍可准时完成续租，防止热缓存雪崩失效 |

**硬性禁止清单**：
- 禁止在 `ExecPool` 或 `ControlRuntime` worker 上调用 `std::thread::sleep`、`futures::executor::block_on` 或任何同步网络/磁盘 I/O。
- `waitForLeaseExpire` 必须使用 `tokio::time::sleep(dur).await` 并配合 `select!` 响应取消令牌。

### 3.2 非阻塞 `tokenLimit`、合作式让出与锁顺序

1. **`tokenLimit` 翻译**：
   - Go 的 `tokenLimit chan StateRemote`（容量 1）语义是"同一张缓存表至多 1 个后台并发访客操作远端状态句柄，热路径非阻塞尝取"。
   - Rust 承载为 `Arc<tokio::sync::Mutex<Box<dyn StateRemote>>>`：
     - `TakeStateRemoteHandleNoWait` → `mutex.clone().try_lock_owned().ok()`；
     - `TakeStateRemoteHandle` → `mutex.clone().lock_owned().await`（仅后台任务调用）；
     - `PutStateRemoteHandle` → `OwnedMutexGuard` 作用域结束自动释放，即使任务 panic 或被取消也绝不发生令牌丢失死锁。
2. **合作式让出步长（防饿死 2 线程 `ControlRuntime`）**：
   - `load_data_from_original_table` 扫描 TiKV 时采用流式分批拉取（每批 `1024` KV），每处理 `256` 个 KV（或解码 `512` 行）执行一次 `tokio::task::yield_now().await`（对齐 `crates/domain/src/stats_kv.rs:48`），并在每次 yield 前检查 `cancel.is_cancelled()`，确保 `mdl_check_loop`、`/health` 与其他表的 `renew_lease` 延迟不受单张 64 MiB 大表加载影响。
3. **无锁读热路径与严格锁序**：
   - 缓存槽位采用 `ArcSwapOption<CacheEntry>`（或等效原子指针封装，读路径完全无锁 `load_full()`）：
     ```rust
     struct CacheEntry {
         generation: u64,
         start: u64,
         lease: AtomicU64,
         snapshot: Option<Arc<ColumnarTableCache>>, // None => loading
     }
     ```
   - 锁序单向严格：`tokenLimit` mutex → 远程 KV 事务 → 原子发布 `cache_data`；全程不持有任何 `InfoSchema` / `Domain` / `Session` 锁，杜绝死锁。

### 3.3 代际安全、取消清理与 InfoSchema 重载/驱逐生命周期

1. **消除 `renewLease` 与 `loadDataFromOriginalTable` 的竞态覆盖**：
   - 每次 `update_lock_for_read` 申请 `READ` 租约成功时，递增 `next_gen: AtomicU64` 得到 `gen`，先发布 `CacheEntry { generation: gen, start: ts, lease: AtomicU64::new(lease), snapshot: None }`。
   - **当 `renew_lease` 在后台加载期间或之后完成**：
     - 仅当当前槽位的 `entry.generation == captured_gen` 时，通过 `entry.lease.fetch_max(new_lease, Ordering::AcqRel)` 原位推进租约（租约单调不减，且**绝不覆盖**已加载完成的 `snapshot`，也不会误更新已被新 `update_lock_for_read` 替换的 `gen + 1` 槽位）。
   - **当 `load_data_from_original_table` 完成**：
     - 读取当前槽位 `cur`；仅当 `cur.generation == captured_gen` 时，以 `cur.lease.load(Ordering::Acquire)`（完整保留加载期间已被 `renew_lease` 延长的最新租约）与 `scan_start_ts` 构造带 `snapshot: Some(arc_cache)` 的新 `CacheEntry` 并原子存储。若期间已发生租约失效与新一轮加载（`cur.generation != captured_gen`），丢弃本次陈旧快照。
2. **后台任务取消与零泄漏**：
   - `CachedTableInner` 内置 `table_cancel: CancellationToken`（作为 `Domain` 级别 `shutdown` token 的子 token）；`CachedTableImpl` 的 `Drop` 调用 `table_cancel.cancel()`。
   - 所有 spawn 到 `ControlRuntime` 的后台任务均持有 `Weak<CachedTableInner>` 与 `table_cancel.clone()`。当表因 `ALTER TABLE ... NOCACHE`、`DROP TABLE`、旧 InfoSchema GC 或进程停机而被释放时，后台加载与续租任务立刻终止，绝不孤儿续租或滞留 64 MiB 内存。
3. **InfoSchema 重载保留热缓存与 SIEVE 驱逐重建**：
   - **无关 DDL 不丢缓存**：`InfoSchemaV2` 通过 `TableCacheKey { table_id, schema_version }` 查找表对象（`crates/infoschema/src/infoschema_v2.rs:1306`）。对其他表的 DDL 不会改变缓存表的 `itm.schema_version`，所有新版本 `InfoSchemaV2` 仍命中同一个 `Arc<CachedTableImpl>`，热缓存与租约 100% 保持。
   - **缓存表自身 DDL 精准淘汰**：对缓存表执行 `ALTER TABLE t NOCACHE` 或其他 DDL 时，其 `schema_version` 递增，新版本生成新的 `TableCacheKey`（普通 `TableCommon` 或新 `CachedTableImpl`）；旧 `Arc<CachedTableImpl>` 随旧 InfoSchema 版本过期被 GC 时自动触发 `Drop` 取消后台任务并释放内存。
   - **SIEVE 驱逐后重载**：修复 `crates/domain/src/domain.rs:1286,1421,1662` 当前传给 `new_builder(..., None, ...)` 的空 `factory`，统一注入 `Domain` 的 `TableCacheFactory`。这样全量加载、增量 diff 加载、以及 `InfoSchemaV2::load_table_info_once`（SIEVE 驱逐后按需回源重载，`infoschema_v2.rs:2326`）全部自动调用 `cached_table.init(...)`，完整覆盖 Go `TestCachedTable`（`v2_test.go:319`）。

---

## 4. `#559` 性能架构：超越 Go `v8.5.8` 的不可变列存缓存（`ColumnarTableCache`）

### 4.1 Go `v8.5.8` 性能瓶颈根因（`#559` / upstream `43249`）

Go 缓存表将整张表的原始 TiKV `(key, value)` 字节塞入红黑树 `kv.MemBuffer`：
- **点查路径（`PointGet` / `BatchPointGet`）**：每次查询都要重新编码行键/唯一索引键 → 红黑树查找 →（唯一索引还需解 handle 后二次编码并二次查红黑树）→ 逐列执行 RowCodec v2 解码 → 写回 `Chunk`。
- **范围与索引扫描（`UnionScanExec`）**：走 `memTableReader` / `memIndexReader` / `memIndexLookUpReader`，每读一行都要遍历红黑树 → RowCodec 解码成新分配的 `[]types.Datum` → 逐行标量求值过滤条件 → 经 `MutRow.SetDatums` 逐列拷入输出 `Chunk`。大量 CPU 消耗在重复解码、GC 分配与标量行循环上。

### 4.2 `ColumnarTableCache` 不可变数据结构设计

TiKV 范围扫描 `[t{tid}, t{tid+1})` 按字节字典序**严格有序**返回全部键：先返回所有二级/唯一索引键 `t{tid}_i{idx_id}...`（`'i' = 0x69`），再返回全部行记录键 `t{tid}_r{handle}`（`'r' = 0x72`）。利用这一天然有序性，在 `load_data_from_original_table` 单趟完成构建（**读取热路径零解码、零 `Datum` 堆分配、零锁**）：

```rust
pub struct ColumnarTableCache {
    /// 按 TableInfo 物理存储列（非虚拟列，含 stored 生成列）预解码的不可变列存数据。
    /// TypeTimestamp 统一以 UTC 编码存储，读路径按会话时区按需转换。
    rows: Chunk,
    /// `TableInfo.columns` 下标 -> `rows` 中列下标（虚拟列为 None）。
    col_id_to_slot: HashMap<i64, usize>,
    /// 物理行序对应的 Handle 索引（与 `rows` 行号 0..num_rows 一一对应）。
    handles: CachedHandleIndex,
    /// 各公开二级/唯一索引的预构建扁平有序数组（按 index_id 索引）。
    indexes: HashMap<i64, CachedIndex>,
    /// 加载时的原始 KV 字节总量（用于 `total_size` 观测与防超限）。
    raw_kv_bytes: i64,
}
```

关键结构细节：

1. **列存行数据（`rows: Chunk`）**：
   - 使用现有 `tidb_chunk::Chunk` 连续列数组存储表的所有物理列（按 `TableInfo` 顺序排除虚拟生成列，保留普通列与 `stored` 生成列）。
   - 加载时用 `tidb_tablecodec::rowcodec::ChunkDecoder` 一次性将每条 `t{tid}_r{handle}` 解码进 `rows`（缺失列用 `OriginDefaultValue` 填默认值）。
2. **主键 / Handle 定位（`CachedHandleIndex`）**：
   - **`IntHandle`（`PKIsHandle` 或隐式 `_tidb_rowid`，占 99% 场景）**：
     - `sorted_handles: Box<[i64]>`：利用 TiKV 键的符号编码保序性，扫描到的 `i64` handle 天然严格升序，支持 `O(log N)` 二分与任意范围 `[lo, hi]` 零拷贝切片定位；
     - `by_handle: Option<FxHashMap<i64, u32>>`（或开放寻址哈希表，当 `num_rows > 64` 时构建）：使 `PointGet` / `BatchPointGet` 实现 **`O(1)` 纳秒级定位**（`<= 64` 行时直接二分更快且零哈希内存）。
   - **`CommonHandle`（聚簇复合/非整型主键）**：
     - 扁平连续 `handle_bytes: Box<[u8]>` + `handle_offsets: Box<[u32]>`（0 次单行堆分配，直接按编码字节序支持二分与范围扫描）+ 可选哈希表用于 `PointGet`。
3. **二级/唯一索引（`CachedIndex`）**：
   - 扫描 `t{tid}_i{idx_id}...` 时天然按完整 TiKV 编码索引键升序到达，先暂存扁平 `key_bytes: Box<[u8]>`、`key_offsets: Box<[u32]>` 及从键/值解析出的原始 `Handle`；
   - 紧随其后的 `t{tid}_r...` 扫描完成（`CachedHandleIndex` 就绪）后，单趟把每个索引条目的 `Handle` 解析为 `row_idxs: Box<[u32]>` 并丢弃临时 `Handle` 数组。
   - **收益**：
     - **唯一索引 `PointGet` / `BatchPointGet`**：编码 `idx_key` 后在 `CachedIndex` 上 1 次二分（或对单列整型唯一索引可选直查）直接拿到 `row_idx`，从 `rows` 拷贝投影列即可——**彻底省去索引值解码 + 二次回表查 + RowCodec 解码**！
     - **`IndexLookUpReader`**：直接按 `kv_ranges` 在 `CachedIndex` 中二分出索引切片，顺 `row_idxs` 批量从 `rows` gather 投影列——**将回表变成零 RPC 的 L2/L3 内存向量化 gather**！
     - **`IndexReader`（覆盖索引扫描）**：对普通列与主键列同样直接经 `row_idxs` 从 `rows` 读取（零索引键解码）；若投影包含**隐藏表达式索引列**（`col.hidden == true`）或仅存在于索引键的特殊列，则按需对该单列从 `key_bytes` 切片解码，确保 100% 语义等价。

### 4.3 预解码的正确性不变量（会话上下文隔离）

1. **`TypeTimestamp` 时区安全**：
   - RowCodec 解码中唯一依赖会话 `Location` 的类型是 `MYSQL_TYPE_TIMESTAMP`（见 `crates/tablecodec/src/rowcodec/decoder.rs:430`）。
   - 加载期统一以 `UTC`（`Some(utc())`）解码行数据及 `OriginDefaultValue`。
   - 读热路径将 `rows` 列拷入输出 `Chunk` 时：对非 `TypeTimestamp` 列直接做纯内存拷贝（零解析）；对 `TypeTimestamp` 列，若会话时区为 UTC（`Arc::ptr_eq(sess_loc, &utc())`）同样零转换直拷，否则对拷贝出的非零 `Time` 值执行 `convert_time_zone(&utc(), sess_loc)`。
2. **虚拟生成列（Virtual Generated Columns）**：
   - 虚拟生成列的值可能依赖会话 `time_zone` / `sql_mode`，**不预存入 `rows`**，而是沿用现有 `fill_virtual_column_value` 在读路径（`PointGet` / `BatchPointGet` / `UnionScanExec`）按当前会话 `ExprContext` 求值。
3. **`WithReturnCommitTS` 精确报错对齐**：
   - `PointGetExecutor` 与 `BatchPointGetExec` 命中缓存且请求带 `ReturnCommitTS` 选项时，返回与 Go 逐字一致的错误：
     - `"WithReturnCommitTS option is not supported for cacheTableSnapshot.Get"`
     - `"WithReturnCommitTS option is not supported for cacheTableSnapshot.BatchGet"`
   - 同时在 `crates/executor` 保留轻量 `CacheTableSnapshot`（实现 `kv::Snapshot`）用于单元测试与接口契约校验。
4. **内存占用与防 OOM 保护**：
   - TiDB 对缓存表大小软/硬限制为 `64 MiB`（`cachedTableSizeLimit = 64 * (1 << 20)`）。
   - 因 `ColumnarTableCache` 不再保留原始 `t{tid}_r...` 行字节，64 MiB 原始 KV 表在 Rust 中的列存 + 扁平索引 + 紧凑句柄总内存约 `50–85 MiB`（低于 Go `MemBuffer` RB-tree 的 `~100–130 MiB`）。
   - 安全护栏：若加载过程中观测到 `raw_kv_bytes > 256 MiB`（例如其他节点异常绕过 64 MiB 写入限制导致巨表），中止加载并记告警日志、回退直读 TiKV，避免控制面 OOM（对所有合规 `<= 64 MiB` 缓存表零影响）。

### 4.4 执行器与规划器热路径设计

1. **`PointGetExecutor` 与 `BatchPointGetExec`（Part C2）**：
   - `ExecutorBuilder::get_cache_table(&mut self, sctx, tbl_info, start_ts) -> Option<Arc<ColumnarTableCache>>`：
     - 从 `self.is.table_by_id(tbl_info.id)` 取得 `table.as_cached_table()`；
     - 调用 `cached.try_read_from_cache(start_ts, lease_duration)`：
       - `Hit(cache)`：设 `sctx.stmt_ctx_mut().read_from_table_cache = true`，返回 `Some(cache)`；
       - `Loading`：返回 `None`（本次查询直读 TiKV，不重复发起加载）；
       - `Miss`：当 `!in_explain_stmt` 时调用 `cached.update_lock_for_read(start_ts, lease_duration)`（异步提交到 `ControlRuntime`），返回 `None`。
   - `PointGetExecutor` 持有 `cache_table: Option<Arc<ColumnarTableCache>>`：命中时在 `next()` 跳过 `kv::Snapshot::get` 异步路径与 `ChunkDecoder`，直接 O(1) / O(log N) 定位 `row_idx` → 拷贝投影列 → 按需转 `TIMESTAMP` 时区 → 求值虚拟列。
   - `BatchPointGetExec` 同样持有 `cache_table: Option<Arc<ColumnarTableCache>>`：命中时保持去重、`keep_order`、`desc` 顺序语义，批量解析 `row_idxs` 后一次按列 gather 填满 `Chunk`。
   - **Prepared PointGet 安全**：因 `common_plans.rs:2239` 保证缓存表 `IsMaxTS == false`，`adapter.rs:530` 不会复用跨语句的 `PointGetExecutor`（每次均用最新 `start_ts` 重新校验租约），不存在租约过期后误读旧缓存的风险。
2. **`LogicalUnionScan` / `PhysicalUnionScan` / `UnionScanExec`（Part C3）**：
   - **规划器对齐 Go `EXPLAIN`**：
     - `build_data_source` 对 `TableCacheStatusEnable` 包裹 `LogicalUnionScan { handle_cols }`；
     - 完整移植 `LogicalUnionScan`（`PredicatePushDown` 拆分含虚拟列条件、`PruneColumns` 保留 handle 与条件列、`ExhaustPhysicalPlans` 拦截 MPP/TiFlash、`ExplainInfo`）与 `PhysicalUnionScan`（`Attach2Task`、`ResolveIndices`、`ExplainInfo`、`CloneForPlanCache`）；
     - 补齐 `eliminate_union_scan_and_lock`（在 `PointGet`/`BatchPointGet` 之上剥离 `PhysicalUnionScan`）与 `construct_inner_union_scan`（允许 `IndexJoin` 内侧探测缓存表）。
   - **`UnionScanExec` 双模式执行**：
     - 在 `build_union_scan` 中拆解子算子（`TableReader`、`IndexReader`、`IndexLookUp`、`IndexMerge`；遇 `PointGet`/`BatchPointGet`/`TableDual` 按 Go 语义直接返回子算子），对前三类调用 `handle_cached_table`：
       - **缓存命中**：设 `read_from_table_cache = true`，对子 Reader 调用 `set_dummy()`（子 Reader 零 TiKV RPC），保存 `cache_table: Arc<ColumnarTableCache>` 及 `ReadSpec`（来自子 Reader 的 `kv_ranges`、`index_id`、`desc`、`keep_order`、`by_items`、`columns`、`virtual_column_index`）；
       - 执行 `Next` 时按批（`max_chunk_size`）把 `kv_ranges` 映射为 `row_idx` 切片 → 直接从 `ColumnarTableCache` 按列 gather 到临时/输出 `Chunk` → 若存在 `conditions` 则走 `tidb_expression` **向量化批量求值过滤**（先过滤非虚拟列 `conditions`，再对通过行填充虚拟列并过滤 `conditions_with_vir_col`）→ 若 `need_extra_sorting`（`by_items` 顺序）则按 `by_items` 排序输出。全程零 `[]types.Datum` 分配、零 RowCodec 解码！
       - **缓存未命中 / 加载中**：`cache_table` 为 `None`，`UnionScanExec` 零拷贝透传子 Reader 的输出 `Chunk`。
     - **`IndexJoin` 内侧支持**：`build_union_scan_for_index_join` 对缓存表内侧按每批 lookup ranges 构造轻量化 `UnionScanExec`，使缓存表 `IndexJoin` 完全在内存内二分完成、零 TiKV RPC。
     - **`IndexMerge` 保持 Go 语义**：按 Go `pkg/executor/builder.go:1517` 不调用 `handle_cached_table`，缓存表上的 `IndexMerge` 计划直读 TiKV（覆盖 Go `TestCacheTableBasicScan` line 123）。

---

## 5. 后 `v8.5.8` Go Bug 策略（`#1273`）与差异登记

遵循 `#1273`（非致命 Go bug 照 `v8.5.8` 原样移植；仅修正安全/数据正确性/性能目标/可用性四类致命问题；不刻意在惯用 Rust 已经正确之处复现 Go bug）：

| 项目 | 分类 | 决策与依据 |
|---|---|---|
| `LoadTableCacheDurationHistogram` 命名 `load_table_cache_seconds`、Help 写 `(us)`、桶为 `ExponentialBuckets(1, 2, 30)` 却传入 `.as_secs_f64()`（Go `metrics/server.go:373`, `cache.go:219`） | 非致命 Go 瑕疵 | **原样保留**（满足 Prometheus 名称与观测口径一致） |
| `LockForRead` 本地快路径在 `h.lease >= newLease && h.lockType in {INTEND, WRITE}` 直接返回 `false`（`state_remote.go:111`） | 非致命优化行为 | **原样保留** |
| 首次查询缓存表必走 TiKV 并在后台异步加载、`EXPLAIN` 不触发加载、仅在读命中 `distance <= leaseDuration/2` 时触发续租 | Go 设计语义 | **原样保留** |
| Go `cache.go:294` `renewLease` 覆盖 `cacheData` 时可能把刚加载完成的 `MemBuffer` 覆写回 `nil` | 数据/可用性竞态，且惯用 Rust 代际模型自然避免 | **不复现该 Go bug**：用 `generation` + `AtomicU64::fetch_max` 原位续租（§3.3） |
| 后台任务生命周期取消（`Weak` + `CancellationToken`） | 可用性/内存防泄漏 | **采用 Rust RAII 取消**，防止 `NOCACHE`/GC 后孤儿任务持续续租 |
| `ColumnarTableCache` 替代 `kv.MemBuffer` RB-tree | `#559` 性能目标必需 | **架构升级**（对外 SQL 结果、`EXPLAIN` 计划、租约协议、指标与错误码 100% 兼容 Go） |

---

## 6. 分阶段 PR 切分计划（单 PR `<= ~2k` 行）

所有实现 PR 均按既定规范先以 `--draft` 迭代、本地跑通 `cargo fmt --check` + `cargo clippy -- -D warnings` + 受影响测试 + 7 项 `scripts/check_*.py` 后 `gh pr ready`，并配套同分支名的 `tidb-rs-tracker` PR：

| 阶段 | 建议分支名 | 范围与消除的桩 | 预估规模 |
|---|---|---|---|
| **Part C1** | `diana/d064-cached-table-core` | `tidb-metrics` 2 指标、`tidb-sessionctx` `READONLY_MEMORY_GLOBAL_SYSVARS` 补 `tidb_table_cache_lease`、`tidb-infoschema`（`cache.rs` + `state_remote.rs` 31 函数 + `columnar_cache.rs` + 消除 `tables/mod.rs` 3 桩）、`tidb-store`/`tidb-domain`/`poc-server` `TikvTableCacheMetaStore` + `ControlRuntime` 注入与全套状态机/ABA/隔离/生命周期单测 | ~1.8k 行 |
| **Part C2** | `diana/d064-cached-table-pointget` | `ExecutorBuilder::get_cache_table`（消除 1 桩）、`PointGetExecutor` & `BatchPointGetExec` 列存快路径、`WithReturnCommitTS` 报错对齐、`CacheTableSnapshot`、`adapter.rs` `ReadFromTableCacheCounter` 计数与点查集成测试 | ~1.0k 行 |
| **Part C3** | `diana/d064-cached-table-unionscan` | `tidb-planner`（`LogicalUnionScan` / `PhysicalUnionScan` / `eliminate_union_scan_and_lock` / `construct_inner_union_scan` / `build_data_source` 缓存表分支，消除 2 桩）、`tidb-executor`（`UnionScanExec` 缓存表向量化快路径 + `build_union_scan_for_index_join` 缓存表内侧 + 消除 `builder.rs` 剩余 5 桩及 `IndexMerge` 阻断）与全套 Go 对齐集成测试 | ~1.9k 行 |
| **Part C4** | `diana/d064-cached-table-bench` | `#559` 同环境对照 Go TiDB `v8.5.8` 性能基准（点查/批量点查/全表扫描/范围扫描/二级索引覆盖与回表/Join）、热点调优（如有）与 `docs/perf/cached-table-benchmark.md` 报告 | ~0.5k 行 |

---

## 7. 测试与验收矩阵

| 验证维度 | 测试覆盖内容 | 对应阶段 |
|---|---|---|
| 远端锁状态机 | 对齐 Go `TestStateRemote`：`NONE -> READ -> READ(续租) -> INTEND -> WRITE -> WRITE(续租)`、孤儿过期锁清理、租约永不倒退、写锁持有时读锁/读续租失败、缺失表/行报错 | Part C1 |
| ABA 与并发竞态 | 复现 Go `TestRenewLeaseABAFailPoint`（用 Rust barrier/channel 替代 failpoint，验证 `READ -> WRITE -> 他节点 READ` 后迟到的旧 `renew_lease` 必失败且不读陈旧缓存）；验证 `renew_lease` 与 `load_data_from_original_table` 并发交错不丢快照也不丢新租约 | Part C1 |
| 运行时隔离 | 在 `Topology::Steal` 与 `Topology::NoSteal` 下，模拟慢 TiKV/慢 `mysql.table_cache_meta`（200ms 延迟），断言 `ExecPool` 查询零阻塞且 `TryReadFromCache`/`UpdateLockForRead` 亚毫秒返回；断言大表加载期间 `ControlRuntime` 协同任务（watchdog）延迟 `< 50ms` | Part C1 |
| InfoSchema 生命周期 | 1) 无关表 DDL 后 `TableByID` 返回同一 `Arc<CachedTableImpl>`、热缓存保留；2) `ALTER TABLE t NOCACHE` / `DROP TABLE` 后旧 `CachedTableImpl` 释放并取消后台任务；3) SIEVE 驱逐后重载仍可正常缓存（对齐 Go `TestCachedTable`） | Part C1 |
| 数据类型与时区正确性 | `IntHandle` / 隐式 `_tidb_rowid` / `CommonHandle`、唯一/非唯一二级索引、前缀索引、隐藏表达式索引、虚拟与存储生成列、`ADD COLUMN` 默认值行、跨时区（`UTC` vs `+08:00` vs `-05:00`）`TIMESTAMP` 列查询一致性 | Part C1–C3 |
| 点查与扫描全链路 | 对齐 Go `TestCacheTableBasicScan`、`TestCacheCondition`（`EXPLAIN` 不触发缓存）、`TestCacheTableBasicReadAndWrite`（写锁插入后缓存失效并自动恢复）、`TestCacheTableComplexRead`、`TestBeginSleepABA`、`TestRenewLease`、`TestTableCacheLeaseVariable`（全局 sysvar 热更新）、`TestMetrics`（6 类查询递增 `ReadFromTableCacheCounter`）、stale read 报错、`WithReturnCommitTS` 报错、`IndexJoin` 内侧缓存表、`EXPLAIN` 计划树与 Go 一致 | Part C2–C3 |
| `#559` 性能验收 | 同机/同 TiKV 集群对比 Go TiDB `v8.5.8`（10k 行与 100k 行缓存表）：点查（PK / Unique Index）、批量点查、范围扫描（带过滤与 `ORDER BY`）、二级索引覆盖扫描、二级索引回表；验收门槛：`tidb-rs` 在点查与范围扫描的 QPS、p50/p99 延迟、CPU µs/query 上全面优于 Go `v8.5.8` | Part C4 |
