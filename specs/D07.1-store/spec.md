# D07.1 存储驱动：`kv.Storage`、流式扫描、`store/helper` 与驱动生命周期（含第 1 部分完整保留与第 2 部分规划）

状态：**第 1 部分已合入**（VS1-18 点读与 VS1-20 只读事务骨架）；**第 2 部分待评审定稿**（2026-11-30）。  
对照基准：Go TiDB **v8.5.8**（`8b857efa2`，`D07.1` 共 **16 个 Go 文件 / 193 个函数**）+ client-go `c3b5079`（`ADR 0008` L3 边界由 `dulao5/client-rust` fork 承担，当前固定 commit `3d14660`）。  
所属 crate：**`tidb-store`**（`N0` `layers.toml` **rank 11**，同载 `D07.1`–`D07.4`）；前置契约与公共抽象在 **`tidb-kv`**（`rank 5`）；相关支撑包为 **`tidb-domain`**（`rank 12`）、**`tidb-infoschema`**（`rank 9`）、**`tidb-sessionctx`**（`rank 7`）、**`tidb-session`**（`rank 15`）及 **`poc-kv` / `poc-domain` / `poc-server`**（过渡接线与退役）。

核心目标：按 `CLAUDE.md` Rule 11（零死代码、每期必须有真实生产调用方）分 **`Part 2a` → `Part 2b` → `Part 2c`** 三期完成 `D07.1` 只读存储驱动全部真实能力——先用流式正/反向 `KVScanner` 与 `UnionIter` 通过 **`PocStorage` 默认切接内嵌 `TikvStore`** 及新栈 **`LazyTxn`** 默认路径立即启用，并直接为 `D06.5 Part 2g`（彻底退役 `PocStorage`、消除 `scan_all` 大表全量内存峰值）铺平道路；再用 `store/helper` 的 MVCC API 配合 `PocStorage` 透传 `mvcc_storage()` **在 Part 2b 即时激活 `Domain::get_timestamp_for_schema_version_with_non_empty_diff` 真实 Commit TS，并解除 `D06.2 Part 2`（`GetOldestSchemaVersion`）与 `D06.5 Part 2g`（`InfoCache::gc_old_version`）阻塞**；最后补齐驱动注册打开（`store.go` / `etcd.go` / `TiKVDriver::open_with_options`）、`TikvStore::uuid`、Oracle 低精度与 ReadTS 校验（`P1-1`）并完成 `tidb-rs-tracker` 193 函数闭集归零（`84/84 = 100%`）。

---

## 0. 关联规范、ADR 与既有前提

本文在以下已确认文档与代码现实之上撰写，不重复推翻既有结论：

| 文档 / 依据 | 与 D07.1 第 2 部分的边界关系 |
|---|---|
| `CONSTITUTION.md` §1, §2.3, §4, §5, §9 | Go v8.5.8 为唯一行为规格；只读节点不移植写事务/MemDB/GCWorker（§4.3）；未实现即显式报错、不静默忽略（§5）；第 1 款与第 2 款决策严格分账（§9）。 |
| `docs/adr/0008-client-rust-replaces-client-go.md` & `specs/D07.1-store/client-go-parity.md` | 确立 `dulao5/client-rust` 对 client-go 的 L3 同源替换边界：client-go 函数不逐个移植也不计入 tracker 覆盖率；已落地 `Backoff::time_budget`（P0-1）、30s/60s 超时与 `max_execution_duration_ms`（P0-2）、无 4 MiB 限制（P0-3）、TSO 断流恢复与防失活唤醒（P0-4/P0-4b）、`StoreLiveness`、20+ 项 `BatchCommands` 流（`batch-commands.md`）、R1–R12 锁解析（`lock-resolver.md` / `mixed-cluster-locks.md`）与 `TransactionOptions::{priority, request_source}`（`3d14660`）。`ReplicaRead`（`RR-1`–`RR-7`）、RegionCache TTL/`CurrentRegions` 与 RU 拦截器（`N10`）仍沿既有路线图独立推进。 |
| `layers.toml`（`N0` 分层规则） | `tidb-store`（rank 11）严禁被低层 `tidb-infoschema`（rank 9，`D06.2`/`D06.3`）或 `tidb-sessionctx`（rank 7，`D00.1`）依赖，也严禁依赖高层 `tidb-domain`（rank 12）或 legacy `poc-*`。跨层调用统一经 `tidb-kv`（rank 5）窄 trait 倒置（见 §1.4）。 |
| `specs/D06.2-meta/spec.md` & `specs/D06.5-domain/spec.md` §2.6.2, §2.7 | `D06.2 Part 2`（`GetOldestSchemaVersion`）与 `D06.5 Part 2g`（淘汰 `PocStorage`、切换流式 `KvIterator`、补实 `get_timestamp_for_schema_version_with_non_empty_diff`、驱动 `InfoCache::gc_old_version`）直接等待本文交付流式迭代器与 `store/helper` MVCC 读取。 |
| `specs/D05.4-sessiontxn/spec.md` & `specs/exceptions/N11-cluster-readts/spec.md` §4.4, §6 | 锁提示（`resolved_locks` / `committed_locks`）按 `(start_ts)` 挂在快照上，不跨 TSO 复用；`N11` §6 中的 `D9`（低精度 TSO 后台刷新）、`D10`（`tidb_replica_read`）、`D11`（`tidb_rc_read_check_ts`）均在 `rulings.toml` 尚无正式条目，由本文 §7.1 与 `D05.4`/`D07.1` 对账并呈报确认。 |
| `specs/D07.1-store/fault-scenarios.md` & `docs/adr/0006-metrics.md` | 真实 3-TiKV 故障注入校验基线（`kill_tikv`、`net_cut`、`wide_rows` 等）与 `tidb_tikvclient_*` / `pd_client_*` 指标体系；`docs/compatibility.md` 记录用户可见差异。 |
| `crates/sql/tests/fences.rs:48,61` & `crates/sessionctx/src/variable/session_state.rs:187` | 既成事实：只读节点在 SQL 围栏层已将 `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` 按写路径（`X`）拦截返回 `1235`，`TransactionContext.Cleanup` 注释亦已将 Savepoint 标定为写路径 `X`。 |

---

## 1. 现状盘点与 Go v8.5.8 `D07.1` 193 函数闭集对齐

### 1.1 `converge.py` 现状与跨仓库阻塞桩盘点

1. **当前 `converge.py` 基线**（以 `cd04ad05` 运行 `scripts/converge.py --block D07.1 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/store/src/**/*.rs`）：
   - 全块共计 **16 个 Go 文件 / 193 个函数**。
   - 当前匹配 **`50/193`**，报告 **`missing 42`**、`extra 0`、`duplicated 0`，另有 **`9` 个 `MISSING FILE`**（对应其余 `99` 个尚未建立文件头映射的 Go 函数：`50 + 42 + 2 + 99 = 193`）。
   - `accounted (stubs 2 / exceptions 0)`：`tikvTxn.Iter` 与 `tikvTxn.IterReverse`。
   - **已有未注解报错项（Part 2b/2c 前必须修复）**：`crates/store/src/driver/safepoint.rs` 中第 `52` 行 `default`（`impl Default`）、第 `79` 行 `safe_point`、第 `84` 行 `updated_at` 缺少 `// glue:` 注解。
   - **隐含运行期桩（已按 `L1` 计入 `50/193`，但内部仍返回 `blocked`）**：`crates/store/src/driver/txn/snapshot.rs:103,122` 的 `TikvSnapshot::iter` 与 `TikvSnapshot::iter_reverse`（计入 `snapshot.go` 9/9，但实现体均返回 `blocked("D07.1", ...)`；`stubs.tsv:358-359` 已登记）。

2. **从 P1 继承的两项遗留（`specs/D07.1-store/tasks.md`）**：
   - **`P1-1`（源自 `D00.1`，`pkg/sessionctx/context.go:253`）**：`ValidateSnapshotReadTS(ctx, store, readTS, isStaleRead)`。目前仅在 `crates/sessionctx/src/context.rs:6` 注释中暂免；Go 调用方覆盖 `SET @@tidb_snapshot`（`pkg/executor/set.go:231`）、`staleread`（`util.go:84`, `processor.go:289`）与 `planbuilder.go:3969,3983`（`AS OF TIMESTAMP`）。归 **Part 2c** 经 `tidb-kv::Oracle::validate_read_ts` 正式补实。
   - **`P1-2`（源自 `D05.2`，`pkg/sessionctx/variable/session.go:447-516`）**：`TransactionContext.{AddSavepoint, DeleteSavepoint, GetCurrentSavepoint, ReleaseSavepoint, RestoreBySavepoint, RollbackToSavepoint}` 共 6 个方法。经查 Go v8.5.8 源码，这 6 个方法仅操作写事务的 `TableDeltaMap`、`pessimisticLockCache`、`CachedTables`、`InsertTTLRowsCount` 与 `tikv.MemDBCheckpoint`，`crates/sql/tests/fences.rs:48,61` 与 `crates/sessionctx/src/variable/session_state.rs:187` 均已将其固定为只读节点永久 `X`（`1235`）。**Part 2c 收口**：直接在 `tidb-rs-tracker` 将此 6 个方法转为正式永久豁免 `X` 并从 `P1-2` 移交项清除。

3. **全仓所有 `blocked-by:D07.1` 桩与测试替身（共 18 条 `stubs.tsv` 记录 + PoC/测试点）**：

| 所在位置 | 当前现状 | 归属期次与清除方式 |
|---|---|---|
| `crates/store/src/driver/txn/snapshot.rs:113,115,130,132`（`stubs.tsv:358-359`） | `TikvSnapshot::{iter, iter_reverse}`（含 `SnapInterceptor` 分支）返回 `blocked("D07.1", ...)` | **Part 2a** 实现流式 `TikvScanner` 与 `RawTikvSnapshot` 拦截器分发，完全清除 |
| `crates/store/src/driver/txn/txn_driver.rs:113,125`（`stubs.tsv:360-361`） | `TikvTxn::{iter, iter_reverse}` 返回 `blocked("D07.1", ...)` | **Part 2a** 通过 `EmptyMemBuffer` 迭代器 + `UnionIter` 清除 |
| `crates/domain/src/domain.rs:1258`（`stubs.tsv:4`）与 `crates/domain/tests/schema_ts_warning.rs` | `Domain::get_timestamp_for_schema_version_with_non_empty_diff` 返回 `blocked`，`report_schema_ts_blocked` 记单次 WARN 并回退 `schema_ts = 0` | **Part 2b**：`PocStorage` 持有经 `kv.store_driver()` 构造的 `TikvStore` 并透传 `mvcc_storage()`，使 `Domain` 立即走 `Helper::get_mvcc_by_encoded_key_with_ts` 取得真实 Commit TS；同步移除 `report_schema_ts_blocked`（不会触发 `"cannot get store from domain"` 退化告警）并更新 `schema_ts_warning.rs` |
| `crates/store/src/driver/mod.rs:180`（`stubs.tsv:354`） | `TikvStore::uuid` panic `blocked("D07.1", ...)` | **Part 2c** 通过 `CR-PR3` 暴露 PD `cluster_id` 返回 `format!("tikv-{cluster_id}")`，服务 `store.rs` / `mc.cache` |
| `crates/infoschema/src/cache.rs:356`（当前标 `blocked-by:D06.2`） | `InfoCache::gc_old_version` 依赖 `meta.GetOldestSchemaVersion`（调用 `store/helper`） | **Part 2b** 提供 `MvccStorage` 抽象消除 D07.1 侧阻塞，由 `D06.2 Part 2` + `D06.5 Part 2g` 联合清除 |
| `crates/poc/domain/src/ported_domain.rs:48-55,115,294,313,322` | 当前 `PocStorage` 自实现 `scan_all` 缓冲迭代且 `begin` / `NoCoprClient` / `iter_reverse` 返回 `blocked("D07.1", ...)` | **Part 2a** `PocStorage::get_snapshot` 默认委托内嵌 `TikvStore` 执行流式正/反向扫描；**Part 2b** 透传 `mvcc_storage()`；**D06.5 Part 2g** 彻底移除 `PocStorage` 薄包装 |
| `crates/store/src/driver/tikv.rs:198`（`stubs.tsv:355`） | `PdOracle::get_low_resolution_timestamp` 返回 `blocked` | **Part 2c** 接通 `CR-PR3` 低精度 TSO 缓存与按需后台刷新后清除 |
| `crates/store/src/driver/mod.rs:203`（`stubs.tsv:353`） | `TikvStore::get_min_safe_ts` panic `blocked` | **Part 2c** 接通 `CR-PR3` `SafeTsCache`（`GetStoreSafeTS`）后清除 |
| `crates/session/src/glue.rs:156-249`（`stubs.tsv:294-305`，10 项） | `UnwiredStore` / `UnwiredSnapshot` 占位替身（生产路径 `poc-session` 启用新栈时走 `Session::with_store` + `TikvStore`，仅 `Session::new` 独立单测用到） | **Part 2c / D05.3 收口**：重标为 `#[cfg(test)]` 测试替身（生产构造必须传真实 `Storage`），从而从 `stubs.tsv` 清零此 10 条（**需同步检查无非测试调用方**，当前已核 `Session::new` 仅在单测使用，待双核确认后收口） |
| `crates/domain/src/meta_policy.rs:275` | `#[cfg(test)]` 单测构造 `blocked("D07.1", "stub")` 字符串以验证 `report_schema_ts_blocked` 日志格式 | 单元测试专用夹具，随 `schema_ts_warning.rs` 同步演进或保留（非生产桩） |

### 1.2 16 Go 文件 / 193 函数完整闭集分账表（`A + C + D == 193`）

> 列定义：**Total** = `func_blocks.tsv` 登记的 `D07.1` 函数总数；**A（已有）** = 第 1 部分已匹配函数数；**C（Part 2 移植）** = 第 2 部分（`2a`/`2b`/`2c`）补齐且在 Go v8.5.8 与 tidb-rs 有真实调用方的目标函数数；**D（不移植 / 延迟）** = 写路径豁免 `X` / `DEF.MPP` / L3 `ADR 0008` / 按 Rule 11 延迟至实际调用块的函数数。严格满足 **每行 `A + C + D == Total`**。

| # | Go 源文件（`pkg/store/...`） | Total | A | C | 分期 | D | D 的精确归类与理由 |
|---:|---|---:|---:|---:|---|---:|---|
| 1 | `driver/backoff/backoff.go` | 11 | 11 | 0 | Part 1 | 0 | 全部已在 `crates/store/src/driver/backoff.rs` |
| 2 | `driver/error/error.go` | 1 | 1 | 0 | Part 1 | 0 | `ToTiDBErr` 已在 `crates/store/src/driver/error.rs` |
| 3 | `driver/options/options.go` | 1 | 0 | 1 | **2c** | 0 | `GetTiKVReplicaReadType`（1） |
| 4 | `driver/tikv_driver.go` | 26 | 8 | 6 | **2c** | 12 | **A(8)**：`tikvStore.{Name, Describe, GetClient, GetSnapshot, CurrentVersion, GetCodec, Begin, Close}`。<br>**C(6)**：`WithSecurity`, `TiKVDriver.{Open, setDefaultAndOptions, OpenWithOptions}`, `tikvStore.{EtcdAddrs, TLSConfig}`。<br>**D(12)**：<br>• **`X`（8）**：`init`（Go 全局驱动注册表改由 Rust `LazyLock`，RU hook 归 `N10`）、`WithTxnLocalLatches`（写锁存）、`WithTiKVClientConfig`（Go v8.5.8 全仓零调用方，含测试，Rule 11 不留死代码）、`WithPDClientConfig`（同上，零调用方）、`getKVStore`（Go v8.5.8 零非定义调用方）、`tikvStore.StartGCWorker`（只读节点不启 GC，委托 Go TiDB）、`tikvStore.GetMemCache`（`D06.5 §6 #5` 写路径内存表缓存不启用）、`tikvStore.ShowStatus`（Go 原生返回 `kv.ErrNotImplemented` 的死桩）；<br>• **`DEF.MPP`（1）**：`tikvStore.GetMPPClient`；<br>• **`L3 / D14.0 延迟`（2）**：`injectTraceClient.{SendRequest, SendRequestAsync}`（client-go 请求中间件，L3 下 RPC 调度归 `client-rust`，`Context.SourceStmt` 注入随 `D14.0` 与 `client-rust` 对接）；<br>• **`D12.13 延迟`（1）**：`tikvStore.GetLockWaits`（Go v8.5.8 仅被 `DATA_LOCK_WAITS` 内存表调用，待 `D12.13` 落地时解锁，Rule 11 不留死代码）。 |
| 5 | `driver/txn/batch_getter.go` | 6 | 6 | 0 | Part 1 | 0 | 全部已在 `crates/store/src/driver/txn/batch_getter.rs` |
| 6 | `driver/txn/error.go` | 7 | 7 | 0 | Part 1 | 0 | 全部在 `crates/store/src/driver/txn/error.rs`（含 2 个 `blocked-by:D06.4` 写路径重复键桩 `ExtractKeyExistsErrFromHandle`/`FromIndex`，见 §1.3） |
| 7 | `driver/txn/scanner.go` | 2 | 0 | 2 | **2a** | 0 | `tikvScanner.{Next, Key}`（2） |
| 8 | `driver/txn/snapshot.go` | 9 | 9 | 0 | Part 1+2a | 0 | 9 项均已有注解（其中 `tikvSnapshot.{Iter, IterReverse}` 2 桩在 **Part 2a** 补实执行路径） |
| 9 | `driver/txn/txn_driver.go` | 34 | 8 | 4 | **2a** | 22 | **A(8)**：`NewTiKVTxn`, `tikvTxn.{Commit, GetSnapshot, BatchGet, Get, SetOption, GetOption, extractKeyErr}`。<br>**C(4)**：`tikvTxn.{Iter, IterReverse, SetVars, GetVars}`（4）。<br>**D(22, 全部 `X` 写路径)**：`GetTableInfo`, `SetDiskFullOpt`, `CacheTableInfo`, `LockKeys`, `LockKeysFunc`, `GetMemDBCheckpoint`, `RollbackMemDBToCheckpoint`, `Delete`, `Set`, `GetMemBuffer`, `extractKeyExistsErr`, `SetAssertion`, `UpdateMemBufferFlags`, `generateWriteConflictForLockedWithConflict`, `StartFairLocking`, `RetryFairLocking`, `CancelFairLocking`, `DoneFairLocking`, `IsInFairLockingMode`, `MayFlush`, `assertCommitterNotWorking`, `TiDBKVFilter.IsUnnecessaryKeyValue`（只读节点 MemDB 恒为空、无提交写入、无悲观锁与 fair locking）。 |
| 10 | `driver/txn/union_iter.go` | 9 | 0 | 9 | **2a** | 0 | `NewUnionIter`, `UnionIter.{dirtyNext, snapshotNext, updateCur, Next, Value, Key, Valid, Close}`（9） |
| 11 | `driver/txn/unionstore_driver.go` | 27 | 0 | 0 | — | 27 | **D(27, 全部 `X`)**：`newMemBuffer`, `newKVGetter`, `getTiDBKeyFlags`, `getTiKVFlagsOp`, `getTiKVFlagsOps`, `tikvGetter.Get`, `tikvIterator.Key`, `memBuffer.{Get, GetLocal, Iter, IterReverse, BatchGet, Size, SnapshotGetter, SnapshotIter, SnapshotIterReverse, Set, SetWithFlags, Delete, DeleteWithFlags, UpdateFlags, RemoveFromBuffer, InspectStage, GetFlags, Staging, Release, Cleanup}`（MemDB 写入包装；只读事务在 `txn_driver.rs` 已用 `EmptyMemBuffer` 覆盖全部读接口）。 |
| 12 | `etcd.go` | 3 | 0 | 3 | **2c** | 0 | `NewEtcdCli`, `GetEtcdAddrs`, `NewEtcdCliWithAddrs`（3） |
| 13 | `helper/helper.go` | 36 | 0 | 2 | **2b** | 34 | **C(2)**：`NewHelper`, `Helper.GetMvccByEncodedKeyWithTS`（直接服务 `Domain` 与 `Meta::GetOldestSchemaVersion`）。<br>**D(34)**：<br>• **`DEF.MPP`（4）**：`GetTiFlashTableIDFromEndKey`, `ComputeTiFlashStatus`, `CollectTiFlashStatus`, `SyncTableSchemaToTiFlash`（仅被 `infosync/tiflash_manager.go` 调用）；<br>• **延迟至调用块重划（30）**：`Helper.GetMvccByEncodedKey`（仅被未移植的 `D08.9` `tidb_mvcc_info`、`D03.2` `tikv_handler.go` 与写路径/一致性报告调用，Part 2b 零调用方，按 Rule 11 延后）及仅被尚未移植的 `D03.2`、`D12.13`（`infoschema_reader.go` 热区表）、`D11`（`pdhelper`）调用的 29 个 PD-HTTP / HotRegion / RegionFrameRange / `GetMvccByStartTs` 辅助函数（见下方逐项清单）。 |
| 14 | `pdtypes/region_tree.go` | 4 | 0 | 0 | — | 4 | **D(4, 全部 `X`)**：`NewRegionInfo`, `RegionTree.{SetRegion, ScanRange}`, `overlap`（Go v8.5.8 仅被 `pkg/lightning/backend/local/localhelper_test.go` 测试调用，零非测试生产调用方）。 |
| 15 | `pdtypes/typeutil.go` | 10 | 0 | 0 | — | 10 | **D(10, 全部 `X`)**：`StringSlice.{MarshalJSON, UnmarshalJSON}`, `ByteSize.{MarshalJSON, UnmarshalJSON, UnmarshalText}`, `NewDuration`, `Duration.{MarshalJSON, UnmarshalJSON, MarshalText, UnmarshalText}`（Go v8.5.8 零非测试调用方）。 |
| 16 | `store.go` | 7 | 0 | 7 | **2c** | 0 | `Register`, `New`, `newStoreWithRetry`, `loadDriver`, `isNewStoreRetryableError`, `IsNotBootstrappedError`, `IsKeyspaceNotExistError`（7） |
| **合计** | **16 个 Go 文件** | **193** | **50** | **34** | **2a:15 / 2b:2 / 2c:17** | **109** | **`50 + 34 + 109 = 193`**（目标 `converge`：`84 / 84 = 100%`） |

#### 附：`helper/helper.go` 中按 Rule 11 延迟的 30 个函数精确清单
- **键级 MVCC 无 TS 入口与 PD HTTP / HotRegion（13 个）**：`Helper.GetMvccByEncodedKey`（`D08.9` / `D03.2`）、`Helper.TryGetPDHTTPClient`, `Helper.GetPDAddr`, `Helper.GetPDRegionStats`, `Helper.ScrapeHotInfo`, `Helper.FetchHotRegion`, `Helper.FetchRegionTableIndex`, `Helper.GetMvccByStartTs`, `Helper.FindTableIndexOfRegion`, `Helper.FilterMemDBs`, `Helper.GetRegionsTableInfo`, `Helper.GetTablesInfoWithKeyRange`, `Helper.ParseRegionsTableInfos`（Go 调用方为 `pkg/expression/builtin_info.go` [`D08.9`]、`pkg/server/handler/tikvhandler/tikv_handler.go` [`D03.2`]、`pkg/executor/infoschema_reader.go` [`D12.13`]、`pkg/statistics/handle/util/pd.go` [`D11`] 及 `pkg/util/logutil/consistency/reporter.go`）。
- **RegionFrameRange / 区间判定（17 个）**：`NewFrameItemFromRegionKey`, `NewIndexWithKeyRange`, `NewRegionFrameRange`, `NewTableWithKeyRange`, `RegionFrameRange.GetIndexFrame`, `RegionFrameRange.GetRecordFrame`, `TableInfoWithKeyRange.GetEndKey`, `TableInfoWithKeyRange.GetStartKey`, `bytesKeyToHex`, `findRangeInPhysicalTable`, `findRangeInTable`, `isBeforeKeyRange`, `isBehind`, `isBehindKeyRange`, `isIntersecting`, `isIntersectingKeyRange`, `newTableInfoWithKeyRange`（合计 `13 + 17 = 30`）。

### 1.3 `tidb-rs-tracker` 归零处方（Phase 3 收口后达到 `84/84 = 100%`）

1. **D = 109 项处置**：
   - **`X`（永久豁免，71 项）**：`unionstore_driver.go`（27）+ `txn_driver.go` 写路径（22）+ `tikv_driver.go` 写/委托/死桩/零调用（8，含 `WithTiKVClientConfig` 与 `WithPDClientConfig`）+ `pdtypes/region_tree.go`（4，仅被 `pkg/lightning/backend/local/localhelper_test.go` 测试调用，Go v8.5.8 零非测试调用方）+ `pdtypes/typeutil.go`（10，零非测试调用方）。
   - **`DEF.MPP`（5 项）**：`tikvStore.GetMPPClient`（1）+ `helper.go` TiFlash 4 项（4）。
   - **按 Rule 11 延后并重划归属至调用块（33 项）**：
     - `helper.go`（30 项）：`Helper.GetMvccByEncodedKey`（1）及 PD-HTTP / HotRegion / RegionFrameRange / `GetMvccByStartTs`（29），随 `D08.9` / `D03.2` / `D12.13` / `D11` 落地时再移植（或归入 D07.1 第 3 部分）；
     - `tikvStore.GetLockWaits`（1 项）：单独延迟归属 **`D12.13`（`DATA_LOCK_WAITS`）**；
     - `injectTraceClient.{SendRequest, SendRequestAsync}`（2 项）：标 L3 `ADR 0008` / 延迟至 `D14.0`。
2. **`P1-1` 与 `P1-2` 闭环**：`P1-1 ValidateSnapshotReadTS` 在 **Part 2c** 移植到 `crates/sessionctx/src/context.rs`；`P1-2` 6 个 Savepoint 方法正式从遗留列表清零归入只读节点永久 `X`。
3. **可选清理项（`txn/error.go` 2 项）**：`ExtractKeyExistsErrFromHandle` 与 `ExtractKeyExistsErrFromIndex` 当前在 `crates/store/src/driver/txn/error.rs:35-54` 标 `L2 (blocked-by:D06.4)`。作为只读节点写路径唯一键重复错，Part 2c 可视 `D06.4` 进度决定保持 `blocked-by:D06.4` 或同步豁免为 `X`。

### 1.4 `N0` 分层（`layers.toml`）约束与零环跨层接口设计

`crates/infoschema`（`D06.2`, `D06.3`）处于 **rank 9**，`tidb-store`（`D07.1`）处于 **rank 11**，`tidb-domain`（`D06.5`）处于 **rank 12**，`tidb-sessionctx`（`D00.1`）处于 **rank 7**。因此 `tidb-infoschema` 和 `tidb-sessionctx` **绝对不能**依赖 `tidb-store`。

按 `N0` 依赖倒置规则，所有跨层抽象下沉至 **`tidb-kv`（rank 5）**，不泄漏 `kvproto`/`tikv-client` 类型：

1. **MVCC 读抽象（服务 `D06.2 Part 2` 与 `D06.5 Part 2g`）**：
   - 在 `tidb_kv::kv` 定义轻量纯 Rust DTO 与窄 trait：
     ```rust
     #[derive(Clone, Debug, Default, PartialEq, Eq)]
     pub struct MvccWrite {
         pub start_ts: u64,
         pub commit_ts: u64,
         pub short_value: Vec<u8>,
     }

     #[derive(Clone, Debug, Default, PartialEq, Eq)]
     pub struct MvccInfo {
         pub has_lock: bool,
         pub writes: Vec<MvccWrite>,
     }

     pub trait MvccStorage: Send + Sync {
         fn get_mvcc_by_encoded_key_with_ts<'a>(
             &'a self,
             encoded_key: &'a [u8],
             start_ts: u64,
         ) -> KvFuture<'a, MvccInfo>;
     }
     ```
   - 在 `kv::Storage` 增加带默认实现的方法 `fn mvcc_storage(&self) -> Option<&dyn MvccStorage> { None }`（保留所有现有单测 mock 的零改动兼容性）。
   - `tidb-store`（rank 11）实现 `crates/store/src/driver/helper.rs`（`NewHelper` 与 `Helper::get_mvcc_by_encoded_key_with_ts` 返回完整 `kvrpcpb::MvccGetByKeyResponse`），并在 `TikvStore::mvcc_storage()` 返回 `Some(self)`，内部委托 `Helper::new_helper(self)` 投影到 `tidb_kv::kv::MvccInfo`。
   - **Part 2b 过渡透传（`PocStorage`）**：`crates/poc/domain/src/ported_domain.rs` 中 `PocStorage` 持有由 `kv.store_driver()`（`crates/poc/kv/src/lib.rs:638`，复用同一 `client-rust` 客户端与 `SafePointCache`，零新增连接）构造的 `TikvStore`，在 Part 2b 起实现 `PocStorage::mvcc_storage()` 直接委托 `self.store.mvcc_storage()`。
   - `Domain::get_timestamp_for_schema_version_with_non_empty_diff`（`tidb-domain` rank 12）调用 `self.store.mvcc_storage()`：在真实集群经过 `PocStorage`（Part 2b）及后续直连 `TikvStore`（`D06.5 Part 2g`）均走 `Some(mvcc)` 读取最新写入的 `writes[0].commit_ts`（对齐 `pkg/domain/domain.go:433-444`）；仅纯内存 mock `Storage` 走 `None` 返回 Go 原文错误 `"cannot get store from domain"`。
   - `tidb-infoschema`（rank 9）中 `D06.2` 的 `meta::get_oldest_schema_version` 与 `InfoCache::gc_old_version` 直接接收 `&dyn MvccStorage`（由 `Domain` 在 `ControlRuntime` 周期传入），无需依赖 `tidb-store` 或 `etcd`。

2. **Oracle 与 ReadTS 校验抽象（服务 `P1-1` `ValidateSnapshotReadTS` 与 `D05.4`）**：
   - 统一 `Oracle` trait 到 `tidb-kv`（rank 5），覆盖 `get_timestamp_async`、`get_low_resolution_timestamp_async` 与 `validate_read_ts(read_ts, is_stale_read, txn_scope, for_tidb_snapshot)`（当前 `tidb_sessiontxn::sctx::Oracle` 在 `rank 11` 直接复用或继承此 trait，避免双份 `Oracle` trait 漂移）；并在 `kv::Storage` 增加 `fn get_oracle(&self) -> Option<Arc<dyn Oracle>> { None }`。
   - `TikvStore` 实现 `Storage::get_oracle()` 返回 `Some(Arc::new(self.get_oracle()))`；`crates/sessionctx/src/context.rs`（rank 7）的 `validate_snapshot_read_ts` 即可与 Go（`pkg/sessionctx/context.go:253`）保持完全一致的函数签名与行为。

3. **会话 `KVVars` 与 `SnapshotInterceptor` 生命周期对齐**：
   - 在 `tidb_kv::kv::Transaction` 上补充带默认空实现的 `set_vars(&mut self, _vars: Variables)` 与 `get_vars(&self) -> Option<Variables>`（`Variables` 已下沉于 `crates/kv/src/copr.rs:16`），使 `LazyTxn`（`crates/session/src/txn.rs:451`）能把会话 `KVVars`（`back_off_weight`）与取消信号透传至 `TikvTxn` / `KVSnapshot`。
   - 将 `crates/kv/src/kv.rs:787,795` 中 `SnapshotInterceptor::{on_iter, on_iter_reverse}` 生命周期签名由单一 `'a` 修正为与 `Retriever::{iter, iter_reverse}`（`:147,161`）相同的 `<'a: 'f, 'f>`，并在 `TikvSnapshot` 内保留一个不含 `interceptor` 的内部 `RawTikvSnapshot` 视图（或按 `&'a self.raw_snapshot` 引用），彻底解决拦截器返回 `Box<dyn Iterator + 'a>` 时局部构造 `NewSnapshot` 导致的 Rust 生命周期悬垂问题。

---

## 2. 分阶段规格与增量落地路线

### 2.0 第 1 部分基线回顾（VS1-18 与 VS1-20 原文完整保留及 Part 2 演进对照）

> **原文保留说明**：以下第 1–5 节全文保留自原 `specs/D07.1-store/spec.md`（VS1-18 与 VS1-20），未删改任何事实；紧随其后的“Part 2 演进与收口对照表”逐项指明各临时限制与边界桩在 Part 2a–2c 的关闭去向。

#### （原文 §1）为什么需要

新栈的会话一直用一个替身存储（`UnwiredStore`，每次读都返回 `blocked-by:D07.1`）。预处理点查的计划和执行器接通之后（D05.3 spec §10），执行器第一次读数据时，会话要按 Go 的事务流程开启一个事务（`LazyTxn` 等到 start ts 后调用 `kv.Storage.Begin`），于是停在替身存储上（`active transaction fail: blocked-by:D07.1`）。D05.3 spec §7 第 1 条早已把"新会话接上真正的存储与 oracle（`Begin` / `GetOracle`）"记给 VS1-20。

#### （原文 §2）范围

| Go | Rust | 级别 | 说明 |
|---|---|---|---|
| `tikvStore.Begin`（`tikv_driver.go:365`） | `TikvStore::begin`（`crates/store/src/driver/mod.rs`） | L1 | 把 `TxnOption`（start ts、txn scope）交给 client-go 边界的 `KVStore.Begin`，结果包成 `tikvTxn` |
| `tikvStore.Close`（`:347`） | `Storage::close` | L2 | client-rust 的客户端与 PoC 的读共用，最后一个句柄释放时关闭；没有 etcd、GC worker（驱动的 `Open` 属于第 2 部分）。新栈不关存储 |
| `KVStore.GetOracle`（client-go，经嵌入提升） | `TikvStore::get_oracle` → `PdOracle` | 胶水 + L3 边界 | `PdOracle.GetTimestamp` 从 PD 取 TSO；`GetLowResolutionTimestamp` 见 §4 |
| `KVStore.Begin`、`transaction.NewTiKVTxn`、`KVTxn` 的读与结束（client-go） | `crates/store/src/driver/tikv.rs` 的 `KVStore::begin`、`new_tikv_txn`、`KVTxn` | L3（ADR 0008） | 没有 start ts 时取 TSO；事务读走同一个 `KVSnapshot`；`Commit` / `Rollback` 见 §3 |
| `NewTiKVTxn`（`txn_driver.go:57`） | `txn_driver::new_tikv_txn` | L2 | `SetKVFilter` 和 MemDB 的大小限制只作用于写事务的 MemDB，不设 |
| `tikvTxn.Commit` / `GetSnapshot` / `Get` / `BatchGet` / `SetOption` / `GetOption` / `extractKeyErr` | `txn_driver.rs` | L1 / L2 | 见 §3 |
| `tikvTxn.Iter` / `IterReverse` | 桩 | — | `blocked-by:D07.1`：union store 的迭代器在 scanner 之上，属于第 2 部分 |
| `CopClient` 作为 `kv.Client`（Go 的 `CopClient` 嵌入 `kv.RequestTypeSupportedChecker`） | `impl kv::Client for CopClient` | 胶水 | 规划上下文的下推检查要 `GetClient()`；`Send` 交给已移植的 `CopClient.Send` |

`TikvStore` 实现 `kv::Storage`（`Begin`、`GetSnapshot`、`GetClient`、`Close`、`UUID`、`CurrentVersion`、`Name`、`Describe`、`GetMinSafeTS`），除下面 §4 的两个外都转到已移植的方法。

#### （原文 §3）只读事务（与 Go 的差异）

tidb-rs 是只读节点（宪章 §4.3），Rust 的 `kv.Transaction` 没有 `Set` / `Delete` / `LockKeys`。所以事务的 MemDB **永远是空的**：

- `Get`：Go 先查 MemBuffer，`ErrNotExist` 时读 snapshot；空 MemBuffer 一定是 `ErrNotExist`，于是读 snapshot，空值同样转成 `ErrNotExist`。照这个顺序写（L2：MemBuffer 是一个空的替身）。
- `BatchGet`：照 Go 用 `NewBufferBatchGetter(MemBuffer, nil, snapshot)`，MemBuffer 为空的替身。
- `Len` / `Size` 为 0，`IsReadOnly` 为 true。
- `Commit`：client-go 先检查 `valid`（否则 `ErrInvalidTxn`），关闭事务，然后 committer 发现没有 mutation（`mutations.Len() == 0`）直接返回。照这个顺序。没有悲观锁要回滚。
- `Rollback`：同样先检查 `valid`，然后关闭；没有 committer 要清理。
- `SetOption`：snapshot 读的选项照 Go 交给 `KVSnapshot`（隔离级别、优先级、not fill cache、snapshot ts、replica read、task id、runtime stats、sample step、staleness、store labels、resource group tag / name、request source、load-based replica read 阈值、读超时），事务自己的（`Pessimistic`、`GuaranteeLinearizability`、`TxnScope`、`SnapInterceptor`）记在事务里。只给 committer 和 MemDB 用的选项（schema checker、InfoSchema、commit hook、async commit、1PC、KV filter、commit ts 上界检查、assertion level、column maps、txn source、size limits、session id、生命周期钩子、prewrite 锁策略）接受但不保存：没有写事务的提交。选项值的 Rust 类型与 snapshot 的 `SetOption` 相同。
- `GetOption`：`GuaranteeLinearizability`、`TxnScope`、`RequestSourceInternal`、`RequestSourceType` 照 Go 回答；`TableToColumnMaps`（写路径的缓存）为 nil。
- **MaxTS 的读不缓存**（2026-11-24，点查短路径 VS1-20b）：`KVSnapshot` 底下的 client-rust snapshot 把读到的每个值存进自己的 buffer，之后同一个 key 直接返回 buffer 里的值；client-go 的 `KVSnapshot.Get` 不这样缓存（`s.mu.cached` 只由悲观锁填）。同一个读时间戳下这没有差别，但 MaxTS 的读每次都应读到最新提交的值。预处理语句保存的点查执行器（`ExecStmt.PointGet` 的复用）会拿同一个 MaxTS snapshot 再读：第一次的值会被一直返回（在 playground 上用 Go TiDB 改了那一行之后，tidb-rs 仍返回旧值，已复现）。所以读时间戳为 MaxTS 时，每次读都新建 client-rust snapshot；其他时间戳仍沿用（同一时间戳的值不变）。
- 事务的 `KVTxn` 只保存读用到的字段（start ts、valid、scope、causal consistency、pessimistic）；committer 才读的字段不保存。

#### （原文 §4）边界桩

| 位置 | 原因 |
|---|---|
| `tikvTxn.Iter` / `IterReverse` | union store 的迭代器（scanner，T11），第 2 部分 |
| `UUID`（client-go `KVStore.UUID`，`tikv-<cluster id>`） | client-rust 不暴露 PD 的 cluster ID；读路径不调用。trait 返回 `String`，桩以带 `blocked` 文本的 panic 表示 |
| `GetMinSafeTS`（client-go `KVStore.GetMinSafeTS`） | client-go 在后台按 store 维护 safe ts，client-rust 没有；只有 stale read 用，而 stale read 不进新栈（VS1 plan §4.3 第 0 步）。同样以 panic 表示 |

`UUID` / `GetMinSafeTS` 的 panic 由连接循环捕获（`tidb-mysql-protocol` 的 `conn.rs`，照 Go `clientConn.Run` 的 recover）：客户端收到 1105，连接关闭，半途的会话随连接丢弃；它不会作为 `blocked` 交给路由器回退。没有改成返回 `Result`，因为 `kv.Storage` 这两个方法在 Go 中就不返回错误，改 trait 要动所有实现；现在读路径不调用它们。

| 位置 | 原因 |
|---|---|
| `PdOracle.GetLowResolutionTimestamp` | client-go 保存最近一次的 TSO，后台按 `tidb_low_resolution_tso_update_interval` 刷新；client-rust 没有这个缓存。`tidb_low_resolution_tso` 不在路由器同步的变量里，开着它的会话不进新栈；万一走到，返回 `blocked`，不会拿一个更新的 TSO 冒充 |

#### （原文 §5）测试

- `KVTxn` 的 valid 状态机（`Commit` / `Rollback` 共用的 `end_txn`）有单测 `transaction_ends_once`：新事务有效，提交或回滚后结束，再次提交或回滚都是 `ErrInvalidTxn`。
- 其余函数都要连真实的 PD / TiKV 才能构造（`KVStore` 包着 client-rust 的 `TransactionClient`），没有单测替身；由 VS1-20 的端到端验证覆盖：ab `strict` 的 sysbench 点查全部在新栈上执行且与 Go 一致，sysbench 点查压测（`specs/VS1-vertical-slice/c2a-integration.md`）。会话层的事务流程（`Begin` 的参数、自动提交时的提交）由 `tidb-session` 的替身存储测试覆盖。
- govec：不适用（存储的调用，没有可按输入输出对照的计算）。

#### Part 1 → Part 2 演进与收口对照表

| Part 1 遗留限制 / 桩 | Part 2 演进方式与收口期次 |
|---|---|
| `KVSnapshot::new_client_snapshot` 仅透传 `retry_options` 与 `read_timeout`（`tikv.rs:442-458`）；`priority`/`request_source` 已记录未下传 | **Part 2a** 立即透传 `priority` & `request_source`（使用 `3d14660` 现有 `TransactionOptions`），并随 `CR-PR1` 补全 `not_fill_cache`、`task_id`、`sample_step`、`resource_group_tag`/`name` 与 `ScanRequest` 超时 |
| `TikvSnapshot::{iter, iter_reverse}`、`TikvTxn::{iter, iter_reverse}` 为桩 | **Part 2a** 彻底实现为有界流式正/反向扫描与 `UnionIter`（含 `CheckVisibility` 与 `SnapInterceptor`） |
| `TikvTxn::{set_vars, get_vars}` 未移植，`LazyTxn::set_vars` 未下发 | **Part 2a** 移植并接通 `LazyTxn` |
| `TikvStore::uuid` panic 桩 | **Part 2c**（+ `CR-PR3`）返回真实 `tikv-<cluster_id>`，紧贴 `store.rs` / `mc.cache` 真实调用方 |
| `SafePointCache` 已在 `Get`/`BatchGet`/`Copr` 接入，但 `Open` 与 `EtcdAddrs`/`TLSConfig` 仍由 `poc-kv`/`poc-server` 手工装配 | **Part 2c** 统一由 `TiKVDriver::open_with_options` + `etcd.rs` + `store.rs` 管理并保留控制面/数据面隔离 |
| `PdOracle::get_low_resolution_timestamp`、`TikvStore::get_min_safe_ts` 桩；`P1-1 ValidateSnapshotReadTS` 未移植 | **Part 2c**（+ `CR-PR3`）按 §7.1 决策闭环 |

---

### 2.1 `dulao5/client-rust` 前置 L3 PR 规划（`ADR 0008`）

逐核当前固定版本 `/home/admin/.cargo/git/checkouts/client-rust-.../3d14660` 的真实源码，确认已有资产与仍需补齐的 **3 个精简 `client-rust` PR**：

- **当前 `3d14660` 已有资产**：
  1. `TransactionOptions::{priority, request_source, read_timeout, retry_options}`；
  2. 流式正向 `Scanner<'a, PdC>` 与无生命周期的 `RemoteScanner<PdC>`（每批 `SCANNER_BATCH_SIZE = 256`、逐 region 顺序拉取、带 `liveness_target`）；
  3. 已生成的 `kvrpcpb::MvccGetByKeyRequest` / `tikvpb::TikvClient::mvcc_get_by_key`、`tikvpb::TikvClient::get_store_safe_ts`、`pdpb::PdClient::get_prev_region` 与 `kvrpcpb::Context` 全部字段（`isolation_level::RcCheckTs`、`not_fill_cache`、`task_id`、`resource_group_tag`、`resource_control_context`、`stale_read`、`replica_read`）；
  4. `Cluster.id: u64`（`src/pd/cluster.rs:28,138`，尚未公开给 `PdClient`/`TransactionClient`）与被动式 `pd::LowResolutionTs`（`MAX_AGE = 2s`，尚无后台循环与校验）。

- **待合入的前置小 PR 列表**：

| PR | 对应阶段 | 必须新增 / 修正的 L3 能力与关键实现约束 | 验收测试 |
|---|---|---|---|
| **`CR-PR1`** | **Part 2a 前置** | **1. 所有权分离的流式正/反向可配 `KVScanner`**：<br>• 在 `Snapshot` / `TransactionClient` 暴露无 `'a` 借用约束的 `into_scanner(range, scan_opts)`（内部持有 `Arc<PdRpcClient>` 与事务只读锁提示状态 `Arc<Mutex<...>>`）。原因是 `tidb-store::KVSnapshot` 将内部 snapshot 放在 `tokio::sync::Mutex` 中（`tikv.rs:434`），而 `Retriever::iter` 返回 `Box<dyn Iterator + 'a>`，不能跨多次 `next().await` 持锁。<br>• **反向流式扫描（严格对齐 `client-go/txnkv/txnsnapshot/scan.go:208-365`）**：在 `PdClient` 增加 `region_for_end_key(end_key)`（先查 `RegionCache` 覆盖 `end_key` 的前驱 region——`searchCachedRegionByKey(isEndKey=true)`，cache miss 或 `key == reg.start_key` 时调 PD `GetPrevRegion`），单页钳制 `[max(lower_bound, loc.start_key), next_end_key)`，发送 `ScanRequest { start_key: next_end_key, end_key: req_start_key, limit: batch_size, reverse: true }`；满页推 `next_end_key = last_key`，不满页推 `next_end_key = req_start_key`，当 `loc.start_key.is_empty()` 或 `last_key < lower_bound` 时置 `eof`。<br>**2. `ScanOptions` 与 `ScanResponse` 逐行错误修复**：<br>• `ScanOptions` 支持 `reverse: bool`、`batch_size: u32`（`<= 1` 回落 `256` 匹配 Go `DefaultScanBatchSize`）、`key_only: bool`、`sample_step: u32`、`not_fill_cache: bool`、`read_timeout: Option<Duration>`（接入 `max_execution_duration_ms` 与首轮超时，修复当前 `scan` 忽略 `read_timeout` 的已知问题）、`task_id: u64`、`resource_group_tag: Vec<u8>`、`resource_group_name: String`。<br>• **关键 bug 修复（对齐 `scan.go:157-170, 328-336`）**：当前 `src/transaction/transaction/scanner.rs:465-467` 对 `response.key_errors()` 统一返回 `MultipleKeyErrors`，遇到整批里仅个别名 pair 带 `pair.error`（锁）时会让未解锁路径或错报多键错误；且 `pair.key` 为空时需按 Go 从 `pair.error.locked.key` 补齐。改为：**响应级 `ScanResponse.error`** 走整页清锁重试；**pair 级 `pair.error`** 在推进到该 pair 时按 Go `resolveCurrentLock` 走单 key `get` 清锁（空值则跳过继续），`KeyOnly` 时同样如此。<br>**3. `Get` / `BatchGet` `Context` 透传补全**：`TransactionOptions` / `Snapshot` 增加 `not_fill_cache`、`task_id`、`resource_group_tag`、`resource_group_name` 写入 `kvrpcpb::Context`。 | `MockKvClient` + `MockPdClient` 单测：跨 3 个 region 正向/反向分页、`GetPrevRegion` 空 start_key 边界、`batch_size` 截断与 exact-multiple 满页 EOF、pair 级锁单键 `get` 解决与空值跳过、`ScanRequest` `Context` 与 `max_execution_duration_ms` 字段全断言 |
| **`CR-PR2`** | **Part 2b 前置** | **1. `MvccGetByKey` 原语**：为 `kvrpcpb::MvccGetByKeyRequest` 实现 `KvRequest` / `HasRegionError`（与 `has_str_error!` 兼容非空 `error` 字符串）；在 `TransactionClient` 暴露 `mvcc_get_by_key(&self, key: Vec<u8>, retry_backoff: Backoff) -> Result<kvrpcpb::MvccGetByKeyResponse>`（单 region `RegionMiss` 重试，返回原生 proto 响应给 `driver/helper.rs` 做精确错误文案、日志与 `ForRead = false` 锁解析循环）；同时暴露单个 `LockInfo` 的 `resolve_lock_info(&self, lock: kvrpcpb::LockInfo, caller_start_ts: u64, for_read: bool, backoff: Backoff)` 原语。<br>**2. `low_resolution_ts_or_refresh`（含严格不变量）**：**仅当 `LowResolutionTs` 缓存为空（`None`）或已过期（`> 2s`）时**拉取 1 次最新 TSO 并写入缓存；**若缓存持有未过期（`<= 2s`）但早于 `start_ts` 的时间戳，严禁刷新**，直接返回该缓存值让调用方按 Go 原路径触发 `"Snapshot ts=... is larger than latest allocated ts"` 错误（见 §6 #4 `go-gap`）。 | `MockKvClient` 验证 `MvccGetByKey` 遇到 `RegionMiss` 重试及返回值；`start_paused` 时钟单测验证空/过期才刷新、`<= 2s` 有效旧值绝不刷新 |
| **`CR-PR3`** | **Part 2c 前置** | **1. PD `cluster_id` 暴露**：在 `PdClient` / `PdRpcClient` / `TransactionClient` 暴露 `cluster_id(&self) -> u64`（返回已在 `Cluster.id` 中保存的集群 ID，无需额外网络 RPC），供 `TikvStore::uuid` 与 `mc.cache` 使用。<br>**2. `LowResolutionTs` 扩展（`N11 §4.4`）**：增加可配周期后台刷新（`set_update_interval(Duration)`，按需激活或随 `tidb_low_resolution_tso` 启用，`[10ms, 60000ms]`）、单飞化 `validate_read_ts(ts, is_stale)`（仅当 `ts > last` 时发单飞 `GetTimestamp`；含 `ErrFutureTSRead` / `ErrLatestStaleRead` / `MaxInt64 <= ts < MaxUint64` 检查）与 `stale_ts(prev: Duration)`。<br>**3. `SafeTsCache`（`GetStoreSafeTS`）**：按 store 维护周期刷新（默认 2s，调用 `tikvpb::Tikv/GetStoreSafeTS`）并返回 `min_safe_ts(txn_scope)`（配合未来 `D05.4 Part 2` stale read）。<br>**4. 可选协同（与 `D05.4` 联动）**：暴露 `IsolationLevel::RcCheckTs` 至 `Get`/`BatchGet`/`Scan` `kvrpcpb::Context.isolation_level`。 | `start_paused = true` 时钟单测：后台循环按 `set_update_interval` 更新、`validate_read_ts` 并发合并成 1 次 PD TSO 请求、`SafeTsCache` 取跨 store 最小值；验证 `cluster_id()` 与 PD handshake header 一致 |

---

### 2.2 Part 2a：流式正反向扫描、`UnionIter`、拦截器与读写隔离选项透传（解除 `D06.5 Part 2g` 核心阻塞）

1. **移植范围（`C_2a = 15` 新增匹配函数 + 补实 2 个 `snapshot.go` 桩）**：
   - `crates/store/src/driver/txn/scanner.rs`（`//! go-file: pkg/store/driver/txn/scanner.go`，**2 函数**）：`TikvScanner::{next, key}` 及 `tidb_kv::kv::Iterator` 全接口（`valid`, `key`, `value`, `next`, `close`）。
   - `crates/store/src/driver/txn/union_iter.rs`（`//! go-file: pkg/store/driver/txn/union_iter.go`，**9 函数**）：`new_union_iter`（`NewUnionIter`）、`UnionIter::{dirty_next, snapshot_next, update_cur, next, value, key, valid, close}` 严格 `L1`。
   - `crates/store/src/driver/txn/txn_driver.rs`（补齐 **4 函数**）：`TikvTxn::{iter, iter_reverse}`（通过 `EmptyIterator` 与 `NewUnionIter` 清除 `stubs.tsv:360-361`）、`TikvTxn::{set_vars, get_vars}`（清除 `TxnVars` 断链）。
   - `crates/store/src/driver/txn/snapshot.rs`（补实 `TikvSnapshot::{iter, iter_reverse}` **2 个运行期桩**，清除 `stubs.tsv:358-359`）：无 `SnapInterceptor` 时经 `KVSnapshot::iter` / `iter_reverse` 返回 `TikvScanner`；有 `SnapInterceptor` 时通过内部 `raw_snapshot` 引用传给 `interceptor.on_iter` / `on_iter_reverse`（严格禁止把 `Arc` 重包装为局部对象导致生命周期无法返回）。
   - `crates/store/src/driver/tikv.rs`（`L3` 边界扩充）：
     - 即时透传 `3d14660` 已有选项：在 `KVSnapshot::new_client_snapshot` 真正写入 `options.priority(...)` 与 `options.request_source(...)`；
     - 接入 `CR-PR1` 的 `KVSnapshot::scan_stream(start, end, reverse)`（每页严格执行 `SafePointCache::check_visibility(start_ts)`，命中 `RCCheckTS` 先调用 `check_supported()` 拒绝，并按 `ctx.kill_cancel` 响应取消；遵守与 `Get`/`BatchGet` 一致的 **MaxTS 读不复用客户端缓存**规则）；透传 `not_fill_cache`、`task_id`、`sample_step`、`scan_batch_size`、`resource_group_tag`、`resource_group_name`。

2. **边界与关键不变量**：
   - **无效迭代器永不 panic**：`TikvScanner` 与 `UnionIter` 在未定位、到达上/下界或关闭后调用 `key()` 必须返回静态 `&EMPTY_KEY`、`value()` 返回 `&[]`、`valid() == false`，与 `crates/kv/src/kv.rs:886-894` 契约及 `D06.2` `ReverseHashIterator` 严格一致。
   - **边界包含关系（半开语义，严格匹配 Go）**：
     - 正向 `Iter(k, upperBound)`：返回 `k <= key < upperBound`（`upperBound` 为空表示上界无界）；若在构造前即 `len(upperBound) > 0 && k >= upperBound`，直接返回无效空迭代器，**零 RPC**。
     - 反向 `IterReverse(k, lowerBound)`：返回 `lowerBound <= key < k`（`k` 为空表示从 keyspace 末尾开始；`lowerBound` 为空表示下界无界）；若 `len(k) > 0 && len(lowerBound) > 0 && k <= lowerBound`，直接返回无效空迭代器，**零 RPC**。
   - **`CheckVisibility` 时机与每页校验**：与 Go `scan.go:293-296` 对齐，每次底层 `getData` RPC 收到响应后立即检查 `SafePointCache::check_visibility(start_ts)`，先于缓存空页判断返回 `9001` / `9006`，避免扫空范围绕过 GC 检查。
   - **`extract_key_err` 转换**：`TikvScanner::next` 对底层错误严格走 `super::error::extract_key_err`，与 Go `scanner.go:29` 一致。
   - **流式内存有界性**：任一时刻单个 `TikvScanner` 内存仅保留 **当前 1 页**（至多 `scan_batch_size` 条 KV，默认 256）及边界键克隆，内存占用为 $O(\text{batch\_size})$ 而非全区间总行数 $O(N)$。
   - **本地单次读超时不变量（防止 `#481` 回退）**：`PocStorage::get_snapshot` 默认委托 `TikvStore` 后，`Domain` 元数据读不再经过 `poc-kv::with_read_timeout`。因此 **`TikvSnapshot::{get, batch_get}` 以及 `TikvScanner` 的每一次分页拉取，都必须在本地按次执行 `TiKVClientReadTimeout`（`tokio::time::timeout` 包裹单次调用，超时语义与 `poc-kv::with_read_timeout` 一致，Probe `1s` / FullLoad `5s`）**，严禁退回 `client-rust` 默认的 `30s`/`60s` 重试等待；同时 `Priority::High`、`RequestSource` 与 `ReplicaReadLeader` 继续由 `MetaReadPolicy::apply_snapshot_options` 统一设置在 `Snapshot` 上。

3. **Rule 11 默认生产调用方（零测试门控开关、零死代码）**：
   - **默认启用路径 1（`PocStorage::get_snapshot` 委托内嵌 `TikvStore`）**：在 `crates/poc/domain/src/ported_domain.rs` 中由 `PocStorage` 直接持有 `kv.store_driver()` 构造的 `TikvStore`（与 PoC 共用同一个 `client-rust` 客户端与 `SafePointCache`，零额外网络连接），`PocStorage::get_snapshot` 在生产路径上默认委托 `TikvStore::get_snapshot(ver)`——因此每一次 `Domain` schema 加载/增量刷新（`meta::Reader` 调用 `snap.iter()`）以及 MDL 扫描（`crates/domain/src/mdl.rs:221,246,362`）都会立即经由 `TikvSnapshot::{get, batch_get, iter, iter_reverse}` + 流式 `TikvScanner` 执行，并携带 `Priority::High` 与 `RequestSource`；
   - **默认启用路径 2（`poc-session` 新栈事务扫描）**：`crates/poc/session/src/lib.rs:122` 与 `router/newstack.rs:309` 早已默认接好 `new_store: Option<Arc<TikvStore>>`，新栈开启后所有经 `LazyTxn` 发起的范围/反向迭代器读取与变量配置即刻真实运行 `TikvTxn::{iter, iter_reverse, set_vars, get_vars}` + `UnionIter`；
   - 注：`TIDB_RS_POINT_GET=store-driver` 仅保留作为既有故障演练 harness 对照变量，不作为 Part 2a 的生产调用门控。

---

### 2.3 Part 2b：`store/helper` MVCC 与 `N0` 抽象（`PocStorage` 过渡激活 `Domain` Commit TS 并解除 `D06.2 Part 2` / `D06.5 Part 2g` 阻塞）

1. **移植范围（`C_2b = 2` 新增匹配函数）**：
   - `crates/store/src/driver/helper.rs`（`//! go-file: pkg/store/helper/helper.go`，**2 函数**）：
     - `new_helper`（`NewHelper`）
     - `Helper::get_mvcc_by_encoded_key_with_ts(&self, encoded_key: &[u8], start_ts: u64) -> Result<kvrpcpb::MvccGetByKeyResponse, Error>`（`GetMvccByEncodedKeyWithTS`）：
       - 常量 `MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET: u64 = 5000`（5s）；
       - 内部调用 `CR-PR2` 发送 `MvccGetByKeyRequest { key }`（RegionMiss 在 5s 预算内退避重试，非 region 错误映射 `derr::to_tidb_err`）；
       - 若 `mvcc_resp.error` 非空，按 Go `helper.go:148-154` 记录脱敏 `log_warn!`（`"get MVCC by encoded key failed"`, `"encodeKey" => redact::key(...)` 等）并返回错误；
       - 若 `mvcc_resp.info.is_none()`，返回 `"Invalid mvcc response result, the info field is nil"` 并记录 `log_warn!`；
       - **遇锁清锁（严格对齐 `helper.go:167-210`）**：当 `start_ts > 0` 且 `mvcc_resp.info.lock.is_some()` 时，调用 `CR-PR2` 的 `low_resolution_ts_or_refresh()` 取得 `latest_ts`（严格遵守"仅缓存空/过期 `> 2s` 才刷新，缓存有效 `<= 2s` 时即使小于 `start_ts` 也绝不刷新"不变量，见 §6 #4 `go-gap`）；若 `start_ts > latest_ts`，记录 `log_warn!` `"Snapshot ts=... is larger than latest allocated ts=..., lock could not be resolved"` 并返回错误（注：对于 `GetOldestSchemaVersion` 传入的 `start_ts = u64::MAX`，此行为与 Go `meta.go:2067` + `helper.go:173` 完全一致——锁未解时保底告警失败而不做危险清锁）；否则构造锁信息并在 **`ForRead = false`, `Lite = true`** 模式下清锁，若 `ttl > 0` 按 `BoTxnLock` 退避后 `continue` 重试（避免 `ForRead = true` 产生后台异步假成功，保证拿回提交后的最新 `Writes` 链）。
   - `crates/store/src/driver/mod.rs`：
     - 实现 `impl tidb_kv::kv::MvccStorage for TikvStore`，内部调用 `Helper::new_helper(self).get_mvcc_by_encoded_key_with_ts(...)` 并将 `kvrpcpb::MvccInfo` 映射为 `tidb_kv::kv::MvccInfo`。（`Helper.GetMvccByEncodedKey` 无 Part 2b 调用方，归 `D` 延后；`TikvStore::uuid` 归入 Part 2c 紧贴 `store.rs` 调用方。）
   - **顺带清理注解**：修正 `crates/store/src/driver/safepoint.rs:52,79,84` 3 处缺失的 `// glue:` 注解，消除 `converge.py` 噪音。

2. **Rule 11 默认生产调用方与跨块消除清单**：
   - **`PocStorage::mvcc_storage()` 默认透传（消除 `domain.rs:1258` & 零告警回归）**：`crates/poc/domain/src/ported_domain.rs` 中 `PocStorage` 在 `ported_domain.rs:313,322` 已通过 `kv.store_driver()`（`crates/poc/kv/src/lib.rs:638`）持有同底层连接的 `TikvStore`，在 Part 2b 起实现 `PocStorage::mvcc_storage() -> Option<&dyn MvccStorage>` 直接转发给 `TikvStore::mvcc_storage()`。
   - **即时激活 `Domain::get_timestamp_for_schema_version_with_non_empty_diff`（清除 `stubs.tsv:4`）**：`crates/domain/src/domain.rs:1258` 随即成为 Part 2b 默认生产调用方，每次 schema diff 增量/全量加载都通过真实 `Helper::get_mvcc_by_encoded_key_with_ts` 取回 `CommitTs > 0` 并存入 `InfoCache`（而非退回 `"cannot get store from domain"` 与 `schema_ts = 0`）。因此 Part 2b 可以干净删除 `report_schema_ts_blocked` 与 `schema_ts_blocked_reported` 标志，**零告警回归**，并更新 `crates/domain/tests/schema_ts_warning.rs`（验证：纯内存模拟存储归回 Go 原文错误 `"cannot get store from domain"`；真实/Mock `MvccStorage` 返回 Commit TS，无 Write 记录则返回 `"There is no Write MVCC info for the schema version"`）。
   - **直接解锁 `D06.2 Part 2` & `D06.5 Part 2g`**：
     - `D06.2` 的 `meta::get_oldest_schema_version` 可直接以 `mvcc: &dyn MvccStorage` 读取 `mSchemaVersionKey` 最早 `ShortValue`；
     - `D06.5 Part 2g` 待 `D06.2 Part 2` 就绪后接入 `InfoCache::gc_old_version`（清理 `crates/infoschema/src/cache.rs:356` 桩）并彻底剥离移除薄壳 `PocStorage`。

---

### 2.4 Part 2c：驱动注册打开（`store.go` / `etcd.go` / `TiKVDriver`）、`TikvStore::uuid`、`options.go`、Oracle 收口与全块归零

1. **移植范围（`C_2c = 17` 新增匹配函数 + `TikvStore::uuid` + `P1-1` + 2 处 Oracle 边界桩清零）**：
   - `crates/store/Cargo.toml`（复用 `workspace` 已有依赖，不新增外部包）：增加可选 feature `etcd = ["dep:etcd-client"]` 与可选依赖 `etcd-client = { version = "0.14", features = ["tls"], optional = true }`（与 `crates/domain/Cargo.toml:14,45` 完全同构，保证纯 Rust crate CI 继续无需 `protoc`，而集群接入层如 `poc-server` / `poc-domain` 启用 `etcd` feature）。
   - `crates/store/src/driver/options.rs`（`//! go-file: pkg/store/driver/options/options.go`，**1 函数**）：`get_tikv_replica_read_type`（`GetTiKVReplicaReadType`）按 `L1` 映射 `tidb_kv::option::ReplicaReadType` 七类枚举（与 `client-go-parity.md §3.1.1` 对照表一致）。`TikvSnapshot::set_option` / `TikvTxn::set_option` 均走此映射转换，而实际副本路由仍按既有策略受 `client-go-parity` / §7.1 `D10` 约束控制。
   - `crates/store/src/store.rs`（`//! go-file: pkg/store/store.go`，**7 函数**）：`register`（`Register`，使用 `LazyLock<RwLock<HashMap<String, Arc<dyn kv::Driver>>>>` 替代包级 `init()`）、`new`（`New`）、`new_store_with_retry`（`newStoreWithRetry`）、`load_driver`（`loadDriver`）、`is_new_store_retryable_error`（`isNewStoreRetryableError`）、`is_not_bootstrapped_error`（`IsNotBootstrappedError`）、`is_keyspace_not_exist_error`（`IsKeyspaceNotExistError`）；并在 `tidb-kv` 定义 `kv::Driver` 窄 trait（`open(&self, path: &str) -> KvFuture<'_, Arc<dyn Storage>>`）。
   - `crates/store/src/etcd.rs`（`//! go-file: pkg/store/etcd.go`，**3 函数**，`#[cfg(feature = "etcd")]` 并定义 `kv::EtcdBackend` 窄 trait 含 `etcd_addrs` / `tls_config`）：`new_etcd_cli`（`NewEtcdCli`）、`get_etcd_addrs`（`GetEtcdAddrs`）、`new_etcd_cli_with_addrs`（`NewEtcdCliWithAddrs`）。
   - `crates/store/src/driver/mod.rs`（补齐 `tikv_driver.go` 剩余 **6 函数** + 消除 `uuid` 桩）：
     - `with_security`（`WithSecurity`），外加 L2 Rust `DriverOption` 适配选项（`with_exec_pool`、`with_control_handle`、`with_tikv_connections`、`with_shared_safe_point`），确保由 `TiKVDriver::open_with_options` 打开的存储严格遵守 `#474 R-5` / `D06.5 Part 2f` 控制面 `ctrl_kv`（1 连接、`ControlRuntime`）与数据面 `kv`（`ExecPool` + 共享 `SafePointCache` / etcd 刷新任务）隔离语义（`WithTiKVClientConfig` 与 `WithPDClientConfig` 因全 Go 仓零调用方归 `D`/`X`）；
     - `TiKVDriver::{open, set_default_and_options, open_with_options}`（`Open`, `setDefaultAndOptions`, `OpenWithOptions`）：解析 `tikv://pd1,pd2?...` 路径，构造 PD/TiKV 客户端、构造/复用 `mc.cache["tikv-<cluster_id>"]` 缓存（与 `TikvStore::close` 联动摘除缓存，实现真实的多连接池共享或独立释放）；非空 `keyspaceName` 按 N11 §1 显式报错拒开（不静默降级 API V1）；
     - `TikvStore::uuid(&self)`（消除 `stubs.tsv:354`）：通过 `CR-PR3` 暴露的 `cluster_id()` 返回 `format!("tikv-{}", self.client.cluster_id())`（直接用于 `mc.cache`、`store.rs` / `domap` 键与启动标识，对齐 `tikv_driver.go:181`）；
     - `TikvStore::{etcd_addrs, tls_config}`（`EtcdAddrs`, `TLSConfig`）：从 PD `GetMembers` 收集 client URL 主机列表供 `Domain` / `SysVarSync` / `PrivilegeSync` 使用；`TLSConfig` 从 `config::Security` 构造 TLS 配置供 `etcd-client` 使用。
   - **Oracle 与 `P1-1` 收口**（依赖 `CR-PR3`）：
     - `crates/store/src/driver/tikv.rs`：`PdOracle::get_low_resolution_timestamp`（消除 `stubs.tsv:355`）、`PdOracle::set_low_resolution_timestamp_update_interval`（供 `tidb-domain::domain_sysvars` 在启动与 `SET GLOBAL tidb_low_resolution_tso_update_interval` 时注册回调 `hook_state::SetLowResolutionTSOUpdateInterval`，对应 `pkg/domain/domain_sysvars.go:129`）、`PdOracle::validate_read_ts`；
     - `crates/store/src/driver/mod.rs`：`TikvStore::get_min_safe_ts`（消除 `stubs.tsv:353`）接入 `SafeTsCache`（依 §7.1 调度或随 stale read 启用循环）；
     - `crates/sessionctx/src/context.rs`：按 `L1` 移植 **`P1-1` `validate_snapshot_read_ts`**（`pkg/sessionctx/context.go:253`：`store.get_oracle().validate_read_ts(...)`），解除 `sessionctx` 遗留注释豁免。

2. **Rule 11 真实生产调用方与 `poc-server` 集成**：
   - `crates/poc/server/src/main.rs` 启动流程收拢为通过 `tidb_store::store::register("tikv", ...)` 与 `tidb_store::store::new(&path)` 打开主存储（同时携带 `ExecPool` 与 `ControlRuntime` 参数形成数据面与控制面双句柄），使 `store.rs` / `etcd.rs` / `TiKVDriver` / `TikvStore::uuid` 成为生产主干入口。
   - 核查并清理 `crates/session/src/glue.rs` 的 `UnwiredStore`/`UnwiredSnapshot`（若 `Session::new` 仅剩测试调用则限制在 `#[cfg(test)]`，消除 `stubs.tsv:294-305` 的 10 条历史桩）。
   - 更新 `tidb-rs-tracker` 完成 `D=109` 精确豁免/重划及 `P1-1`/`P1-2` 核销，使 `converge.py --block D07.1` 达到 **`84 / 84 = 100%`**。

---

## 3. 解锁下游与 PoC 淘汰路径

| 下游块 / 遗留层 | 当前瓶颈 | D07.1 第 2 部分如何精准解除 |
|---|---|---|
| **`D06.2 Part 2`**（`meta.GetOldestSchemaVersion`） | `crates/infoschema/src/meta/mod.rs:11` 需要读 `mSchemaVersionKey` 历史 MVCC Write 条目 | **Part 2b** 在 `tidb-kv`（rank 5）提供 `MvccStorage` 并在 `tidb-store`（rank 11）实现 `Helper::get_mvcc_by_encoded_key_with_ts`，不打破 `N0` rank 9 < 11 约束 |
| **`D06.5 Part 2g`**（淘汰 `PocStorage` 与 `gc_old_version`） | `crates/poc/domain/src/ported_domain.rs` 当前使用 `scan_all` 全量缓冲且 `begin` / `NoCoprClient` / `iter_reverse` 返回 `blocked`；`domain.rs:1258` 取不到 Commit TS；`InfoCache::gc_old_version` 未清理 | **Part 2a** 起由 `PocStorage::get_snapshot` 默认切用内嵌 `TikvStore` 提供流式 `KvIterator`；**Part 2b** 起由 `PocStorage::mvcc_storage()` 透传提前打通 `domain.rs:1258` 真实 Commit TS（零 WARN 回归）；待 `D06.2 Part 2` 就绪后 **D06.5 Part 2g** 彻底移除薄壳 `PocStorage` 包装并接入 `InfoCache::gc_old_version` |
| **`D05.3 / D05.4`**（新栈执行器全表扫描与低精度/验证读） | 新栈 `TikvTxn::iter`/`iter_reverse` 与 `PdOracle::get_low_resolution_timestamp`、`ValidateSnapshotReadTS` 未通 | **Part 2a** 补全 `TikvTxn` 读写合并骨架（`EmptyMemBuffer` + `UnionIter`）；**Part 2c** 补齐 `P1-1` 与低精度 TSO / `SafeTs` 底座，直接支撑 `D05.4 Part 2`（stale read）与 `D12.1` |
| **`poc-kv` 与 `poc-server`** 双轨过渡 | 当前 `poc-kv::store_driver()` 绕过 `TiKVDriver::Open` 手工构造 `TikvStore` | **Part 2c** 接通 `store::new("tikv://...")` 与 `etcd::new_etcd_cli`，并保留 `ControlRuntime` 与 `ExecPool` 双客户端隔离 |

---

## 4. 外部契约、边界语义与可观测性

### 4.1 KV 请求协议、`Context` 透传与安全不变量

1. **`kvrpcpb::Context` 契约**：
   - `Get` / `BatchGet` / `Scan` 统一由 `KVSnapshot` 从 `SnapshotOptions` 生成真实请求上下文：`priority`（`Normal`/`Low`/`High`）、`request_source`（`internal_others`/`external`）、`not_fill_cache`、`task_id`、`resource_group_tag`、`resource_control_context.resource_group_name`、`max_execution_duration_ms`（首次 `tikv_client_read_timeout` 或默认 30s/60s）。
   - `IsolationLevel`：仅 `SI` 与 `RC`（按 SI 发送，解析锁保证结果一致）；`RCCheckTS` 在 `CR-PR3` 接入并显式决定前，**于读边界显式报错拒绝（决不静默降级为 SI，遵守宪章 §5）**。
   - `MaxTS`（`u64::MAX`）点查**绝不复用带本地读缓冲的 `client-rust::Snapshot`**，避免预处理点查复用返回陈旧值（沿用 Part 1 修复）。
2. **`ScanRequest` 与 `MvccGetByKeyRequest` 协议细节**：
   - 正向 `ScanRequest`：`start_key = next_start_key`, `end_key = min(upper_bound, loc.end_key)`, `reverse = false`, `limit = batch_size`（默认 256）, `key_only`, `sample_step`。
   - 反向 `ScanRequest`：`start_key = next_end_key`, `end_key = max(lower_bound, loc.start_key)`, `reverse = true`（通过 PD `GetPrevRegion` / region cache end_key 定位前驱 region）。
   - `MvccGetByKeyRequest`：仅传 `{ context, key }`，严格限定在 **5000ms 退避预算**（`MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET`）；清锁固定使用 `ForRead = false, Lite = true`（对齐 `helper.go:191-197`），绝不采用会提前放行的 `ForRead = true`，防止 `GetTimestampForSchemaVersionWithNonEmptyDiff` 读到半途/未决写入态。
   - **混合集群与共享锁安全**：继续遵循 `lock-resolver.md` / `mixed-cluster-locks.md`，遇乐观/悲观/async-commit/1PC/FK `SharedLock` 时，`Scan` 响应级锁按整页重试、pair 级锁通过单键 `get`（或 `ForRead` 解析）处理且若锁提交后值为空则自动跳过。

### 4.2 错误码映射表（`ToTiDBErr` & 边界契约）

| 场景 / 底层错误 | `tidb-rs` 映射错误 | MySQL 错误码 / 行为 | 说明与对照依据 |
|---|---|---|---|
| `BackoffExhausted`（各退避类型） | 对应 `ErrTiKVServerTimeout` / `ErrTiKVServerBusy` / `ErrTiKVStaleCommand` / `ErrResolveLockTimeout` (9005/9001等) / `ErrRegionUnavailable` (9005) | 同 client-go `longestSleepCfg` | `crates/store/src/driver/error.rs:155-169` |
| `SafePointCache::check_visibility` 超期 / 过旧 | `ErrPDServerTimeout` / `ErrGCTooEarly` | **`9001`** / **`9006`** | 扩充至 `TikvSnapshot::{iter, iter_reverse}` 每页 RPC 返回后强制执行 |
| `KeyError.conflict` / `KeyError.retryable` | `ErrWriteConflict` / `ErrTxnRetryable` | **`9007`** / TiKV retryable | `extract_key_err`（含 `Scanner::next`、`Get`、`BatchGet`、`Commit`） |
| `KillSignal`（查询中断/超时/内存/Runaway） | `ErrQueryInterrupted` / `ErrMaxExecTimeExceeded` / `ErrMemoryExceedForQuery` / `ErrMemoryExceedForInstance` / `ErrResourceGroupQueryRunawayInterrupted` | **`1317`** / **`3024`** / **`8175`** / **`8176`** / **`8253`** | `ctx.kill_cancel` 中断扫描页拉取；带真实 `[conn=<id>]` |
| `ValidateReadTS` 读未来 TS / `MaxUint64` StaleRead / 非法范围 | `oracle::ErrFutureTSRead` / `ErrLatestStaleRead` / 格式错（不经 `ToTiDBErr` 特化） | **`1105`**（跟随 Go） | 核实 Go `pkg/store/driver/error/error.go` 未对此二类错误做特殊映射（同 N11 §2.5） |
| `RCCheckTS` 未受支持拦截（`CR-PR3` 与相关隔离适配落地前） | `KVSnapshot::check_supported` 显式报错 | **`1105`**（或 `sessionctx` 设变量层 **`1235`** per §7.1 `D11`） | 绝不静默降级为 SI 读 |
| `TiKVDriver::open_with_options` 传入非空 keyspace / 未注册协议 | `errors::errorf(...)` | 启动失败 / 错误 | 跟随 Go `store.go:71` 及 `N11 §1`（不支持 API V2 keyspace） |

### 4.3 Prometheus 指标与结构化日志（`ADR 0006` / `D00.3` Rule B）

1. **Prometheus 指标**：
   - 已在 `dulao5/client-rust`（feature `client-go-metrics`）按 Go 名称/标签/桶位注满注册表：`tidb_tikvclient_request_seconds{type,store,stale_read,scope}`（`Scan` / 未来 `MvccGetByKey` 自动计入，其中 **Scan 与 Mvcc 应分别打标 `"Scan"` 与 `"MvccGetByKey"`**）、`tidb_tikvclient_rpc_net_latency_seconds`、`tidb_tikvclient_backoff_seconds{type}`、`tidb_tikvclient_region_err_total{type,store}`、`tidb_tikvclient_region_cache_operations_total{type,result}`（`CR-PR1` 的 `get_prev_region` miss 需按 `"get_region_when_miss"` 或 `"get_prev_region"` 同源记录）、`tidb_tikvclient_load_region_cache_seconds`、`tidb_tikvclient_lock_resolver_actions_total{type}`、`pd_client_cmd_handle_cmds_duration_seconds{type}`（`get_prev_region` 等）。
   - `CR-PR3` `ValidateReadTS` 发单飞 PD 请求时，同步按 Go `oracle/oracles/pd.go:644` 增加计数（对应 `tidb_tikvclient_validate_read_ts_from_pd_count` 如有 Grafana 需要，记在 `ADR 0006` 跟踪）。
2. **结构化日志与脱敏规范（`D00.3` / `check_log_parity.py` Rule B）**：
   - 新增日志（`store.rs` `"new store"` / `"new store with retry success"` / `"new store with retry failed"`、`helper.rs` `"get MVCC by encoded key failed"` / `"Invalid mvcc response result, the info field is nil"` / `"Snapshot ts=... is larger than latest allocated ts=..., lock could not be resolved"`、`tikv_driver.rs` `"using API V1."` / `"fail to parse client url from pd members"`）**全部**使用 `tidb_base::log_{debug,info,warn,error}!`，key 字段一律使用 `tidb_base::redact::key(...)` 脱敏，字段名/消息文案逐字对齐 Go，并通过 `check_log_parity.py` Rule B 校验。

---

## 5. 测试、故障演练与性能验收计划

| 分期 | 单元测试 / 模拟器验证（`cargo test` + `client-rust` mock） | 真实集群 / E2E / 性能对照（3-TiKV + Go v8.5.8 playground） |
|---|---|---|
| **CR-PR1 + Part 2a** | 1. **`UnionIter` 完整单元测试**（继承 Go `union_iter_test` 模式）：正向/反向合并、dirty 删除覆盖 snapshot、dirty 与 snapshot 同 key、错误传递、`!valid()` 时 `key()` 返回空键不 panic；<br>2. **`MockKvClient` / `MockPdClient` 扫描页机测试**：跨 3 region 正向/反向（`GetPrevRegion` & `start_key == ""`）、`batch_size` 整除与短页、上/下界交叉直接空返零 RPC、响应级锁重试、pair 级锁单 `get` 清锁（含空值跳过）、`ScanRequest` `Context` 全部字段断言；<br>3. **`TikvSnapshot` 集成单测**：`CheckVisibility` 在扫描返回 0 行/满页时均阻断 `9006` / `9001`、`RCCheckTS` 拒绝、`SnapInterceptor::on_iter` / `on_iter_reverse` 无死循环且零悬垂借用、`KillCancel` 取消正在等待的下一页；<br>4. **`TikvStore` 路径本地单次超时与预算恢复测试（守住 `#481`）**：模拟 `TikvStore` / `TikvScanner` 首页拉取卡住超过 `TiKVClientReadTimeout`（Probe `1s` / FullLoad `5s`），验证本地按次超时立即返回可重试超时错误（不卡等 `30s`/`60s`），随后由 `MetaReadPolicy::retry_budgeted` 在第二轮成功恢复；<br>5. **`LazyTxn::set_vars` / `TikvTxn::set_vars`**：验证 `backoff_weight` 实际放大退避预算（`20s * weight`）。 | 1. **#560 大表流式内存证明**：通过默认经 `PocStorage` 走内嵌 `TikvStore` 的 `Domain` 加载单库 **100k 张表** `mTables` hash（对照修改前 `PocSnapshot::scan_all` 基线 vs Part 2a 流式 256/页），用 `jemalloc stats.allocated` 与峰值 RSS 证明迭代器自身堆分配恒定在 **$O(\text{batch\_size})$**（消除数百 MB 一次性 `Vec<KvPair>` 尖峰）；<br>2. **真实集群跨 region 正/反向扫描 & 混合锁**：在多 region 表执行正/反向扫描，注入活跃/过期乐观锁、async-commit 锁与共享锁，对比 Go v8.5.8 行序与结果 100% 一致；<br>3. **`tools/ab/faults/run.sh` 回归**：扩展范围扫（`range`/`reverse_range`）运行 `kill_tikv`、`net_cut`、`wide_rows`，0 错误且延迟曲线与 Go 对齐。 |
| **CR-PR2 + Part 2b** | 1. **`Helper::get_mvcc_by_encoded_key_with_ts` 单测（Mock TiKV）**：正常返回 `Writes`、空 `Info` 报错、`mvcc_resp.error` 非空报错、`RegionMiss` 5s 退避重定位、遇锁校验 `start_ts > latest_ts` 告警报错、`start_ts <= latest_ts` 用 `ForRead = false` 清锁并退避重试；<br>2. **不变量校验**：`low_resolution_ts_or_refresh` 在缓存持有未过期（`<= 2s`）但 `< start_ts` 的时间戳时绝不向 PD 刷新；<br>3. **`schema_ts_warning.rs` 演进**：纯内存 mock `Storage` 精确返回 `"cannot get store from domain"`；有 `MvccStorage` 时 `Domain::get_timestamp_for_schema_version_with_non_empty_diff` 准确取出真实 `CommitTs`。 | 1. **真实 TiKV v8.5.8 联调**：在 playground 上执行真实 DDL 写入 `mDiff:<ver>` 与 `mSchemaVersionKey`，验证：(a) 经 `PocStorage::mvcc_storage()` 透传后 `Domain` 热/冷 reload 即时取回 `CommitTs > 0`（匹配 TiKV 真实写入版本，无 `"cannot get store from domain"` WARN）；(b) `meta::GetOldestSchemaVersion` 与 `InfoCache::gc_old_version`（配合 `D06.2/D06.5`）可安全回收旧版索引项；<br>2. **`ab` 历史/DDL 并发一致性**：并发 DDL 后执行 `tidb_snapshot` 历史读，不再每次 miss schema cache。 |
| **CR-PR3 + Part 2c** | 1. **`store.rs` 单测**：重复 `register` 报错、大小写不敏感 scheme、未注册 scheme 报错、可重试错误识别（`NOT_BOOTSTRAPPED` / `ENTRY_NOT_FOUND` / retryable）、重试耗尽日志；<br>2. **`TiKVDriver` 参数 & `TikvStore::uuid` 单测**：keyspace 非空显式拒开、`mc.cache` 同一 cluster 复用与 `Close` 后移除、`tikv-<cluster_id>` 格式、`EtcdAddrs` PD GetMembers 解析与失败 5s 退避；<br>3. **`P1-1 ValidateSnapshotReadTS` 单测**：`readTS == MaxUint64`（stale 报 `ErrLatestStaleRead`、非 stale 放行）、`MaxInt64 <= readTS < MaxUint64` 报错、未来 TS 单飞查询 PD 并返回 `ErrFutureTSRead`；<br>4. **`check_rulings.py` & `check_layers.py` & `check_log_parity.py` & `converge.py --block D07.1`** 全通过（**`84/84 = 100%`**, 0 unannotated errors, 0 dead stubs）。 | 1. **真实节点启动全流程验证**：`poc-server` 通过 `store::register` + `store::new("tikv://...")` 统一启动并维持 `ControlRuntime` (`ctrl_kv`) / `ExecPool` (`kv`) 分离、`etcd` watch & safe point 周期刷新、`SIGTERM` 5 步优雅关闭释放驱动连接与 cache；<br>2. **全量 `ab` & `faults` 回归**（含 `SET @@tidb_snapshot` / 未来 TS 拦截校验），零回归。 |

---

## 6. 与 Go v8.5.8 的已知差异

| # | 差异点 | 类别 | Go v8.5.8 行为与位置 | tidb-rs 行为与理由 |
|---|---|---|---|---|
| 1 | **MemDB 与写事务全部不移植** | 永久（宪章 §4.3） | `unionstore_driver.go`（27 函数）、`txn_driver.go` 写/加锁/fair-locking（22 函数）、`StartGCWorker`、`WithTxnLocalLatches`、`GetMemCache` | 只读节点仅保留 `EmptyMemBuffer` 与读选项；所有写操作在 SQL 围栏层与 trait 边界拒绝。`UnionIter` 按 L1 移植以便若未来引入局部只读/临时状态可直接合并，当前固定合并 `EmptyIterator` 与 `TikvScanner`。 |
| 2 | **`client-rust` L3 内部机制差异** | L3（`ADR 0008`） | client-go 采用 goroutine `Backoffer`、4 路并行并发扫区预加载、内嵌 `trace` 拦截器与全局 `mc.cache` | 使用 `client-rust` 异步状态机、`RemoteScanner` 单 region 逐页拉取、时间预算 `Backoff`、`KVStore::check_visibility`（本地 `SafePointCache`）与共享底层连接；`SourceStmt` 追踪注入延至 `D14.0`。 |
| 3 | **同一个 `KVSnapshot` 上读操作互斥串行，MaxTS 禁用局部读缓存** | L2 / L3（Part 1 保留） | client-go 允许并发读、不缓存 `Get` 结果（除悲观锁） | `KVSnapshot.inner` 使用异步互斥锁；`ts == u64::MAX` 每次重建底层 snapshot 防止读缓存返回陈旧值。`KVScanner` 已拆出独立所有权，不长时间占用该锁。 |
| 4 | **`GetMvccByEncodedKeyWithTS` 空/过期低精度 TSO 刷新（`go-gap`）** | **`go-gap`**（L3，Part 2b 过渡至 Part 2c `CR-PR3` 后消解） | `helper.go:168-178` 调用 `GetLowResolutionTimestamp`（默认由后台 2s 协程保底非空）；若遇到缓存未就绪或落后 `startTS`，Go 返回 `"Snapshot ts=... is larger than latest allocated ts=..., lock could not be resolved"`（`Domain` 打 WARN 并回退 `schema_ts = 0`） | 在 `CR-PR3` 补齐后台刷新前，`client-rust` 仅维持被动 2s `LowResolutionTs` 缓存；Part 2b 引入 `low_resolution_ts_or_refresh` 会在空/过期分支改变可观测行为（Go 可能失败而 tidb-rs 取回新 TSO 继续清锁）。**严格不变量**：**仅当缓存为空（`None`）或已过期（`> 2s`）时才向 PD 刷新 1 次 TSO**；**当缓存持有未过期（`<= 2s`）但旧于 `start_ts` 的有效时间戳时绝不刷新**，严格沿用 Go 的出错与回退路径。待 `CR-PR3` 按 §7.1 `D07.1-D1` 合入后台循环后此差异即收口。 |
| 5 | **`GetOldestSchemaVersion` / `domain` 跨层经 `MvccStorage` 投影** | L2（`N0` 分层） | `helper` 接口直接暴露 Go `Storage` 与 `*kvrpcpb.MvccGetByKeyResponse` | `Helper` 在 `tidb-store` 暴露完整 proto 响应，`tidb-kv` 暴露精简 `MvccStorage` DTO 供 rank 9 `tidb-infoschema` 与 rank 12 `tidb-domain` 无环调用，外部可观测结果完全一致。 |
| 6 | **PD-HTTP / HotRegion / `GetMvccByEncodedKey` / `GetLockWaits` 等 31 个函数延后** | 阶段性延后（Rule 11） | `helper.go`（30）与 `tikv_driver.go::GetLockWaits`（1）由 HTTP/内存表/统计/杂项函数调用 | 在 `D08.9`、`D03.2`、`D12.13`（`DATA_LOCK_WAITS` 等）、`D11` 移植前不引入死代码。 |
| 7 | **`tidb_replica_read` 与 `tidb_rc_read_check_ts` 暂态策略** | 见 §7.1（继承 `N11 D10`/`D11`） | 支持全部 replica read 与 `RCCheckTS` | 待 `client-go-parity.md` `RR-1`–`RR-7` 与 `CR-PR3` `RcCheckTs` 落地期间的行为策略，需按 §7.1 确认并统一更新 `docs/compatibility.md`。 |

---

## 7. 决策（严格遵守 `CONSTITUTION.md` 第九章）

> **结论先行**：**Part 2a 与 Part 2b 均不存在新的阻塞性 `CONSTITUTION.md` §9.1 负责人待决项**——两期均严格按 Go v8.5.8（L1）与既有 `ADR 0008`（L3）实现，可直接随前置 `CR-PR1` / `CR-PR2` 启动开发。**仅 Part 2c 涉及 `N11` 已标注归属 `D05.4`/`D07.1` 的 3 项既有 `§9.1` 历史遗留决策（至今尚未进 `rulings.toml`）**，汇整于 §7.1 供一次性拍板；其余包划分、接口抽象、tracker 重划与阶段排序均属 §7.2 维护者权限。

### 7.1 需要负责人决定（`CONSTITUTION.md` §9.1）

| # | 议题与背景 | 选项 | 维护者建议与依据 |
|---|---|---|---|
| **`D07.1-D1`**（继承 `N11 D9`） | **低精度 TSO 后台刷新（`PdOracle.GetLowResolutionTimestamp` 与 `tidb_low_resolution_tso`）**<br>当前 `client-rust` 的 `LowResolutionTs` 仅在业务查询附带取 TSO 时被动记录（2s 过期），无后台定期刷新循环（Part 1 遇到 `tidb_low_resolution_tso=ON` 返回 `blocked`）。是否要在 Part 2c（`CR-PR3`）按 Go 加入可由 `tidb_low_resolution_tso_update_interval`（10–60000 ms）控制的后台刷新循环？ | **(a)** 保持被动缓存（超过 2s 无 TSO 时由首条低精度读同步取 1 次 TSO，偏离 Go "0 TSO RTT" 与稳定延迟特性，且需在 `docs/compatibility.md` 记录）；<br>**(b)** 照 Go 加入按需/可配后台刷新循环（仅在开启 `tidb_low_resolution_tso` 或存在 stale read 时以 `tidb_low_resolution_tso_update_interval` 周期刷新），关闭开关时无额外 PD 请求。 | **建议选 (b)**（与 `N11 §6 D9` 一致）：实现简单且完全消除用户可见的偶发 TSO RTT 毛刺，在默认关闭场景下也不增加集群 PD 压力。 |
| **`D07.1-D2`**（继承 `N11 D10` & 修复文档口径矛盾） | **`tidb_replica_read` 与 `tikv_client_read_timeout` 在 `RR-1`–`RR-7` 完成前的用户可见策略**<br>当前存在文档与规范矛盾：`docs/compatibility.md:102` 记为"接受但静默读 leader"，而 `N11 D10` 与 `client-go-parity.md §3.1.4` 要求依宪章第五条对非 `leader` 取值报错；另外 `client-go-parity.md` §3.1.4 曾记录优先 `RR-1..RR-3`（短超时切 follower），但 `rulings.toml` 尚无对应临时裁决。 | **(a)** 维持静默读 leader 直至 `RR-4..7` 完成；<br>**(b)** 遵循宪章第五条与 `N11 D10`：`RR-4..7` 合入前，`SET tidb_replica_read` 为非 `leader` 值直接报错 `1235`（`ErrNotSupportedYet`，`learner` 保持 Go 兼容警告或报错）；待 `RR-1..RR-3` 落地后，`tikv_client_read_timeout` 完整实现慢 leader 切 follower 重试；在此期间同步更新 `docs/compatibility.md` 与 `rulings.toml`（若需临时放行）。 | **建议选 (b)**：守住宪章第五条“不支持不静默忽略”，明确与 `client-go-parity.md §3.1` 进度解耦——**Part 2a/2b 不等待 `RR-1..RR-7`**，立即解除 `D06.2`/`D06.5` 阻塞。 |
| **`D07.1-D3`**（继承 `N11 D11`） | **`tidb_rc_read_check_ts` 在 `CR-PR3` 完成前的用户可见策略**<br>悲观 RC 事务开启 `tidb_rc_read_check_ts = ON` 时，若不随请求发送 `IsolationLevel::RcCheckTs` 就会退化为 stale read。目前 `crates/session/src/glue` / `sessiontxn` 报 `1235`，`KVSnapshot::check_supported` 报内部错误 `1105`。是否确认：**在 `CR-PR3`（含 `D05.4` 遇 `WriteConflict` 重试循环）合入前，统一在 `SET tidb_rc_read_check_ts = ON` 或执行阶段按 `1235` 显式拒绝**（之后对齐 Go 支持）？ | **(a)** 先在 `1235` 严格拒绝（`N11 §6 D11` 方案 (b)），待 `CR-PR3` + `D05.4 Part 2` 就绪后切换为完整支持（方案 (a)）；<br>**(b)** 永久不支持（`X`）`tidb_rc_read_check_ts`。 | **建议选 (a)**：既绝对避免错结果（stale read），又保留与 Go v8.5.8 最终完整对齐路径。 |

### 7.2 维护者已定（`CONSTITUTION.md` §9.2，不改变用户可见语义）

1. **三阶段增量拆分与默认真调原则**：按 `Part 2a`（流式扫描 + `UnionIter` + 已有 `priority`/`request_source` 透传，默认经 `PocStorage::get_snapshot` 与 `poc-session` 新栈直接运行）→ `Part 2b`（`helper` `NewHelper` + `GetMvccByEncodedKeyWithTS`，默认经 `PocStorage::mvcc_storage()` 即时消除 `domain.rs:1258` 桩并解除 `D06.2`/`D06.5` 阻塞）→ `Part 2c`（`store.rs` / `etcd.rs` / `TiKVDriver` / `TikvStore::uuid` / `options.rs` / `P1-1` 与 tracker 归零）顺序执行，严格保证每一期合入 `main` 时都有默认启用的真实生产路径（Rule 11）。
2. **`N0` `layers.toml` 接口倒置方案**：在 `tidb-kv`（rank 5）新增 `MvccStorage`、`Oracle`（与 `sessiontxn` 统一）、`Driver`、`EtcdBackend` 窄 trait 及默认返回 `None` 的 `Storage` 扩展方法；修改 `SnapshotInterceptor::{on_iter, on_iter_reverse}` 生命周期为 `<'a: 'f, 'f>`，不改动任何低层 crate 的依赖有向图。
3. **`tidb-store` 的 `etcd` Cargo Feature 门控**：沿用 `crates/domain/Cargo.toml` 模式，把 `etcd-client` 置于可选 feature `etcd` 之下，保持纯 Rust 模块单元测试 CI 免受 `protoc` 构建依赖影响。
4. **控制面与数据面物理隔离保留**：`TiKVDriver::open_with_options` 通过 `DriverOption` 注入 `ExecPool`、`ControlRuntime` 与共享 `SafePointCache`，保证重构为标准 `store::new` 入口时不破坏 `#474 R-5` 控制面防饿死不变量。
5. **109 项非移植 / 延迟函数的 tracker 归属清理**：
   - `unionstore_driver.go`（27）、`txn_driver.go` 写路径（22）、`tikv_driver.go` 写/委托/死桩/零调用（8，含 `WithTiKVClientConfig` 与 `WithPDClientConfig`）、`P1-2` Savepoints（6）全部登记为只读节点永久 `X`；
   - `tikvStore.GetMPPClient`（1）与 `helper.go` TiFlash 4 项登记 `DEF.MPP`；
   - `pdtypes/region_tree.go`（4，Go v8.5.8 仅 `pkg/lightning/backend/local/localhelper_test.go` 调用，零非测试调用方）与 `pdtypes/typeutil.go`（10，零非测试调用方）共 14 项登记 `X`；
   - `helper.go` 其余 30 项（`Helper.GetMvccByEncodedKey` 与 29 个 PD-HTTP / HotRegion / RegionFrameRange / `GetMvccByStartTs`）按 Rule 11 延后并重划归属至真实调用块（`D08.9`/`D03.2`/`D12.13`/`D11`）；
   - `tikvStore.GetLockWaits`（1 项）单独延迟归属 **`D12.13`（`DATA_LOCK_WAITS`）**；
   - `injectTraceClient.{SendRequest, SendRequestAsync}`（2 项）标为 L3 `ADR 0008` / 延迟至 `D14.0`。
6. **`GetMvccByEncodedKeyWithTS` 空/过期低精度 TSO 刷新（`go-gap`，§6 #4）**：在 `CR-PR3` 后台刷新就绪前，仅当 `LowResolutionTs` 缓存为空或已过期（`> 2s`）时拉取 1 次 TSO 并刷入缓存；缓存持有未过期（`<= 2s`）但 `< start_ts` 的有效值时严格不刷新，保证触发与 Go 一致的出错路径。
7. **`UnwiredStore` 收口与 `safepoint.rs` 注解补齐**：确认 `crates/session/src/glue.rs` `UnwiredStore` 仅服务 `Session::new` 测试路径后，将其限于 `#[cfg(test)]`（从 `stubs.tsv` 消除 10 条历史桩）；同步补齐 `safepoint.rs` 3 处 `// glue:` 注解。

### 7.3 本文所用 ID

| ID | 含义 |
|---|---|
| `D00.1` / `D00.3` | Session context 基础定义（`ValidateSnapshotReadTS`, `P1-1`）/ 运行时日志与 Rule B 脱敏格式 |
| `D03.2` | Server HTTP handlers（`tikv_handler.go`，调用 `helper.go` PD-HTTP / Region / MVCC 辅助接口） |
| `D05.2` / `D05.3` / `D05.4` | SessionVars（`P1-2` Savepoints）/ 会话与 `LazyTxn` / `sessiontxn` 事务上下文与 stale read |
| `D06.2` / `D06.3` / `D06.4` / `D06.5` / `D06.6` | `meta` 读取（`GetOldestSchemaVersion`）/ InfoSchema v2（`InfoCache::gc_old_version`）/ table 抽象 / Domain（`getTimestampForSchemaVersionWithNonEmptyDiff`、`PocStorage` 退役）/ 内存表 |
| `D07.0` / `D07.1` / `D07.2` / `D07.3` | `tidb-kv`（rank 5）/ **存储驱动（本块，rank 11）**/ Coprocessor / DistSQL |
| `D08.9` / `D10.1` / `D11` / `D12.1` / `D12.13` / `D14.0` / `D14.1` | 杂项函数（`TIDB_MVCC_INFO`）/ 物理算子 / 统计信息 / 读执行器 / 内存表扫描（`DATA_LOCK_WAITS`、热区表）/ execdetails 与 tracing / Prometheus 指标 |
| `DEF.MPP` / `N0` / `N3` / `N10` / `N11` | TiFlash/MPP 不支持 / Crate 分层 / 并发与取消 / 资源管控 / 集群成员与只读节点例外规范 |
| `ADR 0006` / `ADR 0008` / `CR-PR1..CR-PR3` | Prometheus 指标对齐 / `client-rust` 替换 client-go（L3）/ 第 2 部分 `dulao5/client-rust` 前置 PR 编号 |
| `VS1-18` / `VS1-20` / `T11` / `P1-1` / `P1-2` | 点查快照第 1 部分 / 点查只读事务第 1 部分 / scanner 任务代号（Part 1）/ D00.1 移交 `ValidateSnapshotReadTS` / D05.2 移交 6 个 Savepoint 方法 |
