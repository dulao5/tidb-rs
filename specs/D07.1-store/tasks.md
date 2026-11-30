# D07.1 存储驱动（tasks）

状态已按 [spec.md](spec.md) 统一更新（覆盖 Part 1 已完成基线、`dulao5/client-rust` 前置 L3 PR `CR-PR1`–`CR-PR3`、Part 2a–2c 分期落地、`PocStorage` 解除阻塞路线、全仓 `blocked-by:D07.1` 桩与 `P1-1`/`P1-2` 收口及 tracker 归零）。

**闭集计数基线（Go TiDB v8.5.8 `16` 文件 / `193` 函数）**：
- **第 1 部分已完成（`A`）**：`50/193`（其中 `snapshot.go` 内 `Iter`/`IterReverse` 2 个注解已占坑但运行期仍为桩，将在 Part 2a 补实）。
- **第 2 部分目标移植（`C`）**：**`37` 个函数**（`Part 2a: 15` + `Part 2b: 3` + `Part 2c: 19`），`converge` 进度为 `50 → 65 → 68 → 87/87 (100%)`。
- **第 2 部分豁免 / 延迟闭集（`D`）**：**`106` 个函数**（`X` 写路径与无调用 `pdtypes` `69` + `DEF.MPP` `5` + 按 Rule 11 延后至调用块的 `helper.go` 29/`GetLockWaits` 1/`injectTraceClient` 2 共 `32`）。

---

## 从 P1 继承（并入 Part 2c 收口）

- [ ] **P1-1**（D00.1，`pkg/sessionctx/context.go:253`）`ValidateSnapshotReadTS`：通过 `tidb-kv::Storage::get_oracle` + `Oracle::validate_read_ts`（`CR-PR3`）按 `L1` 移植至 `crates/sessionctx/src/context.rs`，移除注释暂免。
- [ ] **P1-2**（D05.2，`pkg/sessionctx/variable/session.go:447-516`）6 个 Savepoint 方法（`TransactionContext.{AddSavepoint, DeleteSavepoint, GetCurrentSavepoint, ReleaseSavepoint, RestoreBySavepoint, RollbackToSavepoint}`）：核实仅操作写路径 `MemDBCheckpoint`/`TableDeltaMap`/`pessimisticLockCache` 且 `crates/sql/tests/fences.rs:48,61` 与 `crates/sessionctx/src/variable/session_state.rs:187` 已固定返回 `1235`（`X`），在 `tidb-rs-tracker` 转为永久豁免 `X` 并从移交列表清除。

---

## 第 1 部分：点查读取与只读事务基线（VS1-18 & VS1-20，已完成）

函数清单为 `specs/VS1-vertical-slice/functions.tsv` 中 VS1-18（`40/40`）与 VS1-20（`10/12` + `tikvTxn.{Iter, IterReverse}` 2 桩）。代码在 `crates/store/src/driver/`，client-go 边界位于 `driver/tikv.rs`（`ADR 0008`）。

- [x] `tikvSnapshot.{Get, BatchGet, SetOption}`、`NewSnapshot`、`getTiKVIsolationLevel`、`getTiKVPriority`、`toTiKVKeys`
- [x] `ToTiDBErr`、`extractKeyErr`、`newWriteConflictError`、`prettyWriteKey`、`prettyLockNotFoundKey`、`genKeyExistsError`
- [x] `backoff.Backoffer`（11 函数，经 `client-rust` `Backoff::time_budget` 对齐 `20s × weight = 40s` 预算）
- [x] `BufferBatchGetter`（6 函数，含 L3 移植 `TikvBufferBatchGetter`）
- [x] `tikvStore` 的 `Name` / `Describe` / `GetClient` / `GetCodec` / `GetSnapshot` / `CurrentVersion` / `Begin` / `Close` 与 `NewTiKVTxn` / `tikvTxn.{Commit, GetSnapshot, Get, BatchGet, SetOption, GetOption, extractKeyErr}`
- [x] `SafePointCache::check_visibility` 在 `KVSnapshot::{get, batch_get}` 与 `copr` 接入（99s 超期报 `9001`，`start_ts < safe_point` 报 `9006`）；MaxTS 点查不复用客户端读缓冲（VS1-20b）；`TIDB_RS_POINT_GET=store-driver` `tools/ab/faults/run.sh` 故障对比完成
- ⏳ 遗留至 Part 2 解决的 Part 1 边界桩：
  - `tikvSnapshot.{Iter, IterReverse}`（`stubs.tsv:358-359` → **Part 2a**）
  - `tikvTxn.{Iter, IterReverse}`（`stubs.tsv:360-361` → **Part 2a**）
  - `TikvStore::uuid`（`stubs.tsv:354` → **Part 2b**）
  - `PdOracle::get_low_resolution_timestamp`（`stubs.tsv:355`）与 `TikvStore::get_min_safe_ts`（`stubs.tsv:353` → **Part 2c**）
  - `ExtractKeyExistsErrFromHandle` / `ExtractKeyExistsErrFromIndex`（`blocked-by:D06.4`，写路径）

---

## 第 2 部分前置：`dulao5/client-rust` L3 对齐 PR（`ADR 0008`）

| # | PR | 关联期次 | 改动内容（基于 pinned `3d14660`） | 验收标准 | 状态 |
|---|---|---|---|---|---|
| **CR-PR1** | `client-rust` | **Part 2a** | 1. 抽出无 `'a` 借用约束的 `Snapshot::into_scanner` / `TransactionClient::scanner(ts, opts, range, scan_opts)`（内部持 `Arc<PdRpcClient>` 与快照锁提示，不阻塞 `tokio::sync::Mutex`）；<br>2. 新增反向流式扫描：`PdClient::region_for_end_key`（`RegionCache` + `GetPrevRegion`）、单页钳制 `[max(lower_bound, loc.start_key), next_end_key)` 与 `next_end_key` 推进（严格对齐 `client-go` `scan.go:208-365`）；<br>3. `ScanOptions` 补齐 `batch_size`（<=1 回落 256）、`key_only`、`sample_step`、`not_fill_cache`、`read_timeout`（接入 `max_execution_duration_ms`）、`task_id`、`resource_group_tag`、`resource_group_name`；`Get`/`BatchGet` `Context` 同步接入 `not_fill_cache`、`task_id`、`resource_group_tag`、`resource_group_name`；<br>4. 修复 `scanner.rs:465-467` 对 `ScanResponse.pairs[i].error` 错报 `MultipleKeyErrors` 的问题，改按 `scan.go:157-170` 在推进 pair 时单键 `get` 清锁（空值跳过），仅响应级 `ScanResponse.error` 重试整页 | Mock KV/PD 单测覆盖正/反向跨 3 region 分页、`GetPrevRegion` 空 start_key 边界、`batch_size` 边界、pair 级锁单键解决、`Context` & `max_execution_duration_ms` 字段断言全通过 | 未开始 |
| **CR-PR2** | `client-rust` | **Part 2b** | 1. `kvrpcpb::MvccGetByKeyRequest` 实现 `KvRequest`/`HasRegionError`（与字符串 error 兼容）并暴露 `TransactionClient::mvcc_get_by_key` + 单锁 `resolve_lock_info(..., for_read)`；<br>2. `PdClient`/`PdRpcClient`/`TransactionClient` 暴露 `cluster_id(&self) -> u64`（直接读取 `Cluster.id`）；<br>3. 暴露 `low_resolution_ts_or_refresh()` 供内部在缓存超期时拉取新 TSO 并刷新 | Mock 单测验证 `MvccGetByKey` `RegionMiss` 重试与非空 `error` 返回、验证 `cluster_id()` 与 PD handshake header 一致 | 未开始 |
| **CR-PR3** | `client-rust` | **Part 2c** | 1. 扩展 `pd::LowResolutionTs`：可配周期后台刷新（`set_update_interval`，`[10ms, 60000ms]`，按需/开关触发）、单飞化 `validate_read_ts(ts, is_stale)`（`ErrFutureTSRead` / `ErrLatestStaleRead`）与 `stale_ts`（`N11 §4.4`）；<br>2. 新增 `SafeTsCache`（周期调 `GetStoreSafeTS` 维护每 store safe ts 与 `min_safe_ts`）；<br>3. 暴露 `IsolationLevel::RcCheckTs` 至 `Get`/`BatchGet`/`Scan` 请求 `Context`（协同 `D05.4`） | `start_paused = true` 单测验证定时周期刷新、并发 `validate_read_ts` 合并成 1 次 PD RPC、跨 store `min_safe_ts` 计算及 `RcCheckTs` 请求字段 | 未开始 |

---

## 第 2 部分：分期落地（Part 2a–2c，遵循 Rule 11 零死代码）

| # | 分期 | 任务内容 | 阻塞解除 / 调用方（Rule 11） | 完成条件与测试 | 状态 | 依赖 |
|---|---|---|---|---|---|---|
| **T2a-1** | **Part 2a** | 1. 更新 `Cargo.toml` 固定包含 `CR-PR1` 的 `tikv-client` 提交；<br>2. 在 `tidb-kv`（rank 5）：(a) 为 `Transaction` 增加默认 `set_vars`/`get_vars` 携带 `Variables`；(b) 将 `SnapshotInterceptor::{on_iter, on_iter_reverse}` 生命周期对齐 `<'a: 'f, 'f>`；<br>3. 在 `crates/store/src/driver/tikv.rs`：**立即下传 `SnapshotOptions.priority` 与 `request_source` 到 `TransactionOptions`**（`3d14660` 已有），接入 `CR-PR1` 的流式 `KVSnapshot::scan_stream`（每页 RPC 后强检 `SafePointCache::check_visibility`、拦截 `RCCheckTS`、响应 `ctx.kill_cancel`、MaxTS 不复用缓存并透传 `not_fill_cache`/`task_id`/`sample_step`/`scan_batch_size`/`resource_group_*`）；<br>4. 按 `L1` 移植 `crates/store/src/driver/txn/scanner.rs`（2 函数：`tikvScanner.{Next, Key}` + `Iterator`，`!valid()` 返 `&EMPTY_KEY`/`&[]` 不 panic，错误走 `extract_key_err`）与 `crates/store/src/driver/txn/union_iter.rs`（9 函数：`NewUnionIter` 与 `UnionIter` 全 8 方法）；<br>5. 补实 `crates/store/src/driver/txn/snapshot.rs` 的 `TikvSnapshot::{iter, iter_reverse}`（新增内部非拦截 `RawTikvSnapshot` 视图传给 `interceptor.on_iter`/`on_iter_reverse`）及 `txn_driver.rs` 的 `TikvTxn::{iter, iter_reverse, set_vars, get_vars}`（4 函数），打通 `LazyTxn::set_vars` / `change_pending_to_valid` 下发 `KVVars` | 1. 消除 `stubs.tsv:358-361`（`snapshot.rs` 2 + `txn_driver.rs` 2）；<br>2. 由 `poc-session` 新栈会话直接触发，并通过灰度开关让 `poc-domain` / `tidb-domain`（配合 `D06.5 Part 2g`）真实调度 `TikvSnapshot::iter` / `iter_reverse` | 1. `converge.py --block D07.1` 从 `50/193` 升至 **`65/193`**；<br>2. `UnionIter` L1 完整单测通过；正/反向流式边界与 `SafePointCache` 9001/9006、pair 级锁单测通过；<br>3. 真实 TiKV 集群验证：正/反向扫描（含混合锁）、`tools/ab/faults/run.sh` 范围扫描对照与单库 100k 表扫描内存 **$O(\text{batch\_size})$** 实测报告（回写 `spec.md` §5） | 未开始 | `CR-PR1` |
| **T2b-1** | **Part 2b** | 1. 更新 `Cargo.toml` 固定包含 `CR-PR2` 的 `tikv-client` 提交；<br>2. 在 `tidb-kv`（rank 5）定义纯 Rust `MvccWrite`/`MvccInfo`/`MvccStorage` 与 `Storage::mvcc_storage()` 默认 `None` 方法（保证 `N0` rank 9 < 11 < 12 无环）；<br>3. 按 `L1/L3` 移植 `crates/store/src/driver/helper.rs`（3 函数：`NewHelper`, `Helper.{GetMvccByEncodedKeyWithTS, GetMvccByEncodedKey}`），含 `5000ms` 预算、`ForRead = false, Lite = true` 单锁解析、`latest_ts` 检查、`log_warn!` Rule B 脱敏与原文错误；<br>4. 在 `crates/store/src/driver/mod.rs` 实现 `TikvStore::uuid()`（`tikv-<cluster_id>`）与 `impl MvccStorage for TikvStore`；<br>5. 在 `tidb-domain` (`crates/domain/src/domain.rs:1258`) 接入 `self.store.mvcc_storage()` 取真实 Commit TS，移除 `report_schema_ts_blocked` 与过渡警告，更新 `crates/domain/tests/schema_ts_warning.rs`；并联合 `D06.2 Part 2`（`GetOldestSchemaVersion`）与 `D06.5 Part 2g`（`InfoCache::gc_old_version` + 退役 `PocStorage`）；<br>6. 补齐 `crates/store/src/driver/safepoint.rs:52,79,84` 缺失的 3 处 `// glue:` 注解 | 1. 消除 `stubs.tsv:4`（`domain.rs:1258`）与 `stubs.tsv:354`（`TikvStore::uuid`）；<br>2. **正式解除 `D06.2 Part 2` 与 `D06.5 Part 2g` 全部前置阻塞**（同步解锁退役 `PocStorage`） | 1. `converge.py --block D07.1` 升至 **`68/193`**（且 `safepoint.rs` 0 unannotated errors）；<br>2. `helper.rs` Mock 单测覆盖成功写入链、空 Info、string error、`RegionMiss` 5s 重试、`ForRead = false` 遇锁重取及 `start_ts > latest_ts` 报错；<br>3. 真实 TiKV DDL 联调确认 `Domain` 取得真实 `CommitTs > 0` 与 `schema_ts_warning.rs`、`check_layers.py`、`check_log_parity.py` 全通过 | 未开始 | `CR-PR2` |
| **T2c-1** | **Part 2c** | 1. 更新 `Cargo.toml` 引入 `CR-PR3`，在 `crates/store/Cargo.toml` 增加可选 `etcd = ["dep:etcd-client"]` 保持 `protoc`-free 默认 CI；<br>2. 在 `tidb-kv` 统一 `Oracle`（增加 `validate_read_ts` 并由 `sessiontxn` 复用）与新增 `Driver`、`EtcdBackend` trait + `Storage::get_oracle()`；<br>3. 移植 `crates/store/src/driver/options.rs`（1 函数：`GetTiKVReplicaReadType`）、`crates/store/src/store.rs`（7 函数：`Register`、`New`、`newStoreWithRetry`、`loadDriver`、`isNewStoreRetryableError`、`IsNotBootstrappedError`、`IsKeyspaceNotExistError`）、`crates/store/src/etcd.rs`（3 函数：`NewEtcdCli`、`GetEtcdAddrs`、`NewEtcdCliWithAddrs`）、`crates/store/src/driver/mod.rs` `tikv_driver.go` 剩余 8 函数（`WithSecurity`, `WithTiKVClientConfig`, `WithPDClientConfig`, `TiKVDriver.{Open, setDefaultAndOptions, OpenWithOptions}`, `tikvStore.{EtcdAddrs, TLSConfig}`），保留 `DriverOption` 对 `ExecPool`/`ControlRuntime`/`SafePointCache` 双客户端隔离语义及拒绝非空 keyspace；<br>4. 在 `crates/poc/server/src/main.rs` 切用 `store::register` + `store::new("tikv://...")` 作为标准存储构造与关闭入口；<br>5. 补齐 `PdOracle::{get_low_resolution_timestamp, set_low_resolution_timestamp_update_interval, validate_read_ts}`（接 `domain_sysvars` 回调 `hook_state::SetLowResolutionTSOUpdateInterval`）、`TikvStore::get_min_safe_ts` 与 **`P1-1` `validate_snapshot_read_ts`**（`crates/sessionctx/src/context.rs`）；<br>6. 核实并把 `crates/session/src/glue.rs` `UnwiredStore`/`UnwiredSnapshot` 限于 `#[cfg(test)]`（消除 `stubs.tsv:294-305` 10 条替身桩）；同时按 `§7.1` 决策结果同步 `docs/compatibility.md` 与 `rulings.toml`（含 `D07.1-D1..D3`） | 1. 消除 `stubs.tsv:353,355` 与 `:294-305`（全仓 D07.1 临时桩清零）；<br>2. 正式承接 Go 驱动 URI 注册与节点启动标准路径（Rule 11）；<br>3. 完成 `P1-1` 与 `D05.4 Part 2`（stale read / low-res TSO / `tidb_snapshot` 校验）底层支撑 | 1. `converge.py --block D07.1` 含 `store.rs`/`etcd.rs`/`options.rs`/`helper.rs`/`driver/*` 匹配 **`87`** 目标函数；<br>2. `store.rs` / `TiKVDriver` URL/cache/retry/keyspace 单测与 `P1-1` 单飞校验单测全通过；<br>3. `poc-server` 真集群启动与 5 步优雅关闭、`SET @@tidb_snapshot` 未来 TS 拦截及全量 `ab`/`faults` 回归全通过 | 未开始 | `CR-PR3`, `T2b-1`, §7.1 决议 |
| **T2c-2** | **Tracker 与合规收口** | 1. 在 `tidb-rs-tracker` 完成 `D = 106` 精确归类：`69` 永久 `X`（`unionstore_driver.go` 27、`txn_driver.go` 写路径 22、`tikv_driver.go` 写/委托/死桩 6、`pdtypes/` 14）+ `P1-2` 6 Savepoints `X`；`5` `DEF.MPP`；`30` 按 Rule 11 延后并重划归属调用块（`helper.go` 29 + `GetLockWaits` 1）；`2` `injectTraceClient` 标 L3 `ADR 0008`/延至 `D14.0`；<br>2. 核销 `stubs.tsv` 全部 D07.1 临时条目，确认 `ExtractKeyExistsErr*`（2 项）按 `D06.4` 或 `X` 一致登记 | D07.1 块从 `data/block_parts.tsv` 标记完成；`converge.py --block D07.1` 与 CI 检查全面通过 | `scripts/converge.py --block D07.1` **`87 / 87 (100.0%)`**, `missing 0`, `unannotated 0`；`scripts/check_rulings.py`、`check_layers.py`、`check_log_parity.py` 全部绿灯 | 未开始 | `T2c-1` |

---

## 独立维护轨（不在 D07.1 第 2 部分阻塞关键路径上，按既有 Parity 表并行推进）

- [ ] **`client-go-parity.md` §3.1 副本读轨道（`RR-1`–`RR-7`）**：短读超时快速切 follower（`RR-1`–`RR-3`）与完整 `Follower`/`Mixed`/`Closest` 标签匹配（`RR-4`–`RR-7`），以及 `N10` RU 拦截器、`RegionCache` TTL/`CurrentRegions`，按既有 P1 排期独立交付，完成后解锁 `§7.1 D07.1-D2` 临时限制与更新 `docs/compatibility.md`。
- [ ] **调用块触发时的延后函数接管**：待 `D03.2`（`tikv_handler.go`）、`D12.13`（`DATA_LOCK_WAITS` / 热区表）、`D11`（PD stats）、`D14.0`（`SourceStmt`）开发时，再按需启用本次归划移出的 `helper.go` 29 项、`GetLockWaits`（1）与 `injectTraceClient`（2），确保代码库全程零孤立死代码（Rule 11）。
