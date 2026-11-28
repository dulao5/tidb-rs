# D06.5 schema 同步与 domain（tasks）

状态已按 [spec.md](spec.md) 统一更新（覆盖 Part 1 已完成项、Part 2a–2g 分期落地、PoC 同步循环退役与 `#483`/`#481`/`#560` 演练与基准验证）。总 `D06.5` 目标移植函数数为 **`146`（21 已移植 + 125 分期移植）**，其余 **217** 个为 `X`/延迟块/豁免（合计 `363`）。

## 第 1 部分 & 第 3 部分：基线进度

| # | 任务 | 完成条件 / 交付物 | 状态 |
|---|---|---|---|
| **T1** | 建立 `crates/domain`（`tidb-domain`，`N0` rank 12） | `layers.toml` 注册，`check_layers.py` 通过 | 完成 |
| **T2** | Part 1（VS1-17 Schema 加载）：`loadInfoSchema`、`tryLoadSchemaDiffs`、`fetch*`、`Reload`、`NewDomain`、`getFlashbackStartTSFromErrorMsg`（`crates/domain/src/domain.rs`）及 `InstancePlanCache`（`plan_cache.rs`） | `converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17 crates/domain/src/domain.rs` 达到 `15/16` + 1 桩（`getTimestampForSchemaVersionWithNonEmptyDiff`）；`load_info_schema.rs`、`schema_ts_warning.rs` 通过 | 完成 |
| **T3** | PoC `SchemaSync` 驱动过渡与 `#475`/`#483` lease 安全门控、`#480` 权限表加载、`#550` `minstartts` + `SafePointCache`、`#562` `server_id` 租约（PR） | `Registry::new_stack_schema_version`、`PrivilegeSync`、`MinStartTsTracker` 已合入 `main`；`ServerIdLease`（`#562`，`#542` Part 1）已评审通过待合入 `main` | 已合入 / `#562` 待合入 |
| **T-SysVar** | Part 3（`#539`/`#521`）：`SysVarSync` 全模式启用、`ClusterGlobals`、fail-safe 与路由器重试 | `sysvar_cache_unit.rs`、`sysvar_loader.rs`、4 项路由器测试通过 | 完成 |

---

## 第 2 部分：分期落地（Part 2a–2g）

| # | 分期 | 任务内容 | 完成条件 | 状态 | 阻塞 / 依赖 |
|---|---|---|---|---|---|
| **T2a** | **Part 2a** | 按 L1 移植 `schema_validator.go`（12 函数）与 `schema_checker.go`（4 函数）至 `crates/domain`，补齐 `enqueue`、`contain_in`、`find_newer_deltas`、`is_related_tables_changed`、`-1` Flashback 哨兵处理与 `8027`/`8028` 重试（`ActionUnlockTable` memcache 为 no-op/`X`） | `converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17b crates/domain/src/schema_validator.rs crates/domain/src/schema_checker.rs` 达到 `16/20`（`schema_validator.go + schema_checker.go` **`16/16`**）；Delta 队列与 Flashback 单测全通过；保留 `R13` 新栈读不查 lease | 未开始 | — |
| **T2b** | **Part 2b** | 移植 `pkg/domain/infosync/info.go` 节点成员部分（47 函数，含 `UpdateServerLabel`）至 `crates/domain/src/infosync.rs`：`/tidb/server/info/<ddl_id>`（`disable_rpc = !has_status_server`）、`GetAllServerInfo`（5×1s 重试）、同步无阻塞缓存的 `GetDDLOwnerFn`（`server_id: u64`）、4 路 `ReportMinStartTS`（集成 `tidb_kv::txn::get_min_inner_txn_start_ts`）、`StoreInternalSession`/`DeleteInternalSession` 与默认关闭的 `/topology/tidb/<ip>:<listening_port>` | 1) 完成下述继承任务 **`D07.2-1`**；<br>2) `ServerInfo` 在剥离 `disable_rpc` 后与 Go bytes 逐字节校验通过；4 路 `minstartts` 归并与缓存 `GetDDLOwnerFn` 单测通过 | 未开始 | N11 D1 决定（仅影响拓扑开关默认值，其余可先行） |
| **T2c** | **Part 2c** | 移植 `loadSchemaInLoop`、`mustRestartSyncer`、`mustReload`、`EtcdSchemaSyncer`（只读 `init` 不写 `"0"`、`Restart` 仅 `!EnableMDL` 写 `InitialVersion`、`tokio::select!` 退出取消）、`Domain::{Init, Start, Close}`（5 步优雅停机 & 启动不选主硬断言）、`GetDomain` / `GetSnapshotInfoSchema` / `closestReplicaReadCheckLoop`、`SysProcesses.{Track,UnTrack,GetSysProcessList,KillSysProcess}`、`ExpiredTimeStamp4PC`/`SetExpiredTimeStamp4PC`、`GetScope`、`SetOnClose`、`deferFn.{add,check}` 与看门狗句柄接线；统一 5 条 etcd watch 通道（合并 `/tidb/sysvars` 双 watcher）；迁入 `SysVarSync`（含 `GetSessionCache`/`GetGlobalVar` 与 `domain_sysvars.go` 只读钩子）、`PrivilegeSync`、`ServerIdLease` | 1) `VS1-17b` 在 `converge.py` 达到 **`20/20`**；`loadSchemaInLoop` 断链重启、`Domain::Close` 5 步严格顺序单测通过；<br>2) 解除 `get_domain`、`get_snapshot_info_schema`、`try_lock_mdl_inner`、`check_not_in_repair`、`GetLatestIndexInfo`（`point_get_plan.rs` + `planbuilder.rs` `blocked-by:D10.2`，经 `SessionContext` 返回 `tidb_model::TableInfo` 同步回调并含并发 DDL miss 重试保护）与 `ClusterGlobals::get_tidb_table_value` 边界桩（注：`mysql.opt_rule_blacklist` 规则加载按轻量表配置跟进） | 未开始 | T2a, T2b |
| **T2d** | **Part 2d** | 落实混合集群滚动升级 4 层防护（N11 §4.3）：`bootstrap > 232` 与对端高版本仅告警；`try_load_schema_diffs` 开启 `set_refuse_unknown_actions(true)` 且 **`load_info_schema` 禁止将未知 diff 错误回退全量加载**，触发 `1105` 节点级拒服并注销 etcd；`TableInfo.Version > 5` 及 `tidb-model`（`D06.1`）`unmarshal_json_strict` 触发单表 `1105` 拒服；核心系统表架构/列不兼容统一触发节点级 `1105` 拒服并注销 etcd | 1) 验证 v8.5.8 真实导出的全特性 `TableInfo` JSON 在 `unmarshal_json_strict` 下 0 误报；<br>2) 4 层注入测试均产出对应 `tidbrs_unknown_metadata{kind}` 指标、`load_info_schema` 不回退断言与期望 `1105` 错误 | 未开始 | **等待 N11 D7 负责人决定**；T2c；D06.1 严格 JSON 开关 |
| **T2e** | **Part 2e** | 移植 `refreshMDLCheckTableInfo`（`tidb-tablecodec` 直读 `mysql.tidb_mdl_info`）与 `mdlCheckLoop`（50ms + `mdlCheckCh`、`PutKVToEtcdMono`、`jobCache > 1000`、`EnableMDL = false` 写带 lease 路径）；通过 `SessionManager::check_old_running_txn` 扫描新栈与过渡期 PoC 活跃 MDL | 1) 解除 `init_mdl_variable`（改读真实 `MetadataLock` meta 键）、`report_metadata_locks` 边界桩并启用 `remove_lock_ddl_jobs` 长阻塞日志；<br>2) 模拟旧事务持锁阻塞与释放上报测试通过（关闭 `#549` 第 1 条 MDL 缺口） | 未开始 | T2c |
| **T2f** | **Part 2f** | 接入 `#542` Parts 2–4 的 `ControlRuntime`（2 线程 `tidb-rs-ctrl`）与专用 `ctrl_kv` 隔离全部后台循环与 `PlanCache` 任务（去除 `sysvar_loader.rs` OS 线程与 `Handle::current()`）；落实 `#481` 第 2 项（`CommandPri::High` + 独立 `RequestSource` + 分级短超时快重试 + 可控 `FollowerRead` 退路）；（若 `#481-D3` 获批）实现默认关闭的自动 stale read 降级模式 | 1) 高并发饱和 `ExecPool` 下 `/status` 与 schema 心跳不饿死；<br>2) `ctrl_kv` 短超时与重试测试通过；<br>3) 若启用 `#481-D3`，验证锁定 `TS_safe`（不取 `lease_expire_ts`）、`MaxTS` 禁止、`SafePointCache` 过期 `9001` 与触 GC `9006` 强制退场 | 未开始 | **`#542` Parts 2–4（`ControlRuntime` / `ctrl_kv`）**；`#481-D3` 由负责人决定是否实现降级开关 |
| **T2g** | **Part 2g** | 移除 `crates/poc/domain/src/ported_domain.rs` 的 `PocStorage`，切换 `D07.1` `TikvStore` 与流式 `KvIterator`（消除 `scan_all` 大表峰值内存）；实现 `getTimestampForSchemaVersionWithNonEmptyDiff`（`GetMvccByEncodedKeyWithTS`）并经 `Domain`/注入回调在 `ControlRuntime` 驱动 `InfoCache::gc_old_version`（`GetOldestSchemaVersion`） | 1) 解除 `domain.rs:359`（`blocked-by:D07.1`）与 `cache.rs:356`（`blocked-by:D06.2`）桩，移除 `report_schema_ts_blocked` 单次日志；<br>2) 并发 GC + 读者滞留压测与大表流式加载 RSS 验证通过 | 未开始 | `D07.1` 第 2 部分（流式 `KvIterator` 与 MVCC API）、`D06.2` 第 2 部分 |

---

## PoC 同步循环退役与收口（Cut-over）

| # | 任务 | 完成条件 | 状态 |
|---|---|---|---|
| **T3a** | Phase 1–2 切流与 `--schema-sync-engine=domain\|poc` 灰度切换支持：实现双轨切换开关、`tidb-domain` 统管同步循环并通过轻量只读适配器维持未下线路由兼容，验证一键切回 `poc` 回退可行 | 在集成测试与 playground 下切换 `--schema-sync-engine=domain` 与回退 `poc` 均无版本撕裂或死锁 | 未开始 |
| **T3b** | Phase 3 彻底退役 `crates/poc/domain`：待新栈接管全量语句与显式只读事务（`D12.12`）后，移除 `poc-domain` 及 `--schema-sync-engine` 兼容开关，将 `ADR 0003` 单语句历史读保留为 `tidb-domain` 历史/降级读取内部能力 | `crates/poc/domain` 下线；`scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/domain/src/*.rs` 全部 **`146` 个目标函数（21 + 125）`100%` 匹配**，剩余 `217` 个全部精确登记豁免/`X` | 未开始 |

---

## 可观测性、故障演练与 `#560` 大表基准

| # | 任务 | 完成条件 | 状态 |
|---|---|---|---|
| **T4a** | 补齐 `crates/metrics/src/lib.rs` 中全部 `tidb_domain_*`、`tidb_session_schema_lease_error_total` 与 **`tidbrs_schema_healthy`、`tidbrs_unknown_metadata`、`tidbrs_schema_stale_degraded`** 指标，对齐 `D00.3` §4.4 结构化运行日志字段与 `check_log_parity.py` Rule B | 指标注册、`D00.3` 日志格式对比与 `check_log_parity.py`、`check_rulings.py` 全通过 | 未开始 |
| **T4b** | 在 `tools/ab/faults/faults.py` 增加 `meta_region_saturate`（完成 **`#481` 第 1 项** Go vs tidb-rs 实测对照）、`pd_etcd_pause`（`#483` 自动化复现）、`ddl_churn_read_load` 与 `mixed_cluster_upgrade_guard` | 在真实 3-TiKV + Go v8.5.8 集群上记录 Go vs tidb-rs 的报错时刻、失败 reload 次数、恢复时长并回写 [spec.md](spec.md) §5.2 | 未开始 |
| **T4c** | **`#560` 大表规模基准对比（Go v8.5.8 vs tidb-rs，100k–700k 表）**：测量每表/每版本内存 RSS、全量 reload 耗时、DDL churn 下点查/范围查 P50/P99 与 `max_stall_ms`；联合 D06.3 评估批写锁与共享键优化 | 产出对比报告写入 [D06.3 spec](../D06.3-infoschema/spec.md) 与 [spec.md](spec.md) §5.3，确认 p99 平稳无明显尖刺 | 未开始 |

---

## 从其他块继承

- [ ] **D07.2-1**（D07.2 第 1 部分，由 **Part 2b / T2b** 承接消除）`buildTiDBMemCopTasks`（`crates/store/src/copr/coprocessor.rs:587`）是边界桩（`blocked-by:D06.5`）：发往 `kv.TiDB` 的 coprocessor 请求（集群各 TiDB 的内存表）需要 `infosync.GetAllServerInfo` 列出 TiDB 实例（通过 `tidb-kv::ServerInfoProvider` trait 注入 `tidb-domain` 实现，遵循 N0 分层）。移植后按 Go 生成每个实例一个任务，去掉 `tidb_store_type_is_a_boundary_stub` 测试，tracker govec `copr` 的豁免改为由记录覆盖（[D07.2 spec](../D07.2-copr/spec.md) §4）。
