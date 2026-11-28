# D06.5 schema 同步与 domain（tasks）

状态已按 [spec.md](spec.md) 统一更新（覆盖 Part 1 已完成项、Part 2a–2g 分期落地、PoC 同步循环退役与 `#483`/`#481`/`#560` 演练与基准验证）。总 `D06.5` 目标移植函数数为 **`144`（21 已移植 + 123 分期移植）**，其余 **219** 个为 `X`/延迟块（含 `D11.2` 8 个 stats 加载、`N11 D10` 2 个 replica check、`D14.2` 20 个 slow query、`D13.2` 3 个 bindinfo、`D12.12` 1 个 SysSessionPool）/豁免（合计 `363`）。

## 第 1 部分 & 第 3 部分：基线进度

| # | 任务 | 完成条件 / 交付物 | 状态 |
|---|---|---|---|
| **T1** | 建立 `crates/domain`（`tidb-domain`，`N0` rank 12） | `layers.toml` 注册，`check_layers.py` 通过 | 完成 |
| **T2** | Part 1（VS1-17 Schema 加载）：`loadInfoSchema`、`tryLoadSchemaDiffs`、`fetch*`、`Reload`、`NewDomain`、`getFlashbackStartTSFromErrorMsg`（`crates/domain/src/domain.rs`）及 `InstancePlanCache`（`plan_cache.rs`） | `converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17 crates/domain/src/domain.rs` 达到 `15/16` + 1 桩（`getTimestampForSchemaVersionWithNonEmptyDiff`）；`load_info_schema.rs`、`schema_ts_warning.rs` 通过 | 完成 |
| **T3** | PoC `SchemaSync` 驱动过渡与 `#475`/`#483` lease 安全门控、`#480` 权限表加载、`#550` `minstartts` + `SafePointCache`、`#562` `server_id` 租约 | `Registry::new_stack_schema_version`、`PrivilegeSync`、`MinStartTsTracker` 与 `ServerIdLease`（`#562`）均已合入 `main` | 完成 |
| **T-SysVar** | Part 3（`#539`/`#521`）：`SysVarSync` 全模式启用、`ClusterGlobals`、fail-safe 与路由器重试 | `sysvar_cache_unit.rs`、`sysvar_loader.rs`、4 项路由器测试通过 | 完成 |

---

## 第 2 部分：分期落地（Part 2a–2g）

| # | 分期 | 任务内容 | 完成条件 | 状态 | 阻塞 / 依赖 |
|---|---|---|---|---|---|
| **T2a** | **Part 2a** | 按 L1 移植 `schema_validator.go`（12 函数）与 `schema_checker.go`（4 函数）至 `crates/domain`，补齐 `enqueue`、`contain_in`、`find_newer_deltas`、`is_related_tables_changed`（事务 `-1` 哨兵 + `Update` Flashback 断连）与 `8027`/`8028` 重试（`ActionUnlockTable` memcache 为 no-op/`X`），并在 `--schema-sync-engine=domain` 下挂入 `Domain::reload` 主路径（Rule 11） | `converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv --part specs/VS1-vertical-slice/functions.tsv --item VS1-17b crates/domain/src/schema_validator.rs crates/domain/src/schema_checker.rs` 达到 `16/20`（`schema_validator.go + schema_checker.go` **`16/16`**）；Delta 队列与 Flashback 单测全通过；保留 `R13` 新栈读不查 lease | 未开始 | — |
| **T2b** | **Part 2b** | 移植 `pkg/domain/infosync/info.go` 节点成员部分（47 函数，含 `UpdateServerLabel`）至 `crates/domain/src/infosync.rs`：`/tidb/server/info/<ddl_id>`（`disable_rpc = !has_status_server`）、HTTP status `POST /labels` 路由、`GetAllServerInfo`（5×1s 重试）、同步无阻塞缓存的 `GetDDLOwnerFn`（watch `/tidb/ddl/fg/owner` 缓存 `server_id: u64`）、4 路 `ReportMinStartTS`（集成 `tidb_kv::txn::get_min_inner_txn_start_ts`）、`StoreInternalSession`/`DeleteInternalSession` 与默认关闭的 `/topology/tidb/<ip>:<listening_port>` | 1) 完成下述继承任务 **`D07.2-1`**；<br>2) `ServerInfo` 在剥离 `disable_rpc` 后与 Go bytes 逐字节校验通过；`POST /labels`、4 路 `minstartts` 归并与缓存 `GetDDLOwnerFn` 单测通过；验证 Go `CLUSTER_*` 查询与 `tidb-rs` 混部零 RPC 报错 | 未开始 | N11 D1 决定（仅影响拓扑开关默认值，其余可先行） |
| **T2c** | **Part 2c** | 移植 `loadSchemaInLoop`、`mustRestartSyncer`、`mustReload`、`EtcdSchemaSyncer`（只读 `init` 不 CAS 写 global `"0"`，但 **`Init` 与 `Restart` 在 `EnableMDL=true\|false` 下均无条件写 `/tidb/ddl/all_schema_versions/<ddl_id>`**，`tokio::select!` 退出取消）、`Domain::{Init, Start, Close}`（**Go 原生 5 步优雅停机** [同步已更新 `runtime-control.md`] + 启动不选主硬断言 + 单一注册所有权断言）、`GetDomain` / `GetSnapshotInfoSchema`（`tidb-sessiontxn` 窄 trait，不污染 `tidb-sessionctx`）、`SysProcesses.{Track,UnTrack,GetSysProcessList,KillSysProcess}`、`ExpiredTimeStamp4PC`/`SetExpiredTimeStamp4PC`、`GetScope`、`SetOnClose`、`deferFn.{add,check}` 与看门狗句柄接线；统一 **3 条 Go 原生 + 1 条 `/tidb/ddl/fg/owner` 缓存辅助 watch**（合并 `/tidb/sysvars` 双 watcher + 补 etcd TLS）；迁入 `SysVarSync`（含 `GetSessionCache`/`GetGlobalVar`、`domain_sysvars.go` 只读钩子与 `changeSchemaCacheSize` 本地容量更新）、`PrivilegeSync`、`ServerIdLease`；同步推进 tracker 对节点侧 `syncer.go`、`util.go`、`owner/manager.go`、`min_job_id.go` 溯源归类（见 spec §1.2） | 1) `VS1-17b` 在 `converge.py` 达到 **`20/20`**；`loadSchemaInLoop` 断链 `Syncer::Done` → `Restart` 状态机、在线 `SET GLOBAL tidb_enable_metadata_lock ON -> OFF` 与 Go 停机 5 步严格顺序 + 单一注册所有权测试全通过；<br>2) 解除 `SessionCore::get_domain`、`get_snapshot_info_schema`、`try_lock_mdl_inner`、`check_not_in_repair`、`GetLatestIndexInfo`（`point_get_plan::check_tbl_index_for_point_plan` + `planbuilder::get_possible_access_paths` `blocked-by:D10.2`，经 `SessionContext` 返回 `tidb_model::TableInfo` 同步回调并含并发 DDL miss 重试保护）与 `ClusterGlobals::get_tidb_table_value` 边界桩（注：`mysql.opt_rule_blacklist` 规则加载按轻量表配置跟进） | 未开始 | T2a, T2b |
| **T2d** | **Part 2d** | 落实混合集群滚动升级 4 层防护（N11 §4.3）：`bootstrap > 232` 与对端高版本仅告警；`try_load_schema_diffs` 开启 `set_refuse_unknown_actions(true)` 返回 `UnknownSchemaDiffAction`，**`load_info_schema` 禁止回退宽松全量加载**——而是统一与冷启动、`Restart`、`gap >= 10000` 一样执行**严格全量重检**（开启 `TableInfo.Version > 5` + `unmarshal_json_strict` + L4 系统表检查），通过则自愈恢复、未通过则触发 `1105` 节点级拒服并**同时撤销 `/tidb/server/info` 租约与 syncer etcd session**；`TableInfo.Version > 5` 与 `unmarshal_json_strict` 触发单表 `1105` 拒服（含按 `D7` 决定的零值字段容忍策略）；核心系统表架构/列不兼容触发节点级 `1105` 拒服并注销双租约 | 1) 验证 v8.5.8 真实导出的全特性 `TableInfo` JSON 在 `unmarshal_json_strict` 下 0 误报；<br>2) 4 层注入测试均产出对应 `tidbrs_unknown_metadata{kind}` 指标、严格全量重检自愈与不通过拒服/双撤销断言、`1105` 错误码全通过 | 未开始 | **等待 N11 D7 负责人决定**；T2c；D06.1 严格 JSON 开关 |
| **T2e** | **Part 2e** | 移植只读 `MinJobIDRefresher`（10s `tidb-tablecodec` 扫 `mysql.tidb_ddl_job`）、`refreshMDLCheckTableInfo`（按 `job_id >= min_job_id` 直读 `mysql.tidb_mdl_info`）与 `mdlCheckLoop`（50ms + `mdlCheckCh`、`PutKVToEtcdMono`、`jobCache > 1000`、`EnableMDL = false` 写带 lease 路径）；扩展现有 `tidb_sessionctx::session_mgr::SessionManager`（`#562`）接入 `check_old_running_txn` 并严格落实 **Phase 2 双栈 MDL 合并扫描 + 双消费端版本齐平不变量**（同步扫描 PoC `Registry::jobs_ready` 与新栈 `SessionManager`） | 1) 解除 `session::init_mdl_variable`（改读真实 `MetadataLock` meta 键）、`session::report_metadata_locks` 边界桩并启用 `session::remove_lock_ddl_jobs` 长阻塞日志；<br>2) 模拟单栈/双栈持锁阻塞测试 + 真实 Go DDL owner 等待与释放 `tidb-rs` `PREPARE`/显式只读事务端到端测试全通过（关闭 `#549` 第 1 条 MDL 缺口） | 未开始 | T2c |
| **T2f** | **Part 2f** | 接入 `#542` Parts 2–4 的 `ControlRuntime`（2 线程 `tidb-rs-ctrl`）与专用 `ctrl_kv` 隔离全部后台循环与 `PlanCache` 任务（去除 `sysvar_loader.rs` OS 线程与 `Handle::current()`）；落实 `#481` 第 2 项（`CommandPri::High` + 独立 `RequestSource` + 分级短超时快重试 + 可控 `FollowerRead` 退路）；（若负责人按 `D4`/`#481-D3` 批准修订 `R13`）实现默认关闭的自动 stale read 降级模式（含 `txn.start_ts <= TS_safe` 校验与动态 `tidb_gc_life_time - margin` 上界） | 1) 高并发饱和 `ExecPool` 下 `/status` 与 schema 心跳不饿死；<br>2) `ctrl_kv` 短超时与重试测试通过；<br>3) 若 `#481-D3` 获批，验证锁定 `TS_safe`、`txn.start_ts > TS_safe` 拒服、`MaxTS` 禁止、动态 GC 滞后上限、`SafePointCache` 过期 `9001` 与触 GC `9006` 强制退场 | 未开始 | **`#542` Parts 2–4（`ControlRuntime` / `ctrl_kv`）**；`D4`/`#481-D3` 由负责人决定是否修订 `R13` 实现降级开关 |
| **T2g** | **Part 2g** | 移除 `crates/poc/domain/src/ported_domain.rs` 的 `PocStorage`，切换 `D07.1` `TikvStore` 与流式 `KvIterator`（消除 `scan_all` 大表峰值内存）；实现 `getTimestampForSchemaVersionWithNonEmptyDiff`（`GetMvccByEncodedKeyWithTS`）并经 `Domain`/注入回调在 `ControlRuntime` 驱动 `InfoCache::gc_old_version`（`GetOldestSchemaVersion`） | 1) 解除 `domain.rs:359`（`blocked-by:D07.1`）与 `cache.rs:356`（`blocked-by:D06.2`）桩，移除 `report_schema_ts_blocked` 单次日志；<br>2) 并发 GC + 读者滞留压测与大表流式加载 RSS 验证通过 | 未开始 | `D07.1` 第 2 部分（流式 `KvIterator` 与 MVCC API）、`D06.2` 第 2 部分 |

---

## PoC 同步循环退役与收口（Cut-over）

| # | 任务 | 完成条件 | 状态 |
|---|---|---|---|
| **T3a** | Phase 1–2 切流与 `--schema-sync-engine=domain\|poc` 灰度切换支持：以 `domain` 为主循环并统一 `poc-server/main.rs` 停机时序为 Go 原生 5 步（替换 `#562` 遗留顺序），通过轻量只读适配器维持未下线路由兼容，验证 DDL 窗口中回切 `poc` | 在集成测试与 playground 下验证：(1) 并发 DDL 下 `--schema-sync-engine=domain` 与回退 `poc` 均无版本撕裂/死锁；(2) 进行中 DDL 期间优雅停机保证排空结束才撤键且零卡死；(3) 无重复 etcd 注册 | 未开始 |
| **T3b** | Phase 3 彻底退役 `crates/poc/domain`：待新栈接管全量语句与显式只读事务（`D12.12`）后，移除 `poc-domain` 及 `--schema-sync-engine` 兼容开关，将 `ADR 0003` 单语句历史读保留为 `tidb-domain` 历史/降级读取内部能力 | `crates/poc/domain` 下线；`scripts/converge.py --block D06.5 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/domain/src/*.rs` 全部 **`144` 个目标函数（21 + 123）`100%` 匹配**，剩余 `219` 个全部精确登记豁免/`X`/延迟归属 | 未开始 |

---

## 可观测性、故障演练与 `#560` 大表基准

| # | 任务 | 完成条件 | 状态 |
|---|---|---|---|
| **T4a** | 补齐 `crates/metrics/src/lib.rs` 中全部 `tidb_domain_*`、`tidb_session_schema_lease_error_total`、**`tidb_ddl_deploy_syncer_duration_seconds`**、**`tidb_ddl_update_self_ver_duration_seconds`** 与 **`tidbrs_schema_healthy`、`tidbrs_unknown_metadata`、`tidbrs_schema_stale_degraded`** 指标，对齐 `D00.3` §4.4 结构化运行日志字段与 `check_log_parity.py` Rule B | 指标注册、`D00.3` 日志格式对比与 `check_log_parity.py`、`check_rulings.py` 全通过 | 未开始 |
| **T4b** | 在 `tools/ab/faults/faults.py` 增加 `meta_region_saturate`（完成 **`#481` 第 1 项** Go vs tidb-rs 实测对照）、`pd_etcd_pause`（`#483` 自动化复现）、`ddl_churn_read_load` 与 `mixed_cluster_upgrade_guard` | 在真实 3-TiKV + Go v8.5.8 集群上记录 Go vs tidb-rs 的报错时刻、失败 reload 次数、恢复时长并回写 [spec.md](spec.md) §5.2 | 未开始 |
| **T4c** | **`#560` 大表规模基准对比（Go v8.5.8 vs tidb-rs，100k–700k 表）**：测量每表/每版本内存 RSS、全量 reload 耗时、DDL churn 下点查/范围查 P50/P99 与 `max_stall_ms`；联合 D06.3 评估批写锁与共享键优化 | 产出对比报告写入 [D06.3 spec](../D06.3-infoschema/spec.md) 与 [spec.md](spec.md) §5.3，对照 §7.1 核准的 Phase 2 过关门槛确认达标 | 未开始 |

---

## 从其他块继承

- [ ] **D07.2-1**（D07.2 第 1 部分，由 **Part 2b / T2b** 承接消除）`buildTiDBMemCopTasks`（`crates/store/src/copr/coprocessor.rs:587`）是边界桩（`blocked-by:D06.5`）：发往 `kv.TiDB` 的 coprocessor 请求（集群各 TiDB 的内存表）需要 `infosync.GetAllServerInfo` 列出 TiDB 实例（通过 `tidb-kv::ServerInfoProvider` trait 注入 `tidb-domain` 实现，遵循 N0 分层）。移植后按 Go 生成每个实例一个任务，去掉 `tidb_store_type_is_a_boundary_stub` 测试，tracker govec `copr` 的豁免改为由记录覆盖（[D07.2 spec](../D07.2-copr/spec.md) §4）。
