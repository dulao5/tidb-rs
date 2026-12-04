# VS2：tasks

状态截至 2026-12-04：负责人于 2026-12-01 批复 [plan.md](plan.md) §9.1 选项 A，Phase 1（`VS2-01`–`VS2-04b`）、Phase 2（`VS2-05`–`VS2-07`）与 Phase 3（`VS2-08`–`VS2-09`）已全部合入，Phase 4 `VS2-10` 正在收尾。每项的设计、边界桩、PoC 替换说明和收口口径见 [plan.md](plan.md)，逐函数清单见 [functions.tsv](functions.tsv)（456 行：453 个待移植函数 + 3 个不移植标注，合计 10,458 行 Go 函数体）。

**通用完成条件**（下表不再重复）：
- 所含函数 `scripts/converge.py --block <块> --part specs/VS2-sysbench-readonly/functions.tsv --item <任务>` 达到 100%；
- 所有边界桩在 tracker `data/stubs.tsv` 登记并写明 `note`，桩棘轮按规则更新；
- CI 全绿（`check` / `fmt` / `clippy` / `test` / `check_layers` / `check_model_mutability` / `check_one_translation` / `check_stub_ratchet` / `check_rulings` / `check_log_parity`）；
- PR 正文写明 `PoC replaced:`（CLAUDE.md 规则 13）、`External contract`（如触及）与文末 ID 定义；
- Lucky 在最新 head 上 Approve，由 Maya 合并；每周构建默认模式不退化（宪章第七条 4）；
- 涉及新语句从回退改为新栈执行的 PR，合并前在本地 `tiup playground v8.5.8` + 补丁 TiKV（`tools/tikv-patched.sh`）上跑完 `tools/ab` 并将结果（含 commit hash）贴进 PR 评论。

## Phase 1：聚合与 DISTINCT 端到端链路

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| VS2-01 | `BuildKeySolver`（`DataSource`/`LogicalSelection` 的 `BuildKeyInfo`）与聚合逻辑规则第 1 部分（按已确认的 D09.9 spec §3.1） | D09.13、D09.14、D09.9 | 33 / 959 | — | none | 新建 `aggrules` govec 领域（amd64 + arm64）覆盖全部 28 个 D09.9 函数与 sysbench `SUM`/`DISTINCT`；`logicalrules` 补 `BuildKeySolver` 覆盖；删除 `optimizer.rs` 5 条规则桩与 `DataSource`/`LogicalSelection` 2 处 `BuildKeyInfo` 桩 | 完成（`#638` / `f95477e1`） |
| VS2-02 | 物理聚合算子（`PhysicalHashAgg`/`PhysicalStreamAgg`）、部分聚合下推 TiKV（`CheckAggCanPushCop`/`BuildFinalModeAggregation`/`Attach2Task`）、`LogicalAggregation.ExhaustPhysicalPlans`、代价模型 v2 与 `InjectProjBelowAgg` | D09.0、D09.13、D10.1、D10.3、D10.5 | 37 / 1,136 | VS2-01 | none | `physops` / `findbest` / `costver2` govec 覆盖 `SUM(k)`（StreamAgg partial+final 下推、单点 `StreamAgg > Proj > Point_Get`）与 `DISTINCT c ... ORDER BY c`（Sort > HashAgg partial+final 下推）且 0 diff；`clone_node` 代价测试仍为 0 | 完成（`#645` / `21458ef7`） |
| VS2-03 | 聚合 `ToPB` / `CloneForPlanCache` / `cloneAggregation`（`basePhysicalAgg.ResolveIndices` 已随 `VS2-02` 合入）、`executorBuilder.{buildHashAgg,buildStreamAgg}` 接线与实例级计划缓存适配（A3） | D10.9、D12.3、D12.0、D13.1 | 7 / 123 | VS2-02 | none | `postprocess` govec 验证 `PhysicalHashAgg`/`PhysicalStreamAgg` 的 tipb `Aggregation` DAG 逐字节一致；`aggexec` 新增 `build` op；`plan_cacheable_checker` / `plan_cache_heap_size` / `plan_cache_rebuild` 支持聚合计划缓存命中与范围路径复制重建；`sbtest_results.rs` 聚合与 DISTINCT 单测在新栈端到端通过（行与列元数据全一致） | 完成（`#649` / `0554cf3d`） |
| VS2-04a | 解锁 `precheck.rs` 中的 `Expr::Aggregate` 与 `GROUP BY`/`HAVING`（仍拦 `DISTINCT`） | glue（router） | — | VS2-03 | 替换 `poc-executor/src/agg.rs` 与 `crates/sql/src/plan.rs` 单表非 `DISTINCT` 聚合路径 | 本地补丁 TiKV 集群跑 `tools/ab sysbench`（`fallback` 与 `strict`）：`sum_range`（text + ps + `--plan-cache`）100% 走新栈且 0 mismatch；`executor/executor:2370`（#605 `tidb_mem_quota_query=1`）返回 Go 的 8175 错误 | 完成（`#654` / `588d4594`） |
| VS2-04b | 解锁 `precheck.rs` 中的 `DISTINCT` | glue（router） | — | VS2-04a | 替换 `poc-executor/src/agg.rs` 与 `crates/sql/src/plan.rs` 单表 `DISTINCT` 路径 | 本地补丁 TiKV 集群跑 `tools/ab sysbench`（`fallback` 与 `strict`）：全部 5 条 `oltp_read_only` SELECT（text + ps + `--plan-cache`）100% `new_stack`、0 mismatch、0 1235 | 完成（`#655` / `2d48cf1c`） |

## Phase 2：真实统计信息加载与新栈 `EXPLAIN`

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| VS2-05 | 真实统计数据结构与基数估算第 2 部分（含 P1-1 `UsedStatsInfo`、`TopN`/`CMSketch`/`FMSketch`/直方图越界与解码、列/索引/交叉真实基数估算） | D00.1、D11.1、D10.6 | 94 / 2,486 | — | none | 解除 `crates/planner/src/cardinality/` 与 `crates/statistics/src/` 全部真实统计桩；`cardinality` govec 覆盖真实直方图/TopN/CMSketch/v1/v2 索引/越界/交叉估算（amd64 + arm64，`go_fma_sites.tsv` 登记完整）；`check_model_mutability.py` 保持通过（N13 无内部可变性） | 完成（`#633` / `8d86279b`） |
| VS2-06a | 只读统计信息缓存、引导、异步队列与 KV 直读存储层（`StatsStorageReader` 倒置 trait + `tidb-domain` `ctrl_kv` 单次加载单快照、跟随实时 `TableInfo` 扫描 6 张 `mysql.stats_*` 系统表，兼容聚簇与非聚簇布局及 `idx_ver` 增量索引扫描；tracker 将 `storage/read.go` 等 26 个只读函数从 `X` 改归 `D11.2`） | D11.2 | 174（+2 不移植）/ 2,874 | VS2-05 | none | mock KV 快照测试覆盖 `InitStatsLite` / `InitStats` / `StatsCacheImpl.Update` 增量刷新 / `LoadNeededHistograms` / LFU 容量淘汰（副本 `DropEvicted`，N13 断言），且明确验证**单快照一致性（6 表共用同 ts）**、**聚簇与非聚簇双布局**、**`idx_ver` 增量区间扫描（非全扫）**与 2 线程 `ControlRuntime` 有界并发；`check_layers.py` 通过（rank 10 → 12 无逆向依赖） | 完成（`#648` / `1e7fb2d1`） |
| VS2-06b | 同步统计加载（`syncload`）、优化器收集与等待规则（`rule_collect_plan_stats`）、`Domain` 统计后台循环（8 函数）及 `getStatsTable`/`getLatestVersionFromStatsTable`/`LoadTableStats` 接线 | D11.2、D09.13、D06.5 | 31（+1 不移植）/ 1,017 | VS2-06a | none | 删除 `optimizer.rs` `SYNC_WAIT_STATS_LOAD_POINT` 桩；真集群对照测试：由 Go TiDB v8.5.8 执行 `ANALYZE TABLE`（覆盖多列类型、主键/二级索引、`TopN`、空表与更新后 `modify_count`，并同时覆盖**聚簇与升级非聚簇 `mysql.stats_*` 双布局 + `idx_ver` 增量扫**）写 TiKV，验证 `L2` 直读解码与 Go `SHOW STATS_*` 逐字段等价，冷启动首查命中 `tidb_stats_load_sync_wait`，再次 `ANALYZE` 触发 `tidb_plan_cache_invalidation_on_fresh_stats`；另加 2 线程 `ControlRuntime` 万表 `InitStatsLite`/`InitStats` 容量基准单测（验证 50ms MDL/health 不被饿死） | 完成（`#652` / `c13a9e58`） |
| VS2-07 | 新栈 `EXPLAIN`（非 `ANALYZE`）：表达式与聚合 EXPLAIN 文本、`Explain` 计划渲染、`FlattenPhysicalPlan`、VS1+VS2 算子 `ExplainInfo`/`OperatorInfo`、`PlanBuilder.buildExplain`、`ExplainExec` 与 `precheck.rs` 解锁只读 `EXPLAIN` | D08.11、D08.12、D09.4、D09.16、D10.1、D10.9、D12.12 | 67 / 1,427 | VS2-02、VS2-06b | 替换 `poc-session` / `crates/sql` 单表只读 `EXPLAIN` 路径 | 解除 `crates/planner/src/core/explain.rs` 全部 VS1+VS2 `explain_stub` 与 `LogicalAggregation.ExplainInfo` 桩；govec 覆盖 `EXPLAIN` 文本与格式；真集群 `ANALYZE TABLE sbtest1` 后 5 类 sysbench SELECT 的 `EXPLAIN` / `EXPLAIN FORMAT='brief'` 与 Go v8.5.8 0 mismatch | 完成（`#656` / `d8f20c10`） |

## Phase 3：Domain Schema 同步切换与新栈只读显式事务

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| VS2-08 | D06.5 第 2g 部分（删除 `PocStorage`，切到 D07.1 流式 `KvIterator` 与 MVCC diff 提交时间戳）并将 `--schema-sync-engine` 默认切换为 `domain`（启用生产双栈 MDL 上报与统计循环） | D06.5 | 1 / 15 | —（D07.1 已关闭） | **删除 `crates/poc/domain/src/ported_domain.rs`**；默认切流替换 `crates/poc/domain/src/sync.rs` | 解除 `domain.rs` `D07.1` 与 `cache.rs` `gc_old_version`（`D06.2`）桩；集成测试与 playground 验证并发 DDL 切流/回退、优雅停机 5 步序与零重复 etcd 注册 | 完成（`#695` / `1ac0977e`） |
| VS2-09 | 新栈只读显式事务（文本 `COM_QUERY` 与预处理 `COM_STMT_PREPARE`/`EXECUTE` 两路 `BEGIN` / `START TRANSACTION [READ ONLY]` / `COMMIT` / `ROLLBACK` 及 `autocommit=0`）与路由器/执行器适配（`Simple` 不可缓存、悲观 `SimpleExec` 修复、事务内禁静默回退） | D05.3、D05.4、D09.16、D12.12 | 8 / 394 | VS2-08 | **替换 `crates/poc/session/src/txn.rs`** 及 `poc-session/src/lib.rs` 事务状态机 | 覆盖文本与**预处理 `BEGIN`/`COMMIT`/`ROLLBACK`**（`PREPARE` 0 列、`is_ast_cacheable=false` & `Simple::instance_cacheable()=false` 跳过计划缓存且 `@@last_plan_from_cache=0`、`get_stmt_label`、`adapter.rs` 悲观模式 `SimpleExec` 放行、`Router::candidate`/活跃事务 `is_idle`/事务期 `StartTsGuard` 保留）、`autocommit=0` 延迟激活、RR vs RC 读时间戳（预处理事务复用 `start_ts`）、`SERVER_STATUS_IN_TRANS`、`RelatedTableForMDL`（并发 DDL 等待释放）、写/锁语句 1792、事务内未支持 `COM_QUERY`/`PREPARE`/`EXECUTE` 直接 1235 禁回退且不损毁活跃事务、事务内 `COM_STMT_CLOSE` 延迟至（含预处理）事务结束清理 | 完成（`#698` / `6fa5c966`） |

## Phase 4：全量严格验收与规则 15 收口

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| VS2-10 | `oltp_read_only` 全量严格模式集成、`scripts/sysbench-run.sh` `--skip_trx=off` 与 CPU 采样改造、真实 `sysbench` 抓包采流与 `tools/ab` 回归、C5 性能/CPU 及万表容量验收 | glue / `tools/ab` / `scripts` | — | VS2-04b、VS2-07、VS2-09 | none | 满足 plan §6.2 全部 5 条门槛：(1) 改造 `scripts/sysbench-run.sh`（解除第 84 行硬编码 `--skip_trx=on` 并新增 CPU 采样）；(2) 抓取真实 `sysbench oltp_read_only --skip_trx=off --db-ps-mode=auto` 命令流（Go `tidb_general_log` + `tidb-server --route-trace` + `/metrics` `tidbrs_route_total` 差值），将建连初始化语句纳入 `tools/ab` 并验证事务阶段 100% `new_stack`（0 回退、0 1235、0 mismatch）；(3) `ANALYZE` 后 `EXPLAIN` 及聚簇/非聚簇统计直读 0 mismatch；(4) 按 `#609 Q8` / `#612` C5 准则验证 sysbench（`--skip_trx=off` 与 `--skip_trx=on`，1/8/16 线程）QPS ≥ 1.0× Go、p95 ≤ 1.0× Go 且**每查询 CPU 消耗 ≤ 1.0× Go**；(5) 2 线程 `ControlRuntime` 上通过 10,000 表 `InitStatsLite`/`InitStats` 容量测试；周构建默认模式 0 退化 | 完成（`#701` / `83180f63`） |
| VS2-11 | 规则 15 切片收口：更新 tracker `blocks_done.tsv` 与 `block_parts.tsv`，核销本切片触及的全部块 | tracker / specs | — | VS2-10 | none | `D08.11`、`D06.5`、`D11.1`、`D11.2` 写入 `blocks_done.tsv` 关闭；其余全部触及块的剩余函数按 plan §7.3 归入命名后续切片（0 孤儿函数）；回填本表与 `ROADMAP.md` 状态 | 完成（`#704` + tracker `#182`）：`D08.11` / `D11.1` / `D11.2` 写入 `blocks_done.tsv`；`D06.5` 未关闭——评审实测 34 个 §1.2 (C) 函数仍在 `poc-domain` 或未移植，登记为 `D06.5-P3` 归 `VS-PocDomain-Retire`（0 孤儿函数）；在途块 8 → 2 |

## 合计

| 阶段 | 待移植函数 | 不移植标注 | Go 函数体行数 |
|---|--:|--:|--:|
| Phase 1（VS2-01–04） | 78 | 0 | 2,245 |
| Phase 2（VS2-05–07） | 366 | 3 | 7,804 |
| Phase 3（VS2-08–09） | 9 | 0 | 409 |
| Phase 4（VS2-10–11） | — | — | — |
| **合计** | **453** | **3** | **10,458** |

## 本文所用 ID

- `VS1` / `VS2`：第一条 / 第二条纵向切片
- `C5`：全面替代 PoC 里程碑检查点
- `D00.1`、`D05.3`、`D05.4`、`D06.5`、`D07.1`、`D08.11`、`D08.12`、`D09.0`、`D09.4`、`D09.9`、`D09.13`、`D09.14`、`D09.16`、`D10.1`、`D10.3`、`D10.5`、`D10.6`、`D10.9`、`D11.1`、`D11.2`、`D12.0`、`D12.3`、`D12.12`、`D13.1`：ROADMAP 对应功能块（详细定义见 [plan.md](plan.md) §10）
- `N0` / `N6` / `N13` / `A3` / `X`：crate 分层 / 哈希算子数据结构例外 / 共享元数据不可变规则 / 计划缓存例外 / 不移植写路径
- `PoC`：原型实现（`crates/poc/*`）
