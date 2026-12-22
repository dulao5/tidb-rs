# D12.15：Prometheus 诊断表、集群 / Placement `SHOW` 与锁解析诊断 —— 规格说明

> **状态**：**规格修订版 v3**（2026-12-22，已完成 `pro` 独立自审、写入 Maya 确认的 D1–D3 决策，并吸收 Lydia 首轮评审 `71f18047` 与二轮评审 `28d4639e` 全部修改项，待 Lydia 终审与 Maya 批准；**遵守 Rule 15（WIP <= 15）：本 PR 仅合入规格文档，必须待 `D14.3`（`#1451` + 关块 PR）正式关块释放 WIP 后才启动任何代码实现**）。
> **基线**：Go TiDB v8.5.8（`tidb@v1.1.0-beta.0.20260827064614-8b857efa2036`、`client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb`、`pd/client@v0.0.0-20260804033407-85a975a5ca78`、`prometheus/client_golang@v1.23.2`）、`dulao5/tidb-rs` `main`（`f1dd070b`，当前 `Cargo.toml:242` 锁定 `client-rust@64abb9e`）、`dulao5/tidb-rs-tracker` `main`（`6b11713`）、`dulao5/client-rust` `master`（`210e6c38`）。
> **上游交接**：承接 `D12.13` 关块（`#1342` + `tracker#357`）转入的 **107 个 `pkg/executor` 函数**与 **3 个临时边界桩**（含 `#1264` `DATA_LOCK_WAITS` `resolving_locks`），并与待合入的 `D06.5` S2 计划转入的 **20 个只读 PD 查询函数**（[`specs/D06.5-domain/spec.md`](../D06.5-domain/spec.md) §8.5）协同。

---

## 1. 背景与范围总览

`D12.15` 覆盖 TiDB v8.5.8 只读节点上剩余的集群诊断与调度观测读取能力，包含三大类 SQL 表面和一处锁诊断缺口：

1. **Prometheus 指标与巡检诊断表（6 类表）**：
   - `METRICS_SCHEMA.*` 全部指标视图（表结构与 `GenPromQL` 已在 `crates/infoschema/src/{metrics_schema.rs,metric_table_def.rs}` 就绪）
   - `INFORMATION_SCHEMA.METRICS_SUMMARY` 与 `INFORMATION_SCHEMA.METRICS_SUMMARY_BY_LABEL`
   - `INFORMATION_SCHEMA.INSPECTION_RULES`、`INFORMATION_SCHEMA.INSPECTION_SUMMARY`、`INFORMATION_SCHEMA.INSPECTION_RESULT`
2. **集群 Region / Distribution / Placement / Affinity 只读 `SHOW` 语句（9 类语句）**：
   - `SHOW TABLE <t> [PARTITION (...)] [INDEX <i>] REGIONS [WHERE ...]`
   - `SHOW TABLE <t> [PARTITION (...)] DISTRIBUTIONS [WHERE ...]`
   - `SHOW DISTRIBUTION JOB <id>` 与 `SHOW DISTRIBUTION JOBS [LIKE/WHERE ...]`
   - `SHOW PLACEMENT [LIKE/WHERE ...]`、`SHOW PLACEMENT LABELS [LIKE/WHERE ...]`、`SHOW PLACEMENT FOR DATABASE <db> | TABLE <t> [PARTITION <p>]`
   - `SHOW AFFINITY [LIKE/WHERE ...]`
3. **锁等待诊断补齐（`#1264`）**：
   - 补齐 `INFORMATION_SCHEMA.DATA_LOCK_WAITS` 的 `resolving_locks`（`crates/executor/src/infoschema_reader.rs::fetch_resolving_locks`），在 `dulao5/client-rust` 的快照读路径（`get` / `batch_get` / `scan`）记录在途锁解析状态并经 `LockResolver` 暴露只读快照。

> **HOLD 块合规声明**：本规格涉及的 5 张 `INFORMATION_SCHEMA` 表列定义（`crates/infoschema/src/memtables.rs`）及 5 个内存表谓词提取器（`crates/planner/src/core/memtable_predicate_extractor.rs`）属于运行 `D12.15` SQL 的必需接线，但 `D06.6` 与 `D10.11` 当前仍处于 **HOLD**（注：`D11.2` 已在 `data/blocks_done.tsv` 标记完成，不再触碰）。在解禁前，**绝不在 `data/block_parts.tsv` 登记或在新代码中标注 `D06.6` / `D10.11`**；相关辅助实现统一使用 `// glue: ... (D06.6/D10.11 HOLD; ...)` 挂在 `D12.15` 下（沿用 `StatementsSummaryExtractor.buildTimeRange` 在 `memtable_predicate_extractor.rs:917` 的先例）。另需在 Slice `P0` 启动时同步将 `D12.15` 加入 `layers.toml` 的 `tidb-executor.blocks`（`tidb-executor` 位于 rank 14，已合法依赖 `tidb-domain` rank 12 与 `tidb-store` rank 11）。

---

## 2. 全量可达性审计（107 函数 + 3 边界桩 + `D06.5` S2 20 函数）

按默认只读 SQL 入口链与集群外部依赖，逐文件审定 `tidb-rs-tracker/data/func_blocks.tsv` 中全部 **107 个 `D12.15` 函数**及 **3 个 `D12.15` 桩**（均经 Go v8.5.8 源码核验）：

### 2.1 按文件分类汇总

| 类别 | Go 文件 / 桩位置 | 数量 | SQL 可达性 | 外部依赖 | 处置结论 |
|---|---|---:|---|---|---|
| **A. 默认只读 SQL 直接可达（无 Prometheus 亦可完整工作）** | `pkg/executor/inspection_common.go` | 1 | `SELECT * FROM INFORMATION_SCHEMA.INSPECTION_RULES` | 无（纯内存规则表，共 **15 行**：5 inspection + 10 summary） | **实现（Slice P4）** |
| **A. 默认只读 SQL 直接可达** | `pkg/executor/show.go` | 9 | `SHOW TABLE ... [INDEX ...] REGIONS`、`SHOW TABLE ... DISTRIBUTIONS`、`SHOW DISTRIBUTION JOB[S]` | PD HTTP + PD gRPC `GetOperator` + `client-rust` `RegionWithLeader` | **实现（Slice P1）** |
| **A. 默认只读 SQL 直接可达** | `pkg/executor/show_placement.go` | 23 | `SHOW PLACEMENT`、`SHOW PLACEMENT LABELS`、`SHOW PLACEMENT FOR DATABASE\|TABLE\|PARTITION` | PD HTTP + InfoSchema + `I_S.TIKV_STORE_STATUS`（已移植） | **实现（Slice P2）** |
| **A. 默认只读 SQL 直接可达** | `pkg/executor/show_affinity.go` | 1 | `SHOW AFFINITY [LIKE/WHERE ...]` | PD HTTP `/pd/api/v2/affinity-groups` + InfoSchema | **实现（Slice P2）** |
| **A. 默认只读 SQL 直接可达（桩 #1）** | `crates/executor/src/infoschema_reader.rs::fetch_resolving_locks`（`:5162`） | 桩 1 | `SELECT * FROM INFORMATION_SCHEMA.DATA_LOCK_WAITS`（`#1264`） | `client-rust` 快照读在途锁记录 + `LockResolver` 快照 | **实现并消桩（Slice P0）** |
| **B. 默认只读 SQL 可达，依赖 Prometheus（无 Prometheus 有精确 Go 行为）** | `pkg/executor/metrics_reader.go` | 7 | `METRICS_SCHEMA.*`、`I_S.METRICS_SUMMARY`、`I_S.METRICS_SUMMARY_BY_LABEL` | `infosync.GetPrometheusAddr()` + Prometheus `/api/v1/query_range` | **实现（Slice P3）** |
| **B. 默认只读 SQL 可达，依赖 Prometheus** | `pkg/executor/inspection_summary.go` | 1 | `INFORMATION_SCHEMA.INSPECTION_SUMMARY` | 经内部 session 受限 SQL 查 `METRICS_SCHEMA.*` | **实现（Slice P4）** |
| **B. 默认只读 SQL 可达，依赖 Prometheus + 既有集群诊断表** | `pkg/executor/inspection_result.go` | 40 | `INFORMATION_SCHEMA.INSPECTION_RESULT`（5 规则：`config`/`version`/`node-load`/`critical-error`/`threshold-check`） | `CLUSTER_CONFIG`/`CLUSTER_INFO`/`CLUSTER_SYSTEMINFO`/`CLUSTER_LOG`（**均已移植**）+ `METRICS_SCHEMA.*` | **实现（Slice P5，独立切片）** |
| **B. 剩余边界桩（桩 #2、#3）** | `crates/executor/src/builder.rs::build`（`:696-702`）<br>`crates/executor/src/memtable_reader.rs::build_mem_table`（`:1002`） | 桩 2 | 上述 `SHOW` 与 `METRICS`/`INSPECTION` 的 executor catch-all | — | **分别在 P2 / P5 彻底消桩**（清理 `memtable_reader.rs:307,1000` 旧 "74" 注释） |
| **C. 不可达（HTTP-only，零 SQL 调用方）** | `pkg/executor/inspection_profile.go` | **25** | **SQL 不可达**：全仓唯一非测调用方为 `pkg/server/handler/tikvhandler/tikv_handler.go:1875`（状态端口 `GET /metrics/profile` 输出 Graphviz `.dot`） | 状态端口 HTTP 路由（`crates/server` 暂未实现 `/metrics/profile`） | **不实现！转挂 `D03.2`（HTTP 状态端口块，决策 D1 已定案）** |
| **合计（当前 `D12.15` 账面）** | **8 个 Go 文件** | **107 函数 + 3 桩** | **82 函数 SQL 可达 / 25 函数 HTTP-only** | — | **82 实现 + 25 转挂 `D03.2` + 3 桩清零** |

### 2.2 逐项可达性、权限与无 Prometheus 精确行为

#### 2.2.1 `pkg/executor/inspection_profile.go`（25 函数 — SQL 不可达，转挂 `D03.2`）

全部 25 个符号：`NewProfileBuilder`、`metricValueType.String`、`metricValue.{getValue,getComment}`、`metricNode.{getName,getValue,getLabelValue,queryRowsByLabel,initializeMetricValue}`、`profileBuilder.{Collect,Build,getNameID,init,GetTotalValue,GetMaxNodeValue,traversal,addNodeEdge,addNode,addNodeDef,addEdge,ignoreFraction,formatValueByTp,dotColor,genTiDBGCTree,genTiDBQueryTree}`。

- **证据**：在 Go TiDB v8.5.8 全仓搜索上述符号，除 `inspection_profile_test.go` 外唯一调用点为 `pkg/server/handler/tikvhandler/tikv_handler.go:1875`（`ProfileHandler.ServeHTTP` → `GET /metrics/profile`）。
- **结论**：无任何 SQL 入口可触达，且 `crates/server/` 尚未移植 `/metrics/profile` 路由。遵守宪法 §9.1 不在 `D12.15` 实现无 SQL 入口的死代码桩；因其属于 Go 对外暴露的状态端口 HTTP 接口，按决策 D1（Maya 2026-12-22 拍板）**不标 `X`，转挂 `D03.2`（HTTP 状态端口块）**，后续移植状态端口 `/metrics/profile` 时一并实现。

#### 2.2.2 `METRICS_SCHEMA.*` 与 `METRICS_SUMMARY*`（7 函数 — 依赖 Prometheus）

| 符号 | Go 位置 | 权限、时区与无 Prometheus 时的精确 Go v8.5.8 行为 |
|---|---|---|
| `MetricRetriever.{retrieve,queryMetric,getQueryRange,genRows,genRecord}` | `metrics_reader.go:54-185` | ① **权限（生产接线缺口已定位）**：Go `pkg/privilege/privileges/privileges.go:182-187` 在 `METRICS_SCHEMA` 指标表 `SELECT` 上放行 `PROCESS` 权限（`cache.go:1680-1682` 允许 `PROCESS` 看到 `METRICS_SCHEMA`）。目前 `crates/privilege/src/privileges.rs:354,366,1181` 的 `is_metric_table: Option<IsMetricTableFn>` 在生产代码始终为 `None`（仅单测设置）；**Slice P3 必须接线 `is_metric_table = Some(tidb_infoschema::metrics_schema::is_metric_table)`**。<br>② **跳过请求**：`extractor.SkipRequest == true` 时直接返回空集，不访问 PD/Prometheus。<br>③ **无 Prometheus**：`infosync.GetPrometheusAddr()` 最多重试 5 次（间隔 `100ms`），命中 `ErrPrometheusAddrIsNotSet`（9009）**立即中止重试**（`:106`），返回 `ERROR 1105 (HY000): query metric error: [domain:9009]Prometheus address is not set in PD and etcd`。<br>④ **查询重试与错误格式**：`query_range` 最多重试 5 次（间隔 `100ms`，即使命中 `*promv1.Error` 亦重试，对齐 `:126-132`）；最终 `*promv1.Error` 格式化为 `query metric error, msg: <Msg>, detail: <Detail>`，其余错误格式化为 `query metric error: <err>`。<br>⑤ **时间与值编码**：`genRecord`（`:161-165`）调用 `types.FromGoTime(time.UnixMilli(int64(pair.Timestamp)))`，使用 **`time.Local`（进程本地时区）**读取墙钟字段（**不**按 `StmtCtx.TimeZone()` 转换），精度 `MaxFsp=6`；缺失 label 回填 `infoschema.GenLabelConditionValues`（`crates/infoschema/src/metrics_schema.rs:189` 已有）；`NaN` 输出 SQL `NULL`（`:179-183`）。 |
| `MetricsSummaryRetriever.retrieve` | `metrics_reader.go:196-262` | ① 入口显式检查 `hasPriv(sctx, ProcessPriv)`，缺失报 `1227 Access denied; you need (at least one of) the PROCESS privilege(s) for this operation`；② `SkipRequest == true` 或 `WHERE metrics_name = '<不存在>'` 过滤后 0 表匹配时返回空集（不报错）；③ 否则以 `kv.InternalTxnOthers` 按 `MetricTableMap` 字典序经**内部 session 受限 SQL**（§3.2.1）执行聚合查询，首张表即报 `execute '<sql>' failed: query metric error: [domain:9009]...`。 |
| `MetricsSummaryByLabelRetriever.retrieve` | `metrics_reader.go:273-365` | 同上（检查 `PROCESS`、`InternalTxnOthers`、首 label 为 `"instance"` 时拆入 `INSTANCE` 列、`store`/`store_id` 格式化为 `"store_id:<val>"`）。 |

#### 2.2.3 `INSPECTION_RULES` / `INSPECTION_SUMMARY` / `INSPECTION_RESULT`（42 函数）

| 符号 | Go 位置 | 依赖、权限、排序与无 Prometheus 行为 |
|---|---|---|
| `inspectionRuleRetriever.retrieve` | `inspection_common.go:37` | **完全不依赖 Prometheus**。固定返回 **15 行**：5 条 `inspection` 规则（按 `inspectionRules` 切片顺序：`config`, `version`, `node-load`, `critical-error`, `threshold-check`）+ **10 条**字典序 `summary` 规则（`ddl`, `gc`, `pd`, `query-summary`, `raftstore`, `read-link`, `rocksdb`, `stats`, `wait-events`, `write-link`）；按 `extractor.Types` 过滤，无额外权限检查。 |
| `inspectionSummaryRetriever.retrieve` | `inspection_summary.go:412` | 无前置 `PROCESS` 检查；内部 SQL 在**无用户权限约束的内部 session**（§3.2.1）运行，因此无 `PROCESS` 权限的普通用户也可查询 `INSPECTION_SUMMARY` 而不报 `1142`；上下文标 `kv.InternalTxnMeta`（`:417`）；`SkipInspection == true` 或过滤后 0 表匹配返回空集；否则对首张匹配表执行内部 SQL 并返回 `execute '<sql>' failed: query metric error: [domain:9009]...`。 |
| `inspectionResultRetriever.retrieve` + 5 规则（39 函数） | `inspection_result.go:71-1248` | ① 上下文标 `kv.InternalTxnMeta`（`:123`），所有子 SQL 在**内部 session**（§3.2.1）运行并共享 `InspectionTableCache`；**子 SQL 失败一律写入 `StmtCtx.AppendWarning(...)` 而不中止查询**；无 `PROCESS` 权限用户同样可正常查询。<br>② 无 Prometheus 时的精确分规则表现：<br>&nbsp;&nbsp;• `config`：`inspectDiffConfig`（`CLUSTER_CONFIG`，含 `NOT IN (%?)` 列表与 `type=%? and key=%?`）、`inspectCheckConfig`（`CLUSTER_CONFIG` + `CLUSTER_SYSTEMINFO`，均已移植；注意 `:336,345-353` Go 将 `rows` 声明在循环外，若某 case 报错会复用前一个 case 的 `rows`，实现须核验并决定是否保真或注记）正常运行；仅 `checkTiKVBlockCacheSizeConfig` 查 `METRICS_SCHEMA.node_total_memory where time=now()` 追加 1 条 warning；<br>&nbsp;&nbsp;• `version`：仅查 `CLUSTER_INFO`（已移植），0 warning 完整返回；<br>&nbsp;&nbsp;• `node-load`（6 规则）：查 `METRICS_SCHEMA.node_*`，无 Prometheus 返回空行 + warnings；<br>&nbsp;&nbsp;• `critical-error`：`inspectError` 查 7 张 `METRICS_SCHEMA` 表（记 7 条 warning）；`inspectForServerDown` 查 `METRICS_SCHEMA.up`（`group by instance,job`，记 1 条 warning）+ `CLUSTER_LOG`（`level = 'info' and message like '%Welcome to'`，已移植正常运行）；<br>&nbsp;&nbsp;• `threshold-check`：`inspectThreshold1/2/3`（注意 `checkRegionHealth` `:1103-1104` 无 `GROUP BY`）+ `inspectForLeaderDrop`（`:1212` `address` 字符串拼接），全部查 `METRICS_SCHEMA.*`（及 `CLUSTER_CONFIG`/`CLUSTER_INFO`），无 Prometheus 返回空行 + warnings。<br>③ **输出顺序（对齐 `inspection_result.go:163-189`）**：外层严格按 `inspectionRules` 顺序（`config` → `version` → `node-load` → `critical-error` → `threshold-check`）；**每条规则内部按 `(-degree, item, actual, tp, instance)` 排序（不含 `severity` 键）**；随后通过 `instanceToStatusAddress` / `statusToInstanceAddress` 双向补齐缺失的 `INSTANCE` 或 `STATUS_ADDRESS`。 |

#### 2.2.4 9 类 `SHOW` 语句（33 函数）

| 语句 | Go 函数（数量） | 解析器（`tidb_typed.y`） | 计划器（`planbuilder.rs`）与精确权限矩阵 | 执行期依赖与 Go 边界细节 |
|---|---|---|---|---|
| `SHOW TABLE <t> [PARTITION (...)] [INDEX <i>] REGIONS [WHERE ...]` | `show.go`（5）：`fetchShowTableRegions`, `fetchSchedulingInfo`, `getTableRegions`, `getTableIndexRegions`, `fillRegionsToChunk` + `split.go:623-850` 区域元信息/key 解码 | **已解析**（`:3845-3855` → `ShowStmtType::Regions`） | 缺 `buildTableRegionsSchema`（13 列，所有 `Longlong`/`Tiny` 列对齐 Go `buildColumnWithName` 设 `UnsignedFlag`、`flen=4`/`1`）；`build_show:4170` 为 `D09.17` 桩；无额外 `visitInfo`；临时表报 `ErrOptOnTemporaryTable("show table regions")` | 需 `client-rust` `RegionWithLeader`（见 §3.2.4）+ `PdHttpHelperClient::get_region_by_id`（已有）+ **新增** `CheckRegionInScattering`（PD gRPC `GetOperator`）+ `GetReplicationState`（PD HTTP）。**细节**：非分区表带 `PARTITION (...)` 报 `ErrPartitionClauseOnNonpartitioned`；全局索引查 `[tb.ID]` 且 `fetchSchedulingInfo` 对分区表不填 `tb.ID` 的约束/状态（输出 `""`）；`getPhysicalIndexRegions` 传 `hasUnsignedIntHandle=false`；`PEERS` 用 `", "` 拼 `peer.Id`（非 `store_id`）。 |
| `SHOW TABLE <t> [PARTITION (...)] DISTRIBUTIONS [WHERE ...]` | `show.go`（2）：`fetchShowDistributions`, `fillDistributionsToChunk` | **已解析**（`:3870-3874` → `ShowStmtType::Distributions`） | 缺 `buildTableDistributionSchema`（14 列，注意 Go `PARTITION_NAME` 为 `Varchar(4)`，所有 `Longlong` 列对齐 Go `buildColumnWithName` 设 `UnsignedFlag`、`flen=4`）；`build_show:4170` 为 `D09.17` 桩；无额外 `visitInfo`；临时表报 `ErrOptOnTemporaryTable("show table distributions")` | **新增** `GetRegionDistributionByKeyRange`（PD HTTP `/pd/api/v1/stats/region?use_hot&...` 解析 `RegionStats` 客户端聚合，见 §3.2.3）；非分区表带 `PARTITION (...)` 报 `ErrPartitionClauseOnNonpartitioned`。 |
| `SHOW DISTRIBUTION JOB <id>` / `SHOW DISTRIBUTION JOBS [LIKE/WHERE ...]` | `show.go`（2）：`fetchShowDistributionJobs`, `fillDistributionJobToChunk` | **已解析**（`:3868, :3960` → `ShowStmtType::DistributionJobs`） | Schema（`TypeString` + 3 个 `TypeTimestamp` 时间列）与 `build_show` **已有**（`:3365`）；无额外 `visitInfo` | **新增** `GetSchedulerConfig(ctx, "balance-range-scheduler")`（PD HTTP）。RFC3339 文本按解析出的偏移原样 `FromGoTime` 写入 `DefaultFsp` 时间列（`show.go:2536-2561`）；`timeout` 用 Go `time.Duration.String()` 格式化。 |
| `SHOW PLACEMENT [LIKE/WHERE ...]`<br>`SHOW PLACEMENT LABELS [LIKE/WHERE ...]`<br>`SHOW PLACEMENT FOR DATABASE\|TABLE\|PARTITION` | `show_placement.go`（23）：全部 23 函数 | `PLACEMENT` 与 `PLACEMENT LABELS` **已解析**（`:3957-3958`）；`FOR ...` 仍为 `ph("ShowStmt#21")` / `ph("ShowPlacementTarget#0..2")`（`:3866, :3876-3879`），且 `ShowStmt` 缺 `partition: CIStr` | Schema 与 `build_show` **已有**（`:3318-3328`, `:4036-4099`）；需接 `contents.partition = show.partition`。**精确权限**：`ForTable`/`ForPartition` 在 `build_show` 验 `AllPrivMask`（已有）；`fetchAllTablePlacements` 验 `AllPrivMask`（`show_placement.go:369`）；`ForDB`/`fetchAllDBPlacements` 验 `DBIsVisible`（`:142-145, 310-312`）；`Placement`/`PlacementLabels` 在 `build_show` 无 `visitInfo` | `I_S.TIKV_STORE_STATUS`（已移植，经内部 session `exec_restricted_sql`）+ `InfoSchema.{AllPlacementPolicies, PolicyByName, ListTablesWithSpecialAttribute(AllSpecialAttribute)}`（已移植）+ **新增** `GetReplicationState` & `GetRuleBundle`（PD HTTP）。**细节**：① `POLICY <name>` 行的 `Scheduling_State` 为字面字符串 **`"NULL"`**（非 SQL `NULL`，`:266`）；② 非分区表执行 `SHOW PLACEMENT FOR TABLE t PARTITION p0` 报 `table.ErrUnknownPartition`（`:200,214`）；③ 分区未单独绑策略时继承表策略（`:440-451`）；④ `TiDB_GLOBAL` 的 `GetRangeStartAndEndKeyHex` 返回 `("", "")`，仅 `TiDB_META` 编码 `metaPrefix..GenTablePrefix(0)`；策略名取 `rule.ID` 中最后一个 `"_rule_"` 前缀（`ddl/placement_policy.go:502-505`）。 |
| `SHOW AFFINITY [LIKE/WHERE ...]` | `show_affinity.go`（1）：`fetchShowAffinity` | **已解析**（`:3953` → `ShowStmtType::Affinity`） | Schema 与 `ShowBaseExtractor` **已有**（`:3393, :4024`）；无额外 `visitInfo` | `InfoSchema::list_tables_with_special_attribute(affinity_attribute)`（已有）+ **新增** `GetAllAffinityGroups`（PD HTTP `/pd/api/v2/affinity-groups`）。**细节**：表级 group ID 为 `_tidb_t_{tableID}`，分区级为 **`_tidb_pt_{tableID}_p{partitionID}`**（`ddl/affinity.go:33-39`）；**即使 `infos` 为空仍调用 `GetAllGroupStates`**（`show_affinity.go:99-102`）；`LeaderStoreID == 0` 或 `VoterStoreIDs` 为空时输出 SQL `NULL`（`:116-127`）。 |

> **附：`SHOW IMPORT JOBS` 显式归属 `X`**：`fetchShowImportJobs` 在 tracker 中已标 `X`，但当前 `ShowStmtType::ImportJobs` 在 `planbuilder.rs` 与 `builder.rs` 中无单独处理，依赖 `builder.rs:696-702` 的 `D12.15` catch-all 拦截。Slice `P2` 移除 `D12.15` `SHOW` catch-all 时，须为 `ShowStmtType::ImportJobs` 增加显式 `X` 拒服分支（不留 `D12.15` 桩）。

#### 2.2.5 与 `D06.5` S2 协同的 20 个只读 PD 函数

[`specs/D06.5-domain/spec.md`](../D06.5-domain/spec.md) §8.5 计划在 `D06.5` S2 将 20 个 `pkg/domain/` 只读 PD 函数重标至 `D12.15`：
- **`infosync/region.go`（4）**：`PlacementScheduleState.String`、`GetReplicationState`、`GetRegionDistributionByKeyRange`、`GetSchedulerConfig` → **全部在 Slice P1/P2 实现（开工前先与 Diana 对齐，见 D3）**。
- **`infosync/placement_manager.go`（2）**：`PDPlacementManager.GetRuleBundle`（Slice P2 `fetchRangesPlacementPlocy` 直接调用）、`PDPlacementManager.GetAllRuleBundles`（待 S2 合入后核验是否有只读 SQL 调用方，若仅 DDL/测试则按宪法 §9.1 处置）。
- **`infosync/label_manager.go`（1）**：`PDLabelManager.GetLabelRules`（`I_S.ATTRIBUTES` 使用 `GetAllLabelRules`；同上于关块前核验）。
- **`affinity/{interface,manager}.go`（13）**：`GetAllGroupStates`（Slice P2 `SHOW AFFINITY` 直接调用）；其余 `manager` 读路径函数待 `D06.5` S2 合入后在 `D12.15` 关块 PR 统一核验可达性并收敛，不提前改动 `D06.5` 的 `func_blocks.tsv`。

---

## 3. 架构与核心模块设计

### 3.1 既有基础设施盘点（精确复用边界）

| 能力 | 现有实现位置 | `D12.15` 复用 / 补齐方式 |
|---|---|---|
| Prometheus 地址发现 | `crates/domain/src/infosync.rs:2280,2657`（`get_prometheus_addr` + 10s 缓存 + `ErrPrometheusAddrIsNotSet`） | 直接复用；经 `SessionContext` 访问 `Domain` / `InfoSyncer` |
| `METRICS_SCHEMA` 元数据与 PromQL | `crates/infoschema/src/{metrics_schema.rs,metric_table_def.rs}` + `builder.rs:1059,1304`（含 `is_metric_table`, `get_metric_table_def`, `gen_prom_ql`, `gen_label_condition_values`） | 直接复用；**并在 Slice P3 补齐 `UserPrivileges.is_metric_table` 生产接线** |
| 受限内部 SQL 抽象 | `crates/sessionctx/src/expropt/sqlexec.rs:22`（已有 `SQLExecutor` stand-in） | **收敛至该既有接口**，不另造重复 trait（见 §3.2.1） |
| PD HTTP 客户端 | `crates/store/src/diag.rs:161`（`DiagStorage::pd_http_get`）与 `crates/store/src/driver/helper.rs:743`（`PdHttpHelperClient`） | 在 `PdHttpHelperClient` 扩展 5 个只读 GET 方法 |
| `PlacementSettings` 格式化与 InfoSchema 策略查询 | `crates/model/src/placement.rs:9`、`crates/infoschema/src/infoschema.rs:95,127`、`context.rs:50-114` | 直接复用 |
| 单 Region 统计 | `crates/store/src/driver/helper.rs:820`（`get_region_by_id`） | 直接复用 |
| 范围 Region 完整元信息（含 `peers`/leader） | 现有 `crates/store/src/copr/client_rust.rs:249` 返回 `Vec<KeyLocation>`，**丢弃了 `peers` 与 leader ID，不能直接复用** | **新增** `DiagStorage::load_regions_with_leader` 调用 `client-rust` 已有的 `pd_client.load_regions_in_key_range`（`copr_sender.rs:425-435`，返回 `Vec<RegionWithLeader>`），并保留 keyspace 编码逻辑 |
| 诊断表底座 | `I_S.CLUSTER_{CONFIG,INFO,SYSTEMINFO,LOAD,HARDWARE,LOG}`、`I_S.TIKV_STORE_STATUS`、`I_S.METRICS_TABLES` | **全部已在 `main` 可用** |
| `TIME_RANGE` hint 与系统变量 | `crates/parser/src/hint_parser.rs:1718`、`crates/planner/src/hint/hint.rs:633`、`crates/planner/src/util/misc.rs:236`（`QueryTimeRange`）、`SessionVars.{metric_schema_step,metric_schema_range_duration}` | 补齐 `LogicalMemTable`/`PhysicalMemTable` 携带 `query_time_range` |

### 3.2 新增共享基础设施（4 处）

#### 3.2.1 内部 Session 受限 SQL 桥接（严格对齐 Go `getInternalSession`，收敛至 `expropt/sqlexec.rs`）

`METRICS_SUMMARY`、`METRICS_SUMMARY_BY_LABEL`、`INSPECTION_SUMMARY`、`INSPECTION_RESULT`、`SHOW PLACEMENT LABELS` 均依赖 Go `sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(...)`。

- **核心语义（严格对齐 Go `pkg/session/session.go:1880-1943` `getInternalSession`）**：
  - **绝对不在调用方的用户 session 上直接复用权限/时区/`sql_mode` 执行**！Go 从内部 session 池借出一个**独立的内部 session**（`User == nil` → **跳过用户权限检查**；使用内部 session 自身的默认 `time_zone`、`sql_mode`、`StatementContext`、`in_restricted_sql = true`），避免无 `PROCESS` 权限的用户查询 `INSPECTION_SUMMARY` / `INSPECTION_RESULT` 时内层 `METRICS_SCHEMA.*` / `CLUSTER_*` 被误拒 `1142`。
  - 与调用方 session 仅显式共享极少数字段：`InspectionTableCache`（若外层处于巡检模式）、`OptimizerUseInvisibleIndexes`、`SkipMissingPartitionStats` 及调用方传入的 `internal_request_source`（`InternalTxnOthers` 或 `InternalTxnMeta`）。
  - 执行结束（含取消或异常，通过 RAII 守卫确保）：
    1. 将内部 session `StmtCtx` 产生的 warnings 按 Go `session.go:1930-1935` 复制回调用方 `StmtCtx`（除非 `ignore_warning` 置位）；
    2. 清空内部 session 上的 `InspectionTableCache = nil` 并释放/归还该内部 session。
- **接口收敛（不新建第二套 trait）**：
  - 统一收敛至既有 **`crates/sessionctx/src/expropt/sqlexec.rs:22`** 的 `SQLExecutor` 抽象（在 `tidb-sessionctx` 扩展异步行查询接口返回 `Vec<Vec<Datum>>` 及内部选项，保留既有 `SQLDigestTextRetriever` 同步方法兼容，由 `crates/executor/src/glue.rs:50` 的 `SessionContext` 经同一桥接调用，避免出现两套 `ExecRestrictedSQL` trait）。
  - **于 Slice `P0` 落地**，使 `P1`/`P2`（`SHOW`）与 `P3`（`METRICS_SCHEMA`/`METRICS_SUMMARY*`）可以完全并行开发。
- **参数插值与转义**：为对齐 Go `ExecRestrictedSQL(ctx, nil, sql, args...)`（`inspection_result.go:256` `NOT IN (%?)` 切片、`:262` `type=%? and key=%?`、`show_placement.go:115` `%n.%n`），在 `tidb-executor` 提供统一的 SQL 字面量/标识符安全格式化辅助（单引号/反引号严格转义）。
- **`InspectionTableCache` 精确语义**：
  - `SessionVars` 新增 `inspection_table_cache: Option<Arc<parking_lot::Mutex<HashMap<String, InspectionTableSnapshot>>>>`，由 `inspectionResultRetriever` 通过 RAII 守卫在入口创建、出口（含 cancel/panic）清空，并透传给内部 session；
  - `MemTableReaderExec::next` 接入已有 `is_inspection_cacheable_table`（`crates/executor/src/memtable_reader.rs:225`）；
  - **Go 已知特性说明**：Go `pkg/executor/memtable_reader.go:115-128` 仅以小写表名为键（不含谓词），首次查询的过滤后行会写入缓存供同语句内后续查询复用（Go 源码自身标注 `TODO`）。实现保持表名键语义并与 Go 实机比对 `WHERE rule = 'config' AND item = 'log.slow-threshold'` 等场景。

#### 3.2.2 Prometheus HTTP v1 异步客户端（`crates/domain/src/prom_http.rs`）

- **模块落点与依赖**：`crates/executor/Cargo.toml:55` 缺少 `tokio` `net`/`io-util` 及 `serde_json`，而 `crates/domain` 已具备网络与 `serde_json`（根 `Cargo.toml:252` 已有 `openssl`）。将 Prometheus HTTP v1 范围查询客户端放在 **`crates/domain/src/prom_http.rs`**（与 `infosync::get_prometheus_addr()` 同 crate，暴露 `query_range` 与可注入 mock hook `PromQueryFn` 给 `tidb-executor`），支持 `http://`（POST/GET + chunked/Content-Length 解码 + 10s 超时）并按 cluster-TLS 配置预留 `https://` 支持。
- **协议与错误映射严格对齐 `prometheus/client_golang@v1.23.2/api/prometheus/v1/api.go:1420-1498`**：
  1. **POST-first + 405/501 GET 回退（`DoGetFallback`）**：优先发送 `POST /api/v1/query_range`（`Content-Type: application/x-www-form-urlencoded`，body 含 `query`、`start`、`end`、`step`）；**仅当响应状态码为 `405 Method Not Allowed` 或 `501 Not Implemented` 时回退为 `GET /api/v1/query_range?...`**。
  2. **HTTP 状态码与 `promv1.Error` 映射**：
     - 非 `2xx` 且非 `400`/`422`：构造 `PromApiError { err_type, msg, detail: body_str }`；
     - `204 No Content`：跳过 JSON 解码返回空值；
     - `400`/`422` 但响应 JSON `status == "success"`：返回错误；
     - JSON `status == "error"`：构造 `PromApiError { err_type, msg: error, detail: "" }`（`detail` 为空，对齐 `:1454-1458`）；
  3. **重试**：`get_prometheus_addr()` 最多 5 次 × `100ms`（命中 `ErrPrometheusAddrIsNotSet` 立即跳出）；`query_range()` 最多 5 次 × `100ms`（对齐 `metrics_reader.go:126-132`，包括 `PromApiError` 亦重试）。

#### 3.2.3 PD HTTP 只读接口扩展（`crates/store/src/driver/helper.rs` + `crates/domain/src/infosync.rs`）

全部经现有 `DiagStorage::pd_http_get` 走同一 TLS/超时/failover 路径，严格对齐 `pd/client@v0.0.0-20260804033407-85a975a5ca78/http/`：

| 方法 | PD HTTP 路径与编码 | 精确 JSON 响应结构与状态码语义 | 调用方 |
|---|---|---|---|
| `get_regions_replicated_state_by_key_range(start_key, end_key)` | `/pd/api/v1/regions/replicated?startKey=<hex>&endKey=<hex>`（`EscapeAsHexStr` = `url.QueryEscape(hex.EncodeToString(k))`，小写 hex） | JSON 字符串：`"REPLICATED"` → `SCHEDULED`, `"INPROGRESS"` → `INPROGRESS`, `"PENDING"` / 空 → `PENDING` | `SHOW TABLE REGIONS`, `SHOW PLACEMENT*` |
| `get_region_distribution_by_key_range(start_key, end_key, engine)` | `/pd/api/v1/stats/region?use_hot&start_key=<utf8_esc>&end_key=<utf8_esc>&engine=<engine>`（`EscapeAsUTF8Str` = `url.QueryEscape(string(key))`；`show.go:2156-2157` 传入 `codec.EncodeBytes(tablecodec.GenTablePrefix(pid))` 与 `engine=""`） | 解码 **`RegionStats`**（`http/types.go:312-331`：`store_peer_count`, `store_engine`, `store_leader_count`, `store_write_bytes`, `store_write_keys`, `store_write_query`, `store_leader_read_bytes`, `store_leader_read_keys`, `store_leader_read_query`, `store_peer_read_bytes`, `store_peer_read_keys`, `store_peer_read_query` 等以 `store_id` 为键的 map），并在客户端遍历 `store_peer_count` 组装 `Vec<RegionDistribution>`（对齐 `http/interface.go:351-385`） | `SHOW TABLE DISTRIBUTIONS` |
| `get_scheduler_config(scheduler_name)` | `/pd/api/v1/scheduler-config/<name>/list` | `serde_json::Value`（数组则逐条解析 `job-id`/`alias`/`engine`/`rule`/`status`/`timeout`/`create`/`start`/`finish`；非数组返回空集，对齐 `show.go:2480-2484`） | `SHOW DISTRIBUTION JOB[S]` |
| `get_placement_rule_bundle_by_group(group_id)` | `/pd/api/v1/config/placement-rule/<group_id>` | `GroupBundle` 使用精确 serde 字段名 **`group_id`, `group_index`, `group_override`, `rules`**（`http/types.go:612-617`）；PD 返回空/null `rules` 时视为无 range 策略；**不擅自把 HTTP 404 吞成 `None`**（对齐 `http/interface.go:626-637` 与 `placement_manager.go:37-44`，仅 404/403/400 禁用重试；Slice P2 E2E 实机核对未设 `TiDB_GLOBAL`/`TiDB_META` 时真实 PD v8.5.8 响应） | `SHOW PLACEMENT`（`TiDB_GLOBAL`, `TiDB_META`） |
| `get_all_affinity_groups()` | `/pd/api/v2/affinity-groups` | `{"affinity_groups": HashMap<String, AffinityGroupState>}`（`leader_store_id`, `voter_store_ids`, `phase`, `region_count`, `affinity_region_count`） | `SHOW AFFINITY` |

#### 3.2.4 `dulao5/client-rust` 最小增量与 `tidb-store` 接线（Slice `P0`）

1. **`#1264` `LockResolver` 在途锁解析追踪（记录点严格对齐 `client-go` `txnsnapshot`！）**：
   - 在 `LockResolverState`（`client-rust/src/transaction/lock.rs:1145-1149` 现有 `resolved` 与 `in_flight` 两个独立 `std::sync::Mutex`）**新增第三个独立 `std::sync::Mutex<ResolvingState>`** 维护 `resolving` 与 `resolving_concurrency`（对齐 `client-go/v2/txnkv/txnlock/lock_resolver.go:460-492` 的 `RecordResolvingLocks` / `UpdateResolvingLocks` / `ResolveLocksDone` / `Resolving`）；
   - **精确记录位置与生命周期（对齐 `client-go/v2/txnkv/txnsnapshot/`）**：
     - **不在 `resolve_locks` 内部临时记录后即刻删除**！Go 是在快照读外层重试循环调用 `RecordResolvingLocks` / `UpdateResolvingLocks`，并通过 `defer ResolveLocksDone` **让记录持续覆盖整个读取过程，包括 `resolve_locks` 之后遇到活锁的 backoff sleep 等待期**，直至该次读成功或出错返回：
       - `snapshot.go:908-913`（`get`）
       - `snapshot.go:672-677`（`batch_get`）
       - `scan.go:306-311`（`scan` / `Scanner`）
       - `snapshot_async.go:214-219`（异步 `batch_get` 若存在对应路径）
     - **Coprocessor 读不记录**（与 Go 完全一致）；
     - Rust 侧在 `client-rust` 快照读的 `get` / `batch_get` / `scan` 遇锁重试循环中使用 RAII `ResolvingLocksGuard`（首次遇锁 `record_resolving_locks`、后续重试 `update_resolving_locks`、`Drop` 调用 `resolve_locks_done`，覆盖 backoff 等待且取消/panic 零泄漏）；
   - 经 `DiagClient::resolving_locks()` → `DiagStorage::resolving_locks()` 接入 `crates/executor/src/infoschema_reader.rs::fetch_resolving_locks`，**彻底消除 `fetch_resolving_locks` 桩**。
2. **`CheckRegionInScattering`**：
   - 在 `client-rust` `PdClient` 新增 `get_operator(region_id: u64)` 调用 generated gRPC `/pdpb.PD/GetOperator`；
   - `DiagClient::check_region_in_scattering(region_id)` 严格对齐 `client-go/v2/tikv/split_region.go:320-338`：`resp.is_some()` 时仅当 `desc == b"scatter-region" && status == RUNNING` 返回 `Ok(true)`、否则返回 `Ok(false)`；`resp.is_none() && err.is_none()` 返回 `Ok(true)`；错误走 `BoRegionMiss` 重试，耗尽返回 `(true, err)`；
   - 在 `tidb-rs` `Cargo.toml:242` 将 `client-rust` pin 从 `64abb9e` 升级至新 commit，同时在 `DiagStorage` 暴露 `load_regions_with_leader(start_key, end_key)`（直接复用 `client-rust` `pd_client.load_regions_in_key_range` 返回的 `Vec<RegionWithLeader>`，保留 `metapb::Region`、`peers`、leader peer/store ID 与 keyspace 编码）。

### 3.3 Parser / InfoSchema / Planner 详细接线

1. **Parser**（Slice P2）：
   - `crates/parser/src/ast.rs`：`ShowStmt` 新增 `pub partition: CIStr`。
   - `crates/parser/grammar/tidb_typed.y:3866,3876-3879`：将 `ShowStmt#21` 与 `ShowPlacementTarget#0..2` 替换为真实构造：
     - `SHOW PLACEMENT FOR DATABASE <db>` → `ShowStmtType::PlacementForDatabase { db_name }`
     - `SHOW PLACEMENT FOR TABLE <t>` → `ShowStmtType::PlacementForTable { table }`
     - `SHOW PLACEMENT FOR TABLE <t> PARTITION <p>` → `ShowStmtType::PlacementForPartition { table, partition }`
2. **InfoSchema**（Slice P3 / P4）：
   - `crates/infoschema/src/memtables.rs` 新增 5 个常量、表 ID（精确对齐 `pkg/infoschema/tables.go:301-306`：`InformationSchemaDBID + {51, 52, 53, 55, 56}`）与列定义函数：`table_inspection_result_cols`（9 列）、`table_inspection_summary_cols`（9 列）、`table_inspection_rules_cols`（3 列）、`table_metric_summary_cols`（7 列）、`table_metric_summary_by_label_cols`（9 列），注册入 `TABLE_NAME_TO_COLUMNS`（自动从 `is_unported_information_schema_table` 移除，消除 `preprocess.rs:1114` 的 `D06.6` 拦截）。
3. **Planner**：
   - **Slice P1**（`planbuilder.rs`）：新增 `build_table_regions_schema`（13 列，含 `APPROXIMATE_SIZE(MB)`，`Longlong`/`Tiny` 含 `UnsignedFlag`，`flen=4`/`1`）与 `build_table_distribution_schema`（14 列，`PARTITION_NAME` 为 `Varchar(4)`，`Longlong` 含 `UnsignedFlag`，`flen=4`）；移除 `build_show:4170` 的 `D09.17` 桩，补齐 `table_by_name` 与 `TempTableType != TempTableNone` 报错 `ErrOptOnTemporaryTable`。
   - **Slice P2**（`planbuilder.rs`）：`ShowContents.partition = show.partition.clone()`；确认权限矩阵与 §2.2.4 完全一致。
   - **Slice P3 / P4 / P5**（`logical_mem_table.rs`、`physical_plans.rs`、`logical_plan_builder.rs`、`memtable_predicate_extractor.rs`）：
     - `LogicalMemTable` 与 `PhysicalMemTable` 携带 `pub query_time_range: QueryTimeRange`；
     - 移植 `timeRangeForSummaryTable()`（`logical_plan_builder.go:5459-5490`：消费 `table_hints.time_range_hint`，默认最近 30 分钟，按 `time.Local` 解析 `MetricTableTimeFormat`，非法格式记 `StmtCtx` warning）；
     - 补齐 `extractHelper::{extract_cols, parse_quantiles}` 与全部 5 个提取器，严格保留 Go `ExplainInfo` 细节：
       - `MetricTableExtractor.ExplainInfo`：时间转换使用 **`.In(StmtCtx.TimeZone())`**（区别于 `genRecord` 的 `time.Local`！）；
       - `InspectionResultTableExtractor.ExplainInfo`：跳过时输出 **`skip_inspection:true`**（冒号后无空格，`memtable_predicate_extractor.go:1176`）；
       - `InspectionSummaryTableExtractor.Extract`/`ExplainInfo`：丢弃 `rule`/`metrics_name` 的 `remained` 仅保留 `quantile` 剩余谓词（`:1203-1208`），`ExplainInfo` 输出单数 **`metric_names:[...]`**（`:1226`）；
       - `InspectionRuleTableExtractor.ExplainInfo`：输出 **`node_types:[...]`**（`:1276`）；
     - `logical_plan_builder.rs::build_mem_table` 放行 `metrics_schema` 及 5 张 `information_schema` 表（统一以 `// glue:` 标注并注明 `D10.11` HOLD）。

---

## 4. 已知差异与设计权衡

| 项 | Go v8.5.8 行为 | `tidb-rs` 设计 | 依据 |
|---|---|---|---|
| `inspectionSummaryRules` 遍历顺序 | 遍历 Go `map[string][]string` 随机顺序 | 按 rule 名称字典序遍历（`BTreeMap` / 排序切片） | 映射规则 `[M-MAPORDER]`，结果集无 `ORDER BY`，输出确定且为 Go 合法顺序之一 |
| `inspection_profile.go` 25 函数 | 仅 `/metrics/profile` HTTP 状态端口使用，非 SQL | **不在 `D12.15` 实现，转挂 `D03.2`（HTTP 状态端口块，决策 D1）** | 对外 HTTP 接口后续随状态端口块移植，不误标 `X`、亦不在 `D12.15` 写无 SQL 入口死代码 |
| `D06.6` / `D10.11` 标注 | Go 中表定义属 `pkg/infoschema`、提取器属 `pkg/planner/core` | 遵循 HOLD，用 `// glue:` 挂于 `D12.15`，不修改 `D06.6`/`D10.11` tracker 数据 | 负责人 HOLD 指令（`msg=e25d0566`） |

---

## 5. 可独立合入切片规划（6 片，支持 P1/P2 与 P3 并行）

> **启动门槛（Rule 15）**：必须等 `D14.3`（`#1451` + `tracker` 关块 PR）合入、全仓 WIP 降至 **<= 14** 后再开启 Slice `P0`。每片严格控制在 **<= ~1.4k 非测行**（Rule 19），`INSPECTION_RESULT` 独立成片（`P5`），且将内部 session `exec_restricted_sql` 桥接前置到 `P0`，使 `P1`/`P2`（`SHOW` 链）与 `P3`（`METRICS` 链）可并行推进。

| 切片 | 仓库 | 预计非测行 | 交付范围 | 收敛函数 / 消桩 | 依赖 |
|---|---|---:|---|---|---|
| **P0** | `client-rust` + `tidb-rs` + `tracker` | ~650 | `client-rust` `txnsnapshot` `get`/`batch_get`/`scan` 在途锁 RAII 记录（`#1264`）+ PD gRPC `GetOperator`（`CheckRegionInScattering`）+ `DiagStorage::load_regions_with_leader` + 升级 `Cargo.toml` `client-rust` pin + `layers.toml` 加 `D12.15` + 接线 `DATA_LOCK_WAITS` `resolving_locks` + **内部 session `exec_restricted_sql` 桥接**（收敛至 `expropt/sqlexec.rs`） | 消桩 1/3（`fetch_resolving_locks`） | `D14.3` 关块 |
| **P1** | `tidb-rs` | ~950 | `SHOW TABLE ... [INDEX ...] REGIONS` + `SHOW TABLE ... DISTRIBUTIONS` + `SHOW DISTRIBUTION JOB[S]`（含 `split.go` 区域解码 + PD HTTP `RegionStats`/`GetSchedulerConfig`/`GetReplicationState` + planner 2 个 schema） | `show.go` **9** 函数（并覆盖 `D06.5` S2 `region.go` 4 函数，先与 Diana 对齐） | P0 |
| **P2** | `tidb-rs` + `tracker` | ~1,000 | `SHOW PLACEMENT*`（parser `ShowPlacementTarget` + `show_placement.go` 23 函数）+ `SHOW AFFINITY`（`show_affinity.go` 1 函数）+ PD HTTP `GetRuleBundle`/`GetAllAffinityGroups` + `SHOW IMPORT JOBS` 显式 `X` 拒服 | `show_placement.go` **23** + `show_affinity.go` **1** 函数；消桩 2/3（`builder.rs::build` `D12.15` 桩） | P1 |
| **P3** | `tidb-rs` | ~1,150 | `METRICS_SCHEMA.*` + `I_S.METRICS_SUMMARY` + `I_S.METRICS_SUMMARY_BY_LABEL`（2 张表定义 + `UserPrivileges.is_metric_table` 接线 + `QueryTimeRange`/`TIME_RANGE` hint + 2 个提取器 + `tidb-domain` Prometheus HTTP POST-first 客户端 + `metrics_reader.go`） | `metrics_reader.go` **7** 函数 | **仅依赖 P0（可与 P1/P2 并行）** |
| **P4** | `tidb-rs` | ~700 | `I_S.INSPECTION_RULES` + `I_S.INSPECTION_SUMMARY`（3 张 `INSPECTION_*` 表定义 + 3 个 `Inspection*` 提取器 + `SessionVars.inspection_table_cache` RAII 与 `MemTableReaderExec::next` 缓存接线 + `inspection_common.go` + `inspection_summary.go`） | `inspection_common.go` **1** + `inspection_summary.go` **1** 函数 | P3 |
| **P5** | `tidb-rs` + `tracker`（关块） | ~1,300 | **`I_S.INSPECTION_RESULT` 独立切片**（`inspection_result.go` 全 5 条规则共 40 函数）+ 消桩 `memtable_reader.rs` 最后 1 个 `D12.15` 桩 + 将 `inspection_profile.go` 25 函数转挂 `D03.2` + 关块 `D12.15` 迁入 `blocks_done.tsv` | `inspection_result.go` **40** 函数；消桩 3/3；`D12.15` **82/82（或含 S2 对齐后 100%）收敛关块** | P2 + P4（+ `D06.5` S2 若已合入则一并收敛 20 函数） |

---

## 6. 混合集群严格 E2E 与测试验收方案

每个切片均须提供单测（含 `TZ=Asia/Tokyo` 与差异化会话 `@@time_zone` 校验）+ **隔离混合集群严格 E2E**（`tiup playground v8.5.8 --kv.binpath "$(tools/tikv-patched.sh)" --without-monitor` + 同集群 `tidb-server --new-stack=strict`，独立 tag/端口偏移，逐项比对 Go v8.5.8 与 `tidb-rs`）：

### 6.1 `SHOW` 与 `#1264` 真实集群比对（Slice P0–P2）
1. **Region & Distribution**：普通表（含整型 PK、无符号 PK 与二级索引）、分区表（含全局索引与本地索引）、`SPLIT TABLE ... BY (...)` 后逐列比对：
   - `SHOW TABLE t REGIONS`、`SHOW TABLE t INDEX idx_a REGIONS`、`SHOW TABLE pt PARTITION (p0) REGIONS`、`SHOW TABLE t REGIONS WHERE REGION_ID > 0`；
   - `SHOW TABLE t DISTRIBUTIONS`、`SHOW TABLE pt PARTITION (p0) DISTRIBUTIONS`（含非分区表带 `PARTITION` 报 `ErrPartitionClauseOnNonpartitioned`）；
   - `SHOW DISTRIBUTION JOBS` 与 `SHOW DISTRIBUTION JOB 999999`；
   - 临时表执行 `SHOW TABLE tmp REGIONS` / `DISTRIBUTIONS` 校验 `ErrOptOnTemporaryTable`。
2. **Placement & Affinity**：
   - 未设置 `TiDB_GLOBAL`/`TiDB_META` 时执行 `SHOW PLACEMENT`（核对真实 PD HTTP 行为），以及创建 `PLACEMENT POLICY` 并绑定 database/table/partition 后逐行比对 `SHOW PLACEMENT`（含 `POLICY` 行 `"NULL"` 字符串）、`SHOW PLACEMENT LABELS`、`SHOW PLACEMENT FOR DATABASE|TABLE|PARTITION`、非分区表 `FOR TABLE t PARTITION p0`（`ErrUnknownPartition`）、权限拒绝（无权限用户 `DBIsVisible`/`AllPrivMask`）；
   - `SHOW AFFINITY` 在**无任何 affinity 表（空 `infos` 仍调用 PD）**及存在 affinity 表 + `LIKE`/`WHERE` 过滤下，实机逐项对照 Go v8.5.8 返回。
3. **`#1264` `DATA_LOCK_WAITS` `resolving_locks`（同节点自检、Prewrite 锁确定性造锁 + 悲观锁反例）**：
   - 单测通过 `client-rust` 快照 `get`/`batch_get`/`scan` 验证遇锁期间（含 backoff sleep）`resolving_locks()` 持续包含活跃锁并在完成后自动清理（含 cancel/drop）；
   - **混合集群 E2E（Maya 定案：用基于 `client-rust` 的轻量 helper 造长 TTL prewrite 锁，不维护自定义 failpoint Go TiDB 构建）**：
     因 TiDB 默认悲观事务的 `BEGIN; UPDATE` 仅留下悲观锁（TiKV 快照读直接忽略悲观锁，不会进入 `RecordResolvingLocks`），且 `resolving_locks` 为**节点本地内存状态**、仅 `PointGet`/`BatchPointGet`/`scan` 记录（Coprocessor 不记录），E2E 必须同时覆盖**正例（2PC Prewrite 锁）**与**反例（仅悲观锁）**：
     1. **正例（2PC Prewrite 锁阻塞）**：
        - 使用基于 `client-rust` 的轻量测试 helper（通过 `tablecodec` 编码表 `t` 行 `id = 1` 的记录 key），申请 PD TSO 作为 `start_ts`，向 TiKV 发送**长 TTL（如 `60s`）的 `Prewrite` 请求且不提交**，在 TiKV 上确定性保留一把持续有效的 2PC prewrite 锁；
        - 分别在 `tidb-rs` 节点与 Go 节点各开一个读会话执行点查 `SELECT * FROM t WHERE id = 1`（及 `WHERE id IN (1, 2)` 覆盖 `BatchPointGet`），使其命中该 prewrite 锁并持续停留在 `RecordResolvingLocks` + backoff 等待循环中；
        - 在**被阻塞读所在的同一节点**另开会话查询 `SELECT * FROM INFORMATION_SCHEMA.DATA_LOCK_WAITS`，断言 `tidb-rs` 节点与 Go 节点各自均明确返回对应 `resolving` 锁等待行（且字段语义与列值结构一致，非 0 行空通过）；
        - 测试 helper 发送 `BatchRollback` 清理该 prewrite 锁，待阻塞点查返回后再次在同节点查询 `DATA_LOCK_WAITS`，断言 `resolving` 行立即清零（`finally` 中兜底回滚防止残留锁）。
     2. **反例（仅悲观锁）**：
        - 写会话在 Go 节点开启默认悲观事务 `BEGIN; UPDATE t SET v = v + 1 WHERE id = 1;`（不提交，仅持有悲观锁）；
        - 在 `tidb-rs` 与 Go 节点分别执行点查 `SELECT * FROM t WHERE id = 1`，验证立即返回旧值不阻塞，且双方在同节点查询 `DATA_LOCK_WAITS` 均为 **0 行 `resolving` 记录**（随后 `ROLLBACK` 清理）。

### 6.2 无 Prometheus 集群比对（Slice P3–P5，**必须在 §6.3 注册 `/topology/prometheus` 之前运行**）
在同一无 Prometheus 混合集群（`TZ=Asia/Tokyo`，且确认 PD `pd-server.metric-storage` 为空）逐项比对 Go v8.5.8 与 `tidb-rs`；**所有涉及 `METRICS_SUMMARY*` / `INSPECTION_SUMMARY` / `INSPECTION_RESULT` 的用例一律显式携带固定 `/*+ TIME_RANGE('2026-01-01 00:00:00', '2026-01-01 00:30:00') */` 提示，消除默认 `now() - 30m` 窗口时间戳漂移**：
1. `SELECT * FROM METRICS_SCHEMA.tidb_qps`（root / 仅持 `PROCESS` 用户 / 无 `PROCESS` 用户）→ 精确比对无权限 `1142` 与 `1105` `query metric error: [domain:9009]Prometheus address is not set in PD and etcd`；
2. `SELECT * FROM METRICS_SCHEMA.tidb_qps WHERE time > '2026-01-02 00:00:00' AND time < '2026-01-01 00:00:00'`（`SkipRequest`）→ 双方均返回空集、0 错误；
3. `EXPLAIN SELECT * FROM METRICS_SCHEMA.tidb_qps WHERE time >= '2026-01-01 00:00:00' AND time <= '2026-01-01 00:10:00'`（分别在 `@@time_zone = 'SYSTEM'` 与 `@@time_zone = '+00:00'` 下）→ 逐字符比对 `PromQL`、`start_time`、`end_time`、`step`；
4. `SELECT /*+ TIME_RANGE('2026-01-01 00:00:00', '2026-01-01 00:30:00') */ * FROM INFORMATION_SCHEMA.METRICS_SUMMARY`（无过滤 / `WHERE metrics_name = 'no_such'` / `WHERE metrics_name = 'tidb_qps'` / 无 `PROCESS` 用户报 `1227`）及 `METRICS_SUMMARY_BY_LABEL` 同矩阵；
5. `SELECT * FROM INFORMATION_SCHEMA.INSPECTION_RULES`（全量 **15 行** + `WHERE type = 'inspection'` + `WHERE type = 'summary'` + `WHERE type = 'none'` + `EXPLAIN` 含 `node_types:[...]`）→ 逐行完全一致；
6. `INFORMATION_SCHEMA.INSPECTION_SUMMARY`（带固定 `TIME_RANGE`）：
   - **单规则过滤**（如 `WHERE rule = 'ddl'`，切片首表固定为 `tidb_ddl_add_index_speed`）→ 精确逐字比对错误码与错误文本（含**无 `PROCESS` 权限用户**亦能走内部 session 触发 `1105` 而非 `1142`！）；
   - **全表扫描**（无 `rule` 过滤）→ 因 Go 遍历 `inspectionSummaryRules` map 顺序随机（`inspection_summary.go:424`），仅比对错误码 `1105` 与前缀/后缀结构（`execute 'select ... from \`metrics_schema\`.'` + `query metric error: [domain:9009]...`），**不做全文本逐字节比对**；
   - `WHERE rule = 'none'` 与 `EXPLAIN`（含 `metric_names:[...]`）→ 精确比对。
7. `INFORMATION_SCHEMA.INSPECTION_RESULT`（带固定 `TIME_RANGE`，同时覆盖 root 与**无 `PROCESS` 权限用户**）：
   - `WHERE rule = 'version'`、`WHERE rule = 'config'`、`WHERE rule = 'config' AND item = 'log.slow-threshold'`、全量 + `SHOW WARNINGS` + `EXPLAIN`（含 `skip_inspection:true`）→ 逐行比对结果与 warning 列表（无 `PROCESS` 权限用户走内部 session 亦不报 `1142`）。

### 6.3 有 Prometheus 集群比对（Slice P3–P5，同集群轻量 Mock Prometheus）
> **执行顺序与 10s 缓存约束**：PD `pd-server.metric-storage` 优先级高于 etcd `/topology/prometheus`（`pkg/domain/infosync/info.go:1011-1018`），且 `get_prometheus_addr` 缓存结果 **10 秒**（`:975`）。因此 **§6.2 无 Prometheus 用例必须在 §6.3 写入 `/topology/prometheus` 之前跑完**（若需在同一集群回退测试无 Prometheus，清理后须等待至少 11 秒使缓存失效），并确认 playground 集群未配置 `pd-server.metric-storage`。

在 E2E 脚本内启动本地确定性 HTTP 服务模拟 Prometheus `/api/v1/query_range`（同时验证 POST 优先与 405 回退 GET，返回正常浮点值、`NaN`、多 label、`quantile` 及触发 `node-load`/`critical-error`/`threshold-check` 阈值的可控矩阵样本），向隔离 playground 的 etcd 写入 `/topology/prometheus`（`finally` 清理）：
1. 验证 Go v8.5.8 与 `tidb-rs` 双方均经 `infosync.GetPrometheusAddr()` 发现该 mock 服务；
2. 在 `TZ=Asia/Tokyo` 进程时区 + `SET time_zone = '+00:00'` 会话时区下，逐行比对：
   - `METRICS_SCHEMA.tidb_qps`（验证 `time` 列按 `time.Local` 输出）、`METRICS_SCHEMA.tidb_query_duration`（多 `quantile IN (0.95, 0.99)`）、含 `NaN` 样本表；
   - `INFORMATION_SCHEMA.METRICS_SUMMARY` 与 `METRICS_SUMMARY_BY_LABEL`（含固定 `TIME_RANGE` 及 `store_id:` 格式化）；
   - `INFORMATION_SCHEMA.INSPECTION_SUMMARY`（`WHERE rule IN ('query-summary', 'ddl')` + 固定 `TIME_RANGE`，含**无 `PROCESS` 权限用户**正常返回结果）；
   - `INFORMATION_SCHEMA.INSPECTION_RESULT`（5 条规则全覆盖，含**无 `PROCESS` 权限用户**，验证阈值命中行、规则内 `(-degree, item, actual, tp, instance)` 排序、`INSTANCE`/`STATUS_ADDRESS` 互填及 `InspectionTableCache` 复用）。

---

## 7. 决策定案（Maya 2026-12-22 确认）

1. **D1（`inspection_profile.go` 25 个 HTTP-only 函数 → 转挂 `D03.2`）**：**不标 `X`**。该文件为 Go 对外 HTTP 状态端口接口（`GET /metrics/profile`），不在 `D12.15` 内实现，于 `D12.15` 配套 tracker PR 中将这 25 个函数**重标挂入 `D03.2`（HTTP 状态端口块）**，后续移植状态端口时实现。
2. **D2（`D06.6` / `D10.11` HOLD 合规接线 → 同意）**：`D12.15` 必需的 5 张 `INFORMATION_SCHEMA` 表定义与 5 个内存表提取器按 `// glue:` 挂在 `D12.15` 下落地，不修改 `D06.6`/`D10.11` 的 tracker 记录。
3. **D3（与 `D06.5` S2 20 个只读 PD 函数的协同 → 同意，先与 Diana 对齐、谁先合谁实现）**：5 个只读 PD 方法中凡落入 Diana `D06.5` S2 20 函数清单内的部分（`infosync/region.go` 4 函数、`PDPlacementManager.GetRuleBundle`、`affinity.GetAllGroupStates`），**开工前先与 Diana 对齐进度——谁先合入谁实现，另一方直接复用**，避免重复移植；待 `D06.5` S2 合入重标后，再于 `D12.15` 收官 PR 核对并收敛其余函数（不提前改动 `D06.5` 的 `func_blocks.tsv`）。
