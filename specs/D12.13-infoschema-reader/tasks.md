# D12.13 `INFORMATION_SCHEMA` 读路径：tasks

状态截至 2026-12-17：
- 首期核心 8 表 [spec.md](spec.md)（`#1181`）对应的 `IS1`–`IS4`（`core-8-tables`，25 函数）已全部合入，净解锁 **294 条只读语句**（与既有 `STATEMENTS_SUMMARY*` 22 条合计 316 / 526）。
- 第二期静态/本地元数据/权限 18 表 [static-meta-spec.md](static-meta-spec.md)（`#1192`）对应的 `SM1`–`SM4`（`infoschema-static-meta`，20 / 20 函数）已全部合入，再净解锁 **97 条只读语句**（合计 **413 / 526 = 78.5%**）；3 个暂缓的 PD/Runaway 函数（`setDataForAttributes`、`setDataFromResourceGroups`、`setDataFromRunawayWatches`）已重分至 `cluster-storage-diag` / `runtime-local-diag`。
- **D12.13 本身保持在途**（其余内存表均可通过只读 `SELECT` 直接访问，按 Rule 15 不标 `phase-deferred`），剩余 230 个函数按 3 个具名后续切片登记在 `tidb-rs-tracker` `data/block_parts.tsv`。

**通用完成条件**：每个实现切片 PR 配对**完全同名分支**的 `tidb-rs-tracker` PR；触及函数 `converge.py` 100%；`data/stubs.tsv`、`scripts/stub_ratchet.tsv` 及全部 7 项 `scripts/check_*.py` 全通过；新增 `govec` 向量在 `arm64` 与 `amd64`（tracker CI）均 0 diff；路由器 `Fallback` / `Strict` 零 `open()` 后回退（零 `bug_blocked_after_open`）；每切片均完成本地 patched TiKV + Go TiDB v8.5.8 混合集群 Strict E2E 对照（**EXPLAIN、Plan Digest 与结果行 0 diff**），PR 正文附实测报告、`PoC replaced:`、`External contract`、Go 源码引用与 ID 定义。

| # | 任务 | 分支名（`tidb-rs` 与 `tracker` 同名） | 涉及块 | `integrationtest` 解锁 | 预计 Rust 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---|---|---:|---|---|---|---|
| **`IS1`** | 8 核心表 `D06.6` 元数据 + `D10.11` 谓词提取层：`memtables.rs` 补全 `TABLES`（含 `TIDB_TABLE_MODE`/`TIDB_AFFINITY` 共 27 列）/`COLUMNS`/`STATISTICS`/`PARTITIONS`/`KEY_COLUMN_USAGE`/`TIDB_INDEXES`/`SCHEMATA`/`REFERENTIAL_CONSTRAINTS` 列定义与 ID、`GetShardingInfo`/`PrimaryConstraint`；`gostd::regexp` 补 `quote_meta`；`memtable_predicate_extractor.rs` 补 `EQ`/`LIKE`/`ILIKE`/`REGEXP` 提取（统一用 `tidb_base::gostd::regexp` + `compile_like2_regexp`，不引入 `regex` crate）；新增 `memtable_infoschema_extractor.rs`（`InfoSchemaBaseExtractor` 含 `patternMatchable` + 8 提取器）；`build_mem_table` 放行 8 表、`builder.rs` 过渡期 `open()` 前 `D12.13` 守卫、更新 3 处未移植表测试 | `nora/d1213-is1-schema-extractors`（拆分为 IS1a `#1185` + IS1b `#1184`） | D06.6、D10.11 | 解锁 8 表 `EXPLAIN` / Plan Digest 及 `SHOW COLUMNS/INDEX/CREATE TABLE FROM information_schema.<核心 8 表>`（`SELECT` 于 `builder.rs` `open()` 前拦截） | ~1,200–1,400 | 无 | none | `govec_memtable_extractor`（106 条，arm64+amd64）0 diff；`stub_ratchet.tsv` / `stubs.tsv` 同步；Strict E2E 0 diff | **已完成**（`#1185`、`#1184` + `tracker#299`） |
| **`IS2`** | 通用 `MemTableReaderExec` + 5 张纯 `InfoSchemaV2` 核心表：抽离 `memtable_reader.rs`（保留 `STATEMENTS_SUMMARY*` 零回归），`builder.rs:510` 分派并在构建期调用 `activate_txn`，新增 `infoschema_reader.rs` 实现异步 `list_schemas_and_tables`（对齐 Go 排序点）、`adjust_columns`、权限过滤与 `SCHEMATA` / `STATISTICS` / `TIDB_INDEXES` / `KEY_COLUMN_USAGE` / `REFERENTIAL_CONSTRAINTS` | `nora/d1213-is2-reader-5tables` | D12.13 | **+100** 条只读语句（含 `KEY_COLUMN_USAGE JOIN REFERENTIAL_CONSTRAINTS`；累计 122） | ~1,300–1,600 | IS1 | none | `govec_infoschema_reader`（54 条，arm64+amd64）0 diff；`STATEMENTS_SUMMARY*` 既有测试全通过；Strict E2E 0 diff | **已完成**（`#1186` + `tracker#300`） |
| **`IS3`** | `TableRowStatsCache`（`D11.2`）+ `TABLES` & `PARTITIONS`：在 `crates/statistics` 持有进程级合并缓存并以 `open_snapshot(None)` 新鲜 TSO 直读 `mysql.stats_{meta,histograms}` 实现 `TableRowStatsCache`（含 `IsSequence` 1 行与分区表累加）；在 `infoschema_reader.rs` 实现 `TABLES`（含 `table_catalog`/`table_schema`/`table_name` 快路径、`SYSTEM VIEW`/`cached=on`、`CREATE_TIME` 时区、只读 `AUTO_INCREMENT` 0 语义）与 `PARTITIONS`（`SelectPriv`、6 种分区类型、`HasPartitionPred`）；登记 `R94`（`#1189`，`find_schemas_for_tables` 标 `L2`） | `nora/d1213-is3-tables-partitions` | D12.13、D11.2 | **+122** 条只读语句（`TABLES` 96 + `PARTITIONS` 26；累计净增 222 / 总计 244） | ~1,300–1,600 | IS2 | none | `govec_stats_table_row_cache`（45 条，arm64+amd64）0 diff；`R94` 15 表多 schema 回归测试通过；Strict E2E 0 diff | **已完成**（`#1187` + `tracker#301`） |
| **`IS4`** | `hugeMemTableRetriever` + `COLUMNS`（单次枚举复用 + 每批至少 1,024 行不拆表 + 视图异步预热展开）：在 `infoschema_reader.rs` 实现 `(dbs_idx, tbl_idx)` 增量游标、`open()` 前先查 `AllColumnPrivs` 权限再按 `(schema, table)` 顺序做 `D09.2` 表达式默认值预检与视图预展开（本地 `PreloadedViewIS` 防 SIEVE 驱逐 + 独立系统 `SessionVars` + 区分普通视图 warning 与 `blocked-by:*`）、`calc_char_oct_length`、列级权限及数据类型/默认值格式化 | `nora/d1213-is4-columns` | D12.13 | **+72** 条只读语句 *(+1 PREPARE)*（累计 **净增 294 / 总计 316**） | ~1,100–1,400 | IS3 | none | `govec_infoschema_columns`（20 条，arm64+amd64）0 diff；大表 1,050 列单批不拆表 + Strict E2E 0 diff | **已完成**（`#1188` + `tracker#302`） |

## 第二期：`infoschema-static-meta`（18 张表 + 2 辅助，`SM1`–`SM4`，已完成）

详见 [static-meta-spec.md](static-meta-spec.md)（`#1192`）。

| # | 任务 | 分支名（`tidb-rs` 与 `tracker` 同名） | 交付范围 | `integrationtest` 解锁 | 状态 |
|---|---|---|---|---:|---|
| **`SM1`** | 静态/会话表 + 内存追踪与自增辅助 | `nora/d1213-sm1-static-session` | `ENGINES`、`CHARACTER_SETS`、`COLLATIONS`、`COLLATION_CHARACTER_SET_APPLICABILITY`、`PROFILING`、`VARIABLES_INFO`、`recordMemoryConsume`、`getAutoIncrementID`；无提取器表白名单 | **+26** | **已完成**（`#1193` + `tracker#305`） |
| **`SM2`** | `KEYWORDS` 静态表与生成器 | `nora/d1213-sm2-keywords` | `KEYWORDS`（662 词 / 233 保留词）；扩展 `tools/parser-port/gen_keywords.py` + `regen.sh` | +0 | **已完成**（`#1196`） |
| **`SM3`** | 6 张元数据表 + 5 提取器 | `nora/d1213-sm3-schema-meta` | `VIEWS`、`SEQUENCES`、`TABLE_CONSTRAINTS`、`CHECK_CONSTRAINTS`、`TIDB_CHECK_CONSTRAINTS`、`PLACEMENT_POLICIES` + 5 个提取器 + `gen_keywords.py` 662 条断言 | **+44** | **已完成**（`#1199` + `tracker#306`） |
| **`SM4`** | 4 张权限表 + `USER_ATTRIBUTES` | `nora/d1213-sm4-privileges` | `USER_PRIVILEGES`、`SCHEMA_PRIVILEGES`、`TABLE_PRIVILEGES`、`COLUMN_PRIVILEGES`、`USER_ATTRIBUTES`（`UserAttrFilter` + `TableInfo` 驱动新鲜 TSO KV 扫描） | **+27** | **已完成**（`#1200` + `tracker#307`） |

## D12.13 块内函数与剩余切片（共 286 个函数，D12.13 保持在途）

| 切片（`block_parts.tsv`） | 状态 | 优先级 | 函数数 | 范围 |
|---|---|---|---:|---|
| `core-8-tables` | `done` | — | 25 | `builder.go::executorBuilder.buildMemTable` (1)、`memtable_reader.go::MemTableReaderExec.{Open,Next}` (2)、`infoschema_reader.go` 核心 8 表读路径 (22) |
| `stmtsummary-v1` | `done` | — | 11 | `stmtsummary.go` v1 内存读路径（D14.2 + IS2） |
| `infoschema-static-meta` | `done` | — | 20 | `infoschema_reader.go` 纯本地元数据/静态/权限表（`SM1`–`SM4` 20/20 收敛）：`ENGINES`、`CHARACTER_SETS`、`COLLATIONS`、`COLLATION_CHARACTER_SET_APPLICABILITY`、`PROFILING`、`VARIABLES_INFO`、`KEYWORDS`、`VIEWS`、`SEQUENCES`、`TABLE_CONSTRAINTS`、`CHECK_CONSTRAINTS`、`TIDB_CHECK_CONSTRAINTS`、`PLACEMENT_POLICIES`、`USER_PRIVILEGES`、`SCHEMA_PRIVILEGES`、`TABLE_PRIVILEGES`、`COLUMN_PRIVILEGES`、`USER_ATTRIBUTES`、`getAutoIncrementID`、`recordMemoryConsume` |
| `runtime-local-diag` | `planned` | 待排 | 39 | `infoschema_reader.go` (23) + `stmtsummary.go` v2/文件版 (15) + `tikv_driver.go::GetLockWaits` (1)：`PROCESSLIST`/`CLUSTER_PROCESSLIST`、`TIDB_TRX`、`DATA_LOCK_WAITS`、`DEADLOCKS`、`TRX_SUMMARY`、`MEMORY_USAGE*`、`CLIENT_ERRORS_SUMMARY`、`ANALYZE_STATUS`、`DDL_JOBS`、`INDEX_USAGE*`、`RUNAWAY_WATCHES`、`stmtSummaryRetrieverV2` |
| `cluster-storage-diag` | `planned` | 待排 | 76 | `infoschema_reader.go` (22) + `memtable_reader.go` (30) + `pkg/store/helper/helper.go` (24)：`TIKV_STORE_STATUS`、`TIKV_REGION_STATUS/PEERS`、`TIDB_HOT_REGIONS*`、`TABLE_STORAGE_STATS`、`CLUSTER_{INFO,CONFIG,LOG,HARDWARE,SYSTEMINFO,LOAD}`、`TIFLASH_{REPLICA,TABLES,SEGMENTS}`、`METRIC_TABLES`、`ATTRIBUTES`、`RESOURCE_GROUPS`（PD/集群 RPC；后续 spec 需为 `ATTRIBUTES`/`RESOURCE_GROUPS` 选定 L2 数据源或 ruling） |
| `inspection-metrics-slowlog` | `planned` | 待排 | 115 | `inspection_{common,profile,result,summary}.go` (67) + `metrics_reader.go` (7) + `slow_query.go` (41)：`INSPECTION_*`、`METRICS_SUMMARY`、`SLOW_QUERY` |

---

## 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)。
