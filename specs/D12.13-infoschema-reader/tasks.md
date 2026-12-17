# D12.13 `INFORMATION_SCHEMA` 读路径（核心 8 表首期）：tasks

状态截至 2026-12-17：首期核心 8 表 [spec.md](spec.md)（`#1181`）对应的 `IS1`–`IS4` 四个实现切片已全部合入，累计净解锁 **294 条新增只读语句**（`IS2` +100、`IS3` +122、`IS4` +72；与既有 `STATEMENTS_SUMMARY*` 22 条合计 **316 / 526**）。**D12.13 本身保持在途**（其余内存表均可通过只读 `SELECT` 直接访问，按 Rule 15 不标 `phase-deferred`），剩余 250 个函数已拆为 4 个具名后续切片登记在 `tidb-rs-tracker` `data/block_parts.tsv`。

**通用完成条件**：每个实现切片 PR 配对**完全同名分支**的 `tidb-rs-tracker` PR；触及函数 `converge.py` 100%；`data/stubs.tsv`、`scripts/stub_ratchet.tsv` 及全部 7 项 `scripts/check_*.py` 全通过；新增 `govec` 向量在 `arm64` 与 `amd64`（tracker CI）均 0 diff；路由器 `Fallback` / `Strict` 零 `open()` 后回退（零 `bug_blocked_after_open`）；每切片均完成本地 patched TiKV + Go TiDB v8.5.8 混合集群 Strict E2E 对照（**EXPLAIN、Plan Digest 与结果行 0 diff**），PR 正文附实测报告、`PoC replaced:`、`External contract`、Go 源码引用与 ID 定义。

| # | 任务 | 分支名（`tidb-rs` 与 `tracker` 同名） | 涉及块 | `integrationtest` 解锁 | 预计 Rust 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---|---|---:|---|---|---|---|
| **`IS1`** | 8 核心表 `D06.6` 元数据 + `D10.11` 谓词提取层：`memtables.rs` 补全 `TABLES`（含 `TIDB_TABLE_MODE`/`TIDB_AFFINITY` 共 27 列）/`COLUMNS`/`STATISTICS`/`PARTITIONS`/`KEY_COLUMN_USAGE`/`TIDB_INDEXES`/`SCHEMATA`/`REFERENTIAL_CONSTRAINTS` 列定义与 ID、`GetShardingInfo`/`PrimaryConstraint`；`gostd::regexp` 补 `quote_meta`；`memtable_predicate_extractor.rs` 补 `EQ`/`LIKE`/`ILIKE`/`REGEXP` 提取（统一用 `tidb_base::gostd::regexp` + `compile_like2_regexp`，不引入 `regex` crate）；新增 `memtable_infoschema_extractor.rs`（`InfoSchemaBaseExtractor` 含 `patternMatchable` + 8 提取器）；`build_mem_table` 放行 8 表、`builder.rs` 过渡期 `open()` 前 `D12.13` 守卫、更新 3 处未移植表测试 | `nora/d1213-is1-schema-extractors`（拆分为 IS1a `#1185` + IS1b `#1184`） | D06.6、D10.11 | 解锁 8 表 `EXPLAIN` / Plan Digest 及 `SHOW COLUMNS/INDEX/CREATE TABLE FROM information_schema.<核心 8 表>`（`SELECT` 于 `builder.rs` `open()` 前拦截） | ~1,200–1,400 | 无 | none | `govec_memtable_extractor`（106 条，arm64+amd64）0 diff；`stub_ratchet.tsv` / `stubs.tsv` 同步；Strict E2E 0 diff | **已完成**（`#1185`、`#1184` + `tracker#299`） |
| **`IS2`** | 通用 `MemTableReaderExec` + 5 张纯 `InfoSchemaV2` 核心表：抽离 `memtable_reader.rs`（保留 `STATEMENTS_SUMMARY*` 零回归），`builder.rs:510` 分派并在构建期调用 `activate_txn`，新增 `infoschema_reader.rs` 实现异步 `list_schemas_and_tables`（对齐 Go 排序点）、`adjust_columns`、权限过滤与 `SCHEMATA` / `STATISTICS` / `TIDB_INDEXES` / `KEY_COLUMN_USAGE` / `REFERENTIAL_CONSTRAINTS` | `nora/d1213-is2-reader-5tables` | D12.13 | **+100** 条只读语句（含 `KEY_COLUMN_USAGE JOIN REFERENTIAL_CONSTRAINTS`；累计 122） | ~1,300–1,600 | IS1 | none | `govec_infoschema_reader`（54 条，arm64+amd64）0 diff；`STATEMENTS_SUMMARY*` 既有测试全通过；Strict E2E 0 diff | **已完成**（`#1186` + `tracker#300`） |
| **`IS3`** | `TableRowStatsCache`（`D11.2`）+ `TABLES` & `PARTITIONS`：在 `crates/statistics` 持有进程级合并缓存并以 `open_snapshot(None)` 新鲜 TSO 直读 `mysql.stats_{meta,histograms}` 实现 `TableRowStatsCache`（含 `IsSequence` 1 行与分区表累加）；在 `infoschema_reader.rs` 实现 `TABLES`（含 `table_catalog`/`table_schema`/`table_name` 快路径、`SYSTEM VIEW`/`cached=on`、`CREATE_TIME` 时区、只读 `AUTO_INCREMENT` 0 语义）与 `PARTITIONS`（`SelectPriv`、6 种分区类型、`HasPartitionPred`）；登记 `R94`（`#1189`，`find_schemas_for_tables` 标 `L2`） | `nora/d1213-is3-tables-partitions` | D12.13、D11.2 | **+122** 条只读语句（`TABLES` 96 + `PARTITIONS` 26；累计净增 222 / 总计 244） | ~1,300–1,600 | IS2 | none | `govec_stats_table_row_cache`（45 条，arm64+amd64）0 diff；`R94` 15 表多 schema 回归测试通过；Strict E2E 0 diff | **已完成**（`#1187` + `tracker#301`） |
| **`IS4`** | `hugeMemTableRetriever` + `COLUMNS`（单次枚举复用 + 每批至少 1,024 行不拆表 + 视图异步预热展开）：在 `infoschema_reader.rs` 实现 `(dbs_idx, tbl_idx)` 增量游标、`open()` 前先查 `AllColumnPrivs` 权限再按 `(schema, table)` 顺序做 `D09.2` 表达式默认值预检与视图预展开（本地 `PreloadedViewIS` 防 SIEVE 驱逐 + 独立系统 `SessionVars` + 区分普通视图 warning 与 `blocked-by:*`）、`calc_char_oct_length`、列级权限及数据类型/默认值格式化 | `nora/d1213-is4-columns` | D12.13 | **+72** 条只读语句 *(+1 PREPARE)*（累计 **净增 294 / 总计 316**） | ~1,100–1,400 | IS3 | none | `govec_infoschema_columns`（20 条，arm64+amd64）0 diff；大表 1,050 列单批不拆表 + Strict E2E 0 diff | **已完成**（`#1188` + `tracker#302`） |

## D12.13 块内函数与剩余切片（共 286 个函数，D12.13 保持在途）

| 切片（`block_parts.tsv`） | 状态 | 优先级 | 函数数 | 范围 |
|---|---|---|---:|---|
| `core-8-tables` | `done` | — | 25 | `builder.go::executorBuilder.buildMemTable` (1)、`memtable_reader.go::MemTableReaderExec.{Open,Next}` (2)、`infoschema_reader.go` 核心 8 表读路径 (22) |
| `stmtsummary-v1` | `done` | — | 11 | `stmtsummary.go` v1 内存读路径（D14.2 + IS2） |
| `infoschema-static-meta` | `planned` | **1（优先排期）** | 23 | `infoschema_reader.go` 纯本地元数据与静态表：`VIEWS`、`SEQUENCES`、`TABLE_CONSTRAINTS`、`*CHECK_CONSTRAINTS`、`CHARACTER_SETS`、`COLLATIONS`、`COLLATION_CHARACTER_SET_APPLICABILITY`、`ENGINES`、`KEYWORDS`、`*_PRIVILEGES`、`USER_ATTRIBUTES`、`VARIABLES_INFO`、`PLACEMENT_POLICIES`、`RESOURCE_GROUPS`、`RUNAWAY_WATCHES`、`ATTRIBUTES`、`PROFILING`、`getAutoIncrementID`、`recordMemoryConsume` |
| `runtime-local-diag` | `planned` | 待排 | 38 | `infoschema_reader.go` (22) + `stmtsummary.go` v2/文件版 (15) + `tikv_driver.go::GetLockWaits` (1)：`PROCESSLIST`/`CLUSTER_PROCESSLIST`、`TIDB_TRX`、`DATA_LOCK_WAITS`、`DEADLOCKS`、`TRX_SUMMARY`、`MEMORY_USAGE*`、`CLIENT_ERRORS_SUMMARY`、`ANALYZE_STATUS`、`DDL_JOBS`、`INDEX_USAGE*`、`stmtSummaryRetrieverV2` |
| `cluster-storage-diag` | `planned` | 待排 | 74 | `infoschema_reader.go` (20) + `memtable_reader.go` (30) + `pkg/store/helper/helper.go` (24)：`TIKV_STORE_STATUS`、`TIKV_REGION_STATUS/PEERS`、`TIDB_HOT_REGIONS*`、`TABLE_STORAGE_STATS`、`CLUSTER_{INFO,CONFIG,LOG,HARDWARE,SYSTEMINFO,LOAD}`、`TIFLASH_{REPLICA,TABLES,SEGMENTS}`、`METRIC_TABLES` |
| `inspection-metrics-slowlog` | `planned` | 待排 | 115 | `inspection_{common,profile,result,summary}.go` (67) + `metrics_reader.go` (7) + `slow_query.go` (41)：`INSPECTION_*`、`METRICS_SUMMARY`、`SLOW_QUERY` |

---

## 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)。
