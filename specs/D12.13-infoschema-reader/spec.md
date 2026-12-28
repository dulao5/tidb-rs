# D12.13 `INFORMATION_SCHEMA` 读路径（核心 8 表首期）：spec

状态：首期核心 8 表设计（待评审，reviewer: Lucky）。覆盖 `D12.13`（`pkg/executor/infoschema_reader.go`、`memtable_reader.go`、`builder.go:buildMemTable`）及其紧密耦合的前置切片 `D06.6`（`pkg/infoschema/tables.go` 元数据定义）、`D10.11`（`pkg/planner/core/memtable_infoschema_extractor.go`、`memtable_predicate_extractor.go`、`logical_plan_builder.go:buildMemTable`）与 `D11.2`（`TableRowStatsCache` 只读快照加载）。

---

## 1. 目标与核心 8 表选型

### 1.1 目标

在 `tidb-rs` 严格模式（`--new-stack strict`）下，端到端打通 `INFORMATION_SCHEMA` 读路径（元数据注册 → `LogicalMemTable` 与谓词提取 → `PhysicalMemTable` / `EXPLAIN` / Plan Digest → 通用 `MemTableReaderExec` 执行与权限过滤），首批交付 **8 张核心表**，使其 **EXPLAIN 文本、Plan Digest、列类型、权限过滤及结果行**与 Go TiDB v8.5.8 完全一致。

### 1.2 核心 8 表与 `integrationtest` 语句解锁统计

对 Go TiDB v8.5.8 `tests/integrationtest/t/` 全部 **246 个 `.test` 文件**按会话 `USE` 数据库状态与注释去重扫描，共检出 **526 条** `INFORMATION_SCHEMA` 只读语句（`SELECT` / `EXPLAIN` / `DESC` / `TABLE` / `WITH`；另含 1 条 `PREPARE ... FROM 'SELECT ... COLUMNS'`）。已移植的 `STATEMENTS_SUMMARY`（含 `_HISTORY` / `_EVICTED`，`D14.2`）已覆盖 **22 条**。

首批 **8 张核心表**按解锁收益、数据依赖与零自举风险排序如下：

| 序号 | 表名 | 所属语句数（总 / SELECT / EXPLAIN） | 覆盖测试文件数 | 净新增解锁 | 主数据源 | 权限检查（Go v8.5.8） |
|---:|---|---:|---:|---:|---|---|
| 1 | **`TABLES`** | **96**（83 / 13） | 14 | +96 | `InfoSchemaV2` + `TableRowStatsCache`（KV 直读 `mysql.stats_{meta,histograms}`）+ `SessionVars.time_zone` | 每表 `AllPrivMask` |
| 2 | **`COLUMNS`** | **72** *(+1 PREPARE)*（68 / 4） | 13 | +72 | `InfoSchemaV2` + `FieldType` / `ColDesc` / `GetColDefaultValue` + `PlanBuilder::build_data_source_from_view`（视图展开） | 每表按 `AllColumnPrivs` (`SELECT,INSERT,UPDATE,REFERENCES`) 累加 |
| 3 | **`STATISTICS`** | **37**（28 / 9） | 5 | +37 | 纯 `InfoSchemaV2`（`pk_is_handle`、`columns`、`indices`、隐藏表达式列） | 每表 `AllPrivMask` |
| 4 | **`PARTITIONS`** | **26**（25 / 1） | 6 | +26 | `InfoSchemaV2`（`TableInfo.partition`）+ `TableRowStatsCache`（按物理分区 ID / 表 ID） | **每表 `SelectPriv`**（`infoschema_reader.go:1290`） |
| 5 | **`KEY_COLUMN_USAGE`** | **20**（16 / 4） | 6 | +18 *(2 条联查 #8)* | 纯 `InfoSchemaV2`（`pk_is_handle`、`Primary`/`Unique` 索引、`foreign_keys`） | 每表 `AllPrivMask` |
| 6 | **`TIDB_INDEXES`** | **18**（18 / 0） | 5 | +18 | 纯 `InfoSchemaV2`（`pk_is_handle`、`is_common_handle`、`indices`、`invisible`/`global`/`condition_expr_string`） | 每表 `AllPrivMask` |
| 7 | **`SCHEMATA`** | **16**（14 / 2） | 3 | +16 | 纯 `InfoSchemaV2`（`all_schema_names`、`schema_by_name`、`placement_policy_ref`） | 每库 `AllPrivMask` |
| 8 | **`REFERENTIAL_CONSTRAINTS`** | **11**（9 / 2） | 5 | +11 | 纯 `InfoSchemaV2`（`table.is_base_table()`、`foreign_keys`、`ReferOptionType`） | 每表 `AllPrivMask` |

- **合计解锁**：8 张核心表合计净新增 **294 条只读语句**（`IS2` 5 表净增 **100 条** = `16+37+18+18+11`，`IS3` 2 表净增 **122 条** = `96+26`，`IS4` `COLUMNS` 净增 **72 条**；注：按 `IS2 -> IS3 -> IS4` 实际交付顺序为 `22 -> 122 -> 244 -> 316`，其中 `TABLES`/`COLUMNS`/`PARTITIONS` 与 `IS2` 5 表之间无跨表联查重叠，故 `100 + 122 + 72 = 294`，合并既有 22 条共 **316 / 526 = 60.1%**），同时为后续 `D12.12` 的 `SHOW TABLE STATUS`（3 条）打通底层 `TABLES` 能力。
- **第 8 席选型依据（为何选 `REFERENTIAL_CONSTRAINTS` 而暂缓以下 4 张高排名表）**：
  1. `TIDB_INDEX_USAGE`（16 条）：依赖 `StmtIndexUsageCollector`，`crates/executor/src/internal/exec/indexusage.rs` 已标记为永久 `X`（不移植）。
  2. `INSPECTION_SUMMARY`（12 条，全为 `EXPLAIN`）：依赖集群诊断规则框架（`inspection_*.go`，1,916 Go 行）与 Prometheus 指标拉取，投入产出比低。
  3. `DDL_JOBS`（11 条）：需单独执行器 `DDLJobsReaderExec` + `pkg/executor/show_ddl_jobs.go`（312 行，属 `D12.12`）与 `SysSession` 查询 `mysql.tidb_ddl_history`。
  4. `VARIABLES_INFO`（12 条）：依赖 `GlobalSystemVariableInitialValue`（`pkg/sessionctx/variable/sysvar.go:3735`），含 `config.Store == "tikv"` 与 `intest.InTest` 特判（如 `tidb_mem_oom_action` / `tidb_enable_auto_analyze`），留作第二批处理；而 `REFERENTIAL_CONSTRAINTS` 仅 53 行 Go 代码、纯复用 `InfoSchemaV2` 基础设施，且直接解开 `executor/explainfor.test` 与 `expression/issues.test` 中 2 条 `KEY_COLUMN_USAGE JOIN REFERENTIAL_CONSTRAINTS` 联表查询。

---

## 2. 跨模块架构与 Crate 边界

### 2.1 现有基础设施复用

以下组件已在 `tidb-rs` 落地，本块直接复用：

- **`crates/infoschema/src/memtables.rs`**：已有 `build_column_info`、`build_table_meta`、`create_info_schema_table`、`ALL_GO_INFORMATION_SCHEMA_TABLES`（全部 **93** 张表名，现有 **12** 张已定义：9 张基础表 + `cluster.rs:92-113` 3 张集群变体；本次新增 8 张后为 **20** 张，剩余 **73** 张未移植）与 `is_unported_information_schema_table`；新增表补入 `TABLE_NAME_TO_COLUMNS` 与 `TABLE_ID_MAP` 后，`infoschema::init()` 自动注册并解除 `preprocess.rs:909`（`D06.6`）和 `poc/session/src/router/precheck.rs:282` 的拦截。
- **`crates/infoschema/src/infoschema_v2.rs` & `util/misc.rs`**：已具备 `all_schema_names`、`schema_by_name`、`schema_by_id`、`schema_table_infos`（异步）、`table_by_name`（异步）、`table_by_id`（异步）、`table_is_cached`、`iterate_all_table_items`（对应 Go `infoschema_v2.go:980-1001`）、`is_system_view`（`util/misc.rs:102`）。
- **`crates/planner/`**：`crates/planner/src/logicalop/logical_mem_table.rs:109-125`（已含 `"TABLES"` 列裁剪白名单）、`PhysicalMemTable`、`EXPLAIN` / `AccessObject`（`table:<NAME>`） / Plan Digest / Plan Cache 不可缓存标记、以及 `ExtractHelper::extract_col`（`memtable_predicate_extractor.rs:342`）均已就位。
- **`crates/statistics/src/handle/storage_read.rs` & `crates/domain/src/stats_kv.rs`**：`DomainStatsStorageReader` 已实现无 SQL 直读 TiKV 快照的 `read_stats_meta_all` / `read_stats_meta_by_table_id` / `read_stats_histograms` / `read_stats_histograms_by_table_id`。
- **`crates/privilege/src/cache.rs` & `crates/base/src/mysql/privs_gen.rs`**：已有 `priv_to_string`、`AllColumnPrivs`、`Priv2Str`。
- **`layers.toml` 依赖核实**：`tidb-executor`（rank 14）已依赖 `tidb-planner`（rank 13）、`tidb-infoschema`（rank 9）与 `tidb-statistics`（rank 10），`PlanBuilder::new_plan_builder(&[&PlanBuilderOptNoExecution])` 与 `build_data_source_from_view` 均为 `pub` 且可直接从 `tidb-executor` 调用；`tidb-planner` 已依赖 `tidb-base`，谓词模式提取直接使用已移植的 Go regexp 引擎 **`tidb_base::gostd::regexp`**（`#1137`，在 `IS1` 中补 `quote_meta`），**不引入 `regex` crate 依赖**。

### 2.2 关键架构约束（同步/异步与路由器 `open()` 前守卫）

1. **`tidb-planner` 保持 100% 同步（不引入异步 TiKV 调用）**：
   - Go 中 `InfoSchemaBaseExtractor.ListSchemasAndTables` / `ListTables` 位于 `pkg/planner/core/memtable_infoschema_extractor.go`，但仅在执行期（`infoschema_reader.go`）调用 `is.SchemaTableInfos(ctx, ...)`。
   - Rust 将**纯规划期谓词提取与 `ExplainInfo` 格式化**放在 `crates/planner/src/core/memtable_infoschema_extractor.rs`（同步、无 I/O）；将**执行期异步枚举表/列**（`list_schemas_and_tables`、`list_tables`、`list_columns`，含 `findTablesByID`/`findTableAndSchemaByName` 跳过 `TempTableLocal`）放在 `crates/executor/src/infoschema_reader.rs` 中以 `async fn` 实现，读取提取器产出的 `ColPredicates`、`LikePatterns`、`ColsRegexp` 与 `SkipRequest`。
2. **惰性事务激活与上下文捕获在 `build_mem_table`（`open()` 之前）完成**：
   - `Executor::open(&mut self, _ctx: &ExecCtx)` 不持有 `&mut dyn SessionContext`（`ExecCtx` 仅含 `stmt_ctx` 等只读/原子字段）。
   - 因此必须在 `ExecutorBuilder::build_mem_table`（异步、持有 `sctx: &mut dyn SessionContext`，与 `MasterStatus`/`BinlogStatus` 在 `builder.rs:1545-1550` 同模式）完成：
     1. 若存在有效惰性事务，调用 `sctx.activate_txn().await?`（对齐 Go `memtable_reader.go:97-110`）；
     2. 捕获快照 `InfoSchemaRef`（`sctx.get_txn_info_schema().or_else(|| sctx.get_domain_info_schema())`）、`PrivilegeManager`、`StatsHandle`（`Option<Arc<Handle>>`）、`time_zone`、`active_roles`、`user` 等执行所需上下文。
3. **`COLUMNS` 视图展开与 `D09.2` 表达式默认值严禁破坏路由器 `open()` 前守卫（零 `bug_blocked_after_open`）**：
   - **禁止 Tokio 线程 `block_on` 与 SIEVE 驱逐误报 `D06.3`**：`InfoSchemaV2::schema_table_infos`（`infoschema_v2.rs:1827`）直查 `m.list_tables` 而不填充 SIEVE 常驻缓存，若直接对 `InfoSchemaV2` 调用同步 `InfoSchemaLookup::table_by_name` 会因缓存未命中触发 `blocked("D06.3", ...)`。Rust 在展开视图前，先解析视图 AST 递归收集所有引用的 `(db, table)`，通过 `InfoSchemaV2::table_by_name(ctx, ...).await` 异步预加载进一个**本次展开专用的本地 `InfoSchemaLookup` 包装器**（命中本地 map，未命中回退 `InfoSchemaV2`），再同步调用 `PlanBuilder::build_data_source_from_view`。
   - **对齐 Go `runWithSystemSession`（`infoschema_reader.go:1130-1136`）**：视图展开必须使用**全新 `SessionVars`（`in_explain_stmt = false`，`current_db = ""`）且 `privilege_manager = None`**；不可传入调用者的 `privilege_manager` 或 `in_explain_stmt`，否则仅持 `INSERT`/`UPDATE`/`REFERENCES`/`SHOW VIEW` 权限的用户（如 `privilege/privileges.test:497-511`）或 `EXPLAIN` 语句会误报 `ErrViewNoExplain` / 权限拒绝而丢失视图列。
   - **系统会话的可选属性**：展开上下文另外提供“全部通过”的权限检查器（Go 的系统会话没有 privilege manager），以及描述节点而非会话的 InfoSchema、KV store、DDL owner、advisory lock 属性。缺少权限检查器时，`TIDB_DECODE_SQL_DIGESTS()` 在构造时就失败，`DESC mysql.tidb_mdl_view` 报 1356，`COLUMNS` 也少这张视图的 7 行。
   - **已知差异（仅 `DESC` / `SHOW COLUMNS` 的 `Null` 列，视图直接返回下列函数时）**：① `USER()`、`DATABASE()`：Go 取决于从会话池（`show.go:2647`）拿到哪个会话，同一条语句时而 `YES` 时而 `NO`；tidb-rs 固定为 `YES`。② `GET_LOCK()`、`IS_FREE_LOCK()`、`IS_USED_LOCK()`：Go 在展开视图时真的执行该函数并折叠为常量（`constant_fold.go` 的 `foldConstant`），得到 `NO`；tidb-rs 不支持这些函数，为 `YES`。③ 参数全为常量的 `TIDB_DECODE_SQL_DIGESTS()`：Go 执行内部 SQL 后折叠，得到 `NO`；tidb-rs 展开视图时不执行内部 SQL，为 `YES`。④ `AES_ENCRYPT()` / `AES_DECRYPT()`：Go 报 1356（Go 自身的问题，见 #1708），`INFORMATION_SCHEMA.COLUMNS` 也没有这个视图的列；tidb-rs 返回正确的列（负责人 2026-12-28 选 A，裁定 R123）。
   - **严禁在 `open()` 之后返回 `blocked-by:*`（单次枚举 + 先权限过滤再展开）**：
     - **单次枚举复用**：在 `ExecutorBuilder::build_mem_table`（`open()` 之前）基于捕获的同一份 `InfoSchemaRef` 按谓词提取结果**一次性枚举**候选 `(schema, tables)` 列表（按 Go `ListSchemas` / `listTablesForEachSchema` 顺序），将其直接交给 `HugeMemTableRetriever` 在执行期复用，**执行期不再重新枚举**；避免 `build_mem_table` 与 `next()` 之间并发 DDL 新增未预检表导致 `blocked-by:D09.2` 逃逸到 `open()` 之后。
     - **严格先查表级 `AllColumnPrivs` 权限再做 `D09.2` 预检与视图展开（按 Go 行序输出 warning）**：按 Go `setDataForColumnsWithOneTable`（`infoschema_reader.go:1098-1112`）→ `dataForColumnsInTable`（`L1123`）语义，对每张候选表先按 `(schema 顺序, table 顺序)` 校验 `AllColumnPrivs`；无权限的表直接跳过，**绝不**对其触发 `D09.2` 报错或视图展开（否则无权限用户会多出失效视图 warning 或对不可见表误报 `1235`）。
     - 对通过权限校验的候选表在 `open()` 之前完成两项预检（按 `(schema 顺序, table 顺序)`）：
       1. 若含 `TypeTimestamp` 且 `col.default_is_expr && col.get_default_value() != "CURRENT_TIMESTAMP" && column_default != ZeroDatetimeStr`（会命中 `crates/infoschema/src/table/column.rs:617` 的 `blocked("D09.2", ...)`），在 `open()` 前返回 `Err(blocked("D09.2", ...))`（属临时边界，与 `show.rs:265-308` / `builder.rs:1535` 预检模式一致；绝不拖到 `next()` 内触发 `bug_blocked_after_open`，亦不静默吞错产生与 Go 的结果分歧）。
       2. 对通过权限校验的候选视图，按相同 `(schema 顺序, table 顺序)` 在 `open()` 前完成 AST 预热与 `build_data_source_from_view` 预展开：若是**普通视图错误**（如基表已删、列不存在），记录到预展开结果并按 Go 行序追加 warning、在执行期跳过该视图；若是 **`blocked-by:*` 未移植 SQL 错误**，则在 `open()` 前透传该 `blocked-by:*` 错误（让 `Fallback` 干净回退、`Strict` 返回 `1235`，绝不将未移植 SQL 误当成普通视图 warning 静默丢行）。
4. **无内部 SQL 自举的 `TableRowStatsCache`（`D11.2`）**：
   - 复用既有 `DomainStatsStorageReader`（`crates/domain/src/stats_kv.rs:78-91, 1365-1456`）直读 TiKV，在 `crates/statistics/src/handle/mod.rs` 暴露只读访问接口并在 `crates/statistics/src/handle/cache/stats_table_row_cache.rs` 实现 `TableRowStatsCache`。
   - **新鲜 TSO（`fresh_ts`）而非语句 `read_ts`**：Go `UpdateByID`（`stats_table_row_cache.go:69-82`）通过内部 SQL 在独立内部事务中读取 `mysql.stats_meta` / `mysql.stats_histograms`，因此使用**最新 TSO** 而非当前用户语句的 `read_ts`（对在 `ANALYZE` 之前开启的显式事务及 `tidb_snapshot` 查询有可观测语义差异）；Rust 侧调用 `open_snapshot(None)` 获取最新 TSO 快照，绝不复用语句 `read_ts`。
   - **进程级合并缓存（merge-only）**：`TableRowStatsCache` 由统计 `Handle` 持有，全进程共享一份实例（不按查询重建）；`update_by_id` 按 Go `maps.Copy(c.tableRows, ...)` / `maps.Copy(c.colLength, ...)` 做只增不删的合并更新，因此 `stats_meta` 行消失的表保留上次缓存值（Go v8.5.8 中 `tableStatsCacheExpiry` 仅声明未使用，故无 TTL 逻辑）。
   - 处理 3 处现有接口细节：(1) `StatsMetaRow.count` 为 `i64`（`storage_read.rs:57`），转换为 `u64` 时按非负饱和处理对齐 Go `uint64`；(2) 按表 ID 集合（或空集合全表）批量读取 `stats_meta` 与 `stats_histograms`（过滤 `is_index == 0`）；(3) 单测/mock 会话下 `stats_handle` 为 `None` 时安全退化为 0 统计值。
5. **通用 `MemTableReaderExec` 改造与 `IS1` 过渡期边界**：
   - 将 `crates/executor/src/stmtsummary.rs` 中的 `MemTableReaderExec` 抽离至 `crates/executor/src/memtable_reader.rs`，`Retriever` 扩展为 `Dummy | StmtSummary(...) | MemTable(MemTableRetriever) | HugeMemTable(HugeMemTableRetriever)`，`STATEMENTS_SUMMARY*` 路径零回归。
   - 在 `IS1` 合入后、`IS2`–`IS4` 完成前的过渡期内：8 张核心表的 `EXPLAIN` 由 `build_explain`（`builder.rs:1704`，`!v.analyze` 不调子算子 `build()`）正常通过，而 `SELECT` / `EXPLAIN ANALYZE` 在 `ExecutorBuilder::build`（`builder.rs:510` -> `stmtsummary.rs:294`）于 `open()` 前返回 `blocked("D12.13", ...)`，确保 `Fallback`/`Strict` 零 `open()` 后回退。其余 **73** 张未移植表继续在 `preprocess.rs:909`（`D06.6`）或 `logical_plan_builder.rs:8168`（`D10.11`）拦截。

---

## 3. 详细设计与 Go v8.5.8 逐项对齐

### 3.1 元数据层（`D06.6`，`crates/infoschema`）

- 在 `crates/infoschema/src/memtables.rs` 补全 8 张核心表的列定义与 `TABLE_ID_MAP`（逐列对齐 `pkg/infoschema/tables.go` 字段名、类型、长度、flag 与默认值）：
  - `SCHEMATA`（6 列，`tables.go:433-440`）
  - `TABLES`（27 列，`tables.go:442-470`：`TABLE_CATALOG`, `TABLE_SCHEMA`, `TABLE_NAME`, `TABLE_TYPE`, `ENGINE`, `VERSION`, `ROW_FORMAT`, `TABLE_ROWS`, `AVG_ROW_LENGTH`, `DATA_LENGTH`, `MAX_DATA_LENGTH`, `INDEX_LENGTH`, `DATA_FREE`, `AUTO_INCREMENT`, `CREATE_TIME`, `UPDATE_TIME`, `CHECK_TIME`, `TABLE_COLLATION`, `CHECKSUM`, `CREATE_OPTIONS`, `TABLE_COMMENT`, `TIDB_TABLE_ID`, `TIDB_ROW_ID_SHARDING_INFO`, `TIDB_PK_TYPE`, `TIDB_PLACEMENT_POLICY_NAME`, **`TIDB_TABLE_MODE`**, **`TIDB_AFFINITY`**）
  - `COLUMNS`（21 列，`tables.go:473-495`）
  - `STATISTICS`（18 列，`tables.go:504-523`）
  - `KEY_COLUMN_USAGE`（12 列，`tables.go:563-576`）
  - `REFERENTIAL_CONSTRAINTS`（11 列，`tables.go:579-591`）
  - `PARTITIONS`（28 列，`tables.go:615-644`）
  - `TIDB_INDEXES`（14 列，`tables.go:875-890`，第 14 列名为 `PREDICATE`，已于 Go v8.5.8 实测核对）
- 移植 `GetShardingInfo`（`tables.go:1764`）与 `PrimaryConstraint = "PRIMARY"`（`tables.go:1787`）。
- **`IS1` 需同步更新的既有单测**：注册这 8 张表后，`is_unported_information_schema_table` 对其返回 `false`，须同步把以下 3 处单测中的未移植表样例切换为仍未移植的表（如 `views` / `sequences`）：
  - `crates/infoschema/src/memtables.rs:1259-1263, 1297-1299`
  - `crates/planner/tests/unported_infoschema_939.rs:241-303`
  - `crates/poc/session/src/router/tests.rs:5948-5963, 6001-6004, 6079-6092, 8117`

### 3.2 规划器谓词提取层（`D10.11`，`crates/planner`）

- **`crates/planner/src/core/memtable_predicate_extractor.rs`**：
  - 补齐 `extract_like_pattern_col`、`extract_or_like_pattern`、`extract_like_pattern`（Go `memtable_predicate_extractor.go:360-474`）：提取 **`EQ`、`Like`、`Ilike`、`Regexp`、`RegexpLike`**（`OR` 中将 `EQ` 转为 `^<gostd::regexp::quote_meta>$`），复用既有 **`tidb_types::stringutil::compile_like2_regexp`**（`crates/types/src/stringutil.rs:279`），并统一使用 **`tidb_base::gostd::regexp::Regexp::compile`** 编译大小写不敏感正则 `(?i)`（**严禁使用 Rust `regex` crate**）：Go `regexp.Compile("(?i)" + pattern)`（`memtable_infoschema_extractor.go:224-235`）一旦编译成功即将谓词从 `remained` 移除，直接决定结果行与 `EXPLAIN` 中的 `*_pattern:[...]`；Go `regexp` 的 `\w`/`\d`/`\s`/`\b` 仅匹配 ASCII 且接受语法（如 `\Q...\E`、`\z`、Unicode 类名）与 Rust `regex` 不同，使用 `gostd::regexp` 可确保编译成败（是否下推）与匹配结果行与 Go v8.5.8 完全一致。
- **`crates/planner/src/core/memtable_infoschema_extractor.rs`**（新文件）：
  - 移植 `InfoSchemaBaseExtractor`（`Extract`、`ExplainInfo`、`HasTableNamePred`、`HasSchemaPred`、`HasTableIDPred` 等）：
    - 严格遵守 Go `patternMatchable` 白名单（`memtable_infoschema_extractor.go:77-86, 211-214`）：仅对 `table_schema`、`table_name`、`index_name`、`schema_name`、`constraint_schema`、`column_name` 启用 `LIKE`/`ILIKE`/`REGEXP` 提取；对 `partition_name`、`constraint_name`、`tidb_table_id`、`tidb_partition_id` **不**做模式提取。
    - `ExplainInfo` 格式已于 Go v8.5.8 实测核对（冒号后无空格）：
      - 空集冲突：`skip_request:true`
      - 精确集合（列名按字典序、值带双引号）：`table_name:["t1"], table_schema:["is_spec"]`
      - 模式提取（模式不带双引号）：`table_schema:["is_spec"], table_name_pattern:[t%]`
  - 移植 8 个表级提取器及各自可提取列：
    1. `InfoSchemaTablesExtractor`：`table_schema`, `table_name`, `tidb_table_id`
    2. `InfoSchemaColumnsExtractor`：`table_schema`, `table_name`, `column_name`
    3. `InfoSchemaStatisticsExtractor`：`table_schema`, `table_name`, `index_name`
    4. `InfoSchemaPartitionsExtractor`：`table_schema`, `table_name`, `tidb_partition_id`, `partition_name`（`HasPartitionPred()` 仅检查 `len(ColPredicates[PartitionName]) > 0`，见 Go `L487-490`；`tidb_partition_id` 过滤在 `list_schemas_and_tables` 的 `find_tables_by_part_id` 中天然排除非分区表）
    5. `InfoSchemaKeyColumnUsageExtractor`：`table_schema`, `table_name`, `constraint_name`, `constraint_schema`
    6. `InfoSchemaIndexesExtractor`：`table_schema`, `table_name`
    7. `InfoSchemaSchemataExtractor`：`schema_name`
    8. `InfoSchemaReferConstExtractor`：`constraint_schema`, `table_name`, `constraint_name`
- **`crates/planner/src/logicalop/logical_mem_table.rs:109-125`**：保持与 Go `logical_mem_table.go:79-95` 一致，**仅对 `"TABLES"` 启用 `PruneColumns`**（不对 `"PARTITIONS"` 或其他表剪列，确保 `EXPLAIN` 输出与 Go 完全一致）。
- **`crates/planner/src/core/logical_plan_builder.rs:8168`**：`build_mem_table` 按表名分派上述 8 个提取器；其余表继续返回 `blocked("D10.11", ...)`。

### 3.3 统计行缓存（`D11.2`，`crates/statistics`）

- 在 `crates/statistics/src/handle/cache/stats_table_row_cache.rs` 移植 Go `pkg/statistics/handle/cache/stats_table_row_cache.go`（219 行）的只读估算与进程级合并缓存：
  - **进程级所有权与合并更新**：由统计 `Handle` 持有全进程共享的一份 `TableRowStatsCache`；`update_by_id` 使用 `open_snapshot(None)` 在**新鲜 TSO** 下读取 `mysql.stats_meta` 与 `mysql.stats_histograms`，并以只增不删的合并语义更新内部 map（对应 Go `maps.Copy`，`L79-80`；无 TTL）。
  - **`estimate_data_length`（`L85-109`）**：逐公式对齐 `TABLE_ROWS`、`AVG_ROW_LENGTH`、`DATA_LENGTH`、`INDEX_LENGTH`：
    1. 普通表取 `table.id` 对应的 `row_count`、`data_length`、`index_length`；
    2. **分区表累加**（`L89-99`）：先保留基表 `table.id` 的 `index_length`（容纳全局索引长度），再将 `row_count` 与 `data_length` 归零并遍历 `PartitionInfo.Definitions` 累加各分区的 `row_count`、`data_length` 与 `index_length`；
    3. `avg_row_length = if row_count != 0 { data_length / row_count } else { 0 }`；
    4. **序列表特判**（`L105-108`）：`table.is_sequence()` 时无论统计值如何均固定 `row_count = 1`。
- 仅当 `TABLES`（因 `PruneColumns` 启用）的输出列实际引用上述 4 个统计列时才调用 `update_stats_cache_if_need`；`PARTITIONS` 因不剪列按 Go 行为常规调用 `update_stats_cache_if_need`。

### 3.4 8 张表检索器语义与细节对齐（`D12.13`，`crates/executor`）

1. **`SCHEMATA`**（`setDataFromSchemata`，46 Go 行）：校验每库 `AllPrivMask`，输出 `CATALOG_NAME="def"`、`SCHEMA_NAME`、`DEFAULT_CHARACTER_SET_NAME`、`DEFAULT_COLLATION_NAME`、`SQL_PATH=NULL`、`TIDB_PLACEMENT_POLICY_NAME`。
2. **`STATISTICS`**（`setDataForStatistics*`，120 Go 行）：校验每表 `AllPrivMask`；依次输出 `PKIsHandle` 主键与 `StatePublic` 索引列；隐藏表达式列输出 `COLUMN_NAME="NULL"` 与 `Expression = tblCol.GeneratedExprString`；`CARDINALITY` 固定为 `0`（`L507,570`）。
3. **`TIDB_INDEXES`**（`setDataFromIndexes` / `setDataFromIndex`，119 Go 行）：校验每表 `AllPrivMask`；输出 `NON_UNIQUE`、`KEY_NAME`、`SEQ_IN_INDEX`、`COLUMN_NAME`、`SUB_PART`、`INDEX_COMMENT`、`Expression`、`INDEX_ID`、`IS_VISIBLE`（`"YES"`/`"NO"`）、`CLUSTERED`（`"YES"`/`"NO"`）、`IS_GLOBAL`（`0`/`1`）、`PREDICATE`（`condition_expr_string`）。
4. **`KEY_COLUMN_USAGE`**（`setDataFromKeyColumnUsage` / `keyColumnUsageInTable`，129 Go 行）：校验每表 `AllPrivMask`；输出 `PKIsHandle` 主键、`Primary`/`Unique` 索引（跳过隐藏列）与外键约束。
5. **`REFERENTIAL_CONSTRAINTS`**（`setDataFromReferConst`，53 Go 行）：校验每表 `AllPrivMask`；仅扫描基表（`is_base_table()`）外键；`ReferOptionType == 0` 映射为 `"NO ACTION"`，`UNIQUE_CONSTRAINT_SCHEMA = schema.O`，`UNIQUE_CONSTRAINT_NAME = "PRIMARY"`，`MATCH_OPTION = "NONE"`。
6. **`TABLES`**（`setDataFromTables` / `setDataFromOneTable` / `onlySchemaOrTableColumns` / `updateStatsCacheIfNeed` / `getAutoIncrementID`，306 Go 行）：
   - **快路径（`L794-821`）**：当输出列数量 `<= 3` 且仅含 `table_catalog`、`table_schema`、`table_name` 且谓词不含 `tidb_table_id` 时，直接走 `InfoSchemaV2::iterate_all_table_items`。
   - **特殊字段**：`util::misc::is_system_view(schema.L)` 时 `TABLE_TYPE = "SYSTEM VIEW"`（`L705-707`）；`table.table_cache_status_type == TableCacheStatusEnable` 时 `CREATE_OPTIONS = "cached=on"`（`L696-698`）；`CREATE_TIME` 经 `sctx.vars.time_zone` 转换（`update_time.In(loc)`，`L685`）。
   - **只读节点 `AUTO_INCREMENT` 说明**：Go `getAutoIncrementID`（`L284-309`）当 `!TableIsCached` 或本地分配器 `alloc.Base() == 0` 时返回 `0`（视图返回 `NULL`）；`tidb-rs` 只读节点无写分配器，遵循 Go 未分配分支返回 `0`。**Strict E2E 注意**：在混合集群对照时，若写入是在同一台 Go 实例上完成的，该 Go 写入实例本地 `alloc.Base() > 0` 会返回 `alloc.Base() + 1`（而另一台只读 Go 实例返回 `0`）；因此 E2E 对含 `AUTO_INCREMENT` 列的表应排除 `AUTO_INCREMENT` 列比较，或另起只读 Go 节点对照。
7. **`PARTITIONS`**（`setDataFromPartitions`，178 Go 行）：
   - 权限校验为 **`mysql.SelectPriv`**（`L1290`）；`CREATE_TIME` 使用 `table.get_update_time()` 不做 `.In(loc)` 转换（`L1293`）。
   - `HasPartitionPred()`（存在 `PARTITION_NAME` 谓词）时过滤非分区表；支持全部 6 种分区类型（`RANGE`、`LIST`、`HASH`、`KEY`、含 `COLUMNS(...)` 及 `SYSTEM_TIME` -> `"SYSTEM_TIME"`，`L1382`）。
8. **`COLUMNS`**（`hugeMemTableRetriever` + `setDataForColumns*` + `dataForColumnsInTable` + `calcCharOctLength`，229 Go 行）：
   - 按 `(dbs_idx, tbl_idx)` 增量游标推进，复用 `build_mem_table` 一次性枚举好的候选表列表；Go 在每张表整表写入完成后才检查 `len(e.rows) >= e.batch`（`infoschema_reader.go:1113`，默认 `batch = 1024`），因此每批（非尾批）产出**至少 1,024 行且绝不拆分单张表**（单表列数 >1,024 时整表在单批内返回）。
   - 权限按 `mysql.AllColumnPrivs` 逐位累加并转小写逗号串，`priv == 0` 时跳过整表（且不触发视图展开或 `D09.2` 报错）。
   - 视图展开按 §2.2(3) 在 `open()` 前先权限过滤再按 `(schema 顺序, table 顺序)` 异步预热与 `runWithSystemSession` 展开（`privilege_manager = None`、`in_explain_stmt = false`），区分普通视图 warning 与 `blocked-by:*` 边界。

---

## 4. 分 Part 实施计划与门禁

拆分为 **4 个独立可合入、每 PR ≤ ~1,600 Rust 行的 Part**，每个 Part 均配备 **确定性 `govec` 向量（`arm64` + `amd64` 0 diff）** 与 **本地 patched TiKV + Go TiDB v8.5.8 混合集群 Strict 模式 E2E**：

| Part | 分支名（`tidb-rs` 与 `tracker` 同名） | 涉及块 | 范围概要 | 解锁语句数 | 严格验证门禁（含 Strict E2E） |
|---|---|---|---|---:|---|
| **`IS1`** | `nora/d1213-is1-schema-extractors` | `D06.6`, `D10.11` | 8 张核心表元数据与 ID 注册（含 `TABLES` 的 `TIDB_TABLE_MODE`/`TIDB_AFFINITY`）、`GetShardingInfo`/`PrimaryConstraint`、`gostd::regexp::quote_meta`、`ExtractHelper` `EQ`/`LIKE`/`ILIKE`/`REGEXP` 提取（统一用 `tidb_base::gostd::regexp`）、`InfoSchemaBaseExtractor`（含 `patternMatchable`）+ 8 提取器、`build_mem_table` 放行、过渡期 `builder.rs` `open()` 前 `D12.13` 守卫、更新 3 处既有未移植表测试 | 解锁 8 表 `EXPLAIN` / Plan Digest 及 `SHOW COLUMNS/INDEX/CREATE TABLE FROM information_schema.<核心 8 表>` | `govec_memtable_extractor`（含**非 ASCII 表名 + `\w`** 及**仅 Go 或仅 Rust `regex` 接受的语法**用例）+ `govec_infoschema`（arm64+amd64 0 diff）；**Strict E2E**：8 表 `EXPLAIN FORMAT='brief'`、Plan Digest 与 `SHOW COLUMNS/CREATE TABLE FROM information_schema.<8表>` 对照 Go v8.5.8 0 diff；`SELECT` 于 `open()` 前返 `1235`（零 `bug_blocked_after_open`） |
| **`IS2`** | `nora/d1213-is2-reader-5tables` | `D12.13` | 抽离通用 `MemTableReaderExec`（保留 `STATEMENTS_SUMMARY*` 零回归）、`builder.rs:510` 分派与 `activate_txn`、异步 `list_schemas_and_tables`（对齐 `ListSchemas`/`listTablesForEachSchema`/`findTablesByID` 排序）、`adjust_columns`、实现 **5 张纯 IS 表**（`SCHEMATA`、`STATISTICS`、`TIDB_INDEXES`、`KEY_COLUMN_USAGE`、`REFERENTIAL_CONSTRAINTS`） | **+100**（累计 122） | `govec_infoschema_reader`（主键/聚簇索引/表达式索引/隐藏列/局部与全局索引/外键/角色权限过滤/**无 `ORDER BY` 常规排序路径行序**）；**Strict E2E**：真集群对比 5 表（含无 `ORDER BY` 行序）+ `KEY_COLUMN_USAGE JOIN REFERENTIAL_CONSTRAINTS` + 普通用户权限隔离，EXPLAIN/Plan Digest/结果行 0 diff |
| **`IS3`** | `nora/d1213-is3-tables-partitions` | `D12.13`, `D11.2` | `TableRowStatsCache`（进程级合并缓存 + `open_snapshot(None)` 新鲜 TSO + `IsSequence` 1 行 + 分区表累加）+ **`TABLES`**（含 `table_catalog`/`table_schema`/`table_name` 快路径、`SYSTEM VIEW`/`cached=on`、`CREATE_TIME` 时区）+ **`PARTITIONS`**（`SelectPriv`、6 种分区类型含 `SYSTEM_TIME`、`HasPartitionPred`） | **+122**（累计 244） | `govec_stats_table_row_cache`（含序列与分区表）+ `TABLES`/`PARTITIONS` 向量（含**无 `ORDER BY` 常规排序路径与 `TABLES` `IterateAllTableItems` 快路径行序**）；**Strict E2E**：真集群 `INSERT` + `ANALYZE TABLE`（含显式事务内 fresh TSO 语义）+ 分区表 + 快路径（无 `ORDER BY`）+ 常规路径（无 `ORDER BY`）+ 时区切换（`AUTO_INCREMENT` 按 §3.4(6) 口径处理），EXPLAIN/Plan Digest/结果行 0 diff |
| **`IS4`** | `nora/d1213-is4-columns-views` | `D12.13` | `hugeMemTableRetriever`（单次枚举复用 + 每批至少 1,024 行不拆表游标）+ **`COLUMNS`**（`open()` 前先查 `AllColumnPrivs` 再按 `(schema, table)` 顺序做 `D09.2`/视图预展开、`runWithSystemSession`、本地 `InfoSchemaLookup` 防 SIEVE 驱逐、`calc_char_oct_length`、列级权限及数据类型/默认值格式化） | **+72** *(+1 PREPARE)*（**累计 316 / 净增 294**） | `govec_infoschema_columns`（视图/嵌套视图/失效视图 warning 顺序/无权限失效视图不产 warning/无 `SELECT` 仅持 `INSERT` 权限视图/各类数据类型）；**Strict E2E**：真集群覆盖普通表/视图/嵌套视图/大表 >1024 列（验证单表超批不拆表）/`PREPARE` 计划缓存/列级权限隔离，EXPLAIN/Plan Digest/结果行 0 diff |

---

## 5. 维护者已定（Constitution Art. 9 §2）与非本首期范围

### 5.1 维护者已定

1. **首期核心 8 表与 4-Part 拆分（`IS1`–`IS4`）**：先交付解锁收益最高、零内部 SQL 自举风险的 8 张表（净解锁 294 条只读语句，累计 316/526），每 Part 规模 ≤ ~1,600 Rust 行且自带 Strict E2E 对照 Go v8.5.8。
2. **剩余 73 张 `INFORMATION_SCHEMA` 表暂缓**：包括 `VARIABLES_INFO`、`CHECK_CONSTRAINTS`、`TABLE_CONSTRAINTS`、`SEQUENCES`、`VIEWS`、`COLLATIONS`、`DDL_JOBS`、`USER_ATTRIBUTES`、`CLUSTER_*`、`SLOW_QUERY`、`INSPECTION_*` 等，继续在 `open()` 前返回 `blocked-by:D06.6` / `blocked-by:D10.11`；`TIDB_INDEX_USAGE` 维持永久 `X`；`SHOW TABLE STATUS` / `SHOW ENGINES` 归属 `D12.12`，在 `IS3` 完成后复用本块能力。
3. **无 SQL 自举的 `TableRowStatsCache` 与同步/异步切分**：`tidb-planner` 保持 100% 同步（模式匹配使用 `tidb_base::gostd::regexp`，不引入 `regex` crate）；`TableRowStatsCache` 由统计 `Handle` 进程级持有、只做合并更新，并以 `open_snapshot(None)` 在新鲜 TSO 下直读 TiKV 而非内部 SQL；`COLUMNS` 在 `ExecutorBuilder::build_mem_table`（`open()` 前）一次性枚举候选表并交给执行器复用，先按 `AllColumnPrivs` 过滤再按 `(schema, table)` 顺序做 `D09.2` 预检与视图预展开，维持路由器零 `bug_blocked_after_open` 不变量。
4. **需要负责人决定的事项**：**无**（全部 8 表对齐 Go v8.5.8 行为，无新增永久分歧或 ruling；`COLUMNS` 表达式默认值 `TypeTimestamp` 若命中 `column.rs:617` 仅作为临时 `blocked-by:D09.2` `open()` 前边界，待 `D09.2` 补齐后自动消失）。

---

## 所用 ID 定义

- **`D06.6`**：`pkg/infoschema/tables.go` 等虚拟表元数据定义块。
- **`D09.2`**：表达式重写与表达式默认值求值块。
- **`D10.11`**：`LogicalMemTable` 构建与 `MemTablePredicateExtractor` 谓词提取块。
- **`D11.2`**：统计缓存块（本 spec 仅涉及只读 `TableRowStatsCache`）。
- **`D12.12`**：`SHOW` / `Simple` 执行器块。
- **`D12.13`**：`INFORMATION_SCHEMA` / `MemTableReaderExec` 执行器块。
- **`D14.2`**：`STATEMENTS_SUMMARY` / Slow Log / Plan Digest 可观测块。
- **`IS1`–`IS4`**：本 spec 定义的 `D12.13` 核心 8 表四个实现切片。
