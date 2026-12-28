# D12.13 `INFORMATION_SCHEMA` 读路径补充 spec：`infoschema-static-meta`

状态：已完成交付（spec `#1192`；实现 `SM1` `#1193` + `tracker#305`、`SM2` `#1196`、`SM3` `#1199` + `tracker#306`、`SM4` `#1200` + `tracker#307`）。承接 [spec.md](spec.md)（首期核心 8 表，`IS1`–`IS4` 已全部合入）与 `tidb-rs-tracker` `data/block_parts.tsv` 中的 `D12.13` 切片 `infoschema-static-meta`（交付 20 / 20 函数，3 个 PD/Runaway 函数收口重分至 `cluster-storage-diag` / `runtime-local-diag`）。

---

## 1. 范围、`integrationtest` 解锁与边界划分

### 1.1 本期交付范围（20 个 Go 函数：18 张表 + 2 个通用辅助）

对 `infoschema-static-meta` 全部 23 个 `pkg/executor/infoschema_reader.go` 函数逐一审计，并按 `spec.md §1.2` 相同口径扫描 Go TiDB v8.5.8 `tests/integrationtest/t/`：

- **纳入 `SM1`–`SM4` 交付（20 个函数：18 张表 + `recordMemoryConsume` + `getAutoIncrementID`）**：全部具备零 PD 管理 RPC、零内部 SQL 自举、与 Go v8.5.8 行为可 100% 对齐的条件，合计净解锁 **`tests/integrationtest/t/` 97 条只读语句**（合并既有 316 条共 **413 / 526 = 78.5%**）：
  - `SM1`（`is-static-session`，6 表 + 2 辅助 = **8 函数**，**+26 条**）：`VARIABLES_INFO` (12)、`COLLATIONS` (7)、`PROFILING` (3)、`CHARACTER_SETS` (2)、`COLLATION_CHARACTER_SET_APPLICABILITY` (1)、`ENGINES` (1)、`recordMemoryConsume`、`getAutoIncrementID`。
  - `SM2`（`is-keywords`，1 表 = **1 函数**，**+0 条**）：`KEYWORDS`（662 词 / 233 保留词，需扩展 `tools/parser-port/gen_keywords.py` 与 `regen.sh` 生成静态表，单独成 PR 以控制 diff 体积）。
  - `SM3`（`is-schema-meta`，6 表 + 5 提取器 = **6 函数**，**+44 条**）：`CHECK_CONSTRAINTS` (10)、`SEQUENCES` (9)、`TABLE_CONSTRAINTS` (9)、`VIEWS` (8)、`TIDB_CHECK_CONSTRAINTS` (8)、`PLACEMENT_POLICIES` (0)。
  - `SM4`（`is-privileges`，5 表 = **5 函数**，**+27 条**）：`USER_ATTRIBUTES` (11)、`USER_PRIVILEGES` (4)、`SCHEMA_PRIVILEGES` (4)、`TABLE_PRIVILEGES` (4)、`COLUMN_PRIVILEGES` (4)。
- **不纳入本期（3 个函数，维持 `open()` 前 `blocked-by:D06.6`）**：
  1. `setDataFromResourceGroups`（`RESOURCE_GROUPS`，0 条）：Go 调用 `infosync.ListResourceGroups()` 拉取 PD Resource Manager（`rmpb.ResourceGroup`），该函数在 `tidb-rs` 已标 `// go-exception: X ListResourceGroups`（`crates/domain/src/infosync.rs:86`）。虽然 `InfoSchemaMisc::all_resource_groups()` 有 TiKV DDL 元数据，但会丢失非 SQL 创建的 PD 组与 `GroupMode` 语义，为避免引入未批准分歧，本期不替代。
  2. `setDataForAttributes`（`ATTRIBUTES`，5 条）：Go 调用 `infosync.GetAllLabelRules()` 拉取 PD HTTP label rules，已标 `// go-exception: X GetAllLabelRules`（`crates/domain/src/infosync.rs:92`），且其 3 个辅助函数（`checkRule`、`decodeTableIDFromRule`、`tableOrPartitionNotExist`）已在 `part_funcs.tsv` 归属 `cluster-storage-diag`。
  3. `setDataFromRunawayWatches`（`RUNAWAY_WATCHES`，0 条）：Go 调用 `do.RunawayManager().UpdateNewAndDoneWatch()` + `GetWatchList()`，只读节点已明确省略 `RunawayManager`（`crates/domain/src/domain.rs:2104`），且依赖内部 SQL 轮询 `mysql.tidb_runaway_watch{_done}`。
  - **收口记账口径**：在 `SM4` 合入后的切片收口 tracker PR 中，将 `setDataForAttributes` 与 `setDataFromResourceGroups` 归入 `cluster-storage-diag`（PD/集群 RPC 类），将 `setDataFromRunawayWatches` 归入 `runtime-local-diag`（运行时管理类），使 `infoschema-static-meta` 以 **20/20** 干净收敛。

### 1.2 Tracker 冻结约束

在负责人确认前，**不在 `data/block_parts.tsv` 中为 `D06.6`、`D10.11`、`D11.2` 登记新 part**；尽管实现会按模块边界修改 `crates/infoschema`、`crates/planner`、`crates/privilege`、`crates/sessionctx`、`crates/parser`、`crates/domain`、`crates/session` 与 `crates/executor`，tracker 切片记账与 `converge.py` 验收统一归口在 `D12.13` `infoschema-static-meta`。

---

## 2. 跨模块公共改造要点

1. **元数据层（`crates/infoschema/src/memtables.rs`）**：
   - 18 张表均已在 `ALL_GO_INFORMATION_SCHEMA_TABLES`（`L1389-1483`）中登记，但尚未进入 `TABLE_ID_MAP` 与 `TABLE_NAME_TO_COLUMNS`。按切片分批补入，逐列对齐 Go `pkg/infoschema/tables.go` 的列名、类型、长度、flag、默认值与 `autoid.InformationSchemaDBID + N` 表 ID。
   - **`SM3` 需同步更新的既有未移植表测试**：注册 `VIEWS`、`SEQUENCES`、`TABLE_CONSTRAINTS` 后，须将以下 3 处单测中的未移植表样例切换为仍未移植的表（如 `triggers` / `routines` / `events`）：
     - `crates/infoschema/src/memtables.rs:1592-1596, 1696-1698`
     - `crates/planner/tests/unported_infoschema_939.rs:243-301`
     - `crates/poc/session/src/router/tests.rs:5948-5963, 6001-6004, 6079-6092, 8114`
2. **规划器层（`crates/planner/src/core/`）**：
   - **放行无提取器表（`logical_plan_builder.rs:8191-8213`）**：Go `logical_plan_builder.go:5541-5602` 中，本期 18 张表里有 **13 张**不挂载 `MemTablePredicateExtractor`（`p.Extractor == nil`，`EXPLAIN` 为 `Selection -> MemTableScan` 且算子描述为空，已于 Go v8.5.8 实测核对；`LogicalMemTable` / `PhysicalMemTable` / `EXPLAIN` / Plan Digest / `MemTableReaderExec` 均已安全支持 `extractor == None`）。当前 Rust 代码对 `extractor_opt == None` 一律返回 `blocked("D10.11", ...)`；须在 `SM1` 改为维护已移植无提取器表白名单，命中时正常构造 `LogicalMemTable { extractor: None, .. }`，其余未移植表继续返回 `blocked("D10.11", ...)`。
   - **补齐 5 个提取器（`memtable_infoschema_extractor.rs`，`SM3`）**：`InfoSchemaViewsExtractor`、`InfoSchemaSequenceExtractor`、`InfoSchemaTableConstraintsExtractor`、`InfoSchemaCheckConstraintsExtractor`、`InfoSchemaTiDBCheckConstraintsExtractor`。复用已有 `InfoSchemaBaseExtractor` 与 `is_pattern_matchable`（已含 `sequence_schema` / `sequence_name`，且排除 `constraint_name` / `table_id`）。
   - **`PruneColumns`（`logical_mem_table.rs:109-125`）**：18 张表在 Go 中均不剪列，保持仅 `"TABLES"` 启用。
3. **执行器上下文捕获与零 `crates/poc` 约束（`crates/executor`、`crates/domain`、`crates/session`）**：
   - 保持 N2 架构：`Executor::open` / `retrieve` 不持有 `&mut dyn SessionContext`，全部会话态依赖在 `ExecutorBuilder::build_mem_table`（`open()` 之前）完成捕获或异步预加载，确保零 `bug_blocked_after_open`。
   - `MemTableRetriever` 增补字段：`mem_tracker: Option<Arc<Tracker>>`（`SM1`）、`profiling_enabled: bool`（`SM1`）、`precomputed_rows: Option<Vec<Vec<Datum>>>`（供 `SM1` `VARIABLES_INFO` 与 `SM4` `USER_ATTRIBUTES` 在 `build_mem_table` 阶段预计算/预加载）、`user: Option<UserIdentity>`（`SM4`）。
   - **严禁向 `crates/poc/` 添加新功能（Rule 13）**：`USER_ATTRIBUTES` 不修改 `crates/poc/domain/src/privilege_loader.rs`，详见 §3.4。

---

## 3. 逐切片设计与 Go v8.5.8 细节对齐

### 3.1 `SM1` — `is-static-session`（6 表 + 2 辅助，预计 ~550–700 非测试 Rust 行）

| Go 函数（`infoschema_reader.go`） | 表名 / 辅助（列数，ID `+N`） | 数据源与关键对齐细节 |
|---|---|---|
| `setDataFromEngines` (`L1761`) | `ENGINES`（6，+22） | 无权限检查；固定 1 行 `("InnoDB", "DEFAULT", "Supports transactions, row-level locking, and foreign keys", "YES", "YES", "YES")`。 |
| `setDataFromCharacterSets` (`L1776`) | `CHARACTER_SETS`（4，+6） | 无权限检查；调用 `tidb_parser::gocharset::get_supported_charsets()`（6 行，按名排序）。直接输出 `charset.default_collation`，不做 `SHOW CHARSET` 的 `default_collation_for_utf8mb4` 改写。 |
| `setDataFromCollations` (`L1787`) | `COLLATIONS`（7，+7） | 无权限检查；调用 `tidb_types::collate::get_supported_collations()`（13 行，Go `collate.go:239` 按 `Name` 排序且 `newCollationEnabled == 1` 时跳过 `utf8mb4_zh_pinyin_tidb_as_cs`）；`IS_DEFAULT` 为 `"Yes"`/`""`，`IS_COMPILED` 恒为 `"Yes"`。 |
| `dataForCollationCharacterSetApplicability` (`L1803`) | `COLLATION_CHARACTER_SET_APPLICABILITY`（2，+32） | 无权限检查；复用 `get_supported_collations()` 输出 `(collation.name, collation.charset_name)`（13 行）。 |
| `setDataForPseudoProfiling` (`L2688`) | `PROFILING`（18，+10） | 无权限检查；在 `build_mem_table` 读取 `vars.get_system_var("profiling")` 并用 `tidb_opt_on` 判定：OFF 时 0 行；ON 时 1 行伪数据，其中 `DURATION`/`CPU_USER`/`CPU_SYSTEM` 为 `Decimal(0)`，其余整数列为 `0`、字符串列为 `""`（已于 Go v8.5.8 实测核对）。 |
| `setDataForVariablesInfo` (`L329`) | `VARIABLES_INFO`（8，+82） | 需在 `build_mem_table` 遍历 `variable::get_sys_vars()` 并调用 `vars.get_session_or_global_system_var(name)`（报错时 `current_val = ""`）。**必移 `global_system_variable_initial_value`**（Go `pkg/sessionctx/variable/sysvar.go:3735-3763`）：对含 `GLOBAL` 作用域的变量按 `config::get_global_config().store == "tikv"`（`tidb_enable_async_commit`、`tidb_enable_1pc` -> `"ON"`）与新装默认覆写（`tidb_row_format_version` -> `"2"`、`tidb_txn_assertion_level` -> `"FAST"`、`tidb_enable_mutation_checker` -> `"ON"`、`tidb_pessimistic_txn_fair_locking` -> `"ON"`）计算 `DEFAULT_VALUE`（已于 Go v8.5.8 实测核对；`intest.InTest` 分支在生产二进制为 `false`）。`MIN_VALUE`/`MAX_VALUE` 仅在 `TypeUnsigned`/`TypeInt`/`TypeFloat` 时填充，其余为 `NULL`；`POSSIBLE_VALUES` 仅在 `TypeEnum` 时以 `,` 拼接，其余为 `NULL`。安全增强模式（SEM）开启时，`SysVarHiddenForSem` 按 Go 隐藏变量（见 [D04.1](../D04.1-privilege/spec.md) §8）。**`tidb_external_ts` 钩子注意**：该变量 `skip_sysvar_cache() == true` 且调用 `gg_tidb_external_ts` -> `hook_state::GetExternalTimestamp`（生产环境走 PD oracle RPC，非 PD 管理 RPC；单测/govec 中若未注册该回调会 panic，须像 `new_test_session` 注册 stub 钩子）。`tidb_enable_instance_plan_cache` 沿用既有 `R14`（默认 `"ON"`）。 |
| `recordMemoryConsume` (`L270`, flush `L248`) | 通用辅助 | 在 `build_mem_table` 为 `MemTableRetriever` / `HugeMemTableRetriever` 创建 `memory::Tracker::new(v.id(), -1)` 并 `attach_to(&stmt_ctx.mem_tracker)?`；通过 `tidb_types::datum::estimated_mem_usage(row, 1)` 累加，每 1,024 行刷一次 `mem_tracker.consume(...)` 并在 `retrieve` 结束时刷出尾批，均显式传播 `Result<(), Error>`（`crates/memory/src/tracker.rs:390, 515`）。 |
| `getAutoIncrementID` (`L284`) | `TABLES` 辅助 | 将 `infoschema_reader.rs:800-806` 既有只读节点 `0` 分支抽为独立函数 `get_auto_increment_id`（`// go: getAutoIncrementID L2`，按 `spec.md §3.4(6)` 遵循 Go 未分配分支返回 `0`），使 `infoschema-static-meta` 完整收敛。 |

### 3.2 `SM2` — `is-keywords`（1 表，预计 ~120 手写 + ~670 生成 Rust 行）

- **`KEYWORDS`（`setDataFromKeywords`，`L3972`，2 列，ID `+92`）**：
  - Go 遍历 `parser.Keywords`（`pkg/parser/keywords.go:27`，共 **662** 条，其中 **233** 条 `Reserved = true`，已于 Go v8.5.8 实测核对）。
  - 当前 `crates/parser/src/keywords_gen.rs` 仅由 `tools/parser-port/gen_keywords.py`（经 `tools/parser-port/regen.sh:50` 调用）从 `misc.go` 提取 `(word, token)`，不含 `Reserved` 标记。同步扩展 `gen_keywords.py` 与 `regen.sh` 解析 pinned Go v8.5.8 的 `pkg/parser/keywords.go`，在 `crates/parser` 导出有序只读切片 `KEYWORDS_INFO: &[(&str, i32)]`（保持 Go 原序与精确 `(Word, Reserved)`），执行器直接遍历输出，无权限检查。

### 3.3 `SM3` — `is-schema-meta`（6 表 + 5 提取器，预计 ~850–1,000 非测试 Rust 行）

| Go 函数（`infoschema_reader.go`） | 表名（列数，ID `+N`） | 规划器提取器（可提取列） | 权限 / 排序与关键对齐细节 |
|---|---|---|---|
| `setDataFromViews` (`L1571`) | `VIEWS`（10，+23） | `InfoSchemaViewsExtractor`：`table_schema`, `table_name`（均支持模式匹配） | `AllPrivMask`；仅 `table.is_view()`；`charset`/`collation` 为空时分别回退 `DefaultCharset` / `DefaultCollationName`；`IS_UPDATABLE` 恒 `"NO"`；`ViewInfo.definer` 为 `Option<Box<UserIdentity>>`（`None` 输出 `""`）；复用 `list_schemas_and_tables`。 |
| `setDataFromSequences` (`L2745`) | `SEQUENCES`（11，+58） | `InfoSchemaSequenceExtractor`：`sequence_schema`, `sequence_name`（均在 `patternMatchable` 中） | `AllPrivMask`；仅 `table.is_sequence()`；复用 `list_schemas_and_tables`。 |
| `setDataFromTableConstraints` (`L2272`) | `TABLE_CONSTRAINTS`（6，+16） | `InfoSchemaTableConstraintsExtractor`：`table_schema`, `table_name`, `constraint_name`（**不支持模式匹配**）, `constraint_schema`（+ `has_constraint_schema`/`has_constraint`/`has_primary_key`） | `AllPrivMask`；先校验 `has_constraint_schema(schema.l)`；依次输出 `pk_is_handle`（`PRIMARY` / `PRIMARY KEY`）、`indices`（`primary` 或 `unique`，注：Go `L2309` 不过滤 `idx.State`）与 `foreign_keys`（`FOREIGN KEY`）；不含 `CHECK` 约束。 |
| `setDataFromCheckConstraints` (`L928`) | `CHECK_CONSTRAINTS`（4，+90） | `InfoSchemaCheckConstraintsExtractor`：`constraint_schema`, `constraint_name`（**不支持模式匹配**，+ `has_constraint`） | **`SelectPriv`**（非 `AllPrivMask`）；遍历 `list_schemas` + `schema_table_infos`；仅输出 `constraint.state == StatePublic`；`CHECK_CLAUSE = format!("({})", constraint.expr_string)`。 |
| `setDataFromTiDBCheckConstraints` (`L973`) | `TIDB_CHECK_CONSTRAINTS`（6，+91） | `InfoSchemaTiDBCheckConstraintsExtractor`：`constraint_schema`, `table_name`, `table_id`（注意是 `"table_id"` 非 `"tidb_table_id"`）, `constraint_name`（`table_id`/`constraint_name` 不支持模式匹配） | **`SelectPriv`**；复用 `list_schemas_and_tables`（已支持 `ec.table_id`）；仅 `StatePublic`；`CHECK_CLAUSE = format!("({})", expr_string)`。 |
| `setDataFromPlacementPolicies` (`L3779`) | `PLACEMENT_POLICIES`（12，+79） | 无提取器（`None`） | 无权限检查；通过 `is.base().all_placement_policies()` 读取；安全处理 `PolicyInfo.placement_settings: Option<Box<PlacementSettings>>`（`None` 时按零值回退），`followers == 0` 置为 `2`（`L3792-3795`）。Go 迭代 map 无固定序；Rust 按 `policy.id` 排序输出并在 E2E 中按 `POLICY_ID` 排序比对。 |

### 3.4 `SM4` — `is-privileges`（5 表，预计 ~800–950 非测试 Rust 行）

1. **4 张权限表（`USER_PRIVILEGES` 4 列 `+18`、`SCHEMA_PRIVILEGES` 5 列 `+19`、`TABLE_PRIVILEGES` 6 列 `+20`、`COLUMN_PRIVILEGES` 7 列 `+21`）**：
   - 在 `crates/privilege`（`lib.rs`、`privileges.rs`、`cache.rs`）为 `PrivilegeManager` / `MySQLPrivilege` 补齐 `user_privileges_table`、`fetch_schema_privileges`、`fetch_table_privileges`、`fetch_column_privileges`（均无规划器提取器）。
   - **行序对齐 Go BTree**：`MySQLPrivilege` 现有 `HashMap<String, Vec<...>>` 在写入时已对各用户下的 `Vec` 按 `compare_host` 排序（`cache.rs:945-1022`）；遍历时对 `username` key 字典序排序即可 100% 复现 Go `BTree.Ascend` 行序。
   - **可见性与边界**：
     - `USER_PRIVILEGES`：看其他用户需 `SELECT ON mysql.*`（`SUPER`/动态权限无效）；`user.privileges <= 1` 时输出单行 `("USAGE", "NO")`；普通全局权限按 `AllGlobalPrivs` 用 `Priv2Str` 转大写，后接 `dynamic_priv`；当 `pm == None` 或 `user == None` 时返回空集（避免 Go `L1927` 内部会话空指针 panic）。
     - `SCHEMA_PRIVILEGES` / `TABLE_PRIVILEGES` / `COLUMN_PRIVILEGES`：分别要求 `SELECT ON mysql.db`、`SELECT ON mysql.tables_priv`、`SELECT ON mysql.columns_priv && SELECT ON mysql.tables_priv` 才可见他用户；`pm == None` 返回空集，否则经 `auth::get_user_and_host_name(user)` 解析（与 Go `privileges.go:953-966` 一致：当 `user == None` 即 `u == ""` 时走 `accessAll` 全量分支）；`self.skip_with_grant`（`crates/privilege/src/privileges.rs:245`）为 `true` 时返回 `ErrNonexistingGrant`；权限名按 `AllDBPrivs`/`AllTablePrivs`/`AllColumnPrivs` 用 `priv.string().to_uppercase()`（不含 `GrantPriv`，`GrantPriv` 仅决定 `IS_GRANTABLE`；`COLUMN_PRIVILEGES` 的 `IS_GRANTABLE` 来自 `mysql.tables_priv`；`TABLE_PRIVILEGES` 跳过 `TablePriv == 0` 或去掉 `GrantPriv` 后为 `0` 的行）。
2. **`USER_ATTRIBUTES`（`setDataForUserAttributes`，`L374`，3 列，ID `+83`，无提取器）**：
   - **零内部 SQL、零 `crates/poc` 变更、新鲜快照直读**：在 `crates/domain`（`Cargo.toml` 已具备 `tidb-tablecodec`/`tidb-types`/`tidb-kv`/`tidb-infoschema`）新增只读方法 `Domain::fetch_user_attributes(&self) -> Result<Vec<(String, String, Option<String>)>>`（经 `SessionContext::fetch_user_attributes` 暴露、在 `crates/session/src/session.rs` 接线，复用 `reload_and_list_global_bindings` / `DomainStatsStorageReader` 既定模式；无 domain 的测试会话返回 `Ok(Vec::new())`）：
     - 使用 `open_snapshot(None)`（新鲜 TSO，对齐 Go `kv.InternalTxnOthers`）定位 `mysql.user` 表元数据（`_tidb_rowid` 非 clustered 表），按 `gen_table_record_prefix` 扫描行记录并解码 `User`、`Host`、`User_attributes`（`TypeJSON` -> `KindMysqlJSON`）；
     - 直接读取 `d.get_mysql_json()` 并用 `tidb_types::BinaryJSON::extract("$.metadata")` + `unquote()` 精确对齐 MySQL/TiDB `JSON_UNQUOTE(JSON_EXTRACT(...))` 语义：列为 `NULL`、缺失 `$.metadata` 或 `unquote()` 产出空串 `""` 时映射为 `None`（SQL `NULL`）；`{"metadata": null}` 解引用为 `"null"`（非空串）；空对象产出 `Some("{}")`；对象按 `BinaryJSON::to_string()` 规范格式产出（如 `{"age": 20, "name": "alice"}`，已于 Go v8.5.8 实测核对）。
   - **可见性过滤**：将 Go `pkg/privilege/privileges/user_attributes_filter.go`（104 行）移植至 `crates/privilege/src/user_attributes_filter.rs`（读取 `UserPrivileges.skip_with_grant`；`SELECT`/`UPDATE ON mysql.user` 或 `CREATE USER + SYSTEM_USER` -> 全部；仅 `CREATE USER` -> 自身 + 非 `SYSTEM_USER`；其余 -> 仅自身）。

---

## 4. 分切片实施计划与验证门禁

每个实现切片单 PR 非测试 Rust 代码均控制在 **≤ ~1,000 行**，并在标记 Ready 前必须本地执行 `scripts/converge.py`（核验本切片触及函数收敛且新增文件 0 未标注错误）、7 项 `scripts/check_*.py`、`cargo fmt $(tools/first-party.sh) -- --check`、全量受影响 crate 单测（`cargo test -p <crate> --lib`）、`govec`（`arm64` + `amd64` 0 diff）与本地 patched TiKV + Go TiDB v8.5.8 混合集群 Strict E2E（**EXPLAIN、Plan Digest 与结果行 0 diff**）：

| 切片 | 分支名（`tidb-rs` 与 `tracker` 同名） | 覆盖范围 | 净解锁语句 | 专项验证门禁 |
|---|---|---|---:|---|
| **`SM1`** | `nora/d1213-sm1-static-session` | `ENGINES`、`CHARACTER_SETS`、`COLLATIONS`、`COLLATION_CHARACTER_SET_APPLICABILITY`、`PROFILING`、`VARIABLES_INFO`、`recordMemoryConsume`、`getAutoIncrementID`；放行无提取器表 | **+26** | `govec_infoschema_static`（`GlobalSystemVariableInitialValue` tikv/unistore、`MIN/MAX/POSSIBLE_VALUES`、`PROFILING` ON/OFF、6 charset / 13 collation）；Strict E2E 对比 6 表 0 diff（`VARIABLES_INFO` 排除节点局部差异项：`R14` `tidb_enable_instance_plan_cache`、`ScopeInstance` 节点变量如 `tidb_config`/`tidb_stmt_summary_*`/`tidb_enable_ddl`/`tidb_enable_stats_owner`/`max_connections`/`tidb_service_scope` 及 `ScopeNone` 节点变量 `port`/`datadir`/`socket`/`version`/`version_comment`/`tidb_slow_query_file`/`hostname`/`system_time_zone`，其余全部 `ScopeGlobal`/`ScopeSession` 变量逐行 0 diff） |
| **`SM2`** | `nora/d1213-sm2-keywords` | `tools/parser-port/gen_keywords.py` + `regen.sh` + `crates/parser` 662 关键词表 + `KEYWORDS` | +0 | 单测校验 662 行 / 233 reserved 与顺序；Strict E2E `SELECT * FROM information_schema.keywords` 逐行 0 diff |
| **`SM3`** | `nora/d1213-sm3-schema-meta` | 5 提取器 + `VIEWS`、`SEQUENCES`、`TABLE_CONSTRAINTS`、`CHECK_CONSTRAINTS`、`TIDB_CHECK_CONSTRAINTS`、`PLACEMENT_POLICIES`；更新 3 处未移植表测试 | **+44** | `govec_memtable_extractor` 扩展 5 提取器 + `govec_infoschema_meta`；Strict E2E 覆盖视图、序列、PK/Unique/FK、`tidb_enable_check_constraint=ON` 检查约束、Placement Policy（含默认 `FOLLOWERS=2`）及 `SelectPriv` vs `AllPrivMask` 权限隔离 |
| **`SM4`** | `nora/d1213-sm4-privileges` | `USER_PRIVILEGES`、`SCHEMA_PRIVILEGES`、`TABLE_PRIVILEGES`、`COLUMN_PRIVILEGES`、`USER_ATTRIBUTES`（`UserAttrFilter` + `Domain::fetch_user_attributes`） | **+27** | `govec_infoschema_privs`（全局/库/表/列权限、`USAGE`、`GRANT OPTION`、动态权限、4 档 `UserAttrFilter`）；Strict E2E 覆盖 root / 普通用户 / `CREATE USER` / `SYSTEM_USER` / `ALTER USER ... ATTRIBUTE` 实时可见性 |

---

## 5. 维护者已定（Constitution Art. 9 §2）与需要负责人决定

### 5.1 维护者已定

1. **`SM1`–`SM4` 交付 20 个函数（18 表 + 2 辅助），3 张 PD/Runaway 表暂缓**：`RESOURCE_GROUPS`、`ATTRIBUTES`（上游 RPC 已标 `go-exception: X`）与 `RUNAWAY_WATCHES`（只读节点省略 `RunawayManager`）不纳入本期，继续在 `open()` 前返回 `blocked-by:D06.6`，收口时重分至 `cluster-storage-diag` / `runtime-local-diag`。
2. **`USER_ATTRIBUTES` 采用新鲜 TiKV 快照直读 + `UserAttrFilter`**：不引入内部 SQL 自举，不改动冻结的 `crates/poc/`（Rule 13），与 `TableRowStatsCache` / `BindHandle` 保持一致架构。
3. **无提取器表放行白名单**：`logical_plan_builder.rs::build_mem_table` 仅为已移植无提取器表放行 `extractor = None`，未移植表继续在 `open()` 前拦截，维持零 `bug_blocked_after_open`。

### 5.2 需要负责人决定

**无**（全部 18 张表严格对齐 Go v8.5.8 行为，无新增永久分歧或 ruling；`VARIABLES_INFO` 中的 `tidb_enable_instance_plan_cache` 沿用已生效 `R14`）。

---

## 所用 ID 定义

- **`D06.6`**：`pkg/infoschema/tables.go` 等虚拟表元数据定义块。
- **`D10.11`**：`LogicalMemTable` 构建与 `MemTablePredicateExtractor` 谓词提取块。
- **`D11.2`**：统计缓存块。
- **`D12.13`**：`INFORMATION_SCHEMA` / `MemTableReaderExec` 执行器块。
- **`N2`**：架构设计约束，执行器（`Executor::open` / `next`）不持有 `&mut dyn SessionContext`，全部会话态依赖须在算子构建阶段捕获。
- **`R14`**：`docs/testing/rulings.toml` 中关于 `tidb_enable_instance_plan_cache` 默认为 `ON` 的既有裁决。
- **`Rule 13`**：`CLAUDE.md` 第 13 条规则，PoC（`crates/poc/`）已冻结，严禁向 PoC 增加新特性。
- **`SM1`–`SM4`**：本补充 spec 定义的 `infoschema-static-meta` 四个实现切片。
- **`X` / `go-exception: X`**：按只读节点/架构边界永久排除不移植的 Go 符号标记（见 `docs/porting/provenance.md`）。
