# Deep Line A3：分区表动态裁剪与读取（D09.12 + D06.4 + D10.8 + D12.1 + D12.7）：spec

状态：待评审（2026-12-08，仅 spec 与切片计划 PR；待评审通过后按 `PART1` → `PART4` 依次起实现 PR）。基线：Go TiDB v8.5.8（`8b857efa2`）。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)（第一条 Go v8.5.8 是规格、第四条 3 边界桩、第五条 不支持就报错、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 3 边界桩、5 ID 定义、6 上游缺陷记录、9 共享计划不可变、11 生产调用方、12 日志逐字对等、13 原型冻结、15 WIP 上限）、[N0 spec](../exceptions/N0-crate-layering/spec.md)（crate 分层）、[N1 spec](../exceptions/N1-plan-representation/spec.md)（共享计划不可变）、[N2 spec](../exceptions/N2-session-context/spec.md)（执行器不持有会话）、[N8 spec](../exceptions/N8-sysvar/spec.md) §3.3（不支持系统变量取值围栏）、[N13 spec](../exceptions/N13-shared-metadata/spec.md)（共享元数据只读，零拷贝共享列/索引 `Arc`）、[fences.md](../exceptions/fences.md)（例外 B1 静态分区裁剪围栏）、[D06.4 spec](../D06.4-table/spec.md) §2–§3（分区表第 2 部分边界）。任务表：[tasks.md](tasks.md)。

---

## 0. 结论先行

1. **实测规模（`tidb-rs-tracker/data/rs_integration_reason.tsv` 与 `rs_integration.tsv` 普查）**：
   - 分区表是 `integrationtest` 中当前最大的未支持语句簇，合计 **1,155** 条 `select/unsupported` 语句：
     - `table ? is partitioned; partitioned tables are not supported`：**844** 条语句 / **44** 个测试文件；
     - `PARTITION selection`（`FROM t PARTITION (p0, ...)`）：**311** 条语句 / **18** 个测试文件。
   - 集中分布在 `executor/partition/partition_boundaries`（488 unsupported）、`planner/core/partition_pruner`（317）、`planner/core/casetest/partition/partition_pruner`（209）、`executor/partition/partition_with_expression`（151）、`ddl/db_partition`（134）、`executor/partition/write`（87）、`ddl/reorg_partition`（80）、`table/partition`（52）、`planner/core/integration_partition`（50）、`ddl/partition`（48）、`executor/partition/table`（45）、`planner/core/casetest/partition/integration_partition`（32）、`executor/partition/issues`（28）、`executor/index_lookup_pushdown_partition`（17）等核心测试文件。
   - 同时上述测试文件中因 `SET @@tidb_partition_prune_mode = 'dynamic'/'static'/default` 被原型拒绝产生的 `b_set_rejected` 超过 110 条。
2. **范围边界（仅动态裁剪模式；静态模式与全局索引显式拦截在 `open()` 之前）**：
   - **纳入本 spec**：**动态分区裁剪模式**（`tidb_partition_prune_mode = 'dynamic'`，TiDB v8.5.8 默认值）下全部 6 种分区类型（`RANGE`、`RANGE COLUMNS`、`HASH`、`KEY`、`LIST`、`LIST COLUMNS`，含 `DEFAULT` 分区、`MAXVALUE`、`NULL`、单调函数如 `UNIX_TIMESTAMP`/`TO_DAYS`/`TO_SECONDS`/`YEAR`/`MONTH`、`PARTITION (p0, ...)` 显式分区选择）、`EXPLAIN` / **Plan Digest** / Binary Plan、`TableReader` / `IndexReader` / `IndexLookUp` / `PointGet` / `BatchPointGet`（含预处理计划缓存与 `keepOrder` 跨分区归并排序），以及 `PART4` 的 `IndexJoin` 分区表内表。
   - **明确不纳入本 spec（且必须在 `open()` 之前拦截，杜绝执行启动后回退）**：
     - **静态分区裁剪模式（例外 B1，`EXC.B`）**：`tidb_partition_prune_mode = 'static'` / `'static-only'`（无论来自 `SET` 还是 `/*+ SET_VAR(tidb_partition_prune_mode='static') */`），以及表无全局统计信息且 `tidb_skip_missing_partition_stats = OFF`（且 `Fix44262` 未开启）触发 Go 退化到静态模式的情形。静态模式为废弃路径，不移植 `PartitionProcessor` 的 17 个静态重写函数（407 行 Go），在规划阶段（`buildDataSource` → `PartitionProcessorBoundary` 及 `TryFastPlan`）返回 `blocked("EXC.B", "static partition pruning mode (B1)")`（`open()` 之前）。
     - **全局索引（`IndexInfo.Global == true`）**：在 `FindBestTask`（`convert_candidates` 走唯一全局索引转 `PointGet`/`BatchPointGet` 前以及 `add_selection_condition_for_global_index`）、`TryFastPlan`（`PointGet`/`BatchPointGet`）与 `ExecutorBuilder`（通过共享辅助 `check_no_global_index` 覆盖 `build_index_reader` / `build_index_look_up_reader` / `build_point_get` / `build_batch_point_get` / `prepare_index_join_inner`）均于 `open()` 之前返回 `blocked("D09.12", "global index on partitioned table")`，不静默跳过全局索引路径以免与 Go 产生计划差异。
     - **其余未移植读/写路径**：`IndexMergeReader`（`D12.11`，已在 `ExecutorBuilder` 拦截于 `open()` 之前）、TiFlash/MPP 分区扫描（`DEF.MPP`，维持 `blocked-by:DEF.MPP` 并按 R62 触发 TiKV 重规划）、`FOR UPDATE` / `UnionScan` / 写路径与 DDL（`X`，`partition.go` 的 13 个写路径/DDL 重组/仅测函数永久豁免）、部分索引约束检查 `pkg/planner/core/partidx/check_constraint.go`（7 函数 193 行，在 tracker 中因目录名 `partidx` 被归入 `D09.12`，与表分区无关，不纳入 A3）。
3. **四步垂直切片方案（`PART1` → `PART4`）**：
   - **`PART1`（`D06.4` 分区表抽象与分区表达式层 + `D08.2`/`D09.2` `BuildSimpleExpr` 钩子）**：先在 `tidb-expression` / `tidb-planner` 打通无计划简单表达式构造回调（`ParseSimpleExpr` / `ParseSimpleExprWithTableInfo` + `buildSimpleExpr`），在 `tidb-infoschema` 移植 `pkg/table/tables/partition.go` 全部 77 个读路径函数（1,379 行 Go），并扩展 `InfoSchemaLookup` 提供共享 `TableRef`（零拷贝遵循 N13）。边界桩变化：`scripts/stub_ratchet.tsv` **`-7`**（`infoschema -5`、`planner -2`），`tidb-rs-tracker/data/stubs.tsv` **`-5`**（`infoschema -4`、`planner -1`）。
   - **`PART2`（`D09.12` 动态分区裁剪引擎 + 规划器 / `EXPLAIN` / Plan Digest / 路由器 `open()` 前守卫）**：移植 `partition_prune.go`（2 函数 66 行）与 `rule_partition_processor.go` 动态裁剪子集（55 函数 1,536 行），打通 `buildDataSource`（含 `PARTITION (p...)` 校验与 `ErrUnknownPartition`）、`get_dynamic_access_partition`（`EXPLAIN` 与 Plan Digest）、B1 静态模式守卫与 `try_fast_plan` 临时 `PART3` 前分区守卫（避免非 `ANALYZE` `EXPLAIN` 在 `PART3` 前输出缺少 `partition:...` 的 `PointGet` 计划），并在 `poc-session` 同步 `tidb_partition_prune_mode` 与 `tidb_skip_missing_partition_stats`（避免 `SET` 拒绝导致 Go 静态 vs Rust 动态 EXPLAIN 不一致）。边界桩净变：`scripts/stub_ratchet.tsv` 与 `data/stubs.tsv` 均为 **`0`**（移除 `build_data_source` 与 `get_dynamic_access_partition` `-2`，`PartitionProcessorBoundary` 3 条转 `EXC.B` `0`，`try_fast_plan` 增 `EXC.B` 静态守卫 + `D09.12` 分区守卫 `+2`）。
   - **`PART3`（`D12.1` 分区 `TableReader` / `IndexReader` / `IndexLookUp` + `D10.8`/`D12.1` `PointGet` / `BatchPointGet` 与非 `ANALYZE` `EXPLAIN`）**：在 `crates/executor/src/builder.rs` 补齐 `partitionPruning` / `fullRangePartition` / `getPartitionIDsAfterPruning`（63 行 Go）与共享 `check_no_global_index` 辅助并接入三类读执行器及 `build_{point_get,batch_point_get}`（底层读执行器骨架已就绪）；更新 `Explain::apply_target_build_writes`（`common_plans.rs:630-663`）在非 `ANALYZE` `EXPLAIN` 中对 `PointGetPlan` 执行 `prune_partitions` 并对齐 `BatchPointGetPlan` 的 `is_table_dual` 行为；移除 `point_get_plan.rs` 5 个 `D06.4` 桩并将 `try_fast_plan` 与 `find_best_task::convert_candidates` 收窄为仅拦截全局索引（`index.global`）。边界桩净变：`scripts/stub_ratchet.tsv` **`-7`**（`executor -1`、`planner -6`），`data/stubs.tsv` **`-6`**（`executor -1`、`planner -5`）；一次性解锁绝大部分 **1,155** 条集成测试语句，并在真集群验证 `EXPLAIN`、Plan Digest 与查询结果行与 Go v8.5.8 一致。
   - **`PART4`（`D12.7` + `D12.1` `IndexJoin` 分区表内表）**：移植 `dataReaderBuilder.{partitionPruning, prunePartitionForInnerExecutor}`（66 行 Go）与 `buildIndexRangeForEachPartition` / `getPartitionKeyColOffsets`（60 行 Go），解锁 `IndexJoin` / `IndexHashJoin` / `IndexMergeJoin` 探测分区内表（覆盖约 24 个含 `INL_JOIN` / `INL_HASH_JOIN` 的分区测试文件），`prepare_index_join_inner` 复用 `PART3` 的 `check_no_global_index` 在 `open()` 之前拦截全局索引。边界桩净变：`scripts/stub_ratchet.tsv` 与 `data/stubs.tsv` 均为 **`-4`**（`executor -4`，`crates/executor` 仅余全局索引单点守卫 `check_no_global_index`）。
   - **每个切片的实现 PR 均配对同分支名 `tidb-rs-tracker` PR**（如 `diana/a3-part1-table-expr`、`diana/a3-part2-dynamic-pruning`、`diana/a3-part3-readers-pointget`、`diana/a3-part4-index-join`）。
4. **需要负责人决定的事项（宪章第九条核对）**：**无**。例外 B1（静态分区裁剪不移植，使用时报错）已在 [specs/exceptions/README.md](../exceptions/README.md) 原则同意并登记于 [fences.md](../exceptions/fences.md)；动态裁剪全部行为严格对齐 Go v8.5.8，不引入新的偏差裁定（`rulings.toml` 无新增项）。

---

## 1. Go v8.5.8 行为与现状逐层核对

### 1.1 `D06.4` 分区表与分区表达式层（`pkg/table/tables/partition.go`、`pkg/table/table.go`）

1. **现有 Rust 基础（`crates/infoschema`）**：
   - `crates/infoschema/src/tables/mod.rs:431` 当前仅有 `PartitionedTableStub` 标记（仅检查 `pi.definitions` 非空，不构造分区表达式和物理分区对象）。
   - `crates/infoschema/src/table/mod.rs:250` 的 `PartitionedTable` trait 尚无方法。
2. **Go `table.PartitionedTable` 读路径接口（`pkg/table/table.go:520-529`）**：
   - `GetPartition(pid int64) PhysicalTable`
   - `GetPartitionByRow(ctx expression.EvalContext, r []types.Datum) (PhysicalTable, error)`
   - `GetPartitionIdxByRow(ctx expression.EvalContext, r []types.Datum) (int, error)`
   - `GetAllPartitionIDs() []int64`
   - `GetPartitionColumnIDs() []int64`
   - `GetPartitionColumnNames() []pmodel.CIStr`
   - 以及 `tables.PartitionExpr` 访问方法 `partition_expr(&self) -> Option<&Arc<PartitionExpr>>`（对应 Go `rule_partition_processor.go:129` `partitionTable` 接口与 `point_get_plan.go:1371` 类型断言）。
3. **6 种分区类型与表达式构建（`pkg/table/tables/partition.go:112-1357`）**：
   - **`RANGE`**：`generateRangePartitionExpr` + `dataForRangePruning` + `fixOldVersionPartitionInfo`（兼容旧版本存原始表达式）+ `getRangeLocateExprs` + `ForRangePruning.Compare`（处理有符号/无符号 `compareUnsigned` 与 `MAXVALUE`）。
   - **`RANGE COLUMNS`**：`generateRangePartitionExpr` + `dataForRangeColumnsPruning`（对非常量上界补 `BuildCastFunction` 到分区列类型，按 `colOffsets` 映射多列）+ `ForRangeColumnsPruning.LessThan`。
   - **`HASH`**：`generateHashPartitionExpr`（`ParseSimpleExpr`/`BuildSimpleExpr` 提取 `Expr` 与 `ColumnOffset`）+ `locateHashPartition`（处理 `LINEAR HASH` 兼容、负数取模 `abs(val) % num`、`NULL` 归入分区 0、无符号大整数）。
   - **`KEY`**：`generateKeyPartitionExpr` + `ForKeyPruning.LocateKeyPartition`（按 Go `partition.go:361-377` 对多列编码后取 `crc32.ChecksumIEEE` / 哈希规则取模）+ `GetPartColumnsForKeyPartition`。
   - **`LIST` / `LIST COLUMNS`**：`generateListPartitionExpr` + `ForListPruning.{buildListPruner, buildListColumnsPruner, buildListPartitionValueMap, Clone, LocatePartition, LocatePartitionByRange, locateListPartitionByRow, locateListColumnsPartitionByRow, GetDefaultIdx}` + `ForListColumnPruning.{buildPartitionValueMapAndSorted, RebuildPartitionValueMapAndSorted, buildListPartitionValueMapAndSorted, genConstExprKey, genKey, LocatePartition, LocateRanges, HasDefault}` + `ListPartitionLocation` / `ListPartitionGroup` / `listPartitionLocationHelper`。
     - Go `ForListColumnPruning.sorted` 使用 `github.com/google/btree`（度 32）按 `lessBtreeListColumnItem` 做有序区间扫描；Rust 使用标准库 `BTreeSet` / 有序 `Vec` + 二分（`partition_point`）实现等价 `AscendRange` / `AscendGreaterOrEqual` 语义（L2，无新第三方依赖，且构建后只读共享、无运行期分配）。
   - **显式分区集合包装**：`FindPartitionByName`（`partition.go:2152`，大小写不敏感匹配，未命中返回 `table.ErrUnknownPartition` `1735`）与 `NewPartitionTableWithGivenSets` / `partitionTableWithGivenSets`（`GetPartitionByRow`、`GetAllPartitionIDs`）。
   - **N13 `M-SHARE` 与并发安全**：
     - 每个 `partition` 结构体与父 `partitionedTable` 共享同一份 `Arc<[ColumnRef]>`，不复制列；通过把分区索引列表作为参数传入 `init_table_common_with_indices`，**不修改共享 `TableInfo.Indices`**（兑现 [D06.4 spec §2](../D06.4-table/spec.md) 与 N13 §4 第 4 行）。
     - **遵循 N13 §3 规则 4（禁止子元数据回指父对象）**：Go 中 `partition` 持有父指针 `table *partitionedTable` 仅服务于写路径 `GetPartitionedTable()`，Go v8.5.8 全库读路径对子 `partition` 调用 `GetPartitionedTable()` 的调用点为 0；Rust 中 `Partition` **不存储父 `Arc` 或 `Weak` 指针**，`Partition::get_partitioned_table(&self)` 返回 `None`（`L2 [M-SHARE]`），彻底消除 DDL 轮次间引用环风险。
     - Go 中 `partitionedTable.evalBufferPool`（`sync.Pool` 复用 `*chunk.MutRow`）在 Rust 按 `M-POOL` 改由单次 `locatePartitionCommon` 局部缓冲构造（`Send + Sync`、无锁共享）。
     - `ForListPruning.Clone()` 在 `listPartitionPruner` 需要独立 `LocateExpr` / `Col` 时复制轻量结构体，共享只读 map 与排序表。
4. **写路径 / DDL 重组永久豁免（13 函数，452 行 Go，沿用 D06.4 spec §1.2）**：
   - `partitionedTable.{AddRecord, UpdateRecord, RemoveRecord, CheckForExchangePartition, locateReorgPartition}`、`partitionedTableAddRecord`、`partitionedTableUpdateRecord`、`partitionTableWithGivenSets.{AddRecord, UpdateRecord}`、`dataEqRec`、`checkConstraintForExchangePartition`、`GetReorganizedPartitionedTable`、`PartitionRecordKey`（仅测试导出）。

### 1.2 `D09.2` / `D08.2` 跨层 `BuildSimpleExpr` / `ParseSimpleExpr` 钩子（遵守 N0 分层）

- **分层约束**：`tidb-infoschema`（rank 9）不能依赖 `tidb-planner`（rank 13），但 `pkg/table/tables/partition.go` 构造 `PartitionExpr` 必须调用 `expression.BuildSimpleExpr` / `expression.ParseSimpleExpr`（在 Go 中由 `pkg/planner/core.init()` 注册到 `expression` 包变量）。
- **Rust 承载设计**：
  1. 在 `tidb-expression`（rank 8）扩展已有的 `BUILD_SIMPLE_EXPR` 回调模式（`crates/expression/src/expression.rs:711`）：在 `crates/expression/src/simple_rewriter.rs` 新增通用 `BuildOptions` 与 `register_simple_expr_builder` / `build_simple_expr` / `parse_simple_expr` / `parse_simple_expr_with_table_info`（对应 Go `pkg/expression/simple_rewriter.go:ParseSimpleExpr` 25 行 + `ParseSimpleExprWithTableInfo` 5 行）。
  2. 在 `tidb-planner`（rank 13）移植 `buildSimpleExpr`（`crates/planner/src/core/expression_rewriter.rs:647`，72 行 Go，消除该 `D09.2` 边界桩；通过 `column_infos_to_columns_and_names` 处理 `WithTableInfo`，分区表达式调用方均传 `WithInputSchemaAndNames(schema, names, None)` 不触发 `to_column` 的写路径分支），并提供幂等入口 `tidb_planner::register_expression_hooks()`，在 `tidb-session` / `poc-session` / `tidb-server-bin` 启动或构造会话时注册。
  3. **低层单测兼容（`govec_infoschema.rs`）**：`crates/infoschema/tests/govec_infoschema.rs:795` 在不链接 `tidb-planner` 的 rank-9 单测中对带 `PartitionInfo` 的表调用 `TableFromMeta`。因此 `newPartitionedTable` 在 `BUILD_SIMPLE_EXPR` **已注册**时（全部生产二进制、planner/executor/session/ab 测试）与 Go 完全一致地**立即构造** `PartitionExpr` 并在同一时机报告表达式错误；仅当回调未注册（rank-9 独立单测）时存入 `OnceLock`，延迟到首次调用 `partition_expr()` 时构造。

### 1.3 `D09.12` 动态分区裁剪引擎（`partition_prune.go` + `rule_partition_processor.go`）

1. **统一入口 `PartitionPruning`（`pkg/planner/core/partition_prune.go:29-95`）**：
   - 输入：`(ctx, tbl: &dyn PartitionedTable, conds: &[ExprRef], partition_names: &[CIStr], columns: &[Arc<Column>], names: &[FieldName])`；
   - 返回：`Result<Vec<isize>, Error>`（`vec![FULL_RANGE]` 即 `[-1]` 表示全部非删分区，空 `vec![]` 表示剪枝为空即 `partition:dual`，其余为 `pi.definitions` 的有序下标切片）。
   - 分派逻辑：
     - `PartitionTypeHash | PartitionTypeKey` → `prune_hash_or_key_partition`（`getUsedHashPartitions`、`getUsedKeyPartitions`、`generateHashPartitionExpr`、`getPartColumnsForHashPartition`、`findUsedPartitions`、`convertToIntSlice`、`findByName`）；
     - `PartitionTypeRange` → `prune_range_partition`（当 `len(pi.columns) > 0` 时转入 `prune_range_columns_partition` / `multiColumnRangeColumnsPruner` / `rangeColumnsPruner`；否则使用 `rangePruner` + `makePartitionByFnCol` + `getMonotoneMode` + `pruneUseBinarySearch` + `partitionRangeOR.{union, intersection, simplify}`）→ `convert_to_int_slice` → `handle_dropping_for_range`（处理并发 `DROP PARTITION` 重叠分区与满集归一为 `[FULL_RANGE]`）；
     - `PartitionTypeList` → `prune_list_partition` → `find_used_list_partitions` → `new_list_partition_pruner`（`locatePartition` / `CNF` / `DNF` / `locateColumnPartitionsByCondition` / `detachCondAndBuildRange` 复用已移植的 `D10.4` `DetachCondAndBuildRangeForPartition` / `findUsedListColumnsPartitions` / `findUsedListPartitions`，含 `DEFAULT` 分区语义）；
     - 其他类型兜底返回 `[FULL_RANGE]`。
2. **动态 vs 静态切分（严格遵守 B1）**：
   - `partition_prune.go`（2 函数，66 行）+ `rule_partition_processor.go` 中由 `PartitionPruning` 可达的 **55** 个函数（1,536 行）= **57 函数（1,602 行 Go）** 全部按 L1 移植。
   - `rule_partition_processor.go` 中仅静态模式调用的 **17** 个函数（407 行：`Optimize`、`Name`、`rewriteDataSource`、`prune`、`process{HashOrKey,Range,List}Partition`、`makeUnionAllChildren`、`resolveAccessPaths`、`resolveOptimizeHint`、`checkHintsApplicable`、`checkTableHintsApplicableForPartition`、`appendWarnForUnknownPartitions`、`reconstructTableColNames`、`convertToRangeOr`、`appendMakeUnionAllChildrenTranceStep`、`appendNoPartitionChildTraceStep`）**不移植**，归例外 **B1（`EXC.B`）**。
   - `pkg/planner/core/partidx/check_constraint.go`（7 函数，193 行）为部分索引（partial index）逻辑，与分区表无关，不纳入 A3。

### 1.4 规划器接入、`EXPLAIN`、Plan Digest 与 `PointGet` / `BatchPointGet`（`D09.1` / `D10.2` / `D10.8` / `D10.9` / `D13.1`）

1. **`InfoSchemaLookup` 共享表对象（`crates/planner/src/core/plan_cache_utils.rs`）**：
   - 新增默认方法 `full_table_by_name(&self, schema, table) -> Result<Option<TableRef>, Error>` 与 `full_table_by_id(&self, id) -> Result<Option<TableRef>, Error>`。
   - `Session` / `InfoSchema` 实现直接返回 InfoSchema 中已缓存的 `Arc<dyn Table>`（零拷贝共享 `PartitionExpr`）；mock/测试实现可按需从 `TableInfo` 构造。
   - `DataSource` 增加 `pub table: Option<TableRef>` 字段（对应 Go `DataSource.Table`）。
2. **`PlanBuilder::build_data_source`（`crates/planner/src/core/logical_plan_builder.rs:8132`，对应 Go `:5121-5175`）**：
   - 当 `table_info.get_partition_info().is_some()`：
     1. 检查动态裁剪条件（Go `:5124-5157`）：
        - `is_dynamic_enabled = ctx.vars.is_dynamic_partition_prune_enabled()`（同时覆盖 `SET` 与已生效的 `/*+ SET_VAR(tidb_partition_prune_mode=...) */`）；
        - `global_stats_ready` 查 `StatsHandle::get_physical_table_stats(table_info.id, &table_info).is_analyzed()`；
        - `allow_dynamic_without_stats = fixcontrol::get_bool_with_default(..., Fix44262, ctx.vars.skip_missing_partition_stats)`（注意：在 `SessionVars::new` 默认值与 `DefTiDBSkipMissingPartitionStats = true` 核对一致，防止未跑 sysvar 钩子的单元测试误退静态）；
        - 若 `!is_dynamic_enabled || !ctx.vars.stmt_ctx().use_dynamic_prune_mode || (!global_stats_ready && !allow_dynamic_without_stats)`：按 Go 置 `FlagPartitionProcessor` 并将 `stmt_ctx.use_dynamic_prune_mode = false`（若 `is_dynamic_enabled` 则追加 `"disable dynamic pruning due to %s has no global stats"` 警告），随后在逻辑优化器 `PartitionProcessorBoundary` 返回 `blocked("EXC.B", "static partition pruning mode (B1)")`（`open()` 之前！）。
     2. 校验显式 `PARTITION (p0, p1)`：逐项调用 `tables::find_partition_by_name(&table_info, &name.l)`，未知分区名直接返回 Go 原生 `ErrUnknownPartition`（`1735`，不回退）；若 `tn.partition_names` 非空则用 `NewPartitionTableWithGivenSets` 包装并记录 `ds.partition_names`。
     3. 保持 `R29` 单点 `SELECT` 权限登记（`logical_plan_builder.rs:8210`）与 `get_possible_access_paths` 不变。
   - 当非分区表带 `PARTITION (...)`：已有 `ErrPartitionClauseOnNonpartitioned`（`1747`）保持不变。
3. **`EXPLAIN`、Plan Digest 与 Binary Plan（`D10.9` `access_object.rs` / `explain.rs` / `encode.rs`）**：
   - `DynamicPartitionAccessObject`（`partition:all` / `partition:dual` / `partition:p0,p1`）与 `DynamicPartitionAccessObjects`（`to_string`、`normalized_string`、`set_into_pb`）已在 `crates/planner/src/core/access_object.rs:36-120` 完整移植；
   - `PhysicalTableReader` / `PhysicalIndexReader` / `PhysicalIndexLookUpReader` 的 `access_object()` 已接入 `get_dynamic_access_partition`，且 `PhysPlanPartInfo` 已在 `find_best_task.rs` / `exhaust_physical_plans.rs` / `task_base.rs` / `task.rs` 全链路透传；
   - 仅需在 `get_dynamic_access_partition`（`access_object.rs:418`，对应 Go `access_object.go:380-420`）移除 `D09.12` 桩，通过 `sctx.is.full_table_by_id(tbl_info.id)` 获取 `PartitionedTable` 并调用 `PartitionPruning`，按 Go 规则填充 `all_partitions` / `partitions`（名称排序与顺序严格按 `pi.definitions[idx].name.o`，错误记录到 `obj.err`）。
   - `NormalizePlan`（`crates/planner/src/core/encode.rs`）经由 `explain.rs:76,216` 调用 `access_object().normalized_string()`，自动将动态分区访问对象纳入 **Plan Digest**，与 Go v8.5.8 逐字符一致。
   - **非 `ANALYZE` `EXPLAIN` 对 `PointGet`/`BatchPointGet` 的特殊路径**：Go `executorBuilder.buildExplain`（`pkg/executor/builder.go:1354`）总是先调用 `b.build(v.TargetPlan)`，从而在 `EXPLAIN` 时就执行 `PointGetPlan.PrunePartitions` / `BatchPointGetPlan.PrunePartitionsAndValues` 填入 `PartitionIdx`/`PartitionIdxs`（使 `PointGetPlan.AccessObject` 输出 `partition:<name>` 或 `partition:dual`）。而 `tidb-rs` 的 `ExecutorBuilder::build_explain`（`crates/executor/src/builder.rs:1091-1111`）在 `!v.analyze` 时跳过 `self.build`，改为调用 `Explain::apply_target_build_writes`（`crates/planner/src/core/common_plans.rs:630-663`），当前既未对 `PointGetPlan` 执行分区裁剪，也在 `BatchPointGetPlan.is_table_dual == true` 时跳过写回。因此：
     - **`PART2`**（`PART3` 合并前）：在 `try_fast_plan` 中对分区表先拦 `EXC.B` 静态模式，再以 `blocked("D09.12", ...)` 拦截分区表快速路径，确保 `PART2` 期间 `EXPLAIN SELECT * FROM partitioned_t WHERE pk = 1` 在 `open()` 前停止，不会吐出缺少 `partition:...` 的错误 `EXPLAIN`；
     - **`PART3`**：扩展 `Explain::apply_target_build_writes`（按 N1 用 `make_mut_plan` 在副本上执行），补齐 `PointGetPlan::prune_partitions` 与 `BatchPointGetPlan`（含 `is_table_dual`）的裁剪写回，与 Go `buildExplain` 的 `EXPLAIN` 文本及 Plan Digest 完全一致。
4. **`PointGetPlan` 与 `BatchPointGetPlan`（`D10.8` `point_get_plan.rs` & `find_best_task.rs:1958`）**：
   - 现有 `crates/planner/src/core/point_get_plan.rs` 已有 5 个 `D06.4` 桩（`prune_partitions`、`get_partition_idxs`、`prune_partitions_and_values`、`new_batch_point_get_plan`、`get_hash_or_key_partition_column_name`），`find_best_task.rs:1958` 有 1 个 `D09.12` 桩（`convert_candidates`），而 `crates/executor/src/{point_get.rs, batch_point_get.rs}` 的分区读取骨架（`partition_def_idx`、`match_partition_names`、`plan_phys_ids`、N1 共享计划只读克隆裁剪）均已提前写好。
   - **严格对齐 Go v8.5.8 `TryFastPlan` 语义（`pkg/planner/core/point_get_plan.go:941, 1346, 1516, 1603`、`pkg/planner/optimize.go:250`）**：
     - `TryFastPlan` 本身不返回错误、不调用 `FindPartitionByName`，也不检查分区全局统计信息（缺统计退静态仅发生在 `PlanBuilder.buildDataSource`）；
     - `tryWhereIn2BatchPointGet`（`:1346`）在 `len(tblName.PartitionNames) > 0` 时返回 `nil`，回退到 `PlanBuilder.buildDataSource`（从而正常触发 `1735`/`1747`）；
     - `tryPointGetPlan`（`:1516, :1603`）保留 `PartitionNames`，未知分区名在 `PointGetPlan::prune_partitions`（`:432-439`）命中 `!isInExplicitPartitions(...)` 转 `TableDual`（0 行无错误），非分区表因 `pi == nil` 直接走点查（不报 `1747`）。`tidb-rs` 严格按 Go 语义移植，不自行在 `try_fast_plan` 报错 `1735`/`1747`。
   - **`PART3` 补齐与 `open()` 前全局索引守卫**：
     - 补齐 `point_get_plan.rs` 5 处 `D06.4` 桩（`GetPartitionIdxByRow` + 非 binary collation 回退范围检查 + `PartitionExpr` 校验 + `TableDual` 空分区返回）；
     - 将 `try_fast_plan`（`PointGet`/`BatchPointGet`）与 `find_best_task::convert_candidates`（`crates/planner/src/core/find_best_task.rs:1958`，唯一全局索引在 CBO 中转 `PointGet`/`BatchPointGet` 后直接 `continue` 跳过 `add_selection_condition_for_global_index`）均保留 `index.global` → `blocked("D09.12", "global index on partitioned table")` 守卫，同时在 `ExecutorBuilder::build_{point_get,batch_point_get}` 调用共享 `check_no_global_index` 兜底（防止 `PointGetPlan::prune_partitions` 在 `i.global` 上返回 `Ok(false)` 绕过拦截）。
5. **计划缓存（`D13.1`）**：
   - `plan_cacheable_checker.rs:896-913` 已完整移植动态分区可缓存判定（静态模式或 `Fix33031` 不可缓存，动态模式可缓存），`plan_cache_utils.rs:1284` 已将 `partition_prune_mode` 纳入缓存键，`plan_cache_rebuild.rs` 已含 `Fix33031` 检查；`PART3` 通过 `PREPARE`/`EXECUTE` 跨不同分区参数实测验证同一缓存计划对不同参数动态裁剪到不同分区且 `EXPLAIN`/结果行正确。

### 1.5 执行器读路径接入（`D12.1` + `D12.7`）

1. **现有 Rust 读执行器基础（已就绪，无需重写内核）**：
   - `tidb-kv`：`PartitionHandle`、`HandleMap` 分区映射、`KeyRanges`（`NewPartitionedKeyRanges`、`ForEachPartitionWithErr`）已全量 L1 移植。
   - `tidb-store::distsql`：`PartitionHandlesToKVRanges`、`RequestBuilder::{set_partition_key_ranges, set_partitions_and_handles}`、`select_result` 归并排序已移植。
   - `tidb-executor`：`TableReaderExecutor`（`kv_range_builder`、`by_items`、`update_executor_table_id`）、`IndexReaderExecutor`（`partitions`、`build_kv_ranges_for_index_reader`）、`IndexLookUpExecutor`（`partition_table_mode`、`pruned_partitions`、`partition_range_map`、`need_partition_handle`、`tbl_scan_idx_for_rewrite_partition_id`、`work_task.partition_table`）、`KvRangeBuilderFromRangeAndPartition`、`PointGetExecutor`、`BatchPointGetExecutor` 的核心数据结构均已就位。
2. **`PART3`（`D12.1` `crates/executor/src/builder.rs`）**：
   - 移植 3 个辅助函数：`partitionPruning`（34 行）、`fullRangePartition`（3 行）、`getPartitionIDsAfterPruning`（26 行），并定义单点共享辅助 `fn check_no_global_index(index: &IndexInfo) -> Result<(), Error>`（`+1` `D09.12` 桩，供 `build_index_reader`、`build_index_look_up_reader`、`build_point_get`、`build_batch_point_get` 以及 `PART4` 的 `prepare_index_join_inner` 共同调用，确保所有全局索引在 `open()` 之前拦截且不引入重复桩行）。
   - **`build_table_reader`（Go `builder.go:3885-3919`）**：移除 `D09.12` 动态桩；调用 `partition_pruning` → 若 `partitions.is_empty()` 返回 `TableDualExec`（0 行、0 KV 请求）；否则按 `GetPhysicalID()` 升序排序并挂接 `KvRangeBuilderFromRangeAndPartition { partitions }`。
   - **`build_index_reader`（Go `builder.go:4120-4151`）**：先调用 `check_no_global_index(&is.index)?`（`open()` 之前）；否则移除动态桩，调用 `partition_pruning` 写入 `ret.partitions = partitions`。注意当 `partitions.is_empty()` 时，确认 `IndexReaderExecutor::open` 与 Go `distsql.go:338` 一致（若不发无效逻辑表 ID 请求则更佳或与 Go 一致返回 0 行，须有 `partition:dual` 单测与真集群测试覆盖）。
   - **`build_index_look_up_reader`（Go `builder.go:4385-4417`）**：先调用 `check_no_global_index(&is.index)?`（`open()` 之前）；否则移除动态桩，调用 `partition_pruning` 设置 `ret.partition_table_mode = true`、`ret.pruned_partitions = partitions`（并在 `build_table_req` 仅对静态 `ts.is_partition().0` 保留静态拦截，动态模式 `ts.is_partition().0 == false` 不触发该分支，实际表扫物理 ID 由 `tableWorker` 通过 `work_task.partition_table` / `PartitionHandle` + `UpdateExecutorTableID` 设置）。
   - **`build_point_get` / `build_batch_point_get`**：当 `tbl_info.get_partition_info().is_some()` 且 `index_info` 存在时调用 `check_no_global_index(index_info)?`（`open()` 之前）。
3. **`PART4`（`D12.7` + `D12.1` `IndexJoin` 分区内表）**：
   - 在 `crates/executor/src/builder.rs` 移植 `dataReaderBuilder.{partitionPruning, prunePartitionForInnerExecutor}`（66 行）与 `buildIndexRangeForEachPartition` / `getPartitionKeyColOffsets`（60 行），并接入 `prepare_index_join_inner` 与 `build_{table,index,index_look_up}_reader_for_index_join`（移除 4 个 `D09.12` 桩；`prepare_index_join_inner` 调用共享 `check_no_global_index` 在 `open()` 之前拦截全局索引内表，不新增桩行）。
   - 在 `PART4` 合并前，`prepare_index_join_inner`（`builder.rs:4094-4126`）已经在 `open()` 之前拦截所有分区表内表的 `IndexJoin`，保证 `PART2`/`PART3` 期间绝无 `open()` 后回退。

### 1.6 路由器安全边界与系统变量同步（`open()` 前拦截矩阵）

**核心不变量**：任何不支持的分区特性都**必须**在执行器 `open()` 之前返回 `Blocked`（或在语法/规划期直接返回 Go 原生 SQL 错误如 `1735`/`1747`），绝不允许在 `open()` 之后触发 `Blocked` 回退或 `"VS1 router bug"`。

| 不支持特性 / 场景 | 拦截位置（全部位于 `open()` 之前） | 返回行为（Strict / Fallback） |
|---|---|---|
| `tidb_partition_prune_mode = 'static'` / `'static-only'`（`SET` 或 `/*+ SET_VAR(...) */`） | `PlanBuilder::build_data_source` → `PartitionProcessorBoundary`；`try_fast_plan`（`PointGet`/`BatchPointGet`） | `blocked("EXC.B", "static partition pruning mode (B1)")`（`1235` / 回退原型返回 `1235`，`ab` 计为 `unsupported`，0 mismatch） |
| 无全局统计信息且 `tidb_skip_missing_partition_stats = OFF`（且 `Fix44262` 关闭） | `PlanBuilder::build_data_source`（`logical_plan_builder.go:5130-5156`）设 `FlagPartitionProcessor` + `use_dynamic_prune_mode = false` → `PartitionProcessorBoundary`（注：Go `TryFastPlan` 不检查全局统计也不发该警告） | 同上 `blocked("EXC.B", ...)`，附加 Go 警告（`open()` 之前） |
| 全局索引（`IndexInfo.Global == true`） | `find_best_task::{convert_candidates, add_selection_condition_for_global_index}`；`try_fast_plan`；`builder::check_no_global_index`（被 `build_{index_reader,index_look_up_reader,point_get,batch_point_get}` 与 `prepare_index_join_inner` 共享调用） | `blocked("D09.12", "global index on partitioned table")`（`open()` 之前） |
| 分区表快速路径 `PointGet`/`BatchPointGet`（仅 `PART2` 过渡期，`PART3` 解除） | `try_fast_plan`（`point_get_plan.rs`） | `blocked("D09.12", ...)`（`open()` 之前，确保非 `ANALYZE` `EXPLAIN` 在 `PART3` 前不输出错误计划） |
| `IndexJoin` 分区表内表（`PART4` 合并前） | `builder::prepare_index_join_inner`（`builder.rs:4094-4126`） | `blocked("D09.12", ...)`（`open()` 之前；`PART4` 后支持，仅保留 `check_no_global_index` 拦截全局索引） |
| `IndexMerge` 分区表 | `builder::build_index_merge_reader` | `blocked("D12.11", ...)`（`open()` 之前） |
| TiFlash / MPP 分区表扫描 | `PhysicalTableScan::to_pb` / `buildKVReqForPartitionTableScan` | `blocked("DEF.MPP", ...)`（`open()` 之前；符合条件时按 R62 重规划为 TiKV 路径） |
| 未知分区名 `PARTITION (no_such_p)`（常规查询与 `BatchPointGet` 回退路径） | `PlanBuilder::build_data_source`（`tables::find_partition_by_name`；`tryWhereIn2BatchPointGet` 遇 `PartitionNames` 返 `nil` 回退到此） | Go 原生 `ErrUnknownPartition`（`1735`），**不回退**（非 `Blocked`） |
| 未知分区名 `PARTITION (no_such_p)`（单行 `PointGet` 快速路径，Go `point_get_plan.go:432-439`） | `PointGetPlan::prune_partitions`（`!isInExplicitPartitions` → `TableDual`） | 与 Go v8.5.8 一致返回 0 行（`partition:dual`），**不报 1735 也不回退** |
| 非分区表使用 `PARTITION (p0)`（常规查询与 `BatchPointGet` 回退路径） | `PlanBuilder::build_data_source`（单行 `PointGet` 与 Go `point_get_plan.go:357` 一致跳过分区检查） | Go 原生 `ErrPartitionClauseOnNonpartitioned`（`1747`），**不回退** |

- **`poc-session` 系统变量同步（`PART2`）**：
  - 将 `tidb_partition_prune_mode` 与 `tidb_skip_missing_partition_stats` 加入 `crates/poc/session/src/lib.rs` `IGNORED_SYSVARS` 与 `crates/poc/session/src/router/sync.rs` `SYNCED_SYSVARS`。
  - 原因：Go 集成测试（如 `planner/core/partition_pruner.test`、`executor/partition/issues.test`、`executor/partition/partition_boundaries.test`）在同一连接内反复在 `'dynamic'` / `'static'` / `default` 之间切换。同步该变量后，`SET` 不会在原型侧报 `b_set_rejected`，也不会因 Go 切到 `'static'` 而 Rust 仍停留在 `'dynamic'` 产生 `EXPLAIN` mismatch——切到 `'static'` 后的查询会干净命中 B1 `open()` 前拦截，切回 `'dynamic'` 后立即走新栈并完全匹配 Go。
  - `crates/poc/session/src/router/precheck.rs` 已经放行带 `partition_names` 的 `TableName`，无需额外放宽写/锁语句约束。

---

## 2. Crate 分层与模块布局核对（`layers.toml`）

| 改动点 | 目标 crate | 依赖方向核对（`layers.toml`） |
|---|---|---|
| `BuildOptions`、`register_simple_expr_builder`、`build_simple_expr`、`parse_simple_expr`、`parse_simple_expr_with_table_info` | `tidb-expression`（rank 8） | 无新增依赖（已依赖 `tidb-parser`/`tidb-sessionctx`） |
| `tables/partition.rs`、`PartitionedTable` trait 方法、`new_partitioned_table`、`FindPartitionByName`、`NewPartitionTableWithGivenSets` | `tidb-infoschema`（rank 9） | 无新增依赖（已依赖 `tidb-expression`/`tidb-sessionctx`/`tidb-tablecodec`/`tidb-codec`/`tidb-chunk`/`tidb-model`/`tidb-types`/`tidb-parser`） |
| `buildSimpleExpr`、`register_expression_hooks`、`partition_prune.rs`、`rule_partition_processor.rs`、`InfoSchemaLookup::full_table_*`、`build_data_source`、`get_dynamic_access_partition`、`point_get_plan.rs`、`find_best_task.rs`、`Explain::apply_target_build_writes` | `tidb-planner`（rank 13） | 无新增依赖（已依赖 `tidb-infoschema`/`tidb-expression`/`tidb-statistics`/`tidb-sessionctx`） |
| `partitionPruning`、`fullRangePartition`、`getPartitionIDsAfterPruning`、`check_no_global_index`、`buildIndexRangeForEachPartition`、`getPartitionKeyColOffsets`、`build_{table,index,index_look_up}_reader`、`build_{point_get,batch_point_get}`、`prepare_index_join_inner`、`dataReaderBuilder` | `tidb-executor`（rank 14） | 无新增依赖（已依赖 `tidb-planner`/`tidb-infoschema`/`tidb-store`/`tidb-kv`） |
| 启动注册 `tidb_planner::register_expression_hooks()`、`InfoSchemaLookup::full_table_*` 实现 | `tidb-session`（rank 15） | 无新增依赖 |
| `IGNORED_SYSVARS`/`SYNCED_SYSVARS` 增补 `tidb_partition_prune_mode` 与 `tidb_skip_missing_partition_stats`、路由器端到端与 `open()` 前守卫测试 | `poc-session`（legacy） | 无新增依赖 |

---

## 3. 函数清单与边界桩变化（按切片精确核算）

全部行数来自 `tidb-rs-tracker/data/go_funcs.tsv`。下文同时分别核算两种计数口径（基线为当前 `main`：`scripts/stub_ratchet.tsv` 408 行命中，含 `infoschema 15` / `planner 236` / `executor 103` 且计入 `EXC.B`；`tidb-rs-tracker/data/stubs.tsv` 287 条去重 `(file, symbol, block)` 行）：

### 3.1 `PART1`：`D06.4` 分区表层 + `D08.2`/`D09.2` `BuildSimpleExpr` 钩子

- **新增函数（80 个，1,481 行 Go）**：
  - `D06.4` `pkg/table/tables/partition.go`（**77 函数，1,379 行**）：除 §1.1 所列 13 个写路径/DDL 重组/仅测豁免函数（452 行）外全部读路径与分区表达式函数（`newPartitionedTable`、`initPartition`、`NewPartitionExprBuildCtx`、`newPartitionExpr`、`partition.GetPhysicalID`、`partition.GetPartitionedTable`（`L2 [M-SHARE]` 返回 `None`，见 §1.1 N13 §3 规则 4）、`partitionedTable.{GetPartitionedTable,PartitionExpr,GetPartitionColumnIDs,GetPartitionColumnNames,GetPartition,getPartition,GetPartitionByRow,GetPartitionIdxByRow,GetAllPartitionIDs,locatePartitionCommon,locatePartitionIdx,locatePartition,locateRangePartition,locateRangeColumnPartition,locateHashPartition}`、`PartitionExpr.{GetPartColumnsForKeyPartition,locateListPartition}`、`partitionTableWithGivenSets.{GetPartitionByRow,GetAllPartitionIDs}`、`NewPartitionTableWithGivenSets`、`FindPartitionByName`、`parseExpr`、`parseSimpleExprWithNames`、`compareUnsigned`、`initEvalBufferType`、`initEvalBuffer`、`ForRangePruning.Compare`、`dataForRangePruning`、`fixOldVersionPartitionInfo`、`rangePartitionExprStrings`、`dataForRangeColumnsPruning`、`generate{Range,Hash,Key,List}PartitionExpr`、`getRangeLocateExprs`、`getColumnsOffset`、`findIdxByColUniqueID`、`extractPartitionExprColumns`、`ForKeyPruning.LocateKeyPartition`、`ForListPruning.*`（10 函数）、`ForListColumnPruning.*`（8 函数）、`btreeListColumnItem` / `ListPartitionLocation` / `ListPartitionGroup` / `listPartitionLocationHelper` 辅助（12 函数））。
  - `D08.2` `pkg/expression/simple_rewriter.go`（**2 函数，30 行**）：`ParseSimpleExpr`（25 行）、`ParseSimpleExprWithTableInfo`（5 行）。
  - `D09.2` `pkg/planner/core/expression_rewriter.go`（**1 函数，72 行**）：`buildSimpleExpr`。
- **边界桩变化**：
  - `scripts/stub_ratchet.tsv` **`-7`**（`408 → 401`）：`infoschema` **`-5`**（`15 → 10`，含 `PartitionedTableStub::check_record_prefix` 中的 `blocked-by:D09.12` 字符串与 `embed_table_common!` `get_partitioned_table` 桩注释更新为 `// glue: embedded TableCommon.GetPartitionedTable`）、`planner` **`-2`**（`236 → 234`，`build_simple_expr` 原含注释与单行 `blocked("D09.2", ...)` 两行命中）；
  - `tidb-rs-tracker/data/stubs.tsv` **`-5`**：`infoschema` **`-4`**（`PartitionedTableStub`、`new_partitioned_table`、`partitioned`、`get_partitioned_table`）、`planner` **`-1`**（`build_simple_expr`）。

### 3.2 `PART2`：`D09.12` 动态分区裁剪 + 规划器 / `EXPLAIN` / Plan Digest / 路由器守卫

- **新增函数（57 个，1,602 行 Go）**：
  - `D09.12` `pkg/planner/core/partition_prune.go`（**2 函数，66 行**）：`PartitionPruning`、`handleDroppingForRange`。
  - `D09.12` `pkg/planner/core/rule_partition_processor.go` 动态裁剪子集（**55 函数，1,536 行**）：
    - Hash / Key（8）：`generateHashPartitionExpr`、`getPartColumnsForHashPartition`、`PartitionProcessor.{getUsedHashPartitions,getUsedKeyPartitions,getUsedPartitions,findUsedPartitions,convertToIntSlice,pruneHashOrKeyPartition}`；
    - List / List Columns（11）：`newListPartitionPruner`、`listPartitionPruner.{locatePartition,locatePartitionByCNFCondition,locatePartitionByDNFCondition,locatePartitionByColumn,locateColumnPartitionsByCondition,detachCondAndBuildRange,findUsedListColumnsPartitions,findUsedListPartitions}`、`PartitionProcessor.{findUsedListPartitions,pruneListPartition}`；
    - Range / Range Columns 与区间集合（36）：`PartitionProcessor.{findByName,pruneRangePartition,pruneRangeColumnsPartition}`、`lessThanDataInt.{length,compare}`、`fullRange`、`partitionRangeOR.{intersectionRange,Len,Less,Swap,union,simplify,intersection}`、`intersectionRange`、`makePartitionByFnCol`、`minCmp`、`maxCmp`、`multiColumnRangeColumnsPruner`、`partitionRangeForCNFExpr`、`partitionRangeForExpr`、`rangePruner.{partitionRangeForExpr,fullRange,extractDataForPrune}`、`partitionRangeForOrExpr`、`partitionRangeColumnForInExpr`、`partitionRangeForInExpr`、`getMonotoneMode`、`replaceColumnWithConst`、`opposite`、`relaxOP`、`pruneUseBinarySearch`、`makeRangeColumnPruner`、`rangeColumnsPruner.{fullRange,getPartCol,partitionRangeForExpr,pruneUseBinarySearch}`。
  - （不移植：`rule_partition_processor.go` 17 个静态专用函数 407 行归 `EXC.B`；`partidx/check_constraint.go` 7 个部分索引函数 193 行与分区无关。）
- **已有函数升级**：`PlanBuilder::build_data_source`（`D09.1`）、`get_dynamic_access_partition`（`D10.9`）、`PartitionProcessorBoundary`（改用 `EXC.B` B1 静态围栏）、`try_fast_plan`（静态模式 `EXC.B` 守卫 + `PART3` 前分区表 `D09.12` 守卫，覆盖非 `ANALYZE` `EXPLAIN` 与全局索引）、`poc-session` sysvar 同步。
- **边界桩变化**：
  - `scripts/stub_ratchet.tsv` 与 `data/stubs.tsv` 均为 **`0`**（`planner 234 → 234`）：移除 `logical_plan_builder.rs::build_data_source` 与 `access_object.rs::get_dynamic_access_partition` 的 2 条 `D09.12` 桩（`-2`），`PartitionProcessorBoundary` 3 条由 `D09.12` 转为 `EXC.B` 永久桩（`0`），`try_fast_plan` 新增 2 条 `open()` 前守卫（`EXC.B` 静态模式 + `D09.12` 分区表快速路径，`+2`，不突破 234 棘轮基线；`add_selection_condition_for_global_index` 保持拦截全局索引）。

### 3.3 `PART3`：`D12.1` 分区 `TableReader` / `IndexReader` / `IndexLookUp` + `D10.8`/`D12.1` `PointGet` / `BatchPointGet` 与非 `ANALYZE` `EXPLAIN`

- **新增 / 补齐函数**：
  - `D12.1` `pkg/executor/builder.go`（**3 新增函数，63 行**）：`partitionPruning`（34）、`fullRangePartition`（3）、`getPartitionIDsAfterPruning`（26），以及共享辅助 `check_no_global_index`，接入 `build_table_reader`、`build_index_reader`、`build_index_look_up_reader`、`build_point_get`、`build_batch_point_get`。
  - `D10.8` `pkg/planner/core/point_get_plan.go`（**5 已有桩函数转 L1，324 行**）：`PointGetPlan.PrunePartitions`（90）、`BatchPointGetPlan.PrunePartitionsAndValues`（178）、`BatchPointGetPlan.getPartitionIdxs`（27）、`getHashOrKeyPartitionColumnName`（29）及 `new_batch_point_get_plan`；`try_fast_plan` 与 `find_best_task::convert_candidates` 收窄为仅拦截 `index.global`；`Explain::apply_target_build_writes`（`common_plans.rs:630-663`）接入 `PointGetPlan::prune_partitions` 与 `BatchPointGetPlan` 写回。
- **边界桩变化**：
  - `executor`：**`-1`**（`scripts/stub_ratchet.tsv` `103 → 102`，`data/stubs.tsv` 同为 `-1`）：移除 `build_table_reader` 与 `build_index_look_up_reader` 的 2 条 `D09.12` 桩（`-2`；`build_index_reader` 原多行写法未被两处脚本计入），新增单点共享 `check_no_global_index`（`+1`，覆盖全部 5 个执行器入口）；
  - `planner`：`scripts/stub_ratchet.tsv` **`-6`**（`234 → 228`），`data/stubs.tsv` **`-5`**：移除 `point_get_plan.rs` 的 5 条 `D06.4` 桩（`-5`），`try_fast_plan` 的 `D09.12` 桩收窄为全局索引守卫（`0`），`find_best_task::convert_candidates`（原占 2 条棘轮行 / 1 条 `stubs.tsv` 行）收窄为单行全局索引 `D09.12` 守卫（棘轮 `-1`、`stubs.tsv` `0`）；
  - 合计：`scripts/stub_ratchet.tsv` **`-7`**、`data/stubs.tsv` **`-6`**。

### 3.4 `PART4`：`D12.7` + `D12.1` `IndexJoin` 分区表内表

- **新增函数（4 个，126 行 Go）**：
  - `D12.7` `pkg/executor/builder.go`（**2 函数，66 行**）：`dataReaderBuilder.partitionPruning`（8）、`dataReaderBuilder.prunePartitionForInnerExecutor`（58）；
  - `D12.1` `pkg/executor/builder.go`（**2 函数，60 行**）：`buildIndexRangeForEachPartition`（22）、`getPartitionKeyColOffsets`（38）。
- **边界桩变化**：
  - `executor`：**`-4`**（`scripts/stub_ratchet.tsv` `102 → 98`，`data/stubs.tsv` 同为 `-4`）：`prepare_index_join_inner` 复用 `PART3` 的 `check_no_global_index`（`+0`），移除 `partition_pruning`、`prune_partition_for_inner_executor`、`build_index_reader_for_index_join`、`build_index_look_up_reader_for_index_join` 的 4 条 `D09.12` 桩（`crates/executor` 仅余全局索引单点守卫 `check_no_global_index`）。

---

## 4. 验证计划（`govec` + 路由器安全 + 真集群 `EXPLAIN`/Plan Digest/结果行 + `ab integrationtest`）

1. **`govec` 向量（arm64 本地 + amd64 tracker CI 均 0 diff）**：
   - **`PART1`（新增 `partition` 域，由 `crates/planner/tests/govec_partition.rs` 回放以遵守 N0 §6）**：覆盖 `pkg/table/tables/partition.go` 全部 77 个读路径函数、`ParseSimpleExpr` / `ParseSimpleExprWithTableInfo` 与 `buildSimpleExpr`（6 种分区类型的 `TableFromMeta` / `PartitionExpr` 构建、`FindPartitionByName` 大小写与 `1735`、`GetPartitionIdxByRow` / `GetPartitionByRow` / `NewPartitionTableWithGivenSets`、`ForRangePruning.Compare`、`ForListPruning.LocatePartitionByRange`、`ForListColumnPruning.LocateRanges`）；验证 N13 `Arc` 列/索引零拷贝共享（含 `Partition` 无父指针）与 `govec_infoschema.rs` / `govec_table.rs` 低层单测兼容。
   - **`PART2`（扩展 `partition` 域 + 现有规划器向量解冻）**：
     - 现有 `crates/planner/tests/{govec_optdriver, govec_postprocess, govec_findbest, govec_selectbuild}.rs` 中的动态分区向量解除 `D09.12` 跳过并 0 diff 通过（静态模式向量保持命中 `EXC.B`）；
     - 扩展 `partition` 向量域覆盖全部 6 种分区类型裁剪、单调函数（`TO_DAYS`/`UNIX_TIMESTAMP`/`YEAR`/`MONTH`/`TO_SECONDS`）、`IN`/`OR`/`BETWEEN`/`IS NULL`/`AND`、并发 `DROP PARTITION`（`handleDroppingForRange`）、`PARTITION (p0, p1)` 交集、`EXPLAIN`（`partition:all`/`partition:dual`/`partition:p0,p1`）及 **Plan Digest**。
   - **`PART3`（`govec_fastplan` 解冻 + `govec_readexec` 扩展）**：`crates/planner/tests/govec_fastplan.rs` 原 10 条 `D06.4` 分区 `PointGet`/`BatchPointGet` 向量 0 diff 通过；扩展 `govec_readexec` 覆盖分区 `TableReader`/`IndexReader`/`IndexLookUp`/`PointGet`/`BatchPointGet` 及非 `ANALYZE` `EXPLAIN` + Plan Digest。
   - **`PART4`**：覆盖分区内表 `IndexJoin` / `IndexHashJoin` / `IndexMergeJoin` 裁剪与多分区范围构建向量。
2. **路由器 `open()` 前安全测试（`crates/poc/session/src/router/tests.rs`）**：
   - `Fallback` 与 `Strict` 双模式覆盖：
     - `SET @@tidb_partition_prune_mode = 'static'` 后查询分区表 → `open()` 之前拦截（0 post-`open()` fallback）；
     - `/*+ SET_VAR(tidb_partition_prune_mode='static') */` 提示查询分区表 → `open()` 之前拦截；
     - `SET @@tidb_skip_missing_partition_stats = OFF` 查询未分析分区表（走 `buildDataSource` 路径）→ `open()` 之前拦截；
     - 含全局索引的分区表查询（`IndexScan` / `IndexLookUp` / CBO `convert_candidates` 唯一全局索引 `PointGet`/`BatchPointGet` / `try_fast_plan` / `IndexJoin`）→ `open()` 之前拦截；
     - 常规查询及 `BatchPointGet` 回退路径的未知分区名 `PARTITION (no_such_p)` → 直接返回 `1735`（`Engine::New`，不回退）；非分区表 `PARTITION (p0)` → 直接返回 `1747`（不回退）；
     - 单行 `PointGet` 快速路径对分区表 `PARTITION (no_such_p)` → 与 Go v8.5.8 一致返回 0 行（`TableDual` / `partition:dual`），不报错也不回退；
     - `PART2` 期间 `EXPLAIN SELECT * FROM partitioned_t WHERE pk = 1` 在 `open()` 前拦截；`PART3` 后输出带 `partition:<name>`/`partition:dual` 且与 Go v8.5.8 一致的 `EXPLAIN` 与 Plan Digest。
3. **真集群端到端与 `ab integrationtest`（`PART3` / `PART4` 必过门禁）**：
   - 本地 patched TiKV + Go TiDB v8.5.8 混合集群逐条核对 **EXPLAIN 文本、Plan Digest 与结果行**：
     - 6 种分区类型 `SELECT`、`PARTITION (p0, p1)`、`partition:dual`（空分区结果）、`ORDER BY ... LIMIT` 跨分区归并、`IndexReader`、`IndexLookUp`（含 `keepOrder` 与 `IndexLookUpPushDown`）、`PointGet`、`BatchPointGet`、`PREPARE`/`EXECUTE` 计划缓存跨分区参数复算。
   - 运行 `ab integrationtest` 对照 14 个核心分区测试文件（`executor/partition/*`、`planner/core/partition_pruner`、`planner/core/casetest/partition/*`、`planner/core/integration_partition`、`table/partition`、`ddl/*partition*`、`executor/index_lookup_pushdown_partition`），在 PR 正文逐文件报告实测 `unsupported → match`、`b_set_rejected → match` 与 `mismatch = 0` 结果。

---

## 5. 宪章第九条核对

- **无需负责人新决定**：
  - 静态分区裁剪不移植（例外 B1）已在 [specs/exceptions/README.md](../exceptions/README.md) 获原则同意并于 [fences.md](../exceptions/fences.md) 登记围栏策略；
  - 动态分区裁剪、显式 `PARTITION (...)` 选择、`EXPLAIN`、Plan Digest、`PointGet`/`BatchPointGet` 及分区读执行器均与 Go v8.5.8 L1 对齐，不新增 `docs/testing/rulings.toml` 偏差条目。

---

## 6. `PART5`：分区表 Global Index、`partidx` 部分索引匹配、`plan_to_pb` TiFlash 重标与 `D09.12` 整块收口

`PART1`–`PART4`（`#954`/`#958`/`#960`/`#963` 与 `tracker#239/#241/#243/#245`）已将 `D09.12` 的 57 个动态分区裁剪函数、17 个静态 `EXC.B` 豁免及非全局索引读路径全部合入，但 `D09.12` 仍未收口入 `blocks_done.tsv`，原因有四项：
1. `PART2` 的 57 个函数尚未在 tracker `block_parts.tsv`/`part_funcs.tsv` 中回填；
2. 分区表 **Global Index** 仍在规划器与执行器被 4 处 `blocked-by:D09.12` 守卫拦截；
3. 归属 `D09.12` 的 **`pkg/planner/core/partidx/check_constraint.go`**（7 函数，193 函数行 / 232 文件行）尚未移植（并阻塞了 `DataSource.CheckPartialIndexes` / `CheckPartialIndexByFilters`）；
4. `crates/planner/src/core/plan_to_pb.rs:309` 的 TiFlash 分区表扫描桩（`partitionTableScanToPBForFlash`）仍挂着历史 `D09.12` 标签。

`PART5` 以**单 PR、两提交**完成上述四项收口（预计改动 ~600–800 行，若实现超出 ~1,200 行则拆分为 Global Index 与 `partidx`+收口两个 PR）：
- **Commit 1**：分区表 Global Index（规划器 + 执行器全六条读路径 + 解冻 `govec_fastplan` 5 条向量 + 路由器测试更新）；
- **Commit 2**：`partidx/check_constraint.go`（7 函数）+ `DataSource::{CheckPartialIndexes, CheckPartialIndexByFilters}`（2 函数）+ `plan_to_pb.rs:309` 重标 `D10.9` + tracker `PART2`/`PART5` 回填与 `D09.12`（81/81）关块（WIP `-1`）。

### 6.1 分区表 Global Index 端到端路径与 Go v8.5.8 实测核对

#### SQL 建表与共享集群读写路径
- 在 Go TiDB v8.5.8 中，系统变量 `@@tidb_enable_global_index` 默认为 `ON`（已在 `crates/sessionctx/src/variable/sysvar_data.rs:734` 移植，仅控制 DDL 建索引权限）；Go 端支持在分区表上通过 `UNIQUE KEY uk (k) GLOBAL` 与非唯一 `KEY idx (k) GLOBAL` 创建全局索引（写入底层的 `tablecodec` 键以逻辑表 `table.ID` 为前缀，值/键尾部携带行所属物理分区 `PartitionID`）。
- 只读节点 `tidb-rs` 在共享 TiKV 集群上通过 `InfoSchemaV2` 加载带 `IndexInfo.global == true` 的分区表元数据后，全读路径（规划器裁剪与 `_tidb_tid` 过滤下推 → Coprocessor 返回 `ExtraPhysTblID` → 执行器按 `Handle::Partition(pid, handle)` 路由到物理分区回表）与 Go v8.5.8 保持 L1 一致。
- **底层已就绪组件**（无需重写）：
  - `crates/kv/src/key.rs`：`Handle::Partition(PartitionHandle)`、`new_partition_handle`、`HandleMap` 分区句柄哈希与查找；
  - `crates/tablecodec/src/tablecodec.rs`：`decode_index_kv` / `decode_index_handle` / `decode_handle_in_index_key` / `decode_handle_in_index_value` / `split_index_value`（含 `partition_id` 解析）；
  - `crates/store/src/distsql/request_builder.rs`：`set_partitions_and_handles` / `partition_handles_to_kv_ranges`；
  - `crates/planner/src/core/plan_to_pb.rs:409` & `crates/executor/src/builder.rs:4180,4505`：`ExtraPhysTblID`（`-3`）PB 编码与输出列偏移；
  - `crates/executor/src/{point_get.rs:814-834, batch_point_get.rs:412-520}`：`PointGetExecutor`（解码 `split_index_value.partition_id` 并按 `match_partition_names` / `ids_in_ddl_to_ignore()` 过滤）与 `BatchPointGetExec`（解码 `split_index_value.partition_id` 并按 `single_part_id` / `match_partition_names` 过滤，对应 Go `batch_point_get.go:330-350`）均已按 Go L1 实现物理分区回表。

#### 规划器改动（移除 3 处 `D09.12` 桩）
1. **`PhysicalIndexScan::add_selection_condition_for_global_index`**（`crates/planner/src/core/find_best_task.rs:3413`，对应 Go `find_best_task.go:2779-2850`，~70 行）：
   - 传入 `ctx: &PlanCtx<'_>`；从 `self.schema()` 找到 `ExtraPhysTblID` 列（找不到返回错误，与 Go 一致）；若 `phys_plan_part_info` 为 `None` 或 `ds.table` / `get_partitioned_table()` 为 `None`，返回显式错误（正常 SQL 规划路径下不可达；相较 Go 未判空直接解引用为防御性非 panic 差异，在代码注释中标明 `L2`）；
   - 调用已移植的 `partition_pruning(ctx, pt, &part_info.pruning_conds, &part_info.partition_names, &part_info.columns, &part_info.column_names)`：
     - `idx_arr == [FULL_RANGE]`：向 `args` 追加 `p_info.ids_in_ddl_to_ignore()`（并置 `need_not = true`）；
     - `idx_arr.is_empty()`：向 `args` 追加 `-1`；
     - 其余情形：按 `p_info.definitions[idx].id`（过滤掉 `ids_in_ddl_to_ignore()`）向 `args` 追加分区 ID；
   - **对齐 Go `if len(args) == 1 { return conditions, nil }` 规则**（同时覆盖 `FULL_RANGE` 且 `ids_in_ddl_to_ignore()` 为空，以及裁剪子集内所有分区均位于 `ids_in_ddl_to_ignore()` 的情形，确保绝不构造无参数的 `in(_tidb_tid)`）；否则构造 `In(_tidb_tid, args[1..]...)`（`need_not` 时包一层 `UnaryNot`）并追加至 `index_conds`（由调用方 `convert_to_partial_index_scan` 与 `add_pushed_down_selection` 下推至 TiKV Coprocessor 的 `Selection`）。
2. **`convert_candidates`**（`crates/planner/src/core/find_best_task.rs:2459-2464`）：移除对 `ds.table_info.get_partition_info().is_some() && path.index.global` 的 `blocked("D09.12", ...)` 守卫，放行 CBO 唯一全局索引转 `PointGet` / `BatchPointGet`（对应 Go `find_best_task.go:1983-1989`）。
3. **`check_partitioned_fast_plan`**（`crates/planner/src/core/point_get_plan.rs:1273-1288`）：移除 `if index_info.is_some_and(|i| i.global)` 分支（仅保留 `EXC.B` 静态模式守卫）；`PointGetPlan::prune_partitions`（`:474`）、`BatchPointGetPlan::prune_partitions_and_values`（`:1008`）与 `check_tbl_index_for_point_plan`（`:2280`，DDL 重组期拒绝全局索引快路径）均已按 Go L1 实现。解冻 `crates/planner/tests/govec_fastplan.rs:56` 的 5 条 `("D09.12", "Point_Get", 5)` 向量并要求 0 diff。

#### 执行器改动（移除 `check_no_global_index` 桩，补齐 4 条执行器接线）
1. **`IndexReader`**（`crates/executor/src/builder.rs:3383, 3422-3439`，对应 Go `builder.go:4133-4140`）：
   - 当 `is.index.global` 为真时，调用已移植的 `get_partition_ids_after_pruning(sctx, pt, v.plan_part_info.as_deref())?` 写入 `ret.partition_id_map`，**不**设置 `ret.partitions`（使 `IndexReaderExecutor` 按基表 `physical_table_id` 扫描全局索引）。
2. **`IndexLookUp`**（`crates/executor/src/builder.rs:3543, 3599-3619`，对应 Go `builder.go:4393-4401`）：
   - 当 `is.index.global` 为真时，写入 `ret.partition_id_map = get_partition_ids_after_pruning(...)`，**不**开启 `partition_table_mode` / `pruned_partitions`（`IndexLookUpShared::need_partition_handle`、`get_handle` 提取 `Handle::Partition`、`build_table_reader_from_handles` 调用 `set_partitions_and_handles` 均已就绪）。
3. **`IndexMerge`**（`crates/executor/src/builder.rs:3692, 3808-3811`、`crates/executor/src/index_merge.rs:140-169, 535-545, 621-651, 1937, 1986-2002`、`crates/executor/src/index_merge_core.rs:660-724`，对应 Go `builder.go:4584-4589`、`index_merge_reader.go:154, 272-273, 1443-1454, 1598-1614`）：
   - `build_index_merge_reader`：在 `ret.has_global_index` 为真时用 `ret.pruned_partitions` 填充 `ret.partition_id_map`；
   - `build_partial_worker_kv_ranges`：当 `is_idx_scan && self.partition_table_mode && indexes[i].global` 时，该子计划扫描目标取基表 `vec![(table.id, table.is_common_handle, 0)]` 而非逐分区 ID；
   - `IndexMergeShared` 与 `IntersectionShardCore`（经 `IntersectionShardCore::new` 透传）均增加 `has_global_index: bool` 与 `partition_id_map: HashMap<i64, usize>`（映射 `physical_id -> pruned_partitions` 下标）；
   - `fetch_loop_intersection`：`if shared.partition_table_mode && !shared.has_global_index`（含全局索引时强制 `worker_cnt = 1`，避免跨分区 handle map 并发竞争），并从 `FetchMsg::Batch` 透传 `task_partition_id = partition_table.as_ref().map(|p| p.get_physical_id())` 至 `IntersectionShardCore::add_task`；
   - `IntersectionShardCore::add_task`：按 Go L1（`index_merge_reader.go:1443-1454`）：当 `has_global_index` 时，若句柄为 `Handle::Partition(ph)` 且 `partition_id_map.get(&ph.partition_id)` 命中 `v`，则路由至对应分区的 `handle_maps_per_worker[v]`（不存在则新建）；若未命中 `partition_id_map`，**不做 `continue`，保持回落到当前任务自身的 `par_tbl_idx` 桶**（L1 对齐 Go）；若为本地索引子计划返回的普通句柄，则以 `Handle::Partition(PartitionHandle::new(task_partition_id, h))` 包装（若 `task_partition_id` 缺失，Go 直接解引用 `task.partitionTable`，Rust 返回显式错误而不静默跳过，避免悄悄丢行），使全局索引与本地索引子计划能在同一分区 map 上精确求交。
4. **`IndexJoin`**（`crates/executor/src/builder.rs:5493, 5522, 6393, 6500`，对应 Go `builder.go:4985-4998, 5055-5069`）：
   - `prepare_index_join_inner`：对 `idx.global && use_dynamic_partition_prune` 的内表 `IndexReader` / `IndexLookUpReader`，跳过 `prepare_index_join_part_state`（保持 `partitions` 空 / `partition_table_mode = false`）并填充 `partition_id_map = get_partition_ids_after_pruning(...)`；
   - `build_index_reader_for_index_join` 与 `build_index_look_up_reader_for_index_join`：当 `is.index.global && use_dynamic_partition_prune` 时，跳过 `prune_partition_for_inner_executor` / `build_index_range_for_each_partition`，直接用基表 ID 构建 `e.ranges` 并打开内表 reader。
5. **移除 `check_no_global_index`**（`crates/executor/src/builder.rs:2949-2957`），同步更新 `crates/poc/session/src/router/tests.rs:6995-7015`、`crates/executor/src/distsql.rs:3885,4870` 与 `crates/executor/src/index_merge.rs:2726` 中原本断言 `blocked-by:D09.12` 的单测，改为验证全局索引规划/构建成功（静态模式 `EXC.B` 守卫保持不变）。

### 6.2 `partidx/check_constraint.go`（7 函数）与 `DataSource.CheckPartialIndexes`（2 函数）

- **范围**：
  - 新增 `crates/planner/src/core/partidx.rs`（`//! go-file: pkg/planner/core/partidx/check_constraint.go`），L1 移植全部 7 个 `D09.12` 函数（193 函数行 / 232 文件行）：`check_constraints`、`exact_match`、`can_be_implied_from_exprs`、`impl_compare_expr`、`impl_is_not_null`、`always_meet_constraints`、`check_is_null_rejected`；
  - 在 `crates/expression/src/util.rs` 补齐 `is_compare_op` / `COMPARE_OP_MAP`（对应 Go `pkg/expression/util.go:791-800`：`LT`/`GE`/`GT`/`LE`/`EQ`/`NE`/`NullEQ`/`In`）；
  - 复用已移植的 `tidb_expression::{parse_simple_expr, split_cnf_items, push_down_not, eliminate_no_precision_loss_cast}` 与 `crate::ranger::{build_column_range, extract_access_conditions_for_column, union_ranges}`，在 `crates/planner/src/core/stats.rs` 与 `crates/planner/src/logicalop/logical_datasource.rs` 完整移植 `DataSource::check_partial_indexes(&mut self, ctx: &PlanCtx<'_>)` 与 `DataSource::check_partial_index_by_filters`（对应 Go `logical_datasource.go:720-805`，83 函数行）：
    - **Rust `PathAliases` 同步关键点**：Rust 中 `ds.all_possible_access_paths` 与 `ds.possible_access_paths` 为两个独立 `Vec<AccessPath>`，且 `stats.rs:181` 的 `aliases.rebuild(ds)` 会从 `all_possible_access_paths` 重建 `possible_access_paths`；因此 `check_partial_indexes` 必须在 `PathAliases::path_aliases_of(ds)`（`stats.rs:168`）之前，在**两个 `Vec`** 上同步写回 `part_idx_cond_not_always_valid`（当 `ctx.vars.stmt_ctx().plan_cache_tracker.use_cache()` 为真时）并删除被剪除的路径；
    - 移除 `stats.rs:219` 桩与 `logical_datasource.rs:716-720` 无调用方的 `data_source_boundary` 桩（`planner` 桩基线额外 `-2`）。
- **与 `D09.14` 及 tracker 登记的兼容性核对**：
  - 已核实 `D09.14` 尚未进入 `data/blocks_done.tsv`（`FD1`–`FD3` 收口的是 `pkg/planner/funcdep` 子集，而非 `D09.14` 整块）；
  - `DataSource.CheckPartialIndexes` 与 `DataSource.CheckPartialIndexByFilters` **已在 `data/part_funcs.tsv` 中归属 `D09.14 / VS1-23`**，因此 `PART5` **不得**在 `part_funcs.tsv` 中重复添加这两行（避免 `parts.py check` 报重复映射）；
  - `TestBlockCoverage` 向量归属：`partidx` 7 函数（`D09.12`）、`DataSource.CheckPartialIndexes` / `CheckPartialIndexByFilters`（`D09.14`）以及 `NeedExtraOutputCol`（`D10.2`）/`addExtraPhysTblIDColumn4DS`（`D09.1`）均由 `govec/domains/partition.go` 统一覆盖（`partition.Blocks` 增列 `D09.1`/`D09.14`/`D10.2`，同步移除 `partition.go:238,287`、`logicalrules_exempt.go:39-40`、`findbest_exempt.go:15`、`selectbuild_exempt.go:54` 全部过时豁免；`logicalrules` 域仅运行逻辑规则不跑 `DeriveStats`），确保 `TestBlockCoverage` 与 `converge.py --block D09.12` 均 0 报错。

### 6.3 `plan_to_pb.rs:309` TiFlash 桩重标与 `D09.12` 81/81 关块

1. **`crates/planner/src/core/plan_to_pb.rs:309-318`**（`PhysicalTableScan::to_pb` 中 `store_type == TiFlash && self.table.get_partition_info().is_some() && self.is_mpp_or_batch_cop` 分支）：
   - 该分支对应 Go `partitionTableScanToPBForFlash`（`pkg/planner/core/plan_to_pb.go:313-347`，`func_blocks.tsv` 归属 **`D10.9`**，`postprocess_exempt.go:75` 已按 TiFlash 豁免），纯属 TiFlash 路径且前序已被 `D10.1`/`DEF.MPP` 拦截，与 TiKV 动态分区裁剪及 Global Index 无关。
   - 将其 `blocked("D09.12", ...)` 及 `data/stubs.tsv` 对应行重标为 **`D10.9`**（桩总数不变，`D09.12` 剩余桩数 `5 → 0`），并同步更新 `crates/planner/src/core/plan_to_pb.rs:301,303` 与 `crates/planner/src/core/access_object.rs:11,372` 中的过时 `D09.12` 文档注释。
2. **Tracker 回填与关块（`tidb-rs-tracker` 同名分支 PR）**：
   - 在 `data/block_parts.tsv` 与 `data/part_funcs.tsv` 中补录 **`D09.12 / PART2`**（关联 `#958` + `tracker#241`，登记 57 个动态裁剪函数）与 **`D09.12 / PART5`**（登记 `partidx/check_constraint.go` 7 函数 + Global Index 4 桩消除 + `plan_to_pb` 重标）；
   - 更新 `data/stubs.tsv`（删除 4 条 `D09.12` 桩 + 2 条 `D10.2` 部分索引桩，重标 1 条 `plan_to_pb` 至 `D10.9`，净 **`-6`** 条：`executor -1`、`planner -5`，`230 → 224`）与 `tidb-rs/scripts/stub_ratchet.tsv`（因 `convert_candidates` 含 `:2462` 注释与 `:2463` 调用共 2 行，棘轮行净 **`-7`**：`executor -1` `93→92`、`planner -6` `171→165`，`317 → 310`）；
   - 清理全部过时 `D09.12` 豁免：移除 `govec/domains/partition.go:238,287`（`partidx`）、`govec/domains/logicalrules_exempt.go:39-40`（`CheckPartialIndex*`）、`govec/domains/findbest_exempt.go:15`（`NeedExtraOutputCol`，`D10.2`）与 `govec/domains/selectbuild_exempt.go:54`（`addExtraPhysTblIDColumn4DS`，`D09.1`），全部由 `partition.go` 的 `prune_explain` 与 `partidx_check` 向量覆盖，确保 `TestBlockCoverage` 0 报错；
   - 在 `data/blocks_done.tsv` 登记 **`D09.12	64/81`**（64 个函数移植 + 17 个静态模式 `EXC.B` = 81/81 `converge: OK`，0 missing，0 `D09.12` stubs，WIP `-1`），并重新生成 `reports/parts.md` 与 `arm64`/`amd64` 向量。

### 6.4 `PART5` 验证门禁

1. **静态与收敛检查**：
   - `converge.py --block D09.12 --blocks-done`：64/81 matched + 17 `EXC.B` = 81/81，0 missing / 0 extra / 0 stubs；
   - `parts.py check`、`tracker.py check`、`TestBlockCoverage`、`TestTargetsDiffer`、`check_layers` / `check_stub_ratchet` / `check_one_translation` 全部通过；
   - `cargo clippy --no-deps --all-targets`（触及 crates）0 警告。
2. **`govec` 向量（`arm64` + `amd64` 均 0 diff）**：
   - `govec_fastplan`：原 5 条 `D09.12` 全局唯一索引 `Point_Get` 向量解冻 0 diff；
   - `govec_partition`（`partition.go`）：新增覆盖 `partidx/check_constraint.go` 全部 7 函数（精确匹配、`IS NOT NULL` 蕴含、单列比较范围包含、`AlwaysMeetConstraints` 含 `AND`/`OR`/`<=>`）、全局索引 `addSelectionConditionForGlobalIndex`（全分区 `FULL_RANGE` / 空分区 `-1` / 裁剪子集 `IN(_tidb_tid, ...)` / `IDsInDDLToIgnore` `NOT IN`）以及 `DataSource::CheckPartialIndexes` / `CheckPartialIndexByFilters`（含 `USE INDEX` 强制部分索引路径裁剪，另配单元测试覆盖 `use_cache` 双 `Vec` `part_idx_cond_not_always_valid` 同步）的 Go 向量。
3. **真集群严格模式 E2E（本地 patched TiKV + Go TiDB v8.5.8 混合集群）**：
   - 在 Go TiDB v8.5.8 上建带唯一与非唯一 Global Index 的分区表（`RANGE` / `HASH`），以及带 `WHERE a IS NOT NULL` / `WHERE a > 10` 部分索引的表，在 `tidb-rs` 严格模式与 Go v8.5.8 上逐条核对 **EXPLAIN 文本、Plan Digest 与结果行**，至少覆盖：
     1. **`PointGet`**（全局唯一索引等值查询 + `PARTITION (p0)` 命中 / `PARTITION (p1)` 过滤为空）；
     2. **`BatchPointGet`**（全局唯一索引 `IN (...)` 多分区命中 + `PARTITION (p0) WHERE k IN (...)` 回退至 `IndexLookUp` + `in(_tidb_tid, ...)`）；
     3. **`IndexReader`**（覆盖全局索引扫描 + 分区裁剪 `in(_tidb_tid, ...)`）；
     4. **`IndexLookUp`**（非覆盖全局索引回表 + 跨分区路由 + 分区裁剪 + `ORDER BY`）；
     5. **`IndexMerge`**（全局索引 + 本地索引 `type: union` 与 `type: intersection`，含分区裁剪子集）；
     6. **`IndexJoin` / `IndexHashJoin`**（分区表全局索引作为内表的 `IndexReader` 与 `IndexLookUp` 两种路径，含分区裁剪条件）；
     7. **Partial Index**（`WHERE a IS NOT NULL`、`WHERE a > 10` 蕴含命中部分索引、不满足条件时不选部分索引）。

---

## 所用 ID 定义

- **A3**：只读阶段深化线 A3（分区表动态裁剪与读取，覆盖约 1,155 条 `integrationtest` 语句）。
- **B1 / `EXC.B`**：静态分区裁剪架构例外（不移植静态模式，使用时于 `open()` 之前报 `blocked-by:EXC.B`）。
- **D06.4**：`pkg/table` 与 `pkg/table/tables` 表抽象（本 spec 实现其第 2 部分中的 `partition.go` 读路径）。
- **D08.2 / D09.2**：表达式简单解析钩子（`ParseSimpleExpr`）与无计划表达式改写（`buildSimpleExpr`）。
- **D09.1 / D09.12 / D09.14**：`SELECT` 数据源构建（`buildDataSource`）、动态分区裁剪规则（`PartitionPruning` + `partidx/check_constraint.go`）、逻辑算子与部分索引过滤（`DataSource.CheckPartialIndexes` / `CheckPartialIndexByFilters`）。
- **D10.1 / D10.2 / D10.8 / D10.9**：物理算子公共部分、`FindBestTask` 访问路径选择、`PointGet`/`BatchPointGet` 快速路径、访问对象 / `EXPLAIN` / Plan Digest / `plan_to_pb`。
- **D12.1 / D12.7 / D12.11**：基础读执行器（`TableReader`/`IndexReader`/`IndexLookUp`/`PointGet`/`BatchPointGet`）、`IndexJoin` 内表读取、`IndexMergeReader`（`PART5` 补齐全局索引支持）。
- **D13.1**：预处理计划缓存（动态分区表支持跨参数缓存复用）。
- **DEF.MPP / R62**：TiFlash/MPP 边界及过渡期 TiKV 重规划裁定。
- **L1 / L2**：逐行等价移植 / 接口与语义等价移植（如以标准库 `BTreeSet`/有序切片替代 Go `google/btree`）。
- **N0 / N1 / N2 / N8 / N13**：crate 分层、共享计划不可变、执行器与会话分离、系统变量静态注册表、共享元数据只读零拷贝架构例外。
- **PART1 / PART2 / PART3 / PART4 / PART5**：A3 的五个垂直交付切片（表与表达式层 → 动态裁剪与规划/EXPLAIN/Plan Digest → 分区读执行器与 PointGet → `IndexJoin` 分区内表 → Global Index、`partidx`、`plan_to_pb` 重标与 `D09.12` 81/81 关块）。
- **`#954`、`#958`、`#960`、`#963`**：`dulao5/tidb-rs` 仓库中 `PART1`–`PART4` 的已合入 PR 编号；`tracker#239`、`tracker#241`、`tracker#243`、`tracker#245` 为对应 `tidb-rs-tracker` PR 编号。
- **X**：只读节点范围外（写路径 DML、DDL、`ANALYZE`、`EXCHANGE/REORGANIZE PARTITION` 等由 Go TiDB 承担）。
