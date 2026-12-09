# D10.7 IndexMerge 路径生成与物理规划（含 `PhysicalIndexMergeReader`）：spec

状态：规范评审中（Wave 2 规划器部分）。块：`D10.7`（主块，38 个 Go 函数）及关联的 `D09.0` / `D10.1` / `D10.2` / `D10.5` / `D10.9` / `D11.1` 跨块接入点；主要 crate `tidb-planner`（N0 rank 13）与 `tidb-statistics`（移除 `PrepareCols4MVIndex` 桩），配套观测/对比接入 `tidb-server`（`shadow_compare.rs`）与 `tidb-session`。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/planner/core/`，另有说明的除外。

相关：`CLAUDE.md` 规则 9（物理计划只读共享）、规则 13（PoC 冻结）、规则 15（切片收口）；[N1 spec](../exceptions/N1-plan-tree/spec.md)；[A3 spec](../exceptions/A3-plan-cache/spec.md)；[D10.1 spec](../D10.1-physical-plans/spec.md)；[D10.2 spec](../D10.2-find-best-task/spec.md)；[D10.5 spec](../D10.5-cost-model/spec.md)；[D10.9 spec](../D10.9-postprocess/spec.md)；[D12.11 spec](../D12.11-index-merge-exec/spec.md)（配套执行器）。

---

## 1. 范围与目标

### 1.1 为什么做这一块

在 TiDB 集成测试与只读工作负载中，带有 `WHERE a = ... OR b = ...`、顶层 `AND` 嵌套 `OR`（如 `(a = 1 OR b = 2) AND c = 3`）以及显式 `/*+ USE_INDEX_MERGE(t, idx1, idx2) */` 提示（Union 与 Intersection）的查询，在 `tidb-rs` 中当前全部停在 `D10.7` / `D10.1` 边界桩上。移植 `D10.7` 与 `PhysicalIndexMergeReader`（连同 `D12.11` 执行器）后，普通索引上的 IndexMerge 规划、代价估算、`EXPLAIN` / `EXPLAIN ANALYZE`、计划缓存与动态分区裁剪全链路贯通。

### 1.2 切片划分（分阶段合入、每片独立闭环）

| 切片 | 块 / 文件范围 | 内容 | 独立验证 |
|---|---|---|---|
| **`IM1a`** | `D09.0` / `D10.1` / `D10.5` / `D10.9`（`PhysicalIndexMergeReader` 算子及周边） | `PhysicalKind::IndexMergeReader`、`PhysicalIndexMergeReader` 结构体与 `Init`（含 Stats / `data_source_schema` / `ByItems`）/`Clone`/`PhysicalPlan`/`GetAvgTableRowSize`/`ExtractCorrelatedCols`/`MemoryUsage`/`LoadTableStats`/`GetPartialReaderNetDataSize`（及 `*_with_vars` 变体）、`GetPlanCostVer2` + `get_table_info`、`ExplainInfo`/`ExplainNormalizedInfo`（继承空串）/`accessObject`、`ResolveIndices`（N1 copy-on-write）、`CloneForPlanCache`/`instance_cacheable`/`isPhysicalPlanCacheable`/`rebuild_range`/`plan_cache_heap_size`（`inner_plans` + `HeapSizer::node` + `structure_into`）、`common_plans`（EXPLAIN 表格/JSON/DOT）、`flat_plan`、`encode`、`hint_utils`、`optimizer`（含 `propagate_probe_parents` + `has_probe_parents_below`） | `govec_physops`、`govec_costver2`、`govec_explain`、`govec_postprocess`、`govec_plancache` 0 diff；此时 `generateIndexMergePath` 保持原桩，不改变既有规划行为 |
| **`IM1b`** | `D10.7` + `D10.2` + `D10.1` + `D11.1`（路径生成、Skyline 裁剪、候选转换、Limit/TopN 下推） | `indexmerge_path.go` 普通索引、提示与共享辅助函数（22 个，含 `PrepareIdxColsAndUnwrapArrayType` 与 `buildPartialPathUp4MVIndex`）+ `indexmerge_unfinished_path.go`（5 个，供顶层 `AND` 嵌套 `OR` 路径复用）、`find_best_task.go` 16 个 IM 辅助与候选转换、`CopTask.convertToRootTaskImpl` IM 分支、`PhysicalLimit.Attach2Task`/`sinkIntoIndexMerge`、`PhysicalTopN.Attach2Task`/`handleAdvisorySortItemsForIndexMerge`、`stats.rs` `generateIndexMergePath` 与 `statistics/src/table.rs` `PrepareCols4MVIndex` 接入 | `govec_findbest` / `govec_postprocess` / `govec_explain` / `govec_optdriver` 0 diff；`planner_hints` 与 `sbtest_results` 对应边界更新 |
| **`IM2`** | `D12.11`（另见 [D12.11 spec](../D12.11-index-merge-exec/spec.md)） | `IndexMergeReaderExecutor`（同步 `*Core` + 异步 worker 外壳）、`executorBuilder.buildIndexMergeReader`、`shadow_compare.rs`、真集群端到端与 `ab integrationtest` | 同步单测 + `govec_indexmerge` + patched TiKV 实测对比 Go v8.5.8 |

> 注：Wave 2 另一小项（`D10.8` `TryFastPlan` 在 `fp.is_table_dual` 时返回已移植的 `PhysicalTableDual`，解开 `govec_fastplan` 的 62 条 `D10.1` 桩）已在既有 [D10.8 spec](../D10.8-point-get/spec.md) 中完整定义，无需重复立项，独立小 PR 实施即可。

### 1.3 显式范围外边界（不随 Wave 2 移植）

1. **多值索引 MVIndex JSON 谓词路径（`blocked-by:D08.10`）**：
   - `indexmerge_path.go` 中 11 个纯 MVIndex / JSON 专用函数（`generateMVIndexMergePartialPaths4And`、`generateIndexMergeOnDNF4MVIndex`、`generateIndexMerge4MVIndex`、`buildPartialPaths4MVIndex`、`isSafeTypeConversion4MVIndexRange`、`buildPartialPath4MVIndex`、`collectFilters4MVIndex`、`CollectFilters4MVIndexMutations`、`jsonArrayExpr2Exprs`、`jsonValue2Expr`、`unwrapJSONCast`）均强依赖 `D08.10` JSON 表达式函数（`MEMBER OF`、`JSON_CONTAINS`、`JSON_OVERLAPS`、`JSON_ARRAY`，在 `builtin_registry_blocks.rs` 明确标记为未移植 `D08.10`）。
   - 注意：`PrepareIdxColsAndUnwrapArrayType`（`indexmerge_path.go:1404`）与 `buildPartialPathUp4MVIndex`（`indexmerge_path.go:1220`，仅调用已移植的 `cardinality::calc_total_selectivity_for_mv_idx_path`）**不依赖任何 JSON 表达式**，且被 `indexmerge_unfinished_path.go:171, 436` 在普通索引 `OR-in-AND` 路径和 `GenerateHistCollFromColumnInfo` 中直接调用，因此归入 **`IM1b` 正常移植**（同时解开 `crates/statistics/src/table.rs:639` 的 `PrepareCols4MVIndex` 桩，避免任意带 MVIndex 的表在加载直方图统计时报错）。
   - **谓词级精准触发（绝不误拦带 MVIndex 表上的普通非 JSON 查询）**：
     - 在 Go `generateIndexMergePath`（`indexmerge_path.go:88-92`）中，只要表上存在任意 `idx.mv_index == true` 索引，`generateIndexMerge4MVIndex` 与 `generateIndexMerge4ComposedIndex` 就会被调用——哪怕查询是普通 `SELECT * FROM t WHERE a = 1 OR b = 1`（无任何 JSON 谓词）。Go 中非 JSON 谓词在 `checkAccessFilter4IdxCol`（`indexmerge_path.go:1632-1701`）对 `idxCol.VirtualExpr != nil` 返回 `(false, unspecifiedFilterTp)`，导致 MV 路径空返回、普通 IndexMerge 照常生效。
     - 因此 Rust 绝不在 `has_mv_index` 入口粗粒度报错：`checkAccessFilter4IdxCol` 正常处理普通非虚拟列（`=` / `IN`，供 `IM1b` `OR-in-AND` 使用），对虚拟列仅当谓词实际匹配 `JSONMemberOf` / `JSONContains` / `JSONOverlaps` 时才返回 `blocked("D08.10", "MVIndex JSON predicate")`（对非 JSON 谓词同样返回 `(false, unspecified)`，令普通 `OR` / `AND` 查询在含 MVIndex 的表上也能正常走普通 IndexMerge）；`cardinality/selectivity.rs:1024-1044` 继续保留其 MVIndex 选择率桩。
2. **分区表全局索引与静态分区裁剪（`blocked-by:D09.12`）**：
   - 动态分区裁剪（`#960` PART3）随本规范完整接入（见 §2.5）；全局索引继续复用既有 `check_no_global_index` 与 `find_best_task.rs` 的 `D09.12` 边界桩，静态分区裁剪路径维持既有 `D09.12` 边界。
3. **非关系/追踪/历史代价模型（`EXC.*` / `X`）**：
   - `PhysicalIndexMergeReader.BuildPlanTrace`（`physical_plans.go:732`）：`X` / `EXC.A2`（优化器 trace 未移植）；
   - `PhysicalIndexMergeReader.GetPlanCostVer1`（`plan_cost_ver1.go:333`）：`EXC.B`（仅维护 Cost Model v2；但同文件的 `GetPartialReaderNetDataSize` 为 `D12.11` `builder.go:4454` 所需，在 `IM1a` 一并移植）。
4. **写路径 / 脏事务内存索引合并读（`X`）**：
   - `pkg/executor/mem_reader.go` 的 `buildMemIndexMergeReader` / `memIndexMergeReader` 属写事务脏数据合并路径，不在只读节点范围内。

---

## 2. Go → Rust 详细设计与逐函数对照

### 2.1 `D10.7` Go 函数全量清单（38 个）

| Go 文件 | 函数 | 切片 | 映射等级 / 说明 |
|---|---|---|---|
| `indexmerge_path.go:48` | `generateIndexMergePath` | `IM1b` | L1；检查 `tidb_enable_index_merge`、`USE_INDEX_MERGE`/`NO_INDEX_MERGE`、本地临时表告警并分发 |
| `indexmerge_path.go:136` | `generateNormalIndexPartialPaths4DNF` | `IM1b` | L1；为单个 DNF 项的每个析取支构造候选 partial path 集合 |
| `indexmerge_path.go:216` | `generateIndexMergeOrPaths` | `IM1b` | L1；单 DNF 条件直接枚举 OR partial path |
| `indexmerge_path.go:310` | `generateIndexMergeOrPathsWithTopLevelFilters` | `IM1b` | L1；顶层 `AND` 含 `OR` 时复用 `unfinishedAccessPath` 逐步合并合取项 |
| `indexmerge_path.go:358` | `normalORIndexMergeDirectlyUsable` | `IM1b` | L1；校验无全扫退化与提示匹配 |
| `indexmerge_path.go:394` | `indexMergeUsesMultipleAccessPaths` | `IM1b` | L1；确保至少使用 2 条不同访问路径 |
| `indexmerge_path.go:412` | `isInIndexMergeHints` | `IM1b` | L1 |
| `indexmerge_path.go:431` | `indexMergeHintsHasSpecifiedIdx` | `IM1b` | L1；仅当提示显式指定索引名时才允许生成 AND 交集路径 |
| `indexmerge_path.go:444` | `isSpecifiedInIndexMergeHints` | `IM1b` | L1 |
| `indexmerge_path.go:459` | `accessPathsForConds` | `IM1b` | L1；跳过 `store_type == TiFlash` 路径 |
| `indexmerge_path.go:535` | `buildIndexMergePartialPath` | `IM1b` | L1 |
| `indexmerge_path.go:556` | `buildIndexMergeOrPath` | `IM1b` | L1 |
| `indexmerge_path.go:572` | `generateNormalIndexPartialPath4And` | `IM1b` | L1 |
| `indexmerge_path.go:580` | `generateIndexMergeAndPaths` | `IM1b` | L1；仅在 `indexMergeHintsHasSpecifiedIdx` 下生成 `IndexMergeIsIntersection = true` 路径 |
| `indexmerge_path.go:821` | `generateIndexMerge4NormalIndex` | `IM1b` | L1；注意 `Fix52869` 默认 `true`（区别于 `rule_prune_indexes.rs` 默认 `false`）以及无提示时的 `PushDownExprs(kv.UnSpecified)` 检查 |
| `indexmerge_path.go:993` | `generateIndexMerge4ComposedIndex` | `IM1b` | L2；非 MV 谓词安全空返回不误拦，命中 MV JSON 谓词时返回 `blocked("D08.10", ...)` |
| `indexmerge_path.go:1220` | `buildPartialPathUp4MVIndex` | `IM1b` | L1；被 `unfinishedAccessPath.buildIntoAccessPath`（`indexmerge_unfinished_path.go:436`）无条件调用，依赖已移植的 `cardinality::calc_total_selectivity_for_mv_idx_path`，并置 `IndexMergeAccessMVIndex = true`（故 Go 在 `!enablePlanCacheForGeneratedCols` 时将该类 `OR-in-AND` 计划判为不可缓存） |
| `indexmerge_path.go:1404` | `PrepareIdxColsAndUnwrapArrayType` | `IM1b` | L1；被 `initUnfinishedPathsFromExpr`（普通索引）与 `Statistics::PrepareCols4MVIndex` 调用，接入后移除 `crates/statistics/src/table.rs:639` 桩 |
| `indexmerge_path.go:1559` | `cleanAccessPathForMVIndexHint` | `IM1b` | L1（维护 `possible_access_paths` 一致性） |
| `indexmerge_path.go:1584` | `indexMergeContainSpecificIndex` | `IM1b` | L1 |
| `indexmerge_path.go:1620` | `checkAccessFilter4IdxCol` | `IM1b` | L2；普通列 `=`/`IN` 走 L1；虚拟列非 JSON 谓词返回 `(false, unspecified)`，JSON MV 谓词返回 `blocked("D08.10", ...)` |
| `indexmerge_path.go:1807` | `isMVIndexPath` | 已有 | 已在 `crates/planner/src/core/find_best_task.rs:794` 移植，统一归入 `D10.7` |
| `indexmerge_path.go`（11 个纯 MVIndex / JSON 函数） | `generateMVIndexMergePartialPaths4And`、`generateIndexMergeOnDNF4MVIndex`、`generateIndexMerge4MVIndex`、`buildPartialPaths4MVIndex`、`isSafeTypeConversion4MVIndexRange`、`buildPartialPath4MVIndex`、`collectFilters4MVIndex`、`CollectFilters4MVIndexMutations`、`jsonArrayExpr2Exprs`、`jsonValue2Expr`、`unwrapJSONCast` | 延后（`D08.10`） | 仅在命中 JSON MV 谓词时返回 `blocked("D08.10", ...)`，不在 `IM1b` 实现 |
| `indexmerge_unfinished_path.go:88,129,239,286,321` | `generateUnfinishedIndexMergePathFromORList`、`initUnfinishedPathsFromExpr`、`handleTopLevelANDListAndGenFinishedPath`、`mergeANDItemIntoUnfinishedIndexMergePath`、`buildIntoAccessPath` | `IM1b` | L1（普通索引分支完整实现；虚拟列 JSON MV 分支由 `checkAccessFilter4IdxCol` 拦截于 `D08.10`） |

### 2.2 跨块数据结构与方法（`IM1a` 与 `IM1b`）

1. **已有字段核对（零重复设计）**：
   - `AccessPath`（`crates/planner/src/util/path.rs:75-96`）已完整具备 `partial_index_paths`、`partial_alternative_index_paths`、`keep_index_merge_or_source_filter`、`index_merge_or_source_filter`、`index_merge_is_intersection`、`index_merge_access_mv_index`。
   - `CopTask`（`crates/planner/src/core/task_base.rs:364-378`）已完整具备 `idx_merge_part_plans`、`idx_merge_is_intersection`、`idx_merge_access_mv_index`、`idx_merge_match_with_advisory_sort_items`、`idx_merge_part_plans_match_results`。
   - 系统变量与提示（`tidb_enable_index_merge`、`tidb_index_merge_intersection_concurrency`、`tidb_opt_index_merge_cost_factor`、`USE_INDEX_MERGE`、`NO_INDEX_MERGE`、`ShouldPreferIndexMerge`）及 `get_task_plan_cost` / `get_pruning_info` 的 IM 分支均已移植完毕。
2. **新增/补全字段**：
   - `CandidatePath`（`crates/planner/src/core/find_best_task.rs:736`）补齐 Go `candidatePath`（`find_best_task.go:690-695`）缺失的 2 个字段：
     - `pub match_with_advisory_sort_items: bool`
     - `pub partial_path_match_results: Vec<PhysicalPropMatchResult>`
   - `PhysicalKind`（`crates/planner/src/base.rs:86`）新增 `IndexMergeReader` 变体。
   - `PhysicalIndexMergeReader`（`crates/planner/src/core/physical_plans.rs`，对应 `physical_plans.go:679-783`）：
     ```rust
     #[derive(Clone, Debug, Default)]
     pub struct PhysicalIndexMergeReader {
         pub sp: PhysicalSchemaProducer,
         pub is_intersection_type: bool,
         pub access_mv_index: bool,
         pub pushed_limit: Option<PushedDownLimit>,
         pub by_items: Vec<ByItems>,
         /// Unflattened partial plan trees (Go: `partialPlans`).
         pub partial_plans: Vec<PhysicalPlanRef>,
         /// Unflattened table-side plan tree (Go: `tablePlan`).
         pub table_plan: Option<PhysicalPlanRef>,
         /// Flattened partial plan chains (Go: `PartialPlans`).
         pub partial_plans_flat: Vec<Vec<PhysicalPlanRef>>,
         /// Flattened table-side plan chain (Go: `TablePlans`).
         pub table_plans: Vec<PhysicalPlanRef>,
         pub plan_part_info: Option<Arc<PhysPlanPartInfo>>,
         pub keep_order: bool,
         pub handle_cols: Option<HandleCols>,
     }
     ```
   - `PhysicalIndexMergeReader::init`（`crates/planner/src/core/initialize.rs`，严格对照 `initialize.go:266-305`）：
     - **Stats 初始化（`268-277`）**：若 `table_plan` 存在，设 `stats = table_plan.stats_info()`；否则汇总各 `partial_plans[i].stats_count()` 为 `total_row_count`，基于 `partial_plans[0].stats_info().scale_by_expect_cnt(total_row_count)` 并拷贝 `stats_version`；
     - 调用 `init_base_physical_plan` 生成 `TypeIndexMerge` ID；
     - 扁平化 `partial_plans` -> `partial_plans_flat`、`table_plan` -> `table_plans`；
     - **Schema 与 `handle_cols`（`282-295`）**：若 `table_plan` 存在，取 `table_plan.schema()` 并从 `table_plans[0]`（`PhysicalTableScan`）继承 `handle_cols`；若 `table_plan` 为 `None` 且 `partial_plans_flat[0][0]` 为 `PhysicalIndexScan`，取 **`is.data_source_schema`**（数据表原始 schema，而非 `is.schema()`），若为 `PhysicalTableScan` 则取 `ts.schema()`；
     - **`ByItems` 初始化（`296-303`）**：当 `keep_order == true` 时，从 `partial_plans_flat[0][0]`（`PhysicalTableScan` 或 `PhysicalIndexScan`）复制 `by_items` 至 `self.by_items`（这是 `PhysicalIndexMergeReader.by_items` 的唯一赋值点，直接供 `D12.11` 保序归并消费）。
   - `PhysicalIndexMergeReader` 方法与辅助：
     - `get_avg_table_row_size` + `get_avg_table_row_size_with_vars(&SessionVars)`、`get_partial_reader_net_data_size` + `get_partial_reader_net_data_size_with_vars(&SessionVars)`（`plan_cost_ver1.go:396`，镜像 `PhysicalIndexLookUpReader` 的 `*_with_vars` 模式，供无 `&mut PlanCtx` 的 `D12.11` `builder.rs` 调用）；
     - `extract_correlated_cols`（遍历 `partial_plans` 与 `table_plan`）、`memory_usage`、`load_table_stats`、`append_child_candidate`、`instance_cacheable`（检查 `children` + 全部 `partial_plans` + `table_plan`）；
     - `collect_plan_stats_version`（`physical_plans.rs:3786`）新增 `PhysicalKind::IndexMergeReader` 分支，遍历所有 `partial_plans` 与 `table_plan`。

### 2.3 Skyline 裁剪、候选转换与 Limit / TopN 下推（`IM1b`）

1. **`PathAliases` 与 `DataSource::derive_stats`**（`crates/planner/src/core/stats.rs:98-126, 234-278`）：
   - `generate_index_merge_path` 在 `aliases.rebuild(ds)` 之后追加 IndexMerge 路径至 `ds.possible_access_paths`；
   - `PathAliases::path_aliases_of`（`stats.rs:106-125`）对已存在的 IM 路径（不在 `all_possible_access_paths` 中）跳过而非触发 `D10.7` 桩，使 `aliases.rebuild(ds)` 在二次 `derive_stats` 时正常运行并由随后 `generate_index_merge_path` 重新生成 IM 路径；`get_general_attributes_from_paths`（`stats.rs:619`）已支持 `!path.partial_index_paths.is_empty()`。
2. **`find_best_task.rs` 16 个 IM 辅助与转换函数**：
   - `match_prop_for_index_merge_alternatives`、`remove_covered_index_merge_top_level_filters`、`index_merge_top_level_filter_covered`、`index_merge_partial_path_covers_filter`、`expression_contains_hash`、`is_match_prop_for_index_merge`、`converge_index_merge_candidate`、`get_index_merge_candidate`；
   - 顺序要求：`skyline_pruning` 必须在 `if path.ranges.is_empty()` 之前识别 IndexMerge 路径（与 Go `find_best_task.go:1370` 一致）；Intersection 路径永远不满足排序属性（`is_match_prop_for_index_merge` 返回未匹配）；
   - `convert_to_index_merge_scan`、`convert_to_partial_index_scan`、`check_col_in_schema`、`convert_to_partial_table_scan`、`overwrite_partial_table_scan_schema`、`set_index_merge_table_scan_handle_cols`、`build_index_merge_table_scan`、`extract_filters_for_index_merge`；
   - 拒绝 `prop.is_flash_prop()` 或 `CopSingleReadTaskType` 或（非空排序属性且未匹配 / Intersection）；`prop.task_tp == RootTaskType` 时设 `cop.index_plan_finished = true` 并转 `RootTask`，`CopMultiReadTaskType`（`crates/planner/src/property/task_type.rs:18`）时设 `cop.index_plan_finished = !pure_table_scan` 返回 `CopTask`；
   - 当 `match_prop.matched()` 时：`convert_to_partial_index_scan` 与 `convert_to_partial_table_scan` 拷贝 `path.grouped_ranges` 与 `path.group_by_col_idxs`（`find_best_task.go:2217-2220, 2275-2278`），`build_index_merge_table_scan` 追加 handle 列并在动态分区模式下追加 `ExtraPhysTblID`（`find_best_task.go:2385-2417`）。
3. **`CopTask::convert_to_root_task_impl`**（`task_base.rs:534`）：
   - 调 `finish_index_plan()`，移除 `D10.1` 桩，构造 `PhysicalIndexMergeReader`，挂 `plan_part_info`，对 `table_plan` 调 `set_table_scan_to_table_row_id_scan`，按 `need_extra_proj` 挂外层 `PhysicalProjection`，最后 `handle_root_task_conds`。
4. **`PhysicalLimit::attach2_task` + `sink_into_index_merge`**（`task.rs:565`，严格对照 `task.go:670-724, 801-852`）：
   - Union：
     - `root_task_conds.is_empty() && index_plan_finished && !keep_order`：将 `PhysicalLimit(0, Offset+Count)` 压入 `cop.table_plan`，转 `RootTask` 并保留外层 `Limit`；
     - `root_task_conds.is_empty() && !index_plan_finished`：将 `PhysicalLimit(0, Offset+Count)` 压入每条 `idx_merge_part_plans`，转 `RootTask` 后调 `sink_into_index_merge`（写入 `im.pushed_limit = Some(PushedDownLimit { offset, count })`，当 `table_plan` 为纯 `PhysicalTableScan` 时：按 `task.go:825-851` 仅在 `origin_stats.row_count < p.stats_info().row_count` 时更新 `ts.stats_info` 而**不**改写 `im_reader` 自身 stats，逐列检查 `EqualColumn` 决定是否挂 `PhysicalProjection`，吞掉外层 `Limit` 返回 `sunk = true`）。
   - Intersection：遵循 `task.go:689-724` 相同分支。
5. **`PhysicalTopN::attach2_task` + `handle_advisory_sort_items_for_index_merge`**（`task.rs:1209`，严格对照 `task.go:1063-1097, 1157-1198`）：
   - 当 `idx_merge_match_with_advisory_sort_items && !idx_merge_is_intersection && !index_plan_finished && root_task_conds.is_empty()` 且 `!all_satisfy`：调用 `handle_advisory_sort_items_for_index_merge`（满足排序的 partial path 压 `PhysicalLimit(Offset+Count)`，不满足但 `can_push_to_index_plan` 的 partial path 压 `pushed_down_top_n`，`table_plan` 压 `pushed_down_top_n`，转 `RootTask` 后若 `!partition_by.is_empty()` 直接返回 `root_task`（`1194-1196`），否则挂外层 `PhysicalTopN`）；
   - 当 `all_satisfy == true`：落入 `else`（`can_push_to_index_plan(None, ...)` 为 `false`），调用 `cop_task.finish_index_plan()` 并将 `TopN` 压入 `table_plan`。

### 2.4 代价模型 v2、EXPLAIN、计划缓存与后处理（`IM1a`）

1. **Cost Model v2**（`crates/planner/src/core/plan_cost_ver2.rs:549, 1858`，严格对照 `plan_cost_ver2.go:357-414, 1193-1197`）：
   - `table_side_cost = (net_cost_ver2(rows, avg_row_size(table_plan), net_factor) + table_child_cost) / dist_concurrency`（直接用 `get_avg_row_size`，不做 `MinRowSize` 截断）；
   - `index_side_cost[i] = (net_cost_ver2(rows, avg_row_size(part[i]), net_factor) + part[i].cost) / dist_concurrency`；
   - 求和后：若有 `pushed_limit` 乘以 `0.99 * ctx.vars.limit_cost_factor`，再乘以 `ctx.vars.index_merge_cost_factor`，然后缓存到 `PlanCostVer2`；
   - `get_table_info` 补 `PhysicalKind::IndexMergeReader` 分支：若 `x.table_plan` 为 `Some` 取 `get_table_info(table_plan)`，否则回退 `get_table_info(&x.partial_plans[0])`（与 Go `1193-1197` 一致，不无条件索引 `table_plans[0]`）。
2. **EXPLAIN / Digest / Hint 序列化**：
   - `ExplainInfo`（`explain.go:373-388`）：`"type: intersection"` 或 `"type: union"`；若 `pushed_limit.is_some()` 追加 `", limit embedded(offset:{offset}, count:{count})"`（实机已核对 v8.5.8 输出）；
   - `ExplainNormalizedInfo`：不覆盖，继承 `BasePhysicalPlan` 返回空串 `""`；
   - `accessObject`（`access_object.go:498-512`）：仅动态分区裁剪模式返回 `DynamicPartitionAccessObjects`（输出 `partition:all` 或裁剪后的分区列表，实机已核对）；
   - 补齐 `common_plans.rs`（`prepare_operator_info`、`prepare_operator_info_for_json_format`、`prepare_task_dot`）、`flat_plan.rs`（每条 `partial_plan` 标 `BuildSide, is_last_child = false`，`if let Some(tp) = &plan.table_plan` 标 `ProbeSide, is_last_child = true`）、`encode.rs`（`encode_plan` 与 `normalize_plan`）、`hint_utils.rs`（`USE_INDEX_MERGE(tbl, idx1, ...)`，省略 `DBName` 匹配 `hint_utils.go:179`，partial plan 为表扫时名 `"PRIMARY"`）。
3. **Postprocess 与 PlanCache（N1 & A3 对齐）**：
   - `ResolveIndices`（`crates/planner/src/core/resolve_indices.rs`，对照 `resolve_indices.go:461-485` 与 N1 §3.4）：
     - 先清空 `self.table_plans` 与各 `self.partial_plans_flat[i]`，确保 `Arc` 子计划保持唯一所有权、避免深拷贝；
     - `if let Some(tp) = &mut self.table_plan`：解析虚拟列 `resolve_indices_for_virtual_column`、对 `tp` 调 `resolve_indices`、用 `copy_resolved_indices(&mut self.sp.schema_mut().columns, &tp.schema().columns)` 回写 schema 索引、通过 `flatten_list_push_down_plan` 重建 `self.table_plans`；
     - 逐条对 `self.partial_plans[i]` 调 `resolve_indices` 并通过 `flatten_list_push_down_plan` 重建 `self.partial_plans_flat[i]`；
     - 若 `self.keep_order` 且 `self.handle_cols.is_some()`，仅针对 `self.schema` 解析 `handle_cols`——**绝不**对 `self.by_items` 调 `resolve_indices`（Go `resolve_indices.go:461-485` 刻意不解析 `ByItems`，因 `ByItems` 指向 `PartialPlans[0][0]` 的 schema 而非外层 `p.schema`）。
   - `is_physical_plan_cacheable`（`plan_cacheable_checker.rs:606-622`）：若 `access_mv_index && !enable_plan_cache_for_generated_cols` 判不可缓存；否则设 `under_index_merge = true` **仅检查 `partial_plans`，刻意跳过 `table_plan`**（因 `TableRowIDScan` 的 `Ranges` 为空，会被 `is_full_scan()` 判成全表扫描）；同时接入既有 `explain::is_full_scan` 消除 `plan_cacheable_checker.rs:792-793` 的 `D10.9` 桩；
   - `plan_cache_heap_size.rs`（A3 §3.6）：补齐全部 **3 处** `PhysicalKind::IndexMergeReader` 分支：
     1. `inner_plans()`（`:54`，供 `seal_plan` 与 `structure_into` 遍历封存 `partial_plans` 与 `table_plan`）；
     2. `HeapSizer::node`（`:224`，计量 `partial_plans`/`table_plan`/`partial_plans_flat`/`table_plans`/`by_items`/`pushed_limit`/`handle_cols`/`plan_part_info`）；
     3. `structure_into`（`:856`）。
   - `plan_cache_rebuild.rs`（`:171`）：`rebuild_range` 对每条 `partial_plans[i]` 调 `rebuild_chain_bottom` 并在产生新 `Arc` 时重建 `partial_plans_flat[i] = flatten_list_push_down_plan(&new_chain)`，跳过 `table_plans`；
   - `optimizer.rs`：补齐全部 **4 处** `PhysicalKind::IndexMergeReader` 分支：`propagate_probe_parents`（`:1027`）、**`has_probe_parents_below`（`:1074`，N1 §3.4 只读守卫）**、`check_skip_reuse_chunk_for_overlong_type`（`:1457`）、`estimate_reusable_chunk_rows_for_overlong_type`（`:1623`）。

### 2.5 动态分区裁剪对齐（衔接 `#960` PART3）

- `convert_to_index_merge_scan` 填充 `PhysPlanPartInfo`（`pruning_conds`, `partition_names`, `columns`, `column_names`）；
- 动态分区模式下，若 `match_prop.matched()`：
  - `convert_to_partial_index_scan`（非全局索引）向输出追加 `ExtraPhysTblID`；
  - `convert_to_partial_table_scan` 与 `build_index_merge_table_scan` 向输出追加 `ExtraPhysTblID`（供执行器 `keep_order` 构造 `PartitionHandle`）；
- 全局索引继续在 `convert_to_partial_index_scan` 命中既有 `D09.12` 边界桩。

---

## 3. 边界桩变化预计（按 `check_stub_ratchet.py` 行计数）

- **`IM1a`**：移除 `crates/planner/src/core/plan_cacheable_checker.rs:792-793` 的 `blocked-by:D10.9` 桩（注释行 + `blocked(...)` 调用行，合计 **`-2`**）。
- **`IM1b`**：
  - 移除 `crates/statistics/src/table.rs:639` 的 `PrepareCols4MVIndex` `blocked-by:D10.7` 桩（`-1`）；
  - 移除 `crates/planner/src/core/` 11 处既有桩：`stats.rs:116, 234`（2 处 `D10.7`）、`find_best_task.rs:1393, 1394, 1396, 1449, 1456, 1899`（6 处 `D10.7`）、`task_base.rs:535`（1 处 `D10.1`）、`task.rs:566, 1219`（2 处 `D10.1`）；
  - 在 `checkAccessFilter4IdxCol` 的虚拟列 JSON MV 谓词分支新增 1 处 `blocked("D08.10", ...)`（1–2 计桩行，视是否含独立注释行），`IM1b` 总体净减少 **约 `-10` 桩**；
  - `crates/planner/src/cardinality/selectivity.rs:1024, 1030, 1035, 1044`（4 处 MVIndex 选择率桩）保留直至 `D08.10` JSON/MVIndex 切片。
- **`crates/session/src/session.rs:642`**：`TIFLASH_REPLAN_BLOCKS` 可保留 `"D10.7"` 直至所有 `D10.7` 桩彻底清零，无副作用。

---

## 4. 验证计划

1. **`IM1a`（`tidb-rs` + `tidb-rs-tracker` 配对 PR）**：
   - `tidb-rs-tracker` 移除 `physops_exempt.go`、`costver2_exempt.go`、`postprocess_exempt.go` 中 `PhysicalIndexMergeReader` 相关豁免，并在 `physops`、`costver2`、`explain`、`postprocess`、`plancache` 域新增 Union / Intersection / `PushedLimit` / 动态分区 `PhysicalIndexMergeReader` 向量（双架构 arm64 + amd64）；
   - `tidb-rs` 回放 `govec_physops`、`govec_costver2`、`govec_explain`、`govec_postprocess`、`govec_plancache` 全部 **0 diff**。
2. **`IM1b`（`tidb-rs` + `tidb-rs-tracker` 配对 PR）**：
   - `tidb-rs-tracker` 移除 `findbest_exempt.go` 中 `D10.7` / `find_best_task` IM 豁免，扩展 `findbest` / `physops` / `explain` 向量（覆盖普通 `OR`、`OR-in-AND` `unfinishedAccessPath`、含 MVIndex 表上的普通非 JSON `OR` 查询、`USE_INDEX_MERGE` Union & Intersection、`NO_INDEX_MERGE`、`KeepOrder` ASC/DESC、advisory sort items + TopN、Limit 下推、TiFlash 跳过、动态分区表）；
   - `tidb-rs` 回放全部 planner `govec_*` 测试 **0 diff**，并更新 `crates/planner/tests/planner_hints.rs`、`crates/session/src/tests/sbtest_results.rs` 断言验证真正生成 `PhysicalIndexMergeReader`。

---

## 5. 已知差异与宪章第九条核对

1. **`ResolveIndices` 与 `flat_plan` 空 `table_plan` 防御性守卫（`resolve_indices.go:462`、`flat_plan.go:367`）**：Go 在判空前读取 `p.tablePlan`，Rust 使用 `if let Some(tp) = &self.table_plan` 守卫（正常路径 `table_plan` 非空，无行为差异）。
2. **`PhysicalIndexMergeReader` 其余规划逻辑全部 L1 对齐 Go v8.5.8**，无偏离、无新增架构例外。
3. **需要负责人决定的事项**：**无**。

---

## 所用 ID 定义

- **D08.10**：JSON 表达式与多值索引（MVIndex）函数族。
- **D09.0 / D09.12**：规划器初始化 / 分区裁剪与全局索引。
- **D10.1 / D10.2 / D10.5 / D10.7 / D10.8 / D10.9**：物理算子 / `findBestTask` / Cost Model v2 / IndexMerge 路径 / 点查快速路径 / 规划后处理与 EXPLAIN。
- **D11.1**：统计信息直方图与 MVIndex 列准备（`tidb-statistics`）。
- **D12.11**：IndexMerge reader 执行器（配套 [D12.11 spec](../D12.11-index-merge-exec/spec.md)）。
- **IM1a / IM1b / IM2**：Wave 2 IndexMerge 三个垂直合入切片。
- **N1 / A3**：不可变 `Arc` 物理计划树 / 实例级计划缓存架构例外。
- **EXC.A2 / EXC.B / X**：优化器 trace 例外 / Cost v1 历史代码例外 / 只读节点范围外。
- **L1 / L2**：逐行等价移植 / 边界桩保留下的局部等价移植。
