# D09.1 SELECT 构建（tasks）

第 1 部分（VS1-21，SELECT 构建）已完成，见 `spec.md`。

## 收口审计（2026-12-04，#707）

converge 37/48（`scripts/converge.py --block D09.1`，按 `// go:` 标注计数）。维护者决定：**本块保持开放**，等视图与虚拟生成列排入后续切片（目前没有具名切片承接）；不把这些函数移到别的块。本块的部分都已完成，所以不计入在途块数 `wip_open_blocks`。

### 等待后续视图切片（留在本块）

- [ ] 视图的 3 个函数：`PlanBuilder.BuildDataSourceFromView`、`PlanBuilder.buildProjUponView`、`PlanBuilder.checkRecursiveView`（`logical_plan_builder.go`）
- [ ] `buildDataSource` 中仍标 `blocked-by:D09.1` 的 3 个临时桩（`logical_plan_builder.rs`，tracker `data/stubs.tsv` 中 `build_data_source` 一行）：
  - 视图（`BuildDataSourceFromView`）
  - 虚拟生成列（列的生成表达式要从表定义解析）
  - 聚簇主键含非公开列

### 已有去向（不在本块完成）

- `updatableTableListResolver.Enter` / `Leave`（UPDATE / DELETE）→ X（写路径不移植）
- `PlanBuilder.addAliasName`、`getTableOffset`、`collectTableName`（桩 `blocked-by:D09.15`，CREATE VIEW、UPDATE / DELETE）→ X
- `addExtraPhysTblIDColumn4DS`（桩 `blocked-by:D09.12`，分区表）→ VS-IndexMerge-Part
- `findColumnNameByUniqueID`（桩 `blocked-by:D09.6`）→ VS-Subquery
- `allColFromAggExprNode`（子查询中的相关聚合，只有 `resolveCorrelatedAggregates` 调用）→ VS-Subquery；桩原标 `blocked-by:D09.4`，2026-12-04 按维护者决定改标子查询块 D09.6

视图与虚拟生成列排入具名切片后，移植上面 3 个函数、解除 3 个桩，再把本块写入 tracker `data/blocks_done.tsv`。

## 本文所用 ID

- D09.1：SELECT 构建（本块）
- D09.4：聚合、窗口构建
- D09.6：子查询与去关联
- D09.12：分区裁剪
- D09.15：写路径的计划构建（INSERT / UPDATE / DELETE、CREATE VIEW）
- VS1-21：第 1 部分，SELECT 构建
- VS-Subquery、VS-IndexMerge-Part：具名后续切片（子查询与去关联；分区裁剪与 IndexMerge），见 `specs/VS2-sysbench-readonly/plan.md` §7.2
- X：不移植
