# D09.4 聚合、窗口构建（tasks）

第 A 部分（聚合，#427）与第 B 部分（窗口，#433）已完成，见 `spec.md`。

## 收口审计（2026-12-04，#707）

converge 83/116（`scripts/converge.py --block D09.4`，按 `// go:` 标注计数）。维护者决定：**本块保持开放到具名后续切片 VS-Rollup-Window**；第 C 部分不移到集合运算块 D09.5，下面 P1-1 的 29 个移交函数仍归本块。本块的部分都已完成，所以不计入在途块数 `wip_open_blocks`。

- [x] 第 C 部分（`GROUP BY ... WITH ROLLUP` 与 `LogicalExpand`，15 个，spec §3.4）和 P1-1 → VS-Rollup-Window：已完成（2026-12-18，分支 `maya/rollup-expand`）。解除 `blocked-by:D09.4` 的 5 个桩：`logical_plan_builder.rs` `build_select_rest` 的 ROLLUP 分支（`buildExpand`）、`optimizer.rs` 的 `RESOLVE_EXPAND`（`ResolveExpand` 规则，2 个标注）、`expression_rewriter.rs` `leave` 中的 `GROUPING()`、`expression/src/util.rs` `SubstituteCorCol2Constant` 的 `GROUPING` 分支；物理计划与执行一并移植（spec §3.8），严格模式下端到端与 Go v8.5.8 一致。
- 第 D 部分（子查询中的相关聚合，10 个，spec §3.5）→ VS-Subquery，仍计入本块。它用到的 `allColFromAggExprNode`（属 D09.1）的桩原标 `blocked-by:D09.4`，2026-12-04 按维护者决定改标子查询块 D09.6（spec §5.1）。
- `LogicalAggregation.ExtractFD`（桩 `blocked-by:D09.14`，函数依赖）→ D09.14；7 个只有 cascades 调用的函数 → 例外 EXC.B（spec §3.6）。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] P1-1 （D08.2）（2026-12-18：29 个函数已移植，Go 单测 `grouping_sets_test.go` 全部移植为 Rust 单测；govec `expr` 领域的 op 覆盖尚未补，tracker 豁免表中的条目保留到补上为止）`grouping_sets.go` 全部 29 个函数（ROLLUP / Expand；`GroupingSet.ToPB` 由 D10.9 的 `PhysicalExpand.ToPB` 调用）：`NewGroupingSets`、`GroupingSets.Merge`、`GroupingSets.MergeOne`、`GroupingSets.TargetOne`、`GroupingSets.NeedCloneColumn`、`GroupingSet.IsEmpty`、`GroupingSet.AllColIDs`、`GroupingSet.ExtractCols`、`GroupingSet.Clone`、`GroupingSet.StringWithCtx`、`GroupingSet.MemoryUsage`、`GroupingSet.ToPB`、`GroupingSets.IsEmpty`、`GroupingSets.AllSetsColIDs`、`GroupingSets.StringWithCtx`、`GroupingSets.ToPB`、`newGroupingSet`、`GroupingExprs.IsEmpty`、`GroupingExprs.SubSetOf`、`GroupingExprs.IDSet`、`GroupingExprs.Clone`、`GroupingExprs.StringWithCtx`、`GroupingExprs.MemoryUsage`、`RollupGroupingSets`、`AdjustNullabilityFromGroupingSets`、`DeduplicateGbyExpression`、`RestoreGbyExpression`、`GroupingSets.DistinctSize`、`GroupingSets.DistinctSizeWithThreshold`
- [x] P1-2 （D08.12）GROUP BY / ORDER BY 的位置项：`ConstructPositionExpr`、`PosFromPositionExpr`（Part A #427）；窗口 frame 的参数检查：`ParamMarkerInPrepareChecker.Enter`、`ParamMarkerInPrepareChecker.Leave`（Part B #433）

## 本文所用 ID

- D08.2 / D08.12：表达式构建辅助 / 表达式工具函数（P1 移交的来源块）
- D09.1：SELECT 构建
- D09.4：本块，聚合、窗口构建
- D09.5：集合运算与 CTE
- D09.6：子查询与去关联
- D09.14：逻辑算子与函数依赖
- D10.9：后处理与 EXPLAIN 文本输出
- EXC.B：只有 cascades 优化器调用的代码的例外
- P1-1 / P1-2：P1 收尾（#48）时移交给本块的条目
- VS-Rollup-Window、VS-Subquery：具名后续切片（`GROUP BY ... WITH ROLLUP` 与窗口执行；子查询与去关联），见 `specs/VS2-sysbench-readonly/plan.md` §7.2
