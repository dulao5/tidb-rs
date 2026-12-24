# D09.13 优化器驱动（tasks）

- [x] VS1-10（#224）、VS1-24（#290）、VS2-01（#638）、VS2-02（#645）、VS2-06b（#652）：优化器驱动、规则框架、常量传播 / 键信息 / 索引裁剪 / 统计信息同步加载 / 生成列替换 / 投影注入 / 结果重排 / ROLLUP Expand / 函数依赖图 / `fixcontrol` / `optimizetrace` / `domainmisc` / `tablesampler`
- [x] 收口（close-out）：
  - `fd_graph.rs`（37 函数）补齐 `//! go-file: pkg/planner/funcdep/fd_graph.go` 文件头；`planctx.rs` / `session.rs` 补齐 `pkg/planner/plannersession/context.go` 全部 6 个函数标注
  - 移植 `tidb_opt_enable_alternative_logical_plans` 备选逻辑计划轮次（`StatementContext.{Save,Restore}LogicalPlanBuildState`、`{save,restore}LogicalPlanBuildCtx`、`shouldTryNonDecorrelationRound`、`shouldTryCorrelateRound` 与 `optimize()` 多轮比较循环），移除 `save_logical_plan_build_ctx` 边界桩
  - 抽出 `handle_invalid_binding`（`handleInvalidBinding`），补全 session 级失效 binding 自动删除（`DropSessionBinding`），全局 `AddInvalidGlobalBinding` 仍按 `#1406` 保留内存失效
  - `table_has_dirty_content` `None` 分支（写事务 membuffer，只读节点不可达）由 `blocked-by:D09.13` 重标为 `blocked-by:X`
  - 同步 `tidb-rs-tracker` 将 8 个 TiFlash fine-grained shuffle 函数重划为 `DEF.MPP`、4 个写路径/未移植特性/Go 包循环钩子重划为 `X`、清理 `optdriver_exempt.go` 过时条目并结案 `D09.13`（`198/198`）

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D00.1）`StatementContext.SaveLogicalPlanBuildState`、`StatementContext.RestoreLogicalPlanBuildState`：`planner/optimize.go` 在构建逻辑计划前后保存、恢复（`crates/sessionctx/src/stmtctx.rs`）
- [x] P1-2 （D08.12 T7）`intset.FastIntSet`（D00.3）移植后，`ExtractColumnSet`（`crates/expression/src/util.rs`）已改用 `FastIntSet`（D08.12 spec §4 第 1 条）
