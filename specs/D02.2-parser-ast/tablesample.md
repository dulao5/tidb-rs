# D02.2 切片 2：TABLESAMPLE REGIONS（第一部分：AST / 预处理 / 计划）

> 对照 Go TiDB v8.5.8。切片 1（参数化位置 `ORDER BY ?`）见同目录 `spec.md`（tidb-rs#1222）。

## 1. 范围

`SELECT ... FROM t TABLESAMPLE REGIONS()` 是只读 SQL 可达的语法。v8.5.8 的链路：

| Go | 块 | 本 PR |
|---|---|---|
| `parser.y` `TableSampleOpt` / `TableSampleMethodOpt` / `TableSampleUnitOpt`，`ast.TableSample`、`SampleMethodType`、`SampleClauseUnitType`，`TableSample.Restore` | D02.1 / D02.2 | 移植 |
| `preprocess.go` `Enter` 的 `*ast.TableSource` 分支：只接受 REGIONS | VS1-10 | 移植（去掉 D02.2 桩） |
| `buildDataSource`：序列 / 视图 / 虚表的 TABLESAMPLE 报错，`ds.SampleInfo = tablesampler.NewTableSampleInfo(...)`，`b.isSampling` | D09.1 | 移植（去掉 2 个 D02.2 桩） |
| `tablesampler.TableSampleInfo`、`NewTableSampleInfo`、`MemoryUsage` | D09.13 | 移植 |
| `findBestTask4LogicalDataSource` 的 `convertToSampleTable`、跳过索引路径、`validateTableSamplePlan` | D10.2 | 移植 |
| `PhysicalTableSample`、`Init`、`MemoryUsage` | D09.0 | 移植 |
| `executorBuilder.buildTableSample`、`TableSampleExecutor`、`tableRegionSampler` | D12.1 / D12.2 | **第二部分**：本 PR 中 builder 返回 `blocked-by:D12.1` |

`b.isSampling` 已在 `GetOptFlag` 里关闭逻辑优化（既有代码），本 PR 只是让它真正被置位。

## 2. 设计

- `ast::TableSample { sample_method, expr, sample_clause_unit, repeatable_seed }`。Go 用 `ast.NewValueExpr` 包裹 `Expr` / `RepeatableSeed`：字面量原样返回；非字面量变成持有节点的 `ValueExpr`。Rust 直接保存表达式（L2）：只有 `Restore` 能看出差别，而它两种情况都恢复同一文本。语法动作写在 `tools/parser-port/handport.py`，`regen.sh` 重新生成 `tidb_typed.y` / `gen_types.rs`（删除 3 个占位类型）。
- `Restore` 按 Go 输出 `TABLESAMPLE REGION ()`（Go 写 `REGION` 而非 `REGIONS`，照搬）。
- AST 遍历（预处理、计划缓存检查器）按 Go `TableName.Accept` 先访问 `TableSample` 的 `Expr`、`RepeatableSeed`，再访问 `AsOf`。
- `TableSampleInfo.AstNode`：Rust 计划不共享 AST，复制执行器读取的 `SampleMethod`（以及单位）。`Partitions` 对应 PlanBuilder 的 `partitionedTable`（新增字段 `partitioned_table`；Go 对整条语句累计，所有分区表都会进入，照搬）；没有 InfoSchema 时找不到表句柄的不入列。
- `PhysicalTableSample.TableInfo`：Go 是 `table.Table`；Rust 保存 `Arc<TableInfo>`，执行器部分自行打开表。
- `PhysicalTableSample` 不进实例计划缓存（Go 的 `BasePhysicalPlan.CloneForPlanCache` 失败）；`physical_plan_reads_kv` 视为读 KV。

## 3. 验证

- 单元测试 `crates/planner/tests/table_sample_plan.rs`：TableSample 叶子（`Projection` 不被消除，因为逻辑规则关闭）、FullSchema 含 `_tidb_rowid`、`estRows` 1、Selection 不下推、ORDER BY 时 keep-order 路径无效而补 Sort。
- 解析器：语料库 29 条 TABLESAMPLE 用例的 Restore 全部与 Go 一致（此前为 unported）。
- 端到端（本地 playground，Go v8.5.8 对 tidb-rs `--new-stack=strict`）：14 条语句中 13 条完全一致，包括 `EXPLAIN`（单表、WHERE、ORDER BY、LIMIT、JOIN、hash 分区表、`PARTITION (p0)`、`REPEATABLE`、`USE INDEX` 的 `Can't find a proper physical plan`）以及 SYSTEM / BERNOULLI / 默认方法 / 序列的错误。唯一差异是执行 `SELECT * FROM t TABLESAMPLE REGIONS()`：tidb-rs 返回 `blocked-by:D12.1`，由第二部分解决。

## 4. 第二部分（执行器）

- `TableSampleExecutor`、`tableRegionSampler`（`splitIntoMultiRanges` 需要按 key 范围取 Region 边界）、`executorBuilder.buildTableSample`。
- Region 边界：在 dulao5/client-rust 增加只增不改的公开封装（分支 `maya/region-ranges-api`，独立 PR，附单元测试）；合并后再在 tidb-rs 中升级依赖。不改 `third_party/`。
