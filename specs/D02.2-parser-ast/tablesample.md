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

### 4.1 范围

| Go | 块 | 第二部分 |
|---|---|---|
| `pkg/executor/sample.go` 全文件：`TableSampleExecutor`（`Open` / `Next` / `Close`）、`rowSampler`、`tableRegionSampler`（`newTableRegionSampler`、`writeChunk`、`initRanges`、`pickRanges`、`writeChunkFromRanges`、`splitTableRanges`、`buildSampleColAndDecodeColMap`、`scanFirstKVForEachRange`、`resetRowMap`、`finished`）、`splitIntoMultiRanges`、`sortRanges`、`sampleFetcher.run`、`sampleSyncer.sync` | D12.1 | 移植 |
| `pkg/executor/builder.go`：`buildTableSample`、`emptySampler`；`build` 的 `*PhysicalTableSample` 分支 | D12.1 | 移植（去掉 D12.1 桩） |
| `pkg/util/rowDecoder/decoder.go` 全文件（`NewRowDecoder`、`DecodeAndEvalRowWithMap`、`CurrentRowWithDefaultVal`、`DecodeTheExistedColumnMap`、`EvalRemainedExprColumnMap`、`BuildFullDecodeColMap`） | D00.3 叶子工具 | 首次需要时整文件移植（宪章第四条 4），放在 `tidb-infoschema` 的 `util/rowdecoder.rs`（与已有的 `util/generatedexpr.rs` 同一做法） |
| client-go `RegionCache.LoadRegionsInKeyRange` | ADR 0008（client-rust 替代 client-go） | client-rust#140 的 `CopSender::load_regions_in_key_range` |

### 4.2 设计

- **Region 边界的取法（分层，N0）**：Go 用类型断言 `store.(tikv.Storage)` 拿到 `GetRegionCache().LoadRegionsInKeyRange`。`tidb-kv`（rank 5）新增窄接口 `RegionCacheStorage::load_regions_in_key_range(max_sleep_ms, start, end)`，`Storage::as_region_cache_storage()` 默认返回 `None`（相当于断言失败：整张表作为一个范围，与 Go 的非 TiKV 存储相同）。`tidb-store` 的 `TikvStore` 实现它：`ClientRustStore::load_regions_in_key_range` 调 client-rust 的 `CopSender::load_regions_in_key_range`，退避器是 client-go 的 `NewBackofferWithVars(context.Background(), 10000, nil)`（10 s 预算，不随会话取消，与 Go 的 background context 相同）。执行器只看到 `tidb-kv` 的接口，不依赖 client-rust 的类型。最后一个 Region 的结束键为空，对应 Go 的 `nil`。
- **会话值（N2）**：采样器在构建时取下 `GetStore()`、表达式上下文、时区、`tidb_executor_concurrency`；`setOptionForTopSQL` 的语句上下文用执行时的 `ExecCtx`。快照照 Go 用 `GetStore().GetSnapshot(startTS)` 新建（不带会话的 replica read 等选项，与 Go 相同）。
- **计划不可写（A3）**：Go 把虚拟列表达式按完整 schema `ResolveIndices` 后写回计划的 schema 列；Rust 只放进解码器的列映射（L2），结果相同（Go 每次调用都重新解析同一表达式）。
- **表对象**：计划里只有 `Arc<TableInfo>`（第一部分），构建执行器时按 ID 从构建器的 InfoSchema 取 `table.Table`（分区表得到分区表句柄），只在 REGIONS 采样器需要时取。全局临时表用 `emptySampler`，局部临时表报 Go 的错误，均在取表之前。
- **并发（M-GO / M-CH）**：每个 fetcher 是 ExecPool 上的一个任务，Go 的无缓冲 channel 换成容量 1 的 channel（tokio 的最小值）；syncer 仍按范围顺序轮流从各 fetcher 接收，结果顺序与 Go 相同。`sampleFetcher.err` 是共享槽，fetcher 先写错误再关闭 channel，syncer 每次接收后检查。Go `defer` 的 `channel.Clear` 在 `sync` 的每条返回路径上执行（等 fetcher 走完各自的范围）；语句被取消、future 被丢弃时接收端随之释放，fetcher 在下一次发送失败后退出。
- **rowDecoder 的 map 顺序（M-MAPORDER）**：Go 遍历 `map[int64]Column`；Rust 按列 offset 的顺序遍历。结果与顺序无关，只影响两列同时出错时先报哪一列。

### 4.3 已知差异

1. 两个分区表都带 TABLESAMPLE 时，后一个表也会采样前一个表的分区并按自己的列解码（Go 的结果错误，`pkg/executor/sample.go:197-201` 读 `b.partitionedTable` 的全部分区）。照搬 Go（`go-bug-kept`），见 issue #1246；端到端对比两边结果相同。该问题属于宪章第九条 3 可修正的范围，是否修正由维护者决定。
2. 局部临时表：tidb-rs 在计划构建的 union scan 处停在 `blocked-by:D06.4`（局部临时表只存在于创建它的会话中，只读节点不执行 `CREATE TEMPORARY TABLE`）；Go 先构建子节点，返回 `TABLESAMPLE clause can not be applied to local temporary tables`。`buildTableSample` 的这一分支已按 Go 移植，D06.4 第二部分完成后可达。
3. 语句被取消时 fetcher 在下一次发送失败后退出；Go 的 fetcher 会走完剩余范围（`channel.Clear` 一直读到 channel 关闭）。只影响取消后的后台读取量，不影响结果。
4. 跟踪区域 `tracing.StartRegion(ctx, "TableSampleExecutor.Open")` 未移植（D14.2 的 trace）。
5. Go 的 `kvChan` 无缓冲，这里是容量 1 的 tokio channel（tokio 不支持容量 0），fetcher 最多领先一个范围。fetcher 在下一个范围出错时，syncer 可能在消费上一个范围已缓冲的行之前就返回错误（`pkg/executor/sample.go:399-418`）。语句返回的错误与 Go 相同，只是被丢弃的 chunk 中已写入的行数可能少一行，用户不可见。

### 4.4 验证

- 会话级测试 `crates/session/src/tests/table_sample_results.rs`（表结构是 v8.5.8 状态端口返回的 `TableInfo`，Region 布局与本地集群一致）：Go `sample_test.go` 中不需要中途 DDL 的部分（`TestTableSampleBasic` 的空表、`ADD COLUMN` 的原始默认值、虚拟列、`_tidb_rowid`；`TestTableSampleMultiRegions`；`TestMaxChunkSize`；`TestTableSampleNoSplitTable`），加上分区表、`PARTITION (p1)`、`REPEATABLE`、全局临时表；每条检查结果行和列元数据（名称、原名、表、库、类型、长度、小数位、flag、字符集）。`TestTableSamplePlan`（`EXPLAIN ANALYZE`）的计划形状由第一部分的 `table_sample_plan.rs` 和端到端对比覆盖。`TestTableSampleBasic` 中 AUTO_RANDOM / `pre_split_regions` / 100 个 Region 的聚簇字符串主键部分需要 DDL 建表与切分，由端到端对比覆盖（`tc` 表）。
- 执行器单元测试（`crates/executor/src/sample.rs`）：`sortRanges` 两个方向；syncer 按范围顺序轮流消费、跳过空 Region；消费出错后仍把每个 fetcher 的 channel 读到底（Go 的 `defer channel.Clear`）；fetcher 的错误被返回。
- 端到端（本地 playground，patched TiKV，Go v8.5.8 对 tidb-rs `--new-stack=strict --route-trace`）：`tools/ab/workloads/tablesample.sql`（4 个 Region 的表、4 个 Region 的聚簇字符串主键表、范围分区表、hash 分区表、空表、全局临时表、视图；WHERE、ORDER BY、LIMIT、REPEATABLE、JOIN、聚合、子查询、UNION ALL、两个分区表）文本与预处理协议共 66 次：61 一致、0 不一致、4 次两边相同的错误（SYSTEM 方法、视图）、1 次 unsupported（全局临时表的 PREPARE 在新栈是既有的 `blocked-by:D06.3` 边界，由原型回答，与 TABLESAMPLE 无关）；route trace 普查 63 条在新栈执行且与 Go 相同。33 条语句的 `mysql --column-type-info` 完整输出（行顺序与 70 个列定义）逐字节相同。
