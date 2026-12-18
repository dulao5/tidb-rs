# D10.8 点查快速路径（spec）

状态：第 1 部分（VS1-11）已合入；第 2 部分（批量点查，VS-Join 工作项 VSJ-06）评审中（2026-12-05，§9）。块：D10.8（ROADMAP P3），crate `tidb-planner`（N0 rank 13）。相关：[VS1 plan](../VS1-vertical-slice/plan.md) §3（D10.8 一行）、§5（VS1-11）；[D12.1 spec](../D12.1-read-executors/spec.md)（点查执行器，VS1-12，本项替换它的计划承载类型）；[N1](../exceptions/N1-plan-representation/spec.md)（计划表示）；[N13](../exceptions/N13-shared-metadata/spec.md)（共享元数据）。

## 1. 范围

Go 范围：`pkg/planner/core/point_get_plan.go`，tracker 中 88 个函数。

### 1.1 第 1 部分（VS1-11）

函数清单是 `specs/VS1-vertical-slice/functions.tsv` 中 VS1-11 的行：

| 块 | Go | Rust | 函数 |
|---|---|---|---|
| D10.8 | `point_get_plan.go` | `crates/planner/src/core/point_get_plan.rs` | `TryFastPlan`、`tryPointGetPlan`、`checkTblIndexForPointPlan`、`getNameValuePairs` 等名字和值的提取、`PointGetPlan` 的全部方法（52 个） |
| D09.0 | `util.go` | `crates/planner/src/core/util.rs` | `EncodeUniqueIndexKey`、`EncodeUniqueIndexValuesForKey`（按决定并入本项，D12.1 spec §5 第 1 条） |
| D00.3 | `util/logutil/consistency/reporter.go` | `crates/executor/src/consistency.rs` | `Reporter.ReportLookupInconsistent`（点查索引有行无时的错误，完成条件要求测试它） |

converge：
- `scripts/converge.py --block D10.8 --part specs/VS1-vertical-slice/functions.tsv --item VS1-11 crates/planner/src/core/point_get_plan.rs`：46/52 移植 + 6 个边界桩（`ExplainInfo` / `ExplainNormalizedInfo` → D10.9；`getHashOrKeyPartitionColumnName` → D06.4；`isExprHasSubQuery`、`subQueryChecker.Enter` / `Leave` → X）。
- D09.0 `--item VS1-11 crates/planner/src/core/util.rs`：2/2；D00.3 `--item VS1-11 crates/executor/src/consistency.rs`：1/1。

清单外顺带移植（快速路径直接调用，函数很小）：`fixcontrol.GetBool` / `GetBoolWithDefault`（D09.13，`util/fixcontrol.rs`）、`CheckTableLock` / `checkStableResultMode`（D09.13，`core/optimizer.rs`）、`extractLimitCountOffset` / `getUintFromNode`（D09.1，`core/logical_plan_builder.rs`）、`isForUpdateReadSelectLock`（D09.0）、`IsSupportedSelectLockType` 等三个（D09.14）、`SessionVars.PessimisticLockEligible`（X）。它们以 `// go: <path> <Symbol>` 标注在用到的位置或对应文件里，所属块移植时并过去。另外，`IsPointGetWithPKOrUniqueKeyByAutoCommit`（VS1-19 移植的会话部分）补上了 `PointGetPlan` 分支（无二次读、非缓存表才可用 MaxTS），reader / projection 分支仍是 `blocked-by:D10.1`。

### 1.2 块内其余（`blocked-by:D10.8`）

`BatchPointGetPlan` 及其方法、`newBatchPointGetPlan`、`tryWhereIn2BatchPointGet` 已由第 2 部分（VSJ-06，§9）移植，其 EXPLAIN 文本归 VSJ-07（join 与批量点查的 EXPLAIN）；点更新 / 点删除（`tryUpdatePointPlan`、`buildPointUpdatePlan` 等，写路径 X）；两个测试钩子（failpoint，不移植）。

## 2. 承载方式

1. **计划不存会话（N1 §7 第 2 条，`M-CTX`）。** Go 的 `PointGetPlan` 内嵌 `baseimpl.Plan`，带 `ctx`。Rust 的计划节点不存上下文：读上下文的方法改为由调用方传入要读的值——`OperatorInfo(normalized, enable_redact_log)`、`PrunePartitions(use_cache)`。`TryFastPlan` 拿 `&mut PlanCtx`（会话变量 + 表达式上下文）和 `NodeW`。
2. **内嵌（`M-SELF`）。** `PhysicalPlan` trait 要求一个 `BasePhysicalPlan`，计划内嵌它，其中的 `plan` 就是 Go 的 `baseimpl.Plan`；Go 的 `PointGetPlan` 自己实现了 `PhysicalPlan` 的每个方法，Rust 逐一覆盖 trait 的默认实现。`Cost` / `SetCost` / `Attach2Task` / `ToPB` 不在 trait 中（`base.Task` 是 D10.1 的），是固有方法，返回 Go 的值（`Attach2Task`、`ToPB` 为 nil）。Go 的未导出字段在 Rust 中是 `pub`：执行器（D12.1）和它的测试要构造计划。
3. **共享元数据（N13）。** `TblInfo` / `IndexInfo` 共享 info schema 的 `Arc`（Go `plan-cache-clone:"shallow"`）。Go 的 `handleFieldType` 和 `ColsFieldType` 指向列的 `FieldType`；Rust 的 `ColumnInfo.field_type` 是值，所以这里在建计划时复制一份放进 `Arc`，之后只读。schema 的 `RetType` 与 Go 一样是列类型的副本（`colInfoToColumn` 的 `Clone()`）。
4. **结果。** `TryFastPlan` 返回 `Result<Option<PhysicalPlanRef>, Error>`：`Ok(None)` 是 Go 的 nil，`Ok(Some)` 是点查；Go 的其他结果是边界桩（§4）。
5. **执行器的计划（D12.1 spec §2 第 4 条）。** `glue::PointGetPlan` 删除，builder 和执行器改用 `tidb_planner::core::point_get_plan::PointGetPlan`（字段名不变；计划 ID 改从 `PhysicalPlan::id()` 读）。Go 的 `buildPointGet` 在计划上直接 `PrunePartitions`（改写缓存计划的 `PartitionIdx`）；Rust 的计划是共享的 `Arc`（N1 §3.4），有分区的表在副本上裁剪，执行器读副本。
6. **唯一索引 key。** `EncodeUniqueIndexKey` / `EncodeUniqueIndexValuesForKey` 在 Go 中取会话，读 `StmtCtx`、`SQLMode`、`ConnectionID`（`table.CastValue`）。执行器在 `Next` 中只有语句上下文（N2），所以这三者是参数（`M-CTX`）；执行器在 `Init` 时从会话取 SQL mode 和连接 ID。D06.4 的 `CastValue` 拆出 `cast_value_with_stmt_ctx`，原函数调用它。Go 原地转换 `idxVals`（执行器的切片就是计划的），Rust 原地转换执行器自己的副本。
7. **不一致错误。** `consistency.Reporter.ReportLookupInconsistent` 移植到 `crates/executor/src/consistency.rs`（目前只有执行器用，D00.3 整体移植时搬走）：错误 `ErrLookupInconsistent`（8133）与日志字段相同；Go 在存储是 `helper.Storage`（有 MVCC 调试接口的 TiKV）时把行和索引的 MVCC 历史写进日志，tidb-rs 的存储没有这个接口，相当于 Go 的 `!ok` 分支。

## 3. 拒绝条件逐条对照（评审要求）

Go 的每个"不出点查"的条件，Rust 都按同一顺序移植；govec `fast` 记录逐条覆盖（§6），下表列出位置。

| 条件 | Go 位置 | 结果 |
|---|---|---|
| `tidb_enable_stable_result_mode`（非 DML）、fix control 52592 为 ON | `TryFastPlan` 开头 | nil |
| `SELECT ... INTO` | `TryFastPlan` | nil |
| `WHERE (a, b) IN (...)` / `a IN (...)` 且无 ORDER BY / GROUP BY / LIMIT / HAVING / DISTINCT / 窗口、单表 | `tryWhereIn2BatchPointGet` | BatchPointGet（第 2 部分已移植，§9；分区表停在 `blocked-by:D06.4`） |
| HAVING、ORDER BY；LIMIT 的 count 为 0、offset 大于 0 或不是非负整数 | `tryPointGetPlan` | nil |
| 不是单表（JOIN、多表、子查询作数据源） | `getSingleTableNameAndAlias` | nil |
| 表有生成列、有非 public 的列 | `tryPointGetPlan` | nil |
| 选择列表不是列名 / `*` / `tidb_row_checksum()`，或表名限定不符 | `buildSchemaFromFields` | nil |
| WHERE 不是 `AND` 连接的 `列 = 常量`；常量为 NULL（`a = NULL` 不是点查）；视图；列名限定不符 | `getNameValuePairs` | nil |
| 字符串列配数值常量、BIT 列配字符串常量 | `checkCanConvertInPointGet` | nil |
| 常量转成列类型时出错（截断除外）或转换前后不等（按列的 collation 比较） | `getNameValuePairs` | nil |
| 转换溢出 | `getNameValuePairs` | `PhysicalTableDual`（已接通，`rows:0`） |
| 分区表上的 `_tidb_rowid` | `getNameValuePairs` | nil |
| 条件里有 handle 列但条件不止一个，或 handle 被 hint 排除 | `tryPointGetPlan` | nil |
| 索引非唯一、非 public、不可见（且未开 `tidb_optimizer_use_invisible_indexes`）、MV 索引、带条件的部分索引、被 hint 排除 | `checkTblIndexForPointPlan` | 跳过该索引 |
| 全局索引所在表正在增删分区（`AddingDefinitions` / `NewPartitionIDs` / `DroppingDefinitions`） | `checkTblIndexForPointPlan` | 跳过该索引 |
| 条件列与索引列不完全一致、索引有前缀列 | `getIndexValues` | 跳过该索引 |
| FOR UPDATE 或 READ COMMITTED 且有连接 ID：用最新 schema 再查一次索引 | `checkTblIndexForPointPlan` | Rust：`blocked-by:D06.5`（domain） |
| 输出名与 unfold 长度不一致 | `getVisitInfo` | nil |
| 权限检查失败、表锁检查失败 | `checkFastPlanPrivilege` | nil（tidb-rs 没有权限管理器，D04.1；表锁检查只在 `enable-table-lock` 打开时做，那时是 `blocked-by:X`） |
| 内存库（information_schema 等） | `TryFastPlan` | nil |
| `sql_select_limit` 已设置 | `TryFastPlan` 的 defer | nil + warning |

不在 `TryFastPlan` 中的条件：
- **`tidb_isolation_read_engines` 不含 TiKV 时不走快速路径**：这个检查在 `planner.Optimize`（`optimize.go:244`），不在 `TryFastPlan`。Rust 的 `Optimize` 目前是 VS1-10 的桩（`blocked-by:D13.3`），VS1-24 移植它时连同这个检查一起移植；`optimize.rs` 的模块注释已写明。
- **分区表**：`TryFastPlan` 本身不拒绝分区表（Go 生成点查，`PartitionIdx` 为空），裁剪在执行器建立时（`PrunePartitions`）。Rust 中按值裁剪是 `blocked-by:D06.4`（分区表对象是 D06.4 第 2 部分），全局索引和 `_tidb_rowid` + 显式单分区两个分支已移植。
- **hint**：`USE / IGNORE / FORCE INDEX (...)` 已移植并与 Go 一致；注释形式的 `/*+ USE_INDEX(...) */` 在 Rust AST 中还是未移植的节点（`ast::TableOptimizerHint`），有这种 hint 的语句是 `blocked-by:D02.2`。

## 4. 边界桩

| 位置 | 情况 | 处理 |
|---|---|---|
| `TryFastPlan` | `tidb_enable_optimize_trace`：`SetFastPlan(p.BuildPlanTrace())` 要 `ExplainInfo` | `blocked-by:D10.9` |
| `TryFastPlan` | UPDATE / DELETE（`tryUpdatePointPlan` / `tryDeletePointPlan`） | `blocked-by:X`（写路径，永久） |
| `newBatchPointGetPlan` | 分区表的分区表达式（`PartitionExpr`） | `blocked-by:D06.4`（§9.4） |
| `getUintFromNode` | `LIMIT ?` 中参数标记的值 | `blocked-by:D13.1`（Go 看参数标记的 `InExecute`，Rust AST 没有这个标志；点查路径上的 `LIMIT ?` 很少见，留给预处理语句的规划） |
| `indexIsAvailableByHints` | 注释形式的 hint、AST 未建模的 index hint | `blocked-by:D02.2` |
| `checkTblIndexForPointPlan` | `GetLatestIndexInfo` | `blocked-by:D06.5` |
| `getLockWaitTime` | `PessimisticLockEligible` 在 `pessimistic-auto-commit` 打开时要读 `BulkDMLEnabled` | `blocked-by:X`（D05.2 把这个字段划给写路径） |
| `CheckTableLock` | `enable-table-lock` 打开时的表锁检查 | `blocked-by:X` |
| `ExplainInfo` / `ExplainNormalizedInfo` | `AccessObject()` | `blocked-by:D10.9`（trait 返回 `String`，桩 panic 带 blocked 错误文本） |
| `ResolveIndices` | schema 有虚拟列（`resolveIndicesForVirtualColumn`） | `blocked-by:D10.9`；快速路径拒绝有生成列的表，到不了 |
| `LoadTableStats` | `loadTableStats` | `blocked-by:D10.2` |
| `PrunePartitions` | 按值裁剪 | `blocked-by:D06.4` |
| `GetAvgRowSize`（`plan_cost_ver1.go`） | `tidb_replica_read=closest-adaptive` 的行大小 | `blocked-by:D10.5` |
| `getHashOrKeyPartitionColumnName` | 分区表达式（只有 BatchPointGet 用） | `blocked-by:D06.4`（第 2 部分仍保留，§9.4） |
| `isExprHasSubQuery`、`subQueryChecker` | 只有点更新 / 点删除用 | `blocked-by:X` |

## 4a. 参数标记（VS1-20，点查纵向集成）

预处理语句的点查 `SELECT c FROM sbtest1 WHERE id=?` 在 EXECUTE 时走快速路径，条件右边是参数标记。`getNameValuePairs` 对参数标记照 Go 处理（L1）：

1. `expression.ParamMarkerExpression(ctx, x, false)` 建一个常量。Go 从 AST 节点读 EXECUTE 写进去的值（`SetParameterValuesIntoSCtx` 写 `ParamMarkerExpr.Datum`）；Rust AST 的参数标记不带值，已移植的 `param_marker_expression` 按标记的序号从会话的 `PlanCacheParams` 读同一个值（D09.2 已登记的 L2，见 `crates/expression/src/util.rs`）。
2. `con.Eval(evalCtx, chunk.Row{})` 求出值 `d`。plan cache 打开时常量带 `ParamMarker`，求值也读 `PlanCacheParams`，两条路得到同一个值。
3. 两步任一步出错，Go 返回 `nil, false`（不走点查）；Rust 相同，只有边界错误（`blocked-by`）照常返回，不变成"不走点查"。
4. 名值对里记下这个常量（`con`），与 Go 相同；之后的类型转换、溢出时的 TableDual、截断时的比较与字面量完全相同。

实现：`get_name_value_pairs` 的两个分支（列在左、列在右）共用一个辅助函数 `name_value_operand`（`// go-part: getNameValuePairs`），它对应 Go 中重复的两段 `switch`。

测试：`point_get_plan/tests.rs` 的 `name_value_pairs_of_a_parameter_marker`（会话里放参数值后对 `id = ?`、`? = id` 建名值对：值与字面量的结果相同、带常量；NULL 参数不出名值对；超出 `INT` 的参数是 TableDual 的形状）。端到端由 VS1-20（点查纵向集成）的 ab 验证。

## 5. 与 Go 的其他差异

1. **用户名。** `TryFastPlan` 用 `SessionVars.User` 的用户名和主机拼权限错误；Rust 的会话变量没有 `User`（D05.2），权限错误只在有权限管理器时才返回（tidb-rs 没有，D04.1），所以传空用户。
2. **`StatsInfo()` 的惰性默认值。** Go 在没有统计信息时设成 `{RowCount: 1}`；`newPointGetPlan` 总会设置，Rust 的读取是 `&self`，不做惰性设置。
3. **`MemoryUsage`。** `emptyPointGetPlanSize` 是 Go 64 位上的 `unsafe.Sizeof(PointGetPlan{})`（528，govec 校准）。`FieldType.MemoryUsage` 计 `cap(Elems)`：Go 的元数据由 `encoding/json` 解码，切片按它的增长规则分配（3 个元素容量为 4），Rust 的 `Vec` 克隆后容量等于长度（D02.3 已记录的差异）。govec 回放按这个容量差调整后比较，其余逐字节相同。
4. **`ExplainInfo`** 是桩（§4），所以 `BuildPlanTrace` 和 EXPLAIN 文本要等 D10.9。

## 6. 唯一索引点查与 schema（评审要求）

- **NULL 不是点查。** `getNameValuePairs` 遇到 NULL 常量返回 nil（`a = NULL`、多列索引中有一列为 NULL）；`IS NULL` 不是等值条件。govec `fast` 有这几种语句。
- **new collation。** 字符串常量先设成列的 collation（`getNameValuePairs`），比较用列的 collator；key 由 `codec.EncodeKey` 编码，字符串按 collation 的 sort key 编码。`uidx` 记录约四分之三开 new collation、四分之一关，列有 `utf8mb4_bin` / `general_ci` / `unicode_ci` / `0900_ai_ci` / `binary`，key 逐字节比较。
- **restored data。** 开 new collation 时，非 binary collation 的字符串列在索引值中带原值（restored data，在 handle 之后）；点查只从索引值解 handle（`decode_handle_in_index_value`），`uidx` 的索引值按 Go 写入时的格式带上 restored data（486 条），执行器必须跳过它读出正确的 handle。
- **全局索引。** 分区 ID 从索引值中解出（`SplitIndexValue`），行在该分区读；语句显式选了分区而该分区不在其中时不出行（`matchPartitionNames`）。`uidx` 有 328 条全局索引记录。
- **ErrNotExist。** 值转成列类型时溢出、截断、过长，或枚举名不存在，值不可能在索引中：`ErrNotExist`，执行器不读任何 key 直接返回空。
- **不一致。** 索引有、行没有：`ReportLookupInconsistent` 的错误文本与 Go 相同（每条非聚簇主键的 `uidx` 记录都回放一次）。
- **schema 与 UniqueID。** `TryFastPlan` 把 `PlanID`、`PlanColumnID` 清零；计划 ID 由 `newPointGetPlan` 分配（为 1）；schema 各列的 `UniqueID` 是列的 offset（`colInfoToColumn`），行 checksum 列是 `ExtraRowChecksumID`，`PlanColumnID` 不变（为 0）。govec 逐条比较计划 ID、每列的 ID / UniqueID / Index / 类型和最终的 `PlanColumnID`，D10.6 的估算依赖这些值。

## 7. 测试

- **govec 领域 `fastplan`**（tracker `govec/domains/fastplan.go`，5370 条）。
  - `fast`（2199 条，`crates/planner/tests/govec_fastplan.rs`）：语句经 Go parser、preprocess（mock info schema）后交给 `TryFastPlan`，比较是否出计划及计划的全部字段与 warning。Rust 的 preprocess 还不能解析基表（D06.3 第 2 部分），回放时自己把 FROM 中唯一的表名解析到记录的表并补上库名（Go 的 preprocess 也这样做）。Go 解析或 preprocess 失败的 218 条跳过。结果（第 1 部分时）：1811 条与 Go 相同（其中 477 条出点查），170 条停在边界桩，桩的条数按块和 Go 的结果固定在测试中：D02.2（注释 hint）30、D06.5 26、D10.1（TableDual）62、D10.8（BatchPointGet）14、D10.9（trace）38。第 2 部分之后见 §9.6。
  - `uidx`（3171 条，`crates/executor/tests/govec_fastplan_uidx.rs`）：先直接比较两个编码函数的 key、错误、转换后的值和 warning；Go 能建出索引值和行的 2596 条再经完整的点查执行器回放：执行器读的 key 必须依次是 Go 的索引 key 和行 key，返回的行与 Go 解码的相同；去掉行后必须报 Go 的不一致错误。
  - CI：arm64 job 回放 arm64 向量；`govec_fastplan_uidx` 也在 `TZ=America/Sao_Paulo` 下运行。
- **单测**（`core/point_get_plan/tests.rs`）：`OperatorInfo`（无符号 handle、加锁、redact 的 ON / MARKER）、`PrunePartitions` 各分支、`isInExplicitPartitions`、`Clone` 的错误、各桩、点更新 / 点删除的 handle 列（`buildHandleCols`）、`getPointGetValue`、UPDATE / DELETE 停在 X。执行器单测（`point_get/tests.rs`）新增唯一索引点查：读到的 key、行、无索引项、不一致错误。

## 8. 可能的上游问题

无。

## 9. 第 2 部分（VSJ-06：批量点查的计划）

VS-Join 工作项 VSJ-06（BatchPointGet 计划与执行器，[VS-Join plan](../VS-Join/plan.md) §4.6）。执行器部分见 [D12.1 spec](../D12.1-read-executors/spec.md) §16。

### 9.1 范围

函数清单是 `specs/VS-Join/functions.tsv` 中 item 为 VSJ-06、`not_ported` 为空的 33 行（1201 行 Go）。`dedupHandles` 按维护者决定（2026-12-05，选项 1）移到 VSJ-05b（它唯一的调用方是 index join 的读表构造），不在本项。

| 块 | Go | Rust | 函数 |
|---|---|---|---|
| D10.8 | `point_get_plan.go` | `crates/planner/src/core/point_get_plan.rs` | `tryWhereIn2BatchPointGet`、`newBatchPointGetPlan`、`BatchPointGetPlan` 的 22 个方法（含 `PrunePartitionsAndValues`、`MemoryUsage`、`LoadTableStats`） |
| D09.0 | `initialize.go` | `crates/planner/src/core/initialize.rs` | `BatchPointGetPlan.Init` |
| D10.2 | `find_best_task.go` | `crates/planner/src/core/find_best_task.rs` | `convertToBatchPointGet`（一般路径） |
| D10.5 | `plan_cost_ver2.go` | `crates/planner/src/core/plan_cost_ver2.rs` | `BatchPointGetPlan.GetPlanCostVer2` |
| D12.1 | `batch_point_get.go`、`builder.go` | `crates/executor/src/batch_point_get.rs` | 执行器 6 个函数（D12.1 spec §16） |

不移植的行：点更新 / 点删除及其子查询检查（写路径，X）；两个测试钩子；`getPartitionIdxs`、`getHashOrKeyPartitionColumnName`（分区表，D06.4，保留桩）；执行器的 `LockKeys`、`PessimisticLockCacheGetter.Get`（加锁读，X）和缓存表的 `cacheBatchGetter.BatchGet`、`MockNewCacheTableSnapShot`（D06.4）。

converge（`--part specs/VS-Join/functions.tsv --item VSJ-06`）：D10.8 24/24、D09.0 1/1、D10.2 1/1、D10.5 1/1、D12.1 6/6，共 33/33。

### 9.2 承载方式

1. **计划共享，裁剪结果返回（N1 §3.4）。** Go 的执行器在建立时调用 `PrunePartitionsAndValues`，把去重后的 `Handles`、去掉 NULL 与不存在值后的 `IndexValues`、`PartitionIdxs` 写回计划（计划缓存中的计划也被改写）。Rust 的计划是共享的 `Arc`，这三项放进返回的 `BatchPointGetValues`，执行器持有它们；计划本身不变。Go 返回的 `handles` 在唯一索引（非聚簇主键）时为 nil，Rust 为空。读会话的三项（`StmtCtx`、`SQLMode`、`ConnectionID`，`EncodeUniqueIndexValuesForKey` 用）由调用方传入（`M-CTX`，同 §2 第 6 条）。
2. **`Init`。** Go 的 `Init` 读 `ctx` 分配计划 ID 并设置统计信息、schema、名字；Rust 的 `init` 拿 `PlanCtx`。一般路径中 Go 在加 Selection 之前或最后调用一次 `Init`，参数相同，Rust 在一处调用（代码注释写明）。
3. **`ToPB`。** Go 的 `ToPB` 返回 nil；Rust 的固有方法同样返回 `None`。`PhysicalPlan::to_pb` 在 trait 上不能表达"对根上的点查返回 nil 而不出错"，所以根计划的 `ToPB`（`postprocess` 的 `ppHasPointGet`）对点查和批量点查都不做，这与 Go 生成向量的一侧相同（tracker 的 `postprocess.go` 也把批量点查列入 `ppHasPointGet`）。
4. **`MemoryUsage`。** `emptyBatchPointGetPlanSize` 是 Go 64 位上的 `unsafe.Sizeof(BatchPointGetPlan{})`（576）；`FieldType` 的 `cap(Elems)` 差异同 §5 第 3 条，govec 回放按容量差调整。
5. **EXPLAIN。** `ExplainInfo` / `ExplainNormalizedInfo` / `OperatorInfo`（含 `AccessObject`）归 VSJ-07（join 与批量点查的 EXPLAIN），计划的 explain 分支停在 `blocked-by:D10.9`；快速路径打开 `tidb_enable_optimize_trace` 时同样停在 D10.9。

### 9.3 两条路径

- **快速计划**：`TryFastPlan` 先试 `tryWhereIn2BatchPointGet`（单表、无 ORDER BY / GROUP BY / LIMIT / HAVING / DISTINCT / 窗口、WHERE 是一个 `IN`，列是 int handle 或唯一索引的全部列，值是字面量或参数标记），与 Go 逐条相同。这是 `SELECT ... WHERE pk IN (1,2,3)` 实际走的路径。
- **一般路径**：`findBestTask` 的候选中，点查候选的范围多于一个时 `convertToBatchPointGet`（只接受 `PropMatched`；int handle 路径记 handle，唯一索引路径记索引值，过滤条件放到上面的 Selection）。语句中的 `IN (...)` 在一般路径上要先改写成 `in` 函数，`in` 函数类尚未移植（VSJ-10），所以 `WHERE pk IN (...)` 在一般路径上照旧停在既有的 `blocked`；`a = 1 OR a = 2` 等能出多个点范围的条件已经可以走到批量点查。

### 9.4 边界桩

| 位置 | 情况 | 处理 |
|---|---|---|
| `newBatchPointGetPlan` | 分区表要看分区表达式（`partitionTable.PartitionExpr`） | `blocked-by:D06.4`（分区表对象是 D06.4 第 2 部分） |
| `PrunePartitionsAndValues` / `getPartitionIdxs` | 分区表按值映射到分区（`GetPartitionIdxByRow`） | `blocked-by:D06.4`；全局索引读表 ID，不裁剪，已移植 |
| `GetAvgRowSize`（`plan_cost_ver1.go`） | `tidb_replica_read=closest-adaptive` 的行大小 | `blocked-by:D10.5`；执行器按点查的做法改读 leader（D12.1 spec §16.3） |
| `ExplainInfo` / `OperatorInfo` | EXPLAIN 文本 | VSJ-07 已移植（D10.3 spec §12） |

### 9.5 与 Go 的差异

1. 裁剪结果不写回计划（§9.2 第 1 条，Go `point_get_plan.go` `PrunePartitionsAndValues` 末尾的 `p.Handles = ...` / `p.IndexValues = ...` / `p.PartitionIdxs = ...`）。Go 之后读到的计划（例如 `EXPLAIN ANALYZE` 的执行信息、同一缓存计划的下一次执行）看到的是裁剪后的值；Rust 的计划总是原值。EXPLAIN 是 VSJ-07 的，届时由执行器提供裁剪后的值。
   - **对计划缓存的可见影响**（#754 评审在 Go v8.5.8 上验证；维护者 2026-12-05 在 #756 选定方案 A：保持 Rust 现在的行为）：只在 Go 默认的会话级缓存（`tidb_enable_instance_plan_cache = OFF`）下，Go 才把去重后的 `Handles`、去掉 NULL 的 `IndexValues` 写回缓存中的计划（执行器建立时 `buildBatchPointGet` → `PrunePartitionsAndValues`，`executor/builder.go:5554`、`planner/core/point_get_plan.go:788-797`、`:850`、`:746-753`；会话级缓存命中时不克隆，`plan_cache.go:258-260`），下一次执行时 `rebuildRange` 的长度检查失败（`plan_cache_rebuild.go:240-242` `Handles length diff`、`:258-260` `IndexValue length diff`），`RebuildPlan4CachedPlan` 加警告 `skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles length diff`（`:39-41`）并重新生成计划（Go 自己的测试 `plan_cache_partition_table_test.go:259`、`:742-744` 用的就是默认的会话级缓存）。打开实例级缓存（`ON`）时，Go 放进缓存之前克隆一次计划（`plan_cache.go:320-328`），每次命中再克隆一次（`:253-256`，`CloneForInstancePlanCache`），`BatchPointGetPlan.CloneForPlanCache` 深拷贝 `Handles` 与 `IndexValues`（`plan_clone_generated.go:301-304`），执行器只改本次执行的副本，所以下一次执行照常命中、没有警告。tidb-rs 只移植实例级缓存，行为跟随打开实例级缓存的 Go（A3（计划缓存的架构例外）§0、§2.3 第 9c 行，负责人在 #305 确认；台账 R14（实例级缓存默认打开））：裁剪结果交给执行器，计划不变（§9.2 第 1 条），下一次执行命中缓存、没有这条警告。例：`prepare s from 'select * from ti where id in (?,?)'`，先用 `(1,1)` 再用 `(1,2)` 执行，`@@last_plan_from_cache` 在默认设置的 Go 为 0（带上面的警告），在 tidb-rs 和打开实例级缓存的 Go 为 1（没有警告）；`uk in (?,?)` 先用 `(NULL,1)` 再用 `(1,2)` 同理。返回的行相同。会话级缓存的这次重建不移植（A3 §0、R14），这与 #665 / R48（会话级缓存在空范围上原地改写 `PhysicalTableScan.Ranges`）是同一类差异。
   - **在 `tools/ab` 中的表现**（#789）：`tools/ab` 对照的 Go 用默认的会话级缓存，所以上面的差异在预处理语句中显示为只差一条警告的不一致（行相同）。周跑 47510706367 中 tpcc 的 `no_item_batch`（`SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id IN (?, ?, ?, ?, ?)`，`tools/ab/src/tpcc.rs` 的边界用例：先 `500, 1, 500, 100000, 42`，去重后剩 4 个 handle，再 `0, -1, 100001, 100002, 100003`）在 fallback 与 strict 两种模式下都由新栈答复，Go 多出 `Warning 1105 skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles length diff`；`tools/ab/workloads/prepared.sql:33`（`id IN (?, ?, ?)`，先 `5, 5, 5` 再 `3, 2, 1`）是同一情形。台账 R56（扩展 R48 的同类差异，覆盖这两处，警告文本逐字匹配）记录它，负责人 2026-12-08 已批准（比较器把这两处记为 `ruled:R56`，不算一致）。原型的 warning 容差 T6 只用于原型答复的语句，与此无关，也不匹配带 `, Handles length diff` 后缀的文本。钉住 tidb-rs 行为的会话测试：`crates/session/src/tests/sbtest_results.rs` 的 `prepared_batch_point_get_after_duplicate_handles_still_hits_the_cache`。
   - 节点上的可达性：本 PR 当初写的"原型 IR 在进入新栈之前就对 `... IN (?,?)` 返回 1235（`crates/sql/src/ir.rs:805`）"已经不成立：路由器准备二进制协议的 `IN (?, ?)` 时由新栈答复（#712，LIKE 与 IN 表达式函数），上面的周跑就是在节点上观察到的。
2. 根计划不调用 `ToPB`（§9.2 第 3 条）：Go 调用后得到 nil，结果相同。
3. `BatchPointGetPlan.OperatorInfo`（Go `pkg/planner/core/point_get_plan.go`）在 `tidb_redact_log` 为 `ON` / `MARKER` 时把每个 handle 写成 `?` / `‹h›`，与 `PointGetPlan.OperatorInfo` 一致；v8.5.8 总是写原值。这是 v8.5.8 之后上游的安全修复 `61069`（宪章第一条 2，`go-fix`），台账 R105（待负责人批准）。测试：`point_get_plan/tests.rs` 的 `batch_explain_info_redacts_handles`。

### 9.6 测试

- **govec `fastplan` 的 `fast`**：原来停在 `blocked-by:D10.8` 的 14 条中，13 条与 Go 相同，1 条打开了优化器 trace，停在 D10.9（`EXPECTED_BLOCKED` 中的 `("D10.9", "Batch_Point_Get", 1)`）。现在为 1850 条与 Go 相同，131 条停在边界桩。tracker 的生成器为批量点查补了全部字段（`fpBatchOut`：handle、索引值及其参数、列、schema、`MemoryUsage`、`PrunePartitionsAndValues` 的结果），并新增 `sys/fast_batch`（42 条语句 × 各会话设置）和 `sys/fast_batch_sess`（会话变量的特殊组合）。新字段的向量要由 tracker CI 重新生成（amd64 与 arm64），在提交之前，回放只比较旧向量记录的字段（`trim_batch_to_go`）。tracker CI 生成的新向量（run 47458047002，amd64 与 arm64）已经提交（tracker#191 `55eb8e2`，本仓库 `f1ad259e`）；关掉 `trim_batch_to_go`、`align_batch_to_go`、`without_batch_point_get_pb` 后，三个领域都是 0 差异，这三个过渡开关已经不起作用。
- **govec `findbest`**：原来固定的 7 条 `D10.8` 差异去掉，0 diff；tracker 的 `fbDump` 为批量点查补了表、handle、索引、索引值、访问条件、`keep_order`、`desc`，旧向量只有 `other` 标记，回放对旧向量按 Go 记录的键比较（`align_batch_to_go`）。
- **govec `postprocess`**：原来固定的 `D10.8` 差异（缺 6、计划 2）去掉；批量点查列入 `has_point_get`，旧向量中 Go 对含 `Batch_Point_Get` 的根计划记下了 `pb`，回放对旧向量去掉它（重新生成后 Go 一侧也不再记录）。
- **单测**（`core/point_get_plan/tests.rs`）：`batch_trivial_methods`（`Clone` 的错误文本、`Cost` / `SetCost`、`Attach2Task` / `ToPB` 为空、`GetAvgRowSize` 停在 D10.5）、`batch_prune_deduplicates_handles`（去重保持首次出现的顺序、计划不变、分区表停在 D06.4）、`batch_prune_drops_null_index_values`（去掉 NULL 值、唯一索引不返回 handle、分区表停在 D06.4、全局索引不裁剪）。
- **会话测试**（`crates/session/src/tests.rs` `batch_point_get_by_primary_key_returns_go_rows_and_columns`）：`SELECT id, k FROM sbtest1 WHERE id IN (1,2,3)` 的行与列元数据（类型、flag、长度、库表名）与 Go 相同，计划是 `BatchPointGet`；`IN (3, 1, 9, 3)` 去重并保持顺序。
