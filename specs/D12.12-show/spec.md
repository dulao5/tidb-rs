# D12.12 SHOW 语句（新栈）：spec

状态：维护者已确认切片方案（2026-12-08，`SHOW1A`、`SHOW1B`、`SHOW2`、`SHOW3` 已合并，`SHOW4`、`SHOW5` 已完成）。基线：Go TiDB v8.5.8（`8b857efa2`）。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)（第一条 Go v8.5.8 是规格、第四条 3 边界桩、第五条 不支持就报错、第九条 决定权）、[CLAUDE.md](../../CLAUDE.md)（规则 3 边界桩、8 defer 顺序、9 共享计划不可变、11 生产调用方、13 原型冻结、15 WIP 上限）、[N1 spec](../exceptions/N1-plan-expr-repr/spec.md)（计划树表示）、[N2 spec](../exceptions/N2-session-split/spec.md)（执行器不持有会话）、[N13 spec](../exceptions/N13-shared-metadata/spec.md)（共享元数据只读）、[VS1 计划](../VS1-vertical-slice/plan.md) §4.3–§4.6（路由器与上一条语句状态）。任务表：[tasks.md](tasks.md)。

---

## 0. 结论先行

1. 在每周 `integrationtest`（`--new-stack=fallback`，run `47950066293`）中，`SHOW statements other than SHOW VARIABLES/WARNINGS/ERRORS` 是第四大 `unsupported` 来源（共 **600** 条语句，覆盖 23 种 `SHOW` 变体；另有 **22** 条 `DESC <tbl>` / `DESCRIBE <tbl>` 停在语法占位符 `ExplainStmt#5/#6`，**25** 条 `SHOW GRANTS FOR` 停在 `ShowStmt#13`，以及 **72** 条 `SHOW VARIABLES` / `SHOW WARNINGS` 由原型返回匹配结果）。
2. 所有 23 种变体在 `tidb-parser` 中均已解析为类型化 `Stmt::Show(ShowStmt)`，但路由器（`crates/poc/session/src/router/`）目前在步骤 1 将非 `SELECT` / `EXPLAIN <SELECT>` 的 `SHOW` 一律以 `Reason::Kind` 送往原型，由 `crates/sql/src/ir.rs:474` 返回错误 `1235`。
3. 按语句数从高到低、兼顾评审粒度与 WIP 块上限（当前 `6 / 15`），分为六个子切片推进（`SHOW1A`、`SHOW1B`、`SHOW2`、`SHOW3`、`SHOW4`、`SHOW5`）：
   - **`SHOW1A`（本切片，37 条）**：打通 `SHOW` 全链路骨架（`preprocessor.resolveShowStmt`、`LogicalShow` / `PhysicalShow`、`PlanBuilder.buildShow`、`buildShowSchema`、`ShowBaseExtractor`、`ExecutorBuilder.buildShow`、`ShowExec` 骨架与动态 `VARCHAR` 列宽更新、路由器放行），并率先实现无跨块前置依赖的三类 `SHOW CREATE`：`SHOW CREATE VIEW`（18 条）、`SHOW CREATE SEQUENCE`（18 条）、`SHOW CREATE DATABASE`（1 条）。`SHOW WARNINGS` / `SHOW ERRORS` / `SHOW VARIABLES` 保持走原型路径，确保 `--new-stack=strict` 零退化；其余尚未移植的 `ShowStmtType` 在 `ExecutorBuilder.buildShow`（`open` 之前）返回显式 `blocked("D12.12", ...)`，在 `fallback` 模式下无副作用退回原型。
   - **`SHOW1B`（381 条）**：`SHOW CREATE TABLE`（375 条，含 `AppendPartitionInfo` 159 条分区表与 `D06.2` 只读 `NextGlobalAutoID`）+ `SHOW TABLE ... NEXT_ROW_ID`（6 条，`ShowNextRowID` / `ShowNextRowIDExec`），并在 `tools/ab` 补齐 `A` 侧会话独有的 `CREATE INDEX ... TYPE HYPO` 跳过判定。
   - **`SHOW2`（116 条 + 22 条 `DESC <tbl>`）**：目录与元数据类 `SHOW`（`SHOW INDEX` 44、`SHOW COLUMNS` 37、`SHOW [FULL] TABLES` 17、`SHOW DATABASES` 8、`SHOW COLLATION` 4、`SHOW CHARACTER SET` 2、`SHOW OPEN TABLES` 2、`SHOW MASTER STATUS` 1 + `SHOW BINARY LOG STATUS`、`SHOW PRIVILEGES` 1、`SHOW BUILTINS` 1），补齐 `D06.4` `NewColDesc` / `ColDescFieldNames`、`D06.6` `PERFORMANCE_SCHEMA`（33 张预定义虚拟表及索引）与 `METRICS_SCHEMA`（637 张指标虚拟表）注册、`D04.1` `GetDynamicPrivileges`、`D00.3` `IsSystemView`、`D08.2` `GetBuiltinList` 以及 `D02.2` `ExplainStmt#5/#6`（`DESC` / `DESCRIBE` / `EXPLAIN <tbl> [col]`）。视图上的 `SHOW COLUMNS` / `DESC`（4 条）在 `ExecutorBuilder::build_show`（`open` 前）诚实保持 `blocked-by:D09.1`（`BuildDataSourceFromView`）。
   - **`SHOW3`（34 条）**：`SHOW [GLOBAL|SESSION] BINDINGS`（`D12.12` + `D13.2` 完整 11 列 `mysql.bind_info` 实时读取 25 条；`tools/ab` `SESSION_BINDING` 跳过 `A` 侧会话绑定生效期间的 `SHOW [SESSION] BINDINGS` 9 条）。
   - **`SHOW4`（19 条）**：`SHOW STATS_{HISTOGRAMS, TOPN, LOCKED, BUCKETS}`（`D12.12` + `D11.2` `GetLockedTables` 与按需完整统计信息加载）。
   - **`SHOW5`（8 条 + 25 条 `SHOW GRANTS FOR`）**：`SHOW GRANTS`（`D12.12` + `D04.1` `ShowGrants` / `FindEdge` + `D02.2` `ShowStmt#13`）。
   - 依赖 `information_schema.tables` / `information_schema.engines` 内存表内部 SQL 执行的 `SHOW TABLE STATUS`（3 条）与 `SHOW ENGINES`（1 条）保持 `blocked-by:D10.11`。

---

## 1. Go v8.5.8 行为逐层核对（`SHOW1A` 范围）

### 1.1 语法与 AST（`D02.1`）

1. **`ShowStmt.NeedLimitRSRow`**（`pkg/parser/ast/dml.go:3574-3603`）：
   - 当会话设置了 `@@sql_select_limit`（不等于 `math.MaxUint64` 且非 `InRestrictedSQL`）时，`TryAddExtraLimit`（`pkg/planner/core/preprocess.go:101-111`）仅在 `show.Limit == nil && show.NeedLimitRSRow()` 为真时追加 `LIMIT <SelectLimit>`。
   - 返回 `true` 的 12 种类型：`ShowEngines`、`ShowDatabases`、`ShowTables`、`ShowColumns`、`ShowTableStatus`、`ShowWarnings`、`ShowCharset`、`ShowVariables`、`ShowStatus`、`ShowCollation`、`ShowIndex`、`ShowPlugins`；其余（含 `ShowCreate*`、`ShowGrants`、`ShowBindings`、`ShowStats*`、`ShowOpenTables`、`ShowErrors` 等）一律返回 `false`。
   - Rust `ast::ShowStmt`（`crates/parser/src/ast.rs:1105`）补齐 `pub column: Option<Box<ColumnName>>` 与 `pub limit: Option<Box<Limit>>` 字段（供 `TryAddExtraLimit` 与后续 `DESC tbl col` 使用），并移植 `ShowStmt::need_limit_rs_row`。

### 1.2 预处理与名字解析（`D09.0`）

1. **`Preprocessor::enter` 与 `resolveShowStmt`**（`pkg/planner/core/preprocess.go:324-327, 1889-1909`）：
   - 进入 `*ast.ShowStmt` 时设置 `p.stmtTp = TypeShow`、`p.showTp = node.Tp`，并调用 `resolveShowStmt(node)`：
     - 若 `node.DBName == ""`：当 `node.Table != nil && node.Table.Schema.L != ""` 时设 `node.DBName = node.Table.Schema.O`，否则设 `node.DBName = CurrentDB`；
     - 否则（`node.DBName != ""`）若 `node.Table != nil && node.Table.Schema.L == ""`，则设 `node.Table.Schema = NewCIStr(node.DBName)`。
      - `node.User != nil && node.User.CurrentUser` 分支：`SHOW5` 已在 `ast::ShowStmt` 补齐 `user: Option<UserIdentity>` 与 `roles: Vec<RoleIdentity>`，并在 `Preprocessor::resolve_show_stmt` 将会话 `vars.user` 的 `username`、`hostname`、`auth_username`、`auth_hostname` 填入 `node.user`（对齐 `preprocess.go:1899-1908`）。
2. **`ShowStmt.Accept` 子节点遍历顺序**（`pkg/parser/ast/dml.go:3528-3571`）：
   - 依次访问 `Table`、`Column`、`Pattern`、`Where`、`Limit`（同时在 `plan_cacheable_checker::Walker::stmt` 与 `statement_table_names` 中按相同顺序收集 `show.table` 与 `WHERE` 子查询中的表名，供会话在同步规划前预热 `InfoSchema` SIEVE 表缓存）。
   - 访问 `Table` 时触发 `Leave` 中的 `handleTableName`（`preprocess.go:536-553, 1615`）：对不存在的表结合 `PrivilegeManager` 按 `TypeShow`（`AllPrivMask`）做缺失表防探测权限检查（`1142` vs `1146`，裁定 `R31`），成功后将 `TableNameW` 写入 `ResolveContext`。
   - 注：Go `tableByName` 第 537 行对 `ShowCreateView` / `ShowCreateSequence` 调用 `temptable.DetachLocalTemporaryTableInfoSchema(is)` 忽略会话本地临时表；`tidb-rs` 为只读节点，不支持 `CREATE TEMPORARY TABLE`（会话没有 `LocalTemporaryTables` 叠加层），`is` 天然不含本地临时表，语义与 Go 一致。

### 1.3 逻辑计划、谓词提取与物理计划（`D09.16`、`D10.1`、`D10.2`、`D10.6`、`D10.11`）

1. **`ShowContents`、`LogicalShow` 与 `PhysicalShow`**：
   - `LogicalShow`（`pkg/planner/core/operator/logicalop/logical_show.go:34-155`）：内嵌 `LogicalSchemaProducer`、`ShowContents` 与 `Extractor: Option<Arc<ShowBaseExtractor>>`。
     - `Init`（`:81`，`D10.11`）：算子类型 `plancodec.TypeShow`（`"Show"`），`selectOffset = 0`。
     - `DeriveStats`（`:114`，`D10.6`）与 `getFakeStats`（`:146`，`D10.11`）：`RowCount = 1`，每个输出列 `ColNDVs[UniqueID] = 1`。
     - `FindBestTask`（`:95`，`D10.2`）转调 `findBestTask4LogicalShow`（`pkg/planner/core/find_best_task.go:120-131`）：当 `!prop.IsSortItemEmpty() || planCounter.Empty()` 时返回 `InvalidTask`；否则构造 `PhysicalShow`（`PhysicalShow.Init`，`pkg/planner/core/initialize.go:156`，`D09.0`），扣减 `planCounter.Dec(1)`，装入 `RootTask` 返回。
   - `PhysicalShow`（`pkg/planner/core/physical_plans.go:2791-2807`，`D10.1`）：
     - `MemoryUsage`（`:2800`）与 `ShowContents.MemoryUsage`（`logical_show.go:70`）按 Go 64 位结构体尺寸常量实现；
     - 实例级计划缓存（`A3`）：与 Go `isPhysicalPlanCacheable` 一致，`PhysicalShow` 不可缓存（`instance_cacheable() == false`）。
2. **`ShowBaseExtractor`**（`pkg/planner/core/show_predicate_extractor.go:43-130`，`D10.11`）：
   - `Extract()`（`:56`）：
     - 若 `show.Pattern` 存在且模式表达式是字符串字面量（`*ValueExpr`）：用 `stringutil.CompilePattern(ptn, '\\')` 编译；若 `stringutil.IsExactMatch(patTypes)` 为真，设 `field = strings.ToLower(string(patValue))`，否则设 `fieldPattern = strings.ToLower(ptn)`，返回 `true`；
     - 若模式表达式是列名（`*ColumnNameExpr`，如 `SHOW COLUMNS FROM t LIKE id`），返回 `false`（交由上层 `buildSelection` 报错 `1054 Unknown column`）；
     - 若无 `Pattern` 但 `show.Column` 非空（`DESCRIBE t col`），设 `field = show.Column.Name.L`，返回 `true`；
     - 其余情况返回 `false`。
   - `FieldPatternLike()`（`:123`）：`fieldPattern == ""` 返回 `None`；否则取 `utf8mb4_bin`（`mysql.UTF8MB4DefaultCollation`）对应的 `WildcardPattern`，以转义符 `'\\'` 编译 `fieldPattern`。
   - `ExplainInfo()`（`:85`）：按 `Tp` 选择键名（`field` / `table` / `database` / `collation` / `db_name`；`ShowAffinity` 与 `ShowStatsMeta` 在 Go 中未进 `switch`，`key` 为 `""`，照搬 Go），格式化 `key:[...]` / `key_pattern:[...]`。
3. **`PlanBuilder.buildShow` 与 `buildShowSchema`**（`pkg/planner/core/planbuilder.go:3664-3846, 5934-6217, 6365-6373`，`D09.16`）：
   - 从 `b.resolveCtx.GetTableName(show.Table)` 取出预处理阶段解析好的 `TableNameW` 填入 `ShowContents.Table`。
   - 按 `show.Tp` 分支执行：
     - `ShowDatabases | ShowVariables | ShowTables | ShowColumns | ShowTableStatus | ShowCollation | ShowAffinity`：对 `ShowTables` / `ShowTableStatus` 若 `p.DBName == ""` 返回 `ErrNoDB`（`1046`）；若 `ShowBaseExtractor.Extract()` 成功则挂载 `p.Extractor` 并置 `buildPattern = false`。
     - `ShowCreateTable | ShowCreateSequence | ShowPlacementForTable | ShowPlacementForPartition`：在 `b.is` 中查表判断 `isView` / `isSequence`，并按 `isView` 追加 `ShowViewPriv`（报错动词 `"SHOW VIEW"`）或 `AllPrivMask`（报错动词 `"SHOW"`）到 `b.visitInfo`。
     - `ShowConfig`：追加 `ConfigPriv`（`ErrSpecificAccessDenied("CONFIG")`）。
     - `ShowCreateView`：依次追加两条 `visitInfo`——`SelectPriv`（`"SELECT"`）与 `ShowViewPriv`（`"SHOW VIEW"`）。
     - `ShowBackups` / `ShowRestores`：追加动态权限 `BACKUP_ADMIN` / `RESTORE_ADMIN`。
     - `ShowStatsExtended | ShowStatsHealthy | ShowStatsTopN | ShowHistogramsInFlight | ShowColumnStatsUsage`：追加 `mysql` 库级 `SelectPriv`（`ErrDBaccessDenied`）；`ShowStatsHealthy` 尝试 `ShowBaseExtractor`。
     - `ShowStatsBuckets | ShowStatsHistograms | ShowStatsMeta | ShowStatsLocked`：追加 `show.Table`（语法已填 `mysql.STATS_*`）的 `SelectPriv`（`"SHOW"`）；`ShowStatsMeta` 尝试 `ShowBaseExtractor`。
     - `ShowReplicaStatus`：返回 `ErrNotSupportedYet("SHOW {REPLICA | SLAVE} STATUS")`（`1235`，这是 Go 自身的永久报错，非边界桩）。
     - `ShowTableNextRowId`（`SHOW1B` 移植）与 `ShowRegions` / `ShowDistributions`（`D09.17`，`X`）：返回各自块的 `blocked(...)` 边界桩。
   - 调用 `buildShowSchema(show, isView, isSequence)` 生成输出 `Schema` 与 `NameSlice`，并为每列分配 `AllocPlanColumnID()`。
   - 若 `show.Pattern != nil && buildPattern`：以输出第 0 列列名构造 `Column LIKE Pattern`（`Escape = '\\'`），调用 `b.buildSelection` 包裹 `LogicalSelection`。
   - 若 `show.Where != nil`：调用 `b.buildSelection` 包裹 `LogicalSelection`。
   - 若 `show.Limit != nil`：调用 `b.buildLimit` 包裹 `LogicalLimit`。
   - 若包裹了上述任一算子（`np != p`）：置 `b.optFlag |= FlagEliminateProjection`，并在顶部包裹恒等 `LogicalProjection`（克隆各列并分配新 `UniqueID`）。
   - 若 `show.Tp == ShowVariables || show.Tp == ShowStatus`：按第 0 列包裹升序 `LogicalSort`。
4. **`PlanBuilder.buildExplain` 中的 `DESC` 分支与 `CheckTableMode` 豁免**（`planbuilder.go:5885-5887`、`optimizer.go:250-252`）：
   - 当 `explain.Stmt` 是 `*ast.ShowStmt` 时，Go `buildExplain` 直接返回 `b.buildShow(ctx, show)`（走普通逻辑/物理优化，而非 `Explain` 算子）。移除 `planbuilder.rs:559` 原有的 `blocked("D09.16", "PlanBuilder.buildShow")` 桩（与 `buildShow` 中登记的 `SHOW TABLE ... NEXT_ROW_ID` / `REGIONS` 边界桩相抵，桩棘轮零净增），由 `optimize.rs` 与 `PlanBuilder::build` 将 `Stmt::Explain` 内嵌 `Stmt::Show` 的分支转入 `build_show`。
   - `CheckTableMode`（`crates/planner/src/core/optimizer.rs:369`）与 Go `optimizer.go:251` 对齐：对 `Stmt::Show` 与 `Stmt::Explain` 直接放行，允许在表处于导入/恢复模式时查看元数据。

### 1.4 执行器与动态列宽（`D12.12`）

1. **`ExecutorBuilder.buildShow`**（`pkg/executor/builder.go:886-918`）：
   - 从 `SessionContext` 提取 `ShowExec` 所需的只读会话快照（`sql_mode`、`user`、`active_roles`、`privilege_manager`、`is` 等，遵循 `N2` 不持有 `&mut SessionContext`）。
   - 对本切片已移植的 `ShowStmtType`（`ShowCreateView`、`ShowCreateSequence`、`ShowCreateDatabase`）构造 `ShowExec`；对尚未移植的 `ShowStmtType` 在 `build_show` 阶段设置 `self.err = Some(blocked("D12.12", ...))`（此时执行器尚未 `open`，`executed_stmts` 不增加，路由器在 `fallback` 模式下恢复检查点并退回原型）。
2. **`ShowExec.Next` 与动态 `VARCHAR` 列宽更新**（`pkg/executor/show.go:133-161`）：
   - 首次 `Next` 时分配结果 `Chunk`，调用 `fetchAll` 填充全部结果行；随后扫描每个 `types.IsTypeVarchar(retType.GetType())` 的列，若某行字符串字节长度 `valLen > retType.GetFlen()`，则将 `retType.SetFlen(valLen)`（Go 默认给 `SHOW` 的 `VARCHAR` 列初始 `Flen = 5`，必须在首批 `Next` 后把实际最大字节长度反映到线协议列定义包的 `ColumnLength` 中）。
   - **不可变计划与 `RecordSet.fields` 衔接（`N13` / `CLAUDE.md` 规则 9）**：
     - `ExecutorBuilder.buildShow` 为 `ShowExec` 克隆独立的 `Schema`（绝不修改共享的 `PhysicalShow` 计划节点）；
     - `ShowExec::next` 通过 `Arc::make_mut` 仅更新自身 `BaseExecutor` 的 `Schema`（并在 `ShowExec` 位于 `SelectionExec` / `LimitExec` / `SortExec` / 恒等 `ProjectionExec` 之下时，通过 `Executor::runtime_schema` 或叶节点列宽同步让顶层 `RecordSet::fields` 在首次 `next` 之后读取到更新后的 `flen`，`RecordSet::close` 在释放 `executor` 前将最新 `schema` 写回 `RecordSet.schema`）。
3. **本切片实现的三个 `fetchShowCreate*` 方法**：
   - **`SHOW CREATE SEQUENCE`**（`show.go:1499-1536`）：
     - `getTable()` 取 `TableInfo`（已由 `preprocess` 解析并校验 `AllPrivMask` 权限）；若 `!tableInfo.IsSequence()`，返回 `exeerrors.ErrWrongObject`（`1347: '<db>.<tbl>' is not SEQUENCE`，注意库名用 `e.DBName.O`）。
     - `ConstructResultOfShowCreateSequence`：按 `sql_mode`（`ANSI_QUOTES` 下双引号，否则反引号，`stringutil::escape`）转义表名，输出：
       `CREATE SEQUENCE <name> start with <Start> minvalue <MinValue> maxvalue <MaxValue> increment by <Increment> {cache <CacheValue> | nocache } {cycle | nocycle }ENGINE=InnoDB[ COMMENT='<output_format(Comment)>']`。
   - **`SHOW CREATE VIEW`**（`show.go:1587-1625`）：
     - 先查 `e.is.SchemaByName(e.DBName)`，不存在返回 `infoschema.ErrDatabaseNotExists`（`1049`）；再 `getTable()`，若 `!tb.IsView()` 返回 `exeerrors.ErrWrongObject`（`1347: '<db.Name.O>.<tb.Name.O>' is not VIEW`）。
     - `fetchShowCreateTable4View`：输出 `CREATE ALGORITHM=<Algorithm> DEFINER=<user>@<host> SQL SECURITY <Security> VIEW <name> (<col0>, <col1>, ...) AS <SelectStmt>`（当 `Definer.AuthUsername == "" || Definer.AuthHostname == ""` 时用 `Username` / `Hostname`，否则用 `AuthUsername` / `AuthHostname`，均经 `stringutil::escape` 转义），追加 4 列 `[tb.Name.O, buf, tb.Charset, tb.Collate]`。
   - **`SHOW CREATE DATABASE`**（`show.go:1628-1695`）：
     - 若绑定了 `PrivilegeManager` 且 `User != nil`，检查 `checker.DBIsVisible(activeRoles, e.DBName.O)`，不可见返回 `dbAccessDenied()`（`1044: Access denied for user '<u>'@'<h>' to database '<DBName>'`，优先取非空 `AuthUsername`/`AuthHostname`）。
     - 查 `e.is.SchemaByName(e.DBName)`，不存在返回 `infoschema.ErrDatabaseNotExists`（`1049`）。
     - `ConstructResultOfShowCreateDatabase`：输出 `CREATE DATABASE [IF NOT EXISTS ]<escaped_db>`；若 `dbInfo.Charset != ""` 输出 ` /*!40100 DEFAULT CHARACTER SET <Charset> [COLLATE <Collate> ]*/`（仅当 `Collate != ""` 且不等于该字符集默认排序规则时输出 `COLLATE`）；否则若 `dbInfo.Collate != ""` 由 `collate::get_collation_by_name` 反查字符集与 `is_default`；若 `dbInfo.PlacementPolicyRef != nil` 追加 ` /*T![placement] PLACEMENT POLICY=<escaped_policy> */`。

### 1.5 路由器（`crates/poc/session/src/router/`）

1. 在 `Router::candidate` / `precheck` 中新增 `Stmt::Show(show)` 分支：
   - `show.unported.is_some()` 返回 `Err(Reason::Ast("unported syntax"))`；
   - `ShowStmtType::Variables` 以及非 `COUNT(*)` 的 `ShowStmtType::Warnings | ShowStmtType::Errors` 返回 `Err(Reason::Kind)`，继续走原型（满足 VS1 §4.5 上一条语句警告归属规则，且不破坏原型已支持的 72 条 `SHOW` 语句）；`SHOW COUNT(*) WARNINGS` / `SHOW COUNT(*) ERRORS`（`count_warnings_or_errors = true`，原型本就返回 `1235`）进入新栈并在 `ExecutorBuilder::build_show` 返回 `blocked("D12.12", ...)`；
   - 对 `show.table`、`show.pattern`、`show.where_`、`show.limit` 复用 `precheck` 的表达式与表名预检查（过滤子查询、未移植函数、非预处理 `?`、用户变量 `@var`）。
2. `stmtctx.GetStmtLabel` 胶水（`crates/session/src/glue.rs:127` 与 `crates/planner/src/core/plan_cache_utils.rs:741`）：补齐 `Stmt::Show(_) => Ok("Show".to_owned())`（与 Go `pkg/parser/ast/ast.go:228` 一致）。

---

## 1.6 `SHOW1B` 逐层核对（`D06.2`、`D09.16`、`D12.12`）

1. **`D06.2` 只读 `NextGlobalAutoID` 分配器切片**（`crates/infoschema/src/autoid/`）：
   - `StoreAllocator`（`pkg/meta/autoid/autoid.go:265-486`）：通过 `run_in_new_txn`（`InternalTxnMeta` 只读内部事务）读取 TiKV meta 哈希中的 `RowID`（`AutoTableIDKey`）、`IncrementID`（`TableInfoVersion5` 起读 `AutoIncrementIDKey`，旧版本表共用 `AutoTableIDKey`）、`RandomID`（`AutoRandomTableIDKey`）与 `SequenceValue`（`SequenceKey`），按 `is_unsigned` 执行无符号或有符号 `+ 1`。
   - `InMemoryAllocator` 与 `table_allocators_for_read`（`pkg/meta/autoid/memid.go:25-159`、`pkg/table/tblsession/table.go:50-61`）：Go 对 `TempTableGlobal` 在 `tbl.Allocators(e.Ctx().GetTableCtx())` 中总是经 `AlternativeAllocators -> GetTemporaryTable` 返回单个 `RowIDAllocType` 的 `inMemoryAllocator`（按 `tblInfo.AutoIncID - 1` 初始化，`SepAutoInc = false`），不访问 TiKV；`table_allocators_for_read` 复现这一行为，使 `SHOW CREATE TABLE` 与 `SHOW TABLE ... NEXT_ROW_ID` 在全局临时表上均与 Go 逐字节一致。
   - `SinglePointAlloc`（`pkg/meta/autoid/autoid_service.go:59, 349-354`）：`AUTO_ID_CACHE = 1` 且 `TableInfo.Version >= 5` 时，`AutoIncrementType` 分配器在 Go 中通过 gRPC 向 `autoid_service` leader 查询内存中维护的下一个自增 ID（`autoid_service` 先将 4000 号段的上界持久化到 TiKV，再从 leader 内存逐个分配，因此 TiKV meta 中的 `IncrementID` 超前于真实下一个自增 ID）；在 `autoid_service` gRPC 客户端（`ClientDiscover`）移植前，`SinglePointAlloc` 通过 `check_read_supported` / `next_global_auto_id` 返回显式 `blocked("D06.2", ...)`（错误 `1235`），绝不返回错误的超前计数值。
   - **建表期边界前置（`Executor::open` 之前）**：`ExecutorBuilder::build_show`（针对 `SHOW CREATE TABLE`）与 `ExecutorBuilder::build_show_next_row_id` 在 `open` 之前调用预检查，使 `AUTO_ID_CACHE = 1` 的 `SinglePointAlloc`（`blocked-by:D06.2`）以及带表达式默认值的 `TIMESTAMP` 列（`get_col_default_expr_value`，`blocked-by:D09.2`）均在执行器打开前终止，确保 `--new-stack=fallback` 无副作用恢复 `StmtCheckpoint` 并回退到原型。
2. **`SHOW CREATE TABLE` 与 `AppendPartitionInfo`**（`pkg/executor/show.go:1064-1496, 1566-1585`、`pkg/ddl/executor.go:934-949`、`pkg/ddl/partition.go:5028-5194`）：
   - 视图与序列分流：`tableInfo.IsView()` 复用 `fetchShowCreateTable4View` 并输出 4 列 `[Name, Create View, character_set_client, collation_connection]`；`tableInfo.IsSequence()` 复用 `ConstructResultOfShowCreateSequence` 并输出 2 列。
   - 列定义：隐藏列跳过；字符集与排序规则按表默认与字符集默认双重比对决定是否显式输出 `CHARACTER SET` / `COLLATE`；生成列（`VIRTUAL` / `STORED`）不输出默认值；`TypeBit` 默认值保留 `DefaultValueBit` 原始非 UTF-8 字节送入 `BinaryLiteral::to_bit_literal_string(true)`；非零 `TIMESTAMP` 字面量默认值通过 `table::column::get_col_default_value` 按会话时区转换；`ON UPDATE CURRENT_TIMESTAMP` 附带 `optional_fsp`；`IsAutoRandomColumnID` 支持 `PKIsHandle` 与 `IsCommonHandle` 聚簇主键并区分默认/自定义 `AutoRandomRangeBits`。
   - 索引、外键、检查约束与表级选项：聚簇 `PKIsHandle` 主键、公开索引（含前缀长度、隐藏列函数索引、`VECTOR INDEX ((<FN>(<col>)))`、`WHERE` 条件索引、`/*!80000 INVISIBLE */`、`/*T![clustered_index] CLUSTERED|NONCLUSTERED */`、`/*T![global_index] GLOBAL */`）、外键（同库省略库名、跨库带 `<ref_schema>.<ref_table>`、`ON DELETE`/`ON UPDATE`、`< FKVersion1` 的 `/* FOREIGN KEY INVALID */`）、公开 `CHECK` 约束（含 `/*!80016 NOT ENFORCED */`）、`DEFAULT CHARSET`/`COLLATE`（`binary` 省略 `COLLATE`）、`COMPRESSION`、`AUTO_INCREMENT`（`> 1` 时输出）、`AUTO_ID_CACHE`、`AUTO_RANDOM_BASE`（`> 1` 时输出）、`SHARD_ROW_ID_BITS` + `PRE_SPLIT_REGIONS`、`COMMENT`、`ON COMMIT DELETE ROWS`、`PLACEMENT POLICY`、`/* CACHED ON */`、`TTL` / `TTL_ENABLE` / `TTL_JOB_INTERVAL`、`AFFINITY`，以及 `AppendPartitionInfo` / `AppendPartitionDefs` / `hexIfNonPrint`（覆盖 `HASH`、`KEY`、`RANGE`、`RANGE COLUMNS`、`LIST`、`LIST COLUMNS`、`DEFAULT` 分区与控制字符转义/十六进制回退）。
3. **`SHOW TABLE ... NEXT_ROW_ID`**（`pkg/planner/core/common_plans.go:81`、`planbuilder.go:3370-3378, 3740-3744`、`pkg/executor/builder.go:382-388`、`show_next_row_id.go:28-96`）：
   - 规划器构造非逻辑计划节点 `ShowNextRowID`（`TP() == ""`，输出 5 列 `DB_NAME`、`TABLE_NAME`、`COLUMN_NAME`、`NEXT_GLOBAL_ROW_ID`、`ID_TYPE`）并登记表级 `SelectPriv`（`ErrPrivilegeCheckFail`）。
   - `ShowNextRowIDExec` 从 `domain.InfoSchema()` 取最新表对象与 `table_allocators_for_read`，按顺序输出每个分配器的下一个全局 ID。
4. **`tools/ab` 会话级 `HYPO INDEX` 跳过**：`CREATE [UNIQUE] INDEX ... TYPE HYPO` 仅在写节点 `A` 的会话内存中生效（不落盘 TiKV），`tools/ab` 按连接追踪每张表上的活动虚拟索引，在 `DROP HYPO INDEX` / `DROP TABLE` 清除前跳过该表上的 `SHOW CREATE TABLE` 与 `SHOW INDEX`，清除后恢复双端比对。

---

## 1.7 `SHOW2` 逐层核对（`D00.3`、`D02.2`、`D04.1`、`D06.4`、`D06.6`、`D12.12`）

1. **`D02.2` `DESC` / `DESCRIBE` / `EXPLAIN <tbl> [col]` 语法、`Restore` 与路由**：
   - `ExplainStmt#5`（`ExplainSym TableName`）与 `ExplainStmt#6`（`ExplainSym TableName ColumnName`）（`crates/parser/grammar/tidb_typed.y:1285-1286`、`tools/parser-port/handport.py`）消除未移植占位符，构造内嵌 `Stmt::Show(Box::new(ShowStmt { tp: ShowStmtType::Columns, table: Some($2), column: None / Some($3), .. }))` 的 `ExplainStmt`。
   - `ExplainStmt::restore`（`crates/parser/src/restore.rs:910-922`）对齐 `pkg/parser/ast/misc.go:216-229`，当 `show_stmt.column` 存在时还原 `DESC <tbl> <col>`。
   - `Router::candidate`（`crates/poc/session/src/router/mod.rs:1026-1030`）将内嵌 `Stmt::Show` 的 `Stmt::Explain` 纳入 `precheck::show_precheck`。
2. **`D06.4` `ColDesc`、`D04.1` `GetDynamicPrivileges` 与 `D00.3` `IsSystemView`**：
   - `ColDesc` / `new_col_desc` / `col_desc_field_names`（`crates/infoschema/src/table/column.rs:859-988`，对齐 `pkg/table/column.go:196-306`）：`default_value` 使用 `Option<Vec<u8>>` 保留原始字节（确保非 UTF-8 `DefaultValueBit` 的 `BIT` 默认值与二进制字符串默认值无损写回 `Chunk`）；覆盖 `CURRENT_TIMESTAMP(<fsp>)`、按会话时区转换的 `TIMESTAMP` 字面量默认值、`PRI`/`UNI`/`MUL` 键标记、`DEFAULT_GENERATED`、`on update CURRENT_TIMESTAMP(<fsp>)`、`VIRTUAL`/`STORED GENERATED` 与 `PlanBuilder` 的 `col_desc_field_names(s.full)`。
   - `get_dynamic_privileges`（`crates/privilege/src/privileges.rs:974-1000`，对齐 `pkg/privilege/privileges/privileges.go:55, 1094`）：返回 Go v8.5.8 内置的 16 项动态权限。
   - `is_system_view`（`crates/infoschema/src/util/misc.rs:100-106`，对齐 `pkg/util/misc.go:258`）：仅 `information_schema` 返回 `true`（`SYSTEM VIEW`），`performance_schema` 与 `metrics_schema` 返回 `false`（`BASE TABLE`）。
3. **`D06.6` `PERFORMANCE_SCHEMA` 与 `METRICS_SCHEMA` 虚拟库注册**：
   - `crates/infoschema/src/perfschema/`（对齐 `pkg/infoschema/perfschema/{const.go, init.go, tables.go}`）：注册 33 张预定义虚拟表及其 `IndexInfo`（通过 `tables::index::new_index` 初始化 `IndexImpl`，列标志位严格保留 Go `ddl.BuildTableInfoFromAST` 产物，例如复合唯一键首列的 `MultipleKeyFlag`）。
   - `crates/infoschema/src/metric_table_def.rs` 与 `metrics_schema.rs`（对齐 `pkg/infoschema/{metric_table_def.go, metrics_schema.go}`）：按字典序注册全部 637 张指标虚拟表定义，移植 `init`、`is_metric_table`、`get_metric_table_def`、`gen_column_infos`、`gen_prom_ql`、`gen_label_condition`、`gen_label_condition_values`、`table_from_meta_for_metrics_table`，并在 `Builder::init_virtual_tables` 中接入两个虚拟库驱动。
4. **`D12.12` 10 类目录与元数据 `SHOW` 执行器方法**（`crates/executor/src/show.rs`、`builder.rs`）：
   - `SHOW DATABASES` / `SHOW SCHEMAS`：`AllSchemaNames` 排序后调用 `move_info_schema_to_front` 将 `INFORMATION_SCHEMA` 旋至首位，并按 `PrivilegeManager::db_is_visible`、`ShowBaseExtractor` 精确/通配过滤输出。
   - `SHOW [FULL] TABLES`：校验 `DBIsVisible`（`1044`）与 `SchemaExists`（`1049`），支持 `fetch_show_info_by_name`、`SchemaTableInfos`（`FULL`）与 `SchemaSimpleTableInfos`，按表级 `AllPrivMask` 过滤可见表并按表名排序输出 `BASE TABLE` / `VIEW` / `SEQUENCE` / `SYSTEM VIEW`。
   - `SHOW [EXTENDED] [FULL] COLUMNS` / `FIELDS` / `DESC`：区分 `Cols`（`EXTENDED` 含隐藏列）与 `VisibleCols`，支持表级与列级（`SelectPriv | InsertPriv | UpdatePriv | ReferencesPriv`）权限可见性过滤及无权限时的 `tableAccessDenied("SELECT")`（`1142`）；在 `ExecutorBuilder::build_show`（`open` 前）对视图（复用 `build_data_source_from_view_blocked()`，`blocked-by:D09.1`）与 `TIMESTAMP` 表达式默认值（`blocked-by:D09.2`）提前拦截，确保 `--new-stack=fallback` 零副作用回退。
   - `SHOW INDEX` / `INDEXES` / `KEYS`：视图直接返回空结果；校验表/列级 `AllPrivMask`（`1142`）；完整覆盖 `PKIsHandle` 整数主键、`IsCommonHandle` 聚簇复合主键与非聚簇 `PRIMARY` 的 `Clustered`（`YES`/`NO`）、`StatsHandle::get_physical_table_stats` 列 `NDV` 基数、前缀长度 `Sub_part`、`Visible`（`YES`/`NO`）、隐藏列函数索引 `Expression`（去掉外层括号，`Column_name` 置 `NULL`）与 `Global`（`YES`/`NO`）。
      - `SHOW COLLATION`、`SHOW CHARACTER SET` / `CHARSET`、`SHOW OPEN TABLES`（TiDB 无表缓存恒返回空集）、`SHOW MASTER STATUS` / `SHOW BINARY LOG STATUS`（`ExecutorBuilder::build_show` 先调用 `sctx.activate_txn()` 激活惰性事务以获取非零 `TxnCtx.StartTS`）、`SHOW PRIVILEGES`（29 项静态权限 + 16 项动态权限）与 `SHOW BUILTINS`（`tidb_expression::get_builtin_list()`）。

---

## 1.8 `SHOW4` 逐层核对（`D11.1`、`D11.2`、`D12.12`）

1. **`SHOW STATS_LOCKED`**（`pkg/executor/show_stats.go:196-263`、`pkg/statistics/handle/lockstats/{lock_stats,query_lock}.go`）：
   - 权限检查由 `PlanBuilder::build_show` 登记 `mysql.stats_table_locked` 表级 `SelectPriv`（报错动词 `"SHOW"`，错误 `1142`）。
   - `StatsReadSnapshot::read_stats_table_locked` 与 `DomainStatsReadSnapshot` 直接扫描 `mysql.stats_table_locked` 的 KV 记录行解码 `table_id`，经 `StatsHandle::get_locked_tables` 返回已锁定物理表/分区 ID 集合。
   - `ShowExec::fetch_show_stats_locked` 读取 `Domain::info_schema()`（最新 `InfoSchema`，对齐 Go `do.InfoSchema()`，显式事务内 DDL 后同样可见最新表与分区）遍历全部 schema 与表：当表未分区或 `SessionVars::is_dynamic_partition_prune_enabled()` 为真时登记表自身（分区表 `Partition_name = "global"`，非分区表 `""`）及各分区定义；静态分区裁剪模式下仅登记各分区定义；最后按 `tid` 升序稳定输出 `[Db_name, Table_name, Partition_name, "locked"]`。
2. **`SHOW STATS_HISTOGRAMS`、`SHOW STATS_BUCKETS` 与 `SHOW STATS_TOPN`**（`pkg/executor/show_stats.go:265-527`）：
   - 权限检查：`SHOW STATS_HISTOGRAMS` / `SHOW STATS_BUCKETS` 校验 `mysql.stats_histograms` / `mysql.stats_buckets` 表级 `SelectPriv`（`"SHOW"`，`1142`）；`SHOW STATS_TOPN` 校验 `mysql` 库级 `SelectPriv`（`ErrDBaccessDenied`，`1044`）。
   - `ExecutorBuilder::build_show` 在构造 `ShowExec` 前对 `StatsHistograms` / `StatsBuckets` / `StatsTopN` 以 `Domain::info_schema()` 调用 `StatsHandle::update(is)`，通过 `idx_ver` 增量同步当前租约周期内刚提交的 `mysql.stats_meta` 更新，消除混合集群写节点 `ANALYZE` 后的租约窗口延迟，同时保持与 Go `StatsCache` 完全一致的按需加载状态（`allLoaded` / `allEvicted` / `unInitialized`）。
   - `ShowExec::version_to_time` 将 TSO 物理毫秒部分转入进程本地时区（`gostd::time::local()`，对齐 Go `oracle.GetTimeFromTS` -> `time.Unix`），构造 `TypeDatetime`（`fsp = 0`）。
   - `append_table_for_stats_histograms` 跳过 `pseudo` 统计表与 `!is_stats_initialized()` 的列/索引，输出 `cardinality::avg_col_size(col, stats_tbl.realtime_count, false)`（索引行 `0`）、`Correlation`、`StatsLoadedStatus::status_to_string()` 及 `CacheItemMemoryUsage` 四项内存字节统计。
   - `append_table_for_stats_buckets` 与 `append_table_for_stats_top_n` 按 `stable_order_col_slice` / `stable_order_idx_slice` 遍历，通过无会话持有的 `value_to_string_with_loc`（传入 `ExprContext::location()`，`N2`）格式化普通列值与单列/复合索引编码键（含 `DATETIME`/`TIMESTAMP` 时区解码与 `FLOAT` 解码）。

---

## 1.9 `SHOW5` 逐层核对（`D02.2`、`D04.1`、`D09.0`、`D09.16`、`D12.12`）

1. **语法动作、`ShowStmt` 字段与 `Restore`**（`D02.1`、`D02.2`，`pkg/parser/parser.y:5140-5208, 9325, 9344`、`pkg/parser/ast/dml.go:3490-3526`）：
   - `tools/parser-port/handport.py` 与 `crates/parser/grammar/tidb_typed.y` 同步移植 `ViewDefiner#0`、`Username#0..#3`（主机名经 `to_lowercase()` 归一化，缺省主机补 `"%"`，`CURRENT_USER` / `CURRENT_USER()` 构造 `current_user: true`）、`UsernameList`、`RolenameComposed`、`RolenameWithoutIdent`、`Rolename`、`RolenameList`、`UsingRoles` 以及 `ShowStmt#7`（`SHOW CREATE USER Username`）与 `ShowStmt#13`（`SHOW GRANTS FOR Username UsingRoles`）。
   - `ShowStmt` 补齐 `pub user: Option<UserIdentity>` 与 `pub roles: Vec<RoleIdentity>`，并在 `ShowStmt::restore` 还原 `SHOW CREATE USER <user>` 与 `SHOW GRANTS [FOR <user> [USING <roles...>]]`（满足 `check_handport.py` 0 diff）。
2. **预处理与计划构建**（`D09.0`、`D09.16`，`pkg/planner/core/{preprocess.go:1899-1908, planbuilder.go:5394, 6053, 6088}`）：
   - `Preprocessor::resolve_show_stmt` 在 `user.current_user` 为真且会话存在 `vars.user` 时填入 `username`、`hostname`、`auth_username`、`auth_hostname`。
   - `build_show_schema` 对 `ShowStmtType::Grants` 在 `s.user.is_some()` 时输出列名 `format!("Grants for {}", u.to_string())`（优先使用匹配权限记录的 `auth_username@auth_hostname`），无 `FOR` 子句时输出 `"Grants for User"`；对 `ShowStmtType::CreateUser` 输出 `format!("CREATE USER for {}", u.to_string())`（执行期在 `ExecutorBuilder::build_show` `open` 前停止于 `D12.12`，保证 `--new-stack=fallback` 无副作用回退）。
   - `PlanBuilder::build_show` 将 `user` 与 `roles` 传入 `ShowContents`，并在 `ShowContents::memory_usage` 计入 `user.to_string().len()`。
3. **权限格式化与角色检查**（`D04.1`，`pkg/privilege/privileges/{privileges.go:933-951, 1026-1036, cache.go:81, 1723-1968, 2119-2205}`）：
   - `UserPrivileges::find_edge` 校验直接角色授予边（`role_graph[to_user].find`），缺失时输出与 Go 一致的 `log_error!("find role failed", "role" => ...)`。
   - `UserPrivileges::show_grants` 与 `MySQLPrivilege::show_grants` 传入显式 `SQLMode`（`N2`）：
     - 若用户名存在于 `mysql.user` 但无精确匹配主机（`!fully_match(user, host)`），立即返回空切片并由 `UserPrivileges::show_grants` 转成错误 `1141`（`ErrNonexistingGrant`）；若用户名不在 `mysql.user` 中，继续检查库/表/列/角色/动态权限表，全部为空时才报 `1141`；`root` 空权限兜底报 `'root'@'%'` 的 `1141`。
     - 全局、库级（使用 `Priv2SetStr`）、表级（使用 `Priv2Str`）、列级（按 `AllColumnPrivs` 顺序聚合且列名排序转义，以 `", "` 连接）、角色授予（直接授予角色按 `'u'@'h'` 排序并以 `", "` 连接）、动态权限（按非 `WITH GRANT OPTION` 在前、`WITH GRANT OPTION` 在后分两行以 `","` 排序连接，且非 `grantable` 角色绝不覆盖已有的 `grantable == true`）逐段按 Go 排序规则输出，严格遵循 `ModeANSIQuotes` / 反引号标识符转义。
4. **`ShowExec::fetch_show_grants`**（`D12.12`，`pkg/executor/show.go:1916-1957`）：
   - 当 `user` 为 `None` 或 `user.current_user` 为真时，将目标用户归一化为 `(sess_auth_user, sess_auth_host)`，且在未显式指定 `USING` 时继承会话 `active_roles`。
   - 查看其他用户权限（`sess_auth_user != target.username || sess_auth_host != target.hostname`）时校验当前会话在 `active_roles` 下对 `mysql` 库是否具备 `SelectPriv`，否则返回 `1044`（`ErrDBaccessDenied`）。
   - 对 `roles` 中空主机补 `"%"` 并逐一调用 `checker.find_edge(r, &target_user)`，未直接授予时返回 `3530`（`ErrRoleNotGranted`）。

---

## 2. 已知差异

| 位置 | Go v8.5.8 行为 | tidb-rs 行为 | 原因与影响 |
|---|---|---|---|
| `pkg/executor/show.go:163-180` | `ShowExec.fetchAll` 临时将 `SessionVars.SelectLimit` 设为 `math.MaxUint64` 并 `defer` 恢复，防止内部 `ExecRestrictedSQL` 子查询被截断 | `SHOW1A` 不保存/修改 `SessionVars`（`N2` 执行器不持有会话，且本切片无 `ExecRestrictedSQL` 调用） | 用户不可见；后续接入内部 SQL 时通过受限执行选项隔离 `SelectLimit` |
| `pkg/executor/show.go:142-153` | `ShowExec.Next` 原地修改 `e.Schema().Columns[colIdx].RetType.SetFlen(valLen)`（与 `PhysicalShow` 共享指针） | `ShowExec` 在自身克隆的 `Schema` 上更新 `flen`，`RecordSet::fields` 从运行中执行器树读取最新列宽，`PhysicalShow` 保持不可变（`N13` / 规则 9） | 线协议列定义 `ColumnLength` 与 Go 逐字节一致，无外部差异 |
| `pkg/planner/core/preprocess.go:537-539` | `ShowCreateView` / `ShowCreateSequence` 调用 `DetachLocalTemporaryTableInfoSchema` 剥离本地临时表 | 只读节点无本地临时表叠加层，`InfoSchema` 天然只含持久化与虚拟元数据 | 外部行为一致 |
| `pkg/executor/builder.go:886`、`pkg/executor/show.go:182-298` | `buildShow` 构造所有 `ShowStmtType`，未实现的分支在 `fetchAll` 返回空集 | 尚未移植的 `ShowStmtType` 在 `buildShow`（`open` 前）返回 `blocked("D12.12", ...)`（错误 `1235`） | 移植期临时边界桩（宪章第四条 3）；`fallback` 模式自动退回原型，随 `SHOW2`–`SHOW5` 逐批消除 |
| `pkg/executor/show.go:1233-1248` | `constructResultOfShowCreateTable` 将 `SessionVars.HypoIndexes` 追加到公开索引列表末尾 | 只读节点不执行 `CREATE INDEX ... TYPE HYPO`，会话无 `HypoIndexes`；混合集群测试由 `tools/ab` 在虚拟索引存活期间按 `hypo index` 跳过 | 写节点会话专属内存状态，只读节点不可达 |
| `pkg/meta/autoid/autoid_service.go:349-354` | `singlePointAlloc.NextGlobalAutoID` 通过 gRPC 调 `autoid_service` leader `Alloc(0, 1, 1)` | `ExecutorBuilder` 在 `open` 前（经 `SinglePointAlloc::check_read_supported`）返回 `blocked("D06.2", ...)`（错误 `1235`） | `AUTO_ID_CACHE=1` 依赖尚未移植的 `ClientDiscover` gRPC 客户端（TiKV 持久化的是 4000 号段上界，超前于真实下一个 ID）；`open` 前显式报错既避免返回错误计数，又保证 `fallback` 模式无副作用回退 |
| `pkg/executor/show.go:1166`、`pkg/table/column.go:580` | `SHOW CREATE TABLE` 对 `TIMESTAMP DEFAULT (<expr>)` 调 `getColDefaultExprValue`（`expression.EvalSimpleAst`）转换时区 | `ExecutorBuilder::build_show` 在 `open` 前（经 `get_col_default_value`）返回 `blocked("D09.2", ...)`（错误 `1235`） | `EvalSimpleAst` 随 `D09.2` 移植；`open` 前拦截保证 `fallback` 模式无副作用恢复 `StmtCheckpoint` 并回退 |
| `pkg/meta/autoid/autoid.go:467`、`autoid_service.go:260` | `allocator.Transfer` 与 `singlePointAlloc.Transfer` 在跨库重命名时向 TiKV 写入 `CopyTo` / `Rebase` | 只读节点仅在内存更新 `(db_id, tb_id)`（KV 元数据迁移已由 Go DDL owner 完成，`X`） | 只读节点禁止写 TiKV，内存 ID 同步后后续读取指向新库 hash |
| `pkg/meta/autoid/autoid.go:481` | `allocator.NextGlobalAutoID` 上报 `metrics.AutoIDHistogram`（`TableAutoIDNextGlobal`） | `SHOW1B` 暂未接 `AutoIDHistogram` 指标 | 不影响 SQL 结果与线协议，待 `autoid` 指标接入时补齐 |
| `pkg/executor/show.go:725-765` | `SHOW COLUMNS` / `DESC` 对视图调 `tryFillViewColumnType` -> `BuildDataSourceFromView` 推导列类型 | `ExecutorBuilder::build_show` 在 `open` 前（复用 `build_data_source_from_view_blocked`）返回 `blocked("D09.1", ...)`（错误 `1235`） | 视图逻辑展开属于 `D09.1`；`open` 前拦截保证 `--new-stack=fallback` 无副作用回退到原型，且不增加桩棘轮基线 |
| `pkg/executor/show.go:889-914` | `fetchShowIndex` 将 `SessionVars.HypoIndexes` 追加到索引列表末尾 | 只读节点不执行 `CREATE INDEX ... TYPE HYPO`，会话无 `HypoIndexes`；混合集群测试由 `tools/ab` 在虚拟索引存活期间按 `hypo index` 跳过 | 写节点会话专属内存状态，只读节点不可达 |
| `pkg/privilege/privileges/privileges.go:1070` | `RegisterDynamicPrivilege` 允许扩展插件在运行时追加动态权限 | `tidb-rs` 不加载 Go 扩展插件（`D08.2` spec §4），`get_dynamic_privileges` 返回 v8.5.8 全部 16 项内置动态权限 | 无扩展时与 Go 逐项一致 |
| `pkg/infoschema/perfschema/tables.go:236-318` | `perfSchemaTable.IterRecords` / `getRows` / `dataForRemoteProfile` 为 `SELECT ... FROM performance_schema.*` 生成内存行 | `SHOW2` 移植 `PERFORMANCE_SCHEMA` / `METRICS_SCHEMA` 的全部库表与索引元数据注册，`SELECT` 行读取留在 `D06.6` 后续切片（`VirtualTable::records` 返回 `blocked-by:D06.6`） | 目录类 `SHOW` 与 `DESC` 全部只读元数据，与 Go 逐字节一致 |
| `pkg/executor/show.go:567-628` | `SHOW [FULL] TABLES FROM information_schema` 枚举全部 `INFORMATION_SCHEMA` 系统视图 | 对精确指向已定义系统视图的 `LIKE '<exact>'`（如 `STATEMENTS\_SUMMARY`、`CLUSTER\_INFO`）正常返回 `SYSTEM VIEW`；全表/通配枚举在 `ExecutorBuilder::build_show`（`open` 前）返回 `blocked("D06.6", ...)`（错误 `1235`）；对 Go v8.5.8 已定义但 `TABLE_NAME_TO_COLUMNS` 尚未收录的 81 张 `INFORMATION_SCHEMA` 表，路由器 `show_precheck` 对 `SHOW {COLUMNS, INDEX, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE, TABLE NEXT_ROW_ID}` 与 `DESC` 统一返回 `Reason::Blocked("D06.6")`（`#933`，`strict` 返回 `1235` `blocked-by:D06.6`，`fallback` 无副作用回退原型 `1235`，不存在的表名仍返回 `1146`） | `memtables.rs` 目前仅登记已移植权限/读取的系统表（`specs/D06.3-infoschema/spec.md` §3 第 8 条）；`open` / 预处理前拦截避免对未移植系统视图误报 `1146`，并保证 `fallback` 无副作用回退 |
| `pkg/executor/show.go:301-382` | `fetchShowBind` 读取会话绑定（`!GlobalScope`）或全局绑定缓存（`GlobalScope`），按 `(UpdateTime, CreateTime)` 降序排序并通过 `visibleChecker` 过滤当前用户对已存在引用表缺少 `SelectPriv` 的绑定 | 只读节点不执行 `CREATE [SESSION] BINDING`，会话绑定恒为空集（混合集群测试由 `tools/ab` 在 `SESSION_BINDING` 生效连接上跳过 `SHOW [SESSION\|LOCAL] BINDINGS`，保留 `SHOW GLOBAL BINDINGS` 完整比对）；`SHOW GLOBAL BINDINGS` 在 `ExecutorBuilder::build_show` 即时扫描 `mysql.bind_info` 最新快照（消除 `bind_info_lease` 延迟，保留非 `deleted` 的 `enabled`/`disabled` 行与原始 `sql_digest`，并按 `Domain` 首次加载 `bind_info` 时锁定的时区解码 `TIMESTAMP(3)` 以严格复现 Go `sysSessionPool` 内部会话 `CommonGlobalLoaded` 行为），对未移植 DML AST 的 `BindSQL` 在 `open` 前安全停止于 `blocked("D12.12", ...)`（绝不跳过 `SelectPriv` 过滤） | 已移植查询与集合运算绑定在 11 列输出、排序、时间戳时区（含运行时 `SET GLOBAL time_zone` 变更后保持启动时区）与毫秒精度、表存在性及 `SelectPriv` 过滤、语法错误码与文案上与 Go 逐字节一致 |
| `pkg/bindinfo/global_handle.go:240-279` | `LoadFromStorageToCache` 全量重载（`ADMIN RELOAD BINDINGS` 或重启）时对非通配绑定运行 `newBinding -> prepareHints`（`EXPLAIN FORMAT='hint' <bind_sql>`）；若被引用表已被 `DROP TABLE`，全量重载静默将该绑定丢出内存缓存（但重载前 Go 增量缓存及 `SHOW GLOBAL BINDINGS` 仍列出该行，`mysql.bind_info` 中仍为 `enabled`） | `tidb-rs` 始终一致列出 `mysql.bind_info` 中未删除且通过 `visibleChecker`（`!is.TableExists` 放行，`pkg/executor/show.go:317`）的绑定行，不在重载期因被删表静默丢弃 | Go 全量重载前后自身不一致；已登记上游陷阱 `#938` 待维护者/负责人裁定是否保留一致行为或模拟 `prepareHints` 丢弃 |
| `pkg/executor/show_stats.go:265-527` | `SHOW STATS_{HISTOGRAMS, BUCKETS, TOPN}` 直接展示当前实例内存 `StatsCache`（`lite-init-stats = true` 下 `SHOW STATS_HISTOGRAMS` 包含写节点 DML/`ANALYZE` 触发 `PseudoTable` 留下的 `allEvicted` 行及 `Bounds.CopyConstruct` 非确定性 `nullBitmap`/`data` 容量字节数，`SHOW STATS_{BUCKETS, TOPN}` 仅输出该实例已触发 `SyncLoad` 的列/索引） | 单节点及双端同步 `SyncLoad` 场景与 Go 逐项一致；混合集群 `tools/ab` 将 `SHOW STATS_HISTOGRAMS` 归为 `instance-local stats cache` 跳过，对 `SHOW STATS_{TOPN, BUCKETS}` 仅在目标表发生过 `A` 侧独占 `SyncLoad`（`B` 未执行或返回 `1235`）且尚未被 `ANALYZE` / `TRUNCATE` / `DROP` 重置时跳过，其余场景保留双端完整比对 | 实例私有内存缓存边界，待相关查询边界（如 `D09.1` 虚拟生成列）移植后自动纳入 `SHOW STATS_{TOPN, BUCKETS}` 比对 |
| `pkg/executor/show.go:1922-1929` | `SHOW GRANTS` 与无 `USING` 的 `SHOW GRANTS FOR CURRENT_USER [()]` 默认合并当前会话内存 `SessionVars.ActiveRoles`（含会话内 `SET ROLE` 动态切换） | 登录默认角色（`mysql.default_roles`）与显式 `USING <role>` 双端完全一致；因只读节点尚未移植 `SET ROLE`（`D12.15`，`tools/ab` 按 `Class::Write` 仅发往 `A`），混合集群 `tools/ab` 在连接发生过未重置的 `A` 侧 `SET ROLE`（且相关角色未被 `DROP ROLE` 移除）期间对隐式读取会话活跃角色的 `SHOW GRANTS` 归为 `session-local active roles` 跳过，显式 `SHOW GRANTS FOR <user>` 与 `USING` 保留双端完整比对 | 写节点会话专属 `SET ROLE` 状态，待 `D12.15` 移植并迁入 `Class::Session` 后自动纳入比对 |
| `pkg/executor/show.go:610`、`pkg/planner/core/planbuilder.go:3876` | `SHOW TABLES` 与 `SHOW CREATE TABLE` 用 `mysql.AllPrivMask` 检查表权限，其中含 `CREATE TEMPORARY TABLES`：只有库级 `CREATE TEMPORARY TABLES` 的用户能看到库里全部表名与建表语句 | 两处改用 `AllPrivMask` 去掉 `CREATE TEMPORARY TABLES`（`SHOW CREATE TABLE` 对本地临时表仍用完整掩码；只读节点没有本地临时表）：`SHOW TABLES` 不列出，`SHOW CREATE TABLE` 返回 `1142` | v8.5.8 之后上游的安全修复 `60313`（宪章第一条 2，`go-fix`），台账 R104（待负责人批准）；`information_schema` 各表的可见性未改（上游 master 也未改） |

---

## 3. 决定（宪章第九条）

### 3.1 需要负责人决定

无（本切片行为、列元数据、错误码与文本均严格对齐 Go v8.5.8，不新增裁定）。

### 3.2 维护者已定

1. **切片拆分与顺序**（Maya 确认，2026-12-08）：按 `integrationtest` 语句数排序，将第一批拆为 `SHOW1A`（共享骨架 + `SHOW CREATE {VIEW, SEQUENCE, DATABASE}`，37 条）与 `SHOW1B`（`SHOW CREATE TABLE` + `SHOW TABLE ... NEXT_ROW_ID`，381 条），随后依次推进 `SHOW2`（含 `+22` 条 `DESC <tbl>`）、`SHOW3`、`SHOW4`、`SHOW5`（含 `+25` 条 `SHOW GRANTS FOR`）；`SHOW TABLE STATUS`（3 条）与 `SHOW ENGINES`（1 条）保持 `blocked-by:D10.11`。
2. **原型路径保留**：在 `fetchShowWarnings` 与 `fetchShowVariables` 迁入新栈并与跨引擎 `LastStmtInfo` 对接之前，路由器保持 `SHOW WARNINGS` / `SHOW ERRORS` / `SHOW VARIABLES` 走原型，确保 `--new-stack=strict` 下现有负载零退化。
3. **未移植变体的边界位置**：放在 `ExecutorBuilder::build_show`（执行器 `open` 之前），使规划器与权限检查对所有已路由的 `SHOW` 完整运行並受向量测试覆盖，同时保证 `fallback` 模式下零副作用回退。

---

## 4. 验证与向量覆盖（`SHOW1A`）

1. **govec 向量**：
   - `preprocess` 领域：撤销 `preprocess_exempt.go` 中 `preprocessor.resolveShowStmt` 与 `PhysicalShow.Init` 的未移植豁免，新增 `SHOW` 名字解析与表权限/存在性记录；
   - `findbest` 领域：撤销 `findbest_exempt.go` 中 `findBestTask4LogicalShow` 与 `LogicalShow.FindBestTask` 的豁免，以及 `cardinality_exempt.go` 中 `LogicalShow.DeriveStats` 的豁免，新增带 `LIKE`（走 `ShowBaseExtractor` 与走 `LogicalSelection` 两种）、`WHERE`、`LIMIT`、`ORDER BY`（`SHOW VARIABLES`）的 `SHOW` 物理计划与内存占用记录；
   - `show` 领域（新增 `govec/domains/show.go`）：覆盖 `PlanBuilder.buildShow` / `buildShowSchema`（所有 `ShowStmtType` 的输出列名、类型、长度、标志位）、`ShowBaseExtractor`（精确匹配、通配符、`ExplainInfo`、列名回退）以及 `ConstructResultOfShowCreateDatabase` / `ConstructResultOfShowCreateSequence` / `fetchShowCreateTable4View`（不同 `sql_mode`、字符集与排序规则、`IF NOT EXISTS`、`DEFINER`、`COMMENT` 转义、`PLACEMENT POLICY`）。
2. **会话与实机端到端测试**：
   - `tidb-session` 与路由器单测：验证 `SHOW CREATE {VIEW, SEQUENCE, DATABASE}`（含 `WHERE` / `@@sql_select_limit`、长 DDL 字符串的线协议 `ColumnLength` 动态扩展、`1049` / `1044` / `1142` / `1347` 错误码与文案、未移植 `SHOW` 变体在 `strict` 返回 `1235` 且在 `fallback` 无副作用回退、`--new-stack=off` 不触发新栈）。
   - 本地 patched TiKV 混合集群与 Go TiDB v8.5.8 逐字节比对（行数据 + 列定义元数据 + 错误码/SQLSTATE/文案）。

---

## 所用 ID 定义

- `A1`：内存统计与配额例外（`specs/D15.1-memory/spec.md`）
- `A3`：实例级计划缓存与共享缓存例外（`specs/exceptions/A3-plan-cache/spec.md`）
- `D00.3`：基础工具库（`pkg/util/format.OutputFormat` 等）
- `D02.1`：AST 节点与 `Restore`
- `D02.2`：parser 语法动作与运行时
- `D04.1`：权限检查与 `SHOW GRANTS`
- `D06.2`：TiKV 元数据与 `autoid` 读取
- `D06.4`：`table` 抽象与列描述（`ColDesc`）
- `D06.6`：`information_schema` / `performance_schema` / `metrics_schema` 虚拟表定义
- `D08.2`：表达式函数框架与内置函数清单
- `D09.0`：规划器骨架、`Preprocess` 与物理算子 `Init`
- `D09.1`：`SELECT` 逻辑计划构建与视图展开（`BuildDataSourceFromView`）
- `D09.2`：表达式重写与常量 AST 求值（`EvalSimpleAst`）
- `D09.4`：聚合、窗口与子查询构建
- `D09.6`：子查询去关联化
- `D09.16`：`SHOW` / `EXPLAIN` / `SIMPLE` 等语句的计划构建
- `D09.17`：`ANALYZE` / `DDL` / `REGIONS` 等委托给 Go TiDB 的计划构建（`X`）
- `D10.1`：物理算子定义与 `Task`
- `D10.2`：`FindBestTask` 与访问路径选择
- `D10.6`：统计基数推导（`DeriveStats`）
- `D10.11`：内存表与 `SHOW` 谓词提取器（`ShowBaseExtractor`、`LogicalShow`）
- `D11.1`：统计信息内存结构
- `D11.2`：统计信息存储读取与按需加载
- `D12.0`：执行器基础接口与语句标签
- `D12.12`：`SHOW`、`EXPLAIN`、`SIMPLE` 等只读语句执行器
- `D12.15`：`SET ROLE` 等权限与会话管理 `SimpleExec` 执行器
- `D13.2`：SQL 执行计划绑定（`mysql.bind_info`）
- `N1`：计划树与表达式树 Arena 表示（`specs/exceptions/N1-plan-expr-repr/spec.md`）
- `N2`：会话状态拆分，执行器不持有会话（`specs/exceptions/N2-session-split/spec.md`）
- `N13`：共享元数据不可变规则（`specs/exceptions/N13-shared-metadata/spec.md`）
- `R31`：缺失表权限优先检查、防止泄露表存在性的已批准裁定（`docs/testing/rulings.toml`）
- `SHOW1A`–`SHOW5`：本 spec 第 0 节定义的六个 `SHOW` 移植子任务（见 `tasks.md`）
- `VS1`：第一条只读 `SELECT` 纵向切片（`specs/VS1-vertical-slice/plan.md`）
- `X`：写路径或委托给集群中 Go TiDB 节点的非移植范围
