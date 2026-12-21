# D02.1 AST 与 Restore：只读语句可达的 Restore 缺口（issue #1198）

状态：2026-12-21 起草，对照 Go TiDB v8.5.8（`8b857efa2`）。范围按协调人 2026-12-21 在 #1198 的分派：移植 SELECT / SHOW / EXPLAIN / SET 能走到、而 `crates/parser/src/restore.rs` 目前返回 `Err` 的 `Restore` 路径，加上 2026-12-17 评论里的两处来源标注修正。写路径和 DDL 专用的 `Restore` 不在本轮，列在第 5 节。

## 1. 背景

AST 与 Restore 块（D02.1）在 tracker 中标为完成，但 converge 只匹配 614 个 Go 函数中的 88 个。大部分缺口是写路径和 DDL 语句，只读阶段不会恢复它们；只读语句能走到的缺口是下面几处。`restore.rs` 在这些地方返回 `Err`，调用方（例如 SQL binding 的 `RestoreWithDefaultDB`）因此失败，而 Go 能恢复出文本。

| 缺口 | 只读语句怎么走到 | Go v8.5.8 |
|---|---|---|
| `SELECT / TABLE / VALUES ... INTO OUTFILE`（`SelectIntoOption`、`FieldsClause`、`LinesClause`） | SELECT 本身 | `dml.go:3712`、`dml.go:2121`、`dml.go:2159`；语法 `parser.y` 的 `SelectStmtIntoOption`、`Fields`、`FieldItem`、`FieldTerminator`、`Lines`、`Starting`、`LinesTerminated`、`TextString` |
| `SET tidb_cloud_storage_uri = ...`（`VariableAssignment.Restore` 的 `RedactURL` 分支） | SET | `misc.go:820-856` |
| `SelectLockType.String`（`FOR UPDATE` / `FOR SHARE` 走 `default` 分支） | SELECT ... FOR UPDATE / FOR SHARE | `dml.go:673`，`SelectStmt.Restore` 的 `LockInfo` 部分 |
| `CREATE INDEX` / `DROP INDEX` 的 `LOCK` / `ALGORITHM`（`IndexLockAndAlgorithm`） | 这两个语句已在 Rust AST 中（`Stmt::CreateIndex` / `Stmt::DropIndex`，用于假设索引），分派清单点名 | `ddl.go:1791`，`LockType.String`（`ddl.go:3148`）、`AlgorithmType.String`（`ddl.go:3184`）；语法 `IndexLockAndAlgorithmOpt`、`LockClause`、`AlgorithmClause` |
| `TableSample.Restore` | SELECT ... TABLESAMPLE | 已在 `#1250` 移植（`restore.rs` 的 `TableSample.Restore L1`），本轮只补对照测试 |

## 2. 设计

### 2.1 AST（`crates/parser/src/ast.rs`）

新增手写类型，替换 `gen_types.rs` 中的占位类型：`LockType`、`AlgorithmType`、`IndexLockAndAlgorithm`、`SelectIntoType`、`SelectIntoOption`、`FieldItemType`（Go 的未命名整数常量 `ast.Terminated` 等）、`FieldItem`、`FieldsClause`、`LinesClause`、`TextString`。

- Go 的 `string` 在 `FieldItem.Value`、`FieldsClause` / `LinesClause` 的 `*string`、`TextString.Value` 中可以是任意字节（`TERMINATED BY 0xff`）。Rust 用 `Vec<u8>` 保存原始字节，不转成 `String`：转成 UTF-8 会把一个字节变成三个字节的 U+FFFD，`ENCLOSED BY 0xff` 的长度检查（`len(str) > 1`）就会和 Go 不同。
- `TextString` 照现有占位约定带 `unported` 字段：`TextStringList`（ENUM / SET 列定义，DDL）仍是占位动作，会用占位节点构造它。
- `select_into_opt` / `lock_alg` 字段名不变；其他 crate 只用到 `is_some()`，不受影响。

### 2.2 语法动作（`tools/parser-port/handport.py`，生成到 `grammar/tidb_typed.y`）

逐条照 `parser.y` 移植：

- `LockClause`：`strings.ToUpper` 用 `tidb_base::gostd::to_upper`；未知名字报 `ErrUnknownAlterLock`（1801，消息带原名）。
- `AlgorithmClause`：未知名字报 `ErrUnknownAlterAlgorithm`（1800）。Go 传的是 `$1`，即 `ALGORITHM` 关键字本身的文本，所以消息是 `Unknown ALGORITHM 'algorithm'` 而不是未知的名字，照搬。
- `CreateIndexStmt` / `DropIndexStmt`：Go 在 `LOCK` 与 `ALGORITHM` 都是 `DEFAULT` 时把 `LockAlg` 置为 nil（`parser.y:4274-4279`、`5347-5353`），Rust 原来的动作直接透传，补上。
- `FieldItem`：`ENCLOSED BY` / `OPTIONALLY ENCLOSED BY` / `ESCAPED BY` 的值不是 `\` 且长于 1 字节时报 `ErrWrongFieldTerminators`（1083）。
- `FieldTerminator` / `TextString` 的 hex、bit 字面量取 `BinaryLiteral.ToString()`，即字节本身。
- `ALTER TABLE` 的 `LOCK` / `ALGORITHM`（`AlterTableSpec`）和 `LOAD DATA` 的 `FIELDS` / `LINES` 仍是占位动作，但它们的子节点现在是类型化的值，所以 `ALTER TABLE t LOCK = foo` 也会像 Go 一样报 1801。

`regen.sh` 会撤销几处只改在 `tidb_typed.y`、没有写进 `handport.py` 的既有动作（`TraceStmt`、`ADMIN SHOW SLOW`、`ADMIN RELOAD BINDINGS`、`AdminShowSlow`、`TraceableStmt#7` 和 `subselect_to_stmt`）。本轮重新生成后把这些片段原样保留，不改动它们；`check_handport.py` 只检查 `handport.py` → 语法文件这一个方向，查不出这种漂移，留给后续处理。

### 2.3 Restore（`crates/parser/src/restore.rs`）

- `SelectIntoOption.Restore`、`FieldsClause.Restore`、`LinesClause.Restore`：L1。`SelectStmt.Restore` 在 `LockInfo` 之后写 `" "` 和 `INTO OUTFILE ...`。原来的 `unported_if` 胶水函数不再需要，删除。
- `SelectLockType.String`：L1；`FOR UPDATE` / `FOR SHARE` 照 Go 的 `default` 分支写 `WriteKeyWord(LockType.String())`。
- `IndexLockAndAlgorithm.Restore`、`LockType.String`、`AlgorithmType.String`：L1。`CreateIndexStmt.Restore` 由 L2 改为 L1；`DropIndexStmt.Restore` 仍是 L2，理由改为 `IF EXISTS` 的 TiDB 特殊注释只在 `RestoreTiDBSpecialComment` 下生效，本文件不支持该标志。
- `VariableAssignment.Restore` 的 `TiDBCloudStorageURI` 分支：`WritePlain(RedactURL(n.Value.(ValueExpr).GetString()))`，值不加引号。`GetString` 用胶水函数 `value_expr_get_string` 按 test driver 的 `Datum.GetString`（`string(d.b)`）取字符串、hex、bit 字面量的字节，其他种类为空串；`?` 参数标记在 Go 中也是 `ValueExpr`，解析出的语句里它的 datum 为空，所以同样写空串。变量名按原样比较（`SET TiDB_Cloud_Storage_URI` 不脱敏，与 Go 相同；`SET @tidb_cloud_storage_uri` 用户变量会脱敏，也与 Go 相同）。
- 来源标注修正（2026-12-17 评论）：`ColumnName.Restore` L1 → L2（只在 SQL binding 的恢复中记录 CTE 名；`HasWithoutTableNameFlag` 只由 DDL 恢复设置，未移植）；`WithClause.Restore`、`IndexHint.Restore` L1 → L2（由未移植动作构造的节点返回 `Err`）。

## 3. 已知差异

1. **原始字节**：Go 把不是 UTF-8 的终止符、`DEFINED NULL BY` 值或 `tidb_cloud_storage_uri` 值原样写进恢复文本；Rust 的恢复文本是 `String`，这些情况返回 `Err`（`restore of a non-UTF-8 string value`）。语句本身照常解析（`ENCLOSED BY 0xff` 通过长度检查，与 Go 相同）。Go 的位置：`format.go` `RestoreCtx.WriteString`、`misc.go:842`。测试 `restore_of_non_utf8_bytes_is_an_error`。
2. **`tidb_cloud_storage_uri` 的值不是字面量**（`SET tidb_cloud_storage_uri = DEFAULT`、`= CONCAT(...)`）：Go 的类型断言 `n.Value.(ValueExpr)`（`misc.go:842`）panic；Rust 返回 `Err`，与 `FuncCallExpr` 缺参数时的既有做法相同。测试 `restore_of_a_non_literal_cloud_storage_uri_is_an_error`。
3. **`RedactURL` 的规则**：`crates/parser/src/ast_misc.rs` 的 `redact_url` 带有 v8.5.8 之后的两个上游安全修复，已登记为裁定 R5（`redact-url-credentials`），本轮只是让恢复路径用上它。例如 `gcs://...?credentials-file=/a/b`，v8.5.8 原样输出，tidb-rs 输出 `credentials-file=xxxxxx`；测试数据中逐条列出。
4. `LockType.String` 对 Go 的零值返回 `""`、`AlgorithmType.String` / `SelectLockType.String` 对越界值的兜底分支，在 Rust 枚举里没有对应的值，不会出现。

以上都不是用户在只读节点上能看到的新差异：差异 1、2 在 Go 中是 panic 或写出非 UTF-8 文本，差异 3 由 R5 覆盖。

## 4. 验证

- `tests/restore_golden.rs`（`parser_test.go` 的 Restore 期望文本）：覆盖数 1262 → 1303，新增的 41 条是 `parser_test.go` 中 `INTO OUTFILE`（`:717-718`、`:737-738`、`:868-880`、`:6255-6256`）和 `CREATE / DROP INDEX ... LOCK / ALGORITHM`（`:3487-3523`）的用例；`MIN_COVERED` 提高到 1303。`FOR UPDATE` / `FOR SHARE` 由 `:846-866` 覆盖，TABLESAMPLE 由语料库中 57 条用例覆盖。
- `tests/restore_read_paths.rs` + `tests/data/restore_read_paths.{sql,jsonl}`：`parser_test.go` 没有覆盖的 51 条语句（42 条恢复、9 条报错），期望文本（或错误码和消息）由 `tools/parser-port/go-baseline/restore.sh` 在 v8.5.8 参照树上运行 Go 解析器生成，与 `prototype.jsonl` 的做法相同。
- `tests/acceptance.rs`：v8.5.8 拒绝的无效语句中被拒绝的数量 568 → 579（新增 1083 / 1800 / 1801 的报错），`MIN_INVALID_REJECTED` 提高到 579。
- converge（`restore.rs`，块 D02.1）：matched 88 → 95。

## 5. 不在本轮（后续具名工作）

- **`MaxValueExpr.Restore`**：v8.5.8 只在分区定义里构造它（`parser.y:4980`、`parser.y:6169`），只读语句走不到；移植需要新增 `ast::Expr` 变体并改动约 10 个其他 crate 的穷举匹配。已在 #1198 请协调人决定，倾向随分区 DDL 一起做。
- **整条语句仍是占位的只读语句**：`SHOW PROFILE`、`SHOW PLACEMENT FOR ...`、`EXPLAIN ... FOR CONNECTION`（`ExplainForStmt`）、`SET RESOURCE GROUP`（`SetResourceGroupStmt`）。它们今天解析为 `Stmt::Unported`，移植会改变会话和路由看到的语句类型，不只是 Restore。已在 #1198 请协调人决定。
- **写路径与 DDL 的 Restore**（D02.1 中其余约 130 个 `*.Restore`）：建表与改表（列定义、约束、分区、表选项）、`INSERT` / `REPLACE` / `UPDATE` / `DELETE` / `LOAD DATA` / `IMPORT INTO` / `CALL` / 非事务 DML、库 / 视图 / 序列 / 放置策略 / 资源组 / 统计信息的 DDL、用户与权限（`CREATE / ALTER / DROP USER`、`GRANT`、`REVOKE`、角色、`SET PASSWORD`、`SET ROLE`、`SET DEFAULT ROLE`）、`SET CONFIG`、SQL binding 语句、`ANALYZE`、`SPLIT`、BRIE、`FLASHBACK` / `RECOVER`、`LOCK` / `UNLOCK TABLES`、写入类 `ADMIN`、`PLAN REPLAYER`、`TRACE`、query watch、`CALIBRATE RESOURCE`、`DO`、`HELP` 等。它们随各自语句的写路径或 DDL 工作移植。
- #1198 第 2 节（`restore.rs` 与 v8.5.8 的三处差异）和第 3 节（`go-dup` 去重）、第 1 节的 (a)(b)（614 个函数的分类、tracker 中块状态的登记）不在本轮分派范围，留给下一轮。

## 6. 需要负责人决定

无。

## 7. 维护者已定

- 只读可达缺口按协调人分派的清单移植；`MaxValueExpr` 和整条语句占位的只读语句先问协调人（见第 5 节）。

---

文中 ID：D02.1 = AST 节点与 Restore；R5 = 裁定 `redact-url-credentials`（`docs/testing/rulings.toml`，RedactURL 带入上游安全修复）；L1 = 逐行移植；L2 = 有记录理由的改写。
