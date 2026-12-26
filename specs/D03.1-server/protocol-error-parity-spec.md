# D03.1 连接与协议（`pkg/server`）线协议错误与告警对齐规格（`#628`）

- **状态**：待评审与实现（2026-12-03，`#628`；其中第 1 项已由项目负责人于 2026-12-01 确认方案 A 并登记偏差裁定 `R47`）。
- **所属功能块**：连接与协议块 `D03.1`（`crates/server`、`crates/poc/session` 共存适配器 `PocSessionCtx` 与 `crates/executor` 预处理入口；对应 Go `pkg/server` 与 `pkg/executor/prepared.go`）。
- **代码与参考基线**：
  - 固定参考 Go TiDB `v8.5.8`（commit `8b857efa2`）源码及实机 `tidb-server v8.5.8 --store=unistore` 线协议探针实测真值；
  - 当前 `tidb-rs` `main` 代码基线：`c6bb59af`；
  - 关联跟踪单：`dulao5/tidb-rs#628`（源于 `#622` QA 验证发现的三项线协议错误与告警差异）与 `#631`（第 1 项 Go `1243` 误包装为 `1105` 的 `upstream-pitfall` 记录）。
- **治理口径（宪章第一条 1–2 + 第九条 1–2）**：
  - **第 1 项（未知或已关闭预处理语句句柄 `1243`）**：**项目负责人（`zhigang-du`）已于 2026-12-01 在 `#628`（引 `#631`）批示采纳方案 A**——保留 `tidb-rs` 干净的 `1243 (HY000)`（`ErrUnknownStmtHandler`），**不复制** Go `v8.5.8` 将 `*mysql.SQLError` 错包入 `1105 (HY000)` 的双层包装缺陷；登记为长期偏差裁定 **`R47`**（**已决，不再重复请示**）。
  - **第 2 项（空 / 纯空白 / 纯注释 / 多语句 `COM_STMT_PREPARE` 返回 `8115` 且保留既有 warnings）**：完全对齐 Go `v8.5.8`，无偏差；补齐核查与端到端线协议回归测试。
  - **第 3 项（`USE` / `COM_INIT_DB` 与 PoC 路由语句失败后的 `SHOW WARNINGS` / `SHOW ERRORS` / `@@warning_count` / `@@error_count`）**：完全对齐 Go `v8.5.8`，无偏差；遵守 `CLAUDE.md` 规则 13（PoC 冻结），仅在服务端驱动适配器 `PocSessionCtx`（及必要的路由错误计数一致性边界）做最小修复，不修改冻结的 `crates/mysql-protocol`，不向 PoC 执行引擎新增特性。
- **关联文档**：[项目宪章](../../CONSTITUTION.md)（第一条 1–2、第九条 1–2）、[连接与协议规格（D03.1）](spec.md)、[连接与协议任务（tasks）](tasks.md)、[原始字节直通规格（`#582`）](raw-query-charset-spec.md)、[偏差台账](../../docs/testing/rulings.toml)、[下推裁定覆盖表](../../docs/testing/rulings_pushdown.tsv)、[用户可见差异说明](../../docs/compatibility.md)。

---

## 1. 背景与范围

在 `#622` QA 对照验证中，相对 Go TiDB `v8.5.8`，共发现三项线协议错误与告警差异，统一收归 `#628` 跟踪：

1. **未知或已关闭预处理语句句柄（`1243` vs Go 错包 `1105`）**：`COM_STMT_EXECUTE`、`COM_STMT_RESET`、`COM_STMT_FETCH`、`COM_STMT_SEND_LONG_DATA` 传入不存在或已关闭的 `stmt_id` 时，Go `v8.5.8` 返回 `1105 (HY000)` `"ERROR 1243 (HY000): Unknown prepared statement handler ..."`，而 `tidb-rs` 返回干净的 `1243 (HY000)` `"Unknown prepared statement handler ..."`。
2. **`COM_STMT_PREPARE` 传入空 / 纯空白 / 纯注释 / 多语句 SQL**：必须统一返回 `8115 (HY000)` `"Can not prepare multiple statements"`，且不能清除或污染上一条语句留下的 `SHOW WARNINGS`。
3. **`USE no_such_db` / `COM_INIT_DB` 失败后的 `SHOW WARNINGS` / `SHOW ERRORS`**：线上 `--protocol-engine=server`（CLI 默认 `--new-stack=off`，见 `crates/server-bin/src/main.rs:166`；`fallback` 与 `strict` 共用 `PocSessionCtx` 适配器）将 `Stmt::Use` 交由 PoC 执行后，虽然 `@@warning_count` 与 `@@error_count` 为 `(1, 1)`，但 `SHOW WARNINGS` 与 `SHOW ERRORS` 返回空集 `[]`，而 Go `v8.5.8` 返回 `[("Error", 1049, "Unknown database '...'")]` 并清除此前的 warnings。

### 明确不在本规格范围内

- 修改或向已冻结的 `crates/mysql-protocol` 新增功能（遵守 `CLAUDE.md` 规则 13；PoC 协议层按 `D03.1` Part 2g 计划整包退役）。
- 将 `Stmt::Use` 或 `Stmt::Set` 提前从 PoC 迁入新栈执行器（两者仍归属 `D12.12`，分别保留原有 `blocked-by:D12.12` 边界）。
- `COM_STMT_PREPARE` 返回的 `1064` / `1300` 语法与字符集解析错误（已在 `#671` / `#582` Slice 2 对齐）。

---

## 2. Go TiDB `v8.5.8` 源码链路与实机线协议探针真值

以下实测均基于固定 Go TiDB `v8.5.8`（`8b857efa2`）`--store=unistore` 实机线协议探针，并与源码逐行核对：

| # | 场景 / 探针输入 | Go `v8.5.8` 源码链路（`8b857efa2`） | Go `v8.5.8` 实测线协议响应 | Go 实测 `SHOW WARNINGS` / `SHOW ERRORS` / 计数 |
|---|---|---|---|---|
| **1a** | `COM_STMT_EXECUTE(999)` 或已关闭 `1` | `pkg/server/conn_stmt.go:148-149` 返回 `*mysql.SQLError`（`1243`）；`pkg/server/conn.go:1587,1592,1595` `writeError` 仅匹配 `*terror.Error`，`*mysql.SQLError` 落入 `default:` 包装为 `ErrUnknown` (`1105`) | `ERR 1105 (HY000)`: `"ERROR 1243 (HY000): Unknown prepared statement handler 999 given to stmt_execute"` | 保留此前 warnings 与计数（前置 `SELECT 1/0` 时保持 `[("Warning", 1365, "Division by 0")]`、`(1, 0)`）；`AppendError` 未调用 |
| **1b** | `COM_STMT_RESET(999)` 或已关闭 `1` | `pkg/server/conn_stmt.go:620-621` 返回 `*mysql.SQLError` → `conn.go:1595` | `ERR 1105 (HY000)`: `"ERROR 1243 (HY000): Unknown prepared statement handler 999 given to stmt_reset"` | 保留此前 warnings 与计数（前置 `SELECT 1/0` 时保持 `[1365]`、`(1, 0)`） |
| **1c** | `COM_STMT_FETCH(999)` 或已关闭 `1` | `pkg/server/conn_stmt.go:509-514` **先**执行 `StmtCtx.SetWarnings(nil)` 及 `SysErrorCount = SysWarningCount = 0`，随后 `:521-525` `errors.Annotate(mysql.NewErr(...), ...)` → `errors.Cause` 仍为 `*mysql.SQLError` → `conn.go:1595` | `ERR 1105 (HY000)`: `"ERROR 1243 (HY000): Unknown prepared statement handler 999 given to stmt_fetch"` | **清空前置 warnings 与计数**：前置 `SELECT 1/0` 后变为 `SHOW WARNINGS = []`、`@@warning_count = 0, @@error_count = 0`（同路径紧随其后的 `ErrSpCursorNotOpen` `1326` 亦然） |
| **1d** | `COM_STMT_SEND_LONG_DATA(999)` | `pkg/server/conn_stmt.go:600-601` 返回 `*mysql.SQLError` → `conn.go:1595` | `ERR 1105 (HY000)`: `"ERROR 1243 (HY000): Unknown prepared statement handler 999 given to stmt_send_longdata"` | 保留此前 warnings 与计数（前置 `SELECT 1/0` 时保持 `[1365]`、`(1, 0)`） |
| **2a** | 前置 `SELECT 1/0`，再 `COM_STMT_PREPARE` 发送 `""`、`"   \t\n  "`、`";"`、`"/* comment */"` 或 `"SELECT 1; SELECT 2"`（含可选尾部 `\0`） | `conn.go:1440-1446` 裁可选尾部 `\0` → `conn_stmt.go:72-76` → `driver_tidb.go:407-411` → `pkg/executor/prepared.go:118-126`：先报解析错，接着 `len(stmts) != 1` 在 `ResetContextOfStmt`（`:125-126`）**之前**返回 `exeerrors.ErrPrepareMulti`；且全路径不调用 `AppendError` | `ERR 8115 (HY000)`: `"Can not prepare multiple statements"` | 保留前置 `[("Warning", 1365, "Division by 0")]` |
| **2b** | 前置 `SELECT 1/0`，再 `COM_STMT_PREPARE` 发送 `"SELECT 1;"` | `prepared.go:121-126` 解析出 `len(stmts) == 1`，随后执行 `ResetContextOfStmt` 清空此前 warnings | `PREPARE_OK`（`stmt_id`, 1 col, 0 params） | 清空为 `[]` |
| **3a** | 前置 `SELECT 1/0`，再 `COM_QUERY("USE no_such_db_628")` | `conn.go:1418` → `handleQuery` → `handleStmt`（`:2136`）→ `TiDBContext.ExecuteStmt`（`driver_tidb.go:352-366`）：执行 `ResetContextOfStmt` 清空前置 `1365`，失败返回 `1049`，并在 `:364` 调用 `StmtCtx.AppendError(err)` | `ERR 1049 (42000)`: `"Unknown database 'no_such_db_628'"` | `SHOW WARNINGS` = `[("Error", 1049, "Unknown database 'no_such_db_628'")]`；`SHOW ERRORS` 相同；`@@warning_count = 1, @@error_count = 1` |
| **3b** | 前置 `SELECT 1/0`，再 `COM_INIT_DB("no_such_db_628")` | `conn.go:1402-1408` → `useDB`（`:1491-1504`）拼 `"use \`" + db + "\`"` 并走完全相同的 `cc.ctx.ExecuteStmt`（`driver_tidb.go:364` `AppendError`） | `ERR 1049 (42000)`: `"Unknown database 'no_such_db_628'"` | 同 **3a**：`SHOW WARNINGS` / `SHOW ERRORS` = `[("Error", 1049, "Unknown database 'no_such_db_628'")]`，计数 `(1, 1)` |
| **3c** | 其他经 `ExecuteStmt` 失败的语句（如 `SELECT * FROM no_such_db_628.t`、`SET @@session.no_such_var_628 = 1`、`COM_STMT_EXECUTE` 失败） | `conn.go:2136` / `conn_stmt.go:323` → `driver_tidb.go:352-366` 统一执行 `ResetContextOfStmt` + `AppendError(err)` | `1146 (42S02)` / `1193 (HY000)` / 对应执行错 | `SHOW WARNINGS` 与 `SHOW ERRORS` 均含对应 `("Error", code, msg)`，计数 `(1, 1)` |

---

## 3. 逐项详细技术规格与代码改动点

### 3.1 第 1 项：未知或已关闭预处理语句句柄（`1243` vs Go `1105`，裁定 `R47`）

#### 3.1.1 协议行为契约（项目负责人 2026-12-01 已决，方案 A）

对未知或已关闭的 `stmt_id`，`tidb-server` **保持**如下干净 `1243 (HY000)` MySQL 线协议错误（不复制 Go `writeError` 误包装成 `1105` 的 bug），且四条命令的告警语义严格对齐 Go `v8.5.8`：

| 命令 | 线协议 `code` | SQLSTATE | 完整错误消息（逐字节） | 前置 `SHOW WARNINGS` 与计数行为（对齐 Go） |
|---|---|---|---|---|
| `COM_STMT_EXECUTE (0x17)` | `1243` | `HY000` | `Unknown prepared statement handler <id> given to stmt_execute` | 保留前置 warnings 与计数（不清空、不追加） |
| `COM_STMT_RESET (0x1a)` | `1243` | `HY000` | `Unknown prepared statement handler <id> given to stmt_reset` | 保留前置 warnings 与计数（不清空、不追加） |
| `COM_STMT_FETCH (0x1c)` | `1243` | `HY000` | `Unknown prepared statement handler <id> given to stmt_fetch` | **先清空为 `[]` 与 `(0, 0)`** 再返回 `1243`（`conn_stmt.go:509-514` / `conn_stmt.rs:650` `prepare_for_stmt_fetch()`） |
| `COM_STMT_SEND_LONG_DATA (0x18)` | `1243` | `HY000` | `Unknown prepared statement handler <id> given to stmt_send_longdata` | 保留前置 warnings 与计数（不清空、不追加） |

> **`R47` 范围说明**：2026-12-01 负责人批示在 `#628` / `#631` 明确点名 `EXECUTE` / `RESET` / `FETCH`；`COM_STMT_SEND_LONG_DATA`（`pkg/server/conn_stmt.go:600-601`）走同一 `mysql.NewErr(mysql.ErrUnknownStmtHandler, ...)` → `writeError` 包装机制，一并纳入 `R47` 并在 `R47.evidence` 与实现 PR 正文中显式说明（以便负责人审阅日报可见）。`crates/server` 中其他非 `1243` 的 `mysql_sql_error` 位置（如 `ErrSpCursorNotOpen` `1326`、`ErrWrongArguments` `1210`、`CursorType*`）不纳入 `R47`，保持在本次裁定范围之外。（2026-12-26 更新：负责人在 `#1670` 选定方案 A，这些错误同样保留原来的错误码和文本，登记为 `R116`。）

#### 3.1.2 当前实现核查与治理/测试补齐点

1. **服务端现状（已正确接线，无需改 Rust 生产逻辑）**：
   - `crates/server/src/conn_stmt.rs:124-127`（`handle_stmt_execute`）、`:662-668`（`handle_stmt_fetch`，在 `:650` 已先调用 `ctx.prepare_for_stmt_fetch()` 清空 warnings 与计数，与 Go `conn_stmt.go:509-514` 一致）、`:798-801`（`handle_stmt_send_long_data`）、`:830-833`（`handle_stmt_reset`）统一通过 `crate::err::mysql_sql_error`（`crates/server/src/err.rs:74-83`）生成带 `rfc_code = "mysql:1243"` 的错误；
   - `crates/server/src/conn.rs:243-245`（`error_to_wire_sql_error`）直接按 `"mysql:<code>"` 提取错误码并经 `mysql::new_errf` 读取 `MySQLState[1243] == "HY000"`，写出干净的 `1243 (HY000)` 包。
2. **既有测试缺口**：
   - `crates/server/tests/cmdloop_part2c.rs:2204-2219` 仅在 mock `CmdTestDriver` 上断言 `parse_err_code == 1243`，`crates/server/tests/stmt_cursor_part2d.rs:656-661, 1252-1255` 仅断言错误码 `1243`，均未验证完整 SQLSTATE `HY000`、完整错误文本以及前置 `SHOW WARNINGS`（`EXECUTE`/`RESET`/`SEND_LONG_DATA` 保留、`FETCH` 清空）。
   - `crates/poc/session/src/server_driver.rs:4266-4290` 仅测了单点函数 `sql_error_to_base` 与 `write_err_and_decode_packet`，未走真实连接会话。
3. **实现 PR 必须完成的动作**：
   - 在 `docs/testing/rulings.toml` 登记 **`R47`**（见 §4 完整字段，显式注明含 `COM_STMT_SEND_LONG_DATA`）；
   - 在 `docs/testing/rulings_pushdown.tsv` 新增 `R47\t-\tnone\t...` 行；
   - 在 `docs/compatibility.md` `Deliberate deviations from v8.5.8` 表新增 `R47` 偏差条目；
   - 新增会话级线协议测试（覆盖 `COM_STMT_EXECUTE` / `RESET` / `FETCH` / `SEND_LONG_DATA` 各自针对未知 `stmt_id` 与先 `PREPARE` 后 `CLOSE` 的 `stmt_id`），全文精确比对 `(1243, "HY000", "Unknown prepared statement handler <id> given to ...")`，并校验前置 `SELECT 1/0` 后 `EXECUTE`/`RESET`/`SEND_LONG_DATA` 保留 `[1365]`/`(1, 0)` 而 `FETCH` 清空为 `[]`/`(0, 0)`。

---

### 3.2 第 2 项：`COM_STMT_PREPARE` 空 / 纯空白 / 纯注释 / 多语句 SQL（`8115` 与保留 warnings）

#### 3.2.1 代码核查（基线 `c6bb59af`）

1. **线协议尾部 `\0` 裁剪**：`crates/server/src/conn.rs:2081-2083` 在 `ComStmtPrepare` 裁去至多一个尾部 `\0` 字节（故 `b"\0"` → `b""`，`b"  \0"` → `b"  "`）。
2. **新栈执行器与会话**：
   - `crates/executor/src/prepared.rs:96-109`（`PrepareExec::next`）：先调用 `parse_bytes`（解析错按字节级返回 `1064`/`1300`/`1115`/`1273`），紧接着在 `:103-105` 检查 `if stmts.len() != 1 { return Err(ErrPrepareMulti.clone()); }`（`8115 (HY000)` `"Can not prepare multiple statements"`），该检查严格位于 `reset_context_of_stmt`（`:108`）**之前**；
   - `crates/session/src/session.rs:3120-3166`（`Session::prepare_stmt_inner`）与 `crates/server/src/driver_tidb.rs:1157-1162`（`TiDBContext::prepare_bytes`）在 `prepare_exec.next` 返回 `Err` 时不调用 `append_error`，也不清空既有 `StmtCtx.warnings`。
3. **共存适配器与 PoC 路径（`#671` / `#582` Slice 2 已引入）**：
   - `crates/poc/session/src/lib.rs:3799-3815`（`parse_prepare_bytes`）：解析后判断 `if stmts.len() != 1 { return Err(router::sql_error(&tidb_base::dbterror::exeerrors::ErrPrepareMulti)); }`；
   - `crates/poc/session/src/router/mod.rs:1773`（`Router::prepare_inner_bytes`）与 `crates/poc/session/src/lib.rs:3037`（`PocState::prepare_inner_bytes`）均在清空任何 warnings（`poc.clear_warnings()` / `self.reset_warnings` / 更新 `self.last.engine`）**之前**调用 `parse_prepare_bytes`，并在 `PocSessionCtx::prepare_bytes`（`crates/poc/session/src/server_driver.rs:2229-2238`）以 `?` 直接返回，保留 `last_was_new_stack` 与前置 `SHOW WARNINGS`。

#### 3.2.2 实现 PR 必须完成的专项修复与验证

1. **端到端线协议全矩阵验证**：通过真实 `ClientConn` 在 `PocSessionCtx`（依次覆盖 CLI 默认 `--new-stack=off`、以及 `fallback` 与 `strict`）与 `TiDBContext` 下运行以下全部载荷并逐字节校验：
   - 先执行 `SELECT 1/0` 产生 `[("Warning", 1365, "Division by 0")]`；
   - 依次执行 `COM_STMT_PREPARE`：`""`、`"   \t\n  "`、`";"`、`"/* comment */"`、`"SELECT 1; SELECT 2"`，以及带尾部 `\0` 变体（`b"\0"`、`b"  \0"`）；
   - 断言上述载荷全部返回精确 ERR 包 `(8115, "HY000", "Can not prepare multiple statements")`，且随后执行 `SHOW WARNINGS` 仍返回 `[("Warning", 1365, "Division by 0")]`（`@@warning_count == 1`）；
   - 再执行 `COM_STMT_PREPARE("SELECT 1;")`：断言返回 `PREPARE_OK`（1 列 0 参数），且随后 `SHOW WARNINGS` 清空为 `[]`（`@@warning_count == 0`）。
2. **必选修复 — 跨引擎 `COM_STMT_PREPARE` 状态同步与 `PocSessionCtx::prepare_bytes` 提前 `?`**：
   - **已实机复现的错位**：在 `--new-stack=fallback` 下，当上一条语句在 PoC 产生 warning 或 error（例如 `SET @@session.tx_isolation='SERIALIZABLE'` 报 `8048`，此时 `self.poc_dirty == true` 且 `self.last` 记 `(1, 1)`），随后 `COM_STMT_PREPARE "SELECT 1;"` 在新栈成功执行 `reset_context_of_stmt`（清空了新栈 warnings）并将 `self.last.engine` 设为 `Engine::New`，但当前 `Router::prepare_inner_bytes`（`crates/poc/session/src/router/mod.rs:1823-1867`）未调用 `finish_new` 刷新 `self.last` 与 `self.poc_dirty = false`；导致随后 `SELECT @@warning_count, @@error_count` 在 `tidb-rs` 返回 `(1, 1)` 而 Go 返回 `(0, 0)`。
   - **必须修复（两处）**：
     1. `Router::prepare_inner_bytes`（`router/mod.rs:1823-1867`）：凡新栈进入 `ResetContextOfStmt` 并产出结果（包括成功 `Ok(Ok(_))` 与 `ResetContextOfStmt` 之后的 Go-ported 失败 `Ok(Err(_))`，例如 `PREPARE "SELECT * FROM no_such_table"` 报 `1146`——Go `pkg/executor/prepared.go:126` 已清空 warnings 为 `[]` `(0, 0)` 且 `driver_tidb.go:408-411` 不调 `AppendError`），**必须**同步执行 `self.finish_new(poc)` 与 `poc.clear_warnings()`（刷新 `self.last`、`self.poc_dirty = false` 并清掉陈旧 PoC warnings）。
     2. `PocSessionCtx::prepare_bytes`（`crates/poc/session/src/server_driver.rs:2229-2238`）：当前第 `:2233` 行先以 `?` 提前返回，跳过了 `:2234-2238` 对 `self.last_was_new_stack` 的更新；当 `prepare_bytes` 返回新栈 post-reset 错误（如 `1146`）且 `router.last_stmt().engine == Engine::New` 时，必须在返回 `Err` **之前**同步更新 `self.last_was_new_stack`，否则 `PocSessionCtx::warnings()` / `warning_count()`（`:1408, 1417`）仍会误读陈旧的 `self.session.state.warnings`。
   - 回归测试必须同时覆盖“PoC error（如 `SET @@session.tx_isolation='SERIALIZABLE'` `8048`）或 PoC warning → `COM_STMT_PREPARE "SELECT 1;"`（`PREPARE_OK`）及 `COM_STMT_PREPARE "SELECT * FROM no_such_table"`（`1146`）→ `SHOW WARNINGS` = `[]` 且 `@@warning_count, @@error_count` = `(0, 0)`”。

---

### 3.3 第 3 项：`USE` / `COM_INIT_DB` 及 PoC 路由语句失败后的 `SHOW WARNINGS` / `SHOW ERRORS` / `@@warning_count` / `@@error_count`

#### 3.3.1 根因分析（基线 `c6bb59af`）

1. **新栈现状**：`TiDBContext::execute_stmt_inner`（`crates/server/src/driver_tidb.rs:998, 1013, 1032-1035`）已在语句失败时调用 `self.session.vars().stmt_ctx().append_error(err.clone())`。
2. **线上 `--protocol-engine=server` 为何缺失**：
   - CLI 默认模式为 `--new-stack=off`（`crates/server-bin/src/main.rs:166`），且 `Stmt::Use` 在新栈 `PlanBuilder::build`（`crates/planner/src/core/planbuilder.rs:419-425`）仍返回 `blocked("D12.12", "the Simple plan")`。因此在 CLI 默认 `--new-stack=off`、`fallback` 与 `strict` 三种模式下，`COM_QUERY("USE ...")` 和 `COM_INIT_DB`（经 `ClientConn::use_db_bytes`，`crates/server/src/conn.rs:2446-2470`）均经 `PocSessionCtx::execute_stmt_inner`（`crates/poc/session/src/server_driver.rs:1248-1291`）落到 `PocState::run`（`off` 直调 `query_parsed_bytes`，`fallback`/`strict` 经 `Router::try_query_streaming` → `Router::run_poc_stmt`）。
   - `PocState::run`（`crates/poc/session/src/lib.rs:1121-1130`）在 `run_stmt` 内先调 `reset_warnings` 清空前置 warnings，再调 `use_db_inner` 返回 `Err(1049)`，而第 `:1128` 行 `Err(_) => {}` **未将错误追加进 `self.warnings`**，使其保持空集 `[]`。
   - 与此同时，`Router::finish_poc`（以及 `--new-stack=off` 的 `query_parsed_bytes`）调用 `LastStmtInfo::from_poc_stmt`（`crates/poc/session/src/router/last_stmt.rs:108-112`），已把 `warning_count = 1`、`error_count = 1` 和 `engine = Engine::Poc` 写入 `self.last` / `prev_stmt` 并同步到 `vars.sys_warning_count` / `vars.sys_error_count`（`apply_to`）。
   - `PocSessionCtx::execute_stmt_inner`（`server_driver.rs:1271-1274` 收到 `StreamingOutcome::Poc(Err(e))`，以及 CLI 默认 `--new-stack=off` 路径 `:1276-1289` 收到 `query_parsed_bytes` 的 `Err(e)`）仅执行 `r.map_err(sql_error_to_base)?`，未将错误写入 `self.session.state.warnings`。
   - 结果：紧接其后的 `SHOW WARNINGS` / `SHOW ERRORS` 因 `self.last.engine == Engine::Poc`（或 `--new-stack=off`）读取 `self.session.state.warnings`（`crates/poc/session/src/lib.rs:1176-1182`），返回空集 `[]`，与 `@@warning_count = 1` / `@@error_count = 1` 自相矛盾。
3. **延伸核查出的同构路径（均已实机/代码确认，按同一机制一并收口）**：
   - **路径 A — PoC 预处理执行失败**：`PocSessionCtx::execute_prepared_stmt_ctx_ref`（`crates/poc/session/src/server_driver.rs:1358-1369`）中 `StreamingOutcome::Poc(Err(e))` 与 `--new-stack=off` `execute_binary_ref` 失败路径存在完全相同的缺失。
   - **路径 B — 新栈预处理执行失败（`TiDBStatement::execute`、`NewSession::execute_prepared_streaming` 与缓冲 `NewSession::execute_prepared`）**：Go `pkg/server/conn_stmt.go:323` 将 `COM_STMT_EXECUTE` 统一路由到 `cc.ctx.ExecuteStmt`，在 `ExecuteStmt` 内自动调用 `AppendError`（实机验证：`PREPARE` 后 `DROP TABLE` 再 `EXECUTE` 报 `8113`，Go `SHOW WARNINGS` 含 `8113` `(1, 1)`，而当前 `tidb-rs fallback` 返回 `[]` `(0, 0)`）；当前 `tidb-rs` 中 `TiDBStatement::execute`（`crates/server/src/driver_tidb.rs:416-435`）、`NewSession::execute_prepared_streaming`（`crates/poc/session/src/router/newstack.rs:900-916`）与缓冲路径 `NewSession::execute_prepared`（`newstack.rs:865-898`）均直接调用 `Session::execute_prepared_stmt_binary`（绕过了 `TiDBContext::execute_stmt_inner`），而 `Session::execute_stmt_with_raw_span` 本身不调 `append_error`。因此须在非回退错误（`blocked_by(&err).is_none()`，或在 `Router::try_new_core` 确认非回退后、`finish_new` 之前）补调 `stmt_ctx().append_error(err.clone())`，且绝不在 `blocked-by` 检查点回滚前污染 `stmt_ctx()`。
   - **路径 C — `admin_flush_plan_cache` 与 `StreamingOutcome::Error` 的 `last_was_new_stack` 同步**：
     - `Router::query_parsed_core`（`crates/poc/session/src/router/mod.rs:1139-1160`）中的 `admin_flush_plan_cache` 直接调用 `Session::admin_flush_plan_cache`（`crates/session/src/session.rs:2465-2479`），实机验证 `ADMIN FLUSH GLOBAL PLAN_CACHE` 报错 `1105` 后 Go `SHOW WARNINGS` 含 `1105` `(1, 1)` 而 `tidb-rs` 返回 `[]` `(0, 0)`；应在返回 `StreamingError` 与 `finish_new` 之前补齐 `stmt_ctx().append_error`。
     - `PocSessionCtx` 在 `StreamingOutcome::Error(err)`（`server_driver.rs:1267-1270, 1354-1357`）目前硬编码 `self.last_was_new_stack = true;`。当该错误源自 `Router::fail`（如 `--new-stack=strict` `NotRun::Blocked` `router/mod.rs:1299` 或 `external_shadow` `:1216, 1228, 1243`）时，`self.last.engine` 已被置为 `Engine::Poc` 且新栈回滚到了检查点 `cp`；硬编码 `true` 会使 `PocSessionCtx::warnings()` / `warning_count()`（含 `ClientConn::flush` 指标 `conn.rs:2501-2510`）误读已回滚的旧新栈 `StmtCtx` 而非 `self.session.state.warnings`，同时 `SHOW WARNINGS` 命中 `Engine::Poc` 读到空集 `[]`！因此两处 `StreamingOutcome::Error` 均须改为按 `self.last_was_new_stack = router.last_stmt().engine == Engine::New` 同步，并在 `engine == Engine::Poc` 时向 `self.session.state.warnings` 写入该错误 `SQLWarn`。
   - **路径 D — CLI 默认 `--new-stack=off` 下的 `PocSessionCtx::parse_bytes` 解析失败（`server_driver.rs:1925-1932`）**：
     - 当 `router` 为 `None`（`--new-stack=off`）且 `COM_INIT_DB("bad\`db")` 或 `COM_QUERY` 解析报错时，`Router::handle_parse_error`（`router/mod.rs:1035-1054`）不存在（`fallback` 实机已匹配 Go：保留前置 `1365` 并追加 `1064`，得 `(2, 1)`）；当前 `off` 分支 `server_driver.rs:1925-1932` 仅记日志并返回错误，须补齐保留既有 warnings、追加该 parse error 并更新 `prev_stmt = LastStmtInfo::from_parse_error(&prev_stmt, true)`。

#### 3.3.2 最小服务端驱动适配器设计（遵守 Rule 13 PoC 冻结）

不修改 `crates/mysql-protocol`，不向 `PocState` 的 SQL 执行引擎新增业务特性；收口方案如下：

1. **在 `PocSessionCtx`（`crates/poc/session/src/server_driver.rs`）抽出统一辅助方法 `record_poc_stmt_error`**：
   - 在 `PocSessionCtx::execute_stmt_inner`（`server_driver.rs:1271-1289`）的 `StreamingOutcome::Poc(Err(e))` 及 `--new-stack=off` `query_parsed_bytes` 返回 `Err(e)` 分支调用：
     ```rust
     let base = sql_error_to_base(e);
     ```
     在非已追加解析错误分支时，向 `self.session.state.warnings` 追加：
     ```rust
     self.session.state.warnings.push(SQLWarn {
         level: tidb_base::contextutil::WarnLevelError.into(),
         err: base.clone(),
     });
     ```
     并返回 `Err(base)`。
   - **防止 `--new-stack=off` 重复追加**：当 `--new-stack=off` 调用 `query_parsed_bytes` 失败且命中 `PocState::lower_and_run_parsed_bytes`（`crates/poc/session/src/lib.rs:2972-2986`）的解析错误保留分支（此时 `self.session.state.stmt.stmt_type.is_none() && matches!(err.code, 1064 | 1115 | 1273 | 1300)`）时，`lib.rs:2982-2985` **已经**向 `self.warnings` 追加过该错误且保留了前置 warnings；适配器必须跳过二次 `push`（而其余报错路径如 `lower_statement_bytes` 非解析错误 `lib.rs:2988` 清空了 warnings、`param_count > 0`、`use_db_inner`、`PocState::set`、`ConstEnv::select` 等均会正常追加）。
2. **`PocSessionCtx::execute_prepared_stmt_ctx_ref`（`server_driver.rs:1354-1369`）与新栈预处理对称处理**：
   - 在 `StreamingOutcome::Poc(Err(e))` 与 `--new-stack=off` `execute_binary_ref` 返回 `Err(e)` 分支同样通过 `sql_error_to_base` 追加 `SQLWarn { level: WarnLevelError.into(), err: base.clone() }` 至 `self.session.state.warnings`。
   - 同时在新栈预处理路径（`crates/server/src/driver_tidb.rs:416-435` `TiDBStatement::execute`、`crates/poc/session/src/router/newstack.rs:865-898` 缓冲 `NewSession::execute_prepared` 与 `:900-916` 流式 `NewSession::execute_prepared_streaming`）中，当 `execute_prepared_stmt_binary` 返回非回退错误（`blocked_by(&err).is_none()`，或在 `Router::try_new_core` 确认非回退后、`finish_new` 之前）时，执行 `session.vars().stmt_ctx().append_error(err.clone())`（与 `TiDBContext::execute_stmt_inner` `driver_tidb.rs:1033` 完全对称，对齐 Go `conn_stmt.go:323` → `driver_tidb.go:364`，且不在 `blocked-by` 检查点回滚前污染 `stmt_ctx()`）。
   - 对 `Router::query_parsed_core` 的 `admin_flush_plan_cache`（`router/mod.rs:1148-1155`）及 `PocSessionCtx` 的两处 `StreamingOutcome::Error`（`server_driver.rs:1267-1270, 1354-1357`）同步收口：前者在 `finish_new` 前调 `stmt_ctx().append_error`；后者将 `self.last_was_new_stack` 按 `router.last_stmt().engine == Engine::New` 精确同步，且当 `engine == Engine::Poc` 时向 `self.session.state.warnings` 补入该错误 `SQLWarn`。
3. **验证 `SHOW WARNINGS` / `SHOW ERRORS` 解码兼容性（无需改 `warnings_result_set`）**：
   - `PocState::warnings_result_set`（`crates/poc/session/src/lib.rs:2423-2445`）已完整支持三类 `tidb_base::Error` 载体：
     1. `rfc_code.starts_with("mysql:")`（如 `sql_error_to_base` 对 `1792`/`1096`/`1243` 等构造的错误）→ 读取 `code` 与 `w.err.get_msg()`；
     2. 其余规范化 `terror`（如 `1049` `ClassSchema`、`1044`、`1146`、`1193`）→ 调用 `terror::to_sql_error(&w.err)`；
     3. 普通错误（`!is_normalized()`）→ 映射为 `1105` (`ErrUnknown`) 与 `w.err.error()`。
   - 且同时按 `errors: bool` 过滤 `w.level == WarnLevelError`，从而 `SHOW WARNINGS` 与 `SHOW ERRORS` 均可直接正确输出 `("Error", 1049, "Unknown database '...'")`。
4. **先产生 warning 再失败时的计数一致性边角（`LastStmtInfo::from_poc_stmt`）**：
   - `LastStmtInfo::from_poc_stmt`（`crates/poc/session/src/router/last_stmt.rs:108-112`）当前在 `Err(_)` 分支固定写死 `warning_count = 1; error_count = 1;`。
   - 在典型失败路径（如 `USE no_such_db`、`SET` 未知变量）中，`reset_warnings` 已清空旧 warnings，追加该 error 后 `self.warnings` 恰好只有 1 条，计数为 `(1, 1)` 完全一致。
   - **边角情况**：若某条 PoC 路径语句在失败前已经写入过非错误 warning（例如 `ConstEnv::select` 读取未开 `tidb_enable_noop_variables` 的 no-op 变量产生 `1105` warning 后在同一 `SELECT` 中因不存在列名报 `1054`，或 `PocState::execute_inner_with` 在 `eval_poc_binary_params` / `plan_cache::execute_warnings` 写入 warning 后执行失败），则追加 error 后 `self.session.state.warnings.len() > 1`。为保证 `@@warning_count` / `@@error_count` 与 `SHOW WARNINGS` 行数严格一致，应在 PoC 失败追加 `SQLWarn` 后同步刷新 `warning_count`（取 `self.session.state.warnings.len()` 的 `i64`）与 `error_count`（取其中 `WarnLevelError` 条数，至少为 `1`）到 `Router::last_stmt`（及 `vars.sys_warning_count` / `vars.sys_error_count`）和 `--new-stack=off` `prev_stmt`。

---

## 4. 与 Go TiDB `v8.5.8` 的已知差异、裁定登记与来源标注（`R47`）

| # | 议题 / Go 位置（`v8.5.8` `8b857efa2`） | Go `v8.5.8` 行为 | `tidb-rs` 行为 | 裁定 / 治理依据 |
|---|---|---|---|---|
| **1** | 未知或已关闭预处理语句句柄（`pkg/server/conn_stmt.go:148-149, 509-514, 523-524, 600-601, 620-621`；`conn.go:1580-1597`） | 返回 `*mysql.SQLError(1243)`，但 `clientConn.writeError` 仅匹配 `*terror.Error`，使其落入 `default:` 错包为 wire `1105 (HY000)` `"ERROR 1243 (HY000): Unknown prepared statement handler ..."`（其中 `FETCH` 在检查句柄前清空 warnings/计数，其余三条保留） | 返回干净的 wire **`1243 (HY000)`** `"Unknown prepared statement handler <id> given to stmt_execute\|stmt_reset\|stmt_fetch\|stmt_send_longdata"`（告警语义与 Go 一致：`EXECUTE`/`RESET`/`SEND_LONG_DATA` 保留，`FETCH` 先清空） | **已决（不再重复请示）**：2026-12-01 项目负责人（`zhigang-du`）于 `#628`（引 `#631`）批准方案 A，登记偏差裁定 **`R47`**（`class = "divergence"`, `plane = "error"`, `layer = "none"`, `approver = "zhigang-du"`, `approved = "2026-12-01"`；显式注明 `COM_STMT_SEND_LONG_DATA` 同机制纳入，非 `1243` 的 `mysql_sql_error` 位置不在 `R47` 内） |
| **2** | 空 / 纯空白 / 纯注释 / 多语句 `COM_STMT_PREPARE`（`pkg/server/conn.go:1440-1446`；`pkg/executor/prepared.go:118-126`） | 在 `ResetContextOfStmt` 前返回 `8115 (HY000)` `"Can not prepare multiple statements"`，不调 `AppendError`，保留既有 warnings | **完全一致**（零偏差） | 按 Go `v8.5.8` 移植与实测锁定，无需偏差裁定 |
| **3** | `USE` / `COM_INIT_DB` 及失败语句后的 `SHOW WARNINGS` / `SHOW ERRORS` / 计数（`pkg/server/conn.go:1402-1408, 1491-1504`；`driver_tidb.go:352-366`） | 清空前置 warnings 并在 `ExecuteStmt` 出错后调用 `AppendError(err)`，`SHOW WARNINGS` 与 `SHOW ERRORS` 均返回 `("Error", code, msg)` 且计数 `(1, 1)` | **完全一致**（零偏差） | 按 Go `v8.5.8` 移植与实测锁定，无需偏差裁定 |

### `R47` 台账落地规范（随实现 PR 同步提交）

1. **`docs/testing/rulings.toml`** 新增条目（严格遵守 `scripts/check_rulings.py` 单行 TOML 子集约束）：
   - `id = "R47"`
   - `name = "unknown-stmt-handler-1243-not-wrapped-in-1105"`
   - `class = "divergence"`
   - `plane = "error"`
   - `layer = "none"`
   - `test = "<会话级 wire 测试文件路径>::<测试函数名>"`（需经 `check_rulings.py` 校验函数存在）
   - `source = "Constitution Article 1 item 2 and Article 9.1 (owner decision 2026-12-01 on #628, citing #631); specs/D03.1-server/protocol-error-parity-spec.md; #628, #631"`
   - `evidence = "..."`（引用 `pkg/server/conn_stmt.go:148-149, 509-514, 523-524, 600-601, 620-621`、`pkg/server/conn.go:1580-1597` 与实机 `v8.5.8` 探针观察值，及 `crates/server/src/conn_stmt.rs` + `crates/server/src/conn.rs:243-245`；**显式说明** `COM_STMT_SEND_LONG_DATA` 因与 `EXECUTE`/`RESET`/`FETCH` 走完全相同的 `ErrUnknownStmtHandler` → `writeError` 包装机制而一并纳入 `R47`，其他非 `1243` `mysql_sql_error` 位置不纳入 `R47`）
   - `rationale = "Owner decision 2026-12-01 (#628 Option A, citing #631): keep clean MySQL wire error 1243 (HY000) instead of copying Go's accidental double-wrapping of *mysql.SQLError into 1105 (HY000)."`
   - `approver = "zhigang-du"`
   - `approved = "2026-12-01"`
   - `reopen = "Upstream changes clientConn.writeError to handle *mysql.SQLError directly without wrapping in 1105 (divergence disappears), or owner overrides this ruling."`
2. **`docs/testing/rulings_pushdown.tsv`** 新增一行：
   `R47\t-\tnone\tprotocol unknown/closed prepared statement handler 1243 vs Go 1105 wrapping (#628, #631)`
3. **`docs/compatibility.md`** 在 `Deliberate deviations from v8.5.8` 表格新增 `R47`（`#628`, `#631`）条目，清晰对照 Go `v8.5.8` `1105` 双层包装文本与 `tidb-rs` 干净 `1243 (HY000)`。

---

## 5. 验证与准出验收清单（实现 PR 准出条件）

实现 PR 必须满足以下全部条件方可合入：

1. **第 1 项（`1243` / `R47`）会话级线协议测试（覆盖 `PocSessionCtx` 与 `TiDBContext`）**：
   - 验证 `COM_STMT_EXECUTE`、`COM_STMT_RESET`、`COM_STMT_FETCH`、`COM_STMT_SEND_LONG_DATA` 在以下两类情况均通过真实 `ClientConn` 线协议返回完整 **`(1243, "HY000", "Unknown prepared statement handler <id> given to stmt_execute|stmt_reset|stmt_fetch|stmt_send_longdata")`**（全文等值断言，禁用 `contains()`）：
     1. 从未准备的未知 `stmt_id`（如 `999`）；
     2. 先 `COM_STMT_PREPARE` 再 `COM_STMT_CLOSE` 后已关闭的 `stmt_id`（如 `1`）。
   - 前置 `SELECT 1/0` 后，断言 `COM_STMT_EXECUTE`、`COM_STMT_RESET`、`COM_STMT_SEND_LONG_DATA` 保留 `SHOW WARNINGS = [("Warning", 1365, "Division by 0")]` 与计数 `(1, 0)`，而 `COM_STMT_FETCH` **清空**为 `SHOW WARNINGS = []` 与计数 `(0, 0)`（对齐 `pkg/server/conn_stmt.go:509-514`）。
2. **第 2 项（`8115`）端到端线协议测试（覆盖 `PocSessionCtx` 的 CLI 默认 `--new-stack=off`、以及 `fallback`、`strict` 与 `TiDBContext`）**：
   - 先执行 `SELECT 1/0`，再依次发送 `COM_STMT_PREPARE`：`""`、`"   \t\n  "`、`";"`、`"/* comment */"`、`"SELECT 1; SELECT 2"`、以及 `b"\0"` / `b"  \0"`；
   - 断言全部返回精确 **`(8115, "HY000", "Can not prepare multiple statements")`**，且每次之后 `SHOW WARNINGS` 均完整保留 `[("Warning", 1365, "Division by 0")]`（`@@warning_count == 1`）；
   - 再发送 `COM_STMT_PREPARE("SELECT 1;")`，断言返回 `PREPARE_OK` 且 `SHOW WARNINGS` 清空为 `[]`（`@@warning_count == 0`）；
   - 同时覆盖跨引擎必选修复：“PoC error（如 `SET @@session.tx_isolation='SERIALIZABLE'` `8048`）或 PoC warning → `COM_STMT_PREPARE("SELECT 1;")`（`PREPARE_OK`）及 `COM_STMT_PREPARE("SELECT * FROM no_such_table")`（`1146`）→ `SHOW WARNINGS = []` 且 `@@warning_count, @@error_count = (0, 0)`”。
3. **第 3 项（`USE` / `COM_INIT_DB` 与失败语句 `SHOW WARNINGS`）端到端线协议测试（覆盖 `PocSessionCtx` 的 CLI 默认 `--new-stack=off`、以及 `fallback`、`strict` 与 `TiDBContext`）**：
   - 前置 `SELECT 1/0` → `COM_QUERY("USE no_such_db_628")`：断言 wire 返回 `1049 (42000)` `"Unknown database 'no_such_db_628'"`；随后 `SHOW WARNINGS` 精确返回 `[("Error", 1049, "Unknown database 'no_such_db_628'")]`（原有 `1365` 已清空）；`SHOW ERRORS` 相同；`SELECT @@warning_count, @@error_count` 为 `(1, 1)`；
   - 前置 `SELECT 1/0` → `COM_INIT_DB("no_such_db_628")`：断言与上面完全一致（wire `1049`、`SHOW WARNINGS` / `SHOW ERRORS` 均为 `[("Error", 1049, "Unknown database 'no_such_db_628'")]`，计数 `(1, 1)`）；
   - 其他典型失败语句：`SELECT * FROM no_such_db_628.t`（`1146`）、`SET @@session.no_such_var_628 = 1`（`1193`）、`COM_STMT_EXECUTE` 失败路径（`PocSessionCtx` 与 `TiDBContext`）、`ADMIN FLUSH GLOBAL PLAN_CACHE`、`--new-stack=strict` `1235`（若触发）、`--new-stack=off` 语法错保留既有 warnings + 追加错误，以及“同语句先产生 warning 后失败”边角确保 `SHOW WARNINGS` 行数与 `@@warning_count` 一致。
4. **实机 Go `v8.5.8` 对拍**：
   - 启动本地 Go TiDB `v8.5.8`（`--store=unistore` 或 `scripts/playground.sh`）与 `tidb-rs` 对比第 2 项、第 3 项全部序列，确认线协议包、错误码、SQLSTATE、错误消息、`SHOW WARNINGS`、`SHOW ERRORS` 与 `@@warning_count` / `@@error_count` 一致，第 1 项与 `R47` 一致。
5. **全套工程与台账门禁**：
   - `cargo fmt --check $(tools/first-party.sh)`
   - `cargo clippy --no-deps --all-targets --locked $(tools/first-party.sh) -- -D warnings`
   - `cargo test --locked -p tidb-server -p poc-session -p tidb-executor`（及完整 workspace 测试）
   - `cargo test --locked -p tidb-query-smoke --test copr_eval_oracle`（核验 `docs/testing/rulings_pushdown.tsv` 与 `R47` 同步通过）
   - `python3 scripts/test_check_rulings.py && python3 scripts/check_rulings.py`
   - `python3 scripts/check_layers.py`、`python3 scripts/check_model_mutability.py`、`python3 scripts/check_one_translation.py`、`python3 scripts/check_stub_ratchet.py`、`python3 scripts/check_log_parity.py` 全绿。

---

## 6. 决定清单（宪章第九条）

### 6.1 项目负责人已决（2026-12-01，不再重复请示）

1. **第 1 项（未知/已关闭预处理语句句柄 `1243` vs `1105`）**：采纳**方案 A**（`approver = "zhigang-du"`，2026-12-01 于 `#628` 确认，引 `#631`），保持 `tidb-rs` 干净的 `1243 (HY000)`，登记长期偏差裁定 **`R47`**（并在 `evidence` 与实现 PR 正文中显式说明同机制的 `COM_STMT_SEND_LONG_DATA` 一并纳入，非 `1243` 的 `mysql_sql_error` 位置不在 `R47` 内）。

### 6.2 维护者已定（宪章第九条 2 — 工程与测试落地方式）

1. **第 2 项**：确认现有 `PrepareExec::next`（`crates/executor/src/prepared.rs:103-105`）与 `parse_prepare_bytes`（`crates/poc/session/src/lib.rs:3799-3815`）语义已对齐 Go `v8.5.8`；**必选修复**跨引擎 `Router::prepare_inner_bytes` `finish_new` + `poc.clear_warnings()`（覆盖 `Ok(Ok(_))` 与 post-reset `Ok(Err(_))`）及 `PocSessionCtx::prepare_bytes` 提前 `?` 漏更 `last_was_new_stack`，并补齐全矩阵端到端线协议测试（CLI 默认 `off` 优先）。
2. **第 3 项**：严守 Rule 13（PoC 冻结），通过 `PocSessionCtx` 服务端驱动适配器（及对称的新栈 `TiDBStatement::execute` / `NewSession::execute_prepared` / `NewSession::execute_prepared_streaming` 附带非 `blocked_by` 守卫、`admin_flush_plan_cache`、`StreamingOutcome::Error` 的 `last_was_new_stack` 精确同步、`--new-stack=off` `parse_bytes` 与 `LastStmtInfo` 计数一致性）补齐失败语句的 error warning 追加，不修改 `crates/mysql-protocol` 冻结基线，不向 PoC 执行引擎新增业务特性。

---

## 7. 本文所用项目 ID

| ID | 含义 |
|---|---|
| `#582` | `dulao5/tidb-rs#582`：MySQL 线协议原始字节直通词法分析器与按 token 字符集转换（`raw-query-charset-spec.md`） |
| `#622` | `dulao5/tidb-rs#622`：QA 验证轮次（首次发现本文三项与 Go TiDB `v8.5.8` 的线协议错误/告警差异） |
| `#628` | `dulao5/tidb-rs#628`：本文对应主跟踪单（对齐 Go `v8.5.8` 三项服务端协议错误/告警行为） |
| `#631` | `dulao5/tidb-rs#631`：记录 Go `v8.5.8` `writeError` 将 `*mysql.SQLError(1243)` 错包为 `1105` 的 `upstream-pitfall` 跟踪单 |
| `#671` | `dulao5/tidb-rs#671`：`#582` Slice 2 实现 PR（引入 `parse_prepare_bytes` 并打通 `COM_STMT_PREPARE` 原始字节与 `8115` 入口） |
| `D03.1` | MySQL 连接与线协议功能块（`crates/server`，对应 Go `pkg/server`） |
| `D12.12` | 只读非查询与管理语句执行器块（含 `SimpleExec` 的 `USE`、`SET`、`SHOW SESSION_STATES` 等，对应 Go `pkg/executor/simple.go`） |
| `R47` | `docs/testing/rulings.toml` 偏差裁定：未知或已关闭预处理语句句柄返回干净 `1243 (HY000)` 而非 Go `v8.5.8` 误包装的 `1105 (HY000)`（2026-12-01 负责人批准，`#628` / `#631`） |
