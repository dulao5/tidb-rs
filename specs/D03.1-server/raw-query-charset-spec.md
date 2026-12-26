# `tidb-rs#582` 规格：`COM_QUERY` 等原始字节直通词法分析器与按 Token `character_set_client` 转换

- **状态**：待评审（2026-12-02，Round 2）
- **追踪 Issue**：`dulao5/tidb-rs#582`（`#612` Q6 TiProxy 影子读前置项；解除 `docs/compatibility.md:80` 临时差异）
- **Go 基线**：TiDB `v8.5.8`（`8b857efa20363d50a8fa2ea7dd9809a85a61b115`），并在本地 `tidb-server v8.5.8 --store=unistore` 上经原始 MySQL 线协议探针逐项实测确认
- **涉及 crate**：`tidb-parser`（rank 1）、`tidb-types`、`tidb-expression`、`tidb-planner`、`tidb-sql`、`tidb-executor`、`tidb-session`、`tidb-server`、`poc-session`、`tidb-server-bin`（零新增第三方依赖，零 `layers.toml` 变更）

### 术语与项目编号说明（Project IDs）

- **`D02.1`**：SQL 词法/语法解析器模块（`tidb-parser`，对应 Go `pkg/parser`）。
- **`D02.3`**：解析器元数据模型与字段类型定义（`specs/D02.3-parser-model-types/spec.md`，定义 `CIStr` / `FieldType` 等基础类型）。
- **`D03.1`**：MySQL 线协议与服务端连接主循环模块（`tidb-server`，对应 Go `pkg/server`）。
- **`A3`**：实例级不可变计划缓存架构例外（`specs/exceptions/A3-plan-cache/spec.md`，`InstancePlanCache` 默认全局开启）。
- **`N13`**：`tidb-model` 与 `tidb-infoschema` 的零拷贝 / `Arc` 共享合法 UTF-8 元数据表示规范。
- **`R16`**：计划缓存键按用户/主机/解析上下文分隔并对字符串字段加长度前缀的裁定规则。

---

## 1. 背景与目标

在 `D03.1`（MySQL 线协议服务端）Part 2c（`#581`）落地时，由于 `tidb-parser`（`D02.1` SQL 解析器）仅接受 `&str`，`tidb-server` 在 `ClientConn::dispatch`（`crates/server/src/conn.rs:1926-1939`）对 `COM_INIT_DB` / `COM_QUERY` / `COM_FIELD_LIST` / `COM_STMT_PREPARE` 整包执行了 `InputDecoder::decode_input_strict_cow`（或 `std::str::from_utf8`）。这种整包前置解码与 Go TiDB v8.5.8 存在三类根本性差异：

1. **破坏 `utf8mb4` / `latin1` / `binary` 客户端中的原始非 UTF-8 字节字面量**：例如 `utf8mb4` 客户端发送 `SELECT HEX('\xff\xfe')`、`SELECT _binary '\xff\xfe'` 或 `INSERT INTO t(b) VALUES ('\xff\xfe')`，在 Go TiDB v8.5.8 中合法通过（`BLOB` 存入 `0xFFFE`，`VARCHAR(utf8mb4)` 在 strict 模式报 `1366`、非 strict 记 `1366` warning 并存 `??`），而当前 `tidb-server` 直接在协议入口以 `1105 invalid UTF-8 in SQL text` 拒绝。
2. **混淆字面量与标识符的 `1300` 报错语义**：Go 在词法层按 token 分别调用 `convert2Connection`（字符串字面量：仅 `strict && client.Tp() == connection.Tp()` 报 `1300` 错误，否则记 `1300` warning 并替换 `?`）与 `convert2System`（标识符及 `ANSI_QUOTES` 双引号标识符：**永远只记 `1300` warning，不报错误**）。整包前置解码把标识符中的非法字节也变成了硬错误，且无法区分 `client == connection` 与 `client != connection`。
3. **影响 TiProxy 影子读（`#612` Q6）与多字符集客户端兼容**：TiProxy 镜像原始 MySQL 包（含 `gbk` 尾字节 `0x5c`/`0x60`、`latin1`、`binary`、非 UTF-8 二进制字面量与 `COM_STMT_PREPARE`）到 `tidb-rs`，协议层必须与 Go TiDB 保持字节级一致。

**本规格目标**：
1. 扩展 `tidb-parser` 接受原始 `&[u8]` SQL 字节切片与 `(charset_client, charset_connection, collation_connection)`，复用 `crates/parser/src/gocharset/` 已有编码表，在词法扫描与 token 产出阶段逐字节对齐 Go `pkg/parser/lexer.go`（包含惰性 `1300` 错误触发顺序、解析失败丢弃全部词法 warning、以及零热路径额外分配）。
2. 在 `ast::Datum` 增加原始非 UTF-8 字节字面量表示（`Datum::RawBytes(Vec<u8>)`），确保非 UTF-8 字符串字面量无损穿过 AST → 表达式 / 规划器 / 计划缓存 / 执行器，并在 `SelectField` / `FieldName` / `ResultField` / `column::Info` 透传非 UTF-8 原始列头字节；同时确保 `NodeW` / `PlanBuilder` / `PlanCacheStmt` / `PlanCacheKey` 全程基于原始字节与 prepare 期三元字符集，消除 `Span` 字节偏移漂移与 `InstancePlanCache`（`A3`）跨会话碰撞。
3. 移除 `tidb-server` 在 `COM_QUERY` / `COM_STMT_PREPARE` / `COM_INIT_DB`（含握手与 `COM_CHANGE_USER` 默认库）/ `COM_FIELD_LIST` 上的整包 `InputDecoder` 与整包 UTF-8 / `from_utf8_lossy` 预处理，打通 `PrepareExec`（`crates/executor/src/prepared.rs`）、`Session::prepare_stmt_bytes` 与 `poc-session` 解析/路由路径，将 `InputDecoder` 严格收束到 `COM_STMT_EXECUTE` 二进制参数（对齐 Go `pkg/server/conn_stmt.go:183`），并同步移除 `docs/compatibility.md:80` 已知差异条目。

---

## 2. Go TiDB v8.5.8 权威行为与实测矩阵

### 2.1 Server 线协议分发（`pkg/server/`）

Go **从不**对 SQL 文本命令执行 `InputDecoder`；`InputDecoder` 仅用于 `COM_STMT_EXECUTE` 的二进制参数。

| 命令 | Go 源码位置 | Go v8.5.8 行为 |
|---|---|---|
| 通用入口 | `pkg/server/conn.go:1390` | `dataStr := string(hack.String(data))` 零拷贝转 Go `string`（Go `string` 允许任意非 UTF-8 字节），不做 UTF-8 校验或字符集解码。 |
| `COM_QUERY` | `pkg/server/conn.go:1409-1418, 1754, 1807-1860` | 裁去至多 1 个尾部 `0x00` 字节后传给 `handleQuery`；多语句在执行前**一次性整包调用 `cc.ctx.Parse(ctx, sql)`**，因此 `SET NAMES gbk; SELECT '<gbk>'` 的第二句仍使用执行 `SET NAMES` **之前**的 `character_set_client`。 |
| `COM_STMT_PREPARE` | `pkg/server/conn.go:1440-1446`, `conn_stmt.go:72-73`, `pkg/executor/prepared.go:97-131` | 裁去至多 1 个尾部 `0x00` 字节后直接送 `Prepare(sql)`，由 `NewPrepareExec`（`needReset = true`）携带 `vars.GetParseParams()` 解析；在真实 `session` 实现 `sqlexec.SQLParser` 时 `prepared.go:108` 忽略解析 warning（且 `needReset = true` 在 `prepared.go:126` 会执行 `ResetContextOfStmt`，实测非 strict GBK `COM_STMT_PREPARE` 返回 `warnings = 0`、`SHOW WARNINGS = []`）；解析报错走 `util.SyntaxError(err)` 保留 `1300`/`1115`/`1273`。文本 `PREPARE stmt FROM '...'` 的 `needReset = false`，内层 `ParseSQL` **不**再传 `GetParseParams()`（外层词法已把字面量转为 UTF-8）。 |
| `COM_INIT_DB` / 握手默认库 / `COM_CHANGE_USER` | `pkg/server/conn.go:1396, 1402-1408, 1491-1504, 2684, 2694` | `Response41.DBName` 与 `cc.dbname` 保持原始字节；`useDB` 拼装 `"use `" + raw_db + "`"`（不转义 `` ` ``，故含 `` ` `` 的库名直接触发 `1064`），经 `cc.ctx.Parse(ctx, ...)`（携带 `GetParseParams()`）解析，库名走 `convert2System`。 |
| `COM_FIELD_LIST` | `pkg/server/conn.go:1419-1420, 2319-2321`, `pkg/session/session.go:440-469` | 按 `\x00` 切分，直接调用 `cc.ctx.FieldList(parts[0])`，不经过 `InputDecoder`、不做 `character_set_client` 解码、不经过 parser；`session.FieldList` 用 `model.NewCIStr(tableName)` 经 `strings.ToLower` 逐字节将非法 UTF-8 转为 `U+FFFD` 后查表，因此能命中 `latin1` 创建并经 `encoding/json` 落盘的 `U+FFFD` 表名。 |
| `COM_STMT_EXECUTE` | `pkg/server/conn_stmt.go:183, 213`, `conn_stmt_params.go:30-144`, `internal/util/util.go:128-134` | **唯一**调用 `initInputEncoder()` 与 `InputDecoder.DecodeInput()` 的路径：字符串类参数运行 `OpDecode` 并在出错时静默回退原始 `src` 字节；`BLOB`/`TINYBLOB`/`MEDIUMBLOB`/`LONGBLOB` 跳过 `InputDecoder`。 |
| 列定义写出 | `pkg/server/internal/column/column.go:59-96`, `result_encoder.go:65-109` | `ColumnInfo.Dump` 先将 `name` / `org_name` 截断至 `maxColumnNameSize`（256 字节），再调用 `ResultEncoder::EncodeMeta`（按 `@@character_set_results` 编码：`utf8mb4`/`utf8`/`latin1`/`binary`/`NULL` 为 no-op 原字节直出，`gbk`/`ascii` 走 `OpEncodeReplace`）。 |
| `getLastStmtInConn` | `pkg/server/conn.go:2752-2755` | 直接把 `cc.lastPacket` 原始字节传给 `parser.Normalize(..., redact)`（默认 UTF-8 词法）。 |

### 2.2 Session 解析参数、错误包装与 Warning 丢弃（`pkg/session/`, `pkg/sessionctx/`）

- `pkg/sessionctx/variable/session.go:2561-2572`：`GetParseParams()` 返回 `[CharsetConnection, CollationConnection, CharsetClient]`。
- `pkg/session/session.go:1387-1404, 1572-1608`：`Parse(ctx, sql)` 传入 `GetParseParams()...`：
  - **若解析返回 `err != nil`**：**直接返回 `nil, util.SyntaxError(err)`，丢弃全部词法 warning（不执行后续 `for _, warn := range warns { AppendWarning(...) }`）**，且 `StmtCtx` 仅追加该错误；`util.SyntaxError` 保留 `1300`（`ErrInvalidCharacterString`）、`1115`（`ErrUnknownCharacterSet`）、`1273`（`ErrUnknownCollation`）等原始错误码，不改写为 `1064`。
  - **若解析成功（`err == nil`）**：逐条调用 `StmtCtx.AppendWarning(util.SyntaxWarn(warn))`，保留 `Diagnostic.code`（含 `1300` 及优化器 hint 警告码）。

### 2.3 Lexer 扫描、按 Token 字符集转换与 Go `CIStr` 逐字节 `U+FFFD` 语义（`pkg/parser/`）

1. **支持的 `character_set_client`**（`pkg/parser/charset/charset.go:67-74, 135-144`）：`utf8`/`utf8mb3`（归并为 `utf8`）、`utf8mb4`、`ascii`、`latin1`、`binary`、`gbk`（`gb18030` 不支持）。
2. **字符集参数回退语义**（`pkg/parser/yy_parser.go:457-487`, `pkg/parser/charset/encoding.go:137-145`）：
   - `CharsetConnection("")` 将 `p.charset` 设为 `"utf8mb4"`，同时 `FindEncoding("")` 返回 `EncodingBinImpl`（`binary`）；非空字符集名按小写归一化（含 `"utf8mb3"` → `"utf8"`）后查 `FindEncoding`。
3. **`skipRune(s.client)` 多字节边界保护**（`pkg/parser/lexer.go:1153-1160`, `pkg/parser/charset/encoding_gbk.go:61-73`）：
   - 当 `s[pos] > 0x7f` 且 `c := client.MbLen(s[pos:]) > 0` 时直接前进 `c` 字节（`encodingGBK.MbLen` 对首字节 `0x81..=0xfe` 且尾字节 `0x40..=0x7e` 或 `0x80..=0xfe` 返回 2）。
   - **调用位置**：`scanString`（`lexer.go:779-810`，先于 `'`/`"`/`\` 检查，防止 GBK 尾字节 `0x5c`/`0x27`/`0x22` 被误当转义或闭合引号）、`scanQuotedIdent`（`lexer.go:710-733`，防止 GBK 尾字节 `0x60` 闭合反引号）、`startWithAt` 中 `@'...'`/`@"..."`/`@\`...\``（`lexer.go:641-679`）。
   - **不调用位置**：非引号标识符（`scanIdentifier` 按 `>= 0x80` 或 `[a-zA-Z0-9_$]` 扫描）与注释（`--`/`#`/`/*...*/`，注：有效 GBK 尾字节 `>= 0x40`，永不等于 `\n` `0x0a`、`*` `0x2a`、`/` `0x2f`）。
4. **字符串字面量 `convert2Connection`**（`lexer.go:172-190`，应用于所有 `stringLit` 且未被 `ANSI_QUOTES` 翻转为 `identifier` 的 token）：
   - **Step 1 — UTF-8 客户端快速路径**：若 `client` 为 `utf8`/`utf8mb3`/`utf8mb4`，**直接返回原字节（no-op）**，不做 UTF-8 校验或替换。
   - **Step 2 — 客户端解码**：对其余编码调用 `client.Transform(lit, OpDecodeReplace)`：
     - `latin1` / `binary` 的 `Transform` 为 **no-op**，原字节保持不变、无错无警告。
     - `gbk` / `ascii` 解码为 UTF-8，非法序列替换为 `?` 并返回 `1300`（`Invalid <cs> character string: '<UPPER_HEX>'`；GBK `Peek` 在 `src[0] >= 0x80 && len >= 2` 时取 2 字节，故 `0x80 0x61` 整体报 `'8061'` 并替换为单个 `?`；`crates/parser/src/gocharset/encoding_gbk.rs:311-335` 与 `encoding.rs:603-626` 已与 Go 逐字节一致）。
     - 若返回错误：先 `AppendError(err)`；若 `sqlMode.HasStrictMode() && client.Tp() == connection.Tp()`，返回 `invalid` token（在 parser **按需拉取到该 token 时**中止解析并报 `1300`：**早于该 token 的语法错误优先报 `1064`**；一旦解析报错中止，**`session.Parse` 丢弃此前所有 token 产生的词法 warning**，`SHOW WARNINGS` 仅保留该错误）；否则调用 `lastErrorAsWarn()` 将 `1300` 降级为 SQL Warning 并以替换后的 UTF-8 继续。
   - **Step 3 — 跨字符集连接裁剪**：若 `client.Tp() != connection.Tp()`（`lexer.go:186`），执行 `connection.Transform(utf8Lit, OpReplaceNoErr)`，将目标连接字符集无法表示的字符静默替换为 `?`（**不产生 error 或 warning**）。
5. **标识符 `convert2System` 与 `latin1`/`binary` 逐字节 `U+FFFD` 落库语义**（`lexer.go:162-169, 256-260, 332-337`, `pkg/parser/model/model.go:266`）：
   - `utf8`/`utf8mb3`/`utf8mb4`/`gbk`/`ascii`：**即使 `client` 为 `utf8`/`utf8mb4` 也执行 `client.Transform(lit, OpDecodeReplace)`**；出错时**始终调用 `AppendWarn(err)`**（记 `1300` warning，**即使在 strict mode 下也绝不报错**）。
   - `latin1` / `binary`：`convert2System` 是 no-op，原始字节进入 AST：
     - **未落盘的列别名**（如 ``SELECT 1 AS `a\xe9\x80b` ``）：`SelectField.AsName` 不经 `encoding/json`，`ColumnDefinition41.name` 写出原始字节 `61 E9 80 62`（受 `ResultEncoder::EncodeMeta` 控制）。
     - **落盘与查找的 schema 对象标识符（库名 / 表名 / 列名）**：Go 落盘 `DBInfo`/`TableInfo`/`ColumnInfo` 经 `encoding/json` 序列化，查找经 `model.NewCIStr` 的 `CIStr.L = strings.ToLower(O)`；两者均使用 Go `unicode/utf8.DecodeRuneInString`，将**每一个无法构成合法 UTF-8 序列的非法或截断字节各自替换为 1 个 `U+FFFD`（`EF BF BD`）**（例如 2 字节截断序列 `\xe9\x80` → **2 个 `U+FFFD`** `EF BF BD EF BF BD`，区别于 Rust `String::from_utf8_lossy` 按 Unicode 最大子序列只替成 1 个 `U+FFFD`！）。因此 `latin1` 下建库 `` `d\xe9\x80` `` 落库为 `d\uFFFD\uFFFD`，新连接用 `latin1` 原始 `d\xe9\x80` 或 `utf8mb4` `d\uFFFD\uFFFD` 均可命中，而单 `U+FFFD` `d\uFFFD` 报 `1049`、且绝不与字面名 `d?` 碰撞。
6. **`@var` / `@@var`**（`lexer.go:326-328`）：直接保留扫描后的字节，不调用 `convert2System` 或 `convert2Connection`。
7. **字符集 Introducer**（`pkg/parser/parser.y:7612-7671`, `pkg/parser/charset/charset.go:135-144`）：
   - 允许的 introducer：`utf8`/`utf8mb3`、`utf8mb4`、`ascii`、`latin1`、`binary`、`N'...'`（等价 `_utf8`）；`_gbk`/`_gb18030` 报 `1115 Unsupported character introducer`。
   - `convert2Connection` 在 `Lexer.Lex()` 中**早于**语法归约执行，因此 `client = gbk` 时 `_binary '中文'` 先被转成 UTF-8 字节再标上 `binary` 字符集。
8. **`stmt.Text()`、`OriginalText()`、`SelectField.Text()` 与 `syntaxError`**（`ast/base.go:45-70`, `parser.y:6515, 12481, 12491`, `yy_parser.go:262-268`, `lexer.go:131-141`）：
   - `stmt.OriginalText()` 与 `1064` 语法错误 `near "..."` 切片直接取自原始 SQL 字节（`SQLError` 直接携带原始字节，不替换为 `?`）。
   - `stmt.Text()`（用于 `StmtCtx.OriginalSQL`、`ProcessInfo`、`GENERAL_LOG`）与 `SelectField.Text()`（表达式默认列名）均绑定**解析期（prepare 期）的 `client` `Encoding`**，惰性调用 `client.Transform(raw, OpDecodeReplace)` 转为 UTF-8（忽略错误），再由 `ColumnInfo.Dump` 经 `ResultEncoder::EncodeMeta` 按 `@@character_set_results` 编码输出；裸字符串字面量列（如 `SELECT '\xff\xfe'`）的列名来自字面量值本身（先按 `projection_offset` 截断相邻拼接的第一段，再经 `strings.TrimLeftFunc` 裁剪前导非 `RangeGraph` 字符，因非法字节解码为 `U+FFFD ∈ RangeGraph`，故 `\xff` 不会被裁掉）。
   - `Normalize` / `NormalizeDigest`（`pkg/parser/digester.go`）在原始字节上默认按 `utf8mb4` 词法运行。

### 2.4 Go TiDB v8.5.8 本地实测真值表

以下全部用例均于 2026-12-02 在本机 `tidb-server v8.5.8 --store=unistore` 上经原始 MySQL 协议探针实测验证。**约定**：表中 `results` 列显式标注 `@@character_set_results`（默认与 `SET NAMES <cs>` 同步，即 `results == client`；`#11b`/`#13b`/`#1b` 专门验证 `results` 独立变化时的 `ResultEncoder::EncodeMeta` 行为）。

| # | 会话状态（`client` / `conn` / `results` / `sql_mode`） | 原始线 SQL（字节） | Go v8.5.8 实测结果（列头线协议字节 / 数据 / 错误码） | Warnings（`SHOW WARNINGS`） |
|---|---|---|---|---|
| 1 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT HEX('\xff\xfe')` | 列头 `HEX('??')`，值 `FFFE` | 0 |
| 1b | `utf8mb4` / `utf8mb4` / `gbk` / `STRICT` | `SELECT '\xff\xfe'` | 列头 `3F`（`?`），值 `3F`（`EncodeMeta`/`EncodeData` 经 GBK 替换） | 0 |
| 2 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT HEX(_binary '\xff\xfe')` | 列头 `HEX(_binary '??')`，值 `FFFE` | 0 |
| 3 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT '\xff\xfe'` | 列头 `\xff\xfe`，值 `\xff\xfe` | 0 |
| 4 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT _utf8mb4 '\xff\xfe'` | 列头 `\xff\xfe`，值 `\xff\xfe` | 0 |
| 5 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `INSERT INTO t_blob VALUES (1, '\xff\xfe')` | `OK`（`HEX(b) = FFFE`） | 0 |
| 6 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `INSERT INTO t_vc_utf8 VALUES (1, '\xff\xfe')` | `ERR 1366 Incorrect string value '\xFF' for column 's'` | 仅 Error `1366` |
| 7 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `''` | `INSERT INTO t_vc_utf8 VALUES (2, '\xff\xfe')` | `OK`（`HEX(s) = 3F3F`） | 1 (`1366`) |
| 8 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | ``SELECT 1 AS `a\xffb` `` | 列头 `a?b`，值 `1` | 1 (`1300 Invalid utf8mb4 character string: 'FF'`) |
| 9 | `utf8mb4` / `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT HEX(_latin1 '\xe9')` / `SELECT HEX(_ascii '\x80')` | 列头 `HEX(_latin1 '?')` / `HEX(_ascii '?')`，值 `E9` / `80`（`utf8mb4` 客户端快速路径不校验） | 0 |
| 10 | `gbk` / `gbk` / `gbk` / `STRICT` | `SELECT HEX('\xd6\xd0\xce\xc4')` | 列头 `HEX('\xd6\xd0\xce\xc4')`（GBK），值 `D6D0CEC4` | 0 |
| 11 | `gbk` / `gbk` / `gbk` / `STRICT` | `SELECT HEX('\x81\\')`（尾字节 `0x5c`） | 列头 `HEX('\x81\\')`（GBK `815C`），值 `815C` | 0 |
| 11b | `gbk` / `gbk` / `utf8mb4` / `STRICT` | `SELECT HEX('\x81\\')` | 列头 `HEX('乗')`（UTF-8 `E4B997`），值 `815C` | 0 |
| 12 | `gbk` / `gbk` / `gbk` / `NO_BACKSLASH_ESCAPES` | `SELECT HEX('\x81\\a')` | 值 `815C61` | 0 |
| 13 | `gbk` / `gbk` / `gbk` / `STRICT` | ``SELECT 1 AS `\x81\x60` ``（尾字节 `0x60`） | 列头 `\x81\x60`（GBK `8160`），值 `1` | 0 |
| 13b | `gbk` / `gbk` / `utf8mb4` / `STRICT` | ``SELECT 1 AS `\x81\x60` `` | 列头 `乣`（UTF-8 `E4B9A3`），值 `1` | 0 |
| 14 | `gbk` / `gbk` / `gbk` / `STRICT` | `SELECT HEX(_binary '\xd6\xd0\xce\xc4')` | 值 `E4B8ADE69687`（UTF-8 字节） | 0 |
| 15 | `gbk` / `gbk` / `gbk` / `STRICT` | `SELECT HEX(N'\xd6\xd0\xce\xc4')` | 值 `E4B8ADE69687` | 0 |
| 16 | `gbk` / `gbk` / `gbk` / `STRICT` | `SELECT _gbk 'a'` | `ERR 1115 Unsupported character introducer: 'gbk'` | 仅 Error `1115` |
| 17 | `gbk` / `gbk` / `gbk` / `STRICT` | `SELECT HEX('\x80a')` | `ERR 1300 Invalid gbk character string: '8061'` | 仅 Error `1300` |
| 17b | `gbk` / `gbk` / `gbk` / `STRICT` | ``SELECT 1 AS `\x80a`, HEX('\x80b')`` | `ERR 1300 Invalid gbk character string: '8062'` | **仅 `(Error, 1300, '8062')`，前导标识符 `'8061'` warning 被丢弃** |
| 17c | `gbk` / `gbk` / `gbk` / `''` | ``SELECT 1 AS `\x80a`, HEX('\x80b')`` | 列头 `?` / `HEX('?')`，值 `1` / `3F` | 2（`'8061'` + `'8062'`） |
| 17d | `gbk` / `gbk` / `gbk` / `''` | `COM_STMT_PREPARE` ``SELECT 1 AS `\x80a`, HEX('\x80b')`` | `PREP_OK`（列头 `?` / `HEX('?')`） | **0**（`SHOW WARNINGS = []`，对齐 Go `prepared.go:108`） |
| 18 | `gbk` / `utf8mb4` / `gbk` / `STRICT` | `SELECT HEX('\x80a')` | 列头 `HEX('?')`，值 `3F` | 1 (`1300 ... '8061'`) |
| 19 | `gbk` / `utf8mb4` / `gbk` / `STRICT` | `SELECT HEX('\xd6\xd0\xce\xc4')` | 值 `E4B8ADE69687` | 0 |
| 20 | `gbk` / `ascii` / `gbk` / `STRICT` | `SELECT HEX('\xd6\xd0\xce\xc4')` | 值 `3F3F`（静默替换） | 0 |
| 21 | `gbk` / `gbk` / `gbk` / `''` | `SELECT HEX('\x80a')` | 值 `3F` | 1 (`1300 ... '8061'`) |
| 22 | `gbk` / `gbk` / `gbk` / `STRICT,ANSI_QUOTES` | `SELECT 1 AS "\x80a"` | 列头 `?`，值 `1` | 1 (`1300 ... '8061'`) |
| 23 | `gbk` / `gbk` / `gbk` / `STRICT` | ``SELECT 1 AS `\x80a` `` | 列头 `?`，值 `1` | 1 (`1300 ... '8061'`) |
| 24 | `utf8mb4` -> 多语句 | `SET NAMES gbk; SELECT HEX('\xd6\xd0\xce\xc4')` | `OK` + 列头 `HEX('????')`，值 `D6D0CEC4` | 0 |
| 25 | `gbk` / `gbk` / `gbk` / `STRICT` | `COM_STMT_PREPARE` + `EXECUTE` `SELECT HEX('\xd6\xd0\xce\xc4')` | 列头 `HEX('\xd6\xd0\xce\xc4')`（`results=utf8mb4` 时为 `HEX('中文')`），值 `D6D0CEC4` | 0 |
| 26 | `gbk` / `gbk` / `gbk` / `STRICT` | 文本 `PREPARE p1 FROM 'SELECT HEX(\'\xd6\xd0\xce\xc4\')'` + `EXECUTE p1` | `OK` + 值 `D6D0CEC4` | 0 |
| 27 | `gbk` / `gbk` / `gbk` / `STRICT` | `COM_INIT_DB` `\xd6\xd0\xce\xc4`（已建库 `` `中文` ``） | `OK` | 0 |
| 28 | `latin1` / `latin1` / `latin1` / `STRICT` | `SELECT HEX('\xe9\xff')` | 列头 `HEX('\xe9\xff')`，值 `E9FF` | 0 |
| 28b | `latin1` / `latin1` / `latin1` & `utf8mb4` / `STRICT` | ``SELECT 1 AS `a\xe9\x80b` `` | 列头原始字节 `61 E9 80 62`（`results=latin1`/`utf8mb4` 均为 no-op） | 0 |
| 28c | `latin1` / `latin1` / `latin1` / `STRICT` | ``CREATE DATABASE `d\xe9\x80`; USE `d\xe9\x80`; CREATE TABLE `t\xe9\x80`(`c\xe9\x80` INT); CREATE DATABASE `d?` `` | `IS.SCHEMATA` 落盘 `64EFBFBDEFBFBD`（**2 个 `U+FFFD`**）与 `643F` 不碰撞；`IS.TABLES`=`74EFBFBDEFBFBD`、`IS.COLUMNS`=`63EFBFBDEFBFBD`；新 `latin1` 连接 `COM_INIT_DB(d\xe9\x80)`/`COM_FIELD_LIST(t\xe9\x80)`/`SELECT` 均 `OK`；新 `utf8mb4` 连接 `d\uFFFD\uFFFD` 均 `OK`，单 `d\uFFFD` 报 `1049` | 0 |
| 29 | `binary` / `binary` / `binary` / `STRICT` | `SELECT HEX('\xff\xfe')` | 列头 `HEX('\xff\xfe')`，值 `FFFE` | 0 |
| 30 | `ascii` / `ascii` vs `utf8mb4` / `ascii` / `STRICT` | `SELECT HEX('\x80')` | `client==conn`: `ERR 1300 ... '80'`；`client!=conn`: 值 `3F` + 1 warning `1300` | 见左 |
| 31 | `utf8mb4` / `gbk` 语法错 | `SELECT FROM '\xff\xfe'` / `SELECT FROM '\xd6\xd0\xce\xc4'` | `ERR 1064 ... near "FROM '\xff\xfe'"` / `near "FROM '\xd6\xd0\xce\xc4'"`（保留原始字节） | 仅 Error `1064` |

---

## 3. Rust 架构设计

### 3.1 `crates/parser`：原始字节词法分析、按 Token 字符集转换与 Go 逐字节 `U+FFFD` 规范化

直接复用 `crates/parser/src/gocharset/`（`Encoding::{UTF8, GBK, Latin1, Bin, ASCII}`、`find_encoding`、`Encoding::mb_len`、`Encoding::transform`、`ErrInvalidCharacterString`），**零新 crate 依赖、零 `layers.toml` 变更**。

#### 3.1.1 公开 API、`ParseOptions`、逐字节 `U+FFFD` 辅助函数与错误格式化（`lib.rs`, `ctx.rs`）

1. 扩展 `ParseOptions`：
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq)]
   pub struct ParseOptions {
       pub window_functions: bool,
       pub sql_mode: SQLMode,
       /// `@@character_set_client` (Go `parser.CharsetClient`). Default `"utf8mb4"`.
       pub charset_client: &'static str,
       /// `@@character_set_connection` (Go `parser.CharsetConnection`). Default `"utf8mb4"`.
       pub charset_connection: &'static str,
       /// `@@collation_connection` (Go `parser.CollationConnection`). Default `"utf8mb4_bin"`.
       pub collation_connection: &'static str,
   }
   ```
   - `ParseOptions::default()` 默认 `"utf8mb4"` / `"utf8mb4"` / `"utf8mb4_bin"`，既有调用方零破坏。
   - 新增字符集归一化辅助函数 `resolve_parse_encoding(cs: &str) -> Encoding` 与 `normalize_charset_name(cs: &str) -> &'static str`：按 ASCII 小写规整并映射 `"utf8mb3"` → `"utf8"` 后再调用 `gocharset::encoding::find_encoding`（因 `find_encoding` 仅匹配精确小写键且无 `"utf8mb3"` 别名）；空字符串与 Go `yy_parser.go:457-487` 对齐（`CharsetConnection("")` → `ctx.charset = "utf8mb4"`，`find_encoding("")` → `Encoding::Bin`）。
   - `Parser::parse_bytes` 将 `opts.charset_connection` 与 `opts.collation_connection` 写入 `ctx.charset` 和 `ctx.collation`（修复 `Ctx::new()` 此前忽略连接字符集的缺口）。
2. **新增 Go 逐字节 `U+FFFD` 替换辅助函数 `pub fn go_utf8_replace_per_byte(bytes: &[u8]) -> String`**（导出于 `tidb_parser`，供 parser 与 server `COM_FIELD_LIST` 共用）：
   - **禁止**对 `latin1`/`binary` 标识符使用 Rust `String::from_utf8_lossy`（后者按 Unicode 最大不合法子序列规则将 `\xe9\x80` 或 `\xf0\x90\x80` 合并为 **1 个 `U+FFFD`**，与 Go `utf8.DecodeRuneInString` / `strings.ToLower` / `encoding/json` 逐字节产出 **2 个 / 3 个 `U+FFFD`** 不符）。
   - 算法：循环调用 `std::str::from_utf8(&bytes[i..])`：若 `Ok(rest)` 追加 `rest` 并结束；若 `Err(e)` 追加 `&bytes[i..i + e.valid_up_to()]`、追加 `'\u{FFFD}'`，然后令 `i += e.valid_up_to() + 1`（每次非法或截断序列**严格前进 1 字节**，与 Go `utf8.DecodeRuneInString` 100% 等价；纯合法 UTF-8 一次过，无额外开销）。
3. 新增字节切片解析入口：
   - `Parser::parse_bytes(&mut self, sql: &[u8], opts: &ParseOptions) -> Result<ParseOutput, ParseError>`
   - `pub fn parse_bytes(sql: &[u8], opts: &ParseOptions) -> Result<ParseOutput, ParseError>`
   - 既有 `Parser::parse(&mut self, sql: &str, opts: &ParseOptions)` 与 `parse(&str, ...)` 委托 `parse_bytes(sql.as_bytes(), opts)`。
4. `ParseOutput` 与字节级 `1064`/`1300` 错误格式化（**与 Go 逐字节一致**）：
   - `ParseOutput::stmt_raw_bytes<'a>(&self, sql: &'a [u8], idx: usize) -> &'a [u8]`（对应 Go `stmt.OriginalText()`）。
   - `ParseOutput::stmt_text_decoded(&self, sql: &[u8], client_charset: &str, idx: usize) -> String`（对应 Go `stmt.Text()`：对 `stmt_raw_bytes` 运行 `client_enc.transform(raw, OpDecodeReplace)`；对 `latin1`/`binary` 非法 UTF-8 经 `go_utf8_replace_per_byte` 转为纯文本日志/ProcessInfo）。
   - `ParseError::Syntax { pos: usize, near: Vec<u8> }`（或新增 `near_bytes: Vec<u8>`）与 `format_parse_error_parts_bytes(sql: &[u8], err: &ParseError) -> (u16, Vec<u8>)`：
     - `tidb_base::Error` / `SQLError`（`crates/base/src/mysql/error.rs:51-69`, `terror.rs:296, 313`）底层已支持任意原始字节 `Vec<u8>`（`IntoGoString`），因此 `1064` `near "..."` 直接保留原始字节，与 Go `pkg/parser/lexer.go:131-141` **逐字节一致，零差异**。
     - `ParseError::Semantic(d)` 若 `code` 为 `1300`、`1115`、`1273` 或 `ClassParser` 诊断码，原样保留其错误码与消息，不改写为 `1064`。

#### 3.1.2 `Lexer` 原始字节化、`skip_rune`、惰性 `1300` 与 `tidb_typed.y` 全量字节化（`lexer.rs`, `driver.rs`, `actions_rt.rs`, `grammar/tidb_typed.y`）

1. **`Lexer<'a>` 全路径改为操作 `s: &'a [u8]`**（彻底移除 `src: &'a str`）：
   - `lexer.rs:395`（块注释 `self.src[self.p..].find("*/")`）改为字节扫描 `self.s[self.p..].windows(2).position(|w| w == b"*/")`。
   - `lexer.rs:467`（`at()` 中 `global.`/`session.`/`local.` 前缀）改为字节 `eq_ignore_ascii_case`。
   - `lexer.rs:582`（数字字面量 `u64` 溢出判断 `self.src[start..self.p].parse::<u64>()`）改为在 `&self.s[start..self.p]` 上做纯 ASCII 字节 `parse_u64`（或 `std::str::from_utf8` 因数字 token 恒为 ASCII）。
   - `lexer.rs:594-609`（`ident()`）：
     - `lexer.rs:603`（`prev_dot`：`self.src[..start].trim_end_matches(' ').ends_with('.')`）：改为在**原始字节前缀 `self.s[..start]`** 上倒序跳过 `b' '` 并判断前导 `b'.'`，彻底消除前面出现非 UTF-8 token 时的 `&str` 切片 panic。
     - 关键字匹配仅在 `lit_bytes.is_ascii()` 时转大写查表；含非 ASCII 字节（`>= 0x80`）的裸标识符直接走 `identifier` 并按 `convert2_system` 处理。
2. **`skip_rune`**（`go: pkg/parser/lexer.go:1153-1160`）：
   - 在 `string()`（单/双引号循环顶部）、`quoted_ident()`（反引号循环顶部）和 `at()` 引号路径中，当 `self.s[self.p] > 0x7f` 时调用 `self.client_enc.mb_len(&self.s[self.p..])` 跳过完整多字节字符（GBK 保护 `0x5c`/`0x27`/`0x22`/`0x60`）。
   - `unquote_string_bytes(raw: &[u8], no_backslash_escapes: bool, client_enc: Encoding) -> Vec<u8>` 与 `unquote_ident_bytes(raw: &[u8], client_enc: Encoding) -> Vec<u8>` 同样在判断 `\` 与引号前先跳过 `client_enc.mb_len`，确保 GBK 尾字节 `0x5c` 永不被当作反斜杠转义。
3. **旁路 `TokenArena` + 惰性 `1300` 错误 + 报错丢弃全部词法 Warning**：
   - `Tok` 附带 `val_idx: u32`（`u32::MAX` 表示零拷贝原始切片快速路径）。旁路表存储：
     ```rust
     pub(crate) enum TokenValue {
         Str(String),
         RawBytes(Vec<u8>),
         /// Strict-mode 1300 error attached to a `t.invalid` token; raised only if LR parsing
         /// actually shifts/inspects this token (matching Go lazy `Lexer.Lex()`).
         InvalidError(Diagnostic),
     }
     ```
   - 词法转换规则：
     - **`stringLit`（非 `ANSI_QUOTES`）** → `convert2_connection`：
       1. `client_enc == UTF8` 且 `conn_enc == UTF8`：若去引号后无需转义且原始字节为合法 UTF-8，直接保持 `val_idx = u32::MAX`（**零额外堆分配热路径**）；若含非 UTF-8 字节则存入 `TokenValue::RawBytes`。
       2. `client_enc` 为 `Latin1` / `Bin`：若 `client_enc.tp() != conn_enc.tp()` 按 `conn_enc.transform(&unquoted, OpReplaceNoErr)` 处理；合法 UTF-8 存 `Str`，否则存 `RawBytes`。
       3. `client_enc` 为 `GBK` / `ASCII`：调用 `client_enc.transform(&unquoted, OpDecodeReplace)`；若返回 `Err(e)`（`1300`）：
          - 若 `sql_mode.has_strict_mode() && client_enc.tp() == conn_enc.tp()`：**不立即中止 tokenize**，而是发出 `t.invalid` token 并在旁路表挂载 `TokenValue::InvalidError(Diagnostic { code: 1300, ... })`。`Driver::parse` 若在**更早的 token** 遇到语法错（如 `SELECT FROM '\x80a'`）则报 `1064`；若推进到该 `t.invalid` token（如 ``SELECT 1 AS `\x80a`, HEX('\x80b')``）则返回 `Err(ParseError::Semantic(Diagnostic(1300)))`。
          - 否则记入 `lex_warnings` 并用 `?` 替换结果继续；若 `client_enc.tp() != conn_enc.tp()`，追加 `conn_enc.transform(..., OpReplaceNoErr)`（无错无警告）。
     - **`identifier` / `quotedIdentifier` / `ANSI_QUOTES` 双引号** → `convert2_system`：
       - `UTF8` / `GBK` / `ASCII` 均运行 `client_enc.transform(&unquoted, OpDecodeReplace)`；出错时仅记 `lex_warnings`（`1300` warning，永不报错），结果存 `TokenValue::Str`。
       - `Latin1` / `Bin`：保留原始字节（若含非法 UTF-8 存 `TokenValue::RawBytes`；`tok_text` 在消费为 schema `CIStr` 时自动调用 `go_utf8_replace_per_byte`，而 `FieldAsName` 额外把原始字节写入 `SelectField.as_name_raw`）。
     - **`@var` / `@@var`**：引号体用 `skip_rune` 扫描，不做 `convert2_system` / `convert2_connection`。
   - **解析错误时丢弃全部词法 warning（对齐 Go `pkg/session/session.go:1583-1607`）**：
     - `Driver::parse` 返回 `Result<ParseOutput, ParseError>`：仅当 `Ok(ParseOutput)`（整个 SQL 解析成功）时将 `lex_warnings` 合并进 `ParseOutput.warnings`；**只要返回 `Err(...)`（无论 `1064` 还是 `t.invalid` 触发的 strict `1300`），全部词法 warning 一律丢弃**（无需按 `tok_index` 保留部分 warning），与 Go 实测 `#17b`（`SHOW WARNINGS` 仅含 `(Error, 1300, '8062')`，无 `'8061'`）100% 一致。
4. **彻底移除 `SrcText::src_str`，全量审计并迁移 `actions_rt.rs` 与 `grammar/tidb_typed.y`**：
   - `SrcText` 移除易引发非 UTF-8 切片 panic 的 `src_str(&self, span: Span) -> &str`，统一提供 `src_bytes(&self, span: Span) -> &[u8]`、`token_value(&self, t: &Tok) -> Option<&TokenValue>` 与 `client_encoding(&self) -> Encoding`：
     - **`tok_text($lexer, t)`（`crates/parser/src/actions_rt.rs:87-89`）**：当 `t.val_idx != u32::MAX` 时**优先读取 `TokenArena`**（`TokenValue::Str(s)` 直接克隆返回；`TokenValue::RawBytes(b)` 经 `go_utf8_replace_per_byte(b)` 返回合法 UTF-8 `String`），确保全语法数百处 `Identifier` / `StringName` / `ShowStmt` 动作拿到已完成 `convert2_system`/`convert2_connection` 解码的字符串（不再重新对原始 GBK 字节去引号）。
     - **`SelectStmtFromTable`（`tidb_typed.y:3134-3135`）**：带 `FROM` 的查询（如 `SELECT HEX('\xff\xfe') FROM t`、GBK `SELECT HEX('\xd6\xd0\xce\xc4') FROM t`）必须在**原始 `$lexer.src_bytes(Span::new(last.offset, from_start))`** 上倒序裁剪 ASCII 空白（`trim_ascii_end()`），直接构造 `Span::new(last.offset, last.offset + trimmed.len())`——严禁转为 `&str` 或 `from_utf8_lossy`（否则崩溃或破坏字节偏移）。
     - **多 token `$span` 数字解析点（`tidb_typed.y:1410, 1420, 3615, 5215-5217, 5333`）**：`LengthNum`、`Int64Num`、`FOR UPDATE ... WAIT NUM`、`KillStmt`（如 `KILL /* \xff */ 123`）、`SignedNum`（如 `- /* \xff */ 1`）全部改用基于 `src_bytes` 的字节解析辅助函数（跳过块/行注释或直接读已归约的数值 token），避免注释中的非 UTF-8 字节触发 `&str` 切片 panic。
     - **`at_ident_text`（`tidb_typed.y:1447, 1520, 3857, 3875, 3922, 3943, 5782`）**：改为基于 `src_bytes` + `unquote_ident_bytes` / `unquote_string_bytes`（保护 `@'\xff\xfe'` 与 GBK `@\`\x81\x60\`` 不崩溃）。
     - **全部 `stringLit` → `Datum` 产生式迁移至 `tok_string_datum`**：
       - 主字面量、introducer 与相邻拼接：`tidb_typed.y:2425, 2473, 2478-2484`（使用 `tok_string_datum($lexer, &$1)` 与 `Datum::concat_str_datum`，保持第一段的 `projection_offset` 不变）。
       - `OptGConcatSeparator`（`tidb_typed.y:2835`，如 `GROUP_CONCAT(x SEPARATOR '\xff')`）、JSON `->`/`->>`（`2640, 2642`，如 GBK `j->'$.中文'`）、`DATE`/`TIME`/`TIMESTAMP` 字面量（`2732-2734`）全部迁移至 `tok_string_datum`（使 `GROUP_CONCAT` 保留 `Datum::RawBytes([0xff])`、GBK JSON 路径先完成 `convert2_connection`）。
     - **`FieldAsName`（`tidb_typed.y:1623-1628`）同时覆盖反引号别名与字符串别名**：
       - 不仅 `stringLit` 分支（`1626-1627`，`SELECT 1 AS 'a\xffb'`），**`Identifier` 分支（`1624-1625`，`latin1`/`binary` 下 ``SELECT 1 AS `a\xe9\x80b` ``）也必须保留原始字节**：`FieldAsName` 改为返回 `(String, Option<Vec<u8>>)`（其中 `identifier` 终结符通过 `tok_ident_with_raw($lexer, &$1)` 返回 `(go_utf8_replace_per_byte(b), Some(b.to_vec()))`；关键字分支始终返回 `(s, None)`），填充 `SelectField.as_name`（合法 UTF-8 `CIStr`）与 `SelectField.as_name_raw`（`Option<Vec<u8>>`），同时不影响其余数百处 `Identifier -> String` 产生式。
     - **`SelectField.text` 保持 `Option<Span>`（零热路径堆分配 + 零偏移漂移）**：下游 `SelectFieldW::of_ast`（`logical_plan_builder.rs:312-321`）与 `Lowerer::field`（`crates/sql/src/ir.rs:613-618`）一律在**原始 `raw_sql: &[u8]`** 上按 `Span` 切片，再用**解析期/prepare 期 `client_enc`** 调 `transform(slice, OpDecodeReplace)` 惰性解码（对 `latin1`/`binary` 非法字节保留至 `raw_col_name`），绝不对解码后的 UTF-8 `String` 切片。
     - **`digester.rs`**：新增 `normalize_bytes(sql: &[u8], redact: &RedactMode)`（按 UTF-8 词法在原始字节上归一化，对齐 Go `pkg/parser/digester.go`；`normalize(&str, ...)` 委托之）。

#### 3.1.3 `ast::Datum::RawBytes`、计划缓存原始字节键与完整下游消费链

1. `crates/parser/src/ast.rs`：
   - `Datum` 新增 `RawBytes(Vec<u8>)`；`ValueExpr::new` 对 `Datum::Str(_) | Datum::RawBytes(_)` 均保留 `(charset, collate)`（不强转 `binary`）。
   - 提供 `Datum::as_str_bytes(&self) -> Option<&[u8]>`、`Datum::into_str_bytes(self) -> Option<Vec<u8>>`、`Datum::concat_str_datum(self, rhs: Datum) -> Datum`。
2. 下游穷举适配与计划缓存防碰撞：
   - `crates/expression/src/helper.rs:135`：`AstDatum::Str(s) | AstDatum::RawBytes(b)` → 构造 `tidb_types::Datum` 字节串，保留 `ValueExpr.charset`/`collate`。
   - `crates/planner/src/core/expression_rewriter.rs:717`：`GoValue::String(b.clone())`。
   - `crates/planner/src/core/point_get_plan.rs:1584`：`d.set_string(b.clone(), v.collate)`。
   - `crates/planner/src/core/logical_plan_builder.rs:149, 1439-1450`：对 `Datum::RawBytes(b)`，**先应用 `projection_offset` 切片（`b.get(..proj_offset as usize)`，保证相邻拼接 `SELECT '\xff' 'a'` 仅保留第一段字面量的原始字节作为列头）**，再执行逐字符字节推进的 `RangeGraph` 前导裁剪（非法 UTF-8 字节解码为 `U+FFFD ∈ RangeGraph`，故裁剪在 `\xff` 处立即停止、不破坏原字节），写入 `FieldName.raw_col_name = Some(trimmed)`。
   - **`NodeW` / `PlanBuilder` / `PlanCacheStmt` / `PlanCacheKey` 原始字节化与防碰撞（`crates/planner/src/core/resolve.rs:52, 97-105`, `planbuilder.rs`, `plan_cache_utils.rs:289, 479, 519, 570, 615, 950-981, 1132-1150`, `plan_cache.rs:175, 413`）**：
     - `NodeW` 与 `PlanBuilder` 携带 `(raw_sql: &'a [u8], client_enc: Encoding)` 替代原 `&'a str`，确保 `generate_plan_cache_stmt_with_ast`、schema 变更触发的 `plan_cache_preprocess`（`plan_cache.rs:175`）及 `EXECUTE` cache-miss 重建（`plan_cache.rs:413`）全程用**原始字节 + prepare 期 `Encoding`** 切片 `SelectField.text: Option<Span>`，杜绝 GBK/`latin1` `Span` 字节偏移越界/panic 及 `PREPARE` 与 `EXECUTE` 之间执行 `SET NAMES` 后的列头错位（对齐 Go `pkg/parser/ast/base.go:45-65`）。
     - `PlanCacheStmt` 新增 `stmt_raw_bytes: Arc<[u8]>` 与 prepare 期三元字符集 `(parse_charset_client: &'static str, parse_charset_connection: &'static str, parse_collation_connection: &'static str)`（与既有 `parse_sql_mode` `#509` 并列）；`stmt_text: String` 仅保留作人类可读日志/诊断文本。
     - `PlanCacheKey`（`A3` 实例级计划缓存，跨会话共享且默认开启，`R16` 长度前缀编码）：
       - 主语句键字段由 `stmt_text: Arc<str>` 改为 **`stmt_raw_bytes: Arc<[u8]>`**（计算 `text_hash` 直接哈希原始字节，彻底避免 `utf8mb4` 下 `SELECT HEX('\xff\xfe'), a FROM t WHERE id = ?` 与 `SELECT HEX('??'), a FROM t WHERE id = ?` 因 `OpDecodeReplace` 同变 `'??'`，或 `latin1` 下 `'\xff'` 与 `'\xfe'` 同变 `'\u{FFFD}'` 而发生跨会话碰撞返回错误结果行）。
       - 同时在 `env` 缓冲区按 `R16` 长度前缀追加 prepare 期 `(parse_charset_client, parse_charset_connection, parse_collation_connection)`（与 `parse_sql_mode` `#509` 相同原则，防止 Session 1 `gbk/utf8mb4` 与 Session 2 `utf8mb4/utf8mb4` 用相同原始字节 `SELECT HEX('\xd6\xd0\xce\xc4'), a FROM t WHERE id = ?` 发生缓存碰撞返回错行）。
       - 注：Go `prepared.go:131` + `plan_cache_utils.go:312` 对 `\xff\xfe` vs `??` 存在同源缓存碰撞；在 `PlanCacheKey` 纳入原始字节与 prepare 期字符集属于 `CONSTITUTION.md` Art. 1.2 / `CLAUDE.md` Rule 6 允许的防错行安全键隔离（与 `#509` 纳入 `parse_sql_mode` 一致）。
   - `crates/sql/src/ir.rs:362, 380, 782, 791, 962`：新增 `parse_one_with_bytes` 与 `ir::Literal::RawBytes(Vec<u8>)`。
   - `crates/parser/src/restore.rs:97, 656`：按合法转义或十六进制形式恢复 `Datum::RawBytes`。
3. **非 UTF-8 原始列头全链路透传（不侵入 `CIStr`，兼顾内存核算与 256 字节截断）**：
   - `FieldName`（`crates/types/src/field_name.rs:14, 58-65`）：新增 `pub raw_col_name: Option<Vec<u8>>`（默认 `None`），并在 `FieldName::memory_usage` / `plan_cache_heap_size` 中计入 `raw_col_name` 的堆字节开销。
   - → `col_names2_result_fields`（`crates/executor/src/adapter.rs:267`）
   - → `ResultField`（`crates/executor/src/glue.rs:191`）：`pub raw_col_name: Option<Vec<u8>>`
   - → `convert_column_info`（`crates/server/src/convert.rs:16`）
   - → `column::Info`（`crates/server/src/column.rs:32, 72-86`）：新增 `pub raw_name: Option<Vec<u8>>`；`dump_inner` 取 `name_dump = self.raw_name.as_deref().unwrap_or(self.name.as_bytes())`，**先按 `MAX_COLUMN_NAME_SIZE`（256 字节）截断**，再经 `ResultEncoder::encode_meta(name_dump)` 写出（`utf8mb4`/`binary`/`latin1`/`NULL` 下为 no-op 原字节直出，`gbk`/`ascii` 下走 `OpEncodeReplace`，逐字节对齐 Go `pkg/server/internal/column/column.go:63-75`）。

### 3.2 `crates/executor`、`crates/session`、`crates/server` 与 `crates/poc` 线协议打通

1. **`crates/executor/src/prepared.rs`（`PrepareExec`）与 `crates/session/src/session.rs`**：
   - `PrepareExec` 的 `sql_text` 改为 `sql_bytes: Vec<u8>`，构造入口 `new_prepare_exec_bytes(sql: Vec<u8>, need_reset: bool)`。
   - `PrepareExec::next`（`prepared.rs:81-133`）**真正尊重 `self.need_reset`**：
     - `need_reset == true`（二进制 `COM_STMT_PREPARE`）：从 `SessionVars` 取 `character_set_client` / `character_set_connection` / `collation_connection` 调 `tidb_parser::parse_bytes(&self.sql_bytes, &opts)`。
     - `need_reset == false`（文本 `PREPARE stmt FROM '...'`）：使用默认 UTF-8 `charset_client`（仅同步 `charset_connection`/`collation_connection`），对齐 Go `pkg/executor/prepared.go:97-105`。
   - **同时移除 `prepared.rs:93-100` 的 `blocked("D02.1", "syntax error text")` 与 `prepared.rs:102-105` 的 `blocked("D02.1", "parser warnings")`**：
     - 解析报错时调用字节级 `syntax_error_bytes(&self.sql_bytes, e)`，完整保留 `Diagnostic.code`（`1300` / `1115` / `1273` 及 `ClassParser` 优化器 hint 码，匹配 `crates/planner/src/hint/hint_processor.rs:43-61`）并在 `1064` 中保留原始 `near "..."` 字节（不再返回 `1105 not implemented yet (D02.1: syntax error text)`）。
     - 解析成功时对齐 Go `pkg/executor/prepared.go:108` 与实测 `#17d`：`PrepareExec` 丢弃词法 warning（不报 `blocked`，`SHOW WARNINGS` 无额外 warning）；`reset_context_of_stmt` 传入经 `stmt_text_decoded` 解码的 UTF-8 `stmt_text`，而 `generate_plan_cache_stmt_with_ast` 同时传入 `stmt_raw_bytes: Arc<[u8]>` + prepare 期三元字符集 + `stmt_text`。
     - 同步核查 `COM_QUERY` 侧的 `syntax_error` 与 `syntax_warn`，确保两者同样保留 `Diagnostic.code`（`1300` / `1115` / `1273` / hint 警告码），不把所有解析诊断统一改写为 `1064`。
     - 按 `CLAUDE.md` Rule 3，在 Slice 2 同步运行 `scripts/check_stub_ratchet.py --write`（`scripts/stub_ratchet.tsv` `executor` 90 → 88）及配套更新 `dulao5/tidb-rs-tracker` 的 `data/stubs.tsv`（`parts.py scan --write`）。
   - `Session::prepare_stmt_bytes(&mut self, sql: &[u8])`（`crates/session/src/session.rs:2547-2553`）：表预热（`load_stmt_tables`）与 `PrepareExec` 均直接使用 `parse_bytes(sql, &parse_opts)`（携带完整 `GetParseParams()`），不再传 `&str`；`crates/executor/src/compiler.rs:418` 同步传入 `(raw_sql: &[u8], client_enc)`。
2. **`crates/server/src/parse.rs` & `crates/server/src/conn.rs`（握手、`COM_CHANGE_USER`、`ClientConn::dispatch`）**：
   - **`Response41.db_name`（`crates/server/src/parse.rs:198`）与 `ClientConn.dbname`（`crates/server/src/conn.rs:124, 1000, 2073, 3094, 3197, 3221`）**：由 `String`（此前用 `from_utf8_lossy` 提前损毁握手和 `COM_CHANGE_USER` 中的 GBK 库名）改为 **`Vec<u8>`**，覆盖握手默认库、`COM_INIT_DB`、`COM_CHANGE_USER` 与 `COM_RESET_CONNECTION`，原字节直通 `use_db(db: &[u8])`；仅在纯文本展示边界（`ShowProcessList`，`crates/server/src/server.rs:1753`）按需解码为合法 UTF-8。
   - 保留 `ComQuery | ComStmtPrepare` 裁剪至多 1 个尾部 `0x00`（`conn.rs:1920-1922`）。
   - **完全移除** `conn.rs:1924-1939` 对 `ComInitDB | ComQuery | ComFieldList | ComStmtPrepare` 的 `init_input_encoder()` + `decode_input_strict_cow` + `std::str::from_utf8` 前置整包解码。
   - `ComQuery`：`handle_query(payload: &[u8])` 直接调 `ctx.parse_bytes(payload)`；事务重试保存原始 `Vec<u8>`。
   - `ComStmtPrepare`：`handle_stmt_prepare(payload: &[u8])` 直接调 `ctx.prepare_bytes(payload)`。
   - `ComInitDB`：`use_db(db: &[u8])`（同时服务握手默认库与 `COM_CHANGE_USER`）拼装 `[b"use `", db, b"`"].concat()` 后调 `ctx.parse_bytes(&buf)`；`ProcessInfo` 使用经 `character_set_client` 解码的 UTF-8 `"use <decoded>"`。
   - `ComFieldList`：`handle_field_list(payload: &[u8])` 在 `&[u8]` 上按 `b'\0'` 切分，**不做 `character_set_client` 解码、不产生 `1300`**；对 `parts[0]` 调用 `tidb_parser::go_utf8_replace_per_byte` 转为合法 UTF-8 后查表 `ctx.field_list(&table)`——对齐 Go `pkg/session/session.go:440-469`（`latin1` 建的 `` `t\xe9\x80` `` 落盘为 `t\uFFFD\uFFFD`，新连接发原始 `COM_FIELD_LIST(b"t\xe9\x80\0")` 可准确命中而非误报 `1146`）。
   - `ComStmtExecute`：保持不变——经 `conn_stmt.rs:154` 与 `router/newstack.rs:860` 刷新 `init_input_encoder()` 并仅用于二进制参数解码（`params.rs`）。
   - `crates/server/src/util.rs`：删除不再使用的 `decode_input_strict_cow` / `decode_input_strict`。
   - `GetLastStmtInConn::format`（`conn.rs:3725-3756`）与 `conn_stmt.rs:856`：对 `last_packet`（含 `ComQuery`/`ComInitDB`/`ComFieldList`）直接走 `tidb_parser::normalize_bytes`，不再先经过 `InputDecoder`。
3. **全部 `QueryCtx` 实现与 `poc-session` 最小正确性补齐（遵守 Rule 13 PoC 冻结）**：
   - 统一更新 `QueryCtx`（`crates/server/src/driver.rs`）及全部实现：`driver_tidb.rs`、`crates/poc/session/src/server_driver.rs`、`crates/server-bin/src/server_engine.rs`（`TxnTestCtx`）、`crates/server/tests/*.rs`（含 `cmdloop_part2c.rs:691-748` `MockCtx`）、`crates/poc/session/tests/privilege_auth.rs`。
   - `QueryStmt` 同时持有 `orig_bytes: Vec<u8>`（供 `SelectField` `Span` 切片、`OriginalText()` 与重试）与 `text: String`（经 `stmt_text_decoded` 生成，供 `OriginalSQL` / `ProcessInfo` / `GENERAL_LOG`）。
   - **`poc-session` 正确性修复**（均属 Rule 13 允许的 bug/routing 修复，不触碰冻结的 `tidb-mysql-protocol`）：
     1. `crates/poc/session/src/lib.rs:2528, 2554, 2915` 与 `router/mod.rs:997`：解析错误分类补充 `1300`（`matches!(e.code, 1064 | 1115 | 1273 | 1300)`）。
     2. `crates/poc/session/src/lib.rs:841-843, 2216-2230`：`prototype_charset` 允许 `"gbk"`（或将 `SET NAMES`/`SET CHARACTER SET` 路由至新栈 `tidb-session`），消除实机 `SET NAMES gbk` 报 `1235` 的阻断。
     3. `crates/poc/session/src/router/mod.rs:1197, 1601-1660`：`Router::prepare` 接收 `&[u8]` 透传至 `Session::prepare_stmt_bytes`；未移植函数（如 `HEX(...)`）的 PoC 回退路径调用 `ir::parse_one_with_bytes(raw_bytes, &parse_opts)` 并消费 `ir::Literal::RawBytes`，不再用解码后的 `&str` 重新解析；列头需透传非 UTF-8 字节时通过 `poc-session` 侧旁路 `Vec<Option<Vec<u8>>>` 转入 `tidb_server::column::Info.raw_name`，不修改冻结的 `tidb_mysql_protocol::ColumnDef`。
4. **文档与既有测试清理**：
   - 移除 `docs/compatibility.md:80` 中 `#582` 整包解码临时差异说明。
   - 更新 `crates/server/tests/cmdloop_part2c.rs:1338-1367` 与 `1757-1862`（`strict_text_decode_rejects_invalid_utf8_and_invalid_gbk_without_lossy_replacement`）：改为验证原始字节直通 parser、按 token 转换、`utf8mb4` 原始字节放行与 `gbk` strict/non-strict `1300` 行为。

---

## 4. 已对齐设计点、轻微边界与无 Art. 9 未决项

本规格无需要负责人决策的 `CONSTITUTION.md` Art. 9 未决项；所有关键边界均已对齐 Go TiDB v8.5.8：

1. **`latin1` / `binary` 客户端下的非 UTF-8 schema 标识符（与 Go 完全对齐，无需 Art. 9 决策）**：
   - 经 Go v8.5.8 实测（§2.4 `#28c`），Go 自身也不在持久化元数据中保留非 UTF-8 原始字节：`DBInfo`/`TableInfo`/`ColumnInfo` 经 `encoding/json` 落盘，且 `CIStr.L = strings.ToLower(O)` 经 Go `utf8.DecodeRuneInString` 将**每个非法或截断字节转为 1 个 `U+FFFD`**。
   - Rust 使用 `tidb_parser::go_utf8_replace_per_byte` 统一处理 `latin1`/`binary` 标识符入 `CIStr` 及 `COM_FIELD_LIST` 表名查找：既完全遵守已确认的 `specs/D02.3-parser-model-types/spec.md` §3.2（`N13` 合法 UTF-8 `CIStr`），又与 Go 落库值（`\xe9\x80` → 2 个 `U+FFFD`）、跨连接查找（`latin1` 原始字节与 `utf8mb4` `U+FFFD` 均可命中，不与 `d?` 碰撞）逐字节一致；同时未落盘的列别名（`SELECT 1 AS 'a\xffb'` 与 ``SELECT 1 AS `a\xe9\x80b` ``）通过 `SelectField.as_name_raw` → `FieldName.raw_col_name` → `column::Info.raw_name` 保留原始线协议字节（`#28b`）。
2. **`COM_INIT_DB` 的 `ProcessInfo` 展示与 `N13` 合法 UTF-8 `CIStr` 的可见边界（轻微元数据/报错回显差异）**：
   - Go `pkg/server/conn.go:1396` 直接把原始 `"use " + dataStr` 写入 `ProcessInfo`；Rust 写入经 `character_set_client` 解码后的合法 UTF-8 `"use <decoded>"`，保证 `INFORMATION_SCHEMA.PROCESSLIST` 文本合法 UTF-8。
   - 因 `N13`（`specs/D02.3-parser-model-types/spec.md` §3.2）要求所有 `CIStr` 与 `SessionVars.current_db` 为合法 UTF-8（经 `go_utf8_replace_per_byte` 替换非法字节为逐字节 `U+FFFD`），在 `latin1` / `binary` 客户端传入非 UTF-8 标识符时存在以下已确认的轻微边界（已记入 `docs/compatibility.md`）：
     1. `COM_FIELD_LIST(b"t\xe9\x80")`：Go 中 `org_table`/`name`/`org_name` 均为落盘的 `U+FFFD`，仅 `schema`/`table` 回显未落盘的请求 `CIStr.O`；Rust 统一使用 `U+FFFD`（表查找与列定义均命中同一表）。
     2. `COM_INIT_DB(b"d\xe9\x80")` 后执行 `SELECT DATABASE()`：Go 返回会话未落盘的原始字节 `d\xe9\x80`，Rust 返回合法 UTF-8 `d\uFFFD\uFFFD`。
     3. `1049`（`Unknown database`）与 `1146`（`Table doesn't exist`）报错消息：Go 回显请求的原始字节，Rust 回显经 `go_utf8_replace_per_byte` 替换后的 `U+FFFD`。
     4. 无别名显式列引用（``SELECT `c\xe9\x80` FROM `t\xe9\x80` ``）：Go 使用 AST 原始 `ColumnName.O` 写出 `63E980`，Rust 使用持久化 schema `CIStr` 写出 `63EFBFBDEFBFBD`（而 `SELECT *` 双方一致为 `63EFBFBDEFBFBD`，带别名 ``SELECT `c\xe9\x80` AS `c\xe9\x80` `` 双方一致为 `63E980`）。
3. **`crates/mysql-protocol` 不改动（Rule 13）**：旧 PoC 协议层已由 `tidb-server` 取代且冻结，不在 `#582` 改动范围。
4. **写路径 `INSERT` 验证边界**：`tidb-rs` 当前为只读节点（新栈未移植 `INSERT` 执行器），故 `INSERT BLOB` / `VARCHAR(utf8mb4)` `1366` 校验在 `tidb-parser` + `tidb-expression` + `tidb-types` 单测层验证；全部只读 `SELECT` / `HEX()` / `COM_QUERY` / `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_INIT_DB` / `COM_FIELD_LIST` / `SET NAMES` 在实机集群上与 Go v8.5.8 逐字节对比验证。
5. **Go `PrepareDedupCacheKey` 说明**：`Session::prepare_stmt`（`crates/session/src/session.rs:2598`）当前尚未实装 prepare 去重缓存（`let _ = dedup_key;`），因此 `#582` 不涉及与 Go `pkg/session/session.go:2520, 2578-2581` 的分歧；后续实装去重缓存时如拟修复 Go 漏掉 `CharsetClient` 的行为，按 `CLAUDE.md` Rule 6 走 `upstream-pitfall` 裁定流程。

---

## 5. 分阶段实现与验收计划

### Slice 1：`tidb-parser` 原始字节词法、`Datum::RawBytes` 与规划器 / 计划缓存原始字节适配
- `crates/parser`：`ParseOptions` 扩展与字符集归一化、`go_utf8_replace_per_byte`、`Lexer` `&[u8]`（含 `skip_rune`、`comment`/`ident`/`prev_dot`/`num`/`at` 全字节化）、`TokenArena` 旁路表 + 惰性 `t.invalid` `1300` 错误 + 报错丢弃全部词法 warning、按 token `convert2_connection` / `convert2_system`、移除 `SrcText::src_str` 并迁移 `tok_text` / `SelectStmtFromTable`（`3134`）/ 多 token `$span` 数字（`1410, 1420, 3615, 5215-5217, 5333`）/ `OptGConcatSeparator`（`2835`）/ JSON `->`/`->>`（`2640, 2642`）/ `DATE`/`TIME`/`TIMESTAMP`（`2732-2734`）/ `FieldAsName`（`1624-1627` 含反引号别名）、`ast::Datum::RawBytes`、`SelectField.as_name_raw`、`parse_bytes`、`format_parse_error_parts_bytes`（返回 `(u16, Vec<u8>)`）、`digester::normalize_bytes`、`restore.rs`。
- 下游适配：`tidb-types`（`FieldName.raw_col_name` + `FieldName::memory_usage` 核算）、`tidb-expression`、`tidb-planner`（`NodeW` / `PlanBuilder` `(raw_sql, client_enc)`、`SelectFieldW::of_ast` 原始字节切片、`Datum::RawBytes` 先 `projection_offset` 再 `RangeGraph` 裁剪、`PlanCacheStmt.stmt_raw_bytes` + prepare 期三元字符集、`PlanCacheKey` 哈希原始字节 + 三元字符集防碰撞）、`tidb-sql`（`parse_one_with_bytes` + `Literal::RawBytes`）。
- 单测：覆盖 §2.4 全部词法/解析用例，特别包含：
  - `go_utf8_replace_per_byte` 截断序列测试（`\xe9\x80` → 2 个 `U+FFFD`，`\xf0\x90\x80` → 3 个 `U+FFFD`，合法 UTF-8 原样返回）；
  - M1 报错丢弃全部词法 warning（``SELECT 1 AS `\x80a`, HEX('\x80b')`` strict vs non-strict，以及 `SELECT FROM '\x80a'` 报 `1064` 而非 `1300`）；
  - `SELECT HEX('\xff\xfe') FROM t`、`SELECT HEX('\xd6\xd0\xce\xc4') FROM t`、`KILL /* \xff */ 123`、`GROUP_CONCAT(x SEPARATOR '\xff')`、`SELECT '\xff' 'a'` 相邻拼接列头、``SELECT 1 AS `a\xe9\x80b` `` 反引号别名；
  - `InstancePlanCache` `PlanCacheKey` 防碰撞测试（`SELECT HEX('\xff\xfe'), a FROM t WHERE id = ?` vs `SELECT HEX('??'), a FROM t WHERE id = ?`；以及跨会话 `gbk/utf8mb4` vs `utf8mb4/utf8mb4` 相同原始字节）；
  - `PREPARE` 与 `EXECUTE` 之间执行 `SET NAMES` 后列头仍使用 prepare 期 `client_enc`；
  - 纯 UTF-8 热路径无回归。

### Slice 2：`tidb-executor` / `tidb-session` / `tidb-server` / `poc-session` 线协议直通与实机 Go-vs-Rust 对比
- `crates/executor/src/prepared.rs`：`PrepareExec` 切至 `sql_bytes: Vec<u8>`、尊重 `need_reset`、同时移除 `blocked("D02.1", "syntax error text")` 与 `blocked("D02.1", "parser warnings")`、保留 `Diagnostic.code`（`1300`/`1115`/`1273`/hint 码）、更新 `scripts/stub_ratchet.tsv`（`scripts/check_stub_ratchet.py --write`）并配套更新 `dulao5/tidb-rs-tracker` `data/stubs.tsv`；`adapter.rs`/`glue.rs` 透传 `raw_col_name`。
- `crates/session/src/session.rs`：`Session::prepare_stmt_bytes` 预热与执行全链路 `&[u8]` + `GetParseParams()`。
- `crates/server`：`Response41.db_name` 与 `ClientConn.dbname` 改 `Vec<u8>`（握手 / `COM_INIT_DB` / `COM_CHANGE_USER` / `COM_RESET_CONNECTION`）；移除 `ClientConn::dispatch` 整包 `InputDecoder` / `from_utf8`，删除 `decode_input_strict_cow`；`COM_QUERY`/`COM_STMT_PREPARE`/`COM_INIT_DB`/`COM_FIELD_LIST`（`go_utf8_replace_per_byte` 查表）原字节直通；`convert.rs`/`column.rs` 透传 `raw_name` 且在 `EncodeMeta` 前按 256 字节截断；`GetLastStmtInConn` 切 `normalize_bytes`。
- `crates/poc/session` & `crates/server-bin`：补齐 `1300` 解析错误分类、`SET NAMES gbk` 路由/支持、`Router::prepare(&[u8])`、`parse_one_with_bytes` 回退与 `TxnTestCtx` 适配；更新 `cmdloop_part2c.rs`（`1338-1367` 与 `1757-1862`）并移除 `docs/compatibility.md:80`。
- **实机 Go v8.5.8 vs `tidb-rs` 逐字节对比验收**（独立 `tiup playground v8.5.8 --kv.binpath "$(tools/tikv-patched.sh)"` + 原始 MySQL 协议探针）：
  - 逐项核对 §2.4 全部只读场景（#1–#4, #8–#31，含 `#1b`/`#11b`/`#13b` `character_set_results` 对照、M1 `#17b`/`#17c`/`#17d`、M2 `#28b`/`#28c` `SET NAMES latin1` + `\xe9\x80` 建库建表后跨连接 `COM_INIT_DB`/`COM_FIELD_LIST`/`SELECT` 及 `utf8mb4` `d\uFFFD\uFFFD` vs `d\uFFFD`、带 `FROM t` 的 `SELECT HEX('\xff\xfe') FROM t`、以及 `COM_STMT_PREPARE` + `EXECUTE` 计划缓存防碰撞用例），在 PR 中贴出 Go vs Rust 实测对照表。
- 门禁：`cargo fmt $(tools/first-party.sh) -- --check`、`cargo clippy $(tools/first-party.sh) --all-targets -- -D warnings`、`python3 scripts/check_layers.py`、`python3 scripts/check_stub_ratchet.py`、受影响 crate 全量单测及 CI 全绿。
