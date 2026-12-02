# `tidb-rs#582` 规格：`COM_QUERY` 等原始字节直通词法分析器与按 Token `character_set_client` 转换

- **状态**：待评审（2026-12-02）
- **追踪 Issue**：`dulao5/tidb-rs#582`（`#612` Q6 TiProxy 影子读前置项；解除 `docs/compatibility.md:80` 临时差异）
- **Go 基线**：TiDB `v8.5.8`（`8b857efa20363d50a8fa2ea7dd9809a85a61b115`），并在本地 `tidb-server v8.5.8 --store=unistore` 上经原始 MySQL 线协议探针逐项实测确认
- **涉及 crate**：`tidb-parser`（rank 1）、`tidb-types`、`tidb-expression`、`tidb-planner`、`tidb-sql`、`tidb-executor`、`tidb-session`、`tidb-server`、`poc-session`、`poc-server`（零新增第三方依赖，零 `layers.toml` 变更）

---

## 1. 背景与目标

在 `D03.1` Part 2c（`#581`）落地时，由于 `tidb-parser` 仅接受 `&str`，`tidb-server` 在 `ClientConn::dispatch`（`crates/server/src/conn.rs:1926-1939`）对 `COM_INIT_DB` / `COM_QUERY` / `COM_FIELD_LIST` / `COM_STMT_PREPARE` 整包执行了 `InputDecoder::decode_input_strict_cow`（或 `std::str::from_utf8`）。这种整包前置解码与 Go TiDB v8.5.8 存在三类根本性差异：

1. **破坏 `utf8mb4` / `latin1` / `binary` 客户端中的原始非 UTF-8 字节字面量**：例如 `utf8mb4` 客户端发送 `SELECT HEX('\xff\xfe')`、`SELECT _binary '\xff\xfe'` 或 `INSERT INTO t(b) VALUES ('\xff\xfe')`，在 Go TiDB v8.5.8 中合法通过（`BLOB` 存入 `0xFFFE`，`VARCHAR(utf8mb4)` 在 strict 模式报 `1366`、非 strict 记 `1366` warning 并存 `??`），而当前 `tidb-server` 直接在协议入口以 `1105 invalid UTF-8 in SQL text` 拒绝。
2. **混淆字面量与标识符的 `1300` 报错语义**：Go 在词法层按 token 分别调用 `convert2Connection`（字符串字面量：仅 `strict && client.Tp() == connection.Tp()` 报 `1300` 错误，否则记 `1300` warning 并替换 `?`）与 `convert2System`（标识符及 `ANSI_QUOTES` 双引号标识符：**永远只记 `1300` warning，不报错误**）。整包前置解码把标识符中的非法字节也变成了硬错误，且无法区分 `client == connection` 与 `client != connection`。
3. **影响 TiProxy 影子读（`#612` Q6）与多字符集客户端兼容**：TiProxy 镜像原始 MySQL 包（含 `gbk` 尾字节 `0x5c`/`0x60`、`latin1`、`binary`、非 UTF-8 二进制字面量与 `COM_STMT_PREPARE`）到 `tidb-rs`，协议层必须与 Go TiDB 保持字节级一致。

**本规格目标**：
1. 扩展 `tidb-parser` 接受原始 `&[u8]` SQL 字节切片与 `(charset_client, charset_connection, collation_connection)`，复用 `crates/parser/src/gocharset/` 已有编码表，在词法扫描与 token 产出阶段逐字节对齐 Go `pkg/parser/lexer.go`（包含惰性 `1300` 错误触发顺序与零热路径额外分配）。
2. 在 `ast::Datum` 增加原始非 UTF-8 字节字面量表示（`Datum::RawBytes(Vec<u8>)`），确保非 UTF-8 字符串字面量无损穿过 AST → 表达式 / 规划器 / 执行器，并在 `SelectField` / `FieldName` / `ResultField` / `column::Info` 透传非 UTF-8 原始列头字节，同时保持 `SelectField.text: Option<Span>` 零热路径分配且免受字节偏移漂移破坏。
3. 移除 `tidb-server` 在 `COM_QUERY` / `COM_STMT_PREPARE` / `COM_INIT_DB` / `COM_FIELD_LIST` 上的整包 `InputDecoder` 与整包 UTF-8 校验，打通 `PrepareExec`（`crates/executor/src/prepared.rs`）与 `poc-session` 解析/路由路径，将 `InputDecoder` 严格收束到 `COM_STMT_EXECUTE` 二进制参数（对齐 Go `pkg/server/conn_stmt.go:183`），并同步移除 `docs/compatibility.md:80` 已知差异条目。

---

## 2. Go TiDB v8.5.8 权威行为与实测矩阵

### 2.1 Server 线协议分发（`pkg/server/`）

Go **从不**对 SQL 文本命令执行 `InputDecoder`；`InputDecoder` 仅用于 `COM_STMT_EXECUTE` 的二进制参数。

| 命令 | Go 源码位置 | Go v8.5.8 行为 |
|---|---|---|
| 通用入口 | `pkg/server/conn.go:1390` | `dataStr := string(hack.String(data))` 零拷贝转 Go `string`（Go `string` 允许任意非 UTF-8 字节），不做 UTF-8 校验或字符集解码。 |
| `COM_QUERY` | `pkg/server/conn.go:1409-1418, 1754, 1807-1860` | 裁去至多 1 个尾部 `0x00` 字节后传给 `handleQuery`；多语句在执行前**一次性整包调用 `cc.ctx.Parse(ctx, sql)`**，因此 `SET NAMES gbk; SELECT '<gbk>'` 的第二句仍使用执行 `SET NAMES` **之前**的 `character_set_client`。 |
| `COM_STMT_PREPARE` | `pkg/server/conn.go:1440-1446`, `conn_stmt.go:72-73`, `pkg/executor/prepared.go:97-115` | 裁去至多 1 个尾部 `0x00` 字节后直接送 `Prepare(sql)`，由 `NewPrepareExec`（`needReset = true`）携带 `vars.GetParseParams()` 解析，并将解析 warning 通过 `AppendWarning(util.SyntaxWarn(warn))` 写入 `StmtCtx`；文本 `PREPARE stmt FROM '...'` 的 `needReset = false`，内层 `ParseSQL` **不**再传 `GetParseParams()`（外层词法已把字面量转为 UTF-8）。 |
| `COM_INIT_DB` | `pkg/server/conn.go:1396, 1402-1408, 1494` | 拼装 `"use `" + raw_db + "`"`（不转义 `` ` ``，故含 `` ` `` 的库名直接触发 `1064`），经 `cc.ctx.Parse(ctx, ...)`（携带 `GetParseParams()`）解析，库名走 `convert2System`；握手默认库与 `COM_CHANGE_USER` 同样走 `useDB`。 |
| `COM_FIELD_LIST` | `pkg/server/conn.go:1419-1420, 2319-2321` | 按 `\x00` 切分，直接调用 `cc.ctx.FieldList(parts[0])`，不经过 `InputDecoder`、不做 `character_set_client` 解码、不经过 parser。 |
| `COM_STMT_EXECUTE` | `pkg/server/conn_stmt.go:183, 213`, `conn_stmt_params.go:30-144`, `internal/util/util.go:128-134` | **唯一**调用 `initInputEncoder()` 与 `InputDecoder.DecodeInput()` 的路径：字符串类参数运行 `OpDecode` 并在出错时静默回退原始 `src` 字节；`BLOB`/`TINYBLOB`/`MEDIUMBLOB`/`LONGBLOB` 跳过 `InputDecoder`。 |
| `getLastStmtInConn` | `pkg/server/conn.go:2752-2755` | 直接把 `cc.lastPacket` 原始字节传给 `parser.Normalize(..., redact)`（默认 UTF-8 词法）。 |

### 2.2 Session 解析参数与错误包装（`pkg/session/`, `pkg/sessionctx/`）

- `pkg/sessionctx/variable/session.go:2561-2572`：`GetParseParams()` 返回 `[CharsetConnection, CollationConnection, CharsetClient]`。
- `pkg/session/session.go:1387-1404, 1572-1608`：`Parse(ctx, sql)` 传入 `GetParseParams()...`；若解析报错则经 `util.SyntaxError(err)` 包装（**保留 `1300` `ErrInvalidCharacterString` 与 `1115` `ErrUnknownCharacterSet` 原始错误码，不改写为 `1064`**）；警告经 `util.SyntaxWarn(warn)` 写入 `StmtCtx`。

### 2.3 Lexer 扫描与按 Token 字符集转换（`pkg/parser/`）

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
     - 若返回错误：先 `AppendError(err)`；若 `sqlMode.HasStrictMode() && client.Tp() == connection.Tp()`，返回 `invalid` token（在 parser **按需拉取到该 token 时**中止解析并报 `1300`，**早于该 token 的语法错误优先报 `1064`**，且此前 token 的 warning 保留）；否则调用 `lastErrorAsWarn()` 将 `1300` 降级为 SQL Warning 并以替换后的 UTF-8 继续。
   - **Step 3 — 跨字符集连接裁剪**：若 `client.Tp() != connection.Tp()`（`lexer.go:186`），执行 `connection.Transform(utf8Lit, OpReplaceNoErr)`，将目标连接字符集无法表示的字符静默替换为 `?`（**不产生 error 或 warning**）。
5. **标识符 `convert2System`**（`lexer.go:162-169, 256-260, 332-337`，应用于 `identifier`、`quotedIdentifier` 及 `ANSI_QUOTES` 翻转的 `"..."`）：
   - **即使 `client` 为 `utf8`/`utf8mb4` 也执行 `client.Transform(lit, OpDecodeReplace)`**（`latin1`/`binary` 仍为 no-op）。
   - 若返回错误：**始终调用 `AppendWarn(err)`**（记 `1300` warning，**即使在 strict mode 下也绝不报错**）。
6. **`@var` / `@@var`**（`lexer.go:326-328`）：直接保留扫描后的字节，不调用 `convert2System` 或 `convert2Connection`。
7. **字符集 Introducer**（`pkg/parser/parser.y:7612-7671`, `pkg/parser/charset/charset.go:135-144`）：
   - 允许的 introducer：`utf8`/`utf8mb3`、`utf8mb4`、`ascii`、`latin1`、`binary`、`N'...'`（等价 `_utf8`）；`_gbk`/`_gb18030` 报 `1115 Unsupported character introducer`。
   - `convert2Connection` 在 `Lexer.Lex()` 中**早于**语法归约执行，因此 `client = gbk` 时 `_binary '中文'` 先被转成 UTF-8 字节再标上 `binary` 字符集。
8. **`stmt.Text()`、`OriginalText()`、`SelectField.Text()` 与 `syntaxError`**（`ast/base.go:45-70`, `parser.y:6515, 12481, 12491`, `yy_parser.go:262-268`, `lexer.go:131-141`）：
   - `stmt.OriginalText()` 与 `1064` 语法错误 `near "..."` 切片直接取自原始 SQL 字节（`SQLError` 直接携带原始字节，不替换为 `?`）。
   - `stmt.Text()`（用于 `StmtCtx.OriginalSQL`、`ProcessInfo`、`GENERAL_LOG`）与 `SelectField.Text()`（表达式默认列名）均惰性调用 `client.Transform(raw, OpDecodeReplace)` 转为 UTF-8（忽略错误）；裸字符串字面量列（如 `SELECT '\xff\xfe'`）的列名来自字面量值本身（经 `strings.TrimLeftFunc` 裁剪前导非 `RangeGraph` 字符，因非法字节解码为 `U+FFFD` 属于 `u::So ⊂ RangeGraph`，故 `\xff` 不会被裁掉）。
   - `Normalize` / `NormalizeDigest`（`pkg/parser/digester.go`）在原始字节上默认按 `utf8mb4` 词法运行。

### 2.4 Go TiDB v8.5.8 本地实测真值表

以下全部用例均于 2026-12-02 在本机 `tidb-server v8.5.8 --store=unistore` 上经原始 MySQL 协议探针实测验证：

| # | 会话状态（`client` / `conn` / `sql_mode`） | 原始线 SQL（字节） | Go v8.5.8 实测结果（列头 / 数据 / 错误码） | Warnings |
|---|---|---|---|---|
| 1 | `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT HEX('\xff\xfe')` | 列头 `HEX('??')`，值 `FFFE` | 0 |
| 2 | `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT HEX(_binary '\xff\xfe')` | 列头 `HEX(_binary '??')`，值 `FFFE` | 0 |
| 3 | `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT '\xff\xfe'` | 列头 `\xff\xfe`，值 `\xff\xfe` | 0 |
| 4 | `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT _utf8mb4 '\xff\xfe'` | 列头 `\xff\xfe`，值 `\xff\xfe` | 0 |
| 5 | `utf8mb4` / `utf8mb4` / `STRICT` | `INSERT INTO t_blob VALUES (1, '\xff\xfe')` | `OK`（`HEX(b) = FFFE`） | 0 |
| 6 | `utf8mb4` / `utf8mb4` / `STRICT` | `INSERT INTO t_vc_utf8 VALUES (1, '\xff\xfe')` | `ERR 1366 Incorrect string value '\xFF' for column 's'` | — |
| 7 | `utf8mb4` / `utf8mb4` / `''` | `INSERT INTO t_vc_utf8 VALUES (2, '\xff\xfe')` | `OK`（`HEX(s) = 3F3F`） | 1 (`1366`) |
| 8 | `utf8mb4` / `utf8mb4` / `STRICT` | ``SELECT 1 AS `a\xffb` `` | 列头 `a?b`，值 `1` | 1 (`1300 Invalid utf8mb4 character string: 'FF'`) |
| 9 | `utf8mb4` / `utf8mb4` / `STRICT` | `SELECT HEX(_latin1 '\xe9')` / `SELECT HEX(_ascii '\x80')` | 列头 `HEX(_latin1 '?')` / `HEX(_ascii '?')`，值 `E9` / `80`（因 `utf8mb4` 客户端快速路径不做校验） | 0 |
| 10 | `gbk` / `gbk` / `STRICT` | `SELECT HEX('\xd6\xd0\xce\xc4')` | 列头 `HEX('\xd6\xd0\xce\xc4')`，值 `D6D0CEC4` | 0 |
| 11 | `gbk` / `gbk` / `STRICT` | `SELECT HEX('\x81\\')`（尾字节 `0x5c`） | 列头 `HEX('\x81\\')`，值 `815C` | 0 |
| 12 | `gbk` / `gbk` / `NO_BACKSLASH_ESCAPES` | `SELECT HEX('\x81\\a')` | 值 `815C61` | 0 |
| 13 | `gbk` / `gbk` / `STRICT` | ``SELECT 1 AS `\x81\x60` ``（尾字节 `0x60`） | 列头 `\x81\x60`，值 `1` | 0 |
| 14 | `gbk` / `gbk` / `STRICT` | `SELECT HEX(_binary '\xd6\xd0\xce\xc4')` | 值 `E4B8ADE69687`（UTF-8 字节） | 0 |
| 15 | `gbk` / `gbk` / `STRICT` | `SELECT HEX(N'\xd6\xd0\xce\xc4')` | 值 `E4B8ADE69687` | 0 |
| 16 | `gbk` / `gbk` / `STRICT` | `SELECT _gbk 'a'` | `ERR 1115 Unsupported character introducer: 'gbk'` | — |
| 17 | `gbk` / `gbk` / `STRICT` | `SELECT HEX('\x80a')` | `ERR 1300 Invalid gbk character string: '8061'` | — |
| 18 | `gbk` / `utf8mb4` / `STRICT` | `SELECT HEX('\x80a')` | 列头 `HEX('?')`，值 `3F` | 1 (`1300 ... '8061'`) |
| 19 | `gbk` / `utf8mb4` / `STRICT` | `SELECT HEX('\xd6\xd0\xce\xc4')` | 值 `E4B8ADE69687` | 0 |
| 20 | `gbk` / `ascii` / `STRICT` | `SELECT HEX('\xd6\xd0\xce\xc4')` | 值 `3F3F`（静默替换） | 0 |
| 21 | `gbk` / `gbk` / `''` | `SELECT HEX('\x80a')` | 值 `3F` | 1 (`1300 ... '8061'`) |
| 22 | `gbk` / `gbk` / `STRICT,ANSI_QUOTES` | `SELECT 1 AS "\x80a"` | 列头 `?`，值 `1` | 1 (`1300 ... '8061'`) |
| 23 | `gbk` / `gbk` / `STRICT` | ``SELECT 1 AS `\x80a` `` | 列头 `?`，值 `1` | 1 (`1300 ... '8061'`) |
| 24 | `utf8mb4` -> 多语句 | `SET NAMES gbk; SELECT HEX('\xd6\xd0\xce\xc4')` | `OK` + 列头 `HEX('????')`，值 `D6D0CEC4` | 0 |
| 25 | `gbk` / `gbk` / `STRICT` | `COM_STMT_PREPARE` + `EXECUTE` `SELECT HEX('\xd6\xd0\xce\xc4')` | 列头 `HEX('\xd6\xd0\xce\xc4')`，值 `D6D0CEC4` | 0 |
| 26 | `gbk` / `gbk` / `STRICT` | 文本 `PREPARE p1 FROM 'SELECT HEX(\'\xd6\xd0\xce\xc4\')'` + `EXECUTE p1` | `OK` + 值 `D6D0CEC4` | 0 |
| 27 | `gbk` / `gbk` / `STRICT` | `COM_INIT_DB` `\xd6\xd0\xce\xc4`（已建库 `` `中文` ``） | `OK` | 0 |
| 28 | `latin1` / `latin1` / `STRICT` | `SELECT HEX('\xe9\xff')` | 列头 `HEX('\xe9\xff')`，值 `E9FF` | 0 |
| 29 | `binary` / `binary` / `STRICT` | `SELECT HEX('\xff\xfe')` | 列头 `HEX('\xff\xfe')`，值 `FFFE` | 0 |
| 30 | `ascii` / `ascii` vs `utf8mb4` / `STRICT` | `SELECT HEX('\x80')` | `client==conn`: `ERR 1300 ... '80'`；`client!=conn`: 值 `3F` + 1 warning `1300` | 见左 |
| 31 | `utf8mb4` / `gbk` 语法错 | `SELECT FROM '\xff\xfe'` / `SELECT FROM '\xd6\xd0\xce\xc4'` | `ERR 1064 ... near "FROM '\xff\xfe'"` / `near "FROM '\xd6\xd0\xce\xc4'"`（保留原始字节） | — |

---

## 3. Rust 架构设计

### 3.1 `crates/parser`：原始字节词法分析与按 Token 字符集转换

直接复用 `crates/parser/src/gocharset/`（`Encoding::{UTF8, GBK, Latin1, Bin, ASCII}`、`find_encoding`、`Encoding::mb_len`、`Encoding::transform`、`ErrInvalidCharacterString`），**零新 crate 依赖、零 `layers.toml` 变更**。

#### 3.1.1 公开 API、`ParseOptions` 与错误格式化（`lib.rs`, `ctx.rs`）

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
2. 新增字节切片解析入口：
   - `Parser::parse_bytes(&mut self, sql: &[u8], opts: &ParseOptions) -> Result<ParseOutput, ParseError>`
   - `pub fn parse_bytes(sql: &[u8], opts: &ParseOptions) -> Result<ParseOutput, ParseError>`
   - 既有 `Parser::parse(&mut self, sql: &str, opts: &ParseOptions)` 与 `parse(&str, ...)` 委托 `parse_bytes(sql.as_bytes(), opts)`。
3. `ParseOutput` 与字节级 `1064`/`1300` 错误格式化（**与 Go 逐字节一致**）：
   - `ParseOutput::stmt_raw_bytes<'a>(&self, sql: &'a [u8], idx: usize) -> &'a [u8]`（对应 Go `stmt.OriginalText()`）。
   - `ParseOutput::stmt_text_decoded(&self, sql: &[u8], client_charset: &str, idx: usize) -> String`（对应 Go `stmt.Text()`：对 `stmt_raw_bytes` 运行 `client_enc.transform(raw, OpDecodeReplace)`；`latin1`/`binary` 经 `String::from_utf8_lossy` 仅用于纯文本日志/ProcessInfo）。
   - `ParseError::Syntax { pos: usize, near: Vec<u8> }`（或新增 `near_bytes: Vec<u8>`）与 `format_parse_error_parts_bytes(sql: &[u8], err: &ParseError) -> (u16, Vec<u8>)`：
     - `tidb_base::Error` / `SQLError`（`crates/base/src/mysql/error.rs:51-69`, `terror.rs:296, 313`）底层已支持任意原始字节 `Vec<u8>`（`IntoGoString`），因此 `1064` `near "..."` 直接保留原始字节，与 Go `pkg/parser/lexer.go:131-141` **逐字节一致，零差异**！
     - `ParseError::Semantic(d)` 若 `code == 1300` 或 `1115` 或 `1273`，原样保留其错误码与消息，不改写为 `1064`。

#### 3.1.2 `Lexer` 原始字节化、`skip_rune` 与惰性 `1300` / 旁路 Token 表（`lexer.rs`, `driver.rs`, `actions_rt.rs`）

1. **`Lexer<'a>` 全路径改为操作 `s: &'a [u8]`**（移除 `src: &'a str`）：
   - `lexer.rs:395`（块注释 `self.src[self.p..].find("*/")`）改为字节扫描 `self.s[self.p..].windows(2).position(|w| w == b"*/")`。
   - `lexer.rs:467`（`at()` 中 `global.`/`session.`/`local.` 前缀）改为字节 `eq_ignore_ascii_case`。
   - `lexer.rs:594-609`（`ident()` 关键字查找）在 `lit_bytes.is_ascii()` 时才做 ASCII 大写关键字匹配，非 ASCII 字节（`>= 0x80`）直接作普通 `identifier`，永不假设输入为 `&str`。
2. **`skip_rune`**（`go: pkg/parser/lexer.go:1153-1160`）：
   - 在 `string()`（单/双引号循环顶部）、`quoted_ident()`（反引号循环顶部）和 `at()` 引号路径中，当 `self.s[self.p] > 0x7f` 时调用 `self.client_enc.mb_len(&self.s[self.p..])` 跳过完整多字节字符（GBK 保护 `0x5c`/`0x27`/`0x22`/`0x60`）。
   - `unquote_string_bytes(raw: &[u8], no_backslash_escapes: bool, client_enc: Encoding) -> Vec<u8>` 与 `unquote_ident_bytes(raw: &[u8], client_enc: Encoding) -> Vec<u8>` 同样在判断 `\` 与引号前先跳过 `client_enc.mb_len`，确保 GBK 尾字节 `0x5c` 永不被当作反斜杠转义。
3. **旁路 `TokenArena` + 惰性 `1300` 错误（对齐 Go 按需拉取语义）**：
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
   - 词法阶段记录每条 warning 的产生位置 `tok_index: usize`（`Vec<(usize, Diagnostic)>`）：
     - **`stringLit`（非 `ANSI_QUOTES`）** → `convert2_connection`：
       1. `client_enc == UTF8` 且 `conn_enc == UTF8`：若去引号后无需转义且原始字节为合法 UTF-8，直接保持 `val_idx = u32::MAX`（**零额外堆分配热路径**）；若含非 UTF-8 字节则存入 `TokenValue::RawBytes`。
       2. `client_enc` 为 `Latin1` / `Bin`：若 `client_enc.tp() != conn_enc.tp()` 按 `conn_enc.transform(&unquoted, OpReplaceNoErr)` 处理；合法 UTF-8 存 `Str`，否则存 `RawBytes`。
       3. `client_enc` 为 `GBK` / `ASCII`：调用 `client_enc.transform(&unquoted, OpDecodeReplace)`；若返回 `Err(e)`（`1300`）：
          - 若 `sql_mode.has_strict_mode() && client_enc.tp() == conn_enc.tp()`：**不立即中止 tokenize**，而是发出 `t.invalid` token 并在旁路表挂载 `TokenValue::InvalidError(Diagnostic { code: 1300, ... })`。`Driver::parse` 若在**更早的 token** 遇到语法错（如 `SELECT FROM '\x80a'`）则报 `1064`；若推进到该 `t.invalid` token（如 ``SELECT 1 AS `\x80a`, '\x80b'``）则保留前面全部 warning 并返回 `ParseError::Semantic(Diagnostic(1300))`，与 Go 惰性词法 **100% 一致**！
          - 否则记入 `lex_warnings`（绑定当前 `tok_index`）并用 `?` 替换结果继续；若 `client_enc.tp() != conn_enc.tp()`，追加 `conn_enc.transform(..., OpReplaceNoErr)`（无错无警告）。
     - **`identifier` / `quotedIdentifier` / `ANSI_QUOTES` 双引号** → `convert2_system`：
       - `UTF8` / `GBK` / `ASCII` 均运行 `client_enc.transform(&unquoted, OpDecodeReplace)`；出错时仅记 `lex_warnings`（`1300` warning，永不报错）。
       - `Latin1` / `Bin`：保留原始字节（若非法 UTF-8 存 `RawBytes`，见 §4.1）。
     - **`@var` / `@@var`**：引号体用 `skip_rune` 扫描，不做 `convert2_system` / `convert2_connection`。
   - `Driver::parse` 成功时只合并全部 `lex_warnings`；若在 `tok_index` 处中止，只保留 `warn_tok_idx < tok_index` 的 warning。
4. **`SrcText`、`at_ident_text`、`SelectField` 与 `digester`（`actions_rt.rs`, `driver.rs`, `grammar/tidb_typed.y`, `digester.rs`）**：
   - `SrcText` 新增 `src_bytes(&self, span: Span) -> &[u8]`、`token_value(&self, t: &Tok) -> Option<&TokenValue>` 与 `client_encoding(&self) -> Encoding`；既有 `src_str` 对非 UTF-8 切片改由调用方迁移至 `src_bytes` / `tok_bytes` / `tok_string_datum`：
     - **`at_ident_text`（`tidb_typed.y:1447, 1520, 3857, 3875, 3922, 3943, 5782`）**：改为基于 `src_bytes` 的字节去引号函数（保护 `@'\xff\xfe'` 与 GBK `@\`\x81\x60\`` 不崩溃）。
     - **`stringLit`、`underscoreCS stringLit` 与相邻字符串拼接（`tidb_typed.y:2425, 2473, 2478-2484`）**：调用 `tok_string_datum($lexer, &$1)` 与 `Datum::concat_str_datum`，保持第一段的 `projection_offset` 不变（`tidb_typed.y:2478`）。
     - **`FieldAsName`（`tidb_typed.y:1626-1627`, `SELECT 1 AS 'a\xffb'`）**：若别名 token 含 `TokenValue::RawBytes(b)`，同步填充 `SelectField.as_name_raw = Some(b)`，避免 `tok_text` lossy 破坏原始列别名。
     - **`SelectField.text` 保持 `Option<Span>`（零热路径堆分配 + 零偏移漂移）**：下游 `SelectFieldW::of_ast`（`logical_plan_builder.rs:312-321`）与 `Lowerer::field`（`crates/sql/src/ir.rs:613-618`）改为在**原始 `raw_sql: &[u8]`** 上按 `Span` 切片，再用 `client_enc.transform(slice, OpDecodeReplace)` 惰性解码（绝不对解码后的 UTF-8 `String` 切片，彻底避免 GBK 2→3 字节漂移崩溃！）。
     - **`digester.rs`**：新增 `normalize_bytes(sql: &[u8], redact: &RedactMode)`（按 UTF-8 词法在原始字节上归一化，对齐 Go `pkg/parser/digester.go`；`normalize(&str, ...)` 委托之）。

#### 3.1.3 `ast::Datum::RawBytes` 与完整下游消费链

1. `crates/parser/src/ast.rs`：
   - `Datum` 新增 `RawBytes(Vec<u8>)`；`ValueExpr::new` 对 `Datum::Str(_) | Datum::RawBytes(_)` 均保留 `(charset, collate)`（不强转 `binary`）。
   - 提供 `Datum::as_str_bytes(&self) -> Option<&[u8]>`、`Datum::into_str_bytes(self) -> Option<Vec<u8>>`、`Datum::concat_str_datum(self, rhs: Datum) -> Datum`。
2. 下游穷举适配：
   - `crates/expression/src/helper.rs:135`：`AstDatum::Str(s) | AstDatum::RawBytes(b)` → 构造 `tidb_types::Datum` 字节串，保留 `ValueExpr.charset`/`collate`。
   - `crates/planner/src/core/expression_rewriter.rs:717`：`GoValue::String(b.clone())`。
   - `crates/planner/src/core/point_get_plan.rs:1584`：`d.set_string(b.clone(), v.collate)`。
   - `crates/planner/src/core/logical_plan_builder.rs:149, 1439-1450`：对 `Datum::RawBytes(b)` 透传字节，且裸字面量列名裁剪改用逐字符字节推进（非法 UTF-8 字节解码为 `U+FFFD ∈ RangeGraph`，故裁剪在 `\xff` 处立刻停止、不破坏原字节），写入 `FieldName.raw_col_name = Some(trimmed)`。
   - `crates/sql/src/ir.rs:362, 380, 782, 791, 962`：新增 `parse_one_with_bytes` 与 `ir::Literal::RawBytes(Vec<u8>)`。
   - `crates/parser/src/restore.rs:97, 656`：按合法转义或十六进制形式恢复 `Datum::RawBytes`。
3. **非 UTF-8 原始列头全链路透传（不侵入 `CIStr`）**：
   - `FieldName`（`crates/types/src/field_name.rs:14`）：`pub raw_col_name: Option<Vec<u8>>`（默认 `None`）
   - → `col_names2_result_fields`（`crates/executor/src/adapter.rs:267`）
   - → `ResultField`（`crates/executor/src/glue.rs:191`）：`pub raw_col_name: Option<Vec<u8>>`
   - → `convert_column_info`（`crates/server/src/convert.rs:16`）
   - → `column::Info`（`crates/server/src/column.rs:32`）：`pub raw_name: Option<Vec<u8>>`；`Dump` 时优先将 `raw_name` 经 `ResultEncoder::encode_meta` 写出（`utf8mb4`/`binary`/`latin1` 下为 no-op 原字节直出，`gbk`/`ascii` 下走 `OpEncodeReplace`，逐字节对齐 Go）。

### 3.2 `crates/executor`、`crates/session`、`crates/server` 与 `crates/poc` 线协议打通

1. **`crates/executor/src/prepared.rs`（`PrepareExec`）与 `crates/session/src/session.rs`**：
   - `PrepareExec` 的 `sql_text` 改为 `sql_bytes: Vec<u8>`，构造入口 `new_prepare_exec_bytes(sql: Vec<u8>, need_reset: bool)`。
   - `PrepareExec::next`（`prepared.rs:81-106`）**真正尊重 `self.need_reset`**：
     - `need_reset == true`（二进制 `COM_STMT_PREPARE`）：从 `SessionVars` 取 `character_set_client` / `character_set_connection` / `collation_connection` 调 `tidb_parser::parse_bytes(&self.sql_bytes, &opts)`。
     - `need_reset == false`（文本 `PREPARE stmt FROM '...'`）：使用默认 UTF-8 `charset_client`（仅同步 `charset_connection`/`collation_connection`），对齐 Go `pkg/executor/prepared.go:97-105`。
   - **移除** `prepared.rs:103-105` 的 `blocked("D02.1", "parser warnings")`，将 `out.warnings` 通过 `StmtCtx.append_warning(syntax_warn(w))` 记入会话 warning（对齐 Go `prepared.go:107-115`）。
   - `Session::prepare_stmt_bytes(&mut self, sql: &[u8])` 直接走原始字节，供 `COM_STMT_PREPARE` 调用；`crates/executor/src/compiler.rs:418` 同步传入 `raw_sql: &[u8]`。
2. **`crates/server/src/conn.rs:1919-1960`（`ClientConn::dispatch`）**：
   - 保留 `ComQuery | ComStmtPrepare` 裁剪至多 1 个尾部 `0x00`（line 1920-1922）。
   - **完全移除** lines 1924-1939 对 `ComInitDB | ComQuery | ComFieldList | ComStmtPrepare` 的 `init_input_encoder()` + `decode_input_strict_cow` + `std::str::from_utf8` 前置整包解码。
   - `ComQuery`：`handle_query(payload: &[u8])` 直接调 `ctx.parse_bytes(payload)`；事务重试保存原始 `Vec<u8>`。
   - `ComStmtPrepare`：`handle_stmt_prepare(payload: &[u8])` 直接调 `ctx.prepare_bytes(payload)`。
   - `ComInitDB`：`use_db(db: &[u8])`（同时覆盖握手默认库 `conn.rs:1288` 与 `COM_CHANGE_USER` `conn.rs:3221`）拼装 `[b"use `", db, b"`"].concat()` 后调 `ctx.parse_bytes(&buf)`；`ProcessInfo` 使用经 `character_set_client` 解码的 UTF-8 `"use <decoded>"`。
   - `ComFieldList`：`handle_field_list(payload: &[u8])` 在 `&[u8]` 上按 `b'\0'` 切分，**不做 `character_set_client` 解码、不产生 `1300`**；若 `parts[0]` 为合法 UTF-8 则查表 `ctx.field_list(table)`，若含非法 UTF-8 字节则直接按不存在表返回 `1146`（对齐 Go `conn.go:2319-2321`）。
   - `ComStmtExecute`：保持不变——经 `conn_stmt.rs:154` 与 `router/newstack.rs:860` 刷新 `init_input_encoder()` 并仅用于二进制参数解码（`params.rs`）。
   - `crates/server/src/util.rs`：删除不再使用的 `decode_input_strict_cow` / `decode_input_strict`。
   - `GetLastStmtInConn::format`（`conn.rs:3725-3756`）与 `conn_stmt.rs:856`：对 `last_packet`（含 `ComQuery`/`ComInitDB`/`ComFieldList`）直接走 `tidb_parser::normalize_bytes`，不再先经过 `InputDecoder`。
3. **全部 `QueryCtx` 实现与 `poc-session` 最小正确性补齐（遵守 Rule 13 PoC 冻结）**：
   - 统一更新 `QueryCtx`（`crates/server/src/driver.rs`）及全部实现：`driver_tidb.rs`、`crates/poc/session/src/server_driver.rs`、`crates/poc/server/src/server_engine.rs`（`TxnTestCtx`）、`crates/server/tests/*.rs`（含 `cmdloop_part2c.rs:691-748` `MockCtx`）、`crates/poc/session/tests/privilege_auth.rs`。
   - `QueryStmt` 同时持有 `orig_bytes: Vec<u8>`（供 `SelectField` `Span` 切片、`OriginalText()` 与重试）与 `text: String`（经 `stmt_text_decoded` 生成，供 `OriginalSQL` / `ProcessInfo` / `GENERAL_LOG`）。
   - **`poc-session` 3 项正确性修复**（均属 Rule 13 允许的 bug/routing 修复，不触碰冻结的 `tidb-mysql-protocol`）：
     1. `crates/poc/session/src/lib.rs:2528, 2554, 2915` 与 `router/mod.rs:997`：解析错误分类补充 `1300`（`matches!(e.code, 1064 | 1115 | 1273 | 1300)`）。
     2. `crates/poc/session/src/lib.rs:841-843, 2216-2230`：`prototype_charset` 允许 `"gbk"`（或将 `SET NAMES`/`SET CHARACTER SET` 路由至新栈 `tidb-session`），消除实机 `SET NAMES gbk` 报 `1235` 的阻断。
     3. `crates/poc/session/src/router/mod.rs:1197`（未移植函数如 `HEX(...)` 的 PoC 回退路径）：调用 `ir::parse_one_with_bytes(raw_bytes, &parse_opts)` 并消费 `ir::Literal::RawBytes`，不再用解码后的 `&str` 重新解析；列头需透传非 UTF-8 字节时通过 `poc-session` 侧旁路 `Vec<Option<Vec<u8>>>` 转入 `tidb_server::column::Info.raw_name`，不修改冻结的 `tidb_mysql_protocol::ColumnDef`。
4. **文档与既有测试清理**：
   - 移除 `docs/compatibility.md:80` 中 `#582` 整包解码临时差异说明。
   - 更新 `crates/server/tests/cmdloop_part2c.rs:1338-1367` 与 `1757-1862`（`strict_text_decode_rejects_invalid_utf8_and_invalid_gbk_without_lossy_replacement`）：改为验证原始字节直通 parser、按 token 转换、`utf8mb4` 原始字节放行与 `gbk` strict/non-strict `1300` 行为。

---

## 4. 已知差异、刻意边界与需确认项

1. **需要负责人决定（Constitution Art. 9.1(a) / 9.5）— `latin1` / `binary` 客户端中的非 UTF-8 schema 标识符（库名 / 表名 / 列名存入 `CIStr`）**：
   - **现象**：Go 允许 `latin1` / `binary` 客户端在 `` `...` `` 标识符中携带原始 `0x80..0xff` 字节并原样存入 `CIStr`（如 `USE \`\xe9\``、`SELECT * FROM \`\xe9\`` 的 `1146` 报错表名）。而 `tidb-rs` 依据已确认的 `D02.3 spec §3.2` 与 `N13`，全仓 `CIStr` / `TableInfo` / `DBInfo` 均为合法 UTF-8 `String`。
   - **已完全对齐部分**：`utf8mb4` / `utf8` / `gbk` / `ascii` 下 `convert2System` 原本就产出合法 UTF-8（与 Go 100% 一致）；所有字符集（含 `latin1` / `binary`）的字符串字面量值通过 `Datum::RawBytes` **100% 一致**；`SELECT '\xff\xfe'` 裸字面量与 `SELECT 1 AS 'a\xffb'` 列别名通过 `column::Info.raw_name` **100% 一致**。
   - **选项**：
     - **选项 A（推荐）**：遵循 `D02.3 spec §3.2` 保持 schema 元数据 `CIStr` 为合法 UTF-8 `String`；仅当 `latin1` / `binary` 客户端在 schema 对象标识符（非列别名）中放入非 UTF-8 字节时，按 `OpDecodeReplace`（`?`）或 lossy 规范化，并记入 `docs/compatibility.md`。实现简洁、零跨仓元数据侵入。
     - **选项 B**：将全仓 `CIStr` / `Ident` 改为 `Vec<u8>` 字节串（违背 `D02.3 spec §3.2`，波及 20+ crate 与全部 JSON schema 序列化）。
2. **`COM_INIT_DB` 的 `ProcessInfo` 展示（轻微元数据差异）**：Go `pkg/server/conn.go:1396` 直接把原始 `"use " + dataStr` 写入 `ProcessInfo`；Rust 写入经 `character_set_client` `OpDecodeReplace` 解码后的 UTF-8 `"use <decoded>"`，确保 `INFORMATION_SCHEMA.PROCESSLIST` 文本合法 UTF-8。
3. **`crates/mysql-protocol` 不改动（Rule 13）**：旧 PoC 协议层已由 `tidb-server` 取代且冻结，不在 `#582` 改动范围。
4. **写路径 `INSERT` 验证边界**：`tidb-rs` 当前为只读节点（新栈未移植 `INSERT` 执行器），故 `INSERT BLOB` / `VARCHAR(utf8mb4)` `1366` 校验在 `tidb-parser` + `tidb-expression` + `tidb-types` 单测层验证；全部只读 `SELECT` / `HEX()` / `COM_QUERY` / `COM_STMT_PREPARE` / `COM_INIT_DB` / `SET NAMES` 在实机集群上与 Go v8.5.8 逐字节对比验证。
5. **Go `PrepareDedupCacheKey` 说明**：`Session::prepare_stmt`（`crates/session/src/session.rs:2598`）当前尚未实装 prepare 去重缓存（`let _ = dedup_key;`），因此 `#582` 不涉及与 Go `pkg/session/session.go:2520, 2578-2581` 的分歧；后续实装去重缓存时如拟修复 Go 漏掉 `CharsetClient` 的行为，按 `CLAUDE.md` Rule 6 走 `upstream-pitfall` 裁定流程。

---

## 5. 分阶段实现与验收计划

### Slice 1：`tidb-parser` 原始字节词法与 `Datum::RawBytes` / `FieldName` 下游适配
- `crates/parser`：`ParseOptions` 扩展与字符集归一化、`Lexer` `&[u8]`（含 `skip_rune`、`comment`/`ident`/`at` 字节化）、`TokenArena` 旁路表 + 惰性 `t.invalid` `1300` 错误、按 token `convert2_connection` / `convert2_system`、`ast::Datum::RawBytes`、`SelectField.as_name_raw`、`parse_bytes`、`format_parse_error_parts_bytes`（返回 `(u16, Vec<u8>)`）、`digester::normalize_bytes`。
- 下游适配：`tidb-types`（`FieldName.raw_col_name`）、`tidb-expression`、`tidb-planner`（`SelectFieldW::of_ast` 原始字节切片 + `RangeGraph` 字节裁剪）、`tidb-sql`（`parse_one_with_bytes` + `Literal::RawBytes`）、`crates/parser/src/restore.rs`。
- 单测：覆盖 §2.4 全部 31 项词法/解析/惰性 `1300` vs `1064` 优先级/警告/introducer/拼接/`sql_mode` 用例，并验证纯 UTF-8 热路径无回归。

### Slice 2：`tidb-executor` / `tidb-session` / `tidb-server` / `poc-session` 线协议直通与实机 Go-vs-Rust 对比
- `crates/executor/src/prepared.rs`：`PrepareExec` 切至 `sql_bytes: Vec<u8>`、尊重 `need_reset`、移除 `blocked("D02.1", "parser warnings")` 并写入 `StmtCtx` warnings；`adapter.rs`/`glue.rs` 透传 `raw_col_name`。
- `crates/server`：移除 `ClientConn::dispatch` 整包 `InputDecoder` / `from_utf8`，删除 `decode_input_strict_cow`；`COM_QUERY`/`COM_STMT_PREPARE`/`COM_INIT_DB`（含握手与 `COM_CHANGE_USER`）/`COM_FIELD_LIST` 原字节直通；`convert.rs`/`column.rs` 透传 `raw_name`；`GetLastStmtInConn` 切 `normalize_bytes`。
- `crates/poc/session` & `crates/poc/server`：补齐 `1300` 解析错误分类、`SET NAMES gbk` 路由/支持、`parse_one_with_bytes` 回退与 `TxnTestCtx` 适配；更新 `cmdloop_part2c.rs`（`1338-1367` 与 `1757-1862`）并移除 `docs/compatibility.md:80`。
- **实机 Go v8.5.8 vs `tidb-rs` 逐字节对比验收**（独立 `tiup playground v8.5.8 --kv.binpath "$(tools/tikv-patched.sh)"` + 原始 MySQL 协议探针）：
  - 逐项核对 §2.4 全部只读场景（#1–#4, #8–#31），在 PR 中贴出 Go vs Rust 实测对照表。
- 门禁：`cargo fmt $(tools/first-party.sh) -- --check`、`cargo clippy $(tools/first-party.sh) --all-targets -- -D warnings`、`python3 scripts/check_layers.py`、受影响 crate 全量单测及 CI 全绿。
