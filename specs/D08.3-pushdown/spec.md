# D08.3 下推判定与 protobuf 转换：spec

状态：**完成**。第 1 部分（#179）——下推判定（`infer_pushdown.go`）与表达式到 tipb 的转换（`expr_to_pb.go`），新 crate `tidb-expr-pushdown`（N0 rank 12）；第 2 部分——反方向的 `distsql_builtin.go`（`PBToExpr`，按 pb code 构造各函数族的签名，§6）。

收敛检查（第 2 部分）：D08.3 matched **50/50**，missing 0，extra 0，duplicated 0。govec `pushdown` 领域 10,366 条（第 1 部分的 7,259 条不变，追加第 2 部分的 3,107 条）。`getSignatureByPB` 的 559 个 pb code 中 243 个构造出 tidb-expression 的签名，316 个属于尚未移植的函数族，是边界桩（§6.1）。

收敛检查（第 1 部分）：D08.3 matched **34/50**（第 1 部分之前 0/50），missing 0，extra 0，duplicated 0；其余 16 个是第 2 部分 `distsql_builtin.go` 的函数（tracker 豁免表中写 "D08.3 part 2"）。govec `pushdown` 领域 7,259 条（§5）。

## 1. 范围（第 1 部分）

| Go | Rust（`crates/expr-pushdown/src/`） |
|---|---|
| `expr_to_pb.go`（13 个）：`ExpressionsToPBList`、`ProjectionExpressionsToPBList`、`NewPBConverter`、`PbConverter.ExprToPB`、`conOrCorColToPBExpr`、`encodeDatum`、`columnToPBExpr`、`scalarFuncToPBExpr`、`ToPBFieldType`、`ToPBFieldTypeWithCheck`、`FieldTypeFromPB`、`GroupByItemToPB`、`SortByItemToPB` | `expr_to_pb.rs` |
| `infer_pushdown.go`（21 个）：`canFuncBePushed`、`canScalarFuncPushDown`、`canExprPushDown`、`scalarExprSupportedByTiDB/TiKV/Flash`、`canEnumPushdownPreliminarily`、`IsPushDownEnabled`、`PushDownContext` 及其 5 个方法、`NewPushDownContext(FromSessionVars)`、`PushDownExprs(WithExtraInfo)`、`CanExprsPushDown(WithExtraInfo)`、`storeTypeMask`、`init`；包级变量 `DefaultExprPushDownBlacklist`、`ExprPushDownBlackListReloadTimeStamp` | `infer_pushdown.rs` |
| tipb Go 模块的 `ScalarFuncSig` 常量与 `ScalarFuncSig.String()` | `tipb_sig.rs`、生成的 `tipb_sig_gen.rs`（§3.1） |

第 2 部分（16 个，§6）：`PbTypeToFieldType`、`getSignatureByPB`、`newDistSQLFunctionBySig`、`PBToExprs`、`PBToExpr`、`convertTime/Int/Uint/String/Float/Decimal/Duration/JSON/VectorFloat32/Enum`、`decodeValueList`。

## 2. 依赖、位置与 TiFlash

- crate `tidb-expr-pushdown`，N0 rank 12（N0 §3：下推表按签名引用全部函数族，不能放在 rank 8 的表达式框架里）。依赖 `tidb-expression`（`Expr`、`BuiltinFunc.pb_code`、`metadata`）、`tidb-kv`（`kv.Client`、请求类型）、`tidb-codec`、`tidb-sessionctx`（`EvalContext`、`SessionVars`）、`tidb-base`（`kv.StoreType`、`WarnAppender`、`plannererrors`）、Rust `tipb` crate（与 tablecodec、execdetails 相同的 git 依赖）、`arc-swap`（M-SNAP）。
- 下推判定只读签名的描述（名字、pb code、结果类型、collation、CAST 的 `inUnion`），不求值，所以**第 1 部分不需要边界桩**：未移植的函数族（D08.6 字符串、D08.7 时间、D08.9 杂项、D08.10 JSON）在 Go 中建出的签名同样能判定和转换（govec 用 Go 建树，Rust 用只有描述的签名重建，§5）。
- **TiFlash（例外 D1）**：`ExprToPB` 用 `kv.UnSpecified` 调用 `canFuncBePushed`，即 TiDB、TiKV、TiFlash 任一支持就转换，所以 TiFlash 的函数表也决定发往 TiKV 的请求。`scalarExprSupportedByFlash`、`canExprPushDown` 中 TiFlash 的类型与 decimal 检查、`ToPBFieldTypeWithCheck` 都是纯判定，全部按 L1 移植，不做桩。MPP 计划本身（使用 `kv.TiFlash` 的调用方）在 D1 之后排期。

## 3. 设计

### 3.1 tipb

- Rust `tipb` crate（`5f9928e`）比 TiDB v8.5.8 的 Go 模块（`v0.0.0-20260605083900-f9f651ef5fbc`）新，多了若干枚举值（`UUIDv4` 等、`FTSMatch*`），并把枚举名改写成 Rust 风格（`LTJson` → `LtJson`、`TiDBVectorFloat32` → `TiDbVectorFloat32`）。下推表、warning 文本（`signature: LTJson`）和黑名单（`lt.ltjson`）都依赖 Go 的名字，所以 `tools/expr-gen/gen_tipb_sigs.py` 从 Go 模块的 `proto/expression.proto` 生成 `tipb_sig_gen.rs`：631 个与 Go 同名的常量（代码写 `tipb::LTJson`，对应 Go 的 `tipb.ScalarFuncSig_LTJson`）和按值排序的 `ScalarFuncSig_name`；`scalar_func_sig_string` 是 `ScalarFuncSig.String()`（未知的值输出数字，与 `proto.EnumName` 相同）。Rust 枚举只用来构造 `tipb::Expr`；单元测试 `pb_codes` 核对 Go 的每个值都是 Rust 枚举的值。
- gogoproto 的 non-nullable 字段（`Expr.tp`、`Expr.sig`、`Expr.has_distinct`、`FieldType` 的全部标量字段与 `array`、`ByItem.desc`）Go 总是序列化，Rust 消息只序列化设置过的字段：Go 的结构体字面量写成 `pb_expr` / `to_pb_field_type`，把这些字段全部设上，序列化的字节与 Go 相同（govec 逐字节比较）。`val` 只在 NULL 常量时不设（Go 的 `nil`；空字符串常量是非 nil 的空切片，会序列化，向量中可见）。
- `metadata()`：只有 CAST 的签名有（`tipb.InUnionMetadata`，D08.8 的 `SigExtra::Cast`）；GROUPING 的 `GroupingFunctionMetadata` 随 D08.9 的 `BuiltinGroupingImplSig`。

### 3.2 相关列的值

Go 的 `conOrCorColToPBExpr` 对相关列求值，读 `CorrelatedColumn.Data`：规划时是零值 Datum（NULL），Apply 的内表执行器重建请求时是外表当前行的值。Rust 中相关列的值在 `EvalState` 中（N4 §3.4、D08.1 spec §3.2），所以转换函数多一个 `st: &EvalState` 参数（`ExpressionsToPBList(ctx, st, exprs, client)` 等）；`PushDownContext` 的构造函数用 `empty_eval_state()`（规划时的零值），`with_eval_state` 换成执行器的状态。同一个 UniqueID 的相关列共享一个值（Apply 从外表行一次写入全部）；govec 的配方遵守这一点。

### 3.3 其他

- `DefaultExprPushDownBlacklist`（`atomic.Value`）：`LazyLock<ArcSwap<HashMap<String, u32>>>`，Go 的 `init` 是它的初始化函数（M-SNAP）；`ExprPushDownBlackListReloadTimeStamp` 是 `AtomicI64` 静态量。由 `mysql.expr_pushdown_blacklist` 的加载（D06.5 / D12）写入。
- `PushDownContext` 持有 `EvalContextRef`、`Arc<dyn Client>`（与 `planctx.BuildPBContext` 相同）；`NewPushDownContextFromSessionVars` 读 `StmtCtx.WarnHandler` 当前的值与 `ExtraWarnHandler`。
- `storeTypeMask`：Go 的 `1 << storeType`（uint32）在移位不小于 32 时为 0，Rust 用 `checked_shl`（M-INT）。
- 日志：Go 用 `logutil.BgLogger().Error`，这里用 `log::error!`（`ExplainInfo` 换成 `StringWithCtx`，只影响日志文本）。

### 3.4 两张黑名单表的加载（#1713）

`mysql.expr_pushdown_blacklist` 列出不许下推的函数和类型，`mysql.opt_rule_blacklist` 列出关闭的逻辑优化规则。第一张表是用户绕过"某个函数下推后结果错误"的办法，所以忽略它可能返回错误的行。

- **Go 文件**：`pkg/executor/reload_expr_pushdown_blacklist.go`（`LoadExprPushdownBlacklist`、`isSameExprPushDownBlackList`、`funcName2Alias`、`ReloadExprPushdownBlacklistExec`）和 `pkg/executor/opt_rule_blacklist.go`（`LoadOptRuleBlacklist`、`ReloadOptRuleBlacklistExec`）。Rust 文件与 Go 同名，在 `crates/executor/src/`。
- **加载时机**与 Go 相同，只有两个：服务器启动时（`pkg/session/session.go:3755-3762`；这里是 `main` 调用的 `TiDBDriver::load_blacklists`，在监听 MySQL 端口之前，先函数表后规则表，出错则启动失败），以及执行 `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` / `ADMIN RELOAD OPT_RULE_BLACKLIST` 时。`ADMIN RELOAD` 只影响收到语句的那一台服务器；混合集群中要在 tidb-rs 上也执行一次。
- **权限**：Go 在检查 SUPER 之前就返回这两个计划（`planbuilder.go:1709-1712`），所以普通用户也能执行。照 Go。
- **别名表**：`funcName2Alias` 的 269 项由脚本从 Go 源码生成，逐项照抄，包括 Go 把 `&&`、`||` 对应到位运算（`bitand`、`bitor`）而不是逻辑运算。
- **计划缓存**：函数表内容有变化时更新 `ExprPushDownBlackListReloadTimeStamp`，它是计划缓存键的一部分，所以旧计划不再命中。规则表没有这样的时间戳，Go 也没有：重新加载规则表后，已缓存的计划继续使用。
- **已知差异**：无。

## 4. 偏离与豁免

1. **测试专用的 failpoint 不移植**：`PushDownTestSwitcher`（`canFuncBePushed`）、`PanicIfPbCodeUnspecified`（`scalarFuncToPBExpr`、`canScalarFuncPushDown`）。这三个函数标 L2。
2. **`ToPBFieldType` 的 `elems` 不是 UTF-8 时有损转换**（L2，实际不发生）：tipb 的 `elems` 是 `repeated string`，Rust 消息的元素是 `String`。v8.5.8 在 CREATE TABLE 时把 ENUM/SET 元素中的非法 UTF-8 换成 U+FFFD（`enum(x'ff')` 存为 `EF BF BD`，Lucky 评审 #179），所以 Go 的 `elems` 都是合法 UTF-8，Rust 的转换得到相同的字节。非 UTF-8 的元素只可能来自其他版本写入的元数据：这时记 warning 日志、debug 构建中 `debug_assert` 失败，再有损转换；不手写字段 7 的字节。
3. **`FieldTypeFromPB` 中 `elems` 为空时是 `None`**：Go 的 nil 与空切片在一次 protobuf 往返后都是 nil，Rust 消息只有空列表这一种，统一当作 nil。govec 的 `ft`/`ftpb` 记录只给出 nil 或非空的 `Elems`（Go 中直接构造的非 nil 空切片在实际流程里不出现）。
4. **`canScalarFuncPushDown` 的 metadata 序列化**：Go 序列化一次只为了在失败时记日志并返回 false；`InUnionMetadata` 的序列化不会失败，Rust 不做。
5. 四个未导出的函数（`scalarExprSupportedByTiDB/TiKV/Flash`、`canEnumPushdownPreliminarily`）为了向量回放设为 `#[doc(hidden)] pub`。

看起来像上游问题、按 Go 照搬的行为（只记录，不提交上游），合并登记为 [upstream-pitfall #180](https://github.com/dulao5/tidb-rs/issues/180)：

- `columnToPBExpr` 检查黑名单时，BIT 列按 `kv.TiKV`（黑名单中 `bit` 只对 TiFlash 生效的条目不起作用），ENUM 列按 `kv.UnSpecified`（`enum` 必须对三种存储都列入黑名单才起作用）；调用方并不知道请求发往哪种存储。
- `ExprToPB` 对相关列不检查列类型，而 `canExprPushDown` 对相关列另外调用 `columnToPBExpr(&x.Column, true)`：SET/GEOMETRY 类型的相关列能被 `ExprToPB` 转换，但判定为不能下推。

## 5. 验证

- govec `pushdown` 领域（tracker `govec/domains/pushdown.go`，种子 20261114），Rust 回放 `crates/expr-pushdown/tests/govec_pushdown.rs`；`GOVEC_PUSHDOWN_FILES` 回放额外种子（CI 的 `govec-extra-seeds` 产物，种子 1–8 本地全部通过）。7,259 条：
  - `expr` 5,497 条：Go 的全部内置函数（`GetBuiltinList` 加 `istrue_with_null`，除 GROUPING）各取随机的参数个数与叶子（33 种列类型、39 种常量、带值或不带值的相关列）；嵌套树 1,500；每种列类型到 20 种 CAST 目标；单独的列（ID 0 / -1 / 正数）、常量、相关列；CONV 的混合类型与二进制字面量参数；REGEXP/LIKE 的 binary 与非 binary 参数；ROUND/RAND/TRUNCATE/FLOOR/CEIL 的各个签名；JSON/DURATION 参数的比较与控制函数。每条随机选择 new collation、客户端（`mock.Client` / 不支持 DAG / 都不支持）、时区、黑名单、`InExplainStmt`、两个 warn handler 是否存在、`canEnumPush`。输出：`ExprToPB`、`ExpressionsToPBList`、`ProjectionExpressionsToPBList`、`GroupByItemToPB`、`SortByItemToPB` 的序列化字节或错误，四种存储的 `canFuncBePushed`，三个 `scalarExprSupportedBy*`，`canEnumPushdownPreliminarily`，四种存储的 `CanExprsPushDownWithExtraInfo` 与两个 handler 收到的 warning。涉及 295 个函数名、441 个 pb code；2,896 条能转换，2,368 条能推到 TiKV。
  - `split` 700（多个条件的 `PushDownExprs*`、`CanExprsPushDown`）、`ft` 352、`ftpb` 300、`enabled` 400、`ctx` 10。
- 反证（arm64，7,259 条中报错的记录数）：不设 `has_distinct` 2,904；非函数节点不设 `sig` 2,841；TiKV 表去掉 CAST 1,720；TiFlash 表不排除 `LTJson` 1（`lt` 的 JSON 签名只有这一个 pb code；其他 JSON 比较各自的 pb code 同样各有记录）；TiKV 推带小数位的 ROUND 7；CONV 不检查混合类型 8；TiKV 不检查 REGEXP 的 binary collation 63；`UnSpecified` 的掩码只含 TiKV 98；接受 ID 为 0 的列 73；EXPLAIN 时选 extra handler 957；`canEnumPushdownPreliminarily` 不含 DECIMAL 100；不把 collation 写入结果类型 692；`approx_count_distinct` 只对 TiKV 禁止 18；TiFlash 接受非法 decimal 79；TIMESTAMP 常量不转 UTC 9；黑名单不查 pb 名 69；decimal 常量按列类型的精度编码 33；TiFlash 接受 YEAR 到时间的 CAST 13。
- 单元测试 `tests/pb_code_unit.rs`：Go 的 631 个 `ScalarFuncSig` 值都在 Rust 枚举中；P1-1（D08.1，Lucky 评审 #102）：IS TRUE/FALSE 的 6 个 `...WithNull` pb code（`builtin_op.rs` 的 `+ 20`）与 tipb 一致，`istrue_with_null` 建出的 3 个签名的 pb code 与 tipb 一致。

## 6. 第 2 部分：`distsql_builtin.go`（`PBToExpr`）

| Go | Rust（`crates/expr-pushdown/src/`） |
|---|---|
| `PbTypeToFieldType`、`getSignatureByPB`、`newDistSQLFunctionBySig`、`PBToExprs`、`PBToExpr`、`convertTime/Int/Uint/String/Float/Decimal/Duration/JSON/VectorFloat32/Enum`、`decodeValueList` | `distsql_builtin.rs` |
| `getSignatureByPB` 的 `switch sigCode`（559 个 pb code） | 生成的 `distsql_builtin_gen.rs`（`tools/expr-gen/gen_pb_sigs.py`） |

### 6.1 设计

- **签名表**：`gen_pb_sigs.py` 读 Go 的 `distsql_builtin.go`，每个 `case` 一行：pb code、结构体字面量的 Go 签名类型、字面量如何填写 `baseBuiltinFunc` 以外的字段（`Ctor`：`Base`、`Cast{inUnion: false}`、`Extremum(cmpAsDate)`、`IntervalInt/Real(hasNullable)`、`UnaryMinusDecimal`、`IsTrueOrFalse(keepNull)`、`FromBinary`、`MaxAllowedPacket`、`AddSubDate`）以及签名类型所属的块（tracker `func_blocks.tsv` 中 `<类型>.Clone` 的块）；`PORTED` 列出 tidb-expression 的全部 `SigDesc`（扫描 `*_sig!` 宏与 `pub static ...: SigDesc`）。`getSignatureByPB` 先按 `newBaseBuiltinFuncWithFieldType` 建 base，查表，取 `SigDesc`（先按（Go 类型，pb code），再按唯一的 Go 类型：GREATEST(date) 与 GREATEST(datetime) 是同一个 Go 类型的两个 `SigDesc`，IS TRUE/FALSE 的 `WithNull` 只有普通签名的 `SigDesc`），按 `Ctor` 设置 `SigExtra`，最后 `setPbCode(sigCode)`。函数族增加签名后重跑生成器；单元测试 `distsql_builtin::gen_tests` 用生成器的规则重新扫描 `crates/expression/src`，要求结果与生成的 `PORTED` 相同，并且边界桩用到的 Go 类型都不在 tidb-expression 中（D08.3 完成时共 316 个桩；LIKE（字符串函数 D08.6）与 IN 的 6 个签名（杂项函数 D08.9）移植后为 309 个；CASE WHEN 的 7 个签名（杂项函数 D08.9）移植后为 302 个；EXTRACT 的 3 个签名（时间函数 D08.7）移植后为 299 个；DATE_ADD / DATE_SUB 的 56 个 pb code（时间函数 D08.7，`Ctor::AddSubDate` 调用 `addSubDateFunctionClass.getFunction`）移植后为 243 个；SUBSTRING / SUBSTR / MID 的 4 个签名（字符串函数 D08.6）移植后为 239 个；GetVar / SetVar 的 2 个签名（杂项函数 D08.9，#942）移植后为 237 个；CONCAT / CONCAT_WS 的 2 个签名（字符串函数 D08.6 `STR1`，接通 `Ctor::MaxAllowedPacket`）移植后为 235 个；LENGTH / BIT_LENGTH / CHAR_LENGTH / HEX / UNHEX 的 7 个签名（字符串函数 D08.6 `STR2`）移植后为 228 个；UPPER / LOWER 的 4 个签名（字符串函数 D08.6 `STR3a`）移植后为 224 个（另含 6 个非 D08.6 已移植签名，当前 218）；LOCATE / POSITION / INSTR 的 6 个签名（字符串函数 D08.6 `STR3b`）移植后为 212 个；IF / IFNULL 的 14 个签名（控制流函数 D08.9 `MISC1b`）移植后为 198 个；FROM_BASE64 / TO_BASE64 / QUOTE / REVERSE / LEFT / RIGHT / TRIM / LTRIM / RTRIM 的 14 个签名（字符串函数 D08.6 `STR4a`）移植后为 184 个；ELT / FIELD / FIND_IN_SET / FORMAT 的 7 个签名（字符串函数 D08.6 `STR4b`）移植后为 177 个；DAYNAME / MONTHNAME / YEAR / MONTH / DAY / DAYOFWEEK / DAYOFYEAR / WEEKDAY / WEEKOFYEAR / QUARTER / HOUR / MINUTE / SECOND / MICROSECOND / DATE / TIME 的 16 个签名（时间函数 D08.7 `TIME3`）移植后为 161 个；UNIX_TIMESTAMP / FROM_UNIXTIME 的 5 个签名（时间函数 D08.7 `TIME4`）移植后为 156 个；TIMESTAMPADD / TIMESTAMPDIFF / DATEDIFF / FROM_DAYS / TO_DAYS / TO_SECONDS / LAST_DAY 的 7 个签名（时间函数 D08.7 `TIME5`）移植后为 149 个；MAKEDATE / MAKETIME / PERIOD_ADD / PERIOD_DIFF / SEC_TO_TIME / TIME_TO_SEC / WEEK / YEARWEEK 的 10 个签名（时间函数 D08.7 `TIME7`）移植后为 139 个；NOW / CURRENT_DATE / CURRENT_TIME / UTC_DATE / UTC_TIME / UTC_TIMESTAMP / SYSDATE 的 12 个签名（时间函数 D08.7 `TIME8`）移植后为 127 个；ADDTIME / SUBTIME / TIMEDIFF 的 30 个签名（时间函数 D08.7 `TIME6`）移植后为 97 个，D08.7 桩全部清零；LPAD / RPAD 的 4 个签名（字符串函数 D08.6，`#1021`）移植后为 93 个；JSON_EXTRACT / JSON_ARRAY / JSON_CONTAINS / JSON_OVERLAPS 的 4 个签名（JSON 函数 D08.10 `JSON1`，`#1120`）移植后为 89 个；ASCII / ORD / BIN / OCT / CHAR / SPACE / REPEAT / REPLACE / SUBSTRING_INDEX 的 10 个签名（字符串函数 D08.6 `STR5a`）移植后为 79 个；JSON_TYPE / JSON_UNQUOTE / JSON_OBJECT / JSON_VALID(x3) / JSON_QUOTE / JSON_STORAGE_SIZE / JSON_DEPTH 的 9 个签名（JSON 函数 D08.10 `JSON2`）移植后为 70 个；INSERT / EXPORT_SET / MAKE_SET / STRCMP / CONVERT 的 8 个签名（字符串函数 D08.6 `STR5b`）移植后为 62 个；JSON_MERGE / JSON_MERGE_PRESERVE / JSON_MERGE_PATCH / JSON_CONTAINS_PATH / JSON_SEARCH / JSON_KEYS(x2) / JSON_LENGTH 的 8 个签名（JSON 函数 D08.10 `JSON3`）移植后为 54 个；JSON_SET / JSON_INSERT / JSON_REPLACE / JSON_REMOVE / JSON_ARRAY_APPEND / JSON_ARRAY_INSERT 的 6 个签名（JSON 函数 D08.10 `JSON4`）移植后为 48 个，D08.10 桩全部清零；ILIKE / REGEXP / REGEXP_UTF8 / REGEXP_LIKE / REGEXP_SUBSTR / REGEXP_INSTR 的 6 个签名（字符串函数 D08.6 `STR6a`）移植后为 42 个；REGEXP_REPLACE 的 1 个签名（字符串函数 D08.6 `STR6b`）移植后为 41 个，D08.6 桩全部清零；ANY_VALUE（8 类型）/ INET_ATON / INET_NTOA / INET6_ATON / INET6_NTOA / IS_IPV4 / IS_IPV4_COMPAT / IS_IPV4_MAPPED / IS_IPV6 的 16 个签名（杂项函数 D08.9 `MISC2a`）移植后为 25 个；SLEEP / GET_LOCK / RELEASE_LOCK / UUID 的 4 个签名（杂项函数 D08.9 `MISC2b`）移植后为 21 个；MD5 / PASSWORD / RANDOM_BYTES / SHA1 / SHA2 的 5 个签名（加密与哈希函数 D08.9 `MISC3a`）移植后为 16 个；COMPRESS / UNCOMPRESS / UNCOMPRESSED_LENGTH 的 3 个签名（加密与压缩函数 D08.9 `MISC3b`）移植后为 13 个；IN(JSON) / BIT_COUNT / GET_PARAM 的 3 个签名（杂项函数 D08.9 `MISC4`）移植后为 10 个；DATABASE / FOUND_ROWS / CURRENT_USER / USER / CONNECTION_ID / LAST_INSERT_ID(x2) / VERSION / TIDB_VERSION / ROW_COUNT 的 10 个签名（信息函数 D08.9 `MISC5a`）移植后为 **0 个，全部 559 个 PB 码清零**），所以忘了重跑生成器的块在 CI 中直接失败（Lucky 评审 #182）。标 L2（switch 写成生成的表）。
- **边界桩**：初版曾为未移植函数族（D08.6 字符串 74 个、D08.7 时间 145 个、D08.9 杂项 70 个、D08.10 JSON 27 个，共 316 个）保留 `blocked-by` 边界桩；随着 D08.7、D08.10、D08.6 及 D08.9 `MISC5a` 陆续移植并重跑生成器，全部 559 个 PB 码已全部清零，无剩余边界桩（`stubs_are_not_ported` 强制校验无回归）。
- 函数名 `fmt.Sprintf("sig_%T", f)` 是 `sig_*expression.<SigDesc.name>`（`SigDesc.name` 是 Go 类型名）。
- Rust `tipb` 不认识的表达式类型或签名值（Go 的 tipb 模块也不认识的，或 Rust 版本更新而多出的）在 Rust 消息中进了 unknown fields：`raw_enum` 从那里读出原值，Go 的行为（`panic("should be a tipb.ExprType_ScalarFunc")`、`ErrFunctionNotExists` 报出数字）不变。
- Go 解引用 nil `FieldType`、列下标越界时 panic，Rust 同样 panic（govec 有这类记录）。

### 6.2 偏离

1. **`decodeValueList` 的常量**：Go 的 `&Constant{Value: value}` 的 `RetType` 是 nil，Rust 常量的类型不能为空，用零值 `FieldType`（L2）；构造签名时不读它（`newBaseBuiltinFuncWithFieldType` 不看参数类型）。TiDB 自己的 `ExprToPB` 不产生 `ValueList`。
2. **`ParseEnumValue` 的错误文字**（`convertEnum`）：Go 用 `errors.Wrap` 加上 `convert to MySQL enum failed: number N overflow enum boundary [1, M]: ` 前缀；M-ERR 不移植包装函数（D01.1），Rust 的消息只有 `[types:1265]Data truncated ...`。错误码相同。回放容许这一处前缀不同。
3. `PBToExprs` 中"`PBToExpr` 返回 nil 表达式而无错误"的分支不可达（Rust 返回 `Result`），不移植。

### 6.3 验证

- govec `pushdown` 追加三个 op（tracker `govec/domains/pushdown_pb.go`）：`pbtps` 1 条（列引用的字段类型）；`pbexpr` 2,960 条——第 1 部分的配方（每个内置函数、CAST 矩阵、单独的列与常量）经 `ExprToPB` 转成 pb（1,239 条不能转换），再 `PBToExpr`：1,719 条得到表达式，2 条 panic（客户端不支持 DAG 时列按 ID 编码，ID 超出字段类型列表）；`pbraw` 146 条手工构造的消息：每种常量的合法值与错误值、缺 `FieldType`、`ValueList`（空、有值、坏值）、未知签名、Rust tipb 才有的签名值、未知表达式类型、`WithNull`、GREATEST(date)、INTERVAL、`from_binary`、桩、嵌套的桩、多个表达式。输出 285 种签名类型。Rust 回放逐条比较表达式（函数名、签名类型、结果类型、pb code、collation、`SigExtra`、参数；常量的 datum、length、frac、类型）、错误文字与是否 panic；遇到边界桩时检查 Go 的结果确实含该签名类型且块是 D08.6/D08.7/D08.9/D08.10（636 条记录，种子 1–8 本地全部通过）。
- 反证（arm64，10,366 条中报错的记录数）：CAST 的 `inUnion` 取反 471；忽略 `keepNull` 29；不按 case 设置 pb code 29；TIMESTAMP 常量不转时区 6；空 `ValueList` 不折叠成常量、不按唯一的 Go 类型查找签名（`WithNull`）：回放的桩检查失败；FLOAT32 常量存成 FLOAT64 10；不设 decimal 的 length 23；忽略字符串常量的 flen 64；函数名不含 Go 类型 921；忽略 `cmpAsDate` 4；DURATION 常量的 fsp 用 0 11；未知签名值读成 `Unspecified` 2。`Bytes` 常量的 nil 与空值在输出中无法区分（hex 都是空串），没有反证。
