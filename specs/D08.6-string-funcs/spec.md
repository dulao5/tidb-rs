# D08.6 字符串函数：spec

状态：**整块已完成（418/418 函数、74/74 `D08.3-1` PB 桩清零、0 条 `blocked-by:D08.6` 边界桩，已登记 `blocks_done.tsv`）**。涵盖 LIKE（#712）、SUBSTRING/SUBSTR/MID（#926）、Wave 1（`STR1`–`STR4b`）及 Wave 2（`LPAD-RPAD`、`STR5a`–`STR6b`）。

收敛检查（LIKE 部分）：`scripts/converge.py --block D08.6 --part <VS-Join functions.tsv 中 builtin_like*.go 的 VSJ-10 行> --item VSJ-10a`，matched 5/5，0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_like.rs`）。govec `cast` 领域新增 `likebuild`（2,000 条）与 `likeinclone`（600 条，其中约一半是 LIKE），追加在原有记录之后。

## 1. 范围

| Go | Rust |
|---|---|
| `likeFunctionClass.getFunction`（`builtin_like.go`） | `builtin_like.rs`：`LikeFunctionClass`、`LIKE_CLASS`（3 个参数），在 `builtin_registry.rs` 中注册为 `like` |
| `builtinLikeSig.evalInt`、`Clone`（`builtin_like.go`） | `#[eval_fn(Int)] like` 与 `SigDesc builtinLikeSig`（pb code 4310 `LikeSig`） |
| `builtinLikeSig.vecEvalInt`、`vectorized`（`builtin_like_vec.go`） | 同一个函数体的向量驱动（M-EVAL）；`vectorized` 为 true |

结果类型与 Go 相同：BIGINT，flen 1，`BinaryFlag | IsBooleanFlag`，可为 NULL（`like` 不在 `adjustNullFlagForReturnType` 的任何集合里）。

## 2. 设计

### 2.1 pattern 缓存

Go 的 `builtinLikeSig` 带一个 `patternCache builtinFuncCache[collate.WildcardPattern]`（`builtin_like.go:56`）。`evalInt` 在 pattern 与 escape 两个参数都是 `ConstLevel() >= ConstOnlyInContext` 时，用 `getOrInitCache` 按 `EvalContext.CtxID()` 缓存编译好的 pattern（`builtin_like.go:82-89`），否则每行编译。

Rust 不缓存：逐行驱动每行都编译一次 pattern，编译进同一个 `WildcardPattern` 对象（`SigView::scratch`，一次驱动调用一个）。理由：`Compile` 不会失败，对相同的输入得到相同的 pattern，缓存只省时间，调用方看不到区别；而 D08.1 spec §3.5 把这类缓存放在 `EvalState`（(b) 类），这一部分不为一个签名去加 `EvalState` 的槽位。`BuiltinFuncCache`（D08.2 已移植）留给 ILIKE / REGEXP 等后续部分，它们的缓存有可见的作用（REGEXP 编译会出错）。

向量版与 Go 一样：先把三个参数都求成列、合并 NULL，再用一个为本 chunk 新建的 `WildcardPattern` 逐行编译与匹配（Go 注释"Must not use b.pattern to avoid data race"）。

### 2.2 逐行版与向量版的差异（D08.1 spec §3.4 (c)，两个驱动各自跟随 Go）

- 逐行版按顺序求 `args[0]`、`args[1]`、`args[2]`，遇到 NULL 或错误就返回，后面的参数不求值（不产生它们的 warning / 错误）。
- 向量版三个参数都求成整列，任何一行的错误都返回，warning 全部保留。

Rust 的逐行驱动与向量驱动分别与关闭 / 打开向量化的 Go 相同（govec `likebuild` 的 `row` / `vec` 两部分逐条比对）。

### 2.3 `Clone`

Go 的 `Clone` 新建结构体、只复制 `baseBuiltinFunc`，缓存为空（D08.1 spec §3.5 已核对）。Rust 没有缓存，`BuiltinFunc` 的克隆就是 Go 的克隆。govec 的 `mathclone` 记录（来源 `likeinclone`）克隆后交替求值原表达式和克隆，结果逐条比对。

### 2.4 下推

`LikeSig`（4310）原来是 `getSignatureByPB` 的边界桩（D08.3-1），重跑 `tools/expr-gen/gen_pb_sigs.py` 后成为已移植的签名，D08.3 的桩从 316 个降到 309 个（另 6 个是 IN，见 D08.9 spec）。

TiKV 对 LIKE 的实现与 Go 一致的部分由 `copr_eval_oracle` 比对（新增 8 种类型的值、escape `\` 与 `a`）。tidb-rs 用的 TiKV 分支在 collation 上与 v8.5.8 的 TiKV 有已知分叉（#524），`LikeSig` 登记在 `FORK_DIVERGENCES`，并在 `docs/testing/rulings_pushdown.tsv` 的 R3（TiKV oracle 的 collation 分叉）中列出。

## 3. 测试

- govec `cast` 领域（tracker `govec/domains/cast_likein.go`）：
  - `likebuild`（来源 `like`）：值为各种字符集 / collation 的字符串列（含 UCA 的 `utf8mb4_unicode_ci`、`utf8mb4_0900_ai_ci` 与 `utf8mb4_0900_bin`），以及会先转成字符串的数字、时间、BIT / ENUM / SET 列；pattern 为常量或列，含 `%`、`_`、转义、多字节字符、非法 UTF-8；escape 为常量、列或 NULL，含 `\`、`!`、`a`、`%`、0、255、-1、512；构建方式 `NewFunctionBase` / `NewFunction` / `NewFunctionTryFold`；偶尔给错参数个数。
  - `mathclone`（来源 `likeinclone`）：见 §2.3。
  - 回放：`crates/expression/tests/govec_cast.rs`（`cast_math` 把 `likebuild` 交给 `arbuild`）。
- `copr_eval_oracle`：见 §2.4。
- 会话级测试 `like_and_in_run_on_new_stack_with_exact_rows_and_column_metadata`（`crates/session/src/tests/sbtest_results.rs`）：选择列表与 WHERE 中的 `LIKE`、`NOT LIKE`，逐行比对结果和列元数据（类型 BIGINT、flen 1、flag `BinaryFlag|IsBooleanFlag`、collation `binary`）。

## 4. 已知差异

1. **不缓存 pattern**（`builtin_like.go:56`、`:82-89`）：见 §2.1，调用方看不到区别。
2. **克隆后的 LIKE 保留原来的 collator**（`builtin.go:430`，`baseBuiltinFunc.cloneFrom` 的 `b.ctor = from.ctor.Clone()`；`collate/bin.go:48-57`；#766，裁定 R54，依据宪法第 9.3 条，负责人 2026-12-08 批准）：`derivedBinCollator` 嵌入 `binCollator`，只覆盖 `Pattern()`，`Clone()` 继承自 `binCollator`，返回 `new(binCollator)`。所以 Go 中克隆后的 LIKE 签名按字节匹配 `_` / `%`：`utf8mb4_0900_bin` 下 `'ß' LIKE '_'` 原表达式得 1、克隆得 0，同一个谓词由 TiDB 求值与下推到 TiKV 时行不同，MySQL 得 1。关闭新 collation 时 Go 的 `GetCollator` 对所有 collation 都返回 `derivedBinCollator`，这时所有 collation 下的 LIKE 都有同样的问题。tidb-rs 克隆时保留同一个 collator，两种模式下都与 MySQL、TiKV 相同；不改代码。定向测试：`crates/expression/tests/like_clone_old_collation.rs` 的 `like_clone_keeps_the_collator_of_the_original`（它会切换进程全局的新 collation 开关，所以单独放在一个测试文件里，即单独一个进程，#1049；`utf8mb4_0900_bin` 下的 `'ß'`、`'é'`，以及关闭新 collation 时 `utf8mb4_general_ci` 下的同样两个值，原表达式与克隆，两个驱动）。govec 中唯一受影响的 `likeinclone` 记录在 `govec_cast.rs` 的 `is_like_clone_ruling_diff` 中豁免，个数固定为 1。
3. 没有其他与 Go 的差异。

## 5. SUBSTRING / SUBSTR / MID

| Go | Rust |
|---|---|
| `SetBinFlagOrBinStr`（`builtin_string.go:175`） | `builtin_string.rs::set_bin_flag_or_bin_str` |
| `substringFunctionClass.getFunction`（`builtin_string.go:1142`） | `builtin_string.rs::SubstringFunctionClass`（`SUBSTRING_CLASS` / `SUBSTR_CLASS` / `MID_CLASS`，2–3 个参数，注册在 `PORTED_FUNCTION_CLASSES`） |
| `builtinSubstring{2,3}Args{,UTF8}Sig.{evalString,Clone}`（`builtin_string.go:1180-1337`） | `#[eval_fn(String)]` `substring_{2,3}_args{,_utf8}` 与对应 `SigDesc`（pb code 7053–7056） |
| `builtinSubstring{2,3}Args{,UTF8}Sig.{vecEvalString,vectorized}`（`builtin_string_vec.go`） | 同一个函数体的向量驱动（M-EVAL）；`vectorized` 为 true |

设计要点：
- 返回类型沿用 `args[0]` 包装前的 `flen` 并调用 `SetBinFlagOrBinStr`（binary 字符串置 `CharsetBin`/`CollationBin`/`BinaryFlag`；带 `BinaryFlag` 的字符串或非 ENUM/SET 的非字符串置 `BinaryFlag`）。
- 3 参数版本的 `end = pos + length` 使用 `wrapping_add` 保持与 Go `int64` 溢出一模一样的行为（例如 `pos=2, len=i64::MAX` 回绕为负、`end < pos` 返回空串）。
- UTF-8 签名对合法 UTF-8 走字符索引快速路径；对非法 UTF-8 字节使用 `tidb_base::gostd::decode_rune` 逐字节替换 `U+FFFD`，与 Go `[]rune(str)` 完全一致。
- `distsql_builtin_gen.rs` 纳入 4 个 `Substring*` pb code（7053–7056），`distsql_builtin.rs` 边界桩从 243 降为 239。
- 测试：govec `cast` 领域追加 `substringbuild`（来源 `substring`/`substringedge`）与 `mathclone`（来源 `substringclone`）；`builtin_unit` 单元测试覆盖多字节 UTF-8、非法 UTF-8、binary、负/零/溢出位置与长度、NULL、ENUM/SET/INT 标志与 `Clone`；`govec_rewrite` 的 `D08.6` 阻塞数从 138 降为 136（0 差异）；会话级测试覆盖 `SUBSTRING(c FROM 1 FOR 2)` / `SUBSTR` / `MID` 与列元数据。

## 6. Wave 1 高频字符串函数族设计（`STR1`–`STR4b`）

基于 2026-12-08 每周 `integrationtest`（运行 `47950066293`、`b6e9f8a6`）对全部 6,994 条回退 `SELECT` + `EXPLAIN` 的按块普查，`D08.6` 阻塞 **621 条**语句（510 `SELECT` + 111 `EXPLAIN`，其中 **520 条**为纯 `D08.6` 阻塞；前 20 个高频函数覆盖 463/500 条 AST 阻塞语句）。按维护者 2026-12-09 确认的 Wave 1 排期，本块按 Go 文件与函数族拆为 6 个小 PR（单函数族一 PR，便于快速评审），由语句数从高到低依次推进（其中 `D08.9` 的 `MISC1a` `CHARSET`/`COLLATION`/`COERCIBILITY` 安排在 `STR1` 与 `STR2` 之间，以同步解堵 `expression/charset_and_collation` 中 ~85 条同时调用 `CONCAT` 与 `COLLATION`/`CHARSET` 的跨块语句）。

### 6.1 切片总览与函数清单

| 切片 | 函数族 | Go 源文件 | 跟踪函数数 | PB 码（`D08.3-1`） | integrationtest 语句数 | 继承项 |
|---|---|---|--:|--:|--:|---|
| `STR1` | `CONCAT`、`CONCAT_WS` + `addBinFlag` | `builtin_string.go`、`_vec.go` | 11 | 2（`Concat=7006`、`ConcatWS=7007`，均 `Ctor::MaxAllowedPacket`） | 158（含与 `MISC1a` 跨块 ~85） | `D08.3-1`（接通 `Ctor::MaxAllowedPacket`） |
| `STR2` | `LENGTH`/`OCTET_LENGTH`、`CHAR_LENGTH`/`CHARACTER_LENGTH`、`BIT_LENGTH`、`HEX`、`UNHEX` | `builtin_string.go`、`_vec.go` | 33 | 7（`7001/7005/7020/7021/7029/7062/7065`，全 `Ctor::Base`） | 253+（含 60 条 `length+use_index_merge` `EXPLAIN`） | `P1-3`（`ColumnSubstituteImpl` `#53730` `LENGTH` govec 覆盖）、`D08.3-1` |
| `STR3a` | `UPPER`/`UCASE`、`LOWER`/`LCASE` | `builtin_string.go`、`_vec.go` | 18（`SetBinFlagOrBinStr` 已移植） | 4（`7034/7063/7064/7066`，全 `Ctor::Base`） | 67+ | `D08.3-1` |
| `STR3b` | `LOCATE`/`POSITION`、`INSTR` + `locateStringWithCollation` | `builtin_string.go`、`_vec.go`、`util.go` | 27（`D08.6` 26 + `D08.12` 1） | 6（`7024/7025/7030–7033`，全 `Ctor::Base`） | 54+ | `P1-2`（从 `cast_pending_d0812.go` 移除 `locateStringWithCollation`）、`D08.3-1` |
| `STR4a` | `FROM_BASE64`、`TO_BASE64`、`QUOTE`、`REVERSE`、`LEFT`、`RIGHT`、`TRIM`/`LTRIM`/`RTRIM` | `builtin_string.go`、`_vec.go` | 73 | 14（`FromBase64=7019`、`ToBase64=7058` 为 `Ctor::MaxAllowedPacket`，其余 12 个 `Ctor::Base`） | 65+ | `D08.3-1` |
| `STR4b` | `WEIGHT_STRING`、`ELT`、`FIELD`、`FIND_IN_SET`、`FORMAT` | `builtin_string.go`、`_vec.go`、`_vec_generated.go` | 42（含 `_vec_generated.go` 6 个 `builtinField*Sig`） | 7（`7009/7013–7018`，全 `Ctor::Base`；`WeightString` `pbCode=0`） | 55+ | `D08.3-1`、`builtin_cast.rs:2883` `ast::Elt` 混合类型下推 |

注：`crates/poc/session/src/router/precheck.rs:432-438` 动态查询 `builtin_registry::function_class(&name)`；`crates/planner/src/core/expression_rewriter.rs` 已处理 `TrimDirection`（`:1738-1741`）与 `SetCollation`（`:1750, 1770-1825`），`POSITION`（`crates/parser/grammar/tidb_typed.y:2741`）与 `WEIGHT_STRING`（`tidb_typed.y:2755-2757`）直接产出 `AstExpr::FuncCall` 并经 `rewrite_func_call`/`func_call_to_expression`（`expression_rewriter.rs:2539-2644`）分发，以上 6 个切片均无需改动路由器预检与表达式改写器。

### 6.2 共享基础设施（`STR1` 引入）

1. **`SigExtra::MaxAllowedPacket { max_allowed_packet: u64 }`**：在 `crates/expression/src/eval/mod.rs` 新增 `SigExtra::MaxAllowedPacket` 变体（`BuiltinFunc::clone_from_base` 自动复制，对应 Go 各带 `maxAllowedPacket uint64` 字段签名的 `Clone`），由 `get_function` 通过 `ctx.get_eval_ctx().get_max_allowed_packet()`（`crates/sessionctx/src/exprctx/context.rs:97` 已移植）写入。
2. **`distsql_builtin.rs` 接通 `Ctor::MaxAllowedPacket`**：`crates/expr-pushdown/src/distsql_builtin.rs:170` 已读取 `max_allowed_packet`；在 `:212-214` 替换原桩，构造 `BuiltinFunc` 时写入 `SigExtra::MaxAllowedPacket`，重跑 `tools/expr-gen/gen_pb_sigs.py` 自动消除 `D08.3-1` 对应 pb 桩（Wave 1 共计收敛 40 个 `D08.6` pb 桩，含 4 个 `Ctor::MaxAllowedPacket`）。
3. **`add_bin_flag`**（`builtin_string.go:185`）：新增到 `crates/expression/src/builtin_string.rs`，供 `CONCAT`、`CONCAT_WS`、`REVERSE` 复用。`handle_allowed_packet_overflowed`（`crates/expression/src/errors.rs:152-168`）与 `set_bin_flag_or_bin_str`（`crates/expression/src/builtin_string.rs:35`）已就位。

### 6.3 各切片关键设计要点（对照 Go v8.5.8）

- **`STR1`（`CONCAT` / `CONCAT_WS`）**：
  - `flen` 沿用 Go 精确算术（`builtin_string.go:285-297, 352-374`）：任一实参 `flen < 0` 置 `MaxBlobWidth` 后仍叠加该负值；`CONCAT_WS` 叠加 `(len(args) - 2) * args[0].flen`（当 `args[0].flen == -1` 且 `len >= 3` 时与 Go 一致递减），最终 `>= MaxBlobWidth` 钳位至 `MaxBlobWidth`。
  - 逐行求值按 Go 顺序短路径返回第一个 NULL/错误；向量驱动（`#[eval_fn(String)]`）按 Go 语义先求全部参数列。`CONCAT_WS` 在求值期按参数下标 `arg_idx > 1` 累加 `len(sep)` 到 `targetLength`（严格对应 Go `evalString` `builtin_string.go:422-425`：即使 `args[1]` 为 `NULL`、实际未输出分隔符，`args[2]` 仍将 `len(sep)` 计入 `targetLength`，与 Go 向量路径本意 `j > 1` 一致），溢出调用 `handle_allowed_packet_overflowed(ctx, "concat_ws", max_allowed_packet)` 并返回 `NULL`；`CONCAT` 传入 `"concat"`。
  - 既有单测更新：`crates/session/src/tests.rs:5429-5431`（`PIPES_AS_CONCAT` 下 `SELECT 'a' || 'b'` 原断言 `blocked-by:D08.6`）随 `STR1` 更新为校验精确结果与列元数据。
- **`STR2`（`LENGTH` / `CHAR_LENGTH` / `BIT_LENGTH` / `HEX` / `UNHEX`）**：
  - `length` / `octet_length` 与 `bit_length` 设 `flen = 10`；`char_length` / `character_length` 不改默认 `flen`，按 `is_binary_str(args[0])` 选 `CharLength`（字节长）或 `CharLengthUTF8`（按 Go `[]rune(val)` 计数，非法 UTF-8 字节逐字节计为 U+FFFD）。
  - `hex` 按 `args[0]` 的 `EvalType` 分派：`ETString`/`ETDatetime`/`ETTimestamp`/`ETDuration`/`ETJson` 走 `HexStrArg`（参数强转 `ETString`，非 `UnspecifiedLength` 时 `flen = argLen * 8`）；`ETInt`/`ETReal`/`ETDecimal` 走 `HexIntArg`（参数强转 `ETInt`，`flen = argLen * 2`，显式设 `ctx.get_charset_info()`，按 `uint64` 大写十六进制格式化）。
  - `unhex` 设 `SetBinChsClnFlag`，按类型设 `retFlen = (argLen*4+1)/2` 或 `(argLen+1)/2`；奇数长字符串前补 `'0'`，解码失败返回 `NULL` 无错误。
  - `P1-3` 与规划器锁定测试：`crates/expression/src/util.rs:285-299` 已移植 `ColumnSubstituteImpl` 的 `#53730` `LENGTH` 分支，在 `STR2` 补齐 govec 覆盖并勾选 `tasks.md` `P1-3`；同步更新 `crates/planner/tests/govec_postprocess.rs:90-94`（原为 `LENGTH` 锁定 `("missing D08.6", 6)` / `("plan D08.6", 2)`）。
- **`STR3a`（`UPPER` / `LOWER`）**：
  - `SetBinFlagOrBinStr(arg_tp, bf.tp)`，保留 `arg_tp.flen`；`is_binary_str(arg_tp)` 选 `Upper`/`Lower`（原样返回），否则选 `UpperUTF8`/`LowerUTF8`，读取 **`args[0]` 的字符集**（`gocharset::encoding::find_encoding`，`utf8`/`utf8mb4`/`ascii`/`latin1` 走 Unicode 大小写映射、`gbk` 走 `GBKCase`，已在 `crates/parser/src/gocharset/` 完整移植）。
- **`STR3b`（`LOCATE` / `POSITION` / `INSTR` + `locateStringWithCollation`）**：
  - `locate`（含 `POSITION` 2 参别名）与 `instr` 按 **`bf.collation == CollationBin`**（非 `is_binary_str`）区分字节签名与 UTF-8 签名；`instr` 设 `flen = 11`。
  - 移植 `D08.12` 的 `locateStringWithCollation`（`pkg/expression/util.go:711-732`，调用 `Collator::key_without_trim_right_space`，保留 `ZhPinyinTiDBASCSCollator` panic 语义）并从 tracker `cast_pending_d0812.go` 移除（关闭 `P1-2`）。
  - `Locate3Args*`：`pos -= 1`（按 Go 沿用 `wrapping_sub(1)`）后校验 `pos < 0 || pos > str_len - sub_len` 返回 `0`；当 `sub_len == 0` 且 `pos == str_len`（即 1-based `str_len + 1`）返回 `pos + 1`。注意 Go `Locate3ArgsUTF8`（`builtin_string.go:1572-1595`）在 `IsCICollation(b.collation)` 时先对整串执行 `strings.ToLower` 再按 `[]rune(str)[pos:]` 切片并调用 `locateStringWithCollation`，而 `Locate2ArgsUTF8` 不做前置 `ToLower`。
  - `InstrUTF8` 在逐行与向量两侧均按 Go 沿用 `is_ci_collation` + `to_lower` + `find`（不走 `locateStringWithCollation`）。
- **`STR4a`（`FROM_BASE64` / `TO_BASE64` / `QUOTE` / `REVERSE` / `LEFT` / `RIGHT` / `TRIM` / `LTRIM` / `RTRIM`）**：
  - `FromBase64` / `ToBase64` 使用 `SigExtra::MaxAllowedPacket`：`FromBase64` 设 `SetBinChsClnFlag`，剔除 `' '`/`'\t'`/`'\r'`/`'\n'`，解码失败或超限返回 `NULL`（溢出记 1301 warning）；`ToBase64` 设 `ctx.get_charset_info()`、每 76 字符插入 `\n`（`splitToSubN`）。`ToBase64` 严格遵守 `N13` §8 / `M-FT` 与 `M-EXPR`：`BuiltinFunc.tp` 保持不可变 `Arc<FieldType>`（与 Go 非折叠查询及 `NewFunction`/`NewFunctionBase` 一致），同时在 `crates/expression/src/constant_fold.rs:354` 折叠 `ast::ToBase64` 成功后将 `Constant.RetType.flen` 在 `flen == -1 || flen > MaxBlobWidth` 时置为 `MaxBlobWidth`（复刻 Go `foldConstant` 先求值修改 `b.tp` 再 `Clone` 到 `Constant.RetType` 的结果，实现折叠/非折叠 SQL `ColumnDefinition41` 与 govec `NewFunctionTryFold` 100% 一致，见 §6.4 差异 4）。
  - `Quote` 设 `flen = if arg_flen == -1 { -1 } else { min(2 * arg_flen + 2, MaxBlobWidth) }` 并调 `set_bin_flag_or_bin_str`（`builtin_string.go:2905-2914`），对 `NULL` 返回字面 `"NULL"`（`is_null = false`），转义 `\`、`'`、`\0`、`\032`（`0x1a` 转义为 `\Z`，`builtin_string.go:2945-2967`）；`Reverse` 调 `add_bin_flag` 并对 `is_binary_str || is_type_bit` 走字节反转；`Left`/`Right` 调 `set_bin_flag_or_bin_str` 按 `is_binary_str` 分字节/rune 切片；`Trim1Arg`/`LTrim`/`RTrim` 仅裁 ASCII `' '`；`Trim2Args`/`Trim3Args` 循环剥离整串 `remstr`（保留 Go `Trim2Args` 不调用 `SetFlen` 的类型行为）。
  - 既有单测更新：`crates/planner/src/util/null_misc.rs:687,690`（`Trim`/`Quote` 解堵 `null_preserving_wrapper_propagates_must_null` 与 `quote_with_null_input_can_make_not_predicate_true`）。
- **`STR4b`（`WEIGHT_STRING` / `ELT` / `FIELD` / `FIND_IN_SET` / `FORMAT`）**：
  - `WeightString`：使用 `SigExtra::WeightString { padding, length, max_allowed_packet }` 与 `#[eval_fn(String, novec)]`（`pbCode = 0`）。严格按 Go `weightStringFunctionClass.verifyArgs`（`builtin_string.go:3877-3908`）判定签名：**仅** 1 参 `WEIGHT_STRING(num)` 与 `WEIGHT_STRING(num AS CHAR(N))` 选 `builtinWeightStringNullSig`（不求值 `args[0]`，直接返回 `NULL`）；而 `AS BINARY(N)` 无条件将 `padding` 覆写为 `weightStringPaddingAsBinary`（`:3894-3895`），故 `WEIGHT_STRING(123 AS BINARY(4))` 选 `builtinWeightStringSig`、求值并转字符串后以 `'\x00'` 补齐至 `"123\x00"`。求值细节（`:3980-4020`）：`AS CHAR(N)` 截断/补 ASCII `' '`、调用 `handle_allowed_packet_overflowed(ctx, "weight_string", ...)` 并按 `args[0]` 的 collation 调 `Collator::key`；`AS BINARY(N)` 截断时记 `errTruncatedWrongValue`（格式化 `"BINARY(%d)"`）、补 `'\x00'`、调用 `handle_allowed_packet_overflowed(ctx, "cast_as_binary", ...)` 并按 `CollationBin` 求 key；1 参（`weightStringPaddingNone`）按 **`args[0].get_type(ctx).get_collate()`**（非 `bf.tp.collation`，后者已被 `SetBinChsClnFlag` 覆写为 `CollationBin`）调 `Collator::key`；3 参校验 `args[2]` 为非常量时保留 Go `:3904` 错误消息格式、`length == 0` 报 `ErrIncorrectType`，`length < 0` 见 §6.4 差异 4。
  - `Elt`：任一 `args[1..]` 为 binary 时调 `SetBinChsClnFlag`；补齐 `crates/expression/src/builtin_cast.rs:2883` `TryPushCastIntoControlFunctionForHybridType` 的 `ast::Elt` 分支（`builtin_cast.go:2793-2810`）；向量路径按 Go 采用 `ArgsFallback::OwnArgs` 延迟按需向量求值被选中的 `args[j]`。
  - `Field`：全 `ETString` 选 `FieldString`（`ctor.compare`）、全 `ETInt` 选 `FieldInt`、否则 `FieldReal`；**`FIELD(NULL, ...)` 返回 `0` 而非 `NULL`**（`builtin_string.go:2576, 2605, 2634` 返回 `(0, err != nil, err)` 且不求值 `args[1..]`，须用 `lazy` / 显式 NULL 处理避免 `#[eval_fn]` 自动传播 NULL；`FieldReal` 对 `NaN` 比较恒为 false 返回 `0`）；逐行短路径、向量按 Go 全参求值。
  - `Format` / `FormatWithLocale`：`args[0]` 为 `ETDecimal`/`ETInt` 走 `ETDecimal`，否则 `ETReal`；精度 `d` 钳位至 `[0, 30]`，调用已移植的 `mysql::get_locale_format_function("en_US")`；`"en_US"` 匹配大小写不敏感（`eq_ignore_ascii_case`，如 `"EN_US"` 不发警告），其他非 `"en_US"`（含已登记为未实现的 `"zh_CN"`，`crates/base/src/mysql/const.rs:260-265`）或 `NULL` locale 记 `errUnknownLocale` warning 后按 `"en_US"` 格式化。
  - 既有单测与 oracle 更新：`crates/planner/src/util/null_misc.rs:688-689`（`Format`/`Field` 解堵）、`docs/testing/rulings_pushdown.tsv:32`（`R3 FieldString` 从 `unported` 迁至 `tikv-oracle`，`Strcmp` 保持 `unported`，避免 `copr_eval_oracle.rs:2033` 失败）及 `copr_eval_oracle.rs:243-244`（`COLLATOR_WEIGHT_SIGS` / `FORK_DIVERGENCES` 对齐）。

### 6.4 已知差异与 Go v8.5.8 实测缺陷（宪法第 9.3 条）

以下 3 处 Go v8.5.8 `vecEval*` 错误结果缺陷已在本地 Go TiDB v8.5.8（`--store=unistore`）实测复现，均满足《宪章》第 9.3 条（Go 自身逐行路径与 MySQL 均给出正确结果，且不改变集群/存储线协议）。各切片实现前分别提 `upstream-pitfall` + `go-bug-fixed` issue 经维护者确认后登记裁定，Rust 采用统一 `#[eval_fn]` 驱动在逐行与向量模式均保持正确行为（与 Go 逐行路径及 MySQL 一致），并在对应 `govec_cast.rs` 回放中按精确条件豁免 Go 向量缺陷记录：

1. **`CONCAT_WS` 向量化 `max_allowed_packet` 误用行号作参数下标**（`pkg/expression/builtin_string_vec.go:670`：`if i > 1 { targetLengths[i] += len(seps[i]) }`）：
   - **实测复现**：`SET GLOBAL max_allowed_packet = 1024`，3 行完全相同数据（`sep=400B, a=400B, b=400B`，拼接 1200B > 1024）：Go `tidb_enable_vectorized_expression=OFF` 返回 `NULL, NULL, NULL`（3 条 `1301` 警告）；`ON` 返回 **`1200, 1200, NULL`**（仅 1 条 `1301` 警告，第 0、1 行绕过长度限制！）。
   - **处理（`STR1`）**：Rust 逐行与向量均按实参下标 `arg_idx > 1` 检查分隔符长度并一致触发 1301 溢出返回 `NULL`；`STR1` 提 `upstream-pitfall`（`go-bug-fixed`）并登记裁定。
2. **`LOCATE` 向量化忽略 collation 排序键**（`pkg/expression/builtin_string_vec.go:2246-2268, 441-462` 未调用 `locateStringWithCollation`，仅做 `strings.ToLower` + `strings.Index`）：
   - **实测复现**：`utf8mb4_unicode_ci` 下 `LOCATE('e', 'café')` 与 `LOCATE('ss', 'straße')`：Go `OFF` 返回 **`4, 5`**（与 MySQL 一致）；`ON` 返回 **`0, 0`**。
   - **处理（`STR3b`）**：Rust 逐行与向量均通过 `locateStringWithCollation` 求值（与 Go 逐行及 MySQL 一致）；`STR3b` 提 `upstream-pitfall`（`go-bug-fixed`）并登记裁定。
3. **`FIND_IN_SET` 向量化匹配后缺少 `break`**（`pkg/expression/builtin_string_vec.go:1145-1149`）：
   - **实测复现**：`FIND_IN_SET('a', 'a,b,a')` 与 `FIND_IN_SET('b', 'b,a,b')`：Go `OFF` 返回 **`1, 1`**（与 MySQL 一致）；`ON` 返回 **`3, 3`**（返回最后一次匹配）。
   - **处理（`STR4b`）**：Rust 逐行与向量均在首次匹配处 `break` 返回 `1`；`STR4b` 提 `upstream-pitfall`（`go-bug-fixed`）并登记裁定。
4. **`WeightString` 负数 `FieldLen` 越界 panic（`STR4b`，`#996` / `R71`，宪法第 9.3 条）**：SQL 语法层 `FieldLen` 将无符号整数字面量以 `int(uint64)` 强转，因此 `WEIGHT_STRING('a' AS CHAR(18446744073709551615))`、`AS BINARY(18446744073709551615)` 或 `AS CHAR(9223372036854775808)` 可从 SQL 直接传入负数 `length`（`-1` / `-9223372036854775808`）。Go `verifyArgs`（`builtin_string.go:3907`）仅检查 `length == 0`，因此在空表或全 NULL 行上不报错、正常返回行，而在非 NULL 行求值切片时 panic（`builtin_string.go:3993, 4007`，`ERROR 1105: runtime error: slice bounds out of range [:-1]`）。`STR4b` 在构建期沿用 Go 的 `length == 0` 校验（保证空表、全 NULL 与数值 `AS CHAR` 行为与 Go 一致），并在求值期 Go 触发 panic 的确切位置对 `length < 0` 返回 `ERROR 3064`（`Incorrect type for argument <length> in function weight_string`），已提 `#996`（`upstream-pitfall` + `go-bug-fixed`）并登记裁定 `R71`（`pending-owner`）。
5. **`ToBase64` 求值期 `b.tp.SetFlen` 变异（`STR4a`，未折叠时列长度有差异，#1640）**：Go `evalString`/`vecEvalString`（`builtin_string.go:3578-3580`、`builtin_string_vec.go:2520-2522`）在求值期写回 `b.tp.SetFlen(MaxBlobWidth)`。Rust 遵守 `N13` §8 / `M-FT` + `M-EXPR` 不变异 `BuiltinFunc.tp`，同时在 `crates/expression/src/constant_fold.rs:354` 折叠 `ast::ToBase64` 时对 `Constant.RetType` 执行同等 `MaxBlobWidth` 归一，使常量折叠/`NewFunctionTryFold` 的结果与列元数据和 Go 一致。**已知差异**：参数是 LONGTEXT 列等、声明长度超过 `MaxBlobWidth` 且没有折叠时，Go 只要求值过一个非 NULL 的行，列长度就变成 67108864；没有行时是 1733056972（32 位回绕）。tidb-rs 总是返回后者。结果行相同，只有 `ColumnDefinition41` 的列长度不同。是否复制 Go 的行为由负责人决定（#1640）。
6. **TiKV `copr_eval_oracle` 既有分叉**：TiKV `impl_string.rs` 对 `concat`/`concat_ws` 未检查 `max_allowed_packet`，对 `char_length_utf8`/`upper_utf8`/`lower_utf8`/`right_utf8`/`reverse_utf8` 遇非法 UTF-8 报错而非替换 `U+FFFD`，对 `elt` 急切求值全部参数；相关 oracle 比对与 `rulings_pushdown.tsv`（含 `STR4b` `FieldString`）按既有规则登记。
7. **`LPAD` / `RPAD` UTF-8 非负长度乘法溢出 panic（`#1021` / `R77`，宪法第 9.3 条）**：Go `builtinLpadUTF8Sig` / `builtinRpadUTF8Sig` 逐行与向量路径（`builtin_string.go:2118,2127,2242,2251`、`builtin_string_vec.go:1080,1097,2604,2621`）计算 `uint64(targetLength)*uint64(mysql.MaxBytesOfCharacter)` 与 `targetLength*4` 时，在非负回绕长度 `targetLength >= 2^62`（如 `2^62 = 4611686018427387904`）处回绕为小值，绕过 `max_allowed_packet` 与 `GetFlen()` 校验并在 `strings.Repeat` 中触发 `makeslice: len out of range` panic 导致服务端断开客户端连接；而负数回绕长度（如 `-2^62`、`i64::MIN`、`-2^62+100`）在 Go 中不会 panic，会落到 `targetLength < 0` 返回普通 `NULL`（无 warning）。`tidb-rs` 保留 Go 的 `wrapping_mul` 比较语义（负数行为与 Go 完全一致），仅对 `target_length >= 0 && checked_mul 溢出` 改走既定 `handle_allowed_packet_overflowed`（warning/error `1301`）路径，不 panic、不断连；已登记 `R77`（`pending-owner`）及 `rulings_pushdown.tsv`（`LpadUTF8,RpadUTF8` -> `not-pushable`，注明 TiFlash 列表及 R62）。`tools/ab/workloads/imported/excluded.tsv` 中的两行 `go-panic` 继续保留排除（因 Go 侧会断开连接）。

### 6.5 测试与验收标准（每切片通用）

- **收敛检查**：每切片在 tracker `data/block_parts.tsv` / `data/part_funcs.tsv` 登记独立 part（`STR1`–`STR4b`），`scripts/converge.py --block D08.6 --part ...` 100%，并从 `tidb-rs-tracker/govec/domains/cast_pending_d086.go`（及 `STR3b` 的 `cast_pending_d0812.go`）移除对应已覆盖函数。
- **govec 向量**：每个函数族在 tracker `govec/domains/cast_z*.go` 追加独立 op 与 `mathclone` 记录，显式覆盖多字符集/collation（`utf8mb4_general_ci`、`utf8mb4_unicode_ci`、`utf8mb4_0900_ai_ci`、`utf8mb4_bin`、`utf8mb4_0900_bin`、`latin1_bin`、`gbk_chinese_ci`、`binary`）、`NULL`、非法 UTF-8、边界长度与溢出；`arm64` 与来自 tracker CI 产物的 `amd64` 向量在 `govec_cast` 回放均 0 差异（上述 3 处 Go `vecEval*` 缺陷经裁定后按精确谓词计数豁免）。
- **下推、锁定计数与端到端**：重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `distsql_builtin.rs` 对应桩，同步更新 `crates/expr-pushdown/src/distsql_builtin.rs:641` 剩余桩断言、`specs/D08.3-pushdown/spec.md` §6.1 及 `crates/planner/tests/govec_rewrite.rs:56`（`D08.6` 阻塞计数，当前 `136`）等锁定测试并验证 `govec_pushdown` 0 差异；在本地 patched TiKV 混合集群上对受影响的 `integrationtest` 文件实跑 `tools/ab integrationtest` 对照 Go v8.5.8，并在 PR 正文报告实测 `unsupported → match` 增量。

### 6.6 决定（宪法第 9 条）

- **维护者已定**（第九条第 2 款）：
  - Wave 1：按 6 个单函数族切片（`STR1`–`STR4b`）分 PR 推进；引入 `SigExtra::MaxAllowedPacket` 并接通 `distsql_builtin.rs` `Ctor::MaxAllowedPacket`；`ToBase64` 遵守 `N13` §8 / `M-FT` + `M-EXPR` 不变异 `BuiltinFunc.tp` 并在 `constant_fold.rs` 补齐 `Constant.RetType` 归一；上述 3 处 Go v8.5.8 `vecEval*` 错误结果（及 `WeightString` 负数 `length` API panic）按第九条第 3 款在对应切片中走 `upstream-pitfall` + 维护者确认 + 裁定流程。
  - Wave 2 `REGEXP` 引擎（2026-12-15 维护者裁定，方案 B）：不直接使用原生 Rust `regex` 解析器（原生 `regex` 在 TiDB 侧求值会引入 4 类用户可见差异：非法正则 `1139` 报错文案不同、`\w`/`\d`/`\s`/`\b`/`[[:...:]]` 按全 Unicode 而非 Go ASCII 匹配、拒绝 Go 接受的 `(?ii)` 而接受 Go 拒绝的 `(?x)`/`(?R)`/`(?u)`/`\b{start}`/`\<`/`\>`/嵌套字符类、Unicode 大小写折叠表版本不同）。改为：
    1. 前置 PR 在 `crates/base/src/gostd/regexp/` 按 L1 移植 Go `go1.25.12` `regexp/syntax` 解析器（`parse.go`、`regexp.go`、`perl_groups.go` 及全部错误码与原文错误消息），并扩展 tracker `govec/cmd/rsgen` 从 Go `go1.25.12` 生成 `\p{Category}`/`\p{Script}`/`FoldCategory`/`FoldScript`/`CategoryAliases` 数据表（复用已有 `gostd::simple_fold` 与 `unicode_tables.rs`），确保大小写折叠与字符类表版本与 Go 逐字节一致。
    2. 将 Go `syntax.Regexp` AST lower 为 `regex_syntax::hir::Hir`（L2 胶水：显式展开 Go 折叠类与 ASCII 词边界 `Look::WordAscii`/`Look::WordAsciiNegate`，不用 `regex-syntax` 自带 Unicode 表），交由 `regex_automata::meta::Regex` 以 leftmost-first 语义执行（零新增外部依赖，两 crate 已在 `Cargo.lock`）；非法 UTF-8 字节输入按 Go `utf8.DecodeRune` 语义映射为 `U+FFFD` 并保留原字节偏移。
    3. TiKV 下推路径（`third_party/tikv/tidb_query_expr/src/impl_regexp.rs`）本身仍使用 TiKV 的原生 `regex`，与 Go TiDB v8.5.8 下推 TiKV 时的既有分叉保持完全一致；TiDB 侧求值路径与 Go v8.5.8 逐字节对齐。
  - Wave 2 切片拆分与 `R80` / `R81` / `R82`：`STR6` 拆为 `STR6a`（`ILIKE` + `P1-1` + `P1-4` + `REGEXP_LIKE`/`REGEXP_SUBSTR`/`REGEXP_INSTR`）与 `STR6b`（`REGEXP_REPLACE` + `D08.6` 收口）；`#1136`（`REGEXP_INSTR` 空串 `pos` 越界检查，Go `evalInt` 优先级缺陷与 `vecEvalInt` 漏 `exprLen != 0`）按宪法第 9.3 条确认登记为 `R80`（在 `STR6a` 统一采用 `checkOutRangePos` 语义并保留 Go `1139` 错误文本）；`#1139`（`ILIKE` `ilikeWithMemorization` 在常量/参数 `expr` 上对 `nil` 列调用 `result.MergeNulls(exprParam.getCol())` 导致 Go v8.5.8 `vecEvalInt` panic）按宪法第 9.3 条确认登记为 `R81`（仅在 `expr_param.get_col()` 非空时合并 NULL 位图，与 Go 逐行路径一致）；`#1141`（`REGEXP_REPLACE` `Instruction.getCaptureGroupStr` 在未命中可选/分支捕获组时对 `(-1, -1)` 切片导致 Go v8.5.8 全路径 `slice bounds out of range [:-1]` panic）按宪法第 9.3 条确认采用方案 A 登记为 `R82`（`start < 0 || end < 0` 时 root eval 返回 `ErrRegexp(1139)`，TiKV `impl_regexp.rs:402-409` 下推侧同样报错并以 `1105 Substitution number is out of range: N` 返回，两侧均报错避免方案 B 的“root 成功 / cop 报错”类别分叉；系对 MySQL 8.0 返回空串 `""` 的有意偏离）。
- **需要负责人决定**（第九条第 1 款）：无。

## 7. 后续

- 本块（`D08.6`，418/418 函数、74/74 PB 桩、`P1-1`–`P1-4`、`D08.3-1`）已随 `STR6b` 全部完成并登记至 `blocks_done.tsv`。

## 本文所用 ID

- `D08.1`：表达式框架；`D08.2`：函数注册与类型/collation 推导；`D08.3`：下推判定与 protobuf 转换；`D08.6`：字符串函数（本块）；`D08.8`：CAST；`D08.9`：控制流/信息/杂项函数；`D08.12`：表达式工具（`util.go`）
- `STR1`、`STR2`、`STR3a`、`STR3b`、`STR4a`、`STR4b`：Wave 1 字符串函数族切片；`MISC1a`、`MISC1b`：Wave 1 `D08.9` 配套切片
- `VS-Join`：多表连接纵向切片；`VSJ-10` / `VSJ-10a`：其表达式工作项（`LIKE` 与 `IN`）
- `P1-1`–`P1-4`、`D08.3-1`：`tasks.md` 继承项；`N13`：基础设计 spec（`FieldType` 与类型系统）；`M-EVAL` / `M-EXPR` / `M-FT`：双驱动宏求值 / 表达式不可变共享 / `FieldType` 不可变与写时复制映射规则；`L1` / `L2`：来源标注等级
- `#48`、`#524`、`#712`、`#766`、`#926`、`#53730`：仓库或上游 TiDB issue / PR 编号
