# D08.6 字符串函数：spec

状态：已移植 LIKE（工作项"LIKE 与 IN 表达式函数"，#712，与 D08.9 的 IN 一起）以及 SUBSTRING / SUBSTR / MID（`substringFunctionClass` 与四个签名，见 §5）。其余字符串函数（ILIKE、REGEXP 系列、CONCAT、TRIM 等，block 的其余未移植函数）是后续部分，函数类在 tidb-rs 中仍是边界错误 `blocked-by:D08.6`。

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
2. **克隆后的 LIKE 保留原来的 collator**（`builtin.go:430`，`baseBuiltinFunc.cloneFrom` 的 `b.ctor = from.ctor.Clone()`；`collate/bin.go:48-57`；#766，裁定 R54，依据宪法第 9.3 条，负责人 2026-12-08 批准）：`derivedBinCollator` 嵌入 `binCollator`，只覆盖 `Pattern()`，`Clone()` 继承自 `binCollator`，返回 `new(binCollator)`。所以 Go 中克隆后的 LIKE 签名按字节匹配 `_` / `%`：`utf8mb4_0900_bin` 下 `'ß' LIKE '_'` 原表达式得 1、克隆得 0，同一个谓词由 TiDB 求值与下推到 TiKV 时行不同，MySQL 得 1。关闭新 collation 时 Go 的 `GetCollator` 对所有 collation 都返回 `derivedBinCollator`，这时所有 collation 下的 LIKE 都有同样的问题。tidb-rs 克隆时保留同一个 collator，两种模式下都与 MySQL、TiKV 相同；不改代码。定向测试：`crates/expression/tests/builtin_unit.rs` 的 `like_clone_keeps_the_collator_of_the_original`（`utf8mb4_0900_bin` 下的 `'ß'`、`'é'`，以及关闭新 collation 时 `utf8mb4_general_ci` 下的同样两个值，原表达式与克隆，两个驱动）。govec 中唯一受影响的 `likeinclone` 记录在 `govec_cast.rs` 的 `is_like_clone_ruling_diff` 中豁免，个数固定为 1。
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

## 6. 后续

- ILIKE（`builtin_ilike.go`）、REGEXP 系列与其余字符串函数；P1-1、P1-2、P1-3 仍然待办（tasks.md）。
- `builtinFuncCache.getCache` / `getOrInitCache` 的 govec 覆盖随第一个真正用缓存的签名（ILIKE / REGEXP）加入（tasks.md P1-4）。
