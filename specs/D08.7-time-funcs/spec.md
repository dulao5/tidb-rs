# D08.7 时间函数：spec

状态：工作项"EXTRACT 与 DATE_ADD / DATE_SUB 表达式函数"（#714）分两个 PR 完成：

- 第一部分（EXTRACT，#790）：`extractFunctionClass` 与 3 个签名 `builtinExtractDatetimeFromStringSig`、`builtinExtractDatetimeSig`、`builtinExtractDurationSig`（逐行版、向量版、`Clone`），§1–§5。
- 第二部分（DATE_ADD / DATE_SUB 一族，本 PR）：`addSubDateFunctionClass`（`ADDDATE`、`DATE_ADD`、`SUBDATE`、`DATE_SUB` 四个名字）、它的 3 个签名类型 `builtinAddSubDateAsStringSig`、`builtinAddSubDateDatetimeAnySig`、`builtinAddSubDateDurationAnySig`（逐行版、向量版、`Clone`）、`baseDateArithmetical` 的全部方法以及 `addTime` / `getDateFrom*` / `getIntervalFrom*` 等 64 个函数，§6–§9。

本块的其余函数（NOW、DATE_FORMAT、STR_TO_DATE、TIMESTAMPDIFF 等）是后续部分，仍是 `blocked-by:D08.7`。

收敛检查（EXTRACT 部分）：`scripts/converge.py --block D08.7 --part <VS-Join functions.tsv 中 EXTRACT 的 13 行（builtin_time.go 与 builtin_time_vec.go 的 VSJ-10 行里名字含 Extract 的）> --item VSJ-10c`，matched 13/13，0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_time.rs`）。govec `cast` 领域新增 `extractbuild`（3,000 条）与 `mathclone` 的来源 `extractclone`（300 条）以及定向的 `extractyear0`（60 条），追加在原有记录之后。

收敛检查（两部分合计）：`python3 scripts/converge.py --block D08.7 --part specs/VS-Join/functions.tsv --item VSJ-10 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/expression/src/builtin_time.rs`：VSJ-10 中 D08.7 的 77 个 Go 函数（EXTRACT 13 个 + DATE_ADD / DATE_SUB 64 个，`builtin_time.go` 与 `builtin_time_vec.go`），matched 77/77，missing 0，extra 0，duplicated 0；L1 61 个、L2 16 个。govec `cast` 领域再追加 `dateaddbuild`（来源 `dateadd` 5,000 条、`dateaddedge` 80 条）与 `mathclone` 的来源 `dateaddclone`（300 条）。

## 1. 范围

| Go | Rust |
|---|---|
| `extractFunctionClass.getFunction`（`builtin_time.go:2588`） | `builtin_time.rs`：`ExtractFunctionClass`、`EXTRACT_CLASS`（2 个参数），在 `builtin_registry.rs` 中注册为 `extract` |
| 3 个签名的 `evalInt`、`Clone`（`builtin_time.go:2656-2748`） | 3 个 `#[eval_fn(Int)]` 函数体与 `SigDesc`（pb code：`ExtractDatetimeFromString` 6127、`ExtractDatetime` 6090、`ExtractDuration` 6091） |
| `builtinExtractDatetimeSig` 与 `builtinExtractDurationSig` 的 `vecEvalInt`、`vectorized`（`builtin_time_vec.go:1025-1103`） | 函数体的向量驱动（映射规则 M-EVAL）；`vectorized` 为 true |
| `builtinExtractDatetimeFromStringSig` 的 `vectorized`、`vecEvalInt`（`builtin_time_vec.go:184-222`） | `vectorized` 为 false；向量驱动是 `novec`（§2.3） |

结果类型与 Go 相同：`newBaseBuiltinFuncWithTp(.., ETInt, ..)`，BIGINT，flen 20（`MaxIntWidth`），decimal 0，`BinaryFlag`，charset `binary`，可为 NULL。`ExtractDatetimeNum`、`ExtractDurationNum`、`IsClockUnit`、`IsDateUnit`、`ParseDuration`、`ParseDatetime`、`GetFsp`（`pkg/types/time.go`，时间类型块 D01.3）此前已经移植，直接调用。

## 2. 设计

### 2.1 选签名（`getFunction`）

照 Go 移植（L1）：`args[0]`（单位）先包一层 `CAST(.. AS CHAR)`，然后在空行上求值一次（`chunk.Row{}`；NULL 时 Go 得到空串，既不是时钟单位也不是日期单位）。表达式改写器把语法分析得到的时间单位写成 VARCHAR 常量（`expression_rewriter.go:1653`），所以从 SQL 来的单位总是常量。

- 单位既是时钟单位又是日期单位（`DAY_MICROSECOND`、`DAY_SECOND`、`DAY_MINUTE`、`DAY_HOUR`）：按 `args[1]` 的求值类型选——DATETIME / TIMESTAMP 读成 DATETIME（`builtinExtractDatetimeSig`），DURATION 读成 TIME（`builtinExtractDurationSig`），其他（字符串、整数、实数、DECIMAL、JSON 等）读成字符串（`builtinExtractDatetimeFromStringSig`），并且把 `bf.args[1]` 类型的 decimal 原地设为 6（`builtin_time.go:2632`，见 §4 第 1 条）；
- 只是时钟单位：`args[1]` 读成 TIME（`builtinExtractDurationSig`）；
- 其余（日期单位、无效单位、NULL）：`args[1]` 读成 DATETIME（`builtinExtractDatetimeSig`）。无效单位在求值时由 `ExtractDatetimeNum` 报 `invalid unit <单位>`。

参数类型不符时由 `newBaseBuiltinFuncWithTp` 包 CAST（整数、字符串转 DATETIME / TIME 时的 warning 与错误随 CAST 的规则）。

### 2.2 逐行版

3 个函数体照 Go 移植（L1），参数按 Go 的顺序先求单位、再求 `args[1]`，遇 NULL 返回 NULL：

- `builtinExtractDatetimeSig`：`ExtractDatetimeNum(时间, 单位)`；
- `builtinExtractDurationSig`：`ExtractDurationNum(时长, 单位)`；
- `builtinExtractDatetimeFromStringSig`：单位必须是 `DAY_*` 之一（否则 Go `panic("Unexpected unit for extract")`，Rust 同样 `panic!`；单位是常量，构建时已经确定是 `DAY_*`，所以不可达）。先 `ParseDuration(串, GetFsp(串))`，出错就返回这个错误（不经 `HandleTruncate`，所以非法的串在任何 SQL 模式下都是错误）；得到 `ExtractDurationNum` 的结果后再 `ParseDatetime(串)`，失败就返回时长的结果；成功并且时、分、秒与时长相同、年份大于 0 时，改用 `ExtractDatetimeNum` 的结果（例如 `'2001-01-01 02:03:04'` 读成 DATETIME，`'01 02:03:04'` 读成 TIME）。

### 2.3 向量版

- `builtinExtractDatetimeSig`、`builtinExtractDurationSig`：Go 的 `vecEvalInt` 把两个参数整列求值，合并 NULL，逐行计算，任何一行出错就返回错误。这正是函数体的向量驱动（M-EVAL）。`builtinExtractDurationSig` 的向量版用 `args[1]` 声明的 fsp 构造时长（`builtin_time_vec.go:1093`），向量驱动也这样读 DURATION 列；fsp 不影响 `ExtractDurationNum` 的结果。
- `builtinExtractDatetimeFromStringSig`：`vectorized()` 返回 false（`builtin_time_vec.go:184`），所以这个节点和它上面的所有节点 `Vectorized()` 都是 false，`EvalExpr` 走逐行版；它的 `vecEvalInt`（把字符串参数当时间列读）在 v8.5.8 中不可达。照 CONV 的先例（D08.5 spec §3.2）写成 `novec`：向量驱动返回 `baseBuiltinFunc.vecEvalInt` 的错误，Rust 里没有一条 Go 记录检查不到的向量路径。govec 中这个签名的 `vec` 部分也是逐行求值的结果，逐条比对。

### 2.4 下推

Go 的 `scalarExprSupportedByTiKV`（`infer_pushdown.go:160`）不含 `ast.Extract`，EXTRACT 不下推到 TiKV，过滤条件留在 TiDB 的 Selection 中；`scalarExprSupportedByFlash`（`:377`）对 `ExtractDatetime`、`ExtractDuration` 返回 true（tidb-expr-pushdown 已照 Go 移植，行为不变）。`getSignatureByPB`（D08.3）的 3 个 pb code 不再是边界桩：重跑 `tools/expr-gen/gen_pb_sigs.py` 后桩从 302 个（CASE WHEN 合入后）减为 299 个。

## 3. 维护者已定

- **拆成两个 PR**（issue #714 允许）：先 EXTRACT（本 PR），再 DATE_ADD / DATE_SUB 一族。tracker 中的部分 `VSJ-10c` 一次登记全部 77 个函数，状态 in-progress，第二个 PR 合入后改为 done。
- **govec 放在 `cast` 领域**：与 LIKE / IN、CASE WHEN 相同，用 D08.5 第 1 批的 `arbuild` 记录形式（op 名 `extractbuild`），克隆记录用 `mathclone`。两个 Go 文件列为 `Files`；其余函数在 `cast_pending_d087.go` 中豁免（由 `func_blocks.tsv` 生成，DATE_ADD / DATE_SUB 一族写明属于 #714 的第二个 PR）。

## 4. 已知差异与边界

1. **`builtinExtractDatetimeFromStringSig` 原地修改参数类型的 decimal**（`builtin_time.go:2632`）：Go 改的是 `args[1]` 自己的 `*FieldType`。`args[1]` 本来就是字符串（没有包 CAST）时，它可能是与 schema 或其他引用共享的列或常量，Go 的修改其他持有者也看得到（例如同一列在选择列表中另一处的列元数据 decimal）；tidb-rs 用 `with_type_mut`，共享的节点先复制，其他持有者保留原来的类型。与 D08.1 spec §4、D08.8 spec §4.6、upstream-pitfall #104 是同一类（共享元数据不可变，N13）。只影响元数据，不影响 EXTRACT 的结果。
2. **单位在构建时于空行上求值**（`builtin_time.go:2594`）：单位不是常量时（例如列），Go 读空的 `chunk.Row` 会 panic。SQL 中的单位总是改写器生成的常量，到达不了；govec 只生成常量单位（包括 NULL 常量与整数常量）。
3. `builtinExtractDatetimeFromStringSig.vecEvalInt` 写成 `novec`（§2.3），Go 中不可达，没有行为差异。

## 5. 测试

- govec `cast` 领域（tracker `govec/domains/cast_zextract.go`）：
  - `extractbuild`（来源 `extract`，3,000 条）：单位是改写器形式的 VARCHAR 常量（20 个单位、小写或首字母大写、无效单位、NULL 常量、整数常量）；第二个参数是各种比较类型的列（有 / 无符号整数、DOUBLE、FLOAT、DECIMAL、多种 collation 的字符串、BIT / ENUM / SET、YEAR、DATE / DATETIME / TIMESTAMP、TIME、JSON、VECTOR）、时间与日期时间字符串列（合法与非法）、像日期时间的整数与 DECIMAL 列、常量、以及列到 DATETIME / DATE / TIME 的 CAST；构建方式 `NewFunctionBase` / `NewFunction` / `NewFunctionTryFold`，求值时关闭与打开向量化各一次。
  - `mathclone`（来源 `extractclone`，300 条）：克隆后交替求值原表达式和克隆。
  - `extractbuild`（来源 `extractyear0`，60 条，追加在最后）：定向记录，4 个 `DAY_*` 单位作用于 `'0000-01-01 10:11:12'`、`'0000-01-02 03:04:05.5'`、`'0000-00-00 10:11:12'`、`'0001-01-02 03:04:05'`，串分别是常量和 VARCHAR 列，固定 `builtinExtractDatetimeFromStringSig` 的年份检查（`builtin_time.go:2691`：DATETIME 读法的年份为 0 时保留 TIME 读法，例如 `DAY_SECOND` 得 101112、30405、101112、2030405）。去掉 `dt.year() > 0` 的变异在本地生成的向量上有 36 条记录不同（Lucky 评审 #790）。
  - 回放：`crates/expression/tests/govec_cast.rs`（`cast_math` 把 `extractbuild` 交给 `arbuild`）。
- 会话级测试 `extract_runs_on_new_stack_with_exact_rows_and_column_metadata`：选择列表中分别走到 3 个签名的 EXTRACT（`DAY` / `YEAR_MONTH` 读整数为 DATETIME，`MINUTE` 读整数为 TIME，`DAY_MINUTE` / `DAY_SECOND` 读整数转成的字符串），以及 WHERE 中的 EXTRACT（不下推，在 TiDB 中过滤），逐行比对结果、列元数据，并要求 warning 数为 0。
- `distsql_builtin::gen_tests`：pb 边界桩 299 个。
- 规划器的向量回放：以前在 `extract` 处返回 `blocked-by:D08.7` 的记录现在能构建并与 Go 比对：`govec_rewrite` 中 D08.7 的边界记录 20 → 18（0 differ），`govec_selectbuild`、`govec_findbest`、`govec_optdriver` 的 2 条仍停在其他时间函数，不变。
- `copr_eval_oracle`：EXTRACT 不能下推到 TiKV，不在覆盖的签名中，无变化。

## 6. 第二部分范围：DATE_ADD / DATE_SUB

| Go | Rust |
|---|---|
| `addSubDateFunctionClass` 与 `getFunction`（`builtin_time.go:3566-3961`） | `builtin_time.rs`：`AddSubDateFunctionClass { base, sub }`，`ADDDATE_CLASS`、`DATE_ADD_CLASS`、`SUBDATE_CLASS`、`DATE_SUB_CLASS`（3 个参数），在 `builtin_registry.rs` 中注册为 `adddate`、`date_add`、`subdate`、`date_sub` |
| `baseDateArithmetical` 与 `newDateArithmeticalUtil`（`:2752-2762`） | 无状态的 `BaseDateArithmetical`；Go 的正则 `^[+-]?[\d]+` 写成固定的匹配函数 `interval_regexp_find_string`（L2，`go-std` 标注） |
| `baseDateArithmetical` 的逐行方法 `getDateFrom*`、`getIntervalFrom*`、`intervalReformatString`、`intervalDecimalToString`、`add`、`addDate`、`sub`、`opDuration`、`addDuration`、`subDuration`（`:2763-3078`） | `impl BaseDateArithmetical` 的同名方法（L1） |
| 向量方法 `vecGetDateFrom*`、`vecGetIntervalFrom*`（`:3079-3465`） | 同名方法（L1），按 Go 的方式在自己的缓冲列上求参数 |
| 函数变量 `addTime`、`subTime`、`addDuration`、`subDuration`、`setAdd`、`setSub`、`getDateFrom*`、`vecGetDateFrom*`、`getIntervalFrom*`、`vecGetIntervalFrom*`（`:3466-3565`） | 同名自由函数（L1）；签名中的函数指针字段写成枚举 `DateArithGetDate`、`DateArithGetInterval` 与 `sub` 标志，存在 `SigExtra::DateArith(DateArithFns)` 中，`clone_from_base` 随签名复制（D08.1 spec §3.5 (a) 的字段读取，`glue` 标注） |
| 3 个签名类型的 `evalString` / `evalTime` / `evalDuration`、`Clone`、`vectorized`（`:3963-4125`） | 4 个 `#[eval_fn]` 函数体：`add_sub_date_as_string`（String）、`add_sub_date_datetime_any`（Time）、`add_sub_date_duration_any_as_datetime`（Time）、`add_sub_date_duration_any`（Duration） |
| 向量版 `vecEvalString` / `vecEvalTime` / `vecEvalDuration`（`builtin_time_vec.go:2786-2999`） | `ArgsFallback::OwnArgs` 的向量函数（Go 的向量版自己求参数，求值顺序与逐行版不同，见 §7.3），`vectorized` 为 true |

`builtinAddSubDateDurationAnySig` 在 Go 中是一个类型、两种结果：`getFunction` 按单位把结果设为 TIME（`evalDuration` / `vecEvalDuration`）或 DATETIME（`evalTime` / `vecEvalTime`）。Rust 的一个 `SigDesc` 只有一种求值类型，所以写成两个 `SigDesc`，名字都是 `builtinAddSubDateDurationAnySig`（第二个的 Rust 名是 `builtinAddSubDateDurationAnyAsDatetimeSig`）。

## 7. 第二部分设计

### 7.1 选签名（`getFunction`）

照 Go 移植（L1，`builtin_time.go:3573`）：

- 日期参数的求值类型：TIMESTAMP 读成 DATETIME，JSON 读成字符串，其余（含 INT / REAL / DECIMAL）保持原样；间隔参数：JSON 读成字符串，不是字符串 / DECIMAL / REAL 的都读成整数。
- 单位在空行上求值一次（与 EXTRACT 相同，SQL 中总是改写器生成的 VARCHAR 常量）。`IsClockUnit` / `IsDateUnit` / `IsMicrosecondUnit` 不分大小写；但 `unit == "SECOND"` 与 `unit != "DAY_MICROSECOND"` 两处比较区分大小写，照 Go 保留（小写的 `second` 不按 SECOND 取间隔的 fsp）。
- 结果类型：日期参数的类型是 DATE 时，非时钟单位得 DATE，时钟单位得 DATETIME；日期是 DURATION 时，日期单位（`DAY_MICROSECOND` 除外）得 DATETIME，否则得 TIME；日期是 DATETIME 时得 DATETIME；其余（字符串、整数、实数、DECIMAL）得 `VARCHAR`，flen 29（`MaxDatetimeFullWidth`），decimal 0。
- 结果 fsp：微秒单位为 6；否则为 `min(6, max(日期的 decimal, 间隔 fsp))`，间隔 fsp 只在单位是 `SECOND` 时不为 0（字符串、实数间隔为 6，其余取间隔类型的 decimal）。fsp 从包了 CAST 之后的参数类型读：`newBaseBuiltinFuncWithTp` 原地替换 `args[i]`（`builtin.go:190`），之后 Go 读的 `args` 已是包了 CAST 的参数；Rust 读 `bf.args`，结果相同。
- 28 种（日期求值类型 × 间隔求值类型 × 结果类型）组合各对应一个签名与 add / sub 两个 pb code，由 `setPbCodeOp`（`setAdd` / `setSub`）按实例设置；所有 `SigDesc` 的 `pb_code` 都是 0，pb code 只在实例上。
- 日期参数是 VECTOR（求值类型 `ETVectorFloat32`）时没有匹配的 `case`，Go 的 `sig` 为 nil，随后 `sig.setPbCode` 解引用 nil 而 panic；Rust 同样 `panic!`（§8 第 3 条）。

### 7.2 逐行版

4 个函数体照 Go 移植（L1），参数顺序与 Go 相同：先求单位，再求日期，再求间隔，任何一个为 NULL 就返回 NULL：

- `builtinAddSubDateAsStringSig.evalString`：日期 `InvalidZero`（月或日为零）时返回 NULL，并把 `Incorrect datetime value` 交给 `handleInvalidTimeError`（warning 或错误）；结果的微秒为 0 时 fsp 设为 0，否则为 6，结果是日期或日期时间的字符串（纯日期格式的字符串配日期单位仍得日期）。
- `builtinAddSubDateDatetimeAnySig.evalTime`：日期取 DATETIME，`timeOp` 后返回。
- `builtinAddSubDateDurationAnySig.evalDuration` / `evalTime`：日期取 TIME；结果是 DATETIME 时，先 `Duration.ConvertToTime`（取当天日期，读挂钟，§8 第 2 条；出错时返回 NULL 与该错误）再 `timeOp`。
- `addDate`：`AddDate` 的年、月、日、纳秒分量先取反（DATE_SUB），Go 的一元负号对 `MinInt64` 回绕，Rust 用 `wrapping_neg`；结果越界（`datetimeIsOverflow`）报 `ErrDatetimeFunctionOverflow`，经 `handleInvalidTimeError` 变成 warning 与 NULL 或错误。
- 间隔：字符串经 `intervalReformatString`（单位为单值时用正则取开头的整数；非法时按 `ErrTruncatedWrongVal`（`DECIMAL`）报 warning 或错误）；DECIMAL 按单位四舍五入或补小数位；整数、实数直接格式化。

### 7.3 向量版

Go 的向量版与逐行版的求值顺序不同，照 Go 移植：

- 单位只在空行上求一次（`b.args[2].EvalString(ctx, chunk.Row{})`）；`builtinAddSubDateAsStringSig.vecEvalString` 中单位为 NULL 时，Go 先 `result.ReserveString(n)` 再 `result.SetNulls(0, n, true)`，对 n > 0 的结果列 panic（字符串列没有固定长度的 NULL 位图可设）；Rust 同样 panic（govec 的向量 panic 记录两边一致）。
- 先求间隔列，再求日期列（逐行版是先日期后间隔），所以两个参数都出错时报的是间隔的错误；
- `builtinAddSubDateDurationAnySig.vecEvalTime`：`ConvertToTime` 出错时把该行设为 NULL，但仍调用 `timeOp`（Go 没有 `continue`），照 Go 保留；
- `vecGetIntervalFromDecimal` 在单值单位下逐行重新求 `args[1]`（`b.args[1].EvalDecimal(ctx, input.GetRow(i))`），照 Go 保留；
- `vecGetIntervalFromString` 把缓冲列的字节直接当作字符串传给 `intervalReformatString`（Go 的 `buf.GetString(i)` 不复制），见 §8 第 1 条。

### 7.4 下推

`scalarExprSupportedByTiKV`（`infer_pushdown.go:208`）含 `DateAdd`、`AddDate`、`DateSub`、`SubDate`，所有签名都能下推到 TiKV；`scalarExprSupportedByFlash`（`:356-364`）只认 `AddDateDatetimeInt`、`AddDateStringInt`、`AddDateStringReal` 与对应的 SubDate（tidb-expr-pushdown 已照 Go 移植，行为不变）。`getSignatureByPB`（D08.3，`distsql_builtin.go:909-973`）的 56 个 `AddDate*` / `SubDate*` pb code 调用 `addSubDateFunctionClass{ast.AddDate / ast.SubDate, ...}.getFunction(ctx, args)` 再 `setPbCode`：`distsql_builtin.rs` 中 `Ctor::AddSubDate { sub }` 在查 `SigDesc` 之前调用 `ADDDATE_CLASS` / `SUBDATE_CLASS` 的 `get_function`，然后 `set_pb_code`，不再是边界桩；重跑 `tools/expr-gen/gen_pb_sigs.py` 后 pb 边界桩从 299 个减为 243 个。

## 8. 第二部分已知差异与边界

1. **向量版的 `Truncated incorrect DECIMAL value` warning 读到池化缓冲区的字节**（Go 的内存别名，`builtin_time.go:2875-2905` `intervalReformatString` 与 `:3277-3303` `vecGetIntervalFromString`）：Go 的向量版从对象池取缓冲列，把列中的字节当作 Go 字符串（不复制）传下去，warning 的参数在 `SHOW WARNINGS` 时才格式化，那时缓冲列已经还回池中并被后面的求值覆盖，所以 Go 显示的串可能是别的行或别的表达式的字节。Rust 显示的是当行的间隔串。与 DOUBLE 的池化 warning（裁定 R7，#97，映射规则 M-POOL）是同一类；govec 两边都把向量路径中这条 warning 的参数记为 `'<pooled>'`，逐行路径照常比对。已按 CLAUDE.md 规则 6 写入 `docs/testing/rulings.toml`，upstream-pitfall issue #800 中给出 v8.5.8 的复现方法；负责人 2026-12-08 决定不单列裁定，把裁定 R7 扩大到覆盖这条 DECIMAL 文案（原 R57 并入 R7，编号不复用）。
2. **TIME 日期配日期单位读挂钟**（`builtin_time.go:4075-4098`，`Duration.ConvertToTime` 取当天日期）：结果随运行的日期变化。govec 把这类表达式（DURATION 日期、DATETIME 结果）非 NULL 的逐行与向量结果都记为 `<clock>`（NULL、错误与 warning 照常比对），生成器不用 TIME 常量（构建时折叠会取生成当天的日期），间隔避开在今天附近某天才溢出的值。会话级测试也不用这个组合。
3. **VECTOR 日期 panic**（§7.1）：Go 的 nil 签名在 `setPbCode` 时 panic，Rust 照样 panic，不改成错误。SQL 中 `DATE_ADD(vec_col, ...)` 会使 Go TiDB 的这条语句 panic（被会话恢复为错误），Rust 相同。
4. **`builtinAddSubDateDurationAnySig` 的另一种求值方法不可达**：结果是 TIME 的实例上 Go 的 `evalTime`、结果是 DATETIME 的实例上 Go 的 `evalDuration` 只有类型不符的调用者才会走到，v8.5.8 中没有这样的调用者；Rust 的两个 `SigDesc` 各只有一种求值类型（§6），没有行为差异。

## 9. 第二部分测试

- govec `cast` 领域（tracker `govec/domains/cast_zdateadd.go`，追加在 EXTRACT 的记录之后，原有记录不变）：
  - `dateaddbuild`（来源 `dateadd`，5,000 条）：名字是四个之一；单位是改写器形式的 VARCHAR 常量（全部单位，小写或首字母大写，无效单位，NULL 常量，整数常量）；日期是各种比较类型的列、日期 / 日期时间 / 时间字符串列（合法、非法、零日期）、像日期时间的整数 / DOUBLE / DECIMAL 列、DATE / DATETIME / TIMESTAMP / TIME 列、JSON 列、列到时间类型的 CAST、常量；间隔是有 / 无符号整数、DOUBLE、DECIMAL、VARCHAR（单值与复合格式，合法与非法）、JSON、DATETIME / TIME 列，或这些类型的常量，或 NULL；SQL 模式含 `NO_ZERO_DATE` 与严格模式、截断错误级别；构建方式 `NewFunctionBase` / `NewFunction` / `NewFunctionTryFold`，求值时关闭与打开向量化各一次。
  - `dateaddbuild`（来源 `dateaddedge`，80 条）：定向记录，4 个名字 × 20 个单位，日期为 DATETIME(6) 列的边界值（0 年、1 年、9999-12-31 23:59:59.999999、月末、闰日、1000 年），间隔为 VARCHAR 列（溢出、0 年结果、负的复合间隔、不能解析的串）。
  - `mathclone`（来源 `dateaddclone`，300 条）：克隆后交替求值原表达式和克隆（不用 TIME 日期：挂钟；只用数值间隔：池化 warning）。
  - 回放：`crates/expression/tests/govec_cast.rs`（`cast_math` 把 `dateaddbuild` 交给 `cast_arith::arbuild`，并传入 §8 第 1、2 条的两个屏蔽规则）。本地生成的 amd64 向量（只用于本地验证，不提交）全部回放通过：5,380 条 DATE_ADD 记录，其中 57 条向量 panic 两边一致，142 条按 `<clock>` 屏蔽，235 条屏蔽了池化 warning 参数。正式向量由 tracker CI 生成后提交，在那之前 tracker 的 `TestDomains/cast` 报 stale。
- 会话级测试 `date_add_runs_on_new_stack_with_exact_rows_and_column_metadata`：选择列表中走到 3 个签名类型的 DATE_ADD / DATE_SUB / ADDDATE / SUBDATE（字符串与整数日期得 VARCHAR(29)；DATETIME 日期得 DATETIME，`INTERVAL id + 0.5 SECOND` 得 DATETIME(1)；DATE 日期配月单位得 DATE；TIME 日期配分钟单位得 TIME），逐行比对结果与列元数据（类型、长度、decimal、flag、charset），NULL 日期得 NULL，无效日期串得 NULL 与每行一条 `Incorrect datetime value: '2020-13-1'` warning（`checkMonthDay` 用 `%d-%d-%d` 写日期）。
- `distsql_builtin::gen_tests`：pb 边界桩 243 个。
- 规划器的向量回放：以前停在 DATE_ADD / DATE_SUB 的记录现在能构建并与 Go 比对：`govec_rewrite` 中 D08.7 的边界记录 18 → 14；`govec_selectbuild`、`govec_findbest`、`govec_optdriver` 中窗口 `RANGE INTERVAL` 边界的 2 条记录不再停在 D08.7，前两者分别多出 2 条精确比对的 `R29` 记录（2,547 → 2,549）与 2 条停在窗口的 `ExhaustPhysicalPlans`（D10.3，52 → 54）。规划器单元测试 `window_range_compound_decimal_interval_uses_decimal_date_func` 的完整构建现在成功。
- `copr_eval_oracle`：时间函数不在覆盖的函数族中（`COVERED_FAMILIES`），78 个可下推的时间签名都未覆盖，无新的不一致，`rulings_pushdown.tsv` 不变。

## 所用 ID

- D01.3：时间类型（`pkg/types/time.go`）；D08.1：表达式框架；D08.3：表达式下推（pb）；D08.5：算术与数学函数；D08.7：时间函数；D08.8：CAST 函数；D10.3：物理计划枚举（`ExhaustPhysicalPlans`）。
- N13：共享元数据只读的基础设计；M-EVAL：内置函数一份函数体、两种驱动的映射规则；M-ERRVAL：Go 的（值，错误）返回写成 `Result` 的映射规则；M-POOL：池化缓冲区别名的映射规则；R7：池化缓冲区 warning 的裁定（DOUBLE 文案与本部分的 DECIMAL 文案）；R29：规划器向量的精确比对记录。
- VS-Join：连接垂直切片；VSJ-10：其表达式函数工作项；VSJ-10c：本工作项（EXTRACT 与 DATE_ADD / DATE_SUB，#714）。
- L1 / L2：逐行移植 / 改写移植（来源标注等级）；upstream-pitfall：Go 本身问题的 issue 标签。
