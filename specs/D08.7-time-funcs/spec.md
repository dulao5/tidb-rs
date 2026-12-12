# D08.7 时间函数：spec

状态：已合并部分（工作项"EXTRACT 与 DATE_ADD / DATE_SUB 表达式函数"，#714）占全部 559 个 Go 函数中的 77 个，见 §1–§9：

- 第一部分（EXTRACT，#790）：`extractFunctionClass` 与 3 个签名 `builtinExtractDatetimeFromStringSig`、`builtinExtractDatetimeSig`、`builtinExtractDurationSig`（逐行版、向量版、`Clone`），13 个 Go 函数、3 个 PB 签名，§1–§5。
- 第二部分（DATE_ADD / DATE_SUB 一族，#714 第二个 PR）：`addSubDateFunctionClass`（`ADDDATE`、`DATE_ADD`、`SUBDATE`、`DATE_SUB`）、3 个签名类型 `builtinAddSubDateAsStringSig`、`builtinAddSubDateDatetimeAnySig`、`builtinAddSubDateDurationAnySig`（含向量版与 `Clone`）、`baseDateArithmetical` 与相关辅助函数，64 个 Go 函数、56 个 PB 签名，§6–§9。

收尾部分（§10–§21）：按周报集成测试回退语句数从高到低拆成 8 个切片 `TIME1`–`TIME8`，覆盖全部剩余 **56 个函数类（482 个 Go 函数：96 个签名结构体、29 个自由辅助函数）**、继承自 D08.12 的 **`P1-1`（`pkg/expression/util.go:timeZone2int`）** 以及 D08.3 第 2 部分中剩余的 **86 个 PB 边界桩**（全块合计 559 个 D08.7 函数 + 1 个继承函数、145 个 PB 签名，清零 D08.7 边界桩）。

收敛检查（EXTRACT 部分）：`scripts/converge.py --block D08.7 --part <VS-Join functions.tsv 中 EXTRACT 的 13 行（builtin_time.go 与 builtin_time_vec.go 的 VSJ-10 行里名字含 Extract 的）> --item VSJ-10c`，matched 13/13，0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_time.rs`）。govec `cast` 领域新增 `extractbuild`（3,000 条）与 `mathclone` 的来源 `extractclone`（300 条）以及定向的 `extractyear0`（60 条），追加在原有记录之后。

收敛检查（#714 两部分合计）：`python3 scripts/converge.py --block D08.7 --part specs/VS-Join/functions.tsv --item VSJ-10 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/expression/src/builtin_time.rs`：VSJ-10 中 D08.7 的 77 个 Go 函数（EXTRACT 13 个 + DATE_ADD / DATE_SUB 64 个，`builtin_time.go` 与 `builtin_time_vec.go`），matched 77/77，missing 0，extra 0，duplicated 0；L1 61 个、L2 16 个。govec `cast` 领域再追加 `dateaddbuild`（来源 `dateadd` 5,000 条、`dateaddedge` 80 条）与 `mathclone` 的来源 `dateaddclone`（300 条）。

收敛检查（全块完成目标）：全块共 559 个 D08.7 Go 函数（`builtin_time.go` 353 个、`builtin_time_vec.go` 146 个、`builtin_time_vec_generated.go` 60 个）+ `P1-1` `timeZone2int`（D08.12），全部分配给 `crates/expression/src/builtin_time.rs`、`builtin_time_*.rs` 与 `util.rs`，无省略、无重复，`timefuncs` govec 领域与 `cast_pending_d0812.go` 全部覆盖或正式豁免，`D08.7` 进入 `blocks_done.tsv`。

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

## 10. 全局架构、全量清点与模块布局

### 10.1 全量 Go 函数与 PB 签名清点

依据 tracker `data/func_blocks.tsv` 与 `crates/expr-pushdown/src/distsql_builtin_gen.rs`，D08.7 的全部 Go 函数分布在三个 Go 文件中，共 **559** 个（`builtin_time.go` 353 个、`builtin_time_vec.go` 146 个、`builtin_time_vec_generated.go` 60 个）；`getSignatureByPB`（表达式下推 D08.3 第 2 部分）中属于 D08.7 的 PB 签名共 **145** 个。已合入的 `#714` 覆盖了 2 个函数类（77 个 Go 函数、59 个 PB 签名），其余 **56 个函数类（482 个 Go 函数：59 个函数类方法、394 个签名方法、29 个自由辅助函数）**与 **86 个 PB 签名**、外加继承自 D08.12 表达式工具块的 **`P1-1`（`pkg/expression/util.go:timeZone2int`）**，按周报集成测试（integrationtest）回退 SELECT / EXPLAIN 语句数从高到低拆为 8 个切片（`TIME1`–`TIME8`），每个 PR 对应一个内聚的函数族：

| 切片 | Rust 模块（`crates/expression/src/`） | 函数族（Go `functionClass`） | 函数类数 | 签名数 | 自由辅助数 | `builtin_time.go` | `builtin_time_vec.go` | `builtin_time_vec_generated.go` | Go 函数合计 | 消除 PB 桩数 | 主要解封集成测试语句 |
|---|---|---|--:|--:|--:|--:|--:|--:|--:|--:|---|
| 已合入（#790/#714） | `builtin_time.rs` | `extractFunctionClass`、`addSubDateFunctionClass` | 2 | 6 | 36 | 64 | 13 | 0 | 77 | 59 | `EXTRACT`、`DATE_ADD`/`DATE_SUB`/`ADDDATE`/`SUBDATE` |
| `TIME1` | `builtin_time_literals.rs` | `dateLiteral`、`timeLiteral`、`timestampLiteral`（+ 建 `timefuncs` govec 域与非 UTC CI） | 3 | 3 | 1 | 10 | 6 | 0 | 16 | 0 | 99（第 1 阻塞项：类型化字面量 `TIMESTAMP/DATE/TIME '...'`） |
| `TIME2` | `builtin_time_format.rs` | `strToDate`、`dateFormat`、`timeFormat`、`getFormat` | 4 | 6 | 1 | 19 | 13 | 0 | 32 | 6 | 68+（第 2 `str_to_date` 47 + 第 5 `date_format` 21 + `time_format`/`get_format`） |
| `TIME3` | `builtin_time_parts.rs` | `dayName`、`monthName`、`year`、`month`、`dayOfMonth`、`dayOfWeek`、`dayOfYear`、`weekDay`、`weekOfYear`、`quarter`、`hour`、`minute`、`second`、`microSecond`、`date`、`time` | 16 | 16 | 0 | 51 | 35 | 0 | 86 | 16 | 第 3 `dayname`（33）+ `year`、`month`、`date`、`day` 等 Top 15 项 |
| `TIME4` | `builtin_time_tz.rs` + `util.rs` | `unixTimestamp`、`fromUnixTime`、`convertTz`（+ **`P1-1` `timeZone2int`**） | 3 | 6 | 5（+1 `D08.12`） | 22 | 12 | 0 | 34（+1 `P1-1`） | 5 | 第 4 `unix_timestamp`（30）+ `from_unixtime`、`convert_tz` |
| `TIME5` | `builtin_time_arith.rs` | `timestampAdd`、`timestampDiff`、`timestamp`、`dateDiff`、`fromDays`、`toDays`、`toSeconds`、`lastDay` | 8 | 9 | 3 | 30 | 18 | 0 | 48 | 7 | `timestampadd`、`timestampdiff`、`datediff`、`to_days`、`last_day` 等 |
| `TIME6` | `builtin_time_addsub.rs` | `addTime`、`subTime`、`timeDiff` | 3 | 30 | 9 | 73 | 0 | 60 | 133 | 30 | `addtime`/`subtime`、`timediff`（完整覆盖 `builtin_time_vec_generated.go`） |
| `TIME7` | `builtin_time_week.rs` | `makeDate`、`makeTime`、`periodAdd`、`periodDiff`、`secToTime`、`timeToSec`、`week`、`yearWeek` | 8 | 10 | 3 | 32 | 21 | 0 | 53 | 10 | `week`、`yearweek`、`makedate`、`maketime`、`sec_to_time` 等 |
| `TIME8` | `builtin_time_clock.rs` | `now`、`currentDate`、`currentTime`、`utcDate`、`utcTime`、`utcTimestamp`、`sysDate`、`tidbParseTso`、`tidbParseTsoLogical`、`tidbBoundedStaleness`、`tidbCurrentTso` | 11 | 16 | 7 | 52 | 28 | 0 | 80 | 12 | `now`、`curdate`、`curtime`、`utc_*`、`sysdate`、`tidb_*` + 块收尾 |
| **剩余小计（`TIME1`–`TIME8`）** | — | — | **56** | **96** | **29（+1）** | **289** | **133** | **60** | **482（+1）** | **86** | Top 5 占 218 条；Top 15 占 289 条；全量约 314 条 |
| **D08.7 全块总计** | — | — | **58** | **102** | **65** | **353** | **146** | **60** | **559** | **145** | 清零 D08.7 全部未移植函数与 PB 边界桩 |

注：56 个函数类中仅有 3 个带辅助方法（合计 59 个函数类方法：`convertTzFunctionClass.getDecimal`、`strToDateFunctionClass.getRetTp`、`timeDiffFunctionClass.getArgEvalTp`，加上 56 个 `getFunction`）。96 个签名结构体合计 394 个方法（见 `TIME1`–`TIME8` 明细）。

### 10.2 Rust 顶层模块约束（D08.3 扫描规则）与文件职责

`tools/expr-gen/gen_pb_sigs.py:83-91` 与 `crates/expr-pushdown/src/distsql_builtin.rs:541-589` 的 `scan_expression_sigs()` **只扫描 `crates/expression/src/` 目录第一层的 `*.rs` 文件**（不递归子目录），匹配行首 `^\s*\w*sig!\(\s*(builtin\w+)` 与 `^pub static (builtin\w+): SigDesc`。若放到 `crates/expression/src/builtin_time/*.rs` 子目录中，签名生成器与 CI 测试 `distsql_builtin::gen_tests::ported_is_up_to_date` 会漏扫，导致 PB 下推表缺失或校验失败。

因此 8 个切片的新签名全部放在顶层模块 `crates/expression/src/builtin_time_*.rs` 中，共享辅助与 `P1-1` 按单译本原则（`scripts/check_one_translation.py`）唯一安放如下：

- `crates/expression/src/builtin_time.rs`：保留已有 `EXTRACT` 与 `DATE_ADD`/`DATE_SUB`（§1–§9），同时作为跨切片 `pub(crate)` 共享 Go 辅助函数的唯一宿主：
  - `TIME1` 放入 `is_duration`（`// go: isDuration L1`，`TIME '...'`、`TIMESTAMP(...)`、`ADDTIME`、`SUBTIME` 共用，只写一处 `// go:` 标注）；
  - `TIME2` 放入 `get_expression_fsp`（`// go: getExpressionFsp L1`，`STR_TO_DATE`/`TIME`/`TIMEDIFF`/`ADDTIME`/`SUBTIME` 共用）；
  - `TIME4` 放入 `get_time_zone`（`// go: getTimeZone L1`）与 `convert_time_to_mysql_time`（`// go: convertTimeToMysqlTime L1`）。
- `crates/expression/src/builtin_time_literals.rs`（`TIME1`）、`builtin_time_format.rs`（`TIME2`）、`builtin_time_parts.rs`（`TIME3`）、`builtin_time_tz.rs`（`TIME4`）、`builtin_time_arith.rs`（`TIME5`）、`builtin_time_addsub.rs`（`TIME6`）、`builtin_time_week.rs`（`TIME7`）、`builtin_time_clock.rs`（`TIME8`）：每个模块文件头标注 `//! go-file: pkg/expression/builtin_time.go` 与对应的 `builtin_time_vec.go` 或 `builtin_time_vec_generated.go`。
- `crates/expression/src/util.rs`：在 `TIME4` 放入 `P1-1` `pub fn time_zone2int(tz: &str) -> i32`（`// go: timeZone2int L1`，保留 D08.12 `pkg/expression/util.go` 原属）。
- `crates/expression/src/builtin_registry.rs`：在 `PORTED_FUNCTION_CLASSES` 中逐切片注册新增函数名（含多别名映射到同一 Go `functionClass` 的 `DAY`/`DAYOFMONTH`、`CURDATE`/`CURRENT_DATE`、`CURTIME`/`CURRENT_TIME`、`NOW`/`CURRENT_TIMESTAMP`/`LOCALTIME`/`LOCALTIMESTAMP`，56 个剩余类对应 62 条新注册项，与原有 5 条合计 67 条）。

### 10.3 碰撞边界与协作约束

- **禁止修改的文件与区域**：本系列 PR **不得修改** `pkg/expression/builtin_string.go`、`builtin_control.go`、`builtin_info.go` 对应的 Rust 模块（以及 IndexMerge，以上均由 Nora 负责），亦**不得修改** `crates/expression/tests/vectors/v8.5.8/*/{cast,expr}.jsonl.gz` 与 `govec/domains/cast*.go`（除 `cast_pending_d087.go`、`cast_pending_d0812.go`、`cast_pending.go:33-34` 与 `expr_pending.go:77` 的文本豁免理由维护外），彻底避免与并行 PR 的二进制冲突。
- **双仓同名分支规范**：每个切片使用配对的 `tidb-rs-tracker` 与 `tidb-rs` PR，采用相同分支名；所有 `amd64` / `arm64` `.jsonl.gz` 向量一律由 `tidb-rs-tracker` CI 生成 artifact 取得，禁止把本地 `arm64` 向量重标为 `amd64`。

---

## 11. 专用 `govec` `timefuncs` 领域与多时区 CI 策略

### 11.1 `timefuncs` 与 `cast` 领域的共存机制

核对 `tidb-rs-tracker/govec/coverage_test.go:178-250` 与 `govec/domains/cast.go:75-85`：
1. `cast` 领域仅在 `Blocks` 中列出了 `["D08.8", "D08.2", "D08.1", "D08.4", "D08.5", "D08.12"]`，**并不包含 `"D08.7"`**；它只是把 `builtin_time.go` 与 `builtin_time_vec.go` 加进 `Files` 以覆盖已移植的 `EXTRACT` 和 `DATE_ADD`/`DATE_SUB`。
2. `TestBlockCoverage` 要求 `Blocks` 列出的块中每个函数被某个领域的 op 覆盖或豁免；同一块可以跨领域（或由专用领域接管）。因此新建 **`govec/domains/timefuncs.go`**（`Name: "timefuncs"`、`Blocks: []string{"D08.7"}`、`Gzip: true`），配对 Rust 测试 `crates/expression/tests/govec_timefuncs.rs`（读取 `crates/expression/tests/vectors/v8.5.8/{amd64,arm64}/timefuncs.jsonl.gz`），即可 **完全不改 `cast.jsonl.gz`**。
3. **已有 77 个函数（EXTRACT + DATE_ADD/DATE_SUB）与 `cast_pending_d087.go` 的处理**：
   - 在 `timefuncs` 的 `Exempt`（`timefuncs.Exempt`）中，这 77 个函数写为 `"covered by the cast domain (tidb-rs#714)"`——注意 `reasonProblems`（`coverage_test.go:88-112`）在 `D08.7` 收尾加入 `data/blocks_done.tsv` 后，禁止豁免理由中出现 `"D08.7"`（除非后接 ` spec`/` plan`）或裸写的 `"part N"` / `"batch N"`；写 `"covered by the cast domain (tidb-rs#714)"` 既不触犯规则，也清晰可审计。
   - 在 `govec/domains/cast_pending_d087.go`（仍受 `cast.Files` 检查）中，当各切片迁出时将未在 `cast` 中直接测试的函数（以及已移交 `timefuncs` 的函数）的说明改为 `"covered by the timefuncs domain (D08.7 spec §11)"`——**必须**让 `"D08.7"` 后紧跟 `" spec"` 以匹配 `citationRe`（`^ (spec|plan)\b`，`coverage_test.go:67-102`），不可写 `specs/D08.7-time-funcs/spec.md`（`/` 与 `-` 为非词字符会导致 `blockIDRe` 命中 `D08.7` 而后续 `-time-funcs` 不匹配 `citationRe`，在 `D08.7` 进入 `blocks_done.tsv` 时触发全部 422 条报错）。
   - 同时在 **`TIME3`** 移植 `DAYNAME` 后，同步更新 `govec/domains/cast_pending.go:33-34`（`CanImplicitEvalInt`、`CanImplicitEvalReal`）与 `govec/domains/expr_pending.go:77`（`implicitEvalReal`）中含裸 `"D08.7"` 的豁免说明，改为 `"ported (...): replayed by the timefuncs domain through DAYNAME (D08.7 spec §12.1)"`（不碰 `cast.jsonl.gz` / `expr.jsonl.gz`），防止 `TIME8` 将 `D08.7` 写入 `blocks_done.tsv` 时触发 `refers to block D08.7, which is done: stale`。
   - `TIME1` 建立骨架与首批 `litbuild`/`timeclone` 记录时，`timefuncs` 对 `TIME2`–`TIME8` 尚属 `D08.7` 后续切片的函数暂放 `timefuncs_pending.go`（`later part of D08.7, planned in specs/D08.7-time-funcs/tasks.md`，`D08.7` 未进入 `blocks_done.tsv` 前合法），每合入一个切片便从 `timefuncs_pending.go` 移入 `timefuncsCoverage` 对应 op，至 `TIME8` 清空并把 `D08.7` 写入 `blocks_done.tsv`。
4. **`P1-1`（`timeZone2int`，D08.12）的覆盖规则**：`coverage_test.go:198-205` 校验某领域的 `GoFuncs` 只能引用该领域 `Blocks` 或 `Files` 中的函数，而 `"D08.12"` 不在 `timefuncs.Blocks` 内。因此 **不能** 把 `timeZone2int` 放进 `timefuncsCoverage["..."].GoFuncs`；应在 `TIME4` 移植后更新 `govec/domains/cast_pending_d0812.go:54`，改为 `"ported (tidb-rs crates/expression/src/util.rs): unit test convert_tz_and_time_zone2int_offsets and replayed by the timefuncs domain through ConvertTz"`（与同文件中 `ConstructPositionExpr`、`ParamMarkerExpression` 的跨领域回放写法完全一致，不碰 `cast.jsonl.gz`）。

### 11.2 记录格式与回放结构

`timefuncs` 直接沿用 `cast` 域已验证的记录格式与上下文编码（复用 `castCtx`、`evInput`、`evExprs`、`sfDump` 与 Rust 侧 `crates/expression/tests/cast_arith` / `cast_eval` 共用辅助代码提取为公共 test helper）：
- 按切片拆 op 名（均使用与 `arbuild` 相同的构建+双驱动求值结构）：`litbuild`（`TIME1`）、`fmtbuild`（`TIME2`）、`partbuild`（`TIME3`）、`tzbuild`（`TIME4`）、`arithbuild`（`TIME5`）、`addsubbuild`（`TIME6`）、`weekbuild`（`TIME7`）、`clockbuild`（`TIME8`），以及统一的 `timeclone`（等价 `mathclone`，测试 `Clone()` 后原表达式与克隆体在 `EvalState` / `Location` / `SigExtra` 下交替求值）。
- 对需要覆盖不同 `StmtSafeTS` / `tidb_current_ts` / `TxnScope` 的 `TiDBBoundedStaleness` 与 `TiDBCurrentTso`（`TIME8`），在 `ctx` 数组或独立 `tsobuild` op 中扩展可选的 `[startTs, minSafeTs, txnScope]` 字段，Go 与 Rust 两端同构构建模拟 `KVStorePropProvider` 与 `ExprSessionVars`。

### 11.3 确定性时区设计与 `TZ=America/Sao_Paulo` CI 检查

**为什么必须防主机 `time.Local` 泄漏**：tracker CI 生成向量运行在固定环境（通常 UTC），而本地与 CI 会额外测试夏令时（DST）跨度复杂的非 UTC 时区 `TZ=America/Sao_Paulo`（历史上存在 1931–2019 年反复夏令时、1900s 亚秒/LMT `-03:06:28` 偏移、以及 `America/Sao_Paulo` 春季跳过 `00:00:00` 午夜这一 MySQL/Go 高危 DST gap）。经对 `builtin_time.go` 与 `builtin_time_vec.go` 全量审计，真正读取过程级 `time.Local` 的只有 4 处：

1. `builtinTimestampAddSig.evalString` / `vecEvalString`（`builtin_time.go:6294-6297` 包级 `minDatetimeInGoTime`/`maxDatetimeInGoTime`、`6389` 与 `vec:1723` `arg.GoTime(time.Local)`）：Go 用进程 `time.Local` 而非 `ctx.Location()` 做边界与 `GoTime` 转换。若向量输入包含 0001 年、9999 年或巴西历史 DST 跳变点/夏令时切换日（在 `America/Sao_Paulo` 会 `GoTime` 报 DST gap 错误或 `nanosecond` 偏移导致 `validAddTime` 差异），同一条 `timefuncs` 向量在 `UTC` 与 `TZ=America/Sao_Paulo` 下结果就会不一致！
2. `builtinTidbParseTsoSig.evalTime` / `vecEvalTime`（`builtin_time.go:6708-6710` 与 `vec:803-805`）：`oracle.GetTimeFromTS` 返回 `time.Local` 的 `time.Time`，再经 `FromGoTime` + `ConvertTimeZone(time.Local, location(ctx))`。通常二者抵消，但若 TSO 物理时间恰好落在 `time.Local` 的秋季回拨重叠区间（ambiguous overlap，如圣保罗二月某个 `01:xx`），`FromGoTime` 丢失 zone 偏移信息，导致 `ConvertTimeZone` 歧义解析偏移 1 小时！
3. `builtinConvertTzSig.convertTz`（`builtin_time.go:5258, 5276`）：`"SYSTEM"` 映射为 `time.LoadLocation("Local")`。
4. `getTimeZone(ctx)`（`builtin_time.go:4620-4622`）：仅当 `location(ctx) == nil` 时回退 `time.Local`（`exprstatic` / `sessionexpr` 正常均有非空 `Arc<Location>`）。

依据 `govec/domains/table.go:699-701` 已确立的先例：
- **原则 1（`govec` 生成器无关宿主 `time.Local`）**：`timefuncs` 所有算子向量统一显式设定 `ctx.Location`（覆盖 `UTC`、`FixedZone`、典型偏移 `+08:00`/`-03:00` 与关键 IANA 名如 `"America/Sao_Paulo"`、`"America/New_York"`、`"Asia/Shanghai"`；在 `FromUnixTime` / `UnixTimestamp` / `Now` / `CurrentTime` / `CurrentDate` / `ConvertTz` 中专门构造 `"America/Sao_Paulo"` 夏令时 `2018-11-04 00:30:00` gap 与 `2019-02-17 00:30:00` overlap 测试！），**不在 `govec` 随机向量里使用** `CONVERT_TZ(..., 'SYSTEM', ...)`、**不在 `TIMESTAMPADD` 向量中使用** 0001/9999 年极值或巴西历史上无定义的 LMT/DST 午夜 gap 点（改在受控年代/非 gap 日期测计算与溢出，在 1938-2038 之外仅针对无 `time.Local` 依存或与 UTC 同向偏移的点），并避开 `TIDB_PARSE_TSO` 在主要 IANA 历史 DST 重叠 1 小时窗口内的 TSO，从而保证同一份 amd64/arm64 `timefuncs.jsonl.gz` 在 `UTC` 与 `TZ=America/Sao_Paulo` 下 **100% 字节级一致通过**。
- **原则 2（专设 CI 非 UTC 时区步骤 + Rust 单元测试补齐 `time.Local` 语义）**：在 `.github/workflows/ci.yml` 中紧随 `govec_table` / `govec_pointget` / `govec_fastplan_uidx`（第 139–153 行），自 **`TIME1`** 起新增 Linux 下的 `TZ: America/Sao_Paulo` 必跑步骤：
  ```yaml
  - name: test (govec_timefuncs + tz_local, non-UTC TZ)
    if: runner.os == 'Linux'
    env:
      TZ: America/Sao_Paulo
    run: |
      cargo test --locked -p tidb-expression --test govec_timefuncs
      cargo test --locked -p tidb-expression builtin_time
  ```
  并在 `TIME4`、`TIME5`、`TIME8` 中编写显式 Rust 单元测试（按运行期 `tidb_base::gostd::time::local()` 验证行为，保证在 `UTC` 和 `TZ=America/Sao_Paulo` 两个环境下都能独立断言并通过）：`"SYSTEM"` 时区、`get_time_zone` 空指针回退、`TimestampAdd` `min_datetime_in_go_time`/`max_datetime_in_go_time` 与巴西 DST gap（当 `TZ=America/Sao_Paulo` 时 `arg.go_time(&local())` 返回 `ErrTimestampInDSTTransition` 并记为 warning + NULL，`builtin_time.go:6389-6394`）、以及 `TidbParseTso` 的 `convert_time_zone(&local(), &location(ctx))`。
- **关于 `TZif` / 操作系统 tzdata**：`tidb_base::gostd::time::load_location`（`crates/base/src/gostd/time/zoneinfo.rs:634-663`）在 Linux/macOS 直接读取系统 tzdata；对 `ConvertTz` 的标准主要 IANA 名（`"UTC"`、`"Asia/Shanghai"`、`"America/Sao_Paulo"`、`"America/New_York"` 等），Ubuntu 24.04 runner 与 macOS 均内置。如遇到历史小城/废弃别名差异，固定采用 `time` 领域已验证兼容的核心 IANA 列表与 `fixed_zone`。

### 11.4 确定性时钟与 `<clock>` 屏蔽规则

- **语句级时间戳函数（不读系统挂钟，完全确定性）**：`NOW`、`CURRENT_TIMESTAMP`、`LOCALTIME`、`LOCALTIMESTAMP`、`CURDATE`、`CURRENT_DATE`、`CURTIME`、`CURRENT_TIME`、`UTC_DATE`、`UTC_TIME`、`UTC_TIMESTAMP`、`UNIX_TIMESTAMP()`（0 参数）。它们全部调用 `getStmtTimestamp(ctx)`（Go 中走 `ctx.CurrentTime()`，Rust 中对应 `EvalContext::current_time()`，`exprstatic::with_current_time` 可通过记录的 `stmtTimeUnixNano` 精确设定）。因此这 12 个签名 **无需任何 `<clock>` 屏蔽**，`timefuncs` 会在给定多个 `stmtTimeUnixNano`（含跨 UTC 零点、跨巴西夏令时切换秒、微秒截断 vs 四舍五入边界 `.9999`）下逐行比对精确结果！
- **真挂钟函数 `SYSDATE`（仅 `tidb_sysdate_is_now = false`）**：`crates/expression/src/scalar_function.rs:924` 已照 Go 移植 `ast_func::Sysdate if ctx.get_sysdate_is_now() => func_name = ast_func::Now`，故 `sysdate_is_now = true` 时直接变成确定性的 `NOW`；仅 `sysdate_is_now = false` 会构造 `builtinSysDateWithFspSig` / `builtinSysDateWithoutFspSig` 并调用真实挂钟 `tidb_base::gostd::time::now().in_loc(&loc)`（`builtin_time.go:2062, 2084`）。因此在 `timefuncs` 的 `clockbuild` 回放与 Go 生成器中，当签名名称为 `builtinSysDateWithFspSig` / `builtinSysDateWithoutFspSig` 时，仿照 `crates/expression/tests/cast_math/mod.rs:57` 的 `date_add_reads_clock`：将非 NULL 且未报错的行与向量结果掩码为 `"<clock>"`，而错误（例如非法 fsp `SYSDATE(7)` / `SYSDATE(-1)`）、NULL（例如 `SYSDATE(NULL)` 在 `WithFsp` 路径）、warning、列元数据与签名名全字段严格比对！

---

## 12. 跨切片核心机制设计

### 12.1 `DAYNAME` 多求值类型与 `CanImplicitEvalInt` / `CanImplicitEvalReal`（`TIME3`）

Go 的 `builtinDayNameSig`（`builtin_time.go:1141-1188`、`builtin_time_vec.go:230-298`）是全库唯一一个同时实现三种求值驱动的时间签名：
- `ETString`（主签名返回类型，`VARCHAR(10)`）：`evalString` / `vecEvalString`，返回 `"Monday"`..`"Sunday"`；
- `ETInt`：`evalInt` / `vecEvalInt`，通过共用 `evalIndex` / `vecEvalIndex` 返回 **0 = Monday, ..., 6 = Sunday**（`int(arg.Weekday()+6) % 7`），遇到 `InvalidZero()` 调 `handleInvalidTimeError`；
- `ETReal`：`evalReal` / `vecEvalReal`，返回 `float64(idx)`。

`crates/expression/src/builtin_cast.rs:2682-2696` 已移植 `can_implicit_eval_int` / `can_implicit_eval_real`（判断 `Expr::ScalarFunction(f) if f.func_name.l == ast::DayName`），`crates/expression/src/expression.rs:903, 909, 1085-1110` 也已移植 `WHERE DAYNAME(d)` 触发的 `implicit_eval_real`（调用 `expr.eval_real` 与 `rpn.eval_compiled_as(expr, ETReal, ...)`）。但目前求值框架仍有两处缺口（在 `D08.8 spec §4.5` 与 `D08.1 spec §2` 中曾明确挂起等待 `DAYNAME`）：

1. **`SigDesc` / `BuiltinFunc` 仅支持单一主驱动**：`crates/expression/src/eval/mod.rs:59` 的 `SigDrivers` 每个 `SigDesc` 只有一个主变体（对 `builtinDayNameSig` 是 `SigDrivers::String`），导致 `BuiltinFunc::eval_int` / `eval_real`（`row_dispatch!`）与 `BuiltinFunc::vec_eval`（校验 `self.sig.drivers.eval_type() == Some(normalize_et(et))`）遇到 `ETInt` / `ETReal` 请求时会直接报 `baseBuiltinFunc.* should never be called`。
   - **设计**：在 `crates/expression/src/eval/mod.rs` 为 `SigDesc` 增加可选的隐式数值驱动描述（或 `Option<&'static ImplicitNumericDrivers>`，普通签名默认 `None` 零成本，结构体字面量可通过宏或常量表设置）：
     ```rust
     pub struct ImplicitNumericDrivers {
         pub int_row: RowFn<i64>,
         pub int_vec: VecFn,
         pub real_row: RowFn<f64>,
         pub real_vec: VecFn,
     }
     ```
     - `BuiltinFunc::eval_int` / `eval_real` 在主 `SigDrivers` 不匹配时检查 `self.sig.implicit` 并转发 `int_row` / `real_row`；
     - `BuiltinFunc::vec_eval` 在请求 `et` 为 `ETInt` / `ETReal` 且 `self.sig.implicit` 存在时转发 `int_vec` / `real_vec`（向量子参数类型仍由 `SigDrivers::String { args: &[ETDatetime] }` 提供，因为 Go 中 `evalString` / `evalInt` / `evalReal` 三者的 `args[0]` 全部按 `ETDatetime` 读取！）；
     - `RpnProgram::compile_as(expr, ETReal)`（`expression.rs:1098`）在根节点位置 `pos == last` 传入 `root_as = Some(ETReal)`（已在 `eval/mod.rs:1287-1288` 实现），即可直接命中 `builtinDayNameSig` 的 `real_vec`。
2. **`CastStringAsInt` / `CastStringAsReal` 跳过隐式数值前置分支**：`pkg/expression/builtin_cast.go:1699, 1753` 与 `builtin_cast_vec.go:951, 1680` 中，`builtinCastStringAsIntSig` 与 `builtinCastStringAsRealSig` 对 `CanImplicitEvalInt(b.args[0])` / `CanImplicitEvalReal(b.args[0])` 直接委托 `return b.args[0].EvalInt / VecEvalInt`（以及 `EvalReal / VecEvalReal`）——**直接透传 `0..=6` 且不做有符号/无符号溢出改写、不把 `'Monday'` 当字符串转 `0`**！此前 `builtin_cast.rs:813-816` 误假设 `castAsIntFunctionClass` 会选中 `IntAsInt`，实测 Go `castAsIntFunctionClass`（`builtin_cast.go:152`）与 `castAsRealFunctionClass` 仍选 `builtinCastStringAsIntSig` / `RealSig`。
   - **设计**：保持普通字符串 CAST 向量零开销，同时精准补全 Go 行为：
     - **逐行路径**：在 `BuiltinFunc::eval_int`（针对 `"builtinCastStringAsIntSig"` 且 `can_implicit_eval_int(&self.args[0])`）与 `BuiltinFunc::eval_real`（针对 `"builtinCastStringAsRealSig"` 且 `can_implicit_eval_real(&self.args[0])`）直接调用 `self.args[0].eval_int(ctx, st, row)` / `self.args[0].eval_real(ctx, st, row)`；
     - **RPN 向量编译**（`crates/expression/src/eval/mod.rs:1287-1367`）：现有 `RpnNode::Call { func, nargs }` 不保存 `as_type`（`compile_into` 仅把 `as_type` 存在 `ColumnConv`/`Constant` 上，执行期 `RpnNode::Call` 只在 `pos == last` 读 `self.root_as`，而 `RpnProgram::compile` 将 `root_as` 置 `None`）。因此必须为 `RpnNode::Call` 增加 **`as_type: Option<EvalType>`**（默认 `None`）：当 `compile_into` 遇到 `builtinCastStringAsIntSig` + `can_implicit_eval_int(&arg0)` 或 `builtinCastStringAsRealSig` + `can_implicit_eval_real(&arg0)` 时，不推入该 `CAST` 节点，而是在直接编译 `arg0` 时把其 `RpnNode::Call.as_type` 置为 `Some(ETInt)` / `Some(ETReal)`；执行期 `RpnNode::Call` 优先采用节点自身的 `as_type`（其次 `if pos == last { self.root_as } else { None }`）传入 `func.vec_eval`。这样无论根节点 `CAST(DAYNAME(d) AS SIGNED)` 还是嵌套表达式 `CAST(DAYNAME(d) AS SIGNED) + 1` 都能直接产出 `ETInt`/`ETReal` 列。同时更新 `specs/D08.8-cast/spec.md` §4 第 5 条与 `crates/expression/src/builtin_cast.rs:813-817, 854`（`builtinCastStringAsIntSig` 与 `builtinCastStringAsRealSig`）注释。

### 12.2 `ArgsFallback::OwnArgs` 与逐行 / 向量驱动差异完整规则

`#[eval_fn]` 宏（映射规则 `M-EVAL`）在默认模式下会在向量驱动中先全量求值所有参数列并 `MergeNulls`。下面经逐函数审计确定的签名组不能直接使用默认严格展开，必须分为两类处理：

| 类别 | 涉及签名（所属切片） | 必须特殊处理的原因（Go 源码依据） | Rust 实现策略 |
|---|---|---|---|
| **A. 全跳过 / 条件求值 / 错误吞并或行回退（`ArgsFallback::OwnArgs`）** | `builtinDateLiteralSig`（`TIME1`） | `args = []`，但 `vecEvalTime` 在读 `n == 0` 前就检查 `NO_ZERO_DATE` / `NO_ZERO_IN_DATE` 并返回错误（`builtin_time_vec.go:2431-2437`）；逐行 `evalTime` 返回 `(literal, true, err)`。 | `#[eval_fn(Time, lazy)]` + `OwnArgs`（或前置 SQLMode 检查，0 行 chunk 也返回错）。 |
| 同 A | `builtinTimeFormatSig`（`TIME2`） | 逐行遇到非 NULL `EvalDuration` 错误时记 Warn 日志并用 `ZeroDuration` 继续（`builtin_time.go:6187-6191`）；向量在 `VecEvalDuration` 失败时退回 `vecEvalStringByRows`（`builtin_time_vec.go:346-350`）。 | `#[eval_fn(String, lazy)]` + `OwnArgs`（`vec` 失败时按行调 `EvalDuration` 吞非 NULL 错误继续算 `format_time`）。 |
| 同 A | `builtinHourSig`、`builtinMinuteSig`、`builtinSecondSig`、`builtinMicroSecondSig`（`TIME3`） | 逐行直接吞掉 `EvalDuration` 错误并返回 NULL（`builtin_time.go:901-904` 等）；向量 `VecEvalDuration` 失败时退回 `vecEvalIntByRows`（`builtin_time_vec.go:927, 1210, 1237, 1879`）。 | `#[eval_fn(Int, lazy)]` + `OwnArgs`（向量 `VecEvalDuration` 出错时逐行回退）。 |
| 同 A | `builtinUnixTimestampIntSig`、`builtinUnixTimestampDecSig`（`TIME4`） | `Int` 逐行吞 `ErrWrongValue` 返回非 NULL `0`（`builtin_time.go:4323-4326`，其他错忽略后仍算 `ZeroTime` 归 0）；`Dec` 逐行吞所有 `EvalTime` 错误返回 `(0, isNull, nil)`（`4361-4363`）。两者的 `vecEval*` 在 `VecEvalTime` 失败时逐行调用 `b.evalInt`/`b.evalDecimal`（`builtin_time_vec.go:1605-1615, 2315-2325`）。 | `#[eval_fn(..., lazy)]` + `OwnArgs`（严格保持 `ErrWrongValue` vs SQL `NULL` 返回 `0` vs `NULL` 的细微差异）。 |
| 同 A | `builtinFromUnixTime2ArgSig`（`TIME4`） | 逐行先求 `args[1]`（format）后求 `args[0]`（decimal）（`builtin_time.go:1787-1791`）；向量先 `VecEvalDecimal(args[0])` 后 `VecEvalString(args[1])`（`builtin_time_vec.go:125-134`）。当两参数均有错误/warning 时顺序不同。 | `#[eval_fn(String, lazy)]` + `OwnArgs`（逐行先 `args.string(ctx, 1)`，向量先求 `args[0]` 列再 `args[1]` 列）。 |
| 同 A | `builtinConvertTzSig`（`TIME4`） | 逐行吞掉全部 3 个参数的求值错误（`builtin_time.go:5226, 5233, 5238`，返回 `NULL, nil`）；向量直接透传 `VecEval*` 错误（`builtin_time_vec.go:2598, 2607, 2616`）。另见 B 类。 | `#[eval_fn(Time, lazy)]` + `OwnArgs`（`row` 吞错，`vec` 传错）。 |
| 同 A | `builtinAddTime{DateTime,Duration,String}NullSig`、`builtinSubTime{DateTime,Duration,String}NullSig`、`builtinNullTimeDiffSig`（`TIME6` 共 7 个签名） | **逐行与向量都不对任何参数求值**，直接返回全 NULL（`builtin_time.go:746, 4873` 等；`builtin_time_vec_generated.go:1303-1310` 等）。若由 RPN 预先求值参数列，会在子参数出错/产 warning 时产生多余错误！ | `#[eval_fn(..., lazy)]` + `OwnArgs`（在 `vec` 中直接写入 `n` 个 NULL，不调用 `arg_col`；`row` 直接返回 `Ok(None)`）。 |
| 同 A | `builtinAddStringAndStringSig`、`builtinSubStringAndStringSig`（`TIME6`） | 逐行和向量都是 **先求 `args[0]`**，随后检查 `HasBinaryFlag(b.args[1].GetType(ctx).GetFlag())`，若为真则直接返回 NULL、**不求值 `args[1]`**（`builtin_time.go:5032, 5942`、`builtin_time_vec_generated.go:383, 1024`）。 | `#[eval_fn(String, lazy)]` + `OwnArgs`（先求 `args[0]`，检查 binary flag 通过后再求 `args[1]`）。 |
| 同 A | `builtinWeekWithModeSig`、`builtinWeekWithoutModeSig`、`builtinYearWeekWithModeSig`、`builtinMakeTimeSig`（`TIME7`） | `WeekWithMode`/`YearWeekWithMode`：逐行在检查 `args[0]` 的 `InvalidZero` 出错返回前**不求值 `args[1]`**（`builtin_time.go:1361, 1588`），向量先求两个参数（`YearWeekWithMode` 还仅合并 `buf1` 空值，NULL mode 当 `0`，`builtin_time_vec.go:2209, 2226`）。`WeekWithoutMode`：向量在行循环前就解析 `GetDefaultWeekFormatMode`（全 NULL 或 0 行也可报错，`builtin_time_vec.go:1567-1572`）。`MakeTime`：逐行在 `minute` 越界时短路跳过 `args[2]`，向量按 `getVecIntParam` 先求全部分量。 | `#[eval_fn(..., lazy)]` + `OwnArgs`（完全复刻 Go 求值顺序、`MergeNulls` 行为与向量预处理报错时机）。 |
| 同 A | `builtinNowWithArgSig`、`builtinCurrentTime1ArgSig`、`builtinUTCTimestampWithArgSig`（`TIME8`） | `Now(NULL)` 与 `CURRENT_TIME(NULL)` 在逐行和向量均把 NULL `fsp` 当 `0`、**返回非 NULL**（`builtin_time.go:2202, 2555`；`builtin_time_vec.go:548, 2555`）；`UTCTimestamp(NULL)` 逐行当 `0` 且返回非 NULL，向量却 `MergeNulls` 返回 NULL（`builtin_time.go:2432` vs `vec:1405`）。 | `#[eval_fn(..., lazy)]` + `OwnArgs`（绕过严格 NULL 短路与默认 `MergeNulls`，精确区分 `UTCTimestamp` 的 row/vec 空值处理）。 |
| 同 A | `builtinTiDBBoundedStalenessSig`（`TIME8`） | `evalTime`（`builtin_time.go:6804-6811, 6834`）将 `args[0]`/`args[1]` 的 `EvalTime` 错误经 `handleInvalidTimeError(ctx, err)` 处理，且仅在两参数非 NULL 有效后才延迟调用 `GetStmtMinSafeTime`；`vecEvalTime`（`builtin_time_vec.go:834-848`）直接原样返回 `VecEvalTime` 错误，并在行循环前预先调用 `GetStmtMinSafeTime`。 | `#[eval_fn(Time, lazy)]` + `OwnArgs`（逐行经 `handle_invalid_time_error` + 延迟读 `GetStmtMinSafeTime`，向量原样透传错误 + 预读 `GetStmtMinSafeTime`）。 |
| **B. 仅微差，沿用标准 `#[eval_fn]` + `f.vector()` 分支** | `builtinStrToDateDateSig`（`TIME2`） | `HasNoZeroDate` 报错：`row` 用 `ErrWrongValueForType("DATETIME", dateStr, "str_to_date")`，`vec` 用 `ErrWrongValue("DATETIME", t.String())`（`builtin_time.go:1935` vs `vec:728`）。 | 标准 `#[eval_fn(Time)]` + `if f.vector()` 选错误码与参数。 |
| 同 B | `builtinWeekDaySig`、`builtinWeekOfYearSig`（`TIME3`）、`builtinWeekWithModeSig`、`builtinWeekWithoutModeSig`、`builtinYearWeekWithModeSig`（`TIME7`） | `row` 判断 `date.IsZero() \|\| date.InvalidZero()`，`vec` 漏了 `InvalidZero()` 只判断 `date.IsZero()`（`builtin_time.go:1361, 1393, 1446, 1491, 1588` vs `vec:323, 1007, 1373, 1578, 2218`）。 | `!f.vector()` 时同时检查 `is_zero() \|\| invalid_zero()`，`f.vector()` 时仅检查 `is_zero()`。 |
| 同 B | `builtinToDaysSig`、`builtinToSecondsSig`（`TIME5`） | `row` 先检查 `arg.InvalidZero()`（`builtin_time.go:6466, 6510`）；`vec` 漏检，仅判断 `TimestampDiff == 0`（`builtin_time_vec.go:1786` 等）。 | `if !f.vector() && arg.invalid_zero()` 分支。 |
| 同 B | `builtinAddDateAnd{Duration,String}Sig`、`builtinSubDateAnd{Duration,String}Sig`（`TIME6`） | `row` 在 `arg0.Add(...)` 报错时返回 `err`（`builtin_time.go:5103, 5151, 6100, 6148`）；`vec` 改为 `tc.AppendWarning(err)` 并返回 NULL（`vec_gen:524, 608, 1165, 1249`）。 | `if f.vector()` 记 warning 并 `Ok(None)`，否则 `Err(err)`。 |
| 同 B | `builtinAddStringAndStringSig`（`TIME6`） | `row` 在 `ParseDuration` 后额外运行 `parser.Number(Space0(s))` + `parser.Char('-', ...)` 拒绝类似 `"1-2"` 的串（`builtin_time.go:5050-5057`）；`vec` 及 `SubStringAndString` 两版本均无此校验。 | `if !f.vector()` 运行该数字-连字符前缀检查并返回 `Ok(None)`。 |
| 同 B | `builtinConvertTzSig`（`TIME4`） | 见上表 A：`row` 检查 `dt.InvalidZero()`（`builtin_time.go:5229`），`vec` 漏检直接交 `convertTz` 处理并因 `AdjustedGoTime` 失败静默返回 NULL（`builtin_time_vec.go:2628`）。 | 同在 A 类的 `#[eval_fn(Time, lazy)]` + `OwnArgs` 内用 `if !f.vector() && dt.invalid_zero()`。 |

### 12.3 `SigExtra`、结果类型特征与 N13 共享元数据不可变审计

逐一核对全部 56 个 `getFunction` 方法的参数与返回类型修改：

1. **N13 参数元数据审计（仅有 1 处修改参数类型）**：
   - **`fromUnixTimeFunctionClass.getFunction`**（`builtin_time.go:1661-1674`，**`TIME4`**）：若原始 `args[0]` 属于字符类型（`fieldString` 为 true，覆盖 `CHAR/VARCHAR/*BLOB/TEXT`）且 `new_base_builtin_func_with_tp` 在 `bf.args[0]` 上包了一层 `CAST(.. AS DECIMAL)`，Go 原地修改 `x.RetType.SetDecimal(6)` 与 `x.RetType.SetFlen(min(flen+6, MaxDecimalWidth))`。尽管新包装的 `CAST` 节点当前引用计数通常为 1，Rust 仍按 N13 §8 统一调用 `with_type_mut(&mut bf.args[0], |tp| ...)`，确保绝不越过共享边界原地修改。
   - **其余 55 个 `FunctionClass`**：全部只修改新建 `bf.tp`（归当前 `BuiltinFunc` 实例通过 `Arc::make_mut` 写时复制所有），零参数类型原地修改。
   - **`tidbParseTsoFunctionClass.getFunction` 构型顺序（`TIME8`，`builtin_time.go:6678-6686`）**：Go 先取 `argTp := args[0].EvalType()` 作为 `retTp` 传入 `newBaseBuiltinFuncWithTp(ctx, c.funcName, args, argTp, types.ETInt)`，再覆写 `bf.tp.SetType(mysql.TypeDatetime)`、`SetFlen(MaxDateWidth)`（注意是 `10`，不是 `MaxDatetimeWidthNoFsp`！）、`SetDecimal(DefaultFsp)`。因 `newBaseBuiltinFuncWithTp` 会按初始 `retTp` 推导默认 flag/charset/collation，Rust 必须严格维持同一调用顺序（可覆盖 `DATE_FORMAT`/`TIME_FORMAT`/`TIMESTAMPADD` 等细节完全依 Go 复制）。
2. **新增 `SigExtra` 变体与 `Clone`（`crates/expression/src/eval/mod.rs`）**：
   - `SigExtra::TimeLiteral(Time)`（`TIME1`，用于 `builtinDateLiteralSig` 与 `builtinTimestampLiteralSig`，保存构造期解析好的 `Time` 常量；`clone_from_base` 默认复制）；
   - `SigExtra::DurationLiteral(Duration)`（`TIME1`，用于 `builtinTimeLiteralSig`，保存构造期解析好的 `Duration` 常量）；
   - `SigExtra::Timestamp { is_float: bool }`（`TIME5`，用于 `builtinTimestamp1ArgSig` 与 `builtinTimestamp2ArgsSig`，区分是否经 `ParseTimeFromFloatString` 解析；`clone_from_base` 复制）；
   - `builtinConvertTzSig`（`TIME4`）的 `timezoneRegex` 是固定的编译期常量正则 `(^[-+](0?[0-9]|1[0-3]):[0-5]?\d$)|(^\+14:00?$)`，不随实例变化，用静态 `LazyLock`（或等价确定性状态机）即可，无需占用 `SigExtra`。

### 12.4 `tidb-types` / `tidb-base` / `tidb-kv` / `sessionctx` / `session` 胶水与依赖

所有 `tidb-types` 与 `tidb-base` 核心时间原语已在库中公开可用，各切片只需补少量窄接口/胶水：

- **已存在（直接复用，逐一核对签名）**：
  - `tidb_types::time`：`date_format`（`Time::date_format`）、`duration_format`（`Duration::duration_format`）、`str_to_date`（`Time::str_to_date`）、`parse_date_format`、`get_format_type`、`date_fsp`、`time_from_days`、`timestamp_diff_of`（注：对应 Go `types.TimestampDiff`，检查实际 Rust 名）、`parse_time_from_float_string`、`round_frac`、`truncate_frac`、`WeekdayNames`、`MonthNames`、`TimeFormat`、`TimeFSPFormat`、`Time::{add, sub, week, year_week, go_time, adjusted_go_time, convert_time_zone, is_zero, invalid_zero, round_frac}`、`Duration::{add, sub}`。
  - `tidb_types::core_time`：`get_last_day`、`date_diff`、`add_date`。
  - `tidb_types::convert`：`str_to_duration`。
  - `tidb_base::gostd::time`：`utc()`、`local()`、`is_utc()`、`is_local()`、`fixed_zone(name, offset)`、`load_location(name)`（含 `"Local"` 处理）、`now()`、`unix(sec, nsec)`。
  - `tidb_expression::errors`：`errIncorrectArgs`（`crates/expression/src/errors.rs:64`，`PERIOD_ADD`/`PERIOD_DIFF` 使用）。
- **需随切片新增的小胶水**：
  1. **`TIME6` (`AddStringAndString` 逐行版)**：Go `pkg/util/parser/parser.go` 的 `parser.Number(parser.Space0(s))` + `parser.Char(s, '-')` 仅此 1 处调用（`builtin_time.go:5051-5053`）；在 `builtin_time_addsub.rs` 内按 L1 写 3 个轻量辅助函数并标 `// go-dep: util/parser.<Sym> L1`。
  2. **`TIME8` (`TiDBParseTsoLogical`)**：Go 调用 `oracle.ExtractLogical(uint64(arg))`（取低 18 位，`PHYSICAL_SHIFT_BITS = 18`）。`crates/kv/src/txn.rs:92` 已有 `get_time_from_ts(ts)`，同处补 `pub fn extract_logical(ts: u64) -> i64 { (ts & ((1u64 << 18) - 1)) as i64 }`（`// go-dep: client-go oracle.ExtractLogical L1`）。
  3. **`TIME8` (`TiDBCurrentTso` & `TiDBBoundedStaleness`)**：
     - `crates/expression/src/builtin.rs:425` `BuiltinFunc::required_optional_eval_props()` 新增分支：`builtinTiDBCurrentTsoSig` 需要 `SessionVarsPropReader`（`OptPropSessionVars`）；`builtinTiDBBoundedStalenessSig` 需要 `SessionVarsPropReader | KVStorePropReader`（`OptPropSessionVars | OptPropKVStore`）。
     - `crates/sessionctx/src/variable/expr_vars.rs`（`ExprSessionVars` 窄接口 N2）、`crates/session/src/sessionexpr.rs:185`（`SessionView`）与 `crates/sessionctx/src/expropt/sessionvars.rs`（`StaticExprSessionVars`）补齐两项：
       1. `get_system_var("tidb_current_ts")`：在 `SessionView` 快照构建时从 `vars.state.txn_ctx.start_ts` 按 `gs_tidb_current_ts` 同口径填入（并支持 `StaticExprSessionVars` 测试设定）；
       2. `StmtSafeTSCacheKey` 语句缓存读取/写入（`GetStmtMinSafeTime` 需读取 `tidb_base::config::get_txn_scope_from_config()`、调用 `store.get_min_safe_ts(&txn_scope)` 并通过 `sc.get_or_store_stmt_cache(StmtSafeTSCacheKey, Arc::new(ts))` 保证同一语句内确定性）：`crates/sessionctx/src/stmtctx.rs:272, 1260` 已有 `StmtSafeTSCacheKey` 与线程安全的 `stmt_cache: Mutex<StmtCache>`，**必须**让 `SessionView` 共享 `StmtCtx` 的 `Arc<Mutex<StmtCache>>` 句柄（而非每个 `SessionView` 独立持有各自的原子单元），因为 `Session` 在同一语句内会分别为规划期（`FoldConstant`）与执行期构建不同的 `SessionView` 实例，共享同一 `StmtCache` 才能保证规划与执行（以及并发 worker）看到完全一致的 `SafeTS`。
  4. **`TIME8` 路由预检 `TIDB_CURRENT_TSO()` 懒激活读 TS 守卫（`crates/poc/session/src/router/precheck.rs:48-54, 432-438`）**：
     - `tidb_current_tso()`（`builtin_time.go:6943-6952`）无参数且不在 `unFoldableFunctions` 中，因此 `FoldConstant` 会在 `Optimize` 阶段读取 `tidb_current_ts`，行为与 `@@tidb_current_ts` 完全一致。
     - 在 `autocommit = 0` 且无显式 `BEGIN` 时，`Session`（`crates/session/src/session.rs:3583-3597`）遇到 `SubqueryNeedsReadTS` 会懒激活读 TS 并重规划；`precheck.rs` 的 `Walker` 已对 `@@tidb_current_ts`（`Expr::Variable`）置 `reads_tidb_current_ts = true`，`TIME8` 需同步在 `Walker::expr` 的 `Expr::FuncCall` 分支对 `name == "tidb_current_tso"` 置 `self.reads_tidb_current_ts = true`，并在 `crates/poc/session/src/router/tests.rs` 补充 `SELECT tidb_current_tso(), (SELECT id FROM t LIMIT 1)` 路由单测。
  5. **`TIME4` / `TIME7` / `TIME8` PoC 会话 `SET` 白名单、路由系统变量同步与 `tools/ab` `affects_results`**：
     - `"timestamp"`、`"default_week_format"`、`"tidb_sysdate_is_now"` 当前均未加入 `IGNORED_SYSVARS`（`crates/poc/session/src/lib.rs:862`）与 `SYNCED_SYSVARS`（`crates/poc/session/src/router/sync.rs:17`），且 `"default_week_format"` 与 `"tidb_sysdate_is_now"` 亦未加入 `tools/ab/src/mysqltest.rs:512` 的 `affects_results`（否则 `ab` 会将未放行的 `SET` 当作仅影响计划的语句继续比对后续 `WEEK`/`SYSDATE` 读查询而产生假不匹配）。
     - 按切片同步接线：
       - **`TIME4`**：将 `"timestamp"` 加入 `IGNORED_SYSVARS` 与 `SYNCED_SYSVARS`。注意 `"timestamp"` 为纯会话作用域（`!sv.has_global_scope()`，`crates/sessionctx/src/variable/sysvar_data.rs:51`），因此 `crates/poc/session/src/router/sync.rs:159, 231` 处理 `SetValue::Default`（`SET @@timestamp = DEFAULT`）时，在 `!sv.has_global_scope()` 下必须回退到 `sv.value.to_owned()`（`"0"`，`DefTimestamp`），不可调 `vars.get_global_system_var("timestamp")`（否则报 `ErrIncorrectScope` 并将 `"timestamp"` 标记为 diverged）。
       - **`TIME7`**：将 `"default_week_format"` 加入 `IGNORED_SYSVARS`、`SYNCED_SYSVARS` 与 `tools/ab/src/mysqltest.rs:affects_results`。
       - **`TIME8`**：将 `"tidb_sysdate_is_now"` 加入 `IGNORED_SYSVARS`、`SYNCED_SYSVARS` 与 `tools/ab/src/mysqltest.rs:affects_results`。

### 12.5 已审计出的 Go 行为差异、向量偏离与待开 `upstream-pitfall` 清单

除 §8 中已记录的 R7（`DATE_ADD`/`DATE_SUB` DECIMAL 池化 warning）与 `<clock>` 外，本审计确认了以下 Go v8.5.8 自身缺陷与逐行/向量偏离，均列出精确文件行号；涉及可能触发崩溃或用户可见错误行/结果的问题，按 `CLAUDE.md` 规则 6 在对应切片开立英文 `upstream-pitfall` issue 报维护者确认（`go-bug-kept` 或按宪法第 9.3 条 `go-bug-fixed` + `docs/testing/rulings.toml` 裁定）：

1. **`builtinTiDBBoundedStalenessSig.Clone` 返回错误类型**（`builtin_time.go:6787-6791`，`TIME8`）：Go 写成 `newSig := &builtinTidbParseTsoSig{}`（预期 1 个参数，但实例携带 2 个参数）。Rust 的 `clone_from_base` 默认保持正确类型 `builtinTiDBBoundedStalenessSig`，**不复制该 typo**，开 `upstream-pitfall` issue 记录。
2. **`Add/SubStringAnd{Duration,String}.vecEvalString` 调用 `tc.AppendWarning(nil)`**（`builtin_time_vec_generated.go:353, 451, 994, 1092`，`TIME6`，`#998`）：当第 1 参数是非法日期字符串（`!isDuration(arg0)`）时，`strDatetimeAddDuration` / `strDatetimeSubDuration` 内部已 `tc.AppendWarning(err)`（1292）并返回 `("", true, nil)`；紧接着 `vecEvalString` 在 `if err != nil { return err }` 之后又对必然为 `nil` 的 `err` 调用 `tc.AppendWarning(err)`，往 `WarnHandler` 压入一条 `SQLWarn{Level: "Warning", Err: nil}`。在 Go TiDB v8.5.8 SQL 实测中，`SHOW WARNINGS` **不会 panic**，而是把该 nil warning 显示为一条空的 `Warning 1105` 行并使 `@@warning_count` 翻倍（例如 3 行非法输入报 6 条 warning；关闭向量化 `tidb_enable_vectorized_expression=0` 仅报 3 条 1292 warning）；仅 `govec` 生成器自己的 warning 序列化代码调用 `w.Err.Error()` 时会空指针 panic。Rust 的 `WarnAppender::append_warning` 接收非空 `Error`；负责人已于 2026-12-12 裁定（Raft DM `msg d33a2358`，选项 A）：保留 R73 对齐 Go 逐行路径，不追加空 `Warning 1105`（`#998` 标为 `go-bug-fixed`）。
3. **逐行 vs 向量行为分叉（按 D08.1 spec §3.4 (c) 随各自驱动跟随 Go，仅当不引发错行或需裁定时保留；均在对应切片单测与 `upstream-pitfall` 备忘中标明）**：
   - `Add/SubDateAnd{Duration,String}`（`TIME6`）：`evalString` 在 `arg0.Add` 出错时直接返回错误（`builtin_time.go:5103, 5151, 6100, 6148`），`vecEvalString` 改为追加 warning 并写 NULL（`builtin_time_vec_generated.go:524, 608, 1165, 1249`）。
   - `StrToDateDate`（`TIME2`）：`NO_ZERO_DATE` 零日期错误文案 `evalTime` 用 `ErrWrongValueForType("DATETIME", date, "str_to_date")`（`builtin_time.go:1935`），`vecEvalTime` 用 `ErrWrongValue("DATETIME", t.String())`（`builtin_time_vec.go:728`）。
   - `WeekDay` / `WeekOfYear` / `WeekWithMode` / `WeekWithoutMode` / `YearWeekWithMode`（`TIME3`/`TIME7`）：`evalInt` 均检查 `date.IsZero() || date.InvalidZero()`（`builtin_time.go:1361, 1393, 1446, 1491, 1588`），`vecEvalInt` 全部漏掉 `InvalidZero()` 仅查 `IsZero()`（`builtin_time_vec.go:323, 1007, 1373, 1578, 2218`），对 `'0000-01-00'` / `'2020-00-01'` 等无效部分零日期在向量模式下继续算出数字或忽略 `args[1]`。
   - `ToDays` / `ToSeconds`（`TIME5`）：`evalInt` 先检 `arg.InvalidZero()`（`builtin_time.go:6466, 6510`），`vecEvalInt` 省去该检查仅判 `TimestampDiff == 0`（`builtin_time_vec.go:1786` 等）。
   - `ConvertTz`（`TIME4`）：`evalTime` 吞参数错且先检 `dt.InvalidZero()`（`builtin_time.go:5226-5240`），`vecEvalTime` 传播参数错且省去 `InvalidZero()`（`builtin_time_vec.go:2598-2628`）。
   - `AddStringAndString`（`TIME6`）：仅 `evalString` 运行 `parser.Number`/`parser.Char('-')` 拒绝 `"1-2"` 等字符串（`builtin_time.go:5050-5057`），`vecEvalString` 及 `SubStringAndString` 未检。
   - `UTCTimestampWithArg`（`TIME8`）：`evalTime` 对 NULL 参数返回 `fsp=0` 的非 NULL 时间（`builtin_time.go:2432, 2440`），`vecEvalTime` 调用 `result.MergeNulls(buf)` 返回 NULL（`builtin_time_vec.go:1405`）。
   - `TimestampAdd` / `TidbParseTso` 使用 `time.Local`（`TIME5`/`TIME8`）：见 §11.3。

### 12.6 下推、`planner`、`copr_eval_oracle` 与收尾影响点

逐文件核查下游耦合测试，确保每个切片按顺序修改对应断点：

1. **`crates/expr-pushdown/src/distsql_builtin.rs` & `distsql_builtin_gen.rs`（`D08.3-1`）**：
   - `TIME2`–`TIME8` 剩余 86 个 D08.7 PB 签名在 `distsql_builtin_gen.rs` 中全部是 `Ctor::Base`，无须新增 `Ctor` 变体（只需确认所有结构字面量签名名在顶层 `builtin_time_*.rs` 中与 `PB_SIGS` 第 2 列 Go 签名名一一对应）。
   - 每个含 PB 签名的切片合并前须重跑 `tools/expr-gen/gen_pb_sigs.py`，同步下调 `distsql_builtin.rs:641` 的 `stubs` 断言基数：`237 -> 237 (TIME1) -> 231 (TIME2) -> 215 (TIME3) -> 210 (TIME4) -> 203 (TIME5) -> 173 (TIME6) -> 163 (TIME7) -> 151 (TIME8，D08.7 桩清零)`（注：实际 PR 若同阶段有其他块如 D08.6/D08.9 变动，以当时基数减对应数）。
   - `TIME8`（清零所有 D08.7 PB 桩）把 `crates/expr-pushdown/tests/govec_pushdown.rs:720` 的 `STUB_BLOCKS` 与 `distsql_builtin.rs:636` 列表中的 `"(D08.7)"` 删去，使 `govec_pushdown` 的 `pbexpr` / `pbraw` 中所有时间表达式逐条精确比对。
2. **`crates/planner/tests/partition_table.rs:543` & `crates/planner/tests/partition_pruning.rs:715`（`TIME4` 必改！）**：
   - 这两处测试目前借用 `"unix_timestamp(\`ts\`)"` 作为"未移植函数占位符"来验证表加载或动态分区裁剪在 `PARTITION BY` 表达式中遇到 `blocked-by:D08.7` 时延迟报错的逻辑。`TIME4` 移植 `unix_timestamp` 后这两条测试会立即失败！必须在 `TIME4` 中把这两个测试的占位函数改为尚未移植块的函数（例如 `D08.6` 字符串或 `D08.9` 杂项占位函数，或确认同期尚未移植的函数如 `month`/`aes_encrypt` 并同步断言对应 `blocked-by` 块）。
3. **`crates/planner/src/util/null_misc.rs:701-704`（`TIME7` 必改！）**：
   - 第 701–704 行的 `BLOCKED` 数组列有 `"week_nullable_mode_uses_default_mode_zero"`、`"yearweek_nullable_mode_uses_default_mode_zero"`、`"week_nullable_date_rejects_null_even_with_outer_mode"`、`"yearweek_nullable_date_rejects_null_even_with_outer_mode"` 4 个测试。`TIME7` 移植 `WEEK` 与 `YEARWEEK` 后，必须把这 4 条从 `BLOCKED` 中移除并跑通。
4. **`crates/planner/tests/govec_rewrite.rs:57`（跨 `TIME2`/`TIME4`/`TIME5`/`TIME8`）**：
   - `EXPECTED_BLOCKED` 中的 `("D08.7", 14)` 对应 `govec/domains/rewrite.go:375-380` 的 7 条语句各 2 份（开/关新 collation）：`get_format(date, 'usa')`（`TIME2`，14→12）、`unix_timestamp(g)`（`TIME4`，12→10）、`timestampdiff(day, g, i)`（`TIME5`，10→8）、以及 `now()` / `unix_timestamp()` / `current_timestamp()` / `sysdate()`（`TIME8`，8→0，删除 `"D08.7"` 项）。
   - **关键**：`govec/domains/rewrite.go:176` 用 `StmtNowTsCacheKey = time.Unix(1700000000, 0)` 让 `now()`、`current_timestamp()`、`unix_timestamp()` 在改写期折叠为同一常量；`TIME8` 必须在 `crates/planner/tests/govec_rewrite.rs:390` 给 `es::new_eval_context` 加上 0 参 `TimeFn` 的 `es::with_current_time(Arc::new(|| Ok(unix(1700000000, 0))))`（`crates/sessionctx/src/exprstatic/evalctx.rs:146`，`EvalContext::current_time()` 内部自动施加 `in_loc`），否则常量折叠后 `now()` / `unix_timestamp()` 产出当前真实时间导致 `govec_rewrite` 失败！
5. **`crates/expr-pushdown-oracle/tests/copr_eval_oracle.rs:300`**：
   - `COVERED_FAMILIES` 当前覆盖 `["comparison", "arithmetic", "logic", "math", "cast", "control"]`，暂未列 `"time"`（本块的 86+ 个可下推时间函数签名均在 `tikv_pushable_sigs.tsv` 中作为未覆盖签名报告）。为保持与 §9 一致的范围边界，各切片不强制修改 `COVERED_FAMILIES`（待 `TIME8` 或独立 follow-up PR 评估 TiKV 分支时间函数与 Go 的差异后再纳管 `rulings_pushdown.tsv`）。
6. **`crates/expr-pushdown/src/distsql_builtin.rs:126`、`data/stubs.tsv:84`、`scripts/stub_ratchet.tsv`、`data/blocks_done.tsv`**：
   - `tidb-rs-tracker/data/stubs.tsv:84`（`not_ported D08.7`）来自 `crates/expr-pushdown/src/distsql_builtin.rs:126` 的注释标记 `// glue: boundary stub (blocked-by:D08.6, D08.7, D08.9, D08.10; constitution §4.3)`。`TIME8` 收尾时须从该行移除 `, D08.7`（与 `:636`、`govec_pushdown.rs:720` 同步），使 `tidb-rs-tracker` 运行 `parts.py scan --write` 后移除 `data/stubs.tsv:84`（`-1`），并在 `D08.7` 收敛通过后登记入 `data/blocks_done.tsv`。注意：只要第 126 行仍留有 `D08.6`/`D08.9`/`D08.10` 中的任一项，`scripts/stub_ratchet.tsv` 的行命中数 `expr-pushdown: 1` 保持不变（`0` 差值）。

---

## 13. 切片 TIME1：`DATE` / `TIME` / `TIMESTAMP` 类型化字面量 + `timefuncs` 基础设施

- **对应 Go 函数类（3 个）**：`dateLiteralFunctionClass`、`timeLiteralFunctionClass`、`timestampLiteralFunctionClass`（`builtin_time.go:289-344, 2280-2328, 4503-4554`；`builtin_time_vec.go:1274-1286, 2425-2459`；自由辅助 `isDuration` `builtin_time.go:4628-4630` 放 `builtin_time.rs` `pub(crate)`）。共计 **16 个 Go 函数**（`builtin_time.go` 10 个、`builtin_time_vec.go` 6 个），**0 个 PB 签名**。
- **核心设计**：
  - `parser` 与 `expression_rewriter` 已把 `DATE '...'` / `TIME '...'` / `TIMESTAMP '...'`（含 ODBC `{d/t/ts '...'}`）改写为内部函数名 `ast::DateLiteral` / `TimeLiteral` / `TimestampLiteral` 的调用。
  - **构建期（`getFunction`）**：先 `verify_args`；断言 `args[0]` 为 `Expr::Constant`（非 Constant 按 Go `panic("Unexpected parameter for ... literal")`）；在空行求值后：
    - `DateLiteral` 校验 `datePattern`（`^\s*((0*\d{1,4}([^\d]0*\d{1,2}){2})|(\d{2,4}(\d{2}){2}))\s*$`），失败报 `ErrWrongValue(DateStr, str)`，否则调 `parse_date` 并置 `set_decimal_and_flen_for_date()`；
    - `TimeLiteral` 校验 `is_duration(str)`（`durationPattern` `^\s*[-]?(((\d{1,2}\s+)?0*\d{0,3}(:0*\d{1,2}){0,2})|(\d{1,7}))?(\.\d*)?\s*$`），失败报 `ErrWrongValue(TimeStr, str)`，否则调 `parse_duration(..., get_fsp(str))` 并置 `set_decimal_and_flen_for_time(dur.fsp)`；
    - `TimestampLiteral` 允许 1 或 2 个参数（兼容 `maxArgs=2`，忽略 `args[1]`），调用 `dt.to_string()`、校验 `timestampPattern`（`^\s*0*\d{1,4}([^\d]0*\d{1,2}){2}\s+(0*\d{0,2}([^\d]0*\d{1,2}){2})?(\.\d*)?\s*$`）、调 `parse_time(..., TypeDatetime, get_fsp(str))` 并置 `set_decimal_and_flen_for_datetime(tm.fsp())`；
    - 3 者均按 Go 把 `bf.args` **置空**（`[]`），并存入 `SigExtra::TimeLiteral(Time)` / `SigExtra::DurationLiteral(Duration)`。
  - **求值期**：`TimeLiteral`、`TimestampLiteral` 返回常量值；`DateLiteral`（`#[eval_fn(Time, lazy)]` + `ArgsFallback::OwnArgs`）必须在行及 0 行向量进入写列前检查 `HasNoZeroDateMode && literal.is_zero()` 与 `HasNoZeroInDateMode && literal.invalid_zero() && !literal.is_zero()`（`vecEvalTime` 在 `n == 0` 时也报错，`evalTime` 返回 `(literal, true, err)`）。（注：`builtinDateLiteralSig` 与 `TIME2` 的 `builtinStrToDate{Date,Datetime}Sig` 在 `NO_ZERO_DATE` 下直接返回 `ErrWrongValue` / `ErrWrongValueForType` 而不经 `handleInvalidTimeError`，而外层消费函数如 `DATE`/`YEAR`/`MONTH`/`DATEDIFF` 在逐行模式下会把子参数 `EvalTime` 错误包进 `handleInvalidTimeError`、向量模式下则原样传播 `VecEvalTime` 错误；若 `timefuncs` 构造嵌套未折叠的零日期字面量表达式，需注意该行/向量行为差异。）
- **测试**：`govec` `timefuncs` 领域建域并添加 `litbuild` + `timeclone`，覆盖合法/非法格式、微秒 fsp 0–6、零日期/部分零日期配各 SQLMode、`n == 0` 向量、非 Constant 参数 panic，以及 `UnCacheableFunctions` 行为；`.github/workflows/ci.yml` 增加 Linux `TZ=America/Sao_Paulo` 跑 `govec_timefuncs` 与 `builtin_time` 单元测试；会话级 SQL 测试覆盖 `SELECT DATE '2020-01-02', TIME '12:34:56.78', TIMESTAMP '2020-01-02 03:04:05.123456'` 结果与元数据。

---

## 14. 切片 TIME2：日期时间格式化与解析（`STR_TO_DATE` / `DATE_FORMAT` / `TIME_FORMAT` / `GET_FORMAT`）

- **对应 Go 函数类（4 个）**：`strToDateFunctionClass`（含 `getRetTp`）、`dateFormatFunctionClass`、`timeFormatFunctionClass`、`getFormatFunctionClass`。覆盖 6 个签名 `builtinStrToDateDateSig`、`builtinStrToDateDatetimeSig`、`builtinStrToDateDurationSig`、`builtinDateFormatSig`、`builtinTimeFormatSig`（含 `formatTime`）、`builtinGetFormatSig`（含 `getFormat`）；自由辅助 `getExpressionFsp` 放入 `builtin_time.rs` `pub(crate)`。共计 **32 个 Go 函数**（`builtin_time.go` 19 个、`builtin_time_vec.go` 13 个），**6 个 PB 签名**（`StrToDateDate`、`StrToDateDatetime`、`StrToDateDuration`、`DateFormatSig`、`TimeFormat`、`GetFormat`）。
- **核心设计**：
  - `STR_TO_DATE`：`get_ret_tp` 仅当 `args[1]` 是 `Constant` 时 wrap string 并求值，调 `tidb_types::time::get_format_type(format)` 决定返回 `TypeDate`（`is_duration=false && is_date=true`）、`TypeDuration`（`is_duration=true && is_date=false`）或 `TypeDatetime`，包含 `%f`（若本来为 Datetime 或 Duration）设 `MaxFsp`。3 个签名分别设置 `set_decimal_and_flen_for_date` / `for_datetime` / `for_time`。`StrToDateDate` 保持 §12.2 B 类 `HasNoZeroDateMode` 的行/向量报错文案差异；`StrToDateDatetime` 两边均用 `ErrWrongValue(DateTimeStr, t.String())`。
  - `DATE_FORMAT`：`new_base_builtin_func_with_tp(..., ETString, ETDatetime, ETString)`，`flen = parse_date_format(format)` 或按非常量 `(flen * 2 + 1) * 4` / 等价 Go `getFunction` 计算（精确逐行移植 `dateFormatFunctionClass.getFunction`）；求值时按 `arg0.invalid_zero()` 与 `date_format` 报错遵循 `handleInvalidTimeError`。
  - `TIME_FORMAT`：`bf.tp.set_flen((args[1].type.get_flen() + 1) / 2 * 11)`（`builtin_time.go:6168`），使用 `ArgsFallback::OwnArgs` 处理 `args[0].EvalDuration` 出错时非 NULL 用 `ZeroDuration` 继续格式化（向量失败回退行模式）。
  - `GET_FORMAT`：`bf.tp.set_flen(17)`，按 `args[0]` (`DATE`/`DATETIME`/`TIMESTAMP`/`TIME`) × `args[1]` (`USA`/`JIS`/`ISO`/`EUR`/`INTERNAL`) 大小写不敏感查表，无效返回空串与 `false`（non-NULL empty string，注意校验 `parse` 后的 `GetFormatSelector` 传入 VARCHAR 常量）。
- **测试与联动**：`timefuncs` 追加 `fmtbuild` + `timeclone`；`gen_pb_sigs.py` 消除 6 个 PB 桩；`govec_rewrite.rs` 的 `D08.7` 阻塞从 `14` 降至 `12`（`get_format(date, 'usa')`）。

---

## 15. 切片 TIME3：星期/月份名与日期时间分量提取

- **对应 Go 函数类（16 个）**：`dayNameFunctionClass`、`monthNameFunctionClass`、`yearFunctionClass`、`monthFunctionClass`、`dayOfMonthFunctionClass`（注册 `ast::Day` 与 `ast::DayOfMonth`）、`dayOfWeekFunctionClass`、`dayOfYearFunctionClass`、`weekDayFunctionClass`、`weekOfYearFunctionClass`、`quarterFunctionClass`、`hourFunctionClass`、`minuteFunctionClass`、`secondFunctionClass`、`microSecondFunctionClass`、`dateFunctionClass`、`timeFunctionClass`（调用 `TIME2` 的 `get_expression_fsp`）。共 16 个签名结构体，共计 **86 个 Go 函数**（`builtin_time.go` 51 个、`builtin_time_vec.go` 35 个），**16 个 PB 签名**。
- **核心设计**：
  - `DayName`（`builtinDayNameSig` 的 `evalIndex`/`vecEvalIndex`/`evalString`/`evalInt`/`evalReal` 及各向量版）：按 §12.1 接入 `ImplicitNumericDrivers` 与 `CastStringAs{Int,Real}` 隐式路径 + `RpnProgram::compile_into` 透传，并用 `govec` 分别测直接字符串求值、`CAST(DAYNAME(c) AS SIGNED/UNSIGNED/DOUBLE)`、`WHERE DAYNAME(c)`（`implicitEvalReal`）以及 `InvalidZero()` 在不同 SQLMode 下的 warning/error。
  - `Hour`/`Minute`/`Second`/`MicroSecond`：全部采用 `#[eval_fn(Int, lazy)]` + `ArgsFallback::OwnArgs`（吞掉 `EvalDuration` 错误返 NULL，向量出错回退行模式）。
  - `WeekDay` / `WeekOfYear`：保留 §12.2 B 类 `InvalidZero()`（行）vs `IsZero()`（向量）差异。
  - `MonthName`：`mon == 0 || arg.is_zero()` 检查及 `HasNoZeroDateMode` 错误处理精确复制 Go（`builtin_time.go:1108-1114`）。
  - `Date` / `Time`：`Date` 截断为 `FromDate(y, m, d, 0, 0, 0, 0)` + `TypeDate`；`Time` 按串中小数点位数计算 `fsp`（经 `CheckFsp`）并调用 `ParseDuration(..., fsp)`（`ErrTruncatedWrongVal` 走 `tc.HandleTruncate`）。
- **测试与联动**：`timefuncs` 追加 `partbuild`（含 `DAYNAME` 隐式 Int/Real 场景校验）+ `timeclone`；`gen_pb_sigs.py` 消除 16 个 PB 桩；更新 `D08.8 spec §4.5`、`builtin_cast.rs:813-817, 854` 注释，以及 `govec/domains/cast_pending.go:33-34` 与 `expr_pending.go:77` 中的 3 条裸 `D08.7` 豁免说明（§11.1）。

---

## 16. 切片 TIME4：Unix 时间戳与时区转换（含 `P1-1`）

- **对应 Go 函数类（3 个 + 1 个继承）**：`unixTimestampFunctionClass`（3 个签名：`builtinUnixTimestampCurrentSig`、`builtinUnixTimestampIntSig`、`builtinUnixTimestampDecSig`）、`fromUnixTimeFunctionClass`（2 个签名：`builtinFromUnixTime1ArgSig`、`builtinFromUnixTime2ArgSig`）、`convertTzFunctionClass`（含 `getDecimal` 与 `builtinConvertTzSig.convertTz`）、以及 D08.12 `P1-1` `pkg/expression/util.go:timeZone2int`（放 `crates/expression/src/util.rs`）。自由辅助 `getTimeZone`、`goTimeToMysqlUnixTimestamp`、`evalFromUnixTime`、`fieldString` 与 `convertTimeToMysqlTime`（其中 `getTimeZone` 与 `convertTimeToMysqlTime` 放 `builtin_time.rs` `pub(crate)` 供后续切片复用）。共计 **34 个 D08.7 函数（`builtin_time.go` 22 个、`builtin_time_vec.go` 12 个）+ 1 个 D08.12 函数**，**5 个 PB 签名**（`UnixTimestampCurrent`、`UnixTimestampInt`、`UnixTimestampDec`、`FromUnixTime1Arg`、`FromUnixTime2Arg`；`ConvertTz` 无 PB case）。
- **核心设计**：
  - `UnixTimestamp`：0 参数或第 1 参数退化时选 `CurrentSig` 读 `get_stmt_timestamp`；有参数且求值类型非 Datetime/Timestamp、或字符串/整数等按 fsp 判断（0 选 `IntSig`，>0 选 `DecSig`）。`IntSig` 调 `AdjustedGoTime(tz)` 而 `DecSig` 调 `GoTime(getTimeZone(ctx))`，且各自按 §12.2 A 类使用 `OwnArgs` 保留差异化的错误吞并与行回退规则；范围 `[1970-01-01 00:00:01.000000 UTC, 3001-01-18 23:59:59.999999 UTC]`（`1e6..=32536771199999999` 微秒）外返回 `0`（非 NULL）。
  - `FromUnixTime`：如 `fieldString(arg0_tp)` 且 `bf.args[0]` 为 `CAST AS DECIMAL`，通过 `with_type_mut`（N13，见 §12.3）把 decimal 设为 6、flen 为 `min(flen+6, MaxDecimalWidth)`；1 参数按 `ModeHalfUp` 转 `Time`（负数或整数部分 `> 32536771199` 返回 NULL）；2 参数用 `OwnArgs` 保持逐行先求 format、向量先求 decimal 的顺序。
  - `ConvertTz` + `P1-1 timeZone2int`：用静态 regex `(^[-+](0?[0-9]|1[0-3]):[0-5]?\d$)|(^\+14:00?$)` 匹配偏移字符串，调 `util::time_zone2int` 算出秒偏移构造 `fixed_zone`；非偏移串按大小写不敏感把 `"SYSTEM"` 转为 `"Local"` 并调 `load_location`（任一失败或为空串均静默返回 NULL、不报 error/warning）。注意 `evalTime` vs `vecEvalTime` 在吞参数错与 `dt.InvalidZero()` 检查上的差异（§12.2）。
- **测试与联动**：
  - **必改下游测试与路由同步**：`crates/planner/tests/partition_table.rs:543` 与 `partition_pruning.rs:715` 中用于测试未移植内置函数的 `"unix_timestamp(\`ts\`)"` 改为另一个未移植块的函数；将 `"timestamp"` 加入 `IGNORED_SYSVARS` 与 `SYNCED_SYSVARS` 并处理 `router/sync.rs:159, 231` 的无全局作用域 `SetValue::Default` 回退至 `sv.value`（§12.4 第 5 条）；
  - `timefuncs` 追加 `tzbuild`（显式测 `UTC`、`FixedZone`、`"America/Sao_Paulo"` 夏令时 gap/overlap、`stmtTimeUnixNano`，避开 `"SYSTEM"`）+ `timeclone`；Rust 单测专门覆盖 `"SYSTEM"` 与 `time_zone2int` 并在 `UTC` 及 `TZ=America/Sao_Paulo` CI 中必跑；
  - 更新 `govec/domains/cast_pending_d0812.go` 中 `timeZone2int` 豁免为已移植（§11.1）；关闭 `tasks.md` 的 `P1-1`；`gen_pb_sigs.py` 消除 5 个 PB 桩；`govec_rewrite.rs` `D08.7` 阻塞 `12 → 10`。

---

## 17. 切片 TIME5：时间戳与天数算术（`TIMESTAMPADD` / `TIMESTAMPDIFF` / `TIMESTAMP` / `DATEDIFF` / `FROM_DAYS` / `TO_DAYS` / `TO_SECONDS` / `LAST_DAY`）

- **对应 Go 函数类（8 个）**：`timestampAddFunctionClass`、`timestampDiffFunctionClass`、`timestampFunctionClass`（`builtinTimestamp1ArgSig`、`builtinTimestamp2ArgsSig`）、`dateDiffFunctionClass`、`fromDaysFunctionClass`、`toDaysFunctionClass`、`toSecondsFunctionClass`、`lastDayFunctionClass`。自由辅助 `addUnitToTime`、`validAddTime`、`validAddMonth`。共计 **48 个 Go 函数**（`builtin_time.go` 30 个、`builtin_time_vec.go` 18 个），**7 个 PB 签名**（`TimestampAdd`、`TimestampDiff`、`DateDiff`、`FromDays`、`ToDays`、`ToSeconds`、`LastDay`）。
- **核心设计**：
  - `TimestampAdd`：单位校验在 `getFunction` 读取常量（非常量或 NULL 报错 `"should not happened"`，`UNIT == "MICROSECOND"` 设 `flen = MaxDatetimeWidthWithFsp`）；`addUnitToTime` 注意 `MONTH` 单位调 `tidb_types::core_time::add_date(0, v as i64, 0, t)` 而 `YEAR`/`QUARTER`/`DAY`/`WEEK` 调 `GoTime::add_date`。如 §11.3 所述，Go 此处用 `time.Local`（Rust `tidb_base::gostd::time::local()`）：`govec` 生成器在安全非 DST-gap 日期验证全单位算术与溢出报错，`TZ=America/Sao_Paulo` 下的 Rust 单测单独验证本地 `DST` 与 `0001`/`9999` 边界行为。
  - `TimestampDiff`：调用 `tidb_types::time::timestamp_diff_of(unit, t1, t2)`，任一参数 `InvalidZero()` 走 `handleInvalidTimeError`。
  - `Timestamp`：1 或 2 参，按 `args[0]` 原始字段类型是否浮点/Decimal/Longlong 设 `SigExtra::Timestamp { is_float }`；2 参且 `tm.year() == 0` 返回 NULL；1–2 参按 §10.2 复用 `get_expression_fsp`。
  - `ToDays` / `ToSeconds`：保持行 `InvalidZero()` vs 向量仅 `ret == 0` 的差异（§12.2 B 类）。
- **测试与联动**：`timefuncs` 追加 `arithbuild` + `timeclone`；`gen_pb_sigs.py` 消除 7 个 PB 桩；`govec_rewrite.rs` `D08.7` 阻塞 `10 → 8`（`timestampdiff`）。

---

## 18. 切片 TIME6：`ADDTIME` / `SUBTIME` / `TIMEDIFF`（完整收编 `builtin_time_vec_generated.go`）

- **对应 Go 函数类（3 个）**：`addTimeFunctionClass`、`subTimeFunctionClass`、`timeDiffFunctionClass`（含 `getArgEvalTp`），覆盖全部 30 个签名结构体（`ADDTIME` 11 个、`SUBTIME` 11 个、`TIMEDIFF` 8 个）及 9 个自由辅助（`getBf4TimeAddSub`、`getFsp4TimeAddSub`、`strDatetimeAddDuration`、`strDurationAddDuration`、`strDatetimeSubDuration`、`strDurationSubDuration`、`calculateTimeDiff`、`calculateDurationTimeDiff`、`convertStringToDuration`）。共计 **133 个 Go 函数**（`builtin_time.go` 73 个、**`builtin_time_vec_generated.go` 全部 60 个**），**30 个 PB 签名**。
- **核心设计**：
  - 所有 7 个全空签名（`AddTime*NullSig`、`SubTime*NullSig`、`NullTimeDiffSig`）与 `AddStringAndStringSig` / `SubStringAndStringSig` 采用 `#[eval_fn(..., lazy)]` + `ArgsFallback::OwnArgs`（§12.2 A 类）；其中 `AddStringAndStringSig` 仅逐行保留 `parser.Number` + `parser.Char('-')` 拒绝规则（§12.4）。
  - `AddDateAnd*Sig` / `SubDateAnd*Sig` 保留行报错 vs 向量 warning+NULL 的 `f.vector()` 差异。
  - **必解 `upstream-pitfall`**：`builtin_{add,sub}_string_and_{duration,string}.vecEvalString`（`builtin_time_vec_generated.go:353, 451, 994, 1092`）在 `isNull` 后调用 `tc.AppendWarning(nil)`（§12.5 第 2 条），开工前先在 `tidb-rs` 开立 `upstream-pitfall` issue 请维护者确认不追加该 nil warning 并决定是否在 `rulings.toml` 登记。
- **测试与联动**：`timefuncs` 追加 `addsubbuild` + `timeclone`；`gen_pb_sigs.py` 消除 30 个 PB 桩；`converge.py` 验证 `builtin_time_vec_generated.go` 60/60 达成 100%。

---

## 19. 切片 TIME7：日历构造、周期与周历函数

- **对应 Go 函数类（8 个）**：`makeDateFunctionClass`、`makeTimeFunctionClass`、`periodAddFunctionClass`、`periodDiffFunctionClass`、`secToTimeFunctionClass`、`timeToSecFunctionClass`、`weekFunctionClass`、`yearWeekFunctionClass`（共 10 个签名结构体与 3 个自由辅助 `validPeriod`、`period2Month`、`month2Period`）。共计 **53 个 Go 函数**（`builtin_time.go` 32 个、`builtin_time_vec.go` 21 个），**10 个 PB 签名**。
- **核心设计**：
  - `MakeDate`：`dayOfYear <= 0 || year < 0 || year > 9999` 直接返回 NULL；对 `year < 100` 按 `year < 70` 加 2000、`70..100` 加 1900（不调用私有 `adjust_year`），先构造该年 `01-01` 并求 `timestamp_diff_of(b"DAY", *ZeroDate, start_time)`，再调 `time_from_days(ret_timestamp + day_of_year - 1)` 并过滤 `ret.is_zero() || ret.year() > 9999`。
  - `MakeTime`：用 `ArgsFallback::OwnArgs` 保持逐行短路 vs 向量 `getVecIntParam` 的求值行为，复用 `minute`/`second` 溢出截断至 `(-)838:59:59` 逻辑。
  - `PeriodAdd` / `PeriodDiff`：使用 `errors::errIncorrectArgs` 报 `"period_add"` / `"period_diff"` 参数错，严格复现 `period2Month` / `month2Period` 的 0–69 / 70–99 两位数年份转换与有符号溢出行为。
  - `SecToTime`：参数先统一按 `ETReal` 读（浮点转无符号整数用 `tidb_base::gostd::conv::f64_to_u64` 对齐 Go 截断转 `uint64`，格式化小数用 `tidb_base::gostd::strconv::format_float`），超过 `838:59:59` 截断并交 `tc.HandleTruncate`；`getFunction` 依 `arg_eval_tp`（`ETString` / 其余）推导 `retFsp` 并调 `ParseDuration(..., b.tp.GetDecimal())`。
  - `Week` / `YearWeek`：按 §12.2 A/B 类处理 `DefaultWeekFormatMode`（读取 `ctx.get_default_week_format_mode()`）、NULL mode 当 `0`（`YearWeekWithMode`）与行 `InvalidZero()` vs 向量 `IsZero()` 差异。
- **测试与联动**：`timefuncs` 追加 `weekbuild` + `timeclone`；**移除 `crates/planner/src/util/null_misc.rs:701-704` 的 4 条 `week_*`/`yearweek_*` `BLOCKED` 项并确保测试通过**；将 `"default_week_format"` 加入 `IGNORED_SYSVARS`、`SYNCED_SYSVARS` 与 `tools/ab/src/mysqltest.rs:affects_results`（§12.4 第 5 条）；`gen_pb_sigs.py` 消除 10 个 PB 桩。

---

## 20. 切片 TIME8：语句时钟、`SYSDATE`、TiDB TSO / Staleness 与全块收尾

- **对应 Go 函数类（11 个）**：`nowFunctionClass`（注册 `Now`、`CurrentTimestamp`、`LocalTime`、`LocalTimestamp`）、`currentDateFunctionClass`（`Curdate`、`CurrentDate`）、`currentTimeFunctionClass`（`CurrentTime`、`Curtime`）、`utcDateFunctionClass`、`utcTimeFunctionClass`、`utcTimestampFunctionClass`、`sysDateFunctionClass`、`tidbParseTsoFunctionClass`、`tidbParseTsoLogicalFunctionClass`、`tidbBoundedStalenessFunctionClass`、`tidbCurrentTsoFunctionClass`（16 个签名、7 个自由辅助 `GetStmtTimestamp`、`evalNowWithFsp`、`evalUTCTimestampWithFsp`、`GetStmtMinSafeTime`、`CalAppropriateTime`、`calAppropriateTime`、`getFspByIntArg`）。共计 **80 个 Go 函数**（`builtin_time.go` 52 个、`builtin_time_vec.go` 28 个），**12 个 PB 签名**（`NowWithArg`、`NowWithoutArg`、`CurrentDate`、`CurrentTime0Arg`、`CurrentTime1Arg`、`UTCDate`、`UTCTimeWithArg`、`UTCTimeWithoutArg`、`UTCTimestampWithArg`、`UTCTimestampWithoutArg`、`SysDateWithFsp`、`SysDateWithoutFsp`）。
- **核心设计**：
  - `Now*` / `CurrentDate` / `CurrentTime*` / `UTC*`：基于 `EvalContext::current_time()`，区分 `NOW`（`ModeTruncate`）、`UTC_TIMESTAMP`（`ModeHalfUp`）及 `NowWithArg` / `CurrentTime1Arg` / `UTCTimestampWithArg` 对 NULL `fsp` 的差异（§12.2 A 类），并在 `UTCDate` 严格保留 `types::UnspecifiedFsp`（`-1`）。
  - `SysDate*`：仅 `tidb_sysdate_is_now = false` 时构造，`eval_time` 调 `tidb_base::gostd::time::now().in_loc(&location(ctx))`（`ModeHalfUp`），`timefuncs` 用 `<clock>` 掩码比对（§11.4）。
  - `TiDBParseTsoLogical` / `TiDBCurrentTso`：两者在 Go 中没有 `vecEval*`（`builtin_time_vec.go` 无实现，`vectorized() == false`），Rust 标 `#[eval_fn(Int, novec)]`、`vectorized = false`；`TiDBParseTso` 注意 `convert_time_zone(&local(), &location(ctx))`（§11.3）。
  - `TiDBBoundedStaleness` / `TiDBCurrentTso`：接入 §12.4 的 `extract_logical`、`RequiredOptionalEvalProps`、`tidb_current_ts`、共享 `StmtCtx` `Arc<Mutex<StmtCache>>` 的 `StmtSafeTSCacheKey` 与 `KVStorePropReader`；`builtinTiDBBoundedStalenessSig` 按 §12.2 A 类使用 `#[eval_fn(Time, lazy)]` + `ArgsFallback::OwnArgs`；忽略 `builtinTiDBBoundedStalenessSig.Clone` 的 Go typo（开 `upstream-pitfall` issue）。在 `router/precheck.rs` 对 `tidb_current_tso` 置 `reads_tidb_current_ts = true`（§12.4 第 4 条），并将 `"tidb_sysdate_is_now"` 加入 `IGNORED_SYSVARS`、`SYNCED_SYSVARS` 与 `tools/ab/src/mysqltest.rs:affects_results`（§12.4 第 5 条）。
- **全块收尾验收**：
  - `crates/planner/tests/govec_rewrite.rs:390` 按 §12.6 第 4 条锁定 0 参 `with_current_time(Arc::new(|| Ok(unix(1700000000, 0))))` 并删除 `EXPECTED_BLOCKED` 的 `("D08.7", ...)` 项；
  - `crates/expr-pushdown/src/distsql_builtin.rs:126` 移除 `, D08.7`（与 `:636`、`tests/govec_pushdown.rs:720` 的 `"(D08.7)"` 同步），86/86 D08.7 剩余 PB 桩归零；
  - 运行 `python3 scripts/converge.py --block D08.7 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/expression/src/builtin_time*.rs` 确认 `559/559`、`0 missing, 0 extra, 0 duplicated`；
  - `tidb-rs-tracker` 中 `timefuncs` 清空 `pending`、`go test ./govec -run TestBlockCoverage` 全绿、`D08.7` 录入 `data/blocks_done.tsv`、`parts.py scan --write` 移除 `data/stubs.tsv:84` 的 `D08.7` 行（`-1`）；`tidb-rs` 确认 `scripts/check_stub_ratchet.py`（`expr-pushdown: 1` 在其余块未清前保持 `0` 差值）与全部 `scripts/check_*.py` 及非 UTC 时区 CI 全绿。

---

## 21. 所用 ID

- D00.1：表达式上下文基础定义（`expropt`）；D01.3：时间类型（`pkg/types/time.go`）；D05.2 / D05.3：会话变量与会话主流程；D08.1：表达式框架；D08.3：表达式下推（pb）；D08.5：算术与数学函数；D08.6：字符串函数；D08.7：时间函数；D08.8：CAST 函数；D08.9：杂项与控制流函数；D08.10：JSON 函数；D08.12：表达式通用工具（`util.go`）；D10.3：物理计划枚举（`ExhaustPhysicalPlans`）。
- N2：执行器 worker 并发只读 `SessionView` 视图设计；N4：表达式求值 `RpnProgram` / 驱动模型设计；N13：共享元数据只读的基础设计；M-EVAL：内置函数一份函数体、两种驱动的映射规则；M-ERRVAL：Go 的（值，错误）返回写成 `Result` 的映射规则；M-POOL：池化缓冲区别名的映射规则；R7：池化缓冲区 warning 的裁定（DOUBLE 文案与 DATE_ADD/DATE_SUB DECIMAL 文案）；R29：规划器权限 `VisitInfo` 的裁定。
- P1-1（D08.7 任务清单）：自 D08.12 继承的 `timeZone2int` 收尾项；D08.3-1：自 D08.3 继承的 PB 签名边界桩收尾项；`TIME1`–`TIME8`：完成 D08.7 剩余 56 个函数类的 8 个 PR 切片。
- VS-Join：连接垂直切片；VSJ-10：其表达式函数工作项；VSJ-10c：已完成部分（EXTRACT 与 DATE_ADD / DATE_SUB，#714）。
- L1 / L2：逐行移植 / 改写移植（来源标注等级）；upstream-pitfall / go-bug-fixed / go-bug-kept：Go 本身问题 issue 及处理标记；blocked-by：未移植边界错误标记。
