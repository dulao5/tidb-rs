# D08.7 时间函数：spec

状态：只做了 EXTRACT 一部分（工作项"EXTRACT 与 DATE_ADD / DATE_SUB 表达式函数"，#714 的第一个 PR）：`extractFunctionClass` 与 3 个签名 `builtinExtractDatetimeFromStringSig`、`builtinExtractDatetimeSig`、`builtinExtractDurationSig`（逐行版、向量版、`Clone`）。同一工作项的 DATE_ADD / DATE_SUB 一族（`addSubDateFunctionClass` 与它的签名、`baseDateArithmetical` 的辅助函数，64 个函数）在第二个 PR 中移植。本块的其余函数（NOW、DATE_FORMAT、STR_TO_DATE、TIMESTAMPDIFF 等）是后续部分，仍是 `blocked-by:D08.7`。

收敛检查（EXTRACT 部分）：`scripts/converge.py --block D08.7 --part <VS-Join functions.tsv 中 EXTRACT 的 13 行（builtin_time.go 与 builtin_time_vec.go 的 VSJ-10 行里名字含 Extract 的）> --item VSJ-10c`，matched 13/13，0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_time.rs`）。govec `cast` 领域新增 `extractbuild`（3,000 条）与 `mathclone` 的来源 `extractclone`（300 条）以及定向的 `extractyear0`（60 条），追加在原有记录之后。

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

## 所用 ID

- D01.3：时间类型（`pkg/types/time.go`）；D08.1：表达式框架；D08.3：表达式下推（pb）；D08.5：算术与数学函数；D08.7：时间函数；D08.8：CAST 函数。
- N13：共享元数据只读的基础设计；M-EVAL：内置函数一份函数体、两种驱动的映射规则。
- VS-Join：连接垂直切片；VSJ-10：其表达式函数工作项；VSJ-10c：本工作项（EXTRACT 与 DATE_ADD / DATE_SUB，#714）。
- L1 / L2：逐行移植 / 改写移植（来源标注等级）；upstream-pitfall：Go 本身问题的 issue 标签。
