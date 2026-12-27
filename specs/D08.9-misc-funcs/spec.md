# D08.9 控制流、信息、杂项函数：spec

状态：做了三部分。IN（工作项"LIKE 与 IN 表达式函数"，#712，与 D08.6 的 LIKE 一起）：`inFunctionClass` 与 6 个签名 `builtinIn{Int,String,Real,Decimal,Time,Duration}Sig`（逐行版、向量版、常量哈希表、`Clone`），IN 的 JSON 与 VECTOR 两个签名是边界桩（§4 第 4 条）。CASE WHEN（工作项"CASE WHEN 表达式函数"，#713，§7）：`caseWhenFunctionClass` 与 8 个签名 `builtinCaseWhen{Int,Real,Decimal,String,Time,Duration,JSON,VectorFloat32}Sig`（逐行版、向量版、`Clone`）。ROW 构造函数（#882，§8）：`rowFunctionClass` 与 `builtinRowSig`（`getFunction`、`Clone`、`evalString`、`vectorized`、`vecEvalString`）。本块的其余函数（IF / IFNULL、用户变量、VALUES、BIT_COUNT、GET_LOCK、信息函数等）是后续部分，仍是 `blocked-by:D08.9`。

收敛检查（IN 部分）：`scripts/converge.py --block D08.9 --part <VS-Join functions.tsv 中 builtin_other.go 与 builtin_other_vec_generated.go 的 VSJ-10 行> --item VSJ-10a`，matched 32/32（另 6 行 `X`：IN 对 JSON / VECTOR，不移植），0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_other.rs`）。CASE WHEN 部分见 §7.6。govec `cast` 领域新增 `inbuild`（4,600 条：来源 `in` 3,000、`inbit` 400、`instr` 800、`inreal` 400）与 `likeinclone`（600 条，其中约一半是 IN），追加在原有记录之后。

## 1. 范围

| Go | Rust |
|---|---|
| `inFunctionClass.getFunction`、`inFunctionClass.verifyArgs`（`builtin_other.go:89`、`:167`） | `builtin_other.rs`：`InFunctionClass`、`IN_CLASS`（至少 2 个参数），在 `builtin_registry.rs` 中注册为 `in` |
| 6 个签名的 `buildHashMapForConstArgs` | 一个函数体 `build_hash_map_for_const_args`（L2，6 个类型只在"求常量、做键"上不同） |
| 6 个签名的 `evalInt`、`Clone` | 6 个 `#[eval_fn(Int, lazy)]` 函数体与 `SigDesc`（pb code 4001–4006） |
| 6 个签名的 `vecEvalInt`、`vectorized`（`builtin_other_vec_generated.go`） | `in_vec_eval_int`（`ArgsFallback::OwnArgs`，§2.4）；`vectorized` 为 true |
| `baseInSig`（`nonConstArgsIdx`、`hasNull`）与各签名的 `hashSet` | `SigExtra::In { non_const_args_idx, has_null, hash_set: Arc<InHashSet> }`（D08.1 spec §3.5 (a) 类：构建时设置，求值只读） |
| `set.Float64Set`（IN 的 REAL 哈希表） | `HashSet<tidb_kv::set::Float64Key>`：tidb-kv 已移植的 Go `map[float64]` 键语义（`+0` 与 `-0` 同键，NaN 永远查不到、每次插入单独计数） |

结果类型与 Go 相同：BIGINT，flen 1，`BinaryFlag | IsBooleanFlag`，可为 NULL。所有参数的求值类型都取 `args[0]` 的（`argTps[i] = args[0]...EvalType()`），由 `newBaseBuiltinFuncWithTp` 给其余参数包 CAST。

## 2. 设计

### 2.1 `verifyArgs`

照 Go 移植（L1）：`args[0]` 是 BIT 列时，丢掉值为负的 `KindInt64` 常量；`MaybeOverOptimized4PlanCache` 为真时 `SetSkipPlanCache("Bit Column in (<值>)")`。之后按 `baseFunctionClass.verifyArgs` 检查参数个数（丢掉之后不足 2 个就是 Go 的参数个数错误）。

### 2.2 常量哈希表（`buildHashMapForConstArgs`）

`args[1:]` 中 `ConstLevel() == ConstStrict` 的常量按签名的求值类型求值，放进哈希表：值重复的从 `args` 中去掉；NULL 只留第一个，并置 `hasNull`；其余参数留下，记下它们在截断后的 `args` 中的下标（`nonConstArgsIdx`）。最后 `args` 截断到留下的个数。键与 Go 相同：

- INT：`map[int64]bool`，值是第一次出现的常量是否 UNSIGNED；
- STRING：`collator.Key(val)`，collator 是函数的 collation；
- REAL：`Float64Key`（见 §1 表格）；
- DECIMAL：`ToHashKey()` 的字节；
- TIME：`CoreTime` 的打包值；DURATION：纳秒数。

Go 的 `Clone` 复制 `nonConstArgsIdx`、`hasNull`，**共享** `hashSet`（`newSig.hashSet = b.hashSet`），构建后不再修改。Rust 把哈希表放在 `Arc` 里，`BuiltinFunc` 克隆时复制 `Arc`，效果相同。

由 pb 构建的签名（`getSignatureByPB`，D08.3）是 Go 的结构体字面量，`hashSet` 为 nil、`nonConstArgsIdx` 为空：Rust 中是 `SigExtra::None`，读字段时取零值（`in_fields`），逐行版与向量版都按"没有哈希表"处理，与 Go 相同。

### 2.3 逐行版

6 个函数体照 Go 移植（L1）：先求 `args[0]`，NULL 或错误就返回；哈希表非空时先查表，命中返回 1，然后只求 `nonConstArgsIdx` 的参数，否则求 `args[1:]` 全部；依次比较，命中返回 1，遇到 NULL 记下；最后返回 0，`hasNull` 时为 NULL。INT 按 Go 的四种有无符号组合比较（命中的 UNSIGNED 键与有符号的 `args[0]` 只在 `arg0 >= 0` 时算相等）。逐行版是 lazy 函数体（参数在函数体里按 Go 的顺序求值）。

### 2.4 向量版（`ArgsFallback::OwnArgs`）

Go 的向量版自己逐个求参数，不能用父表达式求好的参数列，所以 6 个签名用 `ArgsFallback::OwnArgs(in_vec_eval_int)`：参数是 RPN 子程序，由 `in_vec_eval_int` 按 Go 的顺序整列求值。行为与 Go 生成的 `vecEvalInt` 相同：结果先全部置 NULL；`args[0]` 求成列；哈希表非空时，`args[0]` 不为 NULL 的行先查表；之后要比较的参数（哈希表非空时只有 `nonConstArgsIdx`，否则 `args[1:]` 全部）每个都求成整列（任何一行出错都返回错误，已经有结果的行也一样），只在还没有结果的行上比较；没找到的行在 `args[0]`、某个参数或 `hasNull` 为 NULL 时保持 NULL，否则为 0。

## 3. 逐行版与向量版的差异（D08.1 spec §3.4 (c)，两个驱动各自跟随 Go）

| | 逐行版 | 向量版 |
|---|---|---|
| 求哪些参数 | 找到第一个相等的就停 | 每个要比较的参数都整列求值（warning、错误都会出现） |
| DECIMAL 的哈希键 | 总是先求 `args[0]` 的 `ToHashKey` | 只在哈希表非空时求 |
| REAL 的比较 | `==`（NaN 不等于 NaN） | `cmp.Compare(arg0, arg1) == 0`（`builtin_other_vec_generated.go:368`；NaN 等于 NaN） |

DURATION 的向量版也用 `cmp.Compare`（`:534`），比较的是纳秒数，与逐行版的 `Duration.Compare` 结果相同。

Rust 的逐行驱动与向量驱动分别与关闭 / 打开向量化的 Go 相同（govec `inbuild` 的 `row` / `vec` 两部分逐条比对）。`cmp.Compare` 用 `tidb_base::gostd::cmp::compare`。

## 4. 已知差异与边界

1. **共享的哈希表放在 `Arc` 里**（`builtin_other.go:247` 等 6 处 `Clone`）：Go 共享 map，Rust 共享 `Arc`，调用方看不到区别。
2. **`buildHashMapForConstArgs` 合成一个函数体**（`builtin_other.go:204`、`:318`、`:414`、`:506`、`:609`、`:702`）：L2，求值与键的差别按类型分派，步骤与 Go 相同。
3. **REAL 哈希表用 `HashSet<Float64Key>`**（`builtin_other.go:414-455`）：键语义来自 tidb-kv 的 `Float64Key`，与 Go 的 `map[float64]struct{}` 相同。
4. **IN 对 JSON 与 VECTOR 是边界桩**（`builtin_other.go:155-160`）：`args[0]` 是 JSON 或 VECTOR(FLOAT32) 时构建返回 `blocked-by:D08.9`（`builtin_in_json_sig`、`builtin_in_vector_float32_sig`，tracker `stubs.tsv` 已登记）。JSON 函数是 D08.10，目标查询中没有这两种 IN。govec 中 Go 能构建、tidb-rs 返回边界的记录在 `govec_cast.rs` 的 `EXPECTED_IN_BOUNDARY` 中按 op 固定：`inbuild` 281 条、`mathclone` 50 条（共 331 条）。其他求值类型返回 Go 的错误文字 `<类型> is not supported for IN()`。
5. **下推时的 warning**：`In{Decimal,Duration,Int,Real,Time}` 在 TiKV 上对每个参数都求值，Go 的逐行版在 `args[0]` 为 NULL 时直接返回，两边的 warning 可能不同。这是已有的 upstream-pitfall #493 的同一类，`copr_eval_oracle` 的 `KNOWN_MISMATCHES` 登记了这 5 个签名；`InString` 另有 collation 分叉（#524，`FORK_DIVERGENCES`）。
6. **预处理语句中的 `IN (?, ?)`**：PoC 的语句 IR（`crates/sql/src/ir.rs`，已冻结）拒绝 `IN`。这不需要改 PoC：新栈能准备这条语句、PoC 不能时，路由器（`crates/poc/session/src/router`，`prepare_inner_bytes`）把语句归新栈所有（`Owner::New`），EXECUTE 也在新栈执行。路由器测试 `prepared_in_list_is_owned_by_the_new_stack` 覆盖 `SELECT c FROM sbtest1 WHERE id IN (?, ?)` 与 `SELECT ? IN (1, 2)`。
7. **IN 对 INT 中按位相同、符号不同的常量照 Go 处理**（#765，`upstream-pitfall`，`go-bug-kept`：负责人 2026-12-05 决定保留 Go 的行为）：Go 的 `buildHashMapForConstArgs`（`builtin_other.go:204`，剪枝在 `:229`）按 int64 位作哈希键，`18446744073709551615`（无符号）与 `-1`（有符号）同键，后一个被当成重复删掉；`evalInt`（`:257`，查表在 `:266-267`）又因符号不同拒绝匹配，于是 `SELECT -1 IN (18446744073709551615, -1)` 返回 0（MySQL 返回 1，换个顺序返回 1）。TiKV 有同样的问题（`third_party/tikv/tidb_query_expr/src/impl_compare_in.rs`：按位作键、保留第一个常量），下推后的 `in(...)` 也只有第一个常量。tidb-rs 照 Go 移植，不修正。因为剪枝后的列表也决定范围，计划也与 Go 相同：列表 `(18446744073709551615, -1)` 在有符号的主键或索引列上只剩溢出的常量，范围构建器把它丢掉，Go 与 tidb-rs 都规划成 TableDual（漏掉 -1 那一行）；`(-1, 18446744073709551615)` 规划成 `PointGet(-1)` / 索引范围 `[-1,-1]`（在 v8.5.8 上用 tracker 的 findbest 工具实测）。测试 `in_drops_a_constant_whose_bits_collide_across_signedness_as_go_does`（结果与下推后的表达式）与 `in_with_colliding_constants_plans_the_access_path_as_go_does`（访问路径与结果行）固定 Go 现在的行为；Go 修正后要改这两个测试。

## 5. 移植后新暴露的已有偏离

以前在 `IN` / `LIKE` 处就返回 `blocked` 的规划器向量记录，现在能构建了，其中 6 条显示了**已有的、与 IN / LIKE 无关**的偏离（差异不在 IN 或 LIKE 的代码里）：

1. **原地修改共享的常量或类型**（D08.4 spec §4 第 1 条，D08.8 spec §4.6，upstream-pitfall #104）：表达式改写器让几个函数共用一个节点（非常量列表的 `a IN (x, y)` 是 `a = x OR a = y`，`a BETWEEN l AND r` 是 `a >= l AND a <= r`）。Go 中后一个比较对 YEAR 常量的调整（1 改成 2001）、`RemoveMutableConst` 去掉参数标记、后一个 `CAST(.. AS DOUBLE)` 对 DECIMAL 除法的 `PropagateType`（flen / decimal），都原地写进共享节点，前一个函数也看到；tidb-rs 改副本。`crates/planner/tests/govec_rewrite.rs` 的 `KNOWN_ALIASING_DIFFS` 逐条登记了 5 条（表达式与不同的 JSON 位置，其余部分必须与 Go 相同）。其中 YEAR 的一条（`true BETWEEN q AND n`）从 SQL 能看到结果不同，已补充到 #104。
2. **谓词化简按列的 UniqueID 而不是指针比较**（D09.14 spec §4 第 2 条）：`crates/planner/tests/govec_optdriver.rs` 的 `KNOWN_PLAN_DIFFS` 登记了 1 条（Go 保留 `b != 8`，tidb-rs 去掉；结果行相同）。

这两张表里的记录如果变得与 Go 相同，测试会失败（要求删掉该行），不会悄悄吸收新的差异。

## 6. 测试

- govec `cast` 领域（tracker `govec/domains/cast_likein.go`，tracker 的 cast 领域把这 4 个 Go 文件列为 `Files`，其余函数在 `Exempt` 中写明属于本块的后续部分）：
  - `inbuild`：来源 `in`（各种比较类型的列：有 / 无符号整数、DOUBLE、FLOAT、DECIMAL、各种字符集的字符串、BIT / ENUM / SET、YEAR、DATE / DATETIME / TIMESTAMP、TIME；常量取自列自己的行以便命中和重复，另有其他类型的常量、NULL 常量、其他列、列的 CAST）、`inbit`（BIT 列对正负整数常量，`verifyArgs`）、`instr`（大小写不敏感与 PAD SPACE collation 下的 `'a'` / `'A'` / `'a '`）、`inreal`（`+0` / `-0` 与重复值）。
  - `mathclone`（来源 `likeinclone`）：克隆后交替求值原表达式和克隆，结果逐条比对。
  - 回放：`crates/expression/tests/govec_cast.rs`（`cast_math` 把 `inbuild` 交给 `arbuild`）。
- `copr_eval_oracle`：6 个签名对 TiKV 比对（每种 PAIR_TYPE 的三列 IN；BIGINT、BIGINT UNSIGNED、DOUBLE 对常量 0、-1、1、NULL；BIGINT、BIGINT UNSIGNED 对 `18446744073709551615, -1` 的两种顺序，#765：TiKV 的常量哈希表也按 int64 位作键、保留第一个，与 Go 相同，见 §4 第 7 条）。
- 规划器的向量回放：IN 不再计入 `EXPECTED_BLOCKED`（`govec_rangerbuild`、`govec_logicalrules`、`govec_cardinality`、`govec_selectbuild`、`govec_postprocess`、`govec_findbest`、`govec_optdriver`、`govec_rewrite` 的计数已按实际结果更新）；`rule_max_min_eliminate` 与 `null_misc` 的单元测试改为期望能构建 IN。
- 会话级测试 `like_and_in_run_with_exact_rows_and_column_metadata`：选择列表与 WHERE 中的 `IN`、`NOT IN`，以及二进制协议的预处理 `k IN (?, ?)`（三组参数，第二次起命中计划缓存，warning 数为 0），逐行比对结果和列元数据。

## 7. CASE WHEN（工作项"CASE WHEN 表达式函数"，#713）

### 7.1 范围

| Go | Rust |
|---|---|
| `caseWhenFunctionClass.getFunction`（`builtin_control.go:325`） | `builtin_control.rs`：`CaseWhenFunctionClass`、`CASE_WHEN_CLASS`（至少 1 个参数），在 `builtin_registry.rs` 中注册为 `case`（因此也在 `PORTED_FUNCTION_CLASSES` 中，路由器的预检查按这张表放行） |
| 8 个签名的 `evalXxx`（`builtin_control.go:412`、`:448`、`:484`、`:520`、`:556`、`:592`、`:628`、`:662`）与 `Clone` | 8 个 `#[eval_fn(Xxx, lazy)]` 函数体（共用 `case_when_pick` 找到要求值的分支）与 `SigDesc`：pb code 4208–4214（`CaseWhenInt` … `CaseWhenJson`）；VECTOR(FLOAT32) 的 pb code 为 0（Go 注释掉了 `setPbCode`），不能下推 |
| 7 个签名的 `vecEvalXxx`、`fallbackEvalXxx`、`vectorized`（`builtin_control_vec_generated.go`） | `ArgsFallback::EveryArg`（与 COALESCE 相同，§7.3）；`vectorized` 为 true。VECTOR(FLOAT32) 没有向量版（`novec`，`vectorized` 为 false），与 Go 相同 |
| `TryPushCastIntoControlFunctionForHybridType` 的 CASE 分支（`builtin_cast.go:2769-2792`，属于 D08.8 类型转换） | `builtin_cast.rs`：以前三个分支（IF、CASE、ELT）都是 `unimplemented!` 的临时桩（这三个函数都不能构建，走不到）；CASE 能构建以后，CAST 到 INT / DOUBLE 时 THEN 或 ELSE 是 ENUM / SET 的 CASE 会走到这里，所以随本部分移植 CASE 分支（§7.4）。IF（本块后续部分）与 ELT（D08.6）的分支仍是临时桩 |

函数清单是 `specs/VS-Join/functions.tsv` 中 `builtin_control.go` 与 `builtin_control_vec_generated.go` 的 VSJ-10 行（38 个）。同一文件中的 IF / IFNULL 是本块后续部分，仍是 `blocked-by:D08.9`。

### 7.2 结果类型（与 Go 逐步相同）

1. THEN 与 ELSE 交给 `InferType4ControlFuncs`（随 COALESCE 已移植，D08.4）：`AggFieldType` 合并 MySQL 类型（例如两个 VAR_STRING 常量合并成 VARCHAR），`AggregateEvalType` 定求值类型与 UNSIGNED / BINARY 标志，再按求值类型定 decimal、字符集与排序规则（CASE 分支：`CheckAndDeriveCollationFromExprs`，任一参数是二进制串或非字符串时加 `BinaryFlag`）、长度；ENUM / SET 按求值类型改成 BIGINT 或 VARCHAR。
2. 清掉 `NotNullFlag`（所有 WHEN 都不成立时结果是 NULL）。
3. 每个 WHEN 用 `wrapWithIsTrue(keepNull = true)` 包起来（非整数的 WHEN 变成 `istrue_with_null`）。
4. `newBaseBuiltinFuncWithFieldTypes` 的参数类型：WHEN 是它自己的类型，THEN / ELSE 是结果类型的副本（所以字符串结果会给参数包 `CAST(.. AS CHAR)`）。排序规则推导对 CASE 只看 THEN / ELSE（`deriveCollation` 的 CASE 分支，已移植）。
5. 把 base 的字符集与排序规则抄回结果类型，结果类型成为签名的类型；INT 的 decimal 置 0，STRING 的 decimal 置 `UnspecifiedLength`。其他求值类型返回 Go 的错误文字 `<类型> is not supported for CASE WHEN`。

常量折叠（`caseWhenHandler`，`constant_fold.go:120`）与表达式改写器的 `CASE`（`case_to_expression`）以前已经移植，现在通过注册表构建出真正的 CASE。

### 7.3 逐行版与向量版

- 逐行版（`evalXxx`）：按顺序求 WHEN，第一个不为 NULL 且不为 0 的 WHEN 求对应的 THEN；都不成立时有 ELSE 求 ELSE，否则返回 NULL。只求走到的参数，没走到的分支即使会出错也不出错。
- 向量版（`vecEvalXxx`）：按 WHEN0、THEN0、WHEN1、THEN1 …、ELSE 的顺序把每个参数整列求值；任何一个参数出错或产生新 warning，就去掉这些 warning，整个 chunk 改用逐行版（`fallbackEvalXxx`）。Rust 的 `ArgsFallback::EveryArg` 就是这个行为：按顺序求每个参数列，出错或有新 warning 时截断 warning、逐行调用同一个函数体（`eval_rows_into` 标注为 `fallbackEvalXxx`）；全部成功时向量驱动逐行选取已经求好的参数值。所以两个驱动对同一输入的结果、错误与 warning 都与 Go 关闭 / 打开向量化时相同（例如 `CASE WHEN c THEN 7 ELSE c / 0 END`：没有行走到 ELSE 时，向量版因 ELSE 列出错而退回逐行版，结果不出错）。

### 7.4 `TryPushCastIntoControlFunctionForHybridType` 的 CASE 分支

照 Go：目标类型是 INT（`WrapWithCastAsInt`）或 DOUBLE（`WrapWithCastAsReal`），并且某个 THEN 或 ELSE 是 ENUM / SET（BIT 除外）时，给每个 THEN 和 ELSE 包上这个 CAST，用 `funcs[ast.Case]`（注册表的 `function_class("case")`）重新构建签名，节点的类型取新签名的 `getRetTp()`（字符串结果长度超过 65535 时改成 MEDIUMBLOB / LONGBLOB，govec `casecast` 记录覆盖了这一点）。重新构建失败时返回原表达式（Go 保留已经原地包上的 CAST，见 §7.5 第 2 条）。差异见 §7.5 第 1、2 条。

### 7.5 已知差异与边界

1. **原地修改换成改副本**（`builtin_cast.go:2781-2791`）：Go 原地改 CASE 节点的参数和签名，所有持有这个节点的地方都看到新的 CASE；Rust 的节点不可变，共享的节点先复制再改（与 `with_type_mut` 相同，D08.1 spec §4），其他持有者保留旧的 CASE。这是 D08.4 spec §4 第 1 条、D08.8 spec §4.6 的同一类（upstream-pitfall #104），单元测试 `cast_of_case_with_enum_branch_is_pushed_into_the_branches` 检查了这一点。
2. **CAST 出错时**（`builtin_cast.go:2782`、`:2785`，`WrapWithCastAsInt` / `WrapWithCastAsReal` 经 `BuildCastFunction`（`:2459-2463`）只记日志）：Go 拿到一个没有签名的 CAST 节点继续构建 CASE，之后求值会出问题；tidb-rs 返回原表达式。**重新构建失败时**（`:2787-2789`）：Go 的 `args := sf.GetArgs()` 是签名自己的切片，`args[i+1] = wrapCastFunc(..)` 在 `getFunction` 之前已经写进去，`getFunction` 失败时 Go 返回的节点 THEN / ELSE 已经包上 CAST、签名却是旧的；tidb-rs 返回原节点。两条路径都走不到：CAST 到 INT / DOUBLE 对 ENUM / SET / 其他 THEN 不会出错，CAST 到 INT / DOUBLE 的结果类型也总能重新构建。
3. **CASE WHEN 自身没有行为差异**：`case_when_pick` 合并 8 个 `evalXxx` 的分支选择、向量版用 `ArgsFallback::EveryArg` 都是 L2 结构调整，步骤、求值顺序与错误顺序与 Go 相同。
4. **下推**：7 个签名（除 VECTOR(FLOAT32)）可以下推到 TiKV（`infer_pushdown.rs` 已列出 `case`），`copr_eval_oracle` 逐个对 TiKV 比对，没有新的不一致，所以从 `NOT_COVERED` 中删掉了这 7 行；IF / IFNULL 仍在其中。`getSignatureByPB` 的边界桩从 309 个减到 302 个（D08.3 spec §6.1）。
5. **移植后新暴露的已有偏离**：以前在 `CASE` 处就返回 `blocked` 的规划器向量记录（`govec_rewrite` 的 D08.9 计数从 447 降到 168；同时调用字符串函数的 8 条现在停在字符串函数处，D08.6 计数从 130 升到 138）现在能构建，其中 2 条显示**已有的、与 CASE 无关**的偏离，登记在 `KNOWN_ALIASING_DIFFS`：
   - `FoldConstant`（`constant_fold.go:48`）把 CASE 的 repertoire 写进折叠结果。`case when true then j else -3 end` 折叠成列 `j`，Go 中这是 schema 的 `*Column`，所有引用共享（D09.2 spec §5 第 3 条），比较里的 `j` 也是 UNICODE；tidb-rs 只改了折叠结果的副本，比较里的 `j` 按 ENUM 类型推出 ASCII。
   - `PropagateType`（`expression.go:1211`）：与 `i` 比较时的 `CAST(.. AS DOUBLE)` 原地改了共享的 DECIMAL CAST 的 flen / decimal（§5 第 1 条的同一类）。

### 7.6 收敛与测试

收敛检查：`scripts/converge.py --block D08.9 --part <VS-Join functions.tsv 中 builtin_control.go 与 builtin_control_vec_generated.go 的 VSJ-10 行> --item VSJ-10b`，matched 38/38，0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_control.rs`、`crates/expression/src/eval/mod.rs`）。没有新增或删除边界桩。

- govec `cast` 领域（tracker `govec/domains/cast_zcasewhen.go`，追加在原有记录之后；两个 Go 文件列为 `Files`，IF / IFNULL 的函数在 `Exempt` 中写明属于本块的后续部分），共 4,800 条：
  - `casebuild`（`arbuild` 的同一个操作：`NewFunctionBase` / `NewFunction` / `NewFunctionTryFold` 构建 `case(...)`，然后关闭、打开向量化各求值一次）：来源 `case` 3,000 条（1–4 组 WHEN / THEN，有或没有 ELSE；WHEN 是整数列、比较、各种比较类型的列与常量；THEN / ELSE 是各种比较类型的列：有 / 无符号整数、DOUBLE、FLOAT、DECIMAL、各种字符集的字符串、BIT / ENUM / SET、YEAR、DATE / DATETIME / TIMESTAMP、TIME、JSON、VECTOR，以及常量（包括 NULL 类型的 NULL）和 CAST，一半记录所有 THEN 同一类型，8 个签名都覆盖到）、`casefb` 800 条（某个 WHEN、THEN 或 ELSE 在部分行上出错或产生 warning：除以 0、BIGINT 溢出、截断，前面的 WHEN 在部分行上为假或 NULL，覆盖向量版退回逐行版）、`casecast` 600 条（外层 CASE 中对 THEN 为 FLOAT / BIT / ENUM / SET 的 CASE 做 CAST 到 INT / DOUBLE，覆盖 §7.4）；
  - `mathclone`（来源 `caseclone`）400 条：克隆后交替求值原表达式和克隆。
  - 回放：`crates/expression/tests/govec_cast.rs`（`cast_math` 把 `casebuild` 交给 `arbuild`）。用本地按 tracker 生成器生成的文件回放，4,800 条全部与 Go 相同；提交的向量来自 tracker CI（amd64 与 arm64）。
- 单元测试（`crates/expression/tests/builtin_unit.rs`）：`case_when_vector_version_falls_back_when_an_unchosen_branch_fails`（两个驱动：没走到的 ELSE 出错时结果不出错，走到时出错，没有 ELSE 时为 NULL）；`cast_of_case_with_enum_branch_is_pushed_into_the_branches`（§7.4 与 §7.5 第 1 条）。
- `copr_eval_oracle`：7 个可下推的签名对 TiKV 比对（§7.5 第 4 条）。
- 规划器的向量回放：`govec_rewrite` 的 `EXPECTED_BLOCKED` 与 `KNOWN_ALIASING_DIFFS` 已按实际结果更新（§7.5 第 5 条）；其他规划器向量测试不变。
- 会话级测试 `case_when_runs_with_exact_rows_and_column_metadata`：选择列表中的字符串 CASE（VARCHAR(5)，flag 0，utf8mb4）与简单 CASE 形式的整数 CASE（INT(11)，`BinaryFlag`，binary），以及 WHERE 中下推到协处理器的 `CaseWhenString` / `CaseWhenInt`，逐行比对结果和列元数据（测试的 MockClient 按 TiKV 的 `case_when` 求值）。

## 8. ROW 构造函数（#882）

### 8.1 范围

| Go | Rust |
|---|---|
| `rowFunctionClass.getFunction`（`builtin_other.go:859`） | `builtin_other.rs`：`RowFunctionClass`、`ROW_CLASS`（`BaseFunctionClass` 取自 `builtin_registry_gen.rs`，对应 `builtin.go:904` 的 `ast.RowFunc`，`minArgs = 2, maxArgs = -1`），在 `builtin_registry.rs` 的 `PORTED_FUNCTION_CLASSES` 中注册为 `ast::RowFunc`（`"row"`） |
| `builtinRowSig.Clone`（`builtin_other.go:879`） | `builtin_other.rs`：`builtinRowSig` 静态 `SigDesc`（无额外状态，`SigExtra::None`），克隆经 `BuiltinFunc::clone_from_base` / `BuiltinFunc::clone` 复制 `args`、`tp` 与 collation 信息 |
| `builtinRowSig.evalString`（`builtin_other.go:886`） | `builtin_other.rs`：`row_eval_string`（`SigDrivers::String` 中的逐行驱动），直接 `panic!("builtinRowSig.evalString() should never be called.")` |
| `builtinRowSig.vectorized`（`builtin_other_vec.go:42`） | `builtin_other.rs`：`builtinRowSig.vectorized = true` |
| `builtinRowSig.vecEvalString`（`builtin_other_vec.go:46`） | `builtin_other.rs`：`row_vec_eval_string`（`ArgsFallback::OwnArgs(row_vec_eval_string)`，§8.3），直接 `panic!("builtinRowSig.vecEvalString() should never be called.")` |

说明：

- **`GetBuiltinList` 仍然跳过 `"row"`**：Go 的 `GetBuiltinList`（`builtin.go:1009`）将 `ast.RowFunc` 列在 `notImplementedFunctions` 中；Rust 的 `builtin_registry.rs:87` 已将 `ast::RowFunc` 列在 `not_implemented_functions` 中。将 `ast::RowFunc` 加入 `PORTED_FUNCTION_CLASSES` 后，`get_builtin_list()` 仍跳过 `"row"`，与 Go 一致。
- **`pbCode = 0`**：Go 的 `rowFunctionClass.getFunction` 不调用 `setPbCode`，`builtinRowSig` 的 `pb_code` 为 0（`tipb.ScalarFuncSig_Unspecified`），`infer_pushdown` 拒绝下推；`distsql_builtin.go` 中没有 `RowFunc` 的签名映射，所以 `D08.3` `getSignatureByPB` 的 57 个边界桩不变。
- **`PopRowFirstArg` 不在 #882 范围内**：`tasks.md` 的 `P1-2`（`D08.12`，`pkg/expression/util.go:1236`）依赖 `ROW()` 构建剩余元组；Go v8.5.8 中 `PopRowFirstArg` 没有非测试调用方（仅在 `pkg/expression/util_test.go` 中调用），#882 完成后不再阻断它，仍留待需要时再移植。
- `builtin_other.go` 与 `builtin_other_vec.go` 的其余函数（用户变量 `setVar`/`get*Var`、`lock`/`releaseLock`、`values*`、`bitCount`、`getParam`、`sleep`）是本块的后续部分，仍是 `blocked-by:D08.9`。

### 8.2 构建、类型推导与改写路径

1. **构建与类型推导**（照 Go `builtin_other.go:859-873`、L1）：
   - `c.verifyArgs(args)` 使用内嵌 `BaseFunctionClass` 检查参数个数：至少 2 个参数，上限不限（`minArgs = 2, maxArgs = -1`），不足 2 个报 `ErrIncorrectParameterCount`（1582）。
   - `newFunctionImpl`（`scalar_function.go:255-258` / `scalar_function.rs:946-948`，已就位）对 `ast.RowFunc` 跳过 `typeInferForNull`：不让 `ROW` 内的兄弟参数相互推导 `NULL` 参数的类型（例如 `('abc', 1) = (null, 0)` 中的 `null` 要在改写器拆成 `'abc' = null` 时才推成 STRING，不能在 `row(null, 0)` 中被 `0` 推成 INT）。
   - `argTps` 逐参数取各自当前的 `EvalType()`（`args[i].GetType(ctx.GetEvalCtx()).EvalType()`；其中 `TypeNull`、`TypeEnum`、`TypeSet` 等得 `ETString`，`TypeBit` 得 `ETInt`），然后调用 `newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, argTps...)`。
   - `deriveCollation`（`collation.go:245-352` / `collation.rs:221-391`）没有 `ast.RowFunc` 分支，走默认分支：返回连接的字符集与排序规则（`ctx.GetCharsetInfo()`）、`CoercibilityCoercible`、ASCII 字符集时 repertoire 为 `ASCII` 否则为 `UNICODE`。多个字符串参数之间的 collation 冲突不在 `ROW` 构建时检查，留给改写展平后的逐列比较推导。`HandleBinaryLiteral`（`builtin_convert_charset.go` / `builtin_convert_charset.rs`）也不包含 `ast.RowFunc`，对字符串参数不做 `to_binary` / `from_binary` 包装。
   - 结果类型由 `newReturnFieldTypeForBaseBuiltinFunc("row", ETString, ec)` 生成：`TypeVarString`，`flen = UnspecifiedLength`（-1），`decimal = UnspecifiedLength`（-1），flag 为 0（无 `BinaryFlag`、`NotNullFlag`、`IsBooleanFlag`），字符集与排序规则取 `ec`。改写器 `rowToScalarFunc` 虽然把 `rows[0].GetType(...)` 作为 `retType` 传入 `newFunction`，但 `newFunctionImpl`（`scalar_function.go:267-269` / `scalar_function.rs:975-979`）在签名 `getRetTp()` 不为 `TypeUnspecified` 时用签名的 `TypeVarString` 覆盖它。
   - **函数特征**（`function_traits.go:54`、`:118` / `function_traits.rs:50`、`:107`，已就位）：`ast.RowFunc` 在 `unFoldableFunctions`（`ConstLevel()` 返回 `ConstNone`，常量折叠不折叠 `row(...)`）和 `IllegalFunctions4GeneratedColumns`（生成列禁止使用 `ROW`）中。
2. **改写路径如何展平 `ROW`**（对照 `pkg/planner/core/expression_rewriter.go` 与 `crates/planner/src/core/expression_rewriter.rs`）：
   - `Leave` 遇到 `*ast.RowExpr` 时调用 `rowToScalarFunc`（`expression_rewriter.go:2231` / `expression_rewriter.rs:1956`），从 `ctxStack` 弹出子节点并构造 `ast.RowFunc` 标量函数（不在此处限制嵌套行，因此 `ROW(1, ROW(2, 3))` 可以构造，交由外层比较或检查处理）。
   - **非比较上下文拒绝多列行**：`CheckArgsNotMultiColumnRow`（`util.go:1217` / `util.rs:1457`，`GetRowLen != 1` 时报 `ErrOperandColumns(1)`，`1241 Operand should contain 1 column(s)`）在 `rewriteExprNode` 出口（如顶层 `SELECT (1, 2)`）、`CAST`、`CASE` 的 `WHEN`/`THEN`/`ELSE`（简单 CASE 的 `value` 不查，Go 与 Rust 一致）、`LIKE`/`ILIKE`、`REGEXP`、`BETWEEN`、`FuncCall` 参数以及一元运算（`+` 原样返回、由父节点或顶层检查）、非比较二元运算、`IS NULL`、`IS TRUE/FALSE` 中拦住多列行。`SetCollationExpr` 修改 `ScalarFunction` 的排序规则与 coercibility 后仍保持 `func_name = "row"`，长度仍是列数。
   - **行比较改写**（`constructBinaryOpFunction`，`expression_rewriter.go:410` / `expression_rewriter.rs:806`）：先用 `GetRowLen` 检查两侧列数是否相等（不等报 `ErrOperandColumns(lLen)`）；`=` / `<=>` 按列递归构建比较并用 `ComposeCNFCondition`（`AND`）连接，`!=` 按列递归并用 `ComposeDNFCondition`（`OR`）连接，`<` / `<=` / `>` / `>=` 按字典序递归展开为 `(l[0] = r[0] AND ... AND l[i] op_i r[i])` 的 `OR` 析取（对 `<=` / `>=`，前缀列退化为 `<` / `>`，末列保留 `<=` / `>=`）。
   - **行 `IN` 列表改写**（`inToExpression`，`expression_rewriter.go:1981` / `expression_rewriter.rs:1653`）：先检查左操作数与列表每一项的 `GetRowLen` 是否一致（否则报 `ErrOperandColumns(l)`）；因为 `ROW` 的 `l >= 2` 且类型为 `TypeVarString`（`leftIsNull` 为假），不进入单列同类型的 `in` 函数分支，也不做 `deriveCollationForIn` / `castCollationForIn`（两者均在 `colLen != 1` 时直接返回），而是对列表每一项调用 `constructBinaryOpFunction(args[0], item, EQ)` 展平，再用 `ComposeDNFCondition`（`OR`）连接（`NOT IN` 再包 `UnaryNot`）。
   - **核对结论**：经逐分支核对，`crates/planner/src/core/expression_rewriter.rs` 对行比较与行 `IN` 列表的改写路径、错误码和边界检查与 Go 一致，没有缺失分支或逻辑偏离（子查询相关分支 `buildSemiApplyFromEqualSubq`、`handleCompareSubquery`、`handleInSubquery`、`handleScalarSubquery` 仍按 `D09.2` spec §4 留在 `blocked-by:D09.6`）。

### 8.3 逐行版与向量版

- Go 中 `builtinRowSig.vectorized()` 返回 `true`（`builtin_other_vec.go:43`），`evalString` 与 `vecEvalString` 均直接 panic：
  - 逐行版：`panic("builtinRowSig.evalString() should never be called.")`（`builtin_other.go:887`）
  - 向量版：`panic("builtinRowSig.vecEvalString() should never be called.")`（`builtin_other_vec.go:47`）
- 正常查询在改写阶段就展平或拒绝 `ROW`，不会在求值时见到 `builtinRowSig`；但直接通过 `EvalExpr`（`expression.go:642-785`）对 `builtinRowSig` 求值时，0 行 chunk 与非空 chunk 在两种模式下有明显区别：
  - **逐行模式**（`!vecEnabled || !expr.Vectorized()`）：`EvalExpr` 按 `input.NumRows()` 迭代调用 `expr.EvalString`。0 行 chunk 时循环 0 次，直接返回空字符串列（**不** panic，也不求子节点）；非空 chunk 时在第 0 行进入 `evalString` 并立即 panic（也不求子节点）。
  - **向量模式**（`expr.Vectorized() && vecEnabled`）：`EvalExpr` 直接调 `expr.VecEvalString(ctx, input, result)`（`ScalarFunction.VecEvalString` 直接转调 `sf.Function.vecEvalString`），**既不检查 `input.NumRows()`，也不先求子节点**，因此在 0 行和非空 chunk 上都立即 panic。
- Rust 用 **`ArgsFallback::OwnArgs(row_vec_eval_string)`**（D08.1 spec §3.6）：
  - 若用 `ArgsFallback::None`，RPN 会先编译并求值所有子节点再调用 `ROW`，当子节点出错或产生 warning 时会先返回错误或写入 warning，偏离 Go。改用 `ArgsFallback::OwnArgs` 编译为 `RpnNode::RowFallback` 后，`row_fallback_call` 只先检查调用方要求的求值类型是否匹配（不匹配时同 Go 返回 `baseBuiltinFunc` 错误），随即直接调用 `row_vec_eval_string`，**不调用 `eval_arg`、也不判断行数**，因此在 0 行与非空 chunk 上都与 Go 同样立即 panic。
  - 当某个子节点不可向量化（`is_children_vectorized()` 为假，使 `ScalarFunction::vectorized()` 为假）时，`eval_expr` 走逐行循环，0 行返回空列、非空行在第 0 行调用 `row_eval_string` panic，同样与 Go 一致。

### 8.4 已知差异与边界

1. **`rowFunctionClass` 与 `builtinRowSig` 本身没有与 Go 不同的行为**：参数个数检查、跳过 `typeInferForNull`、`TypeVarString` 结果类型与默认字符集/排序规则、`vectorized() = true`、以及逐行与向量驱动在 0 行与非空 chunk 下的求值/panic 行为和消息原文均与 Go v8.5.8 一致。
2. **参数包装经由 `newBaseBuiltinFuncWithTp`**（`D08.2` spec §4）：`WrapWithCastAs*` 构建失败时 Go 记日志后返回无签名节点、Rust 返回错误；对 `rowFunctionClass` 而言，`argTps[i]` 直接取自 `args[i]` 自己的 `EvalType()`，各 `WrapWithCastAs*` 均直接返回原节点（仅带 `ParseToJSONFlag` 的 JSON 参数会按与 Go 相同的规则包 `CastAsJSON`），不会触发包装失败路径。
3. **`GetBuiltinList` 与下推**：与 Go 一致，`GetBuiltinList` 跳过 `ast::RowFunc`；`pbCode = 0`，`infer_pushdown` 拒绝下推（`distsql_builtin.go` 无对应 pb code）。
4. **范围外条目**：`PopRowFirstArg`（`tasks.md` `P1-2`，属 `D08.12`）与子查询路径中构建 `ast.RowFunc` 的分支（`D09.6`）不在 #882 范围内。

### 8.5 决定

按《宪章》第九条（"谁来决定"）：

- **维护者已定**（第九条第 2 款，内部设计与测试方式，不单独询问负责人）：
  1. `builtinRowSig` 使用 `ArgsFallback::OwnArgs(row_vec_eval_string)`，保证向量路径在 0 行 chunk 与子节点有错时都不先求子节点而直接 panic，与 Go `EvalExpr` 一致（§8.3，沿用 `D08.1` spec §3.6 既定机制）。
  2. `PopRowFirstArg`（`tasks.md` `P1-2`，属 `D08.12`）与子查询构建 `ast.RowFunc` 的分支（`D09.6`）不在 #882 范围内，保持现有分界。
  3. govec 在 `cast` 领域追加 `rowbuild` 与 `mathclone`（来源 `rowclone`），规划器用既有 `govec_rewrite` 解堵计数，会话层用 TPC-C 的 `stock` 边界批次与 `del_order_line_sum_batch` 做 strict 模式 `EXPLAIN` 对照。
- **需要负责人决定**（第九条第 1 款）：无。

### 8.6 收敛与测试

- **收敛检查**：`scripts/converge.py --block D08.9 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/expression/src/builtin_other.rs` 覆盖 `ROW` 全部 5 个 Go 函数（`builtin_other.go` 3 个：`rowFunctionClass.getFunction`、`builtinRowSig.Clone`、`builtinRowSig.evalString`；`builtin_other_vec.go` 2 个：`builtinRowSig.vectorized`、`builtinRowSig.vecEvalString`），matched **37/679**（IN 32 + ROW 5），0 extra，0 duplicated，无新增或删除边界桩（`scripts/check_stub_ratchet.py` 基线不变，仍为 460；`D08.9` 桩数 18 不变）。
- **govec `cast` 领域**（tracker `govec/domains/cast_zrow.go`，追加在原有记录之后；`pkg/expression/builtin_other_vec.go` 列入 `Files`，其余未移植函数在 `rowExempt` 中说明；同时从 `cast_likein.go` 的豁免表移除了 `ROW` 的 3 个函数），共新增 **720 条**记录，Rust 回放（`crates/expression/tests/govec_cast.rs` / `cast_math`）0 差异：
  - `rowbuild`（`arbuild` 同一操作：用 `NewFunctionBase` / `NewFunction` / `NewFunctionTryFold` 构建 `row(...)` 后关闭、打开向量化各求值一次）：600 条，覆盖 ≥2 个参数的各类列与常量、`NULL` 常量与 `typeInferForNull` 跳过、0/1 个参数报 `ErrIncorrectParameterCount`（1582）、不同 collation 字符串组合、嵌套 `row`、除零子表达式（验证求值前不先求子节点）、不可向量化子表达式（`CASE` over `VECTOR`），以及 0 行与非空 chunk；
  - `mathclone`（来源 `rowclone`）：120 条，克隆后在原表达式与克隆上交替以逐行 / 向量模式求值（覆盖 0 行与非空 chunk）。
  - 提交的 `amd64` 与 `arm64` 向量来自 tracker CI 产物。
- **单元测试**（`crates/expression/tests/builtin_unit.rs`）：
  - `row_function_get_builtin_list_and_type_inference`：`function_class("row")` 已注册且 `get_builtin_list()` 仍跳过 `"row"`；0/1 参数报 1582；构建跳过 `typeInferForNull`（`TypeNull` 保留原类型）；`pb_code() == 0`、`vectorized() == true`、结果类型为 `TypeVarString`；`Clone` 正确复制签名与参数；
  - `row_function_eval_panic_parity_across_row_and_vec_modes`：0 行 chunk（逐行返回空列、向量立即 panic）与非空 chunk（均立即 panic 且不先求 `1 / 0` 子节点，panic 消息与 Go 完全一致），以及不可向量化子节点使 `ROW` 退回逐行模式。
- **规划器向量回放**（`crates/planner/tests/govec_rewrite.rs` 等 28 个测试套件）：
  - `govec_rewrite` 中 `EXPECTED_BLOCKED` 的 `D08.9` 计数从 **168 降至 126**（原停在 `ROW` 的 **42 条**记录全部解堵并与 Go v8.5.8 0 差异，覆盖行比较 `=`/`!=`/`<=>`/`<`/`<=`/`>`/`>=`、行 `IN`、嵌套行及 `ErrOperandColumns` 1241 报错，无新增 `KNOWN_ALIASING_DIFFS`）；其余规划器向量套件全部通过且无需调整。
- **会话级测试**（`crates/session/src/tests/sbtest_results.rs`：`tpcc_row_in_statements_explain_matches_go`）：
  - 按 `go-tpc` 真实聚簇主键表结构建 `stock`（`PRIMARY KEY(s_w_id, s_i_id) CLUSTERED`）与 `order_line`（`PRIMARY KEY(ol_w_id, ol_d_id, ol_o_id, ol_number) CLUSTERED`），验证 TPC-C `stock` 边界批次（`WHERE (s_w_id, s_i_id) IN ((1,0),(1,-1),(1,100001),(2,1),(1,100002))`）与 `del_order_line_sum_batch`（`WHERE (ol_w_id, ol_d_id, ol_o_id) IN ((1,1,1),(1,2,1),(1,3,1)) GROUP BY ol_d_id`）在新栈规划并通过 `EXPLAIN` / `EXPLAIN FORMAT = 'brief'` 逐行比对 Go v8.5.8 输出（含结果列元数据）；同时验证行比较与行 `IN` 求值结果及列元数据（含 `('abc', 1) = (NULL, 0)` / `('abc', 1) = (NULL, 1)`），以及列数不匹配报 `[expression:1241]Operand should contain 2 column(s)`。

## 9. Wave 1 配套信息与控制流函数族设计（`MISC1a`、`MISC1b`）

配合 [D08.6 Wave 1](../D08.6-string-funcs/spec.md#6-wave-1-高频字符串函数族设计str1str4b)（2026-12-09 维护者批准），本块拆为两个按 Go 文件分组的独立小 PR：

### 9.1 `MISC1a`：`CHARSET` / `COLLATION` / `COERCIBILITY`（`pkg/expression/builtin_info.go`）

- **范围（9 个 Go 函数，187 条 `integrationtest` 语句 + 解堵 ~85 条 `CONCAT` 跨块语句）**：
  - `charsetFunctionClass.getFunction`（`760`）、`builtinCharsetSig.{Clone(784),evalString(790)}`
  - `coercibilityFunctionClass.getFunction`（`798`）、`builtinCoercibilitySig.{evalInt(815),Clone(819)}`
  - `collationFunctionClass.getFunction`（`829`）、`builtinCollationSig.{Clone(853),evalString(859)}`
  - Rust 模块：`crates/expression/src/builtin_info.rs`（新建并在 `builtin_registry.rs` 注册 `charset`、`collation`、`coercibility`）。
- **关键设计**：
  - **非向量化（`#[eval_fn(..., novec)]`）**：Go 在 `builtin_info_vec.go` 无对应向量方法，`vectorized()` 继承基类返回 `false`。
  - **无 PB 码 / 不下推**：`coercibilityFunctionClass` 显式设 `pbCode = ScalarFuncSig_Unspecified`（`0`），`charset`/`collation` 保持默认 `0`，均不下推。
  - **不求值实参**：三者均仅读取静态表达式元数据（`args[0].get_type(ctx).get_charset()` / `get_collate()` / `args[0].coercibility() as i64`），绝不求值 `args[0]`（如 `CHARSET(1/0)` 不报错；`CHARSET(NULL)`/`COLLATION(NULL)`/`COERCIBILITY(NULL)` 返回 `"binary"` / `"binary"` / `6`；非字符串数值实参如 `CHARSET(1)`/`COLLATION(1)`/`COERCIBILITY(1)` 返回 `"binary"` / `"binary"` / `5` 即 `CoercibilityNumeric`，`is_null = false`）。
  - **参数类型与常量折叠**：`charset`/`collation` 向 `new_base_builtin_func_with_tp` 传入 `args[0]` 自身的 `EvalType`（避免包 `CAST AS CHAR` 改写字符集），结果类型设 `ctx.get_charset_info()`、`flen = 64`；`coercibility` 返回 `ETInt`（`CoercibilityNumeric`）。三者不在 `unFoldableFunctions` 中，常量实参在 `fold_constant` 期直接折叠并按 `constant_fold.rs:29-40` 还原外层 collation/repertoire；列实参保留 `SetCollation` 的 `CoercibilityExplicit` 运行期读取。

### 9.2 `MISC1b`：`IF` / `IFNULL`（`pkg/expression/builtin_control.go`、`builtin_control_vec_generated.go`）

- **范围（76 个 Go 函数，51 条 `integrationtest` 语句 + 解堵规划器 `rule_aggregation_elimination` 的 `COUNT`/`BIT_*` 改写）**：
  - `ifFunctionClass.getFunction`（`689`）、`ifNullFunctionClass.getFunction`（`912`）
  - 8 种 `EvalType`（`Int`/`Real`/`Decimal`/`String`/`Time`/`Duration`/`JSON`/`VectorFloat32`）各自的 `builtinIf*Sig` 与 `builtinIfNull*Sig` 的 `Clone`、`eval*`（32 个函数）；除 `VectorFloat32` 外 7 种类型的 `fallbackEval*`、`vecEval*`、`vectorized`（42 个函数，位于 `builtin_control_vec_generated.go:796-1740`）。`VectorFloat32` 的 2 个签名保持 `novec` 且 `pbCode = 0`（Go `builtin_control.go:733,959` 已注释 `setPbCode`）。
  - 注册到 `crates/expression/src/builtin_control.rs` 与 `builtin_registry.rs`；同时补齐 `crates/expression/src/builtin_cast.rs:2833-2837` 的 `TryPushCastIntoControlFunctionForHybridType`（`ast::If` 分支，对应 `builtin_cast.go:2758-2768`）。
- **关键设计**：
  - **`P1-3` 第三种 `ArgsFallback`（`ArgsFallback::AfterFirstArg`）**：Go `builtin_control_vec_generated.go:826-834, 990-998, 1214-1236, 1445-1472` 先求 `args[0]`（若报错直接返回），**随后**记录 `before_warns := warning_count(ctx)`，再求 `args[1]`（`IFNULL`）或 `args[1]`、`args[2]`（`IF`）；仅当后续参数报错或新增 warning 时将 warning 截断回 `before_warns` 并调用逐行回退 `fallbackEval*`（重求 `args[0]` 使 `args[0]` 的 warning 出现两次）。既有 `ArgsFallback::SecondArg` 在求 `args[0]` 之前截断，因此本切片在 `crates/expression/src/eval/mod.rs` 新增 `ArgsFallback::AfterFirstArg`，在 `row_fallback_call` 上按既有 `CaseWhen*`（`:1487-1493`）格式补充 14 条 `// go: pkg/expression/builtin_control_vec_generated.go builtinIf{,Null}*Sig.fallbackEval* L1` 来源标注，将 14 个向量化 `IF`/`IFNULL` 签名登记为 `AfterFirstArg`，并在 `crates/expression` 新建 `P1-3` 守护测试（校验 Go 全部 30 个含 `fallbackEval*` 的签名中已注册者均 `args_fallback != None`），完成 `tasks.md` `P1-3` 全部要求。
  - **类型推导与常量折叠**：复用已移植的 `infer_type_4_control_funcs`（`builtin_control.rs:147`）；`ifFunctionClass` 用 `wrap_with_is_true(ctx, true, args[0], false)` 包装条件并合并 `bf.tp.get_flag()`；`ifNullFunctionClass` 按 `(lhs.flag & NotNullFlag) | (rhs.flag & NotNullFlag)` 推导非空标志，双 `TypeNull` 时置 `TypeNull, flen=0, dec=0, SetBinChsClnFlag`。已移植的 `if_fold_handler` / `if_null_fold_handler`（`constant_fold.rs:112-157`）随注册进入 govec 覆盖（关闭 `tasks.md` `P1-4`）。
  - **PB 码与下推（`D08.3-1`）**：重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 14 个 `Ctor::Base` pb 桩（`IfNull{Int,Real,Decimal,String,Time,Duration,Json}=4101–4106,4113`、`If{Int,Real,Decimal,String,Time,Duration,Json}=4107–4112,4114`），同步更新 `crates/expr-pushdown/src/distsql_builtin.rs:641` 与 `specs/D08.3-pushdown/spec.md` §6.1。注意 TiKV `third_party/tikv/tidb_query_expr/src/impl_control.rs:7-32,88-128` 使用 `#[rpn_fn(nullable)]` 急切求值所有实参，与 Go 短路语义在未选中分支报错/告警时存在已知 oracle 分叉，须在 `crates/expr-pushdown-oracle/tests/copr_eval_oracle.rs:250-263` 移除 14 条 `NOT_COVERED` 并按既有机制登记分叉。
  - **Go v8.5.8 `builtinIfNull{JSON,VectorFloat32}Sig.eval*` 缺陷**（`builtin_control.go:1092,1111`）：Go 逐行代码写为 `if !isNull { return arg0, err != nil, err }`（漏写 `|| err != nil`，而另 6 种类型及 `vecEvalJSON` `:1149-1151` 均在 `err != nil` 时立即返回）。实现前在 Go v8.5.8 实测是否可通过 SQL 触发 `(val, true, err)`；若为可复现错误结果则按《宪章》第 9.3 条保留正确的 `if !isNull || err != nil` 并登记 `upstream-pitfall`（`go-bug-fixed`）与裁定，否则在逐行/向量保持统一正确语义并在 govec 中核实 0 差异。
  - **规划器与会话连锁解堵**：随 `MISC1b` 更新以下锁定/忽略测试：`crates/planner/tests/govec_aggrules.rs:50-51`（`rewrite_count` -> `ast::If`、`rewrite_bit_func` -> `ast::Ifnull`）、`crates/planner/tests/govec_logicalrules_join.rs:51-82`（`IFNULL_BOUNDARY` / `predicate_push_down:D08.9`）、`crates/planner/tests/subquery_rewriter.rs:476-481`（原断言 `if` `blocked-by:D08.9`）、`crates/planner/tests/govec_rewrite.rs:58`、`crates/planner/tests/govec_findbest.rs:77`、`crates/planner/tests/govec_optdriver.rs:91`、`crates/planner/src/util/null_misc.rs:691`、`crates/session/src/tests/sbtest_results.rs:1114,1286-1290` 及 `crates/spike/planner-pilot/tests/projection_elimination.rs:113`。

### 9.3 决定（宪法第 9 条）

- **维护者已定**（第九条第 2 款）：`MISC1a` 与 `MISC1b` 按 Go 文件拆为两个独立 PR；在 `crates/expression/src/eval/mod.rs` 新增 `ArgsFallback::AfterFirstArg` 完成 `P1-3`；`IF`/`IFNULL` 向量化的 `VectorFloat32` 签名与 Go 一致保持 `novec`、`pbCode = 0`。
- **需要负责人决定**（第九条第 1 款）：无。

## 10. Wave 2 `MISC2a`：`ANY_VALUE` + IPv4/IPv6 族（`builtin_miscellaneous.go` / `_vec.go`）

- **范围（72 个 Go 函数，846 行 Go 函数体；16 个 PB 码 `41 → 25`）**：
  - `ANY_VALUE`（`anyValueFunctionClass.getFunction` + 8 种 `EvalType` 签名 `builtin{Decimal,Duration,Int,JSON,VectorFloat32,Real,String,Time}AnyValueSig`，PB 码 `4554–4560`、`5144`）：其中 `builtinVectorFloat32AnyValueSig` 与 Go 一致为 `novec`（Go 在 `builtin_miscellaneous_vec.go` 未定义向量版）。返回类型复制 `bf.args[0]` 的 `FieldType` 并并入 `bf.tp.get_flag()`，再按 `argTp` 覆写 `ETInt`（`decimal = 0`）、`ETString`（`decimal = UnspecifiedLength`）、`ETDatetime`/`ETTimestamp`（`DefaultCharset`/`DefaultCollationName`、`flag = 0`）。
  - IP 函数族 8 个：`INET_ATON`（`4561`）、`INET_NTOA`（`4562`）、`INET6_ATON`（`4563`）、`INET6_NTOA`（`4564`）、`IS_IPV4`（`4565`）、`IS_IPV4_COMPAT`（`4566`）、`IS_IPV4_MAPPED`（`4567`）、`IS_IPV6`（`4568`），均向量化。
  - Rust 模块：新建 `crates/expression/src/builtin_miscellaneous.rs`，在 `builtin_registry.rs` 注册上述 9 个函数类；重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 16 个 `D08.3-1` PB 桩（`41 → 25`）。
- **关键行为与边界**：
  - **逐行 vs 向量语义（遵循 `D08.1` §3.4 (c)）**：Go v8.5.8 中 `INET_ATON` 与 `INET6_ATON` 对非法 IP 字符串在逐行版（`evalInt` / `evalString`）返回 `ErrWrongValueForType("string", val, "inet_aton")` / `("string", val, "inet_aton6")`（注意 Go 字面量为 `"inet_aton6"`），而在向量版（`vecEvalInt` / `vecEvalString`）返回 `NULL`；`tidb-rs` 通过 `f.vector()` 在双驱动上分别精确对齐 Go。
  - **`IS_IPV4` / `IS_IPV4_COMPAT` / `IS_IPV4_MAPPED` / `IS_IPV6` 对 `NULL` 返回 `0`**：使用 `#[eval_fn(Int, lazy, args(String))]` 保证 `NULL` 参数返回整数 `0` 而非 `NULL`；`isIPv4` 按 Go 逐行移植（接受前导零如 `"01.02.03.04"`，64 位有符号累加回绕与 Go `int` 一致），`IS_IPV6` 按 `net.ParseIP(val) != nil && !isIPv4(val)`。
  - **宪法第 9.3 条裁定 `R83`（`#1143`，`upstream-pitfall`、`go-bug-fixed`，维护者 2026-12-15 确认）**：Go v8.5.8 `builtinInet6AtonSig.vecEvalString`（`builtin_miscellaneous_vec.go:484-505`）跨行复用 `resv6` 缓冲，前一行非 mapped IPv6（如 `'2001:db8::1'`）写入 `resv6[0..10]` 后，后续行 mapped IPv6（如 `'::ffff:1.2.3.4'`）仅写 `res[10..16]`，静默污染高 10 字节为 `20010DB8000000000000FFFF01020304`。Go 逐行路径、TiKV 与 MySQL 8.0 均返回正确的 `00000000000000000000FFFF01020304`，且 `INET6_ATON` 不下推 TiKV。`tidb-rs` 始终输出干净的零前缀 16 字节，登记 `R83` + Rule 17 单测 + 定向 govec 过滤。
  - **下推与规划器测试**：这 16 个签名在 `infer_pushdown.rs` 均不推 TiKV（与 Go 一致），无需改动 `copr_eval_oracle.rs`；`crates/planner/tests/{partition_table,partition_pruning}.rs` 原借 `inet_aton(\`ts\`)` 作为未移植 `D08.9` 哨兵，改为仍未移植的 `bit_count(\`ts\`)` 并补充 `inet_aton` 正向校验。

## 11. Wave 2 `MISC2b`：`builtin_miscellaneous` 剩余 92 函数收口

- **范围（92 个 Go 函数，17 个函数类；4 个 PB 码 `25 → 21`；整个 `builtin_miscellaneous.go` + `_vec.go` 164/164 收口、govec 0 豁免）**：
  - `SLEEP`（`sleepFunctionClass` + `builtinSleepSig` + `doSleep`，PB 码 `4551` 仅经 `distsql_builtin.rs`，`getFunction` `pb_code = 0`，向量化）：
    - 在 `ExprSessionVars` 新增 `handle_sleep_kill(&self) -> bool`（`SessionView` 持有 `Arc<SqlKiller>`、`StatementContext::table_ids_handle()` 与 `in_dml` 标志，命中断开信号且 `!TableIDs && !InInsert/Update/Delete` 时重置 `SQLKiller`，与 Go `doSleep` 一致）。
    - 向量版采用 `ArgsFallback::OwnArgs(sleep_vec_eval_int)`，精确保留 Go 的中断短路语义（第 `i` 行被 kill 后，立即将 `i..n` 全部填 `1` 并返回，不再休眠或校验后续行）。
  - Advisory Locks 5 类（`GET_LOCK` `4552`、`RELEASE_LOCK` `4553`、`IS_FREE_LOCK`、`IS_USED_LOCK`、`RELEASE_ALL_LOCKS`，均 `novec`、`getFunction` `pb_code = 0`）：接入 `AdvisoryLockPropReader` 与 `required_optional_eval_props()`，完整移植双阶段锁名校验（`RuneCount <= 64` -> `strings.ToLower` -> 再次 `RuneCount <= 64`）、`GET_LOCK` 超时裁剪至 `innodb_lock_wait_timeout.MaxValue`（3600）并附带 `errTruncatedWrongValue` warning、以及 `ErrLockWaitTimeout -> 0` / `ErrLockDeadlock -> errUserLockDeadlock` 映射（实时会话的持久化锁表仍由 `D05.3` `BlockedPropProvider` 承接）。
  - UUID 族 5 类：`UUID`（`4569`，RFC 4122 Version 1 时间戳 + 时钟序列 + 随机组播节点，向量化，是本切片唯一可下推 TiKV 的签名）、`IS_UUID`（`4571`，向量化）、`UUID_TO_BIN` / `BIN_TO_UUID`（向量化，`ArgsFallback::OwnArgs` 精确保留 Go 逐行懒求 `args[1]` vs 向量预求 `args[1]` 差异，含 `swapBinaryUUID`/`swapStringUUID` 及 `google/uuid@v1.6.0` 解析规则）、`UUID_SHORT`（返回 `ErrFunctionNotExists`）。
  - `NAME_CONST`（8 种 `EvalType` 签名，`VectorFloat32` 与 Go 一致为 `novec`，其余 7 种经 `ArgsFallback::OwnArgs` 直接转发 `args[1]`，运行时从不求值 `args[0]`）。
  - `VITESS_HASH`（`4570`，向量化）与 `TIDB_SHARD`（`4572`，`novec`）：内置零依赖标准 FIPS 46-3 DES 空密钥（`[0u8; 8]`）单块加密 `vitess_hash_uint64`（与 Go `pkg/util/vitess.HashUint64` 逐位一致）。
  - 其余 3 个错误桩类：`DEFAULT`、`MASTER_POS_WAIT`（`ErrFunctionNotExists`）、`TIDB_ROW_CHECKSUM`（`ErrNotSupportedYet`，快速点查仍走 `point_get` 既有路径）。
- **下推与规划器/会话测试联动**：
  - 重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `Sleep`、`Lock`、`ReleaseLock`、`UUID` 4 个 `D08.3-1` PB 桩（`25 → 21`）；`govec_pushdown` 0 差异。
  - `crates/planner/tests/govec_rangerbuild.rs` 接通真实 `builtinTidbShardSig`，解堵全部 21 条 `shard.add:D08.9` 记录（`EXPECTED_BLOCKED = &[]`）。
  - `crates/planner/tests/govec_{findbest,optdriver,selectbuild}.rs` 的 2 条 `SELECT NAME_CONST('n', 1) FROM t2` 脱离 `D08.9` 边界，进入 `logical_plan_builder.rs:1669` 的 `eval_ast_expr()`（`D09.2` 边界，3 处 `D08.9` 边界均归零）。
  - `crates/session/tests/slow_log.rs::blocked_statement_is_not_slow_logged` 原借 `SLEEP(0)` 作为未移植 `D08.9` 哨兵，改用未移植的 `MD5('a')`。

## 12. Wave 2 `MISC3a`：哈希、口令、随机字节、口令强度与 4 个错误桩（`builtin_encryption.go` / `_vec.go` + `D00.3` `password_validation.go`）

- **范围**：`pkg/expression/builtin_encryption.go` 与 `builtin_encryption_vec.go` 中 11 个函数类（12 个 SQL 名称，共 41 个 D08.9 函数）：`DES_DECRYPT`、`DES_ENCRYPT`、`ENCRYPT`、`OLD_PASSWORD`（构建期返回 `ErrFunctionNotExists` 1305）、`PASSWORD`（`4505`）、`RANDOM_BYTES`（`4506`）、`MD5`（`4504`）、`SHA1`/`SHA`（`4507`，共享 `sha1FunctionClass`，仅 `ast::SHA` 保持 `collation.rs:367` 的 `ASCII` repertoire）、`SHA2`（`4508`）、`SM3`（`pb_code = 0`，`flen = 40` 与 Go 一致）、`VALIDATE_PASSWORD_STRENGTH`（`pb_code = 0`，`OptPropSessionVars | OptPropCurrentUser`）；另整文件按需移植 `D00.3` `pkg/util/password-validation/password_validation.go`（5 个函数，落于 `crates/sessionctx/src/password_validation.rs`）。
- **依赖**：复用 `Cargo.lock` 既有 RustCrypto `sha1 = "0.10"`、`sha2 = "0.10"` 与 `rand = "0.8"`（`OsRng`），新增 `md-5 = "0.10"` 与 `sm3 = "0.4"`（均共用 `digest = "0.10"`）。
- **语义与基础设施**：
  - `gostd::is_upper` / `gostd::is_lower`（`crates/base/src/gostd/mod.rs`）按 Go `unicode.IsUpper`/`IsLower` 查 `Lu`/`Ll` 表，保证 `ValidatePasswordMediumPolicy` 字符分类与 Go 一致。
  - `ExprSessionVars::get_global_sys_var` 为必选 trait 方法（无静默默认值回退），贯通 `SessionVars`、`SessionView`（经 `SharedGlobalVarAccessor` 共享 `Arc` 句柄在 `SessionView::new` 仅做一次 `Arc::clone`，不加锁也不分配内存，仅在求值实际调用时懒读集群 `GlobalVarAccessor` 并原样透传错误）与 `StaticExprSessionVars`（供 `exprstatic` / `govec` 注入全局 sysvar 覆写）；实时会话中 `VALIDATE_PASSWORD_STRENGTH` 仍先经 `OptPropCurrentUser` 命中既有的 `D04.1` `BlockedPropProvider`，待 `D04.1` 解堵后即自动读取真实全局 sysvar。
  - `PASSWORD`：空串返回 `""` 不附 warning；非空附带 `errDeprecatedSyntaxNoReplacement("PASSWORD", "")`（1681）并返回 `"*" + UPPER_HEX(SHA1(SHA1(bytes)))`。
  - `SHA2(str, hash_length)`：仅接受 `0`/`256`、`224`、`384`、`512`，其余返回 `NULL` 且无 warning/error。
  - `RANDOM_BYTES(len)`：`len < 1 || len > 1024` 报 `ErrOverflow("length", "random_bytes")`（1690），其余从 `OsRng` 读取 `len` 字节。
  - **宪法第 9.3 条裁定 `R85`（`#1150`，`upstream-pitfall`、`go-bug-fixed`，维护者 2026-12-15 确认）**：Go v8.5.8 `builtinPasswordSig.vecEvalString`（`builtin_encryption_vec.go:726-729`）对 `NULL` 输入调用 `result.AppendString("")` 返回非空空串而非 `NULL`；Go 逐行路径、常量折叠与 MySQL 均返回 `NULL`，且 `PASSWORD` 不下推 TiKV。`tidb-rs` 在逐行与向量路径均返回 `NULL`，配回归单测与 `govec_cast` 定向过滤。
  - **宪法第 9.3 条裁定 `R86`（`#1151`，`upstream-pitfall`、`go-bug-fixed`，维护者 2026-12-15 确认）**：Go v8.5.8 `builtinValidatePasswordStrengthSig.vecEvalInt`（`builtin_encryption_vec.go:917-930`）漏掉 `len([]rune(str)) < 4` 检查，在 `validate_password.enable = ON` 时对 `''`/`'abc'` 返回 `25` 而非 `0`；Go 逐行路径、常量折叠与 MySQL 8.0 均返回 `0`，且 `pbCode = 0` 不下推 TiKV。`tidb-rs` 在逐行与向量路径均返回 `0`，配回归单测与 `govec_cast` 定向过滤。
- **下推与哨兵联动**：
  - 重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `MD5`、`Password`、`RandomBytes`、`SHA1`、`SHA2` 5 个 `D08.3-1` PB 桩（`21 → 16`）；`govec_pushdown` 0 差异。
  - `slow_log.rs`、`router/tests.rs`、`server_driver.rs` 原借 `MD5('a')` 作为未移植 `D08.9` 哨兵，改用未移植的 `BIT_COUNT(1)`（`MISC4`）。

## 13. Wave 2 `MISC3b`：AES、ENCODE/DECODE 与 zlib 压缩族（`builtin_encryption.go` / `_vec.go` 收口 + `D00.3` `util/encrypt/{aes,crypt}.go`）

- **范围**：`pkg/expression/builtin_encryption.go` 与 `builtin_encryption_vec.go` 剩余 7 个函数类 / 9 个签名（50 个 D08.9 函数，整文件 91/91 收口、govec 0 豁免）：`AES_DECRYPT`（`4501` / `4511`）、`AES_ENCRYPT`（`4502` / `4512`）、`ENCODE`（`4513`）、`DECODE`（`4514`）、`COMPRESS`（`4503`）、`UNCOMPRESS`（`4509`，`OptPropSessionVars`）、`UNCOMPRESSED_LENGTH`（`4510`，可下推 TiKV）；另整文件按需移植 `D00.3` `pkg/util/encrypt/{aes,crypt}.go`（31 个函数，落于 `crates/expression/src/encrypt/`，按 N0 §3 放进用到它的最底层 crate，不污染 rank-0 `tidb-base`）。
- **依赖（宪章第 9.2 条，维护者确认 2026-12-15）**：`crates/expression/Cargo.toml` 新增 RustCrypto `aes = "0.8"`（与既有 `md-5`/`sha1`/`sha2`/`sm3` 同族，自实现 ECB/CBC/OFB/CFB-128/CTR 模式，不引入额外 mode crate），将 `Cargo.lock` 既有 `flate2 = { version = "1.0", features = ["zlib"] }` 提到 `[dependencies]`，并引入 `tidb-memory`（rank 1）用于 `UNCOMPRESS` 内存追踪。
- **语义与基础设施**：
  - `SigExtra::Aes(AesModeAttr)` 承载 `*aesModeAttr`（`Clone` 原样复制），覆盖全部 12 种 `block_encryption_mode`（`aes-{128,192,256}-{ecb,cbc,ofb,cfb}`，大小写不敏感）。ECB 模式带第 3 参数时在逐行与向量路径均**绝不求值 `args[2]`**，仅对非 NULL 行附加 `errWarnOptionIgnored("IV")`（1618）；IV 模式在任一参数 NULL 时先返回 NULL，非 NULL 时 `< 16` 字节报 `errIncorrectArgs`（1210）、`> 16` 字节截断至前 16 字节。
  - `ENCODE` / `DECODE` 按 `crypt.go` 逐行 L1 移植（跳过口令中的 `' '` 与 `'\t'`），保留 `args[0]` 的 `Flen` 及推导出的字符集/排序规则（不设 `BinaryFlag`）。
  - `ExprSessionVars::mem_tracker(&self) -> Option<Arc<Tracker>>` 为必选 trait 方法（无静默默认值回退），贯通 `SessionVars`、`SessionView`（捕获 `sc.mem_tracker.clone()`）与 `StaticExprSessionVars`。`builtinUncompressSig` 登记 `OptPropSessionVars`；`getMemTracker` 在上下文未提供 `OptPropSessionVars` 时返回 `Ok(None)`；`inflate` 在调用 `tracker.consume(limit)` 之前先校验 RFC 1950 2 字节头与非 FDICT 位（与 Go `compress/zlib.NewReader` 一致），使用 RAII `MemTrackerGuard` 确保退出必归还 `-limit`，并将内存配额超限错误直接透传为 `Err` 而非吞作 `errZlibZData` warning。
  - **宪章第 9.1(a) 条裁定 `R87`（负责人 2026-12-15 批准方案 A：Go 压缩生产未用，采 MySQL/TiKV zlib level6 字节）**：`COMPRESS()` 使用 `flate2` C `zlib`（默认级别 6），与 MySQL 8.0 及 TiKV `impl_encryption.rs` 逐字节一致（如 `COMPRESS('hello world')` 输出 23 字节 `0B000000789CCB48CDC9C95728CF2FCA4901001A0B045D`，Go `compress/zlib` 输出 27 字节带空块 `040000FFFF`）；两者 4 字节 LE 长度头、Adler-32 尾空格 `.` 触发条件及 `UNCOMPRESS()` / `UNCOMPRESSED_LENGTH()` 100% 互通。govec `misc3bprop` 对 `COMPRESS` 校验构建元数据、NULL/空串精确匹配，以及非空输出的 `UNCOMPRESS` 往返 + 长度头 + 尾 `.` 规则。
- **下推、oracle 与规划器联动**：
  - 重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `Compress`、`Uncompress`、`UncompressedLength` 3 个 `D08.3-1` PB 桩（`16 → 13`）；`govec_pushdown` 0 差异。
  - `crates/expr-pushdown-oracle/tests/copr_eval_oracle.rs` 将 `"encryption"` 加入 `COVERED_FAMILIES`，覆盖全部 3 个可下推加密签名（`MD5`、`SHA1`、`UncompressedLength`），与 vendored TiKV 0 差异。
  - `crates/planner/src/util/null_misc.rs` 解堵最后 2 条 `BLOCKED` 用例（`aes_encrypt_ignores_nullable_iv_in_ecb_mode`、`aes_decrypt_ignores_nullable_iv_in_ecb_mode`，`BLOCKED = &[]`）。

## 14. Wave 2 `MISC4`：`builtin_other` 剩余与 `builtin_grouping` 收口（`IN(JSON)`/`IN(VECTOR)`、`BIT_COUNT`、`GET_PARAM`、`VALUES*`、`GROUPING`）

- **范围（72 个 D08.9 Go 函数，整个 `builtin_other.go`/`_vec.go`/`_vec_generated.go` 与 `builtin_grouping.go` 100% 收口；3 个 PB 桩 `13 → 10`）**：
  - `IN(JSON)`（`builtinInJSONSig`，PB 码 `4007`，向量化，复用 `in_vec_eval_int` `ArgsFallback::OwnArgs` + `compare_binary_json`，无常量哈希表）与 `IN(VECTOR)`（`builtinInVectorFloat32Sig`，`pb_code = 0`，`novec`，线性扫描 `VectorFloat32::compare`）：彻底移除 `builtin_other.rs` 两处边界桩（`stub_ratchet.tsv` `expression` `3 → 1`，tracker `data/stubs.tsv` 同步删除）与 `govec_cast.rs` `EXPECTED_IN_BOUNDARY`（既有 281 条 `inbuild` + 50 条 `mathclone` 记录全部 0 差异通过）。
  - `BIT_COUNT`（`bitCountFunctionClass` / `builtinBitCountSig` / `bitCount`，`getFunction` `pb_code = 0`，`distsql_builtin` 映射 `BitCount = 3128`）：`flen = 2`，逐行版与向量版（`ArgsFallback::OwnArgs(bit_count_vec_eval_int)`）均捕获 `args[0]` 的 `types.ErrOverflow` 返回 `64`（向量版遇到 `ErrOverflow` 按 Go 退回逐行 `evalInt`）。
  - `GET_PARAM`（`getParamFunctionClass` / `builtinGetParamStringSig`，`getFunction` `pb_code = 0`，`distsql_builtin` 映射 `GetParamString = 3131`）：`flen = MaxFieldVarCharLength`，读取 `ctx.get_param_value(idx)` 并调 `Datum::to_string()`（转换失败返回 `NULL` 且无错，向量化）。
  - `VALUES(col)`（`valuesFunctionClass` + 8 个 `builtinValues{Int,Real,Decimal,String,Time,Duration,JSON,VectorFloat32}Sig`，`pb_code = 0`，全部 `novec`，`RequiredOptionalEvalProps = OptPropSessionVars`）：在 `ExprSessionVars` 新增必选方法 `curr_insert_values(&self) -> Option<tidb_chunk::Row<'_>>`（只读计算节点 `SessionVars` / `SessionView` 返回 `None`，`StaticExprSessionVars` 通过 `with_curr_insert_values(RowHandle)` 注入供单测与 govec 覆盖）；完整保留 `Int` 的 `< 8` 字节 `BinaryLiteral` 与 `> 8` 字节报错、`Real` 的 `TypeFloat`/`TypeDouble` 区分、`String` 的 `ENUM`/`SET`/`BIT` hybrid 转换、`Duration` 的 `fsp` 填充，以及 `offset >= row.len()` 报错与空/NULL 返回 `NULL`。
  - `GROUPING`（新建 `crates/expression/src/builtin_grouping.rs`，`groupingImplFunctionClass` + `BuiltinGroupingImplSig` 全部 16 函数，`pb_code = GroupingSig (4573)`，`novec`，`SigExtra::Grouping(GroupingMeta)`）：实现全部 3 种 `GroupingMode`（`ModeBitAnd`、`ModeNumericCmp`、`ModeNumericSet`）与多列 `groupingMarks`、`SetMetadata` / `checkMetadata` 校验与日志、`GetGroupingMode` / `GetMetaGroupingMarks`、`Clone`、`groupingVec` / `grouping_vec_eval_int`；补齐 `scalar_function.rs` 中 `ReHashCode`（排序编码 `mode` 与 `marks`）与 `defaultScalarFunctionCheck`（未初始化报错）；将 `BuiltinFunc::metadata()` 扩展为 `BuiltinMetadata::{InUnion, Grouping}`，并在 `expr_to_pb.rs` 与 `infer_pushdown.rs` 接通 `tipb::GroupingFunctionMetadata` 编码与未初始化拒绝。
- **下推、oracle 与哨兵联动**：
  - 重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `BitCount`、`GetParamString`、`InJson` 3 个 `D08.3-1` PB 桩（`13 → 10`）；`govec_pushdown` 0 差异。
  - `crates/expr-pushdown-oracle/tests/copr_eval_oracle.rs` 从 `NOT_COVERED` 移除 `"InJson"`，并在 `KNOWN_MISMATCHES` 登记 `("InJson", "value", "#496")`（与 `EQJson`/`NEJson`/`LTJson`/`LEJson`/`GTJson`/`GEJson`/`NullEQJson` 同源的 TiKV JSON 浮点 `1e-9` 容差差异）。
  - 原借 `BIT_COUNT` / `IN(JSON)` 作为未移植 `D08.9` 哨兵的 5 处测试（`slow_log.rs`、`partition_table.rs`、`partition_pruning.rs`、`router/tests.rs`、`server_driver.rs`）改用仍未移植的 `FORMAT_BYTES`（`MISC5`）及 `VALUES(a)`（`D09.15`），并在 `server_driver.rs` 补充 `BIT_COUNT(1)` 与 `IN(JSON)` 正向断言。
  - 无新增裁定（全部行为与 Go v8.5.8 逐项一致；7 个 `builtinValues*Sig.vecEval*` 与 2 个 `BuiltinGroupingImplSig.{vecEvalInt,groupingVec}` 在 Go v8.5.8 中因 `vectorized() == false` 不可达，按 `cast_pending_d085.go` 既定先例在 tracker 登记永久不可达豁免）。

## 15. Wave 2 `MISC5a` / `MISC5b`：`builtin_info*.go`、`helper.go`、`expression_codec_fn.go`、`P1-1`/`P1-2` 与 `D08.9` 整块收口

本节覆盖 `D08.9` 最后 **136 个 Go 函数**（`pkg/expression/builtin_info.go` 99 + `pkg/expression/builtin_info_vec.go` 36 + `pkg/store/helper/helper.go` 1），同步清零 `D08.3-1` 最后 **10 个 PB 桩（`10 → 0`）**、消除 `crates/planner/src/core/expression_codec_fn.rs` 的 `D08.9` 桩（10 个 `D10.1` 方法）、收口 `P1-1`/`P1-2` 继承项，并将 `D08.9` 以 **679/679（100% converge，0 个 `D08.9` 桩）** 登记进 `tidb-rs-tracker/data/blocks_done.tsv`（Rule 15 `WIP -1`）。为遵守 Rule 19（单 PR ≤ ~2,000 非向量变更行），拆为两个顺序切片：`MISC5a`（93 个 `D08.9` 函数）与 `MISC5b`（43 个 `D08.9` 函数）。

### 15.1 `MISC5a`：会话/环境信息、格式化、`BENCHMARK` 与 SQL Digest（93 个 `D08.9` 函数 + `P1-1` 6 函数；PB 桩 `10 → 0`）

1. **范围（93 个 `D08.9` 函数 = `builtin_info.go` 65 + `builtin_info_vec.go` 28 = `75 + 11 + 7`；全部 10 个 `D08.3-1` PB 桩清零）**：
   - **会话/环境信息 12 类 / 13 签名（49 个 `builtin_info.go` + 26 个 `builtin_info_vec.go` = 75 函数）**：
     - `DATABASE()` / `SCHEMA()`（`builtin_info.go:105-133`、`builtin_info_vec.go:29-50`）：`ETString`、`Flen=64`、`pbCode=0`、`vectorized=true`，返回 `(ctx.current_db(), current_db.is_empty())`；沿用 `collation.rs:346`（仅 `Database` 为 `CoercibilitySysconst`）。
     - `USER()` / `SESSION_USER()` / `SYSTEM_USER()`（`:347-387`、`_vec:193-214`）、`CURRENT_USER()`（`:185-225`、`_vec:111-132`）、`CURRENT_ROLE()`（`:231-285`、`_vec:155-191`）：均声明 `OptPropCurrentUser`、`Flen=64`、`vectorized=true`。`USER()` 输出 `user.login_string()`（`username@hostname`）；`CURRENT_USER()` 输出 `user.to_string()`（`auth_username@auth_hostname`，空时回退 `login_string`）；`CURRENT_ROLE()` 在 `active_roles` 为空时返回 `"NONE"`，非空时按字典序排序 `r.to_string()`（`` `user`@`host` ``）以 `","` 拼接；`user == None` 时按 Go 返回错误。
     - `CURRENT_RESOURCE_GROUP()` + `getHintResourceGroupName`（`:291-341`、`_vec:134-153`）：`OptPropSessionVars`、`Flen=64`、`vectorized=true`；当 `stmt_hints.has_resource_group` 为真返回 `stmt_hints.resource_group`，否则返回 `stmt_ctx.resource_group_name`。
     - `CONNECTION_ID()`（`:393-431`、`_vec:52-73`）：`ETInt` + `UnsignedFlag`、`OptPropSessionVars`、`vectorized=true`，返回 `connection_id as i64`。
     - `FOUND_ROWS()`（`:139-179`、`_vec:240-261`）：`ETInt` + `UnsignedFlag`、`OptPropSessionVars`、`vectorized=true`，返回 `last_found_rows as i64`。
     - `ROW_COUNT()`（`:867-908`、`_vec:89-109`）：有符号 `ETInt`、`OptPropSessionVars`、`vectorized=true`，返回 `prev_affected_rows`。
     - `LAST_INSERT_ID()` / `LAST_INSERT_ID(expr)`（`:437-518`、`_vec:333-373`，含 2 个签名 `builtinLastInsertIDSig` + `builtinLastInsertIDWithIDSig`）：`0..1` 参、`ETInt` + `UnsignedFlag`、`OptPropSessionVars`、`vectorized=true`；0 参运行期 `pbCode = LastInsertID (4526)` 读 `prev_last_insert_id`；1 参运行期 `pbCode = LastInsertIDWithID (4527)` 求值 `args[0]` 并在非 NULL 时调用 `vars.set_last_insert_id(res as u64)`（仅更新会话/语句元数据，只读安全，`executor/src/select.rs:954` 与 `router/last_stmt.rs:171-174` 已贯通跨语句传递）。向量版按 `builtin_info_vec.go:357-372` 先 `vec_eval_int` 求值 `args[0]`，再**逆序扫描 `i = (0..n).rev()`**，仅对最后一个非 NULL 行调用一次 `set_last_insert_id` 并 `break`，与逐行语义完全等价。
     - `VERSION()`（`:524-555`、`_vec:375-386`）与 `TIDB_VERSION()`（`:557-588`、`_vec:75-87`）：`ETString`、`pbCode=0`、`vectorized=true`。遵循负责人已批裁定 **`R35`**：`VERSION()` 读取 `tidb_base::mysql::ServerVersion` 并增加与 `crates/domain/src/infosync.rs:2772-2780` 一致的占位符守卫（若以 `"v8.4.0-this-is-a-placeholder"` 结尾则回退 `tidb_log::default_server_version()`，防止单测/未调用 `init_version` 的路径漏出占位串）；`TIDB_VERSION()` 调用 `tidb_log::printer::get_tidb_info(&tidb_base::config::get_global_config())`（`crates/expression/Cargo.toml` 增 `tidb-log = { workspace = true }`，N0 合法：`tidb-log` rank 1 < `tidb-expression` rank 8），`Flen = tidb_info.len()`。govec 回放中对 `VERSION()` / `TIDB_VERSION()` 的 `R35` 差异做定向校验（校验元数据、非空与 `v8.5.8+tidb-rs.` 构建标识）。
     - `TIDB_IS_DDL_OWNER()`（`:590-629`、`_vec:216-238`）：有符号 `ETInt`、`OptPropDDLOwner`、`vectorized=true`，复用 `sessionexpr.rs:738` 已有 `DDLOwnerInfoProvider`（只读计算节点恒返回 `0`）。
   - **格式化与 `BENCHMARK`（9 个 `builtin_info.go` + 2 个 `builtin_info_vec.go` = 11 函数）**：
     - `FORMAT_BYTES(x)`（`:1683-1715`，3 函数）与 `FORMAT_NANO_TIME(x)`（`:1722-1755`，3 函数）：`novec`、`pbCode=0`，直接复用 `crates/expression/src/util.rs:1762,1786` 已移植的 `get_format_bytes` / `get_format_nano_time`（输出字符集/排序规则取 `ctx.get_charset_info()`）。
     - `BENCHMARK(count, expr)`（`:635-754`、`_vec:263-331`，5 函数）：`pbCode=0`、`args[0]` `ETInt`、`args[1]` 保持自身 `EvalType`。新增 `SigExtra::Benchmark { const_loop_count: i64 }`（仅当 `args[0]` 为 `KindInt64` 常量且非 NULL 时缓存）并在 `BuiltinFunc::vectorized(&self)`（`eval/mod.rs:756`）对 `SigExtra::Benchmark` 动态返回 `const_loop_count > 0`（而非依赖静态 `SigDesc.vectorized`）。`loop_count < 0` 或 `args[0]` 为 NULL 时返回 NULL；`loop_count == 0` 时不求值 `args[1]` 直接返回 `0`；覆盖全部 8 种 Go 支持的 `EvalType`（`ETVectorFloat32` 等返回 `"%s is not supported for BENCHMARK()"`）；逐行版丢弃 `args[1]` 值与 `is_null` 仅传播 `err`，向量版循环 `loop_count` 次 `vec_eval_*` 后调用 `Column::resize_int64(n, false)` 写全 `0`。
   - **SQL Digest 与 `P1-1`（7 个 `D08.9` 函数 + 6 个 `D08.12` 函数）**：
     - `TIDB_ENCODE_SQL_DIGEST(sql)`（`:1359-1392`，3 函数，`novec`、`pbCode=0`）：在 `crates/parser/src/digester.rs` 补薄封装 `digest_hash(&str)`（复用既有 `normalize_digest(sql)` / `Sha256`，对应 Go `pkg/parser/digester.go:54-66`）并返回小写 hex。
     - `TIDB_DECODE_SQL_DIGESTS(json [, truncate_len])`（`:1197-1353`，4 函数，`novec`、`pbCode=0`，`SessionVars | SQLExecutor | PrivilegeChecker`）：在 `getFunction`（`:1207`）与 `evalString`（`:1251`）双阶段检查 `mysql.ProcessPriv`；非法 JSON 数组与超长 SQL 截断（`:1279-1280` 32 字节、`:1337-1338` `stmtTruncateLength`）必须按**原始字节切片**（`as_bytes()`，不可用 `&str[..n]` 避免多字节 UTF-8 panic；warning 预览以 `Arg::go_string` 透传原始字节，输出 JSON 使用 `tidb_base::gostd::json::append_go_string` 保持 Go `encoding/json` 对 `<`/`>`/`&` 的 `\u003c` HTML 转义与非法 UTF-8 字节的 `\ufffd` 转义语义），保留数组长度与非字符串项的 `null`。在实网 strict 会话中，缺 `PROCESS` 权限时立即返回精确 `1227` 错误，非法 JSON 返回 `NULL` + `1210` warning，合法 JSON 数组（含 `'null'`）在通过权限校验后进入 `OptPropSQLExecutor`，在 `D00.3` 接通 `GetRestrictedSQLExecutor` 前预期返回 `1235`（`blocked-by:D00.3`）。
     - **`P1-1`（`D08.12` `SQLDigestTextRetriever` 6 函数，`pkg/expression/util.go:1784-1928`）**：整组移植到 `crates/expression/src/util.rs`（含 `run_mock_query` 供单测与 govec 覆盖 `TestSQLDigestTextRetriever`），实网路径通过 `SQLExecutorPropReader.get_sql_executor(ctx)` 透传既有 `OptPropSQLExecutor`（`sessionexpr.rs:1058`，`blocked-by:D00.3`，不伪造内部 SQL 执行器）；在 `MISC5a` 配对 tracker PR 中直接清理 `cast_pending_d0812.go:44-49` 的 `owned by D08.9` 挂账并勾选 `tasks.md` `P1-1`。
2. **基础设施、权限/缓存联动、PB 桩清零与历史修补**：
   - **`OptPropCurrentUser` 与 `OptPropPrivilegeChecker` 真正按会话接通（消除 1 个 `D04.1` 桩）**：
     - 将 `OptPropCurrentUser` 移出 `FIXED_PROPS`（`sessionexpr.rs:730,1020`），由 `SessionView` 按会话提供 `CurrentUserPropProvider`（读取 `vars.user` / `vars.active_roles`），直接消除 `sessionexpr.rs::current_user_prop` 的 `D04.1` 边界桩；同步更新 `crates/session/src/tests.rs:3707-3708`（原断言 `blocked-by:D04.1`）。
     - 将 `OptPropPrivilegeChecker` 与 `EvalContext::request_verification`（`sessionexpr.rs:680,739,925-950`）从硬编码 `AllowAllPrivilegeChecker` 改为按会话透传 `sctx.privilege_manager`（`Some(pm)` 时调用 `pm.request_verification`，`None` 时沿用放行），避免 `TIDB_DECODE_SQL_DIGESTS`（`ProcessPriv`）、`TIDB_MVCC_INFO`（`SuperPriv`）、`TIDB_ENCODE_*_KEY`（`AllPrivMask`）与 `LASTVAL`（`SelectPriv`）在启用权限管理时静默绕过检查。
   - **`ExprSessionVars` / `SessionView` 增补与缓存失效键**：
     - `ExprSessionVars` 新增必选方法：`connection_id()`（`SessionView` 已于 `sessionexpr.rs:136,247,302` 捕获）、`last_found_rows()`、`hint_resource_group_name()`、`max_execution_time()`（无静默默认）；
     - 同步更新 `SessionView::matches_session`（`sessionexpr.rs:280-345`），覆盖新增会话字段（`user`、`active_roles`、`privilege_manager`、`last_found_rows`、`stmt_hints.{has_resource_group,resource_group}`、`stmt_ctx.resource_group_name`、`max_execution_time`），防止缓存快照串值。
   - **PB 桩 `10 → 0`**：重跑 `tools/expr-gen/gen_pb_sigs.py` 消除全部最后 10 个 `D08.3-1` PB 桩（`Database` `4521`、`FoundRows` `4522`、`CurrentUser` `4523`、`User` `4524`、`ConnectionID` `4525`、`LastInsertID` `4526`、`LastInsertIDWithID` `4527`、`Version` `4528`、`TiDBVersion` `4529`、`RowCount` `4530`）；此 10 签名均不在 TiKV/TiFlash 下推清单内，无需修改 `copr_eval_oracle.rs`。
   - **修复既有 `converge.py` 标注缺陷与 `MISC4` 遗留小项**：
     - 修正 `crates/expression/src/builtin.rs:439-443` 5 处 `builtinSet*VarSig.RequiredOptionalEvalProps` 补全 `pkg/expression/builtin_other.go` 文件前缀（恢复 `converge.py --block D08.9` 0 error）；
     - 顺手清理 Lydia `MISC4` 评审 2 条非阻塞 nit：（1）`SessionVars::curr_insert_values()` 补充注释指明由写路径块接入 `CurrInsertValues`；（2）`values_offset()` 改为 `unreachable!()` 代替 `0`。
   - **哨兵测试迁移**：原借 `format_bytes(1)` / `user()` 作为未移植 `D08.9` 哨兵的 `router/tests.rs` 与 `server_driver.rs` 测试改用 `json_schema_valid('{}', '{}')`（`D08.10`）或 `nextval(s)`（写路径排除），并补充 `DATABASE()` / `FORMAT_BYTES()` / `LAST_INSERT_ID()` / `USER()` / `CURRENT_USER()` 正向断言。

### 15.2 `MISC5b`：Key Codec、Plan Decode、MVCC、`LASTVAL`、`P1-2` 与 `D08.9` 整块收口（43 个 `D08.9` 函数 + 10 个 `D10.1` + `P1-2` 1 函数）

为遵守 Rule 19（单 PR ≤ ~2,000 非向量变更行），`MISC5b` 进一步拆为两个顺序 PR：`MISC5b-1`（Key Codec 18 函数 + `expression_codec_fn.rs` 10 `D10.1` 方法 + `LASTVAL` 5 函数 + `P1-2` `PopRowFirstArg` 1 函数）与 `MISC5b-2`（Plan Decode 5 函数 + `binary_plan_decode.go` + `TIDB_MVCC_INFO` 7 函数 + `NEXTVAL`/`SETVAL` 8 `go-exception: X` + `D08.9` 679/679 整块收口）。

本切片合计 **43 个 `D08.9` 函数**（`builtin_info.go` 34 + `builtin_info_vec.go` 8 + `pkg/store/helper/helper.go` 1 = `18 + 5 + 7 + 13`）：

1. **Key Codec（12 个 `builtin_info.go` + 6 个 `builtin_info_vec.go` = 18 个 `D08.9` 函数；+ 10 个 `D10.1` `expression_codec_fn.go` 方法，消除 `planner` 唯一 `D08.9` 桩）**：
   - `TIDB_DECODE_KEY(hex)`（`builtin_info.go:1138-1190`、`_vec:412-446`，`vectorized=true`，`InfoSchemaPropReader`）、`TIDB_ENCODE_RECORD_KEY`（`:994-1060`、`_vec:396-402`，`vectorized=false`，`InfoSchema | SessionVars | PrivilegeChecker`）、`TIDB_ENCODE_INDEX_KEY`（`:1066-1132`、`_vec:404-410`，`vectorized=false`，`InfoSchema | SessionVars | PrivilegeChecker`）：编码路径将 `ErrSpecificAccessDenied` 改写为 `ErrTableaccessDenied("SELECT", user, tblName)` 并返回小写 hex；解码路径在 hook 为 `None` 时原样返回输入字符串，JSON 序列化采用 `tidb_base::gostd::json`。
   - **完整移植 `crates/planner/src/core/expression_codec_fn.rs`（10 个 `D10.1` 方法）**：替换现有 `tidb_codec_func_helper` 边界桩（`planner` 与 tracker `stubs.tsv` 同步 `-1` `D08.9` 桩），并通过 `RwLock<Option<Arc<...>>>` hook 在 `tidb-planner::core::expression_rewriter::register_expression_hooks`（对应 Go `core_init.go:83-85`）幂等注册给 `tidb-expression`（同时允许 govec/单测安全替换与恢复 hook）。
   - **3 项小补齐**：（1）在 `tidb_sessionctx::expropt::MetaOnlyInfoSchema` 增加 `as_any(&self) -> &dyn Any`，`sessionexpr::info_schema_prop` 直接返回 `Arc<InfoSchemaV2>`；（2）在 `tidb-infoschema::tables::index` 移植 `build_rowcodec_col_info_for_index_columns` / `build_field_types_for_index_columns`（~25 行）与 `gen_index_key` 桥接；（3）在 `crates/infoschema/src/infoschema_v2.rs` 提供 N3 兼容的同步桥接 `table_by_name_blocking` / `table_by_id_blocking` / `find_table_by_tbl_or_part_id_blocking`（优先命中 resident 缓存；仅缓存未命中时在 `MultiThread` 上走 `block_in_place`，在 `CurrentThread` 含 TiKV store 时拒绝阻塞以避免 `Topology::NoSteal` 死锁，在无 Tokio runtime 线程上按需建独立 runtime 避免 panic）。
2. **Plan Decode（5 个 `builtin_info.go` 函数 + `binary_plan_decode.go`）**：
   - `TIDB_DECODE_PLAN(s)`（`:1398-1434`，`novec`，错误时静默返回原串 `s`）与 `TIDB_DECODE_BINARY_PLAN(s)`（`:1436-1458`，`novec`，错误时记 `TypeCtx` warning 并返回 `""`）。
   - **N0 分层约束处理**：`tidb-expression` 为 rank 8、`tidb-observe` 为 rank 10（`layers.toml`），`tidb-expression` 不可直接依赖 `tidb-observe`。沿用 `simple_rewriter.rs:87` 的既有模式，在 `tidb-expression` 声明 `OnceLock` 解码 hook，**由 `tidb-planner::core::expression_rewriter::register_expression_hooks` 统一注册**（`crates/planner/Cargo.toml:59` 已依赖 `tidb-observe`，无需修改 `crates/session/Cargo.toml`）；`TIDB_DECODE_PLAN` 接入既有 `crates/observe/src/plancodec/codec.rs:61` `decode_plan`，并在 `crates/observe/src/plancodec/` 移植 `pkg/util/plancodec/binary_plan_decode.go`（~300 行，复用既有 `tipb::ExplainData` 与 `texttree`）。
3. **MVCC Info（4 个 `builtin_info.go` + 2 个 `builtin_info_vec.go` + 1 个 `pkg/store/helper/helper.go:216` = 7 个 `D08.9` 函数）**：
   - `TIDB_MVCC_INFO(hex)`（`:910-988`、`_vec:388-394`，`vectorized=false`，`KVStore | PrivilegeChecker`）：先验 `mysql.SuperPriv`、hex 解码，调用只读 `CmdMvccGetByKey` RPC（`Helper::get_mvcc_by_encoded_key`，零写副作用、不触发锁解析）；若为非临时索引键，直接复用 `tidb_tablecodec::index_key2_temp_index_key`（`crates/tablecodec/src/tablecodec.rs:1412` 已有）追加查询并在非空时一并输出。
   - **N0 分层、N3 同步桥接与 Go JSON wire 精确对齐**：在 rank-5 `tidb_kv::kv::MvccStorage` 增加只读方法返回完整 Go JSON 兼容 `MvccGetByKeyResponse` DTO（由 `crates/store/src/driver/helper.rs` 的 `Helper::get_mvcc_by_encoded_key` 实现，L1 对应 `helper.go:216`；同步调用采用与 `sessionexpr.rs:425-432` 一致的 `MultiThread` `block_in_place` / `futures::executor::block_on` 守卫）。序列化必须使用 `tidb_base::gostd::json` 并严格匹配 Go `kvrpcpb.pb.go` 的 struct tag 而非 proto3 JSON：`Op`（`MvccWrite.type`、`MvccLock.type`）为整数且带 `omitempty`（`Op::Put == 0` 必须省略），`[]byte` 字段（`primary`、`short_value`、`secondaries[]`、`value`）为 base64 且带 `omitempty`。
4. **序列函数分流（13 个 `builtin_info.go` 函数：保留 `LASTVAL` 5 函数，排除 `NEXTVAL`/`SETVAL` 8 函数）**：
   - **`LASTVAL(seq)` + `getSchemaAndSequence`（5 函数，`builtin_info.go:1537-1598,1671-1680`，`novec`、`pbCode=0`，`SequenceOperator | SessionVars | PrivilegeChecker`）**：`getSchemaAndSequence` 按 Go `strings.Split(s, ".")` 取前两段（`"a.b.c" → ("a", "b")`，不用 `split_once`）；`LASTVAL` 仅校验序列存在（不存在报 `1146` `ErrTableNotExists`，非序列对象报 `1347` `ErrWrongObject`）与 `SelectPriv`（无权限报 `1142` `errSequenceAccessDenied`），并读取本会话只读状态 `SessionVars.sequence_state.get_last_value(id)`（`crates/sessionctx/src/variable/sequence_state.rs` 已移植），`vars.user == None` 时安全降级为空用户名而非 panic。**在只读节点排除 `NEXTVAL`/`SETVAL` 时的可观测语义**：新会话或从未成功执行 `NEXTVAL` 的会话调用 `LASTVAL(seq)` 时返回 SQL `NULL`（与 Go TiDB 未在当前会话调用 `NEXTVAL` 时完全一致）；若会话状态经 `LOAD SESSION_STATES` 恢复了 `sequence_latest_values`（或单测/govec 注入了 `SequenceState`），则返回对应缓存值。在 `sessionexpr` 实现只读 `GetSequenceID`（经 `InfoSchemaV2` 解析 `TableInfo.sequence` 返回序列 ID），将 `GetSequenceNextVal`/`SetSequenceVal` 由 `blocked-by:D06.4` 重标为 `blocked-by:X`（同步更新 `stubs.tsv`、`stub_ratchet.tsv` 及 `crates/session/src/tests.rs`），并在严格 E2E 中对比 Go v8.5.8 覆盖存在序列返回 `NULL`、不存在序列报 `1146`、普通表报 `1347` 及缺 `SELECT` 权限报 `1142`。
   - **`NEXTVAL` / `SETVAL`（8 函数，`:1464-1531,1604-1669`）**：修改 TiKV 序列分配器状态，属写路径，按维护者决定排除出只读阶段。**不注册**到 `PORTED_FUNCTION_CLASSES`（保持 `precheck.rs:546` 拦截，且 `router/tests.rs:771` `nextval` 哨兵测试不变）；在 `crates/expression/src/builtin_info.rs` 以 `// go-exception: X pkg/expression/builtin_info.go <sym> (write path: mutates TiKV sequence allocator, excluded from read-only stage)` 登记，配合 tracker `cast_pending_d089_info.go` 永久写路径豁免，使 `converge.py --block D08.9 --blocks-done` 以 **0 missing、0 `D08.9` stubs** 干净通过。
5. **`P1-2` 与 `D08.9` 整块收口（含 tracker `TestBlockCoverage` 全量清理）**：
   - 移植 **`P1-2` `PopRowFirstArg`**（`pkg/expression/util.go:1236-1246`，~15 行，补 `TestPopRowFirstArg` 单测）并从 `cast_pending_d0812.go:50` 移除、勾选 `tasks.md` `P1-2`。
   - **整块收口**：运行 `converge.py --block D08.9 --blocks-done` 确认 **679/679**（671 移植 + 8 `go-exception: X`，0 missing，0 `D08.9` 桩）；配对 tracker PR 同步完成：
     1. 将 `D08.9` 写入 `data/blocks_done.tsv`（WIP `-1`），并将 `data/block_parts.tsv:76-77` 中 `VSJ-10a` / `VSJ-10b` 状态由 `in-progress` 更新为 `done`；
     2. 将 `"D08.9"` 加入 `govec/domains/cast.go:79`，登记 3 个不可达 `novec` `vecEvalString`（`builtinTiDB{MVCCInfo,EncodeRecordKey,EncodeIndexKey}Sig.vecEvalString`）永久豁免并核算 `builtin_control.go` 辅助函数与 `helper.go:216`；
     3. 清理 `TestBlockCoverage` 会检出的全部 **6 处既有过期 `D08.9` 豁免文案**（`expr_pending.go:40,65-67`、`funcs_pending.go:18-19,25-26,48-50`、`rewrite.go:121`、`basicexec.go:125`），确认 `TestBlockCoverage` 与 `TestRehomedListedInTasks` 全绿。

### 15.3 已知差异与需确认项（无阻塞，按常规先例推进）
- `TIDB_DECODE_SQL_DIGESTS` 在 `MISC5a` 按 Go 契约通过 `OptPropSQLExecutor`（当前 `blocked-by:D00.3`）执行；若后续需要只读节点在不依赖 `D00.3` 内部 SQL 执行器的情况下直接查本地 `statements_summary`，可另立轻量扩展，不阻塞 `D08.9` 收口。
- **`MISC5b-1` 两处 Go v8.5.8 缺陷（`#1175`，`upstream-pitfall` + `go-bug-fixed`，宪法第 9.3 条）**：
  1. `extractTablePartition` 切片越界 panic（`pkg/planner/core/expression_codec_fn.go:111-118`）：表名中 `)` 出现在 `(` 之前（如 `tidb_encode_record_key('m6','tp)x(',3)`）时，Go 仅检查 `start != -1 && end != -1` 而未检查 `end > start`，直接触发 `ERROR 1105: runtime error: slice bounds out of range`。`tidb-rs` 补 `end < start` 守卫，按普通表名返回 `1146 Table doesn't exist`。
  2. CommonHandle 主键参数个数不匹配报错文案（`pkg/planner/core/expression_codec_fn.go:136`）：Go 将 `pkArgs` 切片直接传给 `%d` 输出指针地址（如 `got [275036530560]`）；`tidb-rs` 输出参数个数（`got 1`）。
  - 两者仅涉及错误路径、不改变存储/线协议交互，`tidb-rs` 保持干净的非 panic 与整数计数行为，已在 `#1175` 登记供维护者纳入负责人日报。
- **`MISC5b-2` 三处 Go v8.5.8 panic 缺陷（`#1177`，`upstream-pitfall` + `go-bug-fixed`，宪法第 9.3 条）**：
  1. `DecodeBinaryPlan` 空 `ExplainData` 空指针解引用 panic（`pkg/util/plancodec/binary_plan_decode.go:46`）：`tidb_decode_binary_plan('AA==')` 解码得到 `pb.Main == nil`，Go 直接解引用触发 `ERROR 1105: runtime error: invalid memory address or nil pointer dereference`；`tidb-rs` 以 `if let Some(main)` 守卫并返回 `""`（符合 Go 第 50 行 `len(rows) == 0` 意图）。
  2. `IsTempIndexKey` 切片越界 panic（`pkg/tablecodec/tablecodec.go:1305`）：对 12–18 字节的索引键（如 `tidb_mvcc_info('7480000000000002e65f6980')`），`IsIndexKey` 仅检查 `len >= 11`，紧接着 `IsTempIndexKey` 切片 `[11:19]` 触发 `slice bounds out of range`；`tidb-rs` 补 `encoded_key.len() >= 19` 守卫并返回正常 MVCC JSON。
  3. `tidbMVCCInfoFunctionClass.getFunction` 漏调 `verifyArgs` panic（`pkg/expression/builtin_info.go:910-917`、`builtin.go:174,972`）：Go 已将 `TiDBMVCCInfo` 注册为 `minArgs=1, maxArgs=1`，但漏写 `c.verifyArgs(args)`，参数个数错误（如 `tidb_mvcc_info('74','x')`）落入 `newBaseBuiltinFuncWithTp` 触发 `panic("unexpected length of args and argTps")`（被 Go 会话 recover 转为 `ERROR 1105`）。Rust 若移除 `verify_args` 将在 `builtin.rs:215` 直接触发 `panic!`；`tidb-rs` 保留 `self.base.verify_args(&args)?`，与其余 25 个 `builtin_info` 函数一致返回标准 `ERROR 1582 (42000): Incorrect parameter count`。
  - 三者均为畸形/非法输入下的 Go 非预期 panic，不改变存储/线协议交互，`tidb-rs` 保持非 panic 行为，已在 `#1177` 登记。
- **`TIDB_DECODE_BINARY_PLAN()` 对损坏 protobuf 的警告文字（`#1636`）**：Go 的文字来自 tipb 生成代码 `ExplainData.Unmarshal`（调用处 `pkg/util/plancodec/binary_plan_decode.go:33`）。`tidb-rs` 对非法 wire type、字段号 0、多余的 end group、数据截断、varint 溢出给出与 Go 相同的文字；以下情况文字仍不同，结果（返回空串加一条 1105 警告）相同：Go 写出消息名或字段名的错误（如 `proto: wrong wireType = 0 for field Main`、嵌套消息内的字段号 0 或 end group），以及嵌套消息的长度超出数据时（Go 先检查长度，报 `unexpected EOF`）。原因是 Rust protobuf 库的错误不带这些信息。

## 本文所用 ID

- `D00.3`：通用工具（`pkg/util/*`，含内部 SQL 执行器 `OptPropSQLExecutor` 依赖）
- `D04.1`：权限检查与认证（`OptPropCurrentUser`、`OptPropPrivilegeChecker`）
- `D08.1`：表达式框架（`Expr`、`BuiltinFunc`、`SigDesc`、`#[eval_fn]`、`ArgsFallback`、`EvalExpr`）
- `D08.2`：函数注册、类型推导、常量折叠与传播、collation 推导（`funcs`、`GetBuiltinList`、`newBaseBuiltinFunc*`、`deriveCollation`）
- `D08.3`：下推判定与 protobuf 转换（`infer_pushdown`、`expr_to_pb`、`distsql_builtin`）
- `D08.4`：比较函数（含 `COALESCE`、`INTERVAL`、`GREATEST`、`LEAST`）
- `D08.5`：算术、数学与逻辑运算
- `D08.6`：字符串函数（含 `LIKE`、`ELT`）
- `D08.7`：时间函数（含 `EXTRACT`、`DATE_ADD` / `DATE_SUB`）
- `D08.8`：CAST（含 `WrapWithCastAs*`、`TryPushCastIntoControlFunctionForHybridType`）
- `D08.9`：本块，控制流、信息、杂项、加密、grouping 函数
- `D08.10`：JSON 函数（例外 A4）
- `D08.11`：聚合函数描述
- `D08.12`：表达式工具函数（`util.go`，含 `DisableParseJSONFlag4Expr`、`PopRowFirstArg`）
- `D09.2`：表达式改写（`expression_rewriter`）
- `D09.6`：子查询与去关联
- `D09.14`：逻辑算子公共部分与基本逻辑改写规则
- `D10.1`：物理算子与通用规划辅助（含 `pkg/planner/core/expression_codec_fn.go`）
- `MISC1a`、`MISC1b`：Wave 1 本块切片（字符集信息族、`IF`/`IFNULL` 控制流族）；`MISC2a`–`MISC5a/5b`：Wave 2 本块收口切片；`STR1`–`STR6b`：`D08.6` 字符串函数切片
- `P1-1`–`P1-4`、`D08.3-1`：`tasks.md` 继承项
- `R35`：宪法第 9.1 条已批裁定（负责人 2026-11-27 批准：`ServerVersion = 8.0.11-TiDB-v8.5.8+tidb-rs.<hash>` 与 `TIDB_VERSION()` 输出 `Rust Version` 且 `GoVersion` 为空）
- `R83`：宪法第 9.3 条 `go-bug-fixed` 裁定（`#1143`，修复 Go `INET6_ATON` `vecEvalString` `resv6` 缓冲污染）
- `R85`：宪法第 9.3 条 `go-bug-fixed` 裁定（`#1150`，修复 Go `PASSWORD(NULL)` `vecEvalString` 返回非空空串 bug）
- `R86`：宪法第 9.3 条 `go-bug-fixed` 裁定（`#1151`，修复 Go `VALIDATE_PASSWORD_STRENGTH` `vecEvalInt` 漏 `< 4` rune 检查 bug）
- `R87`：宪法第 9.1(a) 条已批裁定（负责人 2026-12-15 批准方案 A：`COMPRESS()` 使用 `flate2` C `zlib`，对齐 MySQL 8.0 与 TiKV `impl_encryption.rs`，与 Go `UNCOMPRESS()` 100% 互通）
- `N0`：基础设计 spec，crate 分层约束（`layers.toml`）
- `N4`：基础设计 spec，表达式求值框架（RPN、`#[eval_fn]`、双驱动）
- `VS-Join`：多表连接纵向切片；`VSJ-10`：其表达式函数工作项（`VSJ-10a` 为 `LIKE` 与 `IN`，`VSJ-10b` 为 `CASE WHEN`）
- `L1` / `L2`：来源标注等级（L1 逐行对应；L2 结构或载体改写，语义不变）
- `M-EXPR` / `M-FT`：映射规则（表达式节点不可变共享 / `FieldType` 共享与写时复制）
- `X`：不移植的 Go 代码（写路径如 `NEXTVAL`/`SETVAL`、DDL、测试工具等）
- `#48`、`#104`、`#108`、`#493`、`#524`、`#712`、`#713`、`#765`、`#766`、`#882`、`#942`、`#974`、`#992`、`#1143`、`#1144`、`#1146`、`#1150`、`#1151`、`#1152`、`#1153`、`#1154`、`#1173`、`#1174`、`#1175`、`#1176`、`#1177`：tidb-rs 仓库的 issue / PR 编号
