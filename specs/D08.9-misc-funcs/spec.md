# D08.9 控制流、信息、杂项函数：spec

状态：做了两部分。IN（工作项"LIKE 与 IN 表达式函数"，#712，与 D08.6 的 LIKE 一起）：`inFunctionClass` 与 6 个签名 `builtinIn{Int,String,Real,Decimal,Time,Duration}Sig`（逐行版、向量版、常量哈希表、`Clone`），IN 的 JSON 与 VECTOR 两个签名是边界桩（§4 第 4 条）。CASE WHEN（工作项"CASE WHEN 表达式函数"，#713，§7）：`caseWhenFunctionClass` 与 8 个签名 `builtinCaseWhen{Int,Real,Decimal,String,Time,Duration,JSON,VectorFloat32}Sig`（逐行版、向量版、`Clone`）。本块的其余函数（IF / IFNULL、ROW、用户变量、VALUES、BIT_COUNT、GET_LOCK、信息函数等）是后续部分，仍是 `blocked-by:D08.9`。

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
- 会话级测试 `like_and_in_run_on_new_stack_with_exact_rows_and_column_metadata`：选择列表与 WHERE 中的 `IN`、`NOT IN`，以及二进制协议的预处理 `k IN (?, ?)`（三组参数，第二次起命中计划缓存，warning 数为 0），逐行比对结果和列元数据。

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
- 会话级测试 `case_when_runs_on_new_stack_with_exact_rows_and_column_metadata`：选择列表中的字符串 CASE（VARCHAR(5)，flag 0，utf8mb4）与简单 CASE 形式的整数 CASE（INT(11)，`BinaryFlag`，binary），以及 WHERE 中下推到协处理器的 `CaseWhenString` / `CaseWhenInt`，逐行比对结果和列元数据（测试的 MockClient 按 TiKV 的 `case_when` 求值）。
