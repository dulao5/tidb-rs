# D08.9 控制流、信息、杂项函数：spec

状态：只做了 IN 一部分（工作项"LIKE 与 IN 表达式函数"，#712，与 D08.6 的 LIKE 一起）：`inFunctionClass` 与 6 个签名 `builtinIn{Int,String,Real,Decimal,Time,Duration}Sig`（逐行版、向量版、常量哈希表、`Clone`）。IN 的 JSON 与 VECTOR 两个签名是边界桩（§4 第 4 条）。本块的其余函数（IF / IFNULL / CASE、ROW、用户变量、VALUES、BIT_COUNT、GET_LOCK、信息函数等）是后续部分，仍是 `blocked-by:D08.9`。

收敛检查（IN 部分）：`scripts/converge.py --block D08.9 --part <VS-Join functions.tsv 中 builtin_other.go 与 builtin_other_vec_generated.go 的 VSJ-10 行> --item VSJ-10a`，matched 32/32（另 6 行 `X`：IN 对 JSON / VECTOR，不移植），0 missing，0 extra，0 duplicated（文件：`crates/expression/src/builtin_other.rs`）。govec `cast` 领域新增 `inbuild`（4,600 条：来源 `in` 3,000、`inbit` 400、`instr` 800、`inreal` 400）与 `likeinclone`（600 条，其中约一半是 IN），追加在原有记录之后。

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
7. **IN 对 INT 中按位相同、符号不同的常量**（裁定 R53，#765，维护者决定、待 owner 批准；宪法第 9.3 条）：Go 的 `buildHashMapForConstArgs`（`builtin_other.go:204`，剪枝在 `:229`）按 int64 位作哈希键，`18446744073709551615`（无符号）与 `-1`（有符号）同键，后一个被当成重复删掉；`evalInt`（`:257`，查表在 `:266-267`）又因符号不同拒绝匹配，于是 `SELECT -1 IN (18446744073709551615, -1)` 在 Go 返回 0（MySQL 返回 1，换个顺序 Go 也返回 1）。TiKV 有同样的问题（`third_party/tikv/tidb_query_expr/src/impl_compare_in.rs` 的 `init_compare_in_data` 按位作键、保留第一个常量，`compare_in_int_type_by_hash` 拒绝另一种符号）。两部分共用一个判断（`in_int_constants_collide`：位相同、符号不同、按有符号读是负数）：
   - **结果修正**：tidb-rs 把这样的第二个常量留在 `args` 中作为逐个比较的参数（`nonConstArgsIdx`，每个值一次），不剪掉。其他重复（同符号，或值 >= 0）照 Go 剪掉。
   - **下推拒绝**（`in_int_refuses_pushdown`，在 `canFuncBePushed` 中，`infer_pushdown.go`）：有这种冲突常量的 IN 不下推到 TiKV 和 TiFlash；列表中有参数标记、且常量与参数标记同时有有符号和无符号 INT 类型时也不下推（只看类型，计划缓存按 INT 参数的无符号标志匹配，`checkTypesCompatibility4PC`，所以缓存的计划对命中它的每次执行都正确）。计划与 Go 不同：Selection 留在 TiDB（root），Go 下推到 `cop[tikv]`；上面的聚合也不再下推；EXPLAIN 多一条 "Scalar function 'in'(signature: InInt, ...) is not supported to push down to tikv now." 的 warning。`UnSpecified`（数据源的下推条件、`ExprToPB`）与 TiDB 存储照 Go 回答，所以范围按 IN 列表照 Go 构建。没有冲突的列表照 Go 剪枝、照 Go 下推。
   - **访问路径**：保留下来的常量本身会改变 Go 因剪枝丢掉它时的访问路径（在 v8.5.8 上用 tracker 的 findbest 工具实测）。表 `tb (id BIGINT PRIMARY KEY, b BIGINT, KEY ib (b))` 上，Go 把 `id IN (18446744073709551615, -1)` 规划成 TableDual、`id IN (18446744073709551615, -1, 1)` 规划成 `PointGet(1)`，`b IN (18446744073709551615, -1)` 规划成 TableDual、`b IN (18446744073709551615, -1, 10)` 规划成索引范围 `[10,10]`，都丢了 -1 那一行；tidb-rs 规划成 `PointGet(-1)`、`BatchPointGet[-1 1]`、`[-1,-1]`、`[-1,-1] [10,10]`，即 Go 对另一种顺序（-1 在前，Go 剪掉的是 18446744073709551615）以及对没有冲突的同样列表（-1 换成 -2）给出的计划。这里 IN 全部是访问条件，没有剩下的 Selection，下推拒绝不起作用。（Go 的快速计划对这些语句都不用：18446744073709551615 在 `getPointGetValue` 中对有符号句柄溢出。）
   - 测试：会话级测试 `in_with_colliding_constants_keeps_the_access_path`（上面的访问路径，主键与 BIGINT 索引列，两种顺序、三个元素的列表与没有冲突的对照，结果行正确，两个驱动）与 `in_keeps_constants_whose_bits_collide_across_signedness`（两种列表顺序、常量与列、`COUNT(*) ... WHERE` 过滤，两个驱动；EXPLAIN 显示冲突列表的 Selection 在 root、无冲突列表在 `cop[tikv]`；预处理 `(id + -2) IN (?, ?)` 先 `(5, 3)` 后 `(18446744073709551615, -1)` 以及反过来，每次结果正确、计划缓存命中如期、混合符号的计划把 IN 留在 root）。模拟存储的 `in_int` 照 TiKV 求值，下推错了就会丢行。`copr_eval_oracle` 的 `colliding_in_over_int_stays_off_tikv_and_tiflash` 检查 TiKV 与 TiFlash 都拒绝、TiDB 与 `UnSpecified` 不变；`RULED_OFF_PUSHDOWN` 中的 4 个用例必须被拒绝，并记录 TiKV 在这些行返回 0、tidb-rs 返回 1，作为拒绝的理由（不算 mismatch）；`rulings_pushdown.tsv` 中 R53 为 `not-pushable`。govec `inbuild` 中因此与 Go 不同的记录按来源固定在 `govec_cast.rs` 的 `EXPECTED_IN_COLLISION_RULED`：`in` 7 条、`incollide` 20 条，其余必须与 Go 逐字节相同。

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
- `copr_eval_oracle`：6 个签名对 TiKV 比对（每种 PAIR_TYPE 的三列 IN；BIGINT、BIGINT UNSIGNED、DOUBLE 对常量 0、-1、1、NULL；BIGINT、BIGINT UNSIGNED 对 `18446744073709551615, -1` 的两种顺序，#765：TiKV 的常量哈希表也按 int64 位作键、保留第一个，与 Go 相同，所以这 4 个用例按裁定 R53 不下推，见 §4 第 7 条）。
- 规划器的向量回放：IN 不再计入 `EXPECTED_BLOCKED`（`govec_rangerbuild`、`govec_logicalrules`、`govec_cardinality`、`govec_selectbuild`、`govec_postprocess`、`govec_findbest`、`govec_optdriver`、`govec_rewrite` 的计数已按实际结果更新）；`rule_max_min_eliminate` 与 `null_misc` 的单元测试改为期望能构建 IN。
- 会话级测试 `like_and_in_run_on_new_stack_with_exact_rows_and_column_metadata`：选择列表与 WHERE 中的 `IN`、`NOT IN`，以及二进制协议的预处理 `k IN (?, ?)`（三组参数，第二次起命中计划缓存，warning 数为 0），逐行比对结果和列元数据。
