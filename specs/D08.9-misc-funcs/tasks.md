# D08.9 控制流、信息、杂项函数（tasks）

本块已完成 IN（#712，见 [spec.md](spec.md)；IN 对 JSON / VECTOR 是边界桩）、CASE WHEN（#713，spec §7）、ROW 构造函数（#882，spec §8）与用户变量 `GetVar`/`SetVar`（#942，B2 `PREPARE1`）。Wave 1（2026-12-09 维护者批准）配套 [D08.6 Wave 1](../D08.6-string-funcs/tasks.md) 拆为两个单 Go 文件 PR（`MISC1a`、`MISC1b`）。

**通用完成条件**：本切片范围内函数 `converge.py` 100%；涉及 PB 码的重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `distsql_builtin.rs` 对应 `D08.3-1` 桩并同步更新 `crates/expr-pushdown/src/distsql_builtin.rs:641`、`specs/D08.3-pushdown/spec.md` §6.1 及 `copr_eval_oracle.rs`（`govec_pushdown` 0 差异）；govec `cast` 领域追加独立 op 与 `mathclone` 记录（arm64 与来自 tracker CI 的 amd64 均 0 差异）；本地 patched TiKV 混合集群 `ab integrationtest` 对照 Go v8.5.8 并报告 `unsupported → match` 增量；PR 与 tracker 分支同名，正文含 `PoC replaced:`、`External contract` 与文末 ID 定义；Lucky 评审、Maya 合并。

## Wave 1 任务表

| # | 任务 | 块 | integrationtest 语句数 | Go 函数数 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---:|---|---|---|---|
| MISC1a | 字符集/排序规则信息族：`CHARSET`、`COLLATION`、`COERCIBILITY`（`builtin_info.go`，`novec`、`pbCode=0`） | D08.9 | 187（+ 解堵 ~85 条 `CONCAT`+charset 跨块语句） | 9 | —（建议紧随 `STR1`） | none | 9 函数 `converge` 100%；验证不求值 `args[0]`（含 `1/0`、`NULL` 与数值参数）及常量折叠/显式 `COLLATE`；govec `cast` `charsetinfobuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#974） |
| MISC1b | 控制流 `IF` / `IFNULL` 族（8 种类型 × `IF`/`IFNULL`，含 `ArgsFallback::AfterFirstArg`、`builtin_cast.rs` `ast::If` 混合下推与 14 个 PB 码） | D08.9、D08.1、D08.8、D08.3 | 51（+ 解堵 `govec_aggrules` `COUNT`/`BIT_*` 改写） | 76 | — | none | 76 函数 `converge` 100%；完成 `P1-3`（`ArgsFallback::AfterFirstArg` + `row_fallback_call` 14 条来源标注 + 新建 30 签名守护测试 + `builtin_control.rs` 全分支覆盖）与 `P1-4`（`ifFoldHandler`/`ifNullFoldHandler` govec 覆盖）；消除 14 个 `D08.3-1` pb 桩（`4101–4114`）并更新 `copr_eval_oracle.rs:250-263`；补齐 `builtin_cast.rs:2833` `ast::If` 混合下推；更新 `govec_aggrules`/`govec_logicalrules_join`/`subquery_rewriter`/`govec_rewrite`/`govec_findbest`/`govec_optdriver`/`sbtest_results`/`null_misc`/`projection_elimination`；govec `cast` `ifbuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#992） |

## Wave 2 收口任务表（`D08.9` 剩余 463 函数、41 个 PB 桩归零）

| # | 任务 | 块 | Go 函数数 | PB 桩变化 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---|---|---|---|
| MISC2a | `builtin_miscellaneous` 纯函数：`ANY_VALUE`（8 类型）+ IPv4/IPv6 族 8 函数（`INET_ATON`/`INET_NTOA`/`INET6_ATON`/`INET6_NTOA`/`IS_IPV4`/`IS_IPV4_COMPAT`/`IS_IPV4_MAPPED`/`IS_IPV6`） | D08.9、D08.3 | 72 | `-16`（`41 → 25`） | none | 72 函数 `converge` 100%；登记裁定 `R83`（`#1143`，修复 Go `INET6_ATON` `vecEvalString` `resv6` 脏缓冲污染，配 Rule 17 前/后测试与定向 govec 过滤）；更新 `distsql_builtin.rs`（`25`）及 `partition_{table,pruning}.rs` 哨兵；govec `cast` `misc2abuild`+`mathclone` 0 差异；独立 `pro` 审计 + 隔离 strict 模式 E2E | 已完成（#1144） |
| MISC2b | `builtin_miscellaneous` 剩余：`UUID*`/`IS_UUID`、`TIDB_SHARD`（解堵 `govec_rangerbuild` 全部 21 条）、`VITESS_HASH`、`TIDB_ROW_CHECKSUM`、`NAME_CONST`、`DEFAULT`、`SLEEP`/Lock/`MASTER_POS_WAIT` | D08.9、D08.3 | 92 | `-4`（`25 → 21`） | none | 92 函数 `converge` 100%（整个 `builtin_miscellaneous` 164/164、0 豁免）；解堵 `govec_rangerbuild` 全部 21 条 `shard.add:D08.9`；`govec_{findbest,optdriver,selectbuild}` `D08.9` 归零；更新 `distsql_builtin.rs`（`21`）与 `slow_log.rs` 哨兵；govec `cast` `misc2bbuild`+`misc2bprop`+`mathclone` 0 差异；独立 `pro` 审计 + 隔离 strict 模式 E2E | 已完成（#1146） |
| MISC3a | `builtin_encryption` 哈希、口令、随机字节与口令强度族：`MD5`/`SHA1`/`SHA`/`SHA2`/`SM3`/`PASSWORD`/`RANDOM_BYTES`/`VALIDATE_PASSWORD_STRENGTH` + 4 个错误桩（`DES_*`/`ENCRYPT`/`OLD_PASSWORD`）+ `D00.3` `password_validation.go` | D08.9、D08.3、D00.3 | 41（+5 D00.3） | `-5`（`21 → 16`） | none | 41 D08.9 + 5 D00.3 函数 `converge` 100%；登记裁定 `R85`（`#1150`，`PASSWORD(NULL)` vec）与 `R86`（`#1151`，`VALIDATE_PASSWORD_STRENGTH` vec `< 4` rune）；更新 `distsql_builtin.rs`（`16`）与 `MD5` 哨兵；govec `cast` `misc3abuild`+`misc3aprop`+`mathclone` 0 差异；独立 `pro` 审计 + 隔离 strict 模式 E2E | 已完成（#1152） |
| MISC3b | `builtin_encryption` 剩余：`AES_ENCRYPT`/`AES_DECRYPT`（含 IV 签名）、`ENCODE`/`DECODE`、`COMPRESS`/`UNCOMPRESS`/`UNCOMPRESSED_LENGTH` + `D00.3` `util/encrypt/{aes,crypt}.go` | D08.9、D08.3、D00.3 | 50（+31 D00.3） | `-3`（`16 → 13`） | none | 50 D08.9 + 31 D00.3 函数 `converge` 100%（整个 `builtin_encryption` 91/91）；登记裁定 `R87`（负责人 2026-12-15 批准方案 A，`COMPRESS` 使用 `flate2` C `zlib` 对齐 MySQL/TiKV）；解堵 `null_misc.rs` 2 条 AES ECB 测试；更新 `distsql_builtin.rs`（`13`）与 `copr_eval_oracle.rs` `encryption` 族；govec `cast` `misc3bbuild`+`misc3bprop`+`mathclone` 0 差异；独立 `pro` 审计 + 隔离 strict 模式 E2E | 已完成（#1153） |
| MISC4 | `builtin_other` 剩余（`IN(JSON)`/`IN(VECTOR)`、`BIT_COUNT`、`GET_PARAM`、`VALUES*`）+ `builtin_grouping`（`GROUPING`） | D08.9、D08.3 | 72 | `-3`（`13 → 10`） | none | 72 函数 `converge` 100%（整个 `builtin_other*` 与 `builtin_grouping` 100% 收口）；清理 `builtin_other.rs` 2 处边界桩（`expression` 桩数 `3 → 1`）及 `govec_cast.rs` `EXPECTED_IN_BOUNDARY`（331 条全过）；消除 3 个 PB 桩（`InJson`/`BitCount`/`GetParamString`，`13 → 10`）并在 `copr_eval_oracle.rs` 覆盖 `InJson`；接通 `ReHashCode`/`defaultScalarFunctionCheck`/`metadata()` 推下推（`GroupingFunctionMetadata`）；govec `cast` `misc4build`+`misc4prop`+`mathclone` 0 差异；独立 `pro` 审计 + 隔离 strict 模式 E2E | 进行中 |
| MISC5a/5b | `builtin_info` 剩余 + `helper.go` + `P1-1`/`P1-2` + `D08.9` 整块收口 | D08.9、D08.3 | 136 | `-10`（`10 → 0`） | none | `D08.9` 679/679 收口，`D08.3-1` PB 桩清零，`blocks_done.tsv` 登记 `D08.9` | 计划中 |

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] P1-1 （D08.12）TIDB_DECODE_SQL_DIGESTS 的 digest 文本查询（需要对 statements_summary 的 SQLExecutor；infoschema reader D12.13 也用）：`NewSQLDigestTextRetriever`、`SQLDigestTextRetriever.RetrieveGlobal`、`SQLDigestTextRetriever.RetrieveLocal`、`SQLDigestTextRetriever.runFetchDigestQuery`、`SQLDigestTextRetriever.runMockQuery`、`SQLDigestTextRetriever.updateDigestInfo`
- [ ] P1-2 （D08.12）`PopRowFirstArg`：需要 ROW()（#882：`ROW()` 本身按 spec §8 移植后将解除此依赖，但 `PopRowFirstArg` 不在 #882 范围内，留待需要时再做）
- [x] P1-3 （D08.1 T6e，Lucky 评审 #108）IF/IFNULL 的第三种 `ArgsFallback`（warning 基准在 `args[0]` 之后，回退时 `args[0]` 的 warning 出现两次）；守护测试（`crates/expression/tests/builtin_unit.rs::fallback_eval_signatures_all_declare_args_fallback`）：Go 中有 `fallbackEvalXxx` 的 30 个签名全部已注册且 `args_fallback != None`；`builtin_control.rs` 的 7 个函数列入覆盖清单（#713 完成 CASE WHEN 7 签名，**MISC1b** 完成 IF/IFNULL 14 签名 `ArgsFallback::AfterFirstArg` 及 30 签名守护测试）
- [x] P1-4 （D08.2）`constant_fold.go` 的 `ifFoldHandler`、`ifNullFoldHandler`、`caseWhenHandler` 已移植（`constant_fold.rs`），IF / IFNULL / CASE WHEN 注册后由 govec 覆盖（#713：CASE WHEN 已注册；**MISC1b**：IF / IFNULL 已注册并由 `ifbuild` 覆盖）

## 从 D08.3 继承

- [ ] D08.3-1 （D08.3 第 2 部分）`getSignatureByPB` 中本块签名的 70 个 pb code 是边界桩（`In{Int,Real,Decimal,String,Time,Duration}` 6 个已随 #712 移植，`CaseWhen{Int,Real,Decimal,String,Time,Duration,Json}` 7 个已随 #713 移植，`GetVar`/`SetVar` 2 个已随 #942 移植，剩 55 个，含 `InJson`）（`blocked-by`）：移植签名后重跑 `tools/expr-gen/gen_pb_sigs.py`，桩自动消失，govec `pushdown` 的 `pbexpr`/`pbraw` 记录随之逐条比对（D08.3 spec §6）；**MISC1b** 消除其中 **14 个** pb 桩（`4101–4114`，剩 41 个）；**MISC2a** 消除 **16 个** pb 桩（`4554–4568`、`5144`，剩 25 个）；**MISC2b** 消除 **4 个** pb 桩（`4551–4553`、`4569`，剩 **21 个**）；**MISC3a** 消除 **5 个** pb 桩（`4504–4508`，剩 **16 个**）；**MISC3b** 消除 **3 个** pb 桩（`4503`、`4509`、`4510`，剩 **13 个**）；**MISC4** 消除 **3 个** pb 桩（`3128` `BitCount`、`3131` `GetParamString`、`4007` `InJson`，剩 **10 个**）。

## 本文所用 ID

见 [spec.md 文末 ID 定义](spec.md#本文所用-id)。
