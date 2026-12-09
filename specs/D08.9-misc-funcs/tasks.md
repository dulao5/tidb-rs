# D08.9 控制流、信息、杂项函数（tasks）

本块已完成 IN（#712，见 [spec.md](spec.md)；IN 对 JSON / VECTOR 是边界桩）、CASE WHEN（#713，spec §7）、ROW 构造函数（#882，spec §8）与用户变量 `GetVar`/`SetVar`（#942，B2 `PREPARE1`）。Wave 1（2026-12-09 维护者批准）配套 [D08.6 Wave 1](../D08.6-string-funcs/tasks.md) 拆为两个单 Go 文件 PR（`MISC1a`、`MISC1b`）。

**通用完成条件**：本切片范围内函数 `converge.py` 100%；涉及 PB 码的重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `distsql_builtin.rs` 对应 `D08.3-1` 桩并同步更新 `crates/expr-pushdown/src/distsql_builtin.rs:641`、`specs/D08.3-pushdown/spec.md` §6.1 及 `copr_eval_oracle.rs`（`govec_pushdown` 0 差异）；govec `cast` 领域追加独立 op 与 `mathclone` 记录（arm64 与来自 tracker CI 的 amd64 均 0 差异）；本地 patched TiKV 混合集群 `ab integrationtest` 对照 Go v8.5.8 并报告 `unsupported → match` 增量；PR 与 tracker 分支同名，正文含 `PoC replaced:`、`External contract` 与文末 ID 定义；Lucky 评审、Maya 合并。

## Wave 1 任务表

| # | 任务 | 块 | integrationtest 语句数 | Go 函数数 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---:|---|---|---|---|
| MISC1a | 字符集/排序规则信息族：`CHARSET`、`COLLATION`、`COERCIBILITY`（`builtin_info.go`，`novec`、`pbCode=0`） | D08.9 | 187（+ 解堵 ~85 条 `CONCAT`+charset 跨块语句） | 9 | —（建议紧随 `STR1`） | none | 9 函数 `converge` 100%；验证不求值 `args[0]`（含 `1/0`、`NULL` 与数值参数）及常量折叠/显式 `COLLATE`；govec `cast` `charsetinfobuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 未开始 |
| MISC1b | 控制流 `IF` / `IFNULL` 族（8 种类型 × `IF`/`IFNULL`，含 `ArgsFallback::AfterFirstArg`、`builtin_cast.rs` `ast::If` 混合下推与 14 个 PB 码） | D08.9、D08.1、D08.8、D08.3 | 51（+ 解堵 `govec_aggrules` `COUNT`/`BIT_*` 改写） | 76 | — | none | 76 函数 `converge` 100%；完成 `P1-3`（`ArgsFallback::AfterFirstArg` + `row_fallback_call` 14 条来源标注 + 新建 30 签名守护测试 + `builtin_control.rs` 全分支覆盖）与 `P1-4`（`ifFoldHandler`/`ifNullFoldHandler` govec 覆盖）；消除 14 个 `D08.3-1` pb 桩（`4101–4114`）并更新 `copr_eval_oracle.rs:250-263`；补齐 `builtin_cast.rs:2833` `ast::If` 混合下推；更新 `govec_aggrules`/`govec_logicalrules_join`/`subquery_rewriter`/`govec_rewrite`/`govec_findbest`/`govec_optdriver`/`sbtest_results`/`null_misc`/`projection_elimination`；govec `cast` `ifbuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 未开始 |

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] P1-1 （D08.12）TIDB_DECODE_SQL_DIGESTS 的 digest 文本查询（需要对 statements_summary 的 SQLExecutor；infoschema reader D12.13 也用）：`NewSQLDigestTextRetriever`、`SQLDigestTextRetriever.RetrieveGlobal`、`SQLDigestTextRetriever.RetrieveLocal`、`SQLDigestTextRetriever.runFetchDigestQuery`、`SQLDigestTextRetriever.runMockQuery`、`SQLDigestTextRetriever.updateDigestInfo`
- [ ] P1-2 （D08.12）`PopRowFirstArg`：需要 ROW()（#882：`ROW()` 本身按 spec §8 移植后将解除此依赖，但 `PopRowFirstArg` 不在 #882 范围内，留待需要时再做）
- [ ] P1-3 （D08.1 T6e，Lucky 评审 #108）IF/IFNULL 的第三种 `ArgsFallback`（warning 基准在 `args[0]` 之后，回退时 `args[0]` 的 warning 出现两次）；守护测试（目前尚未在 `crates/expression` 建立，随 **MISC1b** 新建）：Go 中有 `fallbackEvalXxx` 的 30 个签名，已注册的都必须 `args_fallback != None`；`builtin_control.rs` 的 7 个函数仍归 D08.9，D08.9 第一批要覆盖 IF/IFNULL/CASE 的所有分支后再列入覆盖清单（#713：CASE WHEN 的 7 个签名注册为 `ArgsFallback::EveryArg`，`InferType4ControlFuncs` 及其 6 个辅助函数列入 tracker govec `casebuild` 的覆盖清单；IF/IFNULL 的第三种 `ArgsFallback::AfterFirstArg` 纳入 **MISC1b**）
- [ ] P1-4 （D08.2）`constant_fold.go` 的 `ifFoldHandler`、`ifNullFoldHandler`、`caseWhenHandler` 已移植（`constant_fold.rs`），IF / IFNULL / CASE WHEN 注册后由 govec 覆盖（#713：CASE WHEN 已注册；IF / IFNULL 纳入 **MISC1b**）

## 从 D08.3 继承

- [ ] D08.3-1 （D08.3 第 2 部分）`getSignatureByPB` 中本块签名的 70 个 pb code 是边界桩（`In{Int,Real,Decimal,String,Time,Duration}` 6 个已随 #712 移植，`CaseWhen{Int,Real,Decimal,String,Time,Duration,Json}` 7 个已随 #713 移植，`GetVar`/`SetVar` 2 个已随 #942 移植，剩 55 个，含 `InJson`）（`blocked-by`）：移植签名后重跑 `tools/expr-gen/gen_pb_sigs.py`，桩自动消失，govec `pushdown` 的 `pbexpr`/`pbraw` 记录随之逐条比对（D08.3 spec §6）；**MISC1b** 消除其中 **14 个** pb 桩（`4101–4114`，剩 41 个）。

## 本文所用 ID

见 [spec.md 文末 ID 定义](spec.md#本文所用-id)。
