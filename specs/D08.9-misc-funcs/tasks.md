# D08.9 控制流、信息、杂项函数（tasks）

本块做了 IN（工作项"LIKE 与 IN 表达式函数"，#712，见 [spec.md](spec.md)；IN 对 JSON / VECTOR 是边界桩）与 CASE WHEN（工作项"CASE WHEN 表达式函数"，#713，spec §7），以及 ROW 构造函数（#882，spec §8，spec 已起草待实现与验证）；其余函数尚未开工。下面是从其他块移交来的条目，正式开工时并入任务列表。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] P1-1 （D08.12）TIDB_DECODE_SQL_DIGESTS 的 digest 文本查询（需要对 statements_summary 的 SQLExecutor；infoschema reader D12.13 也用）：`NewSQLDigestTextRetriever`、`SQLDigestTextRetriever.RetrieveGlobal`、`SQLDigestTextRetriever.RetrieveLocal`、`SQLDigestTextRetriever.runFetchDigestQuery`、`SQLDigestTextRetriever.runMockQuery`、`SQLDigestTextRetriever.updateDigestInfo`
- [ ] P1-2 （D08.12）`PopRowFirstArg`：需要 ROW()（#882：`ROW()` 本身按 spec §8 移植后将解除此依赖，但 `PopRowFirstArg` 不在 #882 范围内，留待需要时再做）
- [ ] P1-3 （D08.1 T6e，Lucky 评审 #108）IF/IFNULL 的第三种 `ArgsFallback`（warning 基准在 `args[0]` 之后，回退时 `args[0]` 的 warning 出现两次）；守护测试：Go 中有 `fallbackEvalXxx` 的 30 个签名，已注册的都必须 `args_fallback != None`；`builtin_control.rs` 的 7 个函数仍归 D08.9，D08.9 第一批要覆盖 IF/IFNULL/CASE 的所有分支后再列入覆盖清单（#713：CASE WHEN 的 7 个签名注册为 `ArgsFallback::EveryArg`，`InferType4ControlFuncs` 及其 6 个辅助函数列入 tracker govec `casebuild` 的覆盖清单；IF/IFNULL 的第三种 `ArgsFallback` 仍待做）
- [ ] P1-4 （D08.2）`constant_fold.go` 的 `ifFoldHandler`、`ifNullFoldHandler`、`caseWhenHandler` 已移植（`constant_fold.rs`），IF / IFNULL / CASE WHEN 注册后由 govec 覆盖（#713：CASE WHEN 已注册，govec `casebuild` 中 `NewFunction` / `NewFunctionTryFold` 的记录经过 `caseWhenHandler`；IF / IFNULL 待注册）

## 从 D08.3 继承

- [ ] D08.3-1 （D08.3 第 2 部分）`getSignatureByPB` 中本块签名的 70 个 pb code 是边界桩（`In{Int,Real,Decimal,String,Time,Duration}` 6 个已随 #712 移植，`CaseWhen{Int,Real,Decimal,String,Time,Duration,Json}` 7 个已随 #713 移植，剩 57 个，含 `InJson`）（`blocked-by`）：移植签名后重跑 `tools/expr-gen/gen_pb_sigs.py`，桩自动消失，govec `pushdown` 的 `pbexpr`/`pbraw` 记录随之逐条比对（D08.3 spec §6）
