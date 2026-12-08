# D08.6 字符串函数（tasks）

本块已完成 LIKE（#712）和 SUBSTRING / SUBSTR / MID（见 [spec.md](spec.md)）；其余函数尚未开工。下面是从其他块移交来的条目，正式开工时并入任务列表。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] P1-1 （D08.2 T9）`builtin_func_param.go`（REGEXP_* / ILIKE 的参数辅助）：`funcParam.setStrVal`、`funcParam.setIntVal`、`funcParam.setCol`、`funcParam.getCol`、`funcParam.getStringVal`、`funcParam.getIntVal`、`buildStringParam`、`buildIntParam`
- [ ] P1-2 （D08.12）`locateStringWithCollation`：LOCATE / INSTR 的按 collation 查找
- [ ] P1-3 （D08.2 T8d）govec 配方覆盖 `ColumnSubstituteImpl` 的 #53730 `LENGTH` 分支（替换进 `LENGTH(col)` 的参数时检查 collation/类型），LENGTH 移植后加
- [ ] P1-4 （D08.1 T6c (b)）第一个带状态的签名（LIKE / REGEXP 的 `builtinFuncCache`）按 D08.1 spec §3.5 对照 Go 的 `Clone`；`builtinFuncCache.getCache` / `getOrInitCache` 随这些函数族进入 govec 覆盖清单
  - LIKE 已对照（#712）：Go 的 `Clone` 不复制 `patternCache`；tidb-rs 的 LIKE 不缓存 pattern（spec §2.1），govec `mathclone`（来源 `likeinclone`）克隆后交替求值。`builtinFuncCache` 的 govec 覆盖留给 ILIKE / REGEXP。

## 从 D08.3 继承

- [ ] D08.3-1 （D08.3 第 2 部分）`getSignatureByPB` 中本块签名的 74 个 pb code 是边界桩（`LikeSig` 已随 #712 移植，`Substring{2,3}Args{,UTF8}` 4 个签名已移植，剩 69 个）（`blocked-by`）：移植签名后重跑 `tools/expr-gen/gen_pb_sigs.py`，桩自动消失，govec `pushdown` 的 `pbexpr`/`pbraw` 记录随之逐条比对（D08.3 spec §6）；`maxAllowedPacket` 的 12 个签名（`Ctor::MaxAllowedPacket`，加上对应的 `SigExtra`）需在 `distsql_builtin.rs` 中补上
