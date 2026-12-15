# D08.6 字符串函数（tasks）

本块已全部完成（418/418 函数、74/74 PB 桩清零，涵盖 LIKE #712、SUBSTRING #926、Wave 1 `STR1`–`STR4b` 与 Wave 2 `LPAD-RPAD`、`STR5a`–`STR6b`，见 [spec.md](spec.md)）。配套 `D08.9` 见 [specs/D08.9-misc-funcs/tasks.md](../D08.9-misc-funcs/tasks.md) 的 `MISC1a`/`MISC1b`。

**通用完成条件**：本切片范围内函数 `converge.py` 100%；重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 `distsql_builtin.rs` 对应 `D08.3-1` 桩并同步更新 `crates/expr-pushdown/src/distsql_builtin.rs:641`、`specs/D08.3-pushdown/spec.md` §6.1 及 `crates/planner/tests/govec_rewrite.rs:56` 等锁定计数（`govec_pushdown` 0 差异）；govec `cast` 领域追加独立函数族 op 与 `mathclone` 记录（覆盖多字符集/collation、NULL、非法 UTF-8、溢出），arm64 与来自 tracker CI 的 amd64 均 0 差异；本地 patched TiKV 混合集群 `ab integrationtest` 对照 Go v8.5.8 并报告 `unsupported → match` 增量；PR 与 tracker 分支同名，正文含 `PoC replaced:`、`External contract` 与文末 ID 定义；Lucky 评审、Maya 合并。

## Wave 1 任务表

| # | 任务 | 块 | integrationtest 语句数 | Go 函数数 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---:|---|---|---|---|
| STR1 | Concat 族：`CONCAT`、`CONCAT_WS`、`addBinFlag` + `SigExtra::MaxAllowedPacket` + `distsql_builtin.rs` `Ctor::MaxAllowedPacket` | D08.6、D08.3 | 158（含与 `MISC1a` 跨块 ~85） | 11 | — | none | 11 函数 `converge` 100%；消除 2 个 `D08.3-1` pb 桩（`7006/7007`）；提交 `CONCAT_WS` `vecEvalString` `max_allowed_packet` `upstream-pitfall`（`go-bug-fixed`）与裁定；govec `cast` `concatbuild`+`mathclone` 0 差异；更新 `session/src/tests.rs:5429` `PIPES_AS_CONCAT` 单测；实跑 `ab integrationtest` 报告增量 | 已完成（#973） |
| STR2 | Length & Hex 族：`LENGTH`/`OCTET_LENGTH`、`CHAR_LENGTH`/`CHARACTER_LENGTH`、`BIT_LENGTH`、`HEX`、`UNHEX` | D08.6、D08.3 | 253+（含 60 条 `length+use_index_merge` `EXPLAIN`） | 33 | — | none | 33 函数 `converge` 100%；消除 7 个 `D08.3-1` pb 桩（`7001/7005/7020/7021/7029/7062/7065`）；完成 `P1-3`（`ColumnSubstituteImpl` `#53730` `LENGTH` govec 覆盖）；更新 `govec_postprocess.rs:90-94` 锁定计数；govec `cast` `lenhexbuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#976） |
| STR3a | Case 族：`UPPER`/`UCASE`、`LOWER`/`LCASE` | D08.6、D08.3 | 67+ | 18 | — | none | 18 函数 `converge` 100%；消除 4 个 `D08.3-1` pb 桩（`7034/7063/7064/7066`）；覆盖 UTF-8/GBK/Latin1/binary 大小写映射；govec `cast` `casefoldbuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#977） |
| STR3b | Locate & Instr 族：`LOCATE`/`POSITION`、`INSTR` + `locateStringWithCollation`（`D08.12`） | D08.6、D08.12、D08.3 | 54+ | 27 | — | none | 27 函数（`D08.6` 26 + `D08.12` 1）`converge` 100%；完成 `P1-2` 并从 `cast_pending_d0812.go` 移除 `locateStringWithCollation`；消除 6 个 `D08.3-1` pb 桩（`7024/7025/7030–7033`）；提交 `LOCATE` `vecEvalInt` 忽略 collation 的 `upstream-pitfall`（`go-bug-fixed`）与裁定；govec `cast` `locatebuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#981） |
| STR4a | Base64 / Trim / Left / Right / Reverse / Quote 族：`FROM_BASE64`、`TO_BASE64`、`QUOTE`、`REVERSE`、`LEFT`、`RIGHT`、`TRIM`/`LTRIM`/`RTRIM` | D08.6、D08.3 | 65+ | 73 | STR1（`SigExtra::MaxAllowedPacket`） | none | 73 函数 `converge` 100%；消除 14 个 `D08.3-1` pb 桩（含 `FromBase64`/`ToBase64` `Ctor::MaxAllowedPacket`）；`constant_fold.rs:354` 补齐 `ToBase64` 常量折叠 `MaxBlobWidth` 归一；更新 `null_misc.rs:687,690`；govec `cast` `strutilbuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#994） |
| STR4b | Weight / Elt / Field / FindInSet / Format 族：`WEIGHT_STRING`、`ELT`、`FIELD`、`FIND_IN_SET`、`FORMAT` | D08.6、D08.3、D08.8 | 55+ | 42 | STR1（`SigExtra::MaxAllowedPacket`） | none | 42 函数（含 `_vec_generated.go` 6 个 `builtinField*Sig`）`converge` 100%；消除 7 个 `D08.3-1` pb 桩（`7009/7013–7018`）；补齐 `builtin_cast.rs:2883` `ast::Elt` 混合类型下推；更新 `null_misc.rs:688-689` 与 `rulings_pushdown.tsv:32`（`FieldString` 迁至 `tikv-oracle`）及 `copr_eval_oracle.rs:243-244`；提交 `FIND_IN_SET` `vecEvalInt` 缺 `break`（及若 govec 触发 `WeightString` 负数 `length` API panic）的 `upstream-pitfall`（`go-bug-fixed`）与裁定；govec `cast` `strlookupbuild`+`mathclone` 0 差异；实跑 `ab integrationtest` 报告增量 | 已完成（#995） |

## Wave 2 任务表（D08.6 收尾）

| # | 任务 | 块 | Go 函数数 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---|---|---|---|
| LPAD-RPAD | `LPAD`、`RPAD`（UTF8 + binary，含 `#1021` `R77`） | D08.6、D08.3 | 19 | STR1 | none | 19 函数 `converge` 100%；消除 4 个 `D08.3-1` pb 桩（`7035/7036/7049/7050`）；`govec` `cast` `lpadbuild`+`lpadclone` 0 差异 | 已完成（#1119） |
| STR5a | `ASCII`、`ORD`、`BIN`、`OCT`、`CHAR`、`SPACE`、`REPEAT`、`REPLACE`、`SUBSTRING_INDEX` | D08.6、D08.3 | 52 | STR1 | none | 52 函数 `converge` 100%；消除 10 个 `D08.3-1` pb 桩（`7002–7004/7038–7040/7043–7044/7051/7057`）；`govec` `cast` `str5abuild`+`str5aclone` arm64/amd64 0 差异；`copr_eval_oracle` 覆盖 `ASCII`/`Replace`/`Space` | 已完成（#1126） |
| STR5b | `INSERT`、`EXPORT_SET`、`MAKE_SET`、`STRCMP`、`TRANSLATE`、`CONVERT`、`LOAD_FILE` | D08.6、D08.3 | 54 | STR1 | none | 54 函数 `converge` 100%；消除 8 个 `D08.3-1` pb 桩（`7008/7010–7012/7022–7023/7037/7052`）；关闭 `R3` `Strcmp unported` 并补齐 `copr_eval_oracle`；登记 `R78`（#1130 `EXPORT_SET` bit 63）与 `R79`（#1132 `TRANSLATE` 空 chunk 向量 panic）；`LOAD_FILE` 严格对齐 Go v8.5.8 无条件返回 NULL 语义；收口 `builtinStringIsNullSig` 向量豁免 | 已完成（#1133） |
| STR6a | `ILIKE` + `P1-1` (`builtin_func_param.go`) + `P1-4` (`builtinFuncCache`) + `REGEXP`/`REGEXP_LIKE`/`REGEXP_SUBSTR`/`REGEXP_INSTR` | D08.6、D08.2、D08.3 | 49+8 | `gostd::regexp`（#1137） | none | 49 个 `D08.6` + 8 个 `D08.2` 函数 `converge` 100%；消除 6 个 `D08.3-1` pb 桩（`IlikeSig`/`RegexpSig`/`RegexpUTF8Sig`/`RegexpLikeSig`/`RegexpSubstrSig`/`RegexpInStrSig`）及 `govec_rewrite` 最后 8 条 `D08.6` 阻塞；登记 `R80`（#1136 `REGEXP_INSTR` 空串 `pos` 越界检查）与 `R81`（#1139 `ILIKE` `ilikeWithMemorization` `MergeNulls(nil)` panic）；`govec` `cast` `str6abuild`+`str6aclone` arm64/amd64 0 差异 | 已完成（#1140） |
| STR6b | `REGEXP_REPLACE` + `D08.6` 整块收口 | D08.6、D08.3 | 16 | STR6a | none | 剩余 16 函数 `converge` 100%；补录 #926 `SUBSTRING`/`SetBinFlagOrBinStr` 18 行到 `part_funcs.tsv`；清零最后一个 `D08.6` PB 桩（`RegexpReplaceSig`）与 `stubs.tsv` `D08.6` 行；登记 `R82`（#1141 `REGEXP_REPLACE` 未命中可选捕获组返回 `1139` 对齐 TiKV）；登记 `blocks_done.tsv`（418/418） | 已完成 |

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D08.2 T9）`builtin_func_param.go`（REGEXP_* / ILIKE 的参数辅助）：`funcParam.setStrVal`、`funcParam.setIntVal`、`funcParam.setCol`、`funcParam.getCol`、`funcParam.getStringVal`、`funcParam.getIntVal`、`buildStringParam`、`buildIntParam`（纳入 **STR6a**，`crates/expression/src/builtin_regexp.rs`，govec `cast` `str6abuild` 覆盖）
- [x] P1-2 （D08.12）`locateStringWithCollation`：LOCATE / INSTR 的按 collation 查找（纳入 **STR3b**，`crates/expression/src/util.rs::locate_string_with_collation`，已从 tracker `cast_pending_d0812.go` 移除）
- [x] P1-3 （D08.2 T8d）govec 配方覆盖 `ColumnSubstituteImpl` 的 #53730 `LENGTH` 分支（替换进 `LENGTH(col)` 的参数时检查 collation/类型），纳入 **STR2**（govec `cast` `cprop` 源 `len53730`）
- [x] P1-4 （D08.1 T6c (b)）第一个带状态的签名（LIKE / REGEXP 的 `builtinFuncCache`）按 D08.1 spec §3.5 对照 Go 的 `Clone`；`builtinFuncCache.getCache` / `getOrInitCache` 随这些函数族进入 govec 覆盖清单
  - LIKE 已对照（#712）：Go 的 `Clone` 不复制 `patternCache`；tidb-rs 的 LIKE 不缓存 pattern（spec §2.1），govec `mathclone`（来源 `likeinclone`）克隆后交替求值。
  - ILIKE / REGEXP 已在 **STR6a** 对照：`SigExtra::RegexpCache(BuiltinFuncCache<RegexpMemorizedSig>)` 的 `Clone` 重置为空缓存（匹配 Go `Clone` 构造新 `builtinFuncCache`），govec `cast` `str6aclone`（30 条记录）克隆后交替求值覆盖 `builtinFuncCache.getCache` / `getOrInitCache`。

## 从 D08.3 继承

- [x] D08.3-1 （D08.3 第 2 部分）`getSignatureByPB` 中本块签名的 74 个 pb code 是边界桩（`LikeSig` 已随 #712 移植，`Substring{2,3}Args{,UTF8}` 4 个签名已随 #926 移植，剩 69 个）（`blocked-by`）：移植签名后重跑 `tools/expr-gen/gen_pb_sigs.py`，桩自动消失，govec `pushdown` 的 `pbexpr`/`pbraw` 记录随之逐条比对（D08.3 spec §6）；`maxAllowedPacket` 的 12 个签名（`Ctor::MaxAllowedPacket`，加上对应的 `SigExtra::MaxAllowedPacket`）在 **STR1** 接通基础路径，Wave 1 共计消除其中 **40 个** pb 桩（`STR1` 2 + `STR2` 7 + `STR3a` 4 + `STR3b` 6 + `STR4a` 14 + `STR4b` 7），`LPAD`/`RPAD`（`#1021`）消除 4 个（`7035/7036/7049/7050`），`STR5a` 消除 10 个（`7002–7004/7038–7040/7043–7044/7051/7057`），`STR5b` 消除 8 个（`7008/7010–7012/7022–7023/7037/7052`），`STR6a`（`#1140`）消除 6 个（`IlikeSig`/`RegexpSig`/`RegexpUTF8Sig`/`RegexpLikeSig`/`RegexpSubstrSig`/`RegexpInStrSig`），`STR6b` 消除最后 1 个（`RegexpReplaceSig`），`D08.6` 全部 74 个 PB 桩已清零。

## 本文所用 ID

见 [spec.md 文末 ID 定义](spec.md#本文所用-id)。
