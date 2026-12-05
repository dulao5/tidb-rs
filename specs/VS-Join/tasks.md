# VS-Join：tasks

状态截至 2026-12-05：[plan.md](plan.md) 待评审；§9.1 两项负责人已批复（均选 A）。逐函数清单见 [functions.tsv](functions.tsv)。

**通用完成条件**（下表不再重复，同 VS2 tasks.md）：
- 所含函数 `scripts/converge.py --block <块> --part specs/VS-Join/functions.tsv --item <工作项>` 达到 100%；
- 工作项开工时在 tracker 登记它的部分，登记前确认 `wip_open_blocks` + 本项新增 ≤ 15（plan §7.1）；
- 边界桩在 tracker `data/stubs.tsv` 登记并写明 `note`，桩棘轮按规则更新；
- CI 全绿；PR 正文写明 `PoC replaced:`（规则 13）、`External contract`（如触及）与文末 ID 定义；
- 一位审查者（Lucky 或 Lydia）在最新 head 上 Approve，由 Maya 合并；
- 让新语句从回退变为新栈执行的 PR，合并前在本地 `tiup playground v8.5.8` + 补丁 TiKV 上跑完 `tools/ab` 并把结果（含 commit hash）贴进 PR 评论。

## 第一期（VS-Join-1）：TPC-C 读查询的 join 与批量点查、TPC-H Q3

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| VSJ-00 | 集群确认：Go v8.5.8 对 TPC-C 读查询与 TPC-H Q3/Q5/Q7/Q8/Q9/Q10/Q12/Q14/Q19 的 `EXPLAIN`（`ANALYZE` 后），存入 `specs/VS-Join/plans/` | — | — | — | none | 计划文件入库；plan §1.1 的 [推断] 项逐条确认或修正 | 完成（`plans/`，全部与推断一致） |
| VSJ-01 | join 的逻辑优化方法（D09.3 第 B 部分）、外连接转内连接、join 基数估算 | D09.3、D09.7、D09.8、D09.11、D10.2、D10.6 | 24 / 845 | — | none | `logicalrules` govec 覆盖 join 的谓词下推 / 常量传播 / 外连接转内连接 / 列裁剪 / TopN 下推；`cardinality` 覆盖 `EstimateFullJoinRowCount`；删除 `logical_join.rs` 6 个桩与 `optimizer.rs` `CONVERT_OUTER_TO_INNER_JOIN` 桩；去掉 govec `findbest` / `postprocess` 的 `join_rules` 屏蔽（VSJ-03 加的，在此之前 join 向量都不跑谓词下推与列裁剪），重新生成并 0 diff | 已实现，待评审（#710；spec `specs/D09.3-join-build/spec.md` §10；converge D09.3 11/11、D09.7 1/1、D09.8 7/7、D09.11 2/2、D10.2 1/1、D10.6 2/2（#732 已移植）；govec `logicalrules` 新增 `join` 记录，本地生成 910 条，895 条与 Go 相同、15 条停在 IFNULL 边界 D08.9，等 tracker CI 生成的向量入库；已合入 VSJ-03（物理 join），去掉 `findbest` / `postprocess` 的 `join_rules` 屏蔽，这两个领域的 join 向量等 tracker CI 重新生成；带索引的 join 现在停在 index join 候选的边界 D10.3（`tryToGetIndexJoin`，VSJ-05a）） |
| VSJ-02 | join 重排新框架（`joinorder/`）、`OuterJoinEliminator`、跨 join 聚合下推（D09.9 第 2 部分） | D09.10、D09.9、D00.3 | 112 / 2,457 | VSJ-01 | none | 新 govec 领域 `joinreorder`（2–8 表链 / 星形 / 带环、外连接阻断、`STRAIGHT_JOIN`、`LEADING`、放弃重排分支及其日志）；删除 `optimizer.rs` 两个重排 / 消除桩、`rule_aggregation_push_down.rs` 与 `rule_max_min_eliminate.rs` 的 `blocked-by:D09.3` 桩；旧框架与 DP 留 `blocked` 桩 | 已实现，待评审（spec `specs/D09.10-join-reorder/spec.md`；converge D09.10 75/75、D09.9 9/9、D00.3 28/28；govec `joinreorder` 507 条，503 条与 Go 相同、4 条停在边界 `X` / `D13.3`；旧框架与派生表 LEADING 留 `blocked`，新框架的 DP 已移植（spec §10.2 第 2 条）） |
| VSJ-03 | 物理 `HashJoin` / `MergeJoin` 计划、代价 v2、`ResolveIndices`、D09.3 第 E 部分 | D09.0、D09.3、D10.1、D10.3、D10.5、D10.9 | 43 / 1,060（含从 VSJ-05a 移来的 3 个，spec §3.2） | VSJ-02 | none | `physops` / `findbest` / `costver2` / `postprocess` govec 新增 join 用例且 0 diff；删除 `logical_join.rs` 的整函数桩 `exhaust_physical_plans`，index join 边界收窄到 `tryToGetIndexJoin`（plan §4.1 规则 a，2026-12-05 修改；spec §4.4） | 已实现，待评审（spec `specs/D10.3-physical-join/spec.md`；converge D09.0 4/4、D09.3 2/2、D10.1 16/16、D10.3 16/16、D10.5 2/2、D10.9 3/3；govec `physops` `exhaust_join` 1500、`costver2` `join` 600、`findbest` +51、`postprocess` +726，全部 0 diff；整函数桩换成 `tryToGetIndexJoin` 的边界桩，能证明 index join 候选为空时照 Go 返回空（spec §4.4、§10.2 第 1 条，对规则 a 的修改提议）） |
| VSJ-05a | IndexJoin / IndexHashJoin / IndexMergeJoin 计划部分（`index_join_path.go`、`tryToGetIndexJoin`、`constructIndex*`、代价、`ResolveIndices`），计划缓存的 index join 区间重建 | D10.1、D10.2、D10.3、D10.5、D10.9、D09.0 | 65 / 2,157（`ResolveCorrelatedColumns` 移到 VSJ-05b，D10.3 物理 join spec §11.10） | VSJ-03 | none | govec 覆盖 index join 内侧单表 / Selection / Projection / Agg 形态；删除 `find_best_task.rs` `child_req_prop`、`plan.rs` IndexJoin 分支、`plan_cache_rebuild.rs` `update_range` 桩，以及 `exhaust_physical_plans.rs` 的 `try_to_get_index_join` 边界桩与 `index_join_candidates_provably_empty`（D10.3 物理 join spec §4.4） | 已实现，待评审（spec `specs/D10.3-physical-join/spec.md` §11；converge D09.0 3/3、D10.1 8/8、D10.2 24/24、D10.3 23/24、D10.5 5/5、D10.9 1/1，其余 1 个为登记过的桩；合入 VSJ-01 后去掉 `JoinRules`，govec `findbest` +396（内连接、semi / anti、常量前缀加区间、`IN` 列表、前缀索引、嵌套聚合；index join 113、index hash join 74、index merge join 51 个节点）、`postprocess` +475，比较的记录全部 0 diff，semi / anti 与 `IN` 列表记录停在 D09.6 / D08.9；#752 的 9 条查询已加回；评审第 1 轮：计划缓存重建与扫描比例剪枝的单元测试（变异验证）、阻塞与内存错误向上传、DataSource 的 nil 属性减 `nth_plan` 计数；删除 `child_req_prop`、`plan.rs` IndexJoin 分支、`update_range`、`try_to_get_index_join` 边界桩与 `index_join_candidates_provably_empty`，新增 `construct_inner_union_scan`（D09.8）与 `restore2_join_hint`（D13.3）桩，棘轮合入 main 后 283 → 280；`resolve_correlated_columns` 桩保留，归 VSJ-05b（spec §11.10 第 1 条）） |
| VSJ-04 | HashJoin v1 执行器：`HashJoinCore` + worker 外壳、`joiner`、哈希表、行容器内存部分、`buildHashJoin` | D12.6、D01.10、D00.3 | 140 / 2,478 | VSJ-03、VSJ-05a | 原型多表 join 执行路径（在 VSJ-07 放开路由时替换） | Core 单测覆盖五种连接类型（inner、left / right outer、semi、anti semi）、空表、NULL 键、重复键、`UseOuterToBuild`、内存超额；外壳测试覆盖出错 / 取消 / `Close` 顺序；v2 与落盘动作留 `blocked` 桩 | 实现完成，PR 待审（#733；spec `specs/D12.6-hash-join/spec.md`；`buildHashJoin` 留 `blocked-by:D10.1` 桩，等 VSJ-03） |
| VSJ-05b | IndexLookUpJoin / IndexHashJoin 执行器（Core + 外壳）、`dataReaderBuilder.*ForIndexJoin`、`buildRangesForIndexJoin`、`mvmap`，以及从 VSJ-05a 移来的 `PhysicalTableScan.ResolveCorrelatedColumns`（删除 `physical_plans.rs` `resolve_correlated_columns` 桩） | D12.7、D12.1、D00.3、D10.1 | 77 / 2,289（含从 VSJ-06 移来的 `dedupHandles`：唯一调用方是 index join 的读表构造） | VSJ-04、VSJ-05a | 同上 | Core 单测覆盖有序 / 无序结果模式、内侧多形态；IndexMergeJoin 执行器留 `blocked` 桩 | 完成（#769 834e1570 已合入，tracker#194 00ece272；issue #761；spec `specs/D12.7-index-join-exec/spec.md`；converge D12.7 64/64（其余 25 个为 `X`）、D00.3 11/11、D12.1 1/1、D10.1 1/1；Core + 外壳：`IndexLookUpJoin`、`IndexNestedLoopHashJoin`（有序 / 无序）、内侧读表构造、`mvmap`，删除 `resolve_correlated_columns` 桩；新增登记过的桩：`buildIndexLookUpMergeJoin`（D12.7）、`buildHashJoinV2`（D12.6）、`buildUnionScanForIndexJoin`（X）、分区内侧与全局索引 4 处（D09.12），棘轮 executor 99 → 107、planner 280 → 279；单测 12 个执行器测试 + builder 5 个（含移植的 Go 单测）+ `SubstituteCorCol2Constant` / `ResolveCorrelatedColumns` 各 1 个；VSJ-05a 评审后续：govec `findbest` +85（2922 → 3007，arm64 回放 0 差异，`OR` 记录停在 D10.7），D10.3 spec §11.6 写明"覆盖全部索引列、没有 join key"的出口 SQL 能走到；会话层仍走不到 index join（伪统计信息下选 MergeJoin），端到端等 VSJ-07；后续 #770：`IndexLookUpJoin` 中被外侧过滤拒绝的外侧行算作未匹配，与 index hash join 相同，裁定 R53 待负责人批准，D12.7 spec §6 第 14 条） |
| VSJ-06 | BatchPointGet 计划与执行器 | D10.8、D10.2、D10.5、D09.0、D12.1 | 33 / 1,201（`dedupHandles` 移到 VSJ-05b：唯一调用方是 index join 的读表构造） | — | 原型 `IN (...)` 批量点查路径 | `pointget` govec 覆盖快速计划与一般路径；删除 `point_get_plan.rs` `try_where_in2_batch_point_get`、`find_best_task.rs` `convert_candidates`、`builder.rs` BatchPointGet 桩；`tools/ab tpcc` 中 NewOrder 的 `item` / `stock` 读走新栈 | 已实现，待评审（spec `specs/D10.8-point-get/spec.md` §9、`specs/D12.1-read-executors/spec.md` §16；converge D10.8 24/24、D09.0 1/1、D10.2 1/1、D10.5 1/1、D12.1 6/6；govec `fastplan` 原 D10.8 的 14 条中 13 条与 Go 相同、1 条停在 D10.9（trace），`findbest` / `postprocess` 去掉 D10.8 的固定差异后 0 diff；批量点查新字段的向量待 tracker CI 重新生成后提交；`tools/ab tpcc` 由维护者合入后运行） |
| VSJ-07 | join 与 BatchPointGet 的 EXPLAIN；路由器放开 `JOIN`（plan §4.1 规则 b） | D09.3、D10.8、D10.9 | 16 / 284 | VSJ-04、VSJ-05b、VSJ-06 | 原型多表 join 执行路径 | 删除 `logical_join.rs` `explain_info` 桩；`precheck.rs` `single_table()` 放开 `JOIN`；第一期验收（plan §6.2）全部通过；第一期收口（plan §7.3） | 待开始 |

## 第二期（VS-Join-2）：TPC-H Q5、Q7、Q8、Q9、Q10、Q12、Q14、Q19

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| VSJ-10 | 表达式函数：`LIKE`、`EXTRACT`、`DATE_ADD/SUB` 全族、`CASE`、`IN` | D08.6、D08.7、D08.9 | 152 / 4,003 | VSJ-03、VSJ-05a、VSJ-06 合入（在途上限，plan §7.1） | none | 每个函数类 govec 0 diff 并加入 `PORTED_FUNCTION_CLASSES`；可按函数类拆多个 PR | 待开始 |
| VSJ-11 | MergeJoin 执行器（Q12） | D12.8 | 12 / 395 | VSJ-04 | none | 单测覆盖内外侧分组、NULL 键、外连接 | 待开始 |
| VSJ-12 | 路由器放开派生表；第二期验收与收口 | glue（router） | — | VSJ-10、VSJ-11 | 原型派生表路径 | plan §6.3 | 待开始 |
| VSJ-09 | join hint 告警、`popTableHints`；Stock-Level 带 hint 版 | D13.3 | 7 / 87 | D02.2 hint 语法、VSJ-05b | none | Stock-Level 带 hint 版 `tools/ab tpcc` 0 mismatch | 等 D02.2 |

## 移交（plan §9.1 决定 1，已批复）

| # | 任务 | 去向 |
|---|---|---|
| VSJ-08 | 子查询改写成的 semi / anti / outer join（Q2、Q11、Q17、Q18、Q21），66 个函数 / 1,722 行 | `VS-Subquery` |
