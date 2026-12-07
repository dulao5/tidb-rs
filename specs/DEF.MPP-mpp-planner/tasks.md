# DEF.MPP TiFlash / MPP 的规划器（第 1 步）：tasks

状态截至 2026-12-07：[spec.md](spec.md) 已评审；§9.1 两项负责人已决定（都选 A）。跟踪：#852。

**通用完成条件**（同 D12.12 tasks.md）：converge 对涉及的每个块达到 100%（`--part specs/DEF.MPP-mpp-planner/functions.tsv --item MPn`）；边界桩在 tracker `data/stubs.tsv` 登记，桩棘轮按 plan §2 更新；govec 新记录 arm64 / amd64 0 差异（amd64 来自 tracker CI）；CI 全绿；PR 正文写明 `PoC replaced:`、External contract（EXPLAIN 输出属于可观测性；MP5 还有对 TiFlash 的 diagnostics 调用）与文末 ID 定义；一位审查者在最新 head 上 Approve，由 Maya 合并；每周 `tiflash` 部分的 `not_new_stack` 不升、`explain_equal` 不降。

| # | 任务 | 块 | 函数 / Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| MP0 | 对照工具：每周 `tiflash` 部分的 `EXPLAIN` 比较与 `explain_equal` ratchet；govec 生成器的 `"tiflash"` 记录选项与固定 stream count（spec §6） | —（工具） | — | — | none | Go 对 Go 全部一致；第一次运行记下现状 | 未开始 |
| MP1 | exchange 算子、`ExchangeReceiver` 代价、`kv/mpp.go` 名字转换（spec §3.2） | D09.0、D10.1、D10.5、D10.9、DEF.MPP | 17 / 180 | MP0（govec 选项） | none | spec §5 MP1 | 未开始 |
| MP2 | TiFlash 扫描变任务、`MppTask` 转根任务、exchange enforcer；执行检查（spec §4）；R62 说明改写 | D09.0、D10.1、D10.2 | 6 / 129 | MP1；spec §9.1 决定 1 | none | spec §5 MP2；删除 4 个 D10.1 桩 | 未开始 |
| MP3 | MPP join（spec §3.4） | D10.1、D10.3 | 13 / 564 | MP2 | none | spec §5 MP3；删除 3 个桩 | 未开始 |
| MP4 | MPP agg（spec §3.4） | D10.1 | 4 / 394 | MP2 | none | spec §5 MP4；删除 1 个桩 | 未开始 |
| MP5 | fine-grained shuffle（含 D06.6 的 5 个函数）、late materialization | D06.6、D09.13、DEF.MPP | 19 / 613 | MP3、MP4 | none | spec §5 MP5：第 1 步完成条件（spec §9.1 决定 2） | 未开始 |
| MP6 | runtime filter | DEF.MPP | 12 / 300 | MP3 | none | spec §5 MP6 | 未开始 |
| MP7 | fragment 切分、MPP 算子 `ToPB` | D10.9、DEF.MPP | 13 / 478 | MP3、MP6 | none | spec §5 MP7 | 未开始 |
| MP8 | 窗口 / UnionAll / Expand / CTE 的 MPP 分支 | D10.1、D10.3 | 3 / 139 + 条件部分 | 那些算子的移植（spec §3.7） | none | 随前提算子的 PR | 未开始 |
| — | D10.7：`generateIndexMergePath` 在没有可用 index merge 时的出口（TPC-H Q7、Q19 的前提，spec §7 风险 3） | D10.7 | 待定 | — | none | 单独的任务与 spec | 未开始 |

## 本文所用 ID

- DEF.MPP：TiFlash / MPP 块；MP0–MP8：spec §5 的部分；R62：TiFlash 边界的 TiKV 重新规划这一临时裁定
- D06.6：infoschema 内存表与 cluster 表；D09.0：planbuilder 与计划初始化；D09.13：优化器驱动与后处理；D10.1：物理算子与 task；D10.2：FindBestTask 与访问路径；D10.3：物理实现的枚举；D10.5：代价模型 v2；D10.7：IndexMerge 路径；D10.9：后处理；D12.12：EXPLAIN ANALYZE
