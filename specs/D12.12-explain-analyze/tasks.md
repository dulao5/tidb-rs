# D12.12 EXPLAIN ANALYZE：tasks

状态截至 2026-12-07：[spec.md](spec.md) 待评审；§9.1 两项待负责人决定。跟踪：#561。

**通用完成条件**（同 VS-Join tasks.md）：converge 达到 100%（`--block D12.12` / `--block D10.1`，函数见 spec §4）；边界桩在 tracker `data/stubs.tsv` 登记，桩棘轮按规则更新；CI 全绿；PR 正文写明 `PoC replaced:`、`External contract`（EXPLAIN 输出属于可观测性）与文末 ID 定义；一位审查者在最新 head 上 Approve，由 Maya 合并；让语句从回退变为新栈执行的 PR（EA5），合并前由维护者在本地 playground 跑完 `tools/ab` 并贴出结果。

| # | 任务 | 块 | Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|--:|---|---|---|---|
| EA0 | Go 基线：Go v8.5.8 对 spec §4.4 语句清单的 `EXPLAIN ANALYZE`（默认、`brief`、`verbose`、`tidb_json`）各跑 3 次（语句清单要同时覆盖只有 1 个 cop 任务与多个 cop 任务的情况：Go 在 1 个任务时输出 `proc_keys`，多个时输出 `max_proc_keys` / `p95_proc_keys`），存入 `specs/D12.12-explain-analyze/go-output/` | — | — | — | none | 文件入库；spec §5.2 的"Go 稳定"判定可以从中算出 | 完成（20 条语句 × 4 种格式 × 3 次；共享 playground 的 Go 开着 coprocessor cache，主比较要求的关闭 cache 一轮未做） |
| EA1 | 语句与输出：`buildExplain` 的 ANALYZE 分支、`ExplainExec`（`Open` / `Close` / `Next` / `executeAnalyzeExec` / `generateExplainInfo`）、`getRuntimeInfo(Str)`、`prepareOperatorInfo(ForJSONFormat)` 与 `RenderResult` 的 ANALYZE 路径；RU 按 spec §9.1 决定 1；内存调试模式与 `true_card_cost` 留 `blocked` | D12.12、D10.1 | 约 250 | spec §9.1 决定 1 | none | spec §7 的单测；govec `explain` 领域新记录 `analyze` 0 diff（arm64 本地，amd64 来自 tracker CI）；删除 `common_plans.rs` 3 个 `blocked("D12.12", …)` 与 `explain.rs` 的 ANALYZE 桩 | 实现完成待评审（govec `analyze` 62 条 arm64 0 diff，amd64 待 tracker CI；函数表 `functions.tsv` 第 EA1 项） |
| EA2 | cop 请求的 RPC 与 backoff 统计：client-rust fork（RPC 记录钩子、公开 backoff 读取）+ client-go `RegionRequestRuntimeStats` / `RequestErrorStats` 的依赖移植、`collectKVClientRuntimeStats`、`collectUnconsumedCopRuntimeStats`、`GetBackoffTimes` / `GetBackoffSleepMS`、`selectResultRuntimeStats` 的 `req_stat` | D07.2、D07.3、D14.0（依赖移植） | 约 180 + fork | fork PR 与 rev 升级 | none | govec `execdetails` 新记录 0 diff；EA4 比较中撤销 `rpc_info` / `backoff` 豁免与相应裁定 | 未开始 |
| EA3 | 点查 / 批量点查快照统计：fork（快照请求交出 exec details、RPC、backoff）+ client-go `SnapshotRuntimeStats` 与 `KVSnapshot` 合并函数，替换 `glue::SnapshotRuntimeStats` | D10.8、D12.1、D14.0（依赖移植） | 约 140 + fork | 与 EA2 同一个 fork PR | none | govec `execdetails` 新记录 0 diff；撤销点查一行的豁免与相应裁定 | 未开始 |
| EA4 | `tools/ab` 的 EXPLAIN ANALYZE 比较（spec §5）与语句清单（spec §4.4） | —（新工具代码） | — | EA0 | none | 对 Go 自比较（A = B = Go）全部判为一致；对注入的差异（改一个键名、改 actRows、少一个键）判为不一致 | 未开始 |
| EA5 | 路由：`precheck.rs` 放开 `EXPLAIN ANALYZE <SELECT>`；逐个算子核对 plan id / 执行器 id / cop id / tracker label；会话测试 | glue（router） | — | EA1、EA4 | none（原型只答 1235） | spec §7 的会话测试；`tools/ab` 按 spec §5 无不一致（豁免以裁定为准）；并排输出贴到 #561 | 未开始 |
