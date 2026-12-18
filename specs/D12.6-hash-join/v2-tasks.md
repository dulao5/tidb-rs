# D12.6 hash join v2：tasks

状态截至 2026-12-18。范围、依赖与测试见 [v2-spec.md](./v2-spec.md) §6；本表只记进度。排期待负责人按 spec §9.1 第 1 条决定（建议：Part 0 现在做，其余排在 D01.10 主线 A 与 v1 性能工作之后）。

| Part | 内容 | 估计行数（非测试） | 依赖 | 消除的桩（`stubs.tsv`） | 状态 |
|---|---|--:|---|--:|---|
| 0 | `CanUseHashJoinV2`、`IsHashJoinV2Supported`；`build_hash_join` 的 v2 分支照 Go 的三个条件（只对 `SET_VAR` hint 路径可见；会话 / 全局级 `SET` 在 strict 下仍被原型的系统变量白名单挡住，等 D12.12 的 sysvar-SET 工作，不改 `crates/poc`；E2E 只用 hint） | ~150 | 无（会话级 `SET` 依赖 D12.12 sysvar-SET） | 0 | 未开始 |
| 1 | 行布局元数据、行表段、`RowRef`（`join_table_meta.go`、`join_row_table.go`、`tagged_ptr.go`）；govec `hashjoin_meta` | ~750 | Part 0 | 0 | 未开始 |
| 2 | 行表构建与分区哈希表（`row_table_builder.go`、`hash_table_v2.go`、`hashTableContext`）；govec `hashjoin_rowtable` | ~1000 | Part 1 | 0 | 未开始 |
| 3 | 探测基础与 inner join（`base_join_probe.go`、`inner_join_probe.go`） | ~950 | Part 2 | 0 | 未开始 |
| 4 | outer join 探测与扫描未匹配行（`outer_join_probe.go`） | ~550 | Part 3 | 0 | 未开始 |
| 5 | 外壳 `HashJoinV2Exec` 与 `hashJoinRuntimeStatsV2` | ~1100 | Part 4 | 0 | 未开始 |
| 6 | `buildHashJoinV2`、`extractUsedColumnsInJoinOtherCondition`、`collectColumnIndexFromExpr`；strict E2E | ~350 | Part 5；spec §9.1 第 2 条 | 3 | 未开始 |
| 7a | 落盘动作、选择、建表侧写盘 | ~950 | Part 6；D01.10 Part 1、Part 2、§3.4（1）的非阻塞辅助 | 2 | 未开始 |
| 7b | 探测侧落盘与恢复轮次 | ~900 | Part 7a | 0 | 未开始 |
| 8（可选） | 超越 Go 的内核优化（实现例外，另写例外 spec） | 另定 | 负责人确认；Part 6 的基准 | — | 未立项 |
