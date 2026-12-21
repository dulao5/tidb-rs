# D06.3：tasks

状态截至 2026-12-21。Part 2 收口与 `#560` 详情见 [`part2-560-spec.md`](./part2-560-spec.md)。

| # | 任务 | 完成条件 | 状态 |
|---|---|---|---|
| T1 | tracker：`internal/testkit.go`、`updateAutoIDForExchangePartition` 划到 X | `func_blocks.tsv` 270 个 D06.3 函数 | 完成 |
| T2 | spec：范围、v1 不移植（负责人决定）、A3 设计（§5）、N11 钩子（§6） | 负责人确认 §5.6、§6 | §5.6 已确认（2026-11-14）；§6 等 N11 D7 |
| T3 | `sieve`、`context`、`error`、边界桩（`table`、`autoid`、`placement`） | 单元测试（sieve_test.go）通过 | 完成（PR 1a） |
| T4 | `infoschema_v2`：`Data`、`InfoSchemaV2`（PR 1a）、v2 builder 方法（PR 1b） | govec 回放一致 | 完成 |
| T5 | `builder`、`builder_misc`、`bundle_builder`（PR 1b）、`infoschema`（misc，PR 1a） | govec 回放一致 | 完成 |
| T6 | govec `infoschema` 领域与 Rust 回放（PR 1b），种子 1–8，反证 | 全部一致；豁免表理由合规 | 完成 |
| T7 | amd64 向量：取 tracker#73 的 CI artifact | x86_64 CI 通过 | 完成 |
| T8 | 第 2 部分：`InfoCache`（spec §10） | converge 16/16（含 `gc_old_version`） | 完成（`cache.rs` 16/16，含 `gc_old_version`） |
| T9 | 第 2 部分：Part 2 收口（S2）：`SessionTables`（10）、`SessionExtendedInfoSchema`（8 + 1 `X`）、5 个接口辅助函数、消除 2 个 `D06.3` 桩（`try_lock_mdl_inner`、`not_resident`）、更新 `govec` | `DetachTemporaryTableInfoSchema` 移入 `X` 后 converge 225/269 + 44 豁免，0 桩，写入 `blocks_done.tsv` | 进行中（`init` + `TableIsView` 已完成，合计 202/270；其余见 `part2-560-spec.md` S2） |
| T10 | 第 2 部分：混合集群测试、N11 表级检查（随 D06.5） | — | 未开始 |
| T11 | `#560`（`rs-native-opt`）：S1 700k 基准（含局部 Mode B 零 AST 键名校验开销）、S3 SIEVE/GC 停顿消除、S4 紧凑 A3 索引、S5 两阶段扫描（局部 Mode B + 全冷表入口严格解码/零吞 `1105`）与分批重载 | S1 前后数据达标且 `govec_infoschema` + §8.2 冷表回归全绿 | 规划完成（§9 #1 已定，见 `part2-560-spec.md` S1、S3–S5、§7.2.1） |
