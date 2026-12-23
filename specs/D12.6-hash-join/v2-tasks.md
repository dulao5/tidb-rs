# D12.6 hash join v2 与落盘：tasks

状态截至 2026-12-23。设计、依赖、零 `Arc` 争用约束与测试计划见 [v2-spec.md](./v2-spec.md) §4–§7；本表追踪 5 个可独立合入 PR 的切片进度。评审：Lucky。

| 切片 | 内容 | 估计非测试行数 | 依赖 | 消除的桩（`stubs.tsv`） | 状态 |
|---|---|--:|---|--:|---|
| Part 0 | `CanUseHashJoinV2`、`IsHashJoinV2Supported`、`build_hash_join` 三条件判定 | ~150 | 无 | 0（缩小桩范围） | 已合入（`#1223` / `c9e4c2a3`） |
| **S1** | 行表布局、安全 `RowRef`、`JoinTableMeta`、`RowTable`、`RowTableBuilder`（非恢复）、`HashTableV2`、`HashTableContext`；govec `hashjoin_meta` & `hashjoin_rowtable`；B4 `RowRef` 微基准 | ~1,400 | Part 0 | 0 | 待规格批准 |
| **S2** | `BaseJoinProbe`、`InnerJoinProbe`、`OuterJoinProbe`（内外建表）、`HashJoinCtxV2` 核心；零 `Arc` 争用与预计算列映射；proptest 对照 Rust v1 Core | ~1,300 | S1 | 0 | 待 S1 |
| **S3** | `HashJoinV2Exec` 并发外壳、`HashJoinRuntimeStatsV2`、`builder.rs`（拓宽 `build_hash_join`、`build_hash_join_v2`、`extract_used_columns_in_join_other_condition`、`collect_column_index_from_expr`）；实集群 strict/fallback E2E vs Go v8.5.8；B1/B2 基准报告 `v2-report.md`（提交前 `pro` `audit-block`） | ~1,400 | S2 | **3** | 待 S2 |
| **S4** | `HashJoinSpillAction`（非阻塞 `Notify` 背压 + 硬限额解绑）、`HashJoinSpillHelper` 状态机与建表侧 3 列 `DataInDiskByChunks` 落盘、`hash_join_base.rs`（`check_and_spill_row_table_if_needed` + `fetch_build_side_rows` 非空分支与 `BlockingPool`） | ~900 | S3 | **2**（D12.6 0 桩） | 待 S3 |
| **S5** | `2 + k` 列探测侧落盘、多轮恢复（`restoreStack`、`rehash`、`max_spill_round`、`Exceed max spill round`）、低配额实集群 E2E 与 B3 落盘基准；配对 `tidb-rs-tracker` 关闭 **D12.6**（`393/393`，`374` 移植/归并 + `19` 测试专用 `X`） | ~850 | S4 | 0（关闭 D12.6） | 待 S4 |
