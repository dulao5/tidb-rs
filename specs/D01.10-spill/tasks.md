# D01.10 会话内存追踪接线、落盘容器与算子落盘：tasks

状态截至 `2026-12-16`。依据：[spec.md](./spec.md)（审阅人：Lucky；协调人：Maya）。`[P]` = 同前置满足后可并行。**不新开 tracker 块**，全部归入既有块。

按 Maya 决定将实施明确分为两轨：**主线 A（不依赖 211 个聚合序列化函数，优先依次合入）** 先完成 `DataInDiskByChunks`、`DataInDiskByRows`、`RowContainer`、单线程 `HashAgg`、`Sort`、`TopN`、`HashJoinV1`、`MergeJoin` 与 `CTE` 落盘并回收 `R51`/`R55`/`R64`；**主线 B（序列化前置 + 并行 `HashAgg` 落盘）** 独立推进 `pkg/util/serialization`（49）+ `D12.4` Part S（162）+ 并行 `HashAgg`（15）。主线 A 的 `Sort` / `TopN` / `HashJoinV1` / `MergeJoin` / `CTE` 落盘无需等待主线 B。

---

## 主线 A：无序列化依赖的落盘核心与算子闭环（优先合并）

| Part | 任务范围 | 依赖 | 归属既有块 | 新移植 Go 函数 | 消除桩（`stubs.tsv` / `stub_ratchet`） | 验收与完成条件 | 状态 |
|---|---|---|---|--:|--:|---|---|
| **Part 1 (`SP1`)** | `BlockingPool::try_spawn_blocking`（`crates/runtime/src/blocking.rs`）、`disk::tempDir`/`tracker`、`sys_storage`、`checksum`、`encrypt`（AES-128-CTR）、`#609 B2` `SpillFile`（含 `diskFileReaderWriter`）、`GLOBAL_DISK_USAGE_TRACKER`、`tidb-server-bin` CLI（`--temp-dir` / `--tmp-storage-path` / `--tmp-storage-quota` + 启停初始化与配额校验）、`ExecCtx::{session_mem_tracker, blocking_pool, blocking_handle}` | spec 合并 | `D00.3`、`D01.7`（5）、`D12.2`、`D05.3`、`D03.1` | 36 | `0` / `0` | 校验/加密/目录锁/超额/Drop 0 泄漏、`try_spawn_blocking` 许可计数与 256 满槽非阻塞返 `Err(f)` 单测 + `tidb-server-bin` 启动校验；0 新外部 crate、0 `unsafe` | 已合并（`#1217` / `tracker#317`） |
| **Part 2 (`SP2`) [P]** | `DataInDiskByChunks` 全量读写 + 单线程 `HashAggExec` 接入 `session_mem_tracker`（并行 `HashAgg` 暂不接入）+ 路由器 `SYNCED_SYSVARS` / `IGNORED_SYSVARS` 补齐 4 个并发/落盘开关 | Part 1 | `D01.10`（18）、`D12.3` | 18 | `2` / `2` | `DataInDiskByChunks` 全类型/加密往返；纯 SQL `SET` 切换 4 个并发参数；单线程 `HashAgg` 小配额落盘 + `EXPLAIN ANALYZE disk` + 集群 `SET GLOBAL` 联动 `OFF -> 8175` + `LOG` E2E（`steal`/`no-steal`） | 已合并（`#1227` / `tracker#321`） |
| **Part 3 (`SP3`) [P]** | `DataInDiskByRows`（双文件行式落盘、顺序 chunk 与随机 row 读回、`ReaderWithCache`） | Part 1 | `D01.10`（21） | 21 | `0` / `0` | 混合 NULL/长列/未刷满尾部读回/加密与篡改检测/磁盘配额超限/Drop 清理单测 | 未开始 |
| **Part 4 (`SP4`)** | `RowContainer` 写阶段+只读阶段（`generation: u64` 世代校验 + `BlockingPool::try_spawn_blocking` 非阻塞后台卸载）落盘、`SortedRowContainer`、`SpillDiskAction` / `SortAndSpillDiskAction`、`rowContainerReader`、`iterator4RowContainer`（`D01.10` 容器层 `100/100` 与 `D01.7` `330/330` 收口） | Part 3 | `D01.10`（37）、`D01.7`（9） | 46 | `1` / `1` | 写阶段异步+只读阶段 `try_spawn_blocking` 后台卸载（含 256 许可满/`None` 池有界内联兜底）前后读写、`reset()`/`mark_write()`/`close()`/`Drop` vs 后台写盘世代竞态单测与 `Topology::Steal` 多小分组高频触发压测（零错行/0 泄漏/`disk_tracker==0`/`mem_tracker==0`/旧错误不跨代）、排序 10% 阈值/中途 `SqlKiller`/reader 早关闭与 `spill_error` 传播单测；移除 `row_container.rs` 空枚举桩 | 未开始 |
| **Part 5a (`SP5a`) [P]** | `SortExec` 单线程与并行落盘、`sortPartition` 落盘（含只读末分区 `try_spawn_blocking` + `generation`）、`reloadCursor`、`externalSorting` 外部归并 | Part 2 | `D12.5`（27 生产 + 8 测试辅助） | 27 (+8) | `7` / `9` | 单/并行多轮落盘与输出期落盘结果与 Go v8.5.8 逐行一致、`steal`/`no-steal` 双拓扑**峰值内存背压验收测试**、`EXPLAIN ANALYZE disk`、`<10% -> 8175`、盘满报错、`KILL`/Drop 0 泄漏 | 未开始 |
| **Part 5b (`SP5b`)** | `TopNExec` 落盘（`topn_spill`、`topn_worker`、`topn` 多阶段与多路归并、`RowWithError<RowHandle>`、`TestKillSignalInTopN`） | Part 5a | `D12.5`（29） | 29 | `6` / `11` | 阶段 1/阶段 2/发送期落盘、单次直读与多次多路归并 + `Offset/Count` 边界、`steal`/`no-steal` 双拓扑**峰值内存背压验收测试**、与 Go v8.5.8 逐行一致、`OFF -> 8175` | 未开始 |
| **Part 8 (`SP8`) [P]** | `HashJoinV1`、`MergeJoin`、`CTE` 接入 `RowContainer::ActionSpill()`（含写阶段持有者异步落盘与只读阶段 `Action` 经 `try_spawn_blocking` 非阻塞后台卸载 + `generation` 世代防错行）与磁盘读回；**回收 `R51`/`R55`/`R64`**；更新 `rulings.toml`、`rulings_pushdown.tsv`、`engineering.md` | Part 4 | `D12.6`、`D12.8`、`D12.10` | 2+ | `2` / `2` | `HashJoinV1`（全 join 类型）/ `MergeJoin` 大分组 / 普通与递归 `CTE` 写阶段落盘；**`HashJoinV1`（建侧未超限、探查/父算子超限）与 `CTE`（`res_tbl` 建表未超限、下游读取/父算子超限）只读阶段后台卸载成功对齐 Go v8.5.8 且零 poll-stall**；**`MergeJoin` 多小键分组（每组 `rc.reset()`）+ 外部 tracker 在 `Topology::Steal` 下高频触发 `action()` 竞态压测（零错行/0 残留文件/`disk_tracker==0`/`mem_tracker==0`）**；`EXPLAIN ANALYZE disk` + `OFF -> 8175` | 未开始 |

**主线 A 合计**：消除 **`18/21`** `stubs.tsv`（`25/28` `stub_ratchet`），收口 `D01.10` 容器 `100/100`、`D01.7` `330/330`，回收全部临时偏差裁定 **`R51`/`R55`/`R64`**，单线程 `HashAgg`、`Sort`、`TopN`、`HashJoinV1`、`MergeJoin`、`CTE` 全部上线落盘。

---

## 主线 B：聚合序列化前置（211 个函数）与并行 `HashAgg` 落盘

| Part | 任务范围 | 依赖 | 归属既有块 | 新移植 Go 函数 | 消除桩（`stubs.tsv` / `stub_ratchet`） | 验收与完成条件 | 状态 |
|---|---|---|---|--:|--:|---|---|
| **Part 6a (`SP6a`) [P]** | `pkg/util/serialization`（`tidb-chunk::serialization`，49）+ `D12.4` 并行聚合落盘序列/反序列化辅助（66）及 7 类聚合函数（`sum`/`avg`/`count`/`bitfuncs`/`group_concat`/`json_arrayagg`/`json_objectagg` 30） | spec 合并 | `D00.3`（49）、`D12.4` Part S（96） | 145 | `0` / `0` | `serialization` 全类型往返（含 `govec`）+ 7 类聚合 `Alloc -> Update -> Serialize -> Deserialize -> Merge -> Final` 往返单测；0 `unsafe` | 未开始 |
| **Part 6b (`SP6b`)** | `D12.4` 剩余两大变体文件 `func_first_row.go`（30）与 `func_max_min.go`（36）落盘序列化（`D12.4` `663/663` 收口） | Part 6a | `D12.4` Part S（66） | 66 | `0` / `0` | 全类型变体 `FIRST_ROW`/`MAX`/`MIN`（含 `isNull`/`hasGotValue` 与变长类型）落盘序列化往返单测 | 未开始 |
| **Part 7 (`SP7`)** | **前置验证**：在 Go `v8.5.8` 复现无序列化器聚合函数（`VAR_*`/`STDDEV_*`/`APPROX_*`/`VECTOR` `FIRST_ROW/MAX/MIN`）并行落盘行为并按 Maya 决定定案（宪章第九条第 3 款裁定或对齐 Go）；实现并行 `HashAggExec` 落盘（移除 `ParallelAggSpillDiskAction` 同步 `Condvar::wait` 改用 `tokio::sync::Notify` 异步背压）与 256 分区磁盘恢复（`D12.3` Part C `100/100` 收口）；**关闭 `#344`** | Part 2、Part 6b | `D12.3` Part C（15） | 15 | `3` / `3` | 并行 `HashAgg` 多轮 256 分区落盘与恢复结果与 Go v8.5.8 一致、`steal`/`no-steal` 双拓扑**峰值内存背压验收测试**、`EXPLAIN ANALYZE disk`、`tidb_enable_parallel_hashagg_spill=OFF -> 8175`、`issue_605` 不回归；`D01.10` 全部 **`21/21`**（`28/28`）桩归零 | 未开始 |

---

## 可选后续主线 C（主线 A/B 收尾后单独开 PR）

| Part | 任务范围 | 依赖 | 归属既有块 | 新移植 Go 函数 | 消除桩 | 验收与完成条件 | 状态 |
|---|---|---|---|--:|--:|---|---|
| **Part 9 (`SP9`)** | `CursorRowContainer` 改用 `tidb_chunk::RowContainer` + `RowContainerReader` + `DefCursorFetchSpillPriority`（优先级 3）；更新并删去 `docs/compatibility.md:90` 兼容差距 | Part 4（排在主线 A/B 之后） | `D03.1` | 适配重构 | `0` / `0` | 服务端游标大结果集小配额落盘 + `COM_STMT_FETCH` 逐行对齐 Go + `COM_STMT_CLOSE` 0 泄漏 | 未开始 |
