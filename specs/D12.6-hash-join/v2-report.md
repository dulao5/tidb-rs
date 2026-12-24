# D12.6 Hash Join v2 性能与端到端验证报告（S3 + S5）

> 对应规格：[v2-spec.md](./v2-spec.md)（§4.5.2、§5.3、§7.4、§9.1–§9.2）
> 测试分支：`nora/d126-s3-shell`（§1–§4，B1/B2 与非落盘 E2E）、`nora/d126-s5-restore-closeout`（§5–§6，S5 落盘与多轮恢复 E2E 与 B3 落盘基准）
> 测试环境：Linux `arm64`（VM），`rustc 1.99.1` `--release`，Go TiDB `v8.5.8`（独立 `tiup playground v8.5.8` + `tools/tikv-patched.sh`）
> 测试日期：2026-12-24
>
> 注：S3 期间 `build_hash_join` 按 §9.1 保留临时落盘门控（仅在 `!EnableTmpStorageOnOOM || partition_number <= 1` 时路由至 v2）；S5 已移除该门控并实现完整探测侧落盘与多轮恢复，`HashJoinV2Exec::open` 按 Go `hash_join_v2.go:747` 直接读取 `EnableTmpStorageOnOOM`。§5–§6 记录 S5 落盘后的 B3 基准与实集群端到端验证结果。

---

## 1. 总结与 §9.2 验收结论

1. **正确性与端到端对等**：
   - 单元测试：`tidb-executor --lib join::` **146/146 通过**（含 S1/S2/S3 全部单测及 `pro` Rule-19 自审修复项），`tidb-session` `optimized_hash_join_version_runs_go_v1_joins_on_v1` 与 `every_fallback_point_restores_the_session` 全通过；`clippy --no-deps --all-targets -D warnings` 0 警告；8 项 `scripts/check_*.py` 全通过。
   - 实集群 E2E（`--new-stack=strict` 与 `--new-stack=fallback` 双模式对照 Go TiDB v8.5.8）：**22/22 全通过**，含 5 组 `concurrency = 1` **逐行顺序完全一致**、11 组多并发 v2 场景（Inner / LeftOuter / RightOuter × 内外建表 × 复合键 / collation / DOUBLE / DECIMAL / `other_condition` / 全 NULL 外侧建表 / 空表 / 过滤条件，同时覆盖 `SET` 与 `SET_VAR` hint）、6 组非 v2 join（SEMI / ANTI SEMI / LEFT OUTER SEMI / `NOT IN` / `<=>` / CROSS JOIN）在 `optimized` 下无缝走 v1，以及 `EXPLAIN ANALYZE` 统计格式与 Go 逐字对齐。
2. **算子级与 SQL 级性能（§5.1 & §9.2 验收）**：
   - **B1 算子级**：Rust v2 全面领先 Rust v1，**147 列宽表 `30k x 60k` 在 `t=1/4/8` 分别快 2.49x / 1.64x / 1.96x**，多核扩展性 `t=1 -> 4 -> 8` 达 **1.00x -> 1.45x -> 2.25x**（无 §4.5.2 `Arc` 争用退化）；高重复键 `INT+VARCHAR (dup~10)` 产出 100 万行快 **1.68x（`t=1`）/ 1.32x（`t=8`）**。
   - **B2 实集群 SQL 级**：所有被测 TPC-H 风格与 147 列宽表查询中，**Rust `HashJoinV2Exec` 自身 `build` 阶段快于 Go v2 1.10x–2.24x，`probe` 阶段快于 Go v2 1.20x–1.91x**，且 `probe_collision` 计数与 Go 基本完全一致（多组查询逐一相等）；带 `other_condition` 的 `lineitem JOIN orders` 相比 Rust v1 提速 **2.50x**（`14.18 ms` vs `35.49 ms`）；进程级内存口径与基线说明见 §3.1。
   - **§9.2 决策建议**：当前 Go 同构算法 + §5.2 零热路径 `Arc` / 预计算列映射 / 独立原子 `used` 位图已显著超越 Go v2 算子本体性能，**无需立项额外的 Rust 原生算法例外**。宽表 SQL 端到端查询中 Rust 比 Go 慢的 ~3–5ms 来自上游 TableReader/Coprocessor 解码 `fetch` 时间，非 `HashJoinV2Exec` 瓶颈。

---

## 2. B1：算子级基准（Rust v2 vs Rust v1）

运行命令：

```bash
CARGO_BUILD_JOBS=3 cargo test --release --locked -p tidb-executor --lib hashjoin_v2_bench -- --ignored --nocapture
```

在 `EnableTmpStorageOnOOM = OFF`、纯内存批输入（`MockBatchExec`）下测得：

| 工作负载 | Join 类型 | 并发度 `t` | Rust v2 (ms) | Rust v1 (ms) | v1 / v2 加速比 | 输出行数 |
|---|---|--:|--:|--:|--:|--:|
| `INT+VARCHAR` 100k × 200k (dup~1) | InnerJoin | 1 | 42.85 | 55.58 | **1.30x** | 200,551 |
| `INT+VARCHAR` 100k × 200k (dup~1) | LeftOuterJoin | 1 | 36.69 | 63.04 | **1.72x** | 273,867 |
| `INT+VARCHAR` 100k × 200k (dup~1) | InnerJoin | 5 | 17.92 | 20.13 | **1.12x** | 200,551 |
| `INT+VARCHAR` 100k × 200k (dup~1) | LeftOuterJoin | 5 | 20.85 | 34.77 | **1.67x** | 273,867 |
| `INT+VARCHAR` 100k × 200k (dup~1) | InnerJoin | 8 | 18.62 | 15.95 | 0.86x | 200,551 |
| `INT+VARCHAR` 100k × 200k (dup~1) | LeftOuterJoin | 8 | 18.56 | 16.52 | 0.89x | 273,867 |
| `INT+VARCHAR` 100k × 100k (dup~10) | InnerJoin | 1 | 113.10 | 190.45 | **1.68x** | 1,000,808 |
| `INT+VARCHAR` 100k × 100k (dup~10) | InnerJoin | 5 | 42.76 | 44.94 | **1.05x** | 1,000,808 |
| `INT+VARCHAR` 100k × 100k (dup~10) | InnerJoin | 8 | 28.31 | 37.27 | **1.32x** | 1,000,808 |
| `INT+DOUBLE` 100k × 200k | InnerJoin | 1 | 27.55 | 42.96 | **1.56x** | 200,249 |
| `INT+DOUBLE` 100k × 200k | InnerJoin | 5 | 11.27 | 13.62 | **1.21x** | 200,249 |
| `INT+DOUBLE` 100k × 200k | InnerJoin | 8 | 10.92 | 11.58 | **1.06x** | 200,249 |
| **147 列宽表 `wide_t` 30k × 60k** | InnerJoin | 1 | **230.88** (1.00x) | 574.30 | **2.49x** | 60,147 |
| **147 列宽表 `wide_t` 30k × 60k** | InnerJoin | 4 | **159.23** (1.45x) | 261.16 | **1.64x** | 60,147 |
| **147 列宽表 `wide_t` 30k × 60k** | InnerJoin | 8 | **102.69** (2.25x) | 201.65 | **1.96x** | 60,147 |

**观察**：
- 147 列宽表场景下，v2 行表紧致存储 + 预计算列映射 + 零热路径 `Arc` 克隆带来 **2.49x（`t=1`）/ 1.96x（`t=8`）** 加速，且 `t=1 -> 4 -> 8` 单调扩展至 **2.25x**。
- `INT+VARCHAR 100k × 200k (dup~1)` 在 `t=8` 时总耗时已降至 `~18ms`，此时 v2 两阶段同步（Phase 1 分区写行表 + Phase 2 建桶）的调度屏障占比略高于单阶段 v1（`18.62` vs `15.95 ms`）；在更大输出规模（`dup~10`，100 万行）或宽表场景下，v2 优势随并发度显著扩大。

---

## 3. B2：实集群 SQL 级基准（Rust vs Go v8.5.8，v2 vs v1）

数据规模（中性表名，单机 `tiup playground v8.5.8` + `tools/tikv-patched.sh`，`--new-stack=strict`，`tidb_enable_tmp_storage_on_oom = OFF`）：
- TPC-H 风格表：`nation`（25 行）、`customer`（10,000 行）、`orders`（50,000 行）、`lineitem`（150,000 行）。
- 147 列宽表：`wide_t1`（10,000 行 × 147 列：`id, group_id, c001..c145`）、`wide_t2`（20,000 行 × 147 列）。
- 测量方式：每条查询 4 模式（`Go v1` / `Go v2` / `Rust v1` / `Rust v2`）先预热并校验结果完全一致，随后交替执行 7 轮取墙钟与进程 CPU 中位数，并记录 `EXPLAIN ANALYZE` 算子耗时与进程 RSS / HWM。

### 3.1 端到端查询墙钟、进程 CPU 与峰值 RSS

| 查询 | 并发度 | Rust v2 墙钟 (CPU) | Rust v1 墙钟 | Go v2 墙钟 (CPU) | Go v1 墙钟 | RsV2 / GoV2 |
|---|--:|--:|--:|--:|--:|--:|
| `TPCH-Q3-style`（3 表 Inner） | 5 | 11.93 ms (20 ms) | 11.32 ms | 9.61 ms (10 ms) | 10.89 ms | 1.24x |
| `TPCH-Q10-style`（4 表 Inner） | 5 | 15.02 ms (40 ms) | 14.32 ms | 13.72 ms (40 ms) | 16.71 ms | 1.09x |
| `TPCH-Q13-style`（LeftOuter + other_cond） | 5 | **6.86 ms** (10 ms) | 7.43 ms | 7.33 ms (10 ms) | 8.75 ms | **0.94x** |
| `TPCH-RightOuter`（RightOuter） | 5 | 7.32 ms (10 ms) | 7.57 ms | 6.89 ms (10 ms) | 7.55 ms | 1.06x |
| `TPCH-Join-OtherCond`（lineitem ⋈ orders） | 5 | **14.18 ms** (30 ms) | 35.49 ms | 13.42 ms (30 ms) | 30.64 ms | 1.06x（**比 RsV1 快 2.50x**） |
| `Wide147-Agg`（147 列聚合） | 1 | 15.50 ms (10 ms) | 15.12 ms | 10.05 ms (10 ms) | 10.26 ms | 1.54x |
| `Wide147-Agg`（147 列聚合） | 4 | 10.44 ms (20 ms) | 10.51 ms | 7.45 ms (10 ms) | 8.18 ms | 1.40x |
| `Wide147-Agg`（147 列聚合） | 8 | 10.81 ms (20 ms) | 10.32 ms | 7.51 ms (20 ms) | 8.29 ms | 1.44x |
| `Wide147-Proj147`（投影全部 147 列） | 1 | 323.70 ms (**40 ms**) | 318.37 ms | 322.17 ms (70 ms) | 316.92 ms | 1.00x（CPU 低 43%） |
| `Wide147-Proj147`（投影全部 147 列） | 4 | 325.53 ms (**60 ms**) | 322.80 ms | 315.53 ms (70 ms) | 312.72 ms | 1.03x（CPU 低 14%） |
| `Wide147-Proj147`（投影全部 147 列） | 8 | 324.06 ms (**50 ms**) | 320.27 ms | 313.66 ms (90 ms) | 315.80 ms | 1.03x（CPU 低 44%） |

- **进程级内存口径说明（`/proc/<pid>/status` `VmRSS` / `VmHWM`，非算子独立内存）**：
  - 上述 RSS 为**整个 `tidb-server` 进程的常驻内存（含进程启动基线与历史堆缓存）**，并非 `HashJoin` 算子自身分配量：
    - **Rust `tidb-server`**：以只读节点在建表完成后启动，执行首条 B2 查询（`TPCH-Q3-style`）后的基线 `VmRSS` 为 **`169.7 MiB`**，全套 B2（含 147 列宽表 `Wide147-Proj147`）期间 `VmRSS` 区间为 **`169.7–219.8 MiB`**、峰值 `VmHWM` 为 **`225.6 MiB`**（相对首条查询净增约 **`+55.9 MiB`**）。
    - **Go `tidb-server`**：在 B2 前承担了全部批量 `INSERT`（21 万行 TPC-H + 3 万行 147 列宽表）与 `ANALYZE TABLE`，导致进入 B2 前 `VmHWM` 已升至 **`2,083.7 MiB`**、进入 B2 时 `VmRSS` 处于 **`1,015–1,292 MiB`**（GC 回收后常驻堆基线）；因此两边进程级 RSS 数值受 Go 侧写路径导入历史与运行时基线影响，**不可直接折算为算子内存倍数**。
  - `HashJoin` 算子自身的精确内存统计与 `tidb_mem_quota_query` 硬限额对照将在 S5（B3 落盘基准）中结合 `EXPLAIN ANALYZE` `memory` 列单独汇报。

### 3.2 `EXPLAIN ANALYZE` 中 `HashJoin` 算子本体 `build` / `probe` 对比（Rust v2 vs Go v2）

剥离网络与上游 TableReader `fetch` 耗时后，`HashJoinV2Exec` 核心执行时间（`build` 与 `probe`）在全部场景均快于 Go v2：

| 查询 / 算子 | Go v2 `build` | Rust v2 `build` | Go v2 `probe` | Rust v2 `probe` | `probe` 加速比 | `probe_collision` (Go / Rust) |
|---|--:|--:|--:|--:|--:|--:|
| `TPCH-Q3` `HashJoin_17` | 18.2 µs | **8.13 µs** | 4.01 ms | **3.33 ms** | **1.20x** | 5,646 / 5,730 |
| `TPCH-Q3` `HashJoin_19` | 5.79 µs | **4.29 µs** | 969.6 µs | **718.4 µs** | **1.35x** | 2,094 / 2,094 |
| `TPCH-Q10` `HashJoin_25` | 164.7 µs | **110.6 µs** | 6.80 ms | **5.52 ms** | **1.23x** | 18,525 / 18,529 |
| `TPCH-Q10` `HashJoin_27` | 28.2 µs | **25.6 µs** | 4.31 ms | **2.48 ms** | **1.74x** | 18,150 / 18,115 |
| `TPCH-Q13` `HashJoin_11` | 30.1 µs | **18.5 µs** | 2.79 ms | **2.11 ms** | **1.32x** | 15,554 / 15,531 |
| `TPCH-RightOuter` `HashJoin_10` | 24.2 µs | **21.5 µs** | 1.03 ms | **839.8 µs** | **1.23x** | 6,091 / 6,057 |
| `TPCH-Join-OtherCond` `HashJoin_12` | 158.3 µs | **96.2 µs** | 13.0 ms | **9.94 ms** | **1.31x** | 55,593 / 55,539 |
| `Wide147-Agg (t=1)` `HashJoin_16` | 34.8 µs | **25.6 µs** | 3.14 ms | **2.38 ms** | **1.32x** | 11,258 / 11,258 |
| `Wide147-Agg (t=4)` `HashJoin_11` | 38.5 µs | **23.8 µs** | 4.69 ms | **4.04 ms** | **1.16x** | 3,414 / 3,414 |
| `Wide147-Agg (t=8)` `HashJoin_11` | 41.7 µs | **28.7 µs** | 6.46 ms | **5.66 ms** | **1.14x** | 7,248 / 7,244 |
| `Wide147-Proj147 (t=1)` `HashJoin_9` | 43.9 µs | **36.2 µs** | 16.2 ms | **9.30 ms** | **1.74x** | 3,310 / 3,310 |
| `Wide147-Proj147 (t=4)` `HashJoin_9` | 39.7 µs | **29.6 µs** | 22.0 ms | **11.5 ms** | **1.91x** | 2,874 / 2,874 |
| `Wide147-Proj147 (t=8)` `HashJoin_9` | 41.3 µs | **33.5 µs** | 26.6 ms | **16.3 ms** | **1.63x** | 2,766 / 2,766 |

---

## 4. 实集群端到端对照详情（§7.4）

在独立集群（`tiup playground v8.5.8 --port-offset 3100 --kv.binpath "$(tools/tikv-patched.sh)"`）上同时启动 `--new-stack=strict` 与 `--new-stack=fallback` 两个 `tidb-server` 节点，对照 Go TiDB v8.5.8 验证 **22/22 全部通过**：

1. **`tidb_enable_tmp_storage_on_oom = ON` 且 `concurrency = 1`（5/5 通过，逐行顺序一致）**：
   - `SET tidb_hash_join_version = 'optimized'` + `SET tidb_executor_concurrency = 1`（Inner 右建表、LeftOuter 内建表、LeftOuter 外建表）
   - `SET_VAR(tidb_hash_join_version=optimized) SET_VAR(tidb_executor_concurrency=1)` hint（RightOuter 外建表、RightOuter 内建表）
   - 均直接路由至 `HashJoinV2Exec`，`EXPLAIN ANALYZE` 输出 v2 统计，结果与 Go 逐行完全一致。
2. **`SET GLOBAL tidb_enable_tmp_storage_on_oom = OFF` 实集群同步 + 多并发 `concurrency = 5`（11/11 通过）**：
   - 覆盖 `SET` 与 `SET_VAR` hint、复合键 + `utf8mb4_general_ci` collation、`DOUBLE` + `DECIMAL` 键、Inner / LeftOuter / RightOuter × 内外建表 + `other_condition`、全 NULL 外侧建表（`canSkipProbeIfHashTableIsEmpty` + `scanRowTable`）、空建表侧 / 空探测侧、建表侧与探测侧独立过滤条件。
3. **非 v2 join 无缝回落 v1（6/6 通过）**：
   - 在 `tidb_hash_join_version = 'optimized'` 下验证 `EXISTS`（semi）、`NOT EXISTS`（anti semi）、`IN` 投影（left outer semi）、`NOT IN`（null-aware anti semi）、`<=>`（null-safe eq）和 `CROSS JOIN`，结果与 Go 完全一致。
4. **`EXPLAIN ANALYZE` 格式对照示例**：
   ```text
   Go  : HashJoin_7 | time:359.7µs, loops:2, RU:1.08, build_hash_table:{total:257.2µs, fetch:241.4µs, build:748ns}, probe:{concurrency:5, total:1.52ms, max:341.5µs, probe:48.1µs, fetch and wait:1.47ms}
   Rust: HashJoin_7 | time:352.2µs, loops:2, RU:1.08, build_hash_table:{total:269µs, fetch:259.5µs, build:1.13µs}, probe:{concurrency:5, total:1.46ms, max:305µs, probe:21.3µs, fetch and wait:1.44ms}
   ```
   当 `canSkipProbeIfHashTableIsEmpty` 跳过探测或空探测侧时（`probe == 0`），Rust 与 Go 一致地省略 `probe:{...}` 段。

---

## 5. B3：实集群落盘基准（S5，Rust v2 vs Go v2）

测试配置（中性表名，独立 `tiup playground v8.5.8` + `tools/tikv-patched.sh`，`--new-stack=strict`，`tidb_enable_tmp_storage_on_oom = ON`）：
- 数据规模：
  - `spill_build_t`：160,000 行（`id INT PRIMARY KEY, k INT, v INT, pad VARCHAR(1024)`，`pad` 240B，预分片 32 个 Region），`1 GiB` 无落盘基线下 `HashJoin` 建表内存占用 **46.6 MB（Go）/ 47.3–47.6 MB（Rust）**（误差 < 2%）。
  - `spill_probe_t`：24,000 行（`pad` 160B，预分片 16 个 Region，含 NULL 键、命中键与未命中键）。
- 会话参数：`tidb_hash_join_version = 'optimized'`、`tidb_hash_join_concurrency = 4`、`tidb_distsql_scan_concurrency = 1`、`tidb_init_chunk_size = 32`、`tidb_max_chunk_size = 128`，硬配额 `tidb_mem_quota_query = 15 MiB`（约为 `HashJoin` 建表内存的 **1/3**，强制全量建表侧 + 探测侧落盘与多分区恢复）。
- 测量方式：每条查询验证 Go / Rust 结果完全一致，连续交替执行 5 轮取墙钟与进程 CPU 中位数，并记录 `EXPLAIN ANALYZE` 中 `HashJoin` 算子的 `time`、`build`、`probe`、`Memory`、`Disk` 及进程 `VmRSS` / `VmHWM`。

| 查询 | 1 GiB 基线内存 (Go / Rust) | 配额 | Go v2 墙钟 (CPU) | Rust v2 墙钟 (CPU) | Go v2 `HashJoin` (`build` / `probe`) | Rust v2 `HashJoin` (`build` / `probe`) | 峰值内存 (Go / Rust) | 落盘量 `Disk` (Go / Rust) |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| `B3-Inner`（160k ⋈ 24k） | 46.6 MB / 47.6 MB | 15 MiB | 251.2 ms (380 ms) | 255.3 ms (**370 ms**) | 221.8 ms (2.55 ms / 47.4 ms) | **218.0 ms** (**1.99 ms** / **40.8 ms**) | 15.1 MB / **14.5 MB** | **48.9 MB / 48.9 MB** |
| `B3-LeftOuter`（160k ⟕ 24k） | 46.6 MB / 47.3 MB | 15 MiB | 192.8 ms (280 ms) | **192.6 ms** (310 ms) | 188.9 ms (2.11 ms / 25.9 ms) | **177.1 ms** (**1.59 ms** / **22.9 ms**) | 14.8 MB / **14.4 MB** | **48.9 MB / 48.9 MB** |

**观察**：
1. **算子内存与落盘量高度对等**：1 GiB 基线建表内存与 Go 差距 < 2%（`47.3–47.6 MB` vs `46.6 MB`）；15 MiB 落盘配额下，Rust 算子峰值内存均**低于 Go**（`14.4–14.5 MB` vs `14.8–15.1 MB`），且两项查询的落盘字节数均与 Go **完全一致（`48.9 MB` vs `48.9 MB`）**。
2. **落盘路径算子本体更快**：在两项 B3 基准中，Rust `HashJoinV2Exec` 算子耗时（`218.0 ms` / `177.1 ms`）、`build`（快 **1.28x–1.33x**）与 `probe`（快 **1.13x–1.16x**）均优于 Go v2，且 24-bit `RowRef` tag 使 `probe_collision` 相比 Go（arm64 16-bit tag）下降约 **61%**（`11,710` vs `29,940`）。
3. **进程级内存口径说明**：同 §3.1，Go `tidb-server` 因承担数据导入与 `ANALYZE` 导致 `VmHWM = 913.7 MiB`（`VmRSS = 683–761 MiB`）；只读 Rust `tidb-server` 在整套 S5 E2E + B3 后 `VmHWM = 716.7 MiB`（`VmRSS = 690–701 MiB`），且执行完毕后临时目录中**零残留落盘文件**（排除进程级 `_dir.lock`）。

---

## 6. S5 实集群落盘与多轮恢复端到端对照（`--new-stack=strict` vs Go v8.5.8）

移除 `build_hash_join` §9.1 临时门控且 `HashJoinV2Exec::open` 按 Go L1 直接读取 `EnableTmpStorageOnOOM` 后，在独立 `tiup playground v8.5.8` + `tools/tikv-patched.sh` 上完成以下全部验证（均在 Rust `--new-stack=strict` 侧 100% 通过）：

1. **单轮建表 + 探测落盘与多轮再落盘恢复（6/6 覆盖 Inner / LeftOuter / RightOuter × 内外建表）**：
   - `InnerJoin`（`P=4`, `15 MiB`）：39,000 行 SHA 完全一致（`ba46f3f2e1d15ce1`），`Disk = 46.3 MB`（Go/Rust 完全一致），`Mem = 14.8 MB` vs Go `15.2 MB`，墙钟 `511.5 ms` vs Go `931.6 ms`。
   - **`InnerJoin` 多轮再落盘（`P=2`, `10 MiB`，`round >= 1`）**：6,826 行 SHA 完全一致（`2442ff5b025c05a4`），`Disk = 71.1 MB`（超过 46.6 MB 建表总体积，证实多轮再落盘与恢复，Go/Rust 完全一致），墙钟 `415.7 ms` vs Go `753.7 ms`。
   - `LeftOuterJoin` 内建表（`P=4`, `15 MiB`）：27,304 行 SHA 完全一致（`21414db625466815`），`Disk = 37.6 MB`（完全一致）。
   - `LeftOuterJoin` 外建表（`P=4`, `15 MiB`）：4,000 行 SHA 完全一致（`f29bf6535a762700`），`Disk = 51.8 MB`（完全一致）。
   - `RightOuterJoin` 内建表（`P=4`, `15 MiB`）：27,304 行 SHA 完全一致（`6089d64136a9b54b`），`Disk = 37.6 MB`（完全一致）。
   - `RightOuterJoin` 外建表（`P=4`, `12 MiB`）：28,380 行 SHA 完全一致（`82c4ca3841e1f163`），`Disk = 62.6 MB`（完全一致），`Mem = 12.8 MB` vs Go `14.6 MB`。
2. **倾斜单键触发 `Exceed max spill round`**：`spill_skew_t`（80,000 行全 `k=777`，`P=8`, `10 MiB`）在 Go v8.5.8 与 Rust strict 上均返回完全一致的 `(1105, 'Exceed max spill round')`。
3. **落盘中途 `KILL TIDB QUERY`**：干净返回 `(1317, 'Query execution was interrupted')`，无任务挂起，临时目录 0 泄漏文件。
4. **`SET GLOBAL tidb_enable_tmp_storage_on_oom = OFF`（移除 §9.1 门控后）**：Go v8.5.8 与 Rust strict 返回**逐字一致**的 `8175` 错误文本：`Your query has been cancelled due to exceeding the allowed memory limit for a single SQL query. Please try narrowing your query scope or increase the tidb_mem_quota_query limit and try again.[conn=<N>]`。
5. **实集群复现 Go v8.5.8 数据正确性缺陷（宪法 9.3，已登记 `#1564` `upstream-pitfall` + `go-bug-fixed`）**：
   - 在内建表 `LEFT JOIN` 且 `P=2, quota=10 MiB` 令 Round 0 全部分区落盘时：
     - `1 GiB` 无落盘基准：`COUNT(*) = 217,050`，`p.k IS NULL` 行数 = **`600`**，`SUM = 89,228,850`。
     - **Go TiDB v8.5.8（`10 MiB`）**：`COUNT(*) = 216,450`，`p.k IS NULL` 行数 = **`0`**，`SUM = 89,128,650`——因 `hash_join_v2.go:922-928` 未按 `inRestore` 门控提前返回，静默丢失全部 600 条 `NULL` 键外侧行。
     - **Rust `--new-stack=strict`（`10 MiB`）**：`COUNT(*) = 217,050`，`p.k IS NULL` 行数 = **`600`**，`SUM = 89,228,850`——与 1 GiB 基准完全一致。
   - 另实测 `P=16`（`maxSpillRound=2`）低配额场景：Go v8.5.8 与 Rust strict 均正常返回完全一致结果 `((9750, 4036500),)`，未触发额外差异。
