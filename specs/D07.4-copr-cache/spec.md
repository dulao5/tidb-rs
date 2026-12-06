# D07.4 coprocessor cache：块 spec

状态：待评审（2026-12-06）。实现依赖的例外 spec [A3-copr-cache](../exceptions/A3-copr-cache/spec.md) 为**待确认**，确认之前依赖它的代码不合并（port-block §1）。阶段：P2。基线：Go TiDB v8.5.8（`8b857efa2`），client-go `c3b5079`。
依据：[CONSTITUTION.md](../../CONSTITUTION.md)、[A3-copr-cache](../exceptions/A3-copr-cache/spec.md)、[D07.2 spec](../D07.2-copr/spec.md)（coprocessor 客户端）、[D07.3 spec](../D07.3-distsql/spec.md)（运行时统计）、[ADR 0006](../../docs/adr/0006-metrics.md)（metrics）。crate `tidb-store`（N0 rank 11，模块 `copr::coprocessor_cache`）。起因：#791（TPC-H Q3 的差距来自 Go 默认打开的 coprocessor cache，#787）。

## 1. Go 范围

tracker 中 D07.4 有 8 个函数，都在 `pkg/store/copr/coprocessor_cache.go`：

| Go 符号 | 行 | Rust | 级别 |
|---|---|---|---|
| `coprCache`（类型） | 32-37 | `CoprCache`（ristretto 换成分片表，A3 §3.2） | L2 |
| `coprCacheValue`（类型） | 39-49 | `CoprCacheValue`（`Key`/`Data` 为 `Bytes`，`PageStart`/`PageEnd` 为 `Option<Vec<u8>>` 保留 nil） | L2 |
| `coprCacheValue.String` | 51-57 | `CoprCacheValue::string`（`Display`） | L1 |
| `coprCacheValue.Len` | 61-63 | `CoprCacheValue::len`：实际持有的字节（A3 §3.4） | L2 |
| `newCoprCache` | 65-99 | `new_copr_cache`：错误与 nil 的条件照 Go；建分片表 | L2 |
| `coprCacheBuildKey` | 101-161 | `copr_cache_build_key`：逐字节相同 | L1 |
| `coprCache.Get` | 164-178 | `CoprCache::get`：返回 `Arc<CoprCacheValue>`；key 相等检查保留 | L2 |
| `coprCache.CheckRequestAdmission` | 181-189 | `check_request_admission` | L1 |
| `coprCache.CheckResponseAdmission` | 192-211 | `check_response_admission` | L1 |
| `coprCache.Set` | 216-223 | `CoprCache::set`：同步放入、按需淘汰（A3 §3.3） | L2 |

Go 中 `*coprCache` 为 nil 时各方法返回空 / false（nil 接收者）。Rust 中缓存是 `Option<Arc<CoprCache>>`，调用方只在 `Some` 时调用；`TestDisable` 中对 nil 接收者的断言改为对 `None` 的断言（`new_copr_cache` 返回 `Ok(None)`）。

本块同时把 D07.2 中为 cache 留下的位置接上（这些函数属于 D07.2，标注不变或由 L1 改写为完整实现）：

| Go | 行 | 改动 |
|---|---|---|
| `Store.coprCache` 字段、`NewStore` | `store.go:92`、`:98-110` | `copr_cache: Option<Arc<CoprCache>>`，进程内共享一个（A3 §3.6）；`new_store` 签名不变、使用进程级缓存，`new_store_with_cache` 传入缓存（驱动与测试用） |
| `Store.Close` | `store.go:113-118` | 关闭缓存 |
| `copIteratorWorker.buildCacheKey` | `coprocessor.go:1851-1874` | 完整实现；key 建不出时打 warn 日志 `Failed to build copr cache key`（字段 `error`） |
| `copIteratorWorker.handleCopCache` | `coprocessor.go:1876-1940` | 完整实现；数据零拷贝（A3 §3.1） |
| `copIteratorWorker.handleCopPagingResult` | `coprocessor.go:1509-1537` | 在 `handleCopResponse` 之后取响应的 `range`（§3.3） |
| `copResponse.GetData` / `MemSize` | `coprocessor.go`（`copResponse`） | 读 / 计入共享的数据（§3.2） |
| copr metrics：`init`、`InitMetricsVars` | `store/copr/metrics/metrics.go:29-37` | `tidb_distsql_copr_cache{type}` 的 hit / miss / evict（`metrics/distsql.go:70-75`）；在 `tidb-metrics` 中定义 |
| driver：`copr.NewStore(s, &config.GetGlobalConfig().TiKVClient.CoprCache)` | `store/driver/tikv_driver.go:230-231` | 进程级缓存 `process_copr_cache()` 首次使用时按全局配置建；驱动打开时取它，配置错误使打开失败；`poc-kv` 不改 |

配置：`tikv-client.copr-cache.capacity-mb`（默认 1000）、`admission-max-ranges`（500）、`admission-max-result-mb`（10）、`admission-min-process-ms`（5），client-go `config/client.go:138-150`、`:185-190`；`tidb-base` 的 `TikvCoprocessorCache` 已有这四项与默认值。

运行时统计：`selectResultRuntimeStats` 的 `CoprCacheHitNum` 与 `copr_cache_hit_ratio` / `copr_cache: disabled`（`distsql/select_result.go:997-998`、`:1090-1095`、`:1146-1156`）已由 D07.3 移植；本块让 `CopRuntimeStats.copr_cache_hit` 有真实值。

## 2. 分部分交付

一个部分（本 PR）：上表全部。

## 3. 设计决定

### 3.1 缓存本体

见 A3-copr-cache §3：`Arc<CoprCacheValue>` 条目，数据为 `Bytes`；分片 `RwLock` 表 + 槽位数组；抽样最久未用淘汰；按实际字节记账；`Set` 同步。

### 3.2 响应数据的所有权

client-rust fork 的 `coprocessor::Response.data` 是 `Vec<u8>`，`third_party` 不改。`CopResponse` 增加 `data: Option<Bytes>`：

- 命中：`data = Some(value.data.clone())`（一次引用计数加 1），`pb_resp.data` 为空；
- 放入：`Bytes::from(std::mem::take(&mut pb.data))`，响应与缓存共享，不复制；
- `get_data()` 先看 `data`；`mem_size()` 在 prost `encoded_len` 之外加上 `data` 作为字段 1 的编码长度，与 Go 中 `pbResp.Size()` 的数值相同。

只有进入缓存或命中的响应设这个字段；其余响应与现在完全相同。

### 3.3 paging 的剩余区间

Go `handleCopPagingResult` 在 `handleCopResponse` 返回之后读 `resp.pbResp.Range`（`coprocessor.go:1521`），命中时这个区间已被换成缓存中的 `PageStart`/`PageEnd`。现有移植在调用之前取 `range`；本块改为从结果中的响应读取。没有缓存时两者相同（`handleCopResponse` 不改 `range`）。

### 3.4 处理时间

响应准入用 `resp.detail.TimeDetail.ProcessTime`，只在有运行时统计（`resp.detail != nil`，即 `enable-collect-execution-info` 打开）时放入，照 Go。Rust 的 `CopRuntimeStats.cop_exec_details.time_detail.process_time` 由 `handleCollectExecutionInfo` 在 `handleCopCache` 之前填好，顺序与 Go 相同。

## 4. 已知差异与边界桩

1. A3-copr-cache §4 的 5 条（淘汰与准入策略、记账、`Set` 同步、不复制、无哈希冲突）。
2. `coprCacheValue.Len` 的数值不同（A3 §3.4）；`TestCacheValueLen` 的 120 改为性质断言。
3. `new_store` 的签名与本块之前相同（不返回 `Result`）：缓存配置的错误由 `process_copr_cache()` 返回，驱动打开时检查（Go 的 `NewStore` 返回 `error`）；`new_store_with_cache` 是新增的入口。
4. 无边界桩：本块所需的能力（kvproto 的 `is_cache_enabled` / `cache_if_match_version` / `is_cache_hit` / `can_be_cached` / `cache_last_version`、运行时统计、配置、metrics）都已就绪。D07.2 中 `buildCacheKey` 的 `log-skip` 与两处 `unreachable!` 去掉。

## 5. 验收

- 单测（`crates/store/src/copr/coprocessor_cache.rs`）：移植 `coprocessor_cache_test.go` 的 `TestBuildCacheKey`、`TestDisable`、`TestAdmission`、`TestCacheValueLen`、`TestGetSet`、`TestIssue24118`；另加：替换已有 key、单个条目超过容量被拒绝、淘汰后总代价不超过容量且最久未用的先走、关闭后 `Get`/`Set`、并发读写后总代价与各条目之和相等、命中不复制数据（指针相等）。
- mock store 端到端（`crates/store/tests/copr_iter.rs`）：A3 §5.1 第 3 条列出的场景。
- govec：tracker 新增 `coprcache` 领域（`govec/domains/coprcache.go`），op：`key`（`coprCacheBuildKey`，Go 单测的用例 + 边界长度 + 带种子的随机请求，含报错）、`reqadm` / `respadm`（两个准入函数，Go 单测的配置与边界）、`new`（`newCoprCache` 的 nil / 错误）、`getset`（不触发淘汰的放入 / 读取序列，Go 侧 `Set` 后 `cache.Wait()`）。`coprCacheValue.Len`、`String` 以单测覆盖并在领域中豁免（`Len` 的数值按 A3 §3.4 不同；`String` 只用于日志）。arm64 向量本地生成；**amd64 向量由 tracker CI 生成**，不从 arm64 转换。
- converge：`--block D07.4` 8/8。
- 性能（A3 §5.2）：TPC-H SF1 Q3 热身后，cache 开时墙钟与 TiDB CPU ≤ 1.0 × Go（两边都开）；两边都关时不退化；8 条验收查询不退化；结果与 EXPLAIN 相同。测量结果写进 PR。

### 5.1 实现记录（2026-12-06）

- 测试：`coprocessor_cache.rs` 9 个单测；`copr_iter.rs` 新增 8 个（7 个 mock store 端到端、1 个 `MemSize` 对照）；govec `coprcache` 426 条（arm64）全部一致；converge `--block D07.4` 8/8；桩棘轮不变（451）。
- 测量（maya-vsj12 playground：1 PD、1 TiKV，TPC-H SF1；Go v8.5.8 默认配置 = cache 开；tidb-rs `TIDB_RS_NEW_STACK=strict`；cache 关用 `[tikv-client.copr-cache] capacity-mb = 0`）。Q3，交替顺序 4 块（每块 2 次热身 + 9 次计时，取中位数），另用 8 块的 ABBA 墙钟复核：

| Q3 | Go 墙钟 | rs 墙钟 | 墙钟比 | TiDB CPU 比 | TiKV CPU 比 | 命中率 Go / rs（全部 cop 响应） |
|---|--:|--:|--:|--:|--:|--:|
| 两边 cache 开 | 0.251 s | 0.254 s | 1.011（ABBA 8 块 1.011） | 0.895 | 0.988 | 0.28 / 0.25 |
| 两边 cache 关 | 0.528 s | 0.526 s | 0.995（ABBA 8 块 0.994） | 0.835 | 0.995 | 0 / 0 |

  结果行、列名、EXPLAIN（brief）与 Go 相同。cache 开时墙钟比 1.011（TiDB CPU 达到门槛）。**更正**：当时把命中率差别归因于 region bucket，这是错的，见 §5.2：这个 TiKV 上没有 bucket，两边的任务切分相同；Go 多出的响应与未命中来自 Go 后台内部 SQL 的 cop 请求（计入同一个 metrics）。

- 8 条验收查询（每条 2 块）：cache 关时墙钟比 0.965–1.012，TiDB CPU 比 0.60–0.93，相对本块之前无退化；cache 开时 Q5 0.957、Q9 0.828、Q14 1.013、Q19 1.003、Q10 1.019、Q8 1.036、Q12 1.057、Q7 1.072（Q12 的 TiKV CPU 比 1.39 的原因见 §5.2：两个缓存的历史不同，不是移植的差别）。

### 5.2 cache 开时的差距：调查（2026-12-06）

**region bucket 不是原因。** playground 的 TiKV（raft-kv，`coprocessor.enable-region-bucket` 未设置）没有 bucket：TiKV status `/region/<id>` 对全部 26 个 region 返回空的 `bucket_keys`。所以 Go 的 `SplitKeyRangesByBuckets` 只按 region 切，与 tidb-rs 相同。每个 reader 的任务数两边一致（Go 来自 EXPLAIN ANALYZE；tidb-rs 来自本地临时日志，没有提交）：

| 查询 | reader（表） | Go 任务 / 命中率 | tidb-rs 任务 / 命中 |
|---|---|--:|--:|
| Q3 | customer / orders / lineitem（IndexJoin，大多 > 500 range） | 8 / 0.50，23 / 0.78，82 / 0.02 | 8 / 8，23 / 21，82 / 2 |
| Q7 | supplier / customer / orders / lineitem | 6 / 0，11 / 0.45，38 / 0.84，164 / 0.00 | 6 / 0，11 / 7，38 / 33，164 / 19 |
| Q8 | orders / lineitem（IndexJoin） | 17 / 0.76，158 / 0.01 | 17 / 15，154 / 3 |
| Q10 | orders / lineitem（IndexJoin） | 11 / 0.45，240 / 0.00 | 11 / 8，234 / 0 |
| Q12 | orders / lineitem | 38 / 0.87，65 / 0.83 | 38 / 33，65 / 57 |
| Q14 | part / lineitem | 12 / 0.50，81 / 0.65 | 12 / 6，81 / 58 |

IndexJoin 内表的任务数取决于外表批次，所以略有不同。单独扫描 `orders` 时两边都是 23 个响应，Go 18 个命中，tidb-rs 19 个。§5.1 里 Go 的"33 个响应"来自 Go 后台的内部 SQL：空闲时 Go 每秒约 6.6 次 miss，tidb-rs 为 0（30 s 内分别是 198 和 0），这些都计入同一个 `tidb_distsql_copr_cache` metrics。

**未缓存的任务与原因**（tidb-rs 日志，每个未命中的页都记下了原因）：
- 超过 500 个 range（请求准入，两边相同）：Q3、Q8、Q10 的 lineitem IndexJoin 任务，不建 key；
- 处理时间低于门槛（5 ms，paging 页为 5/3 ms）：小表与小页；
- paging 序号 > 50：lineitem 全表扫描的后段页。没有出现 `cache_last_version = 0`、`can_be_cached = false` 或没有运行时统计的未命中。

**Q12 的 TiKV CPU 1.39×：两个缓存的历史不同，不是移植的差别。** paging 序号 `pagingTaskIdx` 在整个 iterator 内按发出顺序递增，序号 > 50 的页不放入，而查找不看序号。所以哪些页留在缓存里，取决于从缓存建好以来每次执行的发出顺序；命中只会累积，留下的未命中页是链最长的 region 的最后几页，也就是最大的页（4096 行）。每页的处理时间相差很大，所以 TiKV CPU 随缓存状态大幅变化。证据：
- 两边同时重启后交替跑 30 次（第 3 次以后）：TiKV 处理时间的均值 Go 568 ms、tidb-rs 518 ms，标准差都是 190 ms 左右；单次在 150 ms 到 1900 ms 之间；
- tidb-rs 重启后单独跑 40 次：lineitem 的未命中从 65 页降到 15、8、3 页，稳定在 3 页（region 180、212 的 4096 行页和 region 208 的 2048 行页，序号总在 51 到 65），墙钟从 643 ms 降到 150 ms；
- 同一时刻，长期运行的 Go 稳定在 94 次命中、约 9 次未命中（扣除后台），墙钟 113 ms。再跑一些之后，tidb-rs 到 97 次命中、6 次未命中，墙钟 107 ms；
- 1.39× 那次测量里，Go 的缓存比 tidb-rs 的早建，执行过的次数多得多。

**按相同历史测量**（两边同时重启，6 条查询交替各跑 20 轮热身，再做交替 6 块、每块 2 次热身 + 9 次计时，取中位数；结果、列名、EXPLAIN 两边相同）：

| 查询 | Go 墙钟 | rs 墙钟 | 墙钟比 | TiDB CPU 比 | TiKV CPU 比 | 命中率 Go / rs |
|---|--:|--:|--:|--:|--:|--:|
| Q3 | 0.240 s | 0.241 s | 1.004 | 0.928 | 0.990 | 0.268 / 0.237 |
| Q7 | 0.357 s | 0.373 s | 1.046 | 1.027 | 0.958 | 0.474 / 0.483 |
| Q8 | 0.182 s | 0.190 s | 1.043 | 1.079 | 0.991 | 0.154 / 0.152 |
| Q10 | 0.124 s | 0.126 s | 1.013 | 0.990 | 0.995 | 0.077 / 0.077 |
| Q12 | 0.079 s | 0.069 s | 0.870 | 0.718 | 1.000 | 0.926 / 0.944 |
| Q14 | 0.139 s | 0.139 s | 1.003 | 0.850 | 1.403（0.146 s / 0.205 s） | 0.876 / 0.892 |

（Go 的命中率含后台内部 SQL 的 miss，所以偏低。）Q14 的 TiKV 比值来自同样的历史效应，绝对值只有 0.06 s。Q7、Q8 的差距不在 cache 路径上：TiKV 的工作量相同（TiKV CPU 比 0.96–0.99），tidb-rs 用的 TiDB CPU 多一些。cache 开时对 tidb-rs 采样，`coprocessor_cache` / `build_cache_key` / `handle_cop_cache` 合计不到 0.1% 的样本（Q8 中 6 个样本）。时间都花在执行器上（hash join 的 probe、`append_cell_by_cell`、`encode_hash_chunk_row_idx`）。cache 关时 TiKV 时间占主导，看不到这部分；cache 开后 TiKV 时间变短，它就显出来了，这属于执行器块，不属于本块。

**bucket 的范围**（不实现）：client-go 中 `KeyLocation.Buckets` 来自 PD 返回的 `metapb.Buckets`（`WithNeedBuckets`），`locateBucket` 在 region 内按 bucket key 二分，`SplitKeyRangesByBuckets` 按 bucket 再切任务。client-rust fork 的 PD 请求有 `need_buckets` 参数，但 region cache 不保存 bucket，也没有 `KeyLocation.Buckets`、`locateBucket`。移植需要：region cache 保存并更新 bucket（含 bucket 版本与 TiKV 返回的 bucket 版本不符时的刷新），`buildCopTasks` 按 bucket 切分，任务带 `bucketsVer`。这个 playground 上 bucket 是关闭的，移植后任务数与命中数都不会变；要看出效果，需要打开 TiKV 的 `coprocessor.enable-region-bucket` 并重启共享的 TiKV（没有做）。

## 6. 决定

### 需要负责人决定

见 A3-copr-cache §6（确认 spec；淘汰与准入策略；按实际字节记账）。本块没有其他需要负责人决定的点。

### 维护者已定

- 数据零拷贝的方式（§3.2）、`new_store` / `new_store_with_cache` 的签名与进程级缓存（A3 §3.6）、paging 区间的读取时机（§3.3，照 Go）。
- govec 领域的划分与 `Len` / `String` 的豁免。
- metrics 定义放在 `tidb-metrics`（与其他 `tidb_distsql_*` 一起）。

---

本文所用 ID：

- A3：缓存的实现例外；A3-copr-cache 为其中 coprocessor cache 的 spec。
- D07.2：coprocessor 客户端块；D07.3：distsql 块；D07.4：coprocessor cache 块（本块）。
- N0：crate 分层（基础设计 spec）。
