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

  结果行、列名、EXPLAIN（brief）与 Go 相同。cache 开时墙钟比 1.011，**没有达到 ≤ 1.0 的门槛**（TiDB CPU 达到）。命中率差别来自 D07.2 §6.3 第 2 条（client-rust 没有 region bucket）：Go 按 bucket 把 `orders` 扫描切成更多任务（每次 33 个响应、21 个命中），tidb-rs 按 region 切（23 个响应、19 个命中）；单表 `customer` 扫描两边的命中数相同。剩余的 1% 是否来自任务切分的不同，还没有定位。

- 8 条验收查询（每条 2 块）：cache 关时墙钟比 0.965–1.012，TiDB CPU 比 0.60–0.93，相对本块之前无退化；cache 开时 Q5 0.957、Q9 0.828、Q14 1.013、Q19 1.003、Q10 1.019、Q8 1.036、Q12 1.057、Q7 1.072（Q12 的 TiKV CPU 比 1.39：命中率相同，未命中的页更大，推测同样来自任务切分与 paging 序号 > 50 不缓存的组合）。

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
