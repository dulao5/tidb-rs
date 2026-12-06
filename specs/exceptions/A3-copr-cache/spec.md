# A3（coprocessor cache）：coprocessor 响应缓存（实现例外 spec）

状态：**已确认（2026-12-06，负责人在 #817 讨论中）**（2026-12-06 起草）。负责人确认本 spec（决定 1）、按实际字节记账（决定 3），并在 Rust 缓存库与自行实现的对比调研和 TPC-H 实测之后，决定保留自研的抽样最久未用淘汰（决定 2）。类型：实现例外（A3"缓存"的 coprocessor cache 部分；plan cache 见 [A3-plan-cache](../A3-plan-cache/spec.md)，infoschema v2、统计信息缓存各自另写 spec）。所属块：coprocessor cache（D07.4，块 spec 见 [D07.4](../../D07.4-copr-cache/spec.md)），crate `tidb-store`（模块 `copr::coprocessor_cache`）。

起因：#791。TPC-H Q3 上 tidb-rs 与 Go 的差距全部来自 Go 默认打开的 coprocessor cache（#787：两边都关掉时 Q3 为 Go 的 1.01×；Go 打开时 `orders` 扫描热身后命中 96%）。#658 §1 第 4 行、§3 给出的零拷贝方向：条目的数据用引用计数的 `bytes::Bytes`，命中只增加一次引用计数；淘汰用的元数据按 `InstancePlanCacheImpl` 的做法节流写入。

相关：[A3-plan-cache](../A3-plan-cache/spec.md) §3.4（分片表、`last_used` 节流）、决定 4（按实际字节记账）；[N3+A1](../N3-A1-concurrency-memory/spec.md) A1 §3.5（内存数值的兼容契约）；[D07.2 spec](../../D07.2-copr/spec.md) §6.3 第 9、14 条（本 spec 取代这两条中 cache 的部分）；[D07.3 spec](../../D07.3-distsql/spec.md)（`copr_cache_hit_ratio` 的运行时统计）。

引用：TiDB `v8.5.8`（`8b857efa2`），路径相对于 `pkg/`；client-go `c3b5079`；ristretto `v0.1.1`（Go 的缓存实现所用的第三方库）。

## 0. 总结

- **行为照 Go**：配置项与默认值（`tikv-client.copr-cache.*`，默认 1000 MB、500 个 range、10 MB、5 ms），`capacity-mb = 0` 时完全关闭（请求不带 `is_cache_enabled`），哪些请求尝试缓存（请求准入），什么响应放进缓存（响应准入），key 的字节格式，缓存值的有效性检查（region id 相同、缓存的时间戳不大于本次 `start_ts`，然后把版本号放进 `cache_if_match_version` 交给 TiKV 判定），TiKV 报命中时用缓存的数据和 paging 区间，非法命中的报错文本，EXPLAIN ANALYZE 的 `copr_cache_hit_ratio` / `copr_cache: disabled`，metrics `tidb_distsql_copr_cache{type}`，都与 Go 相同。
- **重新设计承载方式**：Go 用 ristretto（异步写缓冲、TinyLFU 准入、按频率抽样淘汰），命中时把缓存数据整块复制一份给本次响应，放入时也复制一份。tidb-rs：
  1. 条目的数据是 `bytes::Bytes`。**命中只增加一次引用计数**，数据不复制；放入时把 TiKV 响应的 `Vec<u8>` 直接转成 `Bytes`（不复制），本次响应和缓存共享同一块内存；
  2. 分片哈希表，每片一把 `parking_lot::RwLock`；查找只持读锁做一次哈希查找和一次 `Arc::clone`；
  3. `Set` 同步生效；淘汰为"抽样 + 最久未用"（每次在整个缓存中随机抽 5 个条目，淘汰最久未用的一个），`last_used` 1 ms 内不重复写（同 A3-plan-cache 决定 7）；
  4. 容量按条目实际持有的字节计（§3.4）；
  5. 一个进程只有一个缓存（同 Go）：首次使用时按全局配置建好，所有 copr store 共享（§3.6）。
- **验收**：Go 单测 `coprocessor_cache_test.go` 全部移植；govec `coprcache` 领域（key、准入、`Len` 的对照，见块 spec）；mock store 上命中 / 失效 / paging 的端到端测试；性能：TPC-H SF1 Q3 热身后墙钟时间与 TiDB CPU **≤ 1.0 × Go v8.5.8（默认配置，两边都开 cache）**，两边都关时不退化（§5）。

## 1. 范围

### 1.1 照 Go 保持不变的行为（L1）

| 行为 | Go 位置 | 说明 |
|---|---|---|
| 配置：`[tikv-client.copr-cache]` 的 `capacity-mb`（默认 1000）、`admission-max-ranges`（500）、`admission-max-result-mb`（10）、`admission-min-process-ms`（5） | client-go `config/client.go:138-150`、`:185-190` | 已在 `tidb-base` 的配置中（`TikvCoprocessorCache`），名字、默认值、TOML 键不变 |
| 构造：`capacity-mb = 0` 时不建缓存；换算成字节后 ≤ 0 时报 `Capacity must be > 0 to enable the cache`；`admission-max-result-mb` 换算后为 0 时报 `AdmissionMaxResultMB must be > 0 to enable the cache`；错误使启动失败（`NewStore` 返回错误） | `store/copr/coprocessor_cache.go:65-76`、`store/copr/store.go:98-102` | |
| 请求准入：只有 `CmdCop` 任务、有缓存、`kv.Request.Cacheable`、range 数不超过 `admission-max-ranges`（0 表示不限）时才建 key | `coprocessor.go:1851-1854`、`coprocessor_cache.go:181-189` | |
| key 的字节格式：1 字节 `Tp`、4 字节小端 `len(Data)`、`Data`、每个 range 2 字节小端长度 + start + 2 字节小端长度 + end，`PagingSize > 0` 时末尾再加 1 字节 `1`；`Tp > 255`、`len(Data) > 2^32-1`、key 长度超过 65535 时报错，此时打 warn 日志 `Failed to build copr cache key`、本次不用缓存 | `coprocessor_cache.go:101-161`、`coprocessor.go:1869-1871` | 逐字节相同（govec 对照） |
| 有 key 时请求带 `is_cache_enabled = true`；缓存中有值且 `RegionID` 等于本任务的 region id、`TimeStamp <= start_ts` 时，`cache_if_match_version = RegionDataVersion`，否则为 0 | `coprocessor.go:1855-1868` | 是否真正命中由 TiKV 按 region 数据版本判定 |
| TiKV 报 `is_cache_hit`：没有对应的缓存值时报 `Internal error: received illegal TiKV response`；否则 hit 计数加 1，响应数据换成缓存的数据；开 paging 时响应的 `range` 换成缓存的 `PageStart`/`PageEnd`；两者都为 nil（放入时没有区间）时 `range` 为 nil，非 nil 的空 key 仍构成区间（放入时 `append([]byte{}, …)` 得到非 nil 的空切片）；有运行时统计时标记 `CoprCacheHit` | `coprocessor.go:1877-1914` | `start_key` 在此之前已经按 TiKV 响应的 `range`（或任务的第一个 range）取好，照 Go 的顺序 |
| 未命中：miss 计数加 1；有 key、`can_be_cached`、`cache_last_version > 0`、有运行时统计、响应准入通过时放入，值为数据、本次 `start_ts`、region id、`cache_last_version`，以及 paging 区间 | `coprocessor.go:1916-1937` | |
| 响应准入：数据长度为 0 或大于 `admission-max-result-mb` 时不放；paging 任务序号大于 50 时不放；处理时间（TiKV 返回的 `ProcessTime`）小于 `admission-min-process-ms` 时不放，paging 任务序号大于 0 时门槛为三分之一 | `coprocessor_cache.go:192-211` | |
| paging：`handleCopPagingResult` 用 `handleCopResponse` **之后**的响应 `range` 计算剩余区间（命中时就是缓存中的区间） | `coprocessor.go:1509-1537` | 现有移植在调用前取 `range`，命中时会取错；本块改为调用后取（块 spec §3.3） |
| EXPLAIN ANALYZE：`capacity-mb > 0` 时 `cop_task` 中写 `copr_cache_hit_ratio: <命中数 / 响应数，两位小数>`，否则写 `copr_cache: disabled` | `distsql/select_result.go:1090-1095`、`:1146-1156` | D07.3 已移植，本块让命中数有真实值 |
| metrics：`tidb_distsql_copr_cache{type="hit"|"miss"|"evict"}`，hit / miss 在上面两处各加 1，evict 每淘汰一个条目加 1 | `metrics/distsql.go:70-75`、`store/copr/metrics/metrics.go:24-37` | 名字、标签、help 文本不变；evict 的数值随淘汰算法不同（§4 第 1 条） |
| 一个进程一个缓存：driver 用全局配置调用一次 `copr.NewStore`，`capacity-mb` 是整个进程的上限 | `store/driver/tikv_driver.go:230-231`、`store/copr/store.go:98-110` | tidb-rs 的服务器建了几个 copr store，它们共享同一个缓存（§3.6） |
| `Store.Close` 关闭缓存，之后 `Get` 返回空、`Set` 返回 false | `store.go:113-118`、ristretto `Close` | 缓存共享，关闭任一 store 即关闭这个缓存（§3.6） |

### 1.2 重新设计的部分（本例外替换的 Go 范围，宪章第三条 4）

| Go | 替换为 | 标注 |
|---|---|---|
| ristretto `Cache`（`coprCache.cache` 字段：`NumCounters`、`MaxCost`、`BufferItems: 64`、异步 `setBuf`、TinyLFU 准入、抽样 LFU 淘汰、key 只存 64 位哈希、`OnEvict`） | 分片哈希表 + 抽样最久未用淘汰（§3.2、§3.3）；`OnEvict` 的计数在淘汰处直接加 | `go-dep:` 不移植 ristretto；`newCoprCache` L2 |
| `coprCache.Get` 中的 key 相等再检查（ristretto 只按哈希存，"does not handle hash collision"） | 表按完整 key 查找，没有哈希冲突；函数保留 | `Get` L2 |
| `coprCache.Set` 交给 ristretto（异步，缓冲满时丢弃并返回 false） | 同步放入；单个条目超过总容量时返回 false（ristretto 的 `policy.Add` 同样拒绝） | `Set` L2 |
| `coprCacheValue.Len`（`unsafe.Sizeof` = 120 + 各切片长度）与 ristretto 每项另加的 `itemSize`（56） | 实际持有的字节（§3.4） | `Len` L2 |
| `handleCopCache` 命中时 `make + copy` 缓存数据、放入时 `make + copy` 响应数据 | 不复制：`Bytes` 共享（§3.1） | `handleCopCache` L2 |

### 1.3 不在本 spec

- TiKV 侧的缓存判定（`cache_if_match_version` 与 region 数据版本的比较）属于 TiKV，不变。
- 下游解码（`SelectResult` 把响应解成 `tipb.SelectResponse`、chunk）照旧从 `&[u8]` 解码；让命中的数据零拷贝进入列（N5a `Shared`）需要改 distsql 的解码入口，另议（#658 §3）。
- telemetry 的命中率分段计数（`telemetry.CurrentCoprCacheHitRatio*`）属于 X（不移植），D07.3 已省略。

## 2. Go 的承载方式

- `coprCacheValue` 是指针，放入 ristretto 后被所有读者共享；Go 不改它，但为了让响应和缓存互不影响，命中时复制 `Data`（最大 10 MB）和 paging 区间，放入时也复制响应数据（`coprocessor.go:1883-1895`、`:1921-1933`）。
- ristretto 的 `Set` 先更新已有 key（`store.Update`），新 key 进入 64 项的缓冲 channel，由后台 goroutine 交给 TinyLFU 策略：容量够就放入，不够时与抽样出的条目比较估计频率，新条目频率低就被拒绝；缓冲满时直接丢弃。因此 Go 中 `Set` 之后立刻 `Get` 不一定命中（Go 的单测要 `time.Sleep(50ms)`）。
- `Get` 也会把 key 的哈希写进读缓冲，用于频率统计。

## 3. Rust 设计

### 3.1 数据的所有权（零拷贝）

- `CoprCacheValue { key: Bytes, data: Bytes, time_stamp, region_id, region_data_version, page_start: Option<Vec<u8>>, page_end: Option<Vec<u8>> }`，放在 `Arc` 里，只读（创建后不改）。`page_start`/`page_end` 用 `Option` 保留 Go 中 nil 与空切片的区别（放入时 `append([]byte{}, …)` 得到非 nil 的空切片，命中时据此决定 `range` 是否为 nil）。
- client-rust fork 的 `coprocessor::Response.data` 是 `Vec<u8>`（`third_party` 不改）。`CopResponse` 增加一个字段 `data: Option<Bytes>`：设了它时 `get_data()` 返回它，`pb_resp.data` 为空。
  - **命中**：`resp.data = Some(value.data.clone())`，一次原子加，不复制。
  - **放入**：`Bytes::from(std::mem::take(&mut pb.data))`（prost 解码出的 `Vec` 容量等于长度，转换不复制、不重新分配），本次响应持有一份引用，缓存持有一份。
  - 不进缓存的响应不经过这个字段，路径与现在相同。
- `MemSize`（内存追踪器用）：Go 中命中后 `pbResp.Data` 是缓存数据的副本，`pbResp.Size()` 包含它。Rust 在 prost `encoded_len`（此时 `data` 为空、不计）之外加上字段 1 的编码长度（`prost::encoding::bytes::encoded_len(1, &data)`），数值与 Go 相同。
- 下游 `SelectResult` 解码时把字节拷进 `tipb.SelectResponse`，Go 同样如此（§1.3）。

方案比较：

| 方案 | 做法 | 结论 |
|---|---|---|
| a. 照 Go 复制 | 命中时 `to_vec()` 放回 `pb_resp.data` | 每次命中复制最多 10 MB，与 #658 的方向相反。否决 |
| b. 改 fork 让 `Response.data` 为 `Bytes` | prost `bytes = "bytes"` | 要改 `third_party` 和所有读 `data` 的地方，收益与 c 相同。否决 |
| c. `CopResponse` 旁挂 `Option<Bytes>`（本 spec） | 见上 | 改动只在 `copr` 模块内；`get_data()` 的调用方不变 |

### 3.2 存储与并发

- 分片数为 2 的幂，至少 64，每 CPU 4 片（与 A3-plan-cache §3.4 相同）。key 用表的随机种子哈希（`std` 的 `RandomState`）选分片和桶。
- 每片：`RwLock<Shard>`，`Shard` 有 `HashMap<Bytes, usize>`（key → 槽位）和槽位数组 `Vec<Slot>`（`Slot { value: Arc<CoprCacheValue>, cost, last_used: AtomicU64 }`）。槽位数组用于等概率抽样；删除用 `swap_remove` 并更新被移动槽位的下标。每片另有一个条目数 `AtomicUsize`（在该片写锁下更新，抽样时不加锁读取）。key 只存一份字节（map 的 key 与 `value.key` 是同一个 `Bytes` 的两个引用）。
- `Get`：读锁内一次哈希查找、一次 `Arc::clone`；`last_used` 与当前时间相差超过 1 ms 才写（原子写，读锁下即可）。读锁内不分配、不求值、不跨 `.await`。
- `Set`：写锁内插入或替换（替换时先减去旧条目的代价，同 ristretto 的 `store.Update`）；总代价是一个全局 `AtomicI64`。
- 被淘汰、被替换的值收集起来，**在锁外释放**（释放 10 MB 的 `Bytes` 不在锁内进行）。

### 3.3 淘汰

- 插入后（已释放插入用的写锁）总代价超过容量时抽样淘汰：每轮抽 5 个条目，每个条目在全部条目上等概率抽取：按各分片的条目数（不加锁读取）把一个 `[0, 总条目数)` 的随机数映射到分片和槽位，只持该分片的读锁读出 key 与 `last_used`；落在刚插入的条目上、或该分片在读取之后变了（槽位不存在）时重抽，8 次都不成时退回为从随机分片顺延到下一个非空分片取一个（只在并发修改很频繁时发生）；然后对 `last_used` 最小的那个所在的分片加写锁删除它（这期间已被别的线程删除或替换时不删，重新抽样）。重复直到总代价不超过容量或只剩新条目。任何时候只持一把锁。
- 不在插入所在的分片内抽样：条目数远少于分片数时（如几十个大条目、64 个分片），一个分片里往往只有一两个条目，分片内抽样等于随机淘汰。也不用"随机分片、空则顺延"作主路径：排在 k 个空分片之后的分片被选中的概率是 (k+1)/n，条目少时几个条目占去大部分样本。
- 新条目总是放入（没有 TinyLFU 的频率准入）；单个条目的代价超过总容量时 `Set` 返回 false。
- 每淘汰一个条目，`tidb_distsql_copr_cache{type="evict"}` 加 1。
- 随机数用缓存级的 splitmix64（一个原子计数器），不引入新依赖。

### 3.4 内存记账

- 条目的代价 = `CoprCacheValue` 结构体大小 + `Arc` 头 + 槽位与 map 项的大小 + key 字节数 + 数据字节数 + paging 区间字节数。即这个条目在缓存中实际占用的内存（数据按 `Bytes` 的长度计；prost 解码的 `Vec` 容量等于长度）。
- 与 Go 的差别：Go 记 120 + 各切片长度 + ristretto 的 56，Rust 的固定部分约 250 字节。条目的固定开销相对数据（准入要求处理时间 ≥ 5 ms，数据通常 KB 到 MB 级）可以忽略，同一 `capacity-mb` 下能放的条目数与 Go 基本相同。
- 被淘汰但仍被进行中的响应引用的数据，在最后一个引用释放时归还（`Bytes` 的引用计数），这段时间内实际内存可能短暂超过容量，Go 中命中时复制出的副本也是同样的情况。

### 3.5 关闭

- `Store::close` 调 `CoprCache::close`：置关闭标志，然后逐片在写锁下清空（锁外释放）；之后 `Get` 返回 `None`、`Set` 返回 false，与 ristretto 关闭后相同。
- 与 `close` 并发的 `Set`：`Set` 在分片写锁内再检查一次关闭标志。`close` 先置标志再逐片加锁清空，所以一个 `Set` 要么在该片被清空之前放入（随后被清空），要么在之后拿到锁、看到标志并返回 false；关闭之后缓存里不会留下条目。

### 3.6 一个进程一个缓存

- Go 的 TiDB 只有一个 store，driver 用 `config.GetGlobalConfig().TiKVClient.CoprCache` 调用一次 `copr.NewStore`，所以只有一个缓存，`capacity-mb` 是整个进程的上限。tidb-rs 的服务器建了三个 copr store（控制面的 `KvClient`、新栈用的驱动 `TikvStore`、PoC 读路径的 `KvClient::from_driver_store`）。
- `coprocessor_cache::process_copr_cache()`：进程级的 `OnceLock`，首次调用时按全局配置建缓存（`new_copr_cache`），之后每次返回同一个 `Arc<CoprCache>`（关闭时为 `None`）；配置错误保存下来，每次调用都返回同一个错误。
- `store::new_store(s, pool, seed)`（签名与本块之前相同）使用这个缓存，所以 PoC 的调用点不需要改动，与本块之前逐字相同。驱动用 `new_store_with_cache(s, process_copr_cache()?, pool, seed)`，配置错误使打开失败，与 Go 的 `NewStore` 返回错误相同（服务器先读配置、再打开 store，所以缓存按最终的配置建）。`new_store_with_cache` 也供测试传入自己的缓存。
- `Store::close` 仍关闭缓存（Go 的 `Store.Close`）。缓存共享，关闭任一 store 就关闭了整个进程的缓存；服务器只在退出时关闭 store，之后各 store 都按没有缓存处理（`Get` 返回 `None`、`Set` 返回 false）。

## 4. 与 Go 的差异（全部登记）

1. **淘汰与准入策略**（决定 2）：Go 的 TinyLFU 会拒绝估计频率低的新条目，并按频率淘汰；Rust 总是放入，按最久未用抽样淘汰。容量不够时，哪些条目留在缓存里、命中率与 `evict` 计数可能不同；容量够时两者都不淘汰，行为相同。只有在缓存写满时可以观察到（`copr_cache_hit_ratio`、metrics）。实测两者接近（§6 决定 2 的依据）：TiDB 给 ristretto 的 `NumCounters` 只有 `max(容量/10MB×2, 10)×10`（`coprocessor_cache.go:77-83`，默认 1000 MB 时 2000 个），TinyLFU 每 2000 次访问就把频率减半，频率准入近乎不起作用。
2. **容量的记账**（决定 3）：§3.4。
3. **`Set` 同步生效**（维护者已定）：Go 的 `Set` 经异步缓冲，之后立刻发出的同一请求可能还看不到；Rust 立刻可见。Go 本身不确定（取决于后台 goroutine 的调度与缓冲是否满），Rust 取 Go 也可能给出的结果（宪章第九条 2）。
4. **不复制数据**（内部）：命中与放入都不复制（§3.1）。
5. **没有哈希冲突**（内部）：按完整 key 查找；Go 的 key 相等再检查保留但不会失败。

## 5. 验收

### 5.1 行为对照

- 移植 `coprocessor_cache_test.go` 的 6 个测试：`TestBuildCacheKey`、`TestDisable`、`TestAdmission`、`TestCacheValueLen`（数值按 §3.4 改为性质：代价随各字段长度线性增加）、`TestGetSet`（去掉 sleep）、`TestIssue24118`。
- govec `coprcache`（块 spec §5）：`coprCacheBuildKey` 的随机请求逐字节对照、两个准入函数的边界、`newCoprCache` 的错误。
- mock store 端到端（`crates/store/tests/copr_iter.rs`）：第一次未命中并放入、第二次带 `cache_if_match_version` 且 TiKV 报命中时返回缓存数据并标记 `copr_cache_hit`；region id 不同、`start_ts` 小于缓存时间戳时不带版本；`Cacheable = false`、range 数超限时不带 `is_cache_enabled`；处理时间不足、数据为空、paging 序号超过 50 时不放入；paging 命中时剩余区间按缓存的区间计算；非法命中报错；`capacity-mb = 0` 时请求与现在完全相同。
- 命中零拷贝：测试中断言两次命中拿到的 `get_data()` 指向同一块内存（指针相等）。
- 一个进程一个缓存：`process_copr_cache()` 两次返回同一个 `Arc`；两个 store 共用一个缓存时，一个放入的条目另一个能命中（第二个 store 的 TiKV 不再计算），关闭其中一个后另一个也不再命中；各有缓存的两个 store 互不命中。
- 淘汰：容量很小时总代价始终不超过容量；最久未用的条目先被淘汰（多次抽样下统计成立）；被淘汰的值在锁外释放；并发 `Get`/`Set` 下总代价与各条目代价之和相等；条目远少于分片时抽样在条目上近似等概率（每个条目的抽中次数在期望的 ±25% 内）；与 `close` 并发的 `Set` 结束后缓存为空、总代价为 0。

### 5.2 性能

- TPC-H SF1 Q3（playground，1 PD、1 TiKV），热身后墙钟时间与 TiDB CPU **≤ 1.0 × Go v8.5.8 默认配置（两边都开 cache）**；同时报告 TiKV CPU 与命中率（EXPLAIN ANALYZE 的 `copr_cache_hit_ratio`）。
- 测量方法：两边的缓存要有相同的历史。也就是两边同时重启，交替跑相同的热身，然后用交替顺序计时。paging 序号 > 50 的页不放入，而序号取决于每次执行的发出顺序，所以哪些页留在缓存里取决于缓存建好以来的全部执行。缓存历史不同时，同一条查询的 TiKV CPU 可以相差 1.4–1.8 倍（D07.4 §5.2）。
- 门槛不依赖 region bucket：playground 的 TiKV 没有 bucket，Go 与 tidb-rs 的任务切分相同（D07.4 §5.2）。
- 两边都关（`capacity-mb = 0`）时 Q3 与 8 条验收查询不退化（相对本块之前的 tidb-rs）。
- 结果行与 EXPLAIN（去掉 estRows / 执行信息）与 Go 相同。

## 6. 需要负责人决定（宪章第九条 1）

1. **确认本 spec**（第九条 1(b)）。**已决定（2026-12-06）：确认。**
2. **淘汰与准入策略**（第九条 1(a)：容量写满时命中率与 metrics 可观察）。**已决定（2026-12-06）：保留自研的抽样最久未用、总是放入（§3.3）。** 依据（完整报告：[eviction-research.md](eviction-research.md)，摘要如下）：
   - 按 TiDB 参数回放 ristretto v0.1.1，草稿与 Go 的命中率在 Zipf、突发扫描、热点漂移三种合成负载上相差不超过 0.01，在交错扫描污染负载上草稿高 0.03–0.04。
   - TPC-H 实测（12 条查询混合，1 / 4 客户端，容量 16 / 64 / 256 / 1000 MB）：自研、quick_cache、Go（开 cache）三者命中率相差不超过约 3 个百分点；1000 MB 时不发生淘汰。未命中主要来自准入规则，不来自淘汰。
   - Rust 缓存库：stretto 实测内存可超容量 18 倍；mini-moka 停更且有未关闭的内存安全 issue；foyer 依赖重；moka 新增 4 个 crate、97 处 unsafe；quick_cache 是最好的备选（1 个 crate、最快），但容量按分片切分，且命中率与 Go 不同。
   - TiKV 对同类问题也是手写分片表加锁，没有使用缓存库。
   - 自研实现零 unsafe、零新依赖，约 250 行。
   原建议：抽样最久未用、总是放入（§3.3）。理由：实现小（约 200 行），命中路径只有读锁和节流的原子写；Go 的 TinyLFU 需要计数草图、门卫与异步缓冲，移植量大，而默认 1000 MB 在常见负载下很少写满。备选：照 ristretto 移植 TinyLFU 准入（计数草图 + 门卫），命中率在写满时更接近 Go。
3. **容量按实际字节记账**（第九条 1(a)：资源行为）。**已决定（2026-12-06）：按实际字节。**建议：按条目实际占用的内存（§3.4），与 A3-plan-cache 决定 4、A1 一致。缓存每个进程只有一个（§3.6），所以这个上限约束的是整个进程，与 Go 相同。备选：照 Go 公式（120 + 各切片长度 + 56），记账数值与 Go 相同但不反映 Rust 的实际内存。两者每条只差约 100 字节。

## 7. 维护者已定（宪章第九条 2）

- 数据的承载方式（§3.1 方案 c）、分片与锁（§3.2）、随机数来源、`last_used` 节流 1 ms：内部设计。
- `Set` 同步生效（§4 第 3 条）。
- `handleCopPagingResult` 改为在 `handleCopResponse` 之后取 `range`：照 Go 的顺序，修正现有移植的偏差。

## 8. 风险

1. **TinyLFU 缺位时的扫描污染**：理论上大量只出现一次、但处理时间超过 5 ms 的请求会挤掉热点条目。实测在 TiDB 的 ristretto 参数下 Go 的频率准入同样挡不住它们（扫描污染负载下 Go 的命中率不高于草稿，见 §6 决定 2），所以这不是相对 Go 的退化。若将来在真实负载上看到淘汰成为瓶颈，再考虑 quick_cache 一类的抗扫描策略（本地原型分支 `maya/qc-proto` 保留，适配层约 150 行）。
2. **热点条目的引用计数争用**：所有会话命中同一条目时，`Arc` 与 `Bytes` 的引用计数落在同一缓存行上。每次命中各 1 次原子加减，相对一次 TiKV RPC 可以忽略。
3. **几个 copr store 共享一个缓存**（已按 §3.6 解决：一个进程一个缓存，`capacity-mb` 约束整个进程）。剩下的风险：关闭任一 store 会关闭共享的缓存。现在只在服务器退出时关闭；以后若有运行中替换 store 的路径，要改为不关闭共享缓存（或按引用计数在最后一个 store 关闭时关闭）。

## 9. 评审检查项

- [ ] §1.1 每一行与 Go 源码逐条核对（行号基于参照树）。
- [ ] key 格式由 govec 逐字节对照。
- [ ] 命中路径不复制数据（指针相等的测试）；读锁内无分配、无 `.await`。
- [ ] `capacity-mb = 0` 时请求与本块之前完全相同（测试）。
- [ ] §6 的 3 项由负责人决定，结果写回本 spec。

---

本文所用 ID：

- A1：统一内存模型（基础设计 spec，与 N3 合写）。
- A3：缓存的实现例外（coprocessor cache、plan cache、infoschema v2、统计信息缓存）。
- D07.2：coprocessor 客户端块；D07.3：distsql 块；D07.4：coprocessor cache 块。
- N3：并发、取消与错误边界（基础设计 spec）；N5a：根节点的列格式（基础设计 spec）。
