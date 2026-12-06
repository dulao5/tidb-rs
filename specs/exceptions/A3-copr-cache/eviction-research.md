# coprocessor cache 的承载方式：Rust 缓存库、TiKV 的做法、自研实现与基准测试

日期：2026-12-06。对象：tidb-rs coprocessor cache（A3 例外 spec `specs/exceptions/A3-copr-cache/spec.md`，草稿实现 `crates/store/src/copr/coprocessor_cache.rs`）。

标注约定：**【实测】** 指本机实际跑出来的数字；**【源码】** 指从下载的源码中读到的内容（带文件和行号）；**【推断】** 指据此得出的判断，没有直接验证。

测试机器：Apple M4 Pro，12 核，48 GB 内存，macOS（Darwin 27.0.0），rustc 1.99.1，go 1.25.6。

## 0. 结论

1. **Go 实际的命中率行为由 TiDB 的 ristretto 参数决定，不由 TinyLFU 算法本身决定。** TiDB 把 `NumCounters` 设为 `max(容量/10MB×2, 10)×10`（`coprocessor_cache.go:77-83`），默认 1000 MB 时只有 2000 个计数器。TinyLFU 每 2000 次访问就把频率减半（ristretto `policy.go:376-415`，`resetAt = numCounters`），所以频率准入近乎无效。【实测】按 TiDB 参数用 ristretto v0.1.1 回放同一组 trace，每次 `Set` 后 `Wait()`，得到的命中率与草稿的"抽样最久未用"在 Zipf、突发扫描、热点漂移三种负载上相差不超过 ±0.01；在交错扫描污染负载上，**草稿比 Go 还高 0.03–0.04**（§4.2）。spec §8 风险 1 与实测不符。
2. **Go 的 `Set` 不是立即可见的。** 【实测】紧接着的 `Get` 只有 0.02% 命中，10 ms 后 100% 命中。所有 Rust 候选（包括草稿）都是 100% 立即可见。草稿 spec §4 第 3 条说"取 Go 也可能给出的结果"，这个论证成立。
3. **命中路径的性能不是区分点。** 【实测】草稿单线程每次命中约 105 ns，8 线程约 36 Mops/s，与值大小无关（零拷贝）。Go 的 `Get` 约 71 ns，但 TiDB 命中后要整块复制数据：64 KB 约 4 µs，1 MB 约 51 µs。quick_cache 最快（单线程 27 ns），moka、foyer 在 8 线程下掉到 5–7 Mops/s。即便如此，这也是每秒最多几万次查找（每个 cop task 1–2 次）所需速度的百倍以上。
4. **候选库：**
   - **stretto 0.9 不可用**。【实测】它在 insert 时先把条目放进存储，再异步交给策略。生产速度快时策略线程追不上，**常驻数据达到容量的 18 倍**（容量 142 MiB 时常驻 2.6 GiB）。
   - **foyer-memory**：依赖重（新增 8 个 crate），命中路径扩展性差。
   - **mini-moka**：近 3 年没有发版，没有淘汰回调，有一个未关闭的 UAF issue（#53）。
   - **moka**：可用，命中率最高（比 Go 高 10–35 个百分点）。代价是新增 4 个 crate、约 8.6k 行非测试代码、97 处 `unsafe`，并有未关闭的崩溃、泄漏 issue。
   - **quick_cache**：只新增 1 个 crate（其余依赖都已在 tidb-rs 的 lockfile 里），约 3.3k 行，同步插入，有淘汰钩子，最快，命中率比 Go 高 5–25 个百分点。但容量按分片切开，10 MB 的条目要求显式设置分片数。
5. **建议：保留自研实现（方案 A）。** 它是唯一在命中率上与 Go 行为对齐的方案；缓存部分约 250 行；TiKV 对同类问题也是手写分片表加锁（§2）。可选做两处小优化（单次哈希、命中时不读时钟），每次命中可省约 40 ns。如果负责人更看重"写满后命中率高于 Go"，备选是 **quick_cache（方案 B）**，不选 moka：依赖和 `unsafe` 少一个数量级，命中路径快 4–7 倍。两种情况下要改的 spec 和代码见 §5。

## 1. Rust 缓存库

### 1.1 行为对比

| | 草稿（自研） | moka 0.12.16 (`sync::Cache`) | stretto 0.9.0 | quick_cache 0.7.0 | foyer-memory 0.22.6 | mini-moka 0.10.3 |
|---|---|---|---|---|---|---|
| 准入 | 无（总是放入） | TinyLFU：容量不够时，新条目频率要高于被挤出条目之和才准入【源码 `sync/base_cache.rs:1689-1756`】 | TinyLFU（ristretto 移植）+ 抽样 LFU | 新条目进 cold 区，ghost 列表记住近期被淘汰的 key，再来时进 hot 区（Clock-PRO 变体，接近 S3-FIFO）【源码 `lib.rs:5-10`、`shard.rs:1108-1160`】 | 可选：LRU（默认）、S3-FIFO、w-TinyLFU、FIFO、SIEVE | TinyLFU |
| 淘汰 | 全缓存等概率抽 5 个，淘汰最久未用的那个 | 主区 LRU | 抽 5 个，淘汰估计频率最低的 | cold/hot 两个 CLOCK 环 | 按所选策略 | LRU |
| insert 何时可见 | 同步，立即可见 | 立即写进并发表，策略异步；之后可能被 TinyLFU 拒绝并删掉【源码 `base_cache.rs:1495-1560`；实测 §4.3：写满时 12% 的新条目被删】 | **先放进存储，再经条带缓冲（每条带 64 条或 500 ms）交给后台线程的策略**【源码 `cache/sync.rs:778-830`、`cache.rs:675`、`insert_stripe.rs:39`】；与 ristretto v0.1.1 不同，后者在策略接受后才放进存储 | 同步 | 同步 | 同步写表，策略异步 |
| 按字节计容量 | 是（实际字节） | `weigher -> u32`，总容量 u64 | `cost: i64` | `Weighter -> u64`。**容量按分片均分，每片独立淘汰**，单个条目超过分片 hot 区（默认 97%）即拒绝【源码 `sync.rs:141-160`、`shard.rs:1117-1125`】 | `weighter -> usize`，按分片均分（默认 8 片） | `weigher -> u32` |
| 每条目固定开销 | 216 B（实测） | 较大（多次分配，key 存两份，issue #473）【推断】 | 较大 | 21 B + K + V【源码 `lib.rs:47-55`】 | Record + 链表节点 | 类似 moka |
| 命中路径 | 分片读锁、SipHash 2 次、`Instant` 读 1 次、`Arc` 克隆、`last_used` 最多每 ms 写 1 次 | 无锁表（cht + epoch），每次命中往 crossbeam channel 送一条读记录（满了就丢），可能顺带执行 housekeeping【源码 `base_cache.rs:467-480`】 | 分片 `RwLock`，**`ValueRef` 持有分片读锁**【源码 `utils.rs:39-42`】 | 分片读锁加一次原子加【源码 `shard.rs:575-590`】 | S3-FIFO 取读锁，**LFU、LRU 取写锁**【源码 `raw.rs:755-770`、`lfu.rs:372`、`s3fifo.rs:309`】 | 分片锁 + 读日志 |
| 零拷贝返回 `Arc` | 能 | 能 | 能 | 能 | 能 | 能 |
| 淘汰计数 | 自己加 | `eviction_listener`（`RemovalCause::Size`） | `CacheCallback::on_evict` | `Lifecycle::on_evict`（超大被拒也走 `on_evict_cold`，要区分）【源码 `lib.rs:228-262`】 | `EventListener::on_leave(Event::Evict)` | **无** |
| 后台线程 | 无 | 无（v0.12 起） | **有** | 无 | 无 | 无 |

### 1.2 规模与依赖（【实测】，用 `tools/loc.py` 统计 crates.io 源码；"新增 crate"相对 tidb-rs 当前 `Cargo.lock`）

| crate | 版本 | 非测试代码行 | `unsafe` 次数 | 传递依赖（含自身） | tidb-rs 需新增的 crate |
|---|---|---|---|---|---|
| 草稿 | — | 384（整个模块；缓存结构约 250） | 0 | — | 无 |
| moka（sync，不含 `future/`） | 0.12.16 | 8 645（全部 13 240） | 97（全部 102） | 17 | moka、crossbeam-channel、tagptr、portable-atomic |
| stretto | 0.9.0 | 8 643 | 0 | 35 | stretto、crossbeam-channel、seahash、wg、xxhash-rust |
| quick_cache | 0.7.0 | 3 335 | 46 | 12 | **只有 quick_cache** |
| foyer-memory + foyer-common | 0.22.6 | 4 194 + 1 388 | 58 + 7 | 45 | 8 个（foyer-memory、foyer-common、foyer-tokio、foyer-intrusive-collections、asyncband、datasketches、mixtrics、memoffset） |
| mini-moka | 0.10.3 | 3 730 | 53 | 22 | — |

### 1.3 维护与风险（crates.io API 与 GitHub，2026-12-06 查询）

| crate | 最近发版 | 节奏 | 下载量（总 / 近 90 天） | 反向依赖 | MSRV | 许可 | 值得注意的未关闭 issue |
|---|---|---|---|---|---|---|---|
| moka | 0.12.16（2026-08-09） | 每 1–3 个月 | 1.78 亿 / 5 678 万 | 790（hickory-resolver、iceberg、foyer-memory…） | 1.71.1 | (MIT OR Apache-2.0) AND Apache-2.0 | #620 `get_with` 泄漏、#605 deque 崩溃、#600 偶发 SIGSEGV、#609 审计 bug、#498 尾延迟、#543/#572 带 weigher 时超容量 |
| quick_cache | 0.7.0（2026-06-27） | 每 0.5–2 个月 | 3 799 万 / 1 253 万 | 138（lance-core、lsm-tree、surrealkv、servo-net…） | 1.85 | MIT | 只有 3 个功能请求；已关闭的 #26、#55、#65 都是分片切容量导致提前淘汰或拒绝大条目，作者的答复是手动设置分片数 |
| stretto | 0.9.0（2026-05-12），之前一次 0.8.4（2024-04） | 不规律 | 51 万 / 9 万 | 8 | 1.85.0 | MIT OR Apache-2.0 | #57 竞争、#37 抽样不随机、#30 死锁、#19 条目被误删，都从 2022–2023 年开放至今 |
| foyer | 0.22.6（2026-09-09） | 频繁 | 1 556 万 / 428 万 | 31（slatedb、deltalake-core、opendal…） | 1.91.0 | Apache-2.0 | 内存层 #1385；磁盘层 UAF #1286、UB #1223 |
| mini-moka | 0.10.3（2024-01-08） | 停滞 | 1 076 万 / 268 万 | 42 | 1.61 | MIT OR Apache-2.0 | #53 UAF/SIGSEGV、#56 Miri 违规 |

其他检索过但没有进一步测试的：TinyUFO 0.9.1（pingora）、lru 0.19、clru、schnellru（都是单线程 LRU，等于草稿的做法再多一个依赖）、sieve-cache 1.2。它们都没有超过上表候选的理由。

## 2. TiKV 的做法

TiKV 源码 commit `78aedc1c8`（master 分支，不是 v8.5.8）。

| 场景 | TiKV 的选择【源码】 | 理由 |
|---|---|---|
| `tikv_util/src/lru.rs` | 自写 HashMap + 侵入式链表；抽样提升（`sample_mask`，L68-74、L394-398），精确弹出表尾（L356-369）；`SizePolicy` 可按字节计，`EvictPolicy` 可插拔（L155-217）；本身不是 `Sync` | #8343、#10252、#15747 |
| 并发有界缓存 `txn_status_cache.rs` | 128 个 `CachePadded<parking_lot::Mutex<LruCache>>` 分片，fxhash 选片（L149、L285-297、L424-425），大事务单独一个缓存 | 注释："make the lock more fine-grained"（L275-279） |
| Raft entry cache | 按位置截断，精确记字节，内存紧张时淘汰一半（`entry_storage.rs:154-229`、`:1390-1404`） | `store/config.rs:340-351`，#17488 |
| In-memory engine | 原子记字节（`memory_controller.rs`）；每 5 分钟按读流量 top-N 且 MVCC 放大 ≥ 10 离线决定准入；淘汰按 cop 请求数的滑动平均（`region_stats.rs:154-372`） | `config.rs:29-32`（"saving about 20% of unified read pool CPU"），#17023 |
| 缓存 crate、TinyLFU | 都没有用（lockfile 中的 lru 0.16 只是 aws-sdk-s3 的传递依赖） | — |
| RocksDB block cache | 总是 `LRUCache`，64 分片，自动降低分片数保证每片 ≥ 128 MiB（`src/storage/config.rs:342-366`），不用 HyperClock | "If a shard is too small…"（`src/config/mod.rs:108-110`） |
| coprocessor cache 的 TiKV 侧 | 不存任何东西：版本号匹配就走 `CachedRequestHandler`，返回空响应、`is_cache_hit = true`（`src/coprocessor/cache.rs:12-37`、`endpoint.rs:244-248`、`:576-583`）；由扫描器判断 `can_be_cached`（`dag/mod.rs:218-241`，#7095） | #6076、#7095 |

对我们的启示【推断】：
- TiKV 对同类问题的做法就是分片 + 每片一把锁 + 自写淘汰，没有引入第三方缓存库。
- 它刻意避免分片过小，并按全局内存预算控制。草稿用全局容量正符合这一点；quick_cache 和 foyer 按分片切容量，恰恰是 TiKV 避免的情况。
- 缓存数据的正确性由 TiKV 的版本比较保证，TiDB 侧缓存只需要管容量和命中率。

## 3. 自研实现与各库对比

| 维度 | 草稿 | moka | quick_cache | stretto | foyer |
|---|---|---|---|---|---|
| 与 Go 的命中率是否一致 | **一致**（相差 ≤ 0.01，扫描负载高 0.03–0.04） | 高 10–35 个百分点 | 高 5–25 | 用 Go 参数并 settle 时一致；正常使用时内存超限 | 高 5–25 |
| insert 可见性 | 立即 | 立即，之后可能被删 | 立即 | 立即（内存不受控） | 立即 |
| 命中路径（1 / 8 线程 Mops/s） | 9.6 / 36.0 | 9.5 / 4.9 | 37.6 / 57.9 | 9.5 / 33.5 | 14.3 / 7.5 |
| 写满时读写混合（8 线程） | 6.1 | 5.3 | 19.1 | 无效 | 4.9 |
| 容量语义 | 全局 | 全局 | 按分片 | 全局 | 按分片 |
| 要维护的代码 | 约 250 行 | 0（但有上游崩溃风险） | 约 50 行适配 | — | — |
| 新依赖 | 无 | 4 个 | 1 个 | 5 个 + 后台线程 | 8 个 |

草稿命中路径的 105 ns 由哪些部分组成【实测/推断】：
- `Instant::elapsed()` 约 23 ns（`results/clock.txt`）。
- SipHash 两次约 20 ns（换成 Fx 风格哈希后从 107 降到 85 ns，`results/hit_fxhash.csv`）。
- 其余是读锁、key 比较两次和 `Arc` 克隆。

quick_cache 单次哈希、不读时钟，所以是 27 ns。

## 4. 基准测试

代码在 `bench/`（Rust）和 `goreplay/`（Go，ristretto v0.1.1），原始结果在 `results/`。

公共设置：
- 所有缓存都存 `Arc<CoprCacheValue>`，代价都按草稿的 `len()` 计。
- 草稿模块原样复制，只去掉配置、key 构造和准入函数，metrics 改为本地计数。
- Go 侧完全照 `newCoprCache` 配置，并照 Go 的 `Get` 再比较一次 key。
- key 100 字节；数据大小在 1 KiB–1 MiB 间对数均匀分布（平均 146 KiB），共享一块缓冲区。

### 4.1 命中路径吞吐【实测】

预先放入 1 万个 key，全部命中；值大小 1 KiB、64 KiB、1 MiB 的结果几乎相同（零拷贝），下表列 1 KiB。单位：总 Mops/s；括号内为单线程每次命中的 ns。32 线程超过了 12 个核，只看吞吐。

| 缓存 | uniform 1 线程 | 8 线程 | 32 线程 | zipf0.99 1 线程 | 8 线程 | 32 线程 |
|---|---|---|---|---|---|---|
| 草稿 | 9.56（105 ns） | 35.99 | 37.03 | 11.14 | 31.54 | 30.91 |
| 草稿 + Fx 哈希 | 11.79（85 ns） | 40.30 | 42.22 | 14.63 | 33.81 | 30.96 |
| quick_cache | **37.64（27 ns）** | **57.87** | **63.01** | **44.97** | 37.95 | 32.34 |
| stretto（Go 参数） | 9.49 | 31.19 | 40.74 | 11.17 | 32.86 | 32.08 |
| moka | 9.45 | 4.94 | 7.40 | 12.23 | 4.92 | 13.00 |
| foyer S3-FIFO | 14.32 | 7.47 | 6.22 | 16.07 | 7.00 | 6.01 |
| foyer w-TinyLFU | 10.13 | 5.78 | 5.35 | 11.59 | 4.73 | 4.06 |
| Go `Get`（不复制） | 14.00（71 ns） | 46.97 | 55.00 | 16.34 | 47.40 | 52.96 |
| Go `Get` + 复制（TiDB 的做法），1 KiB | 4.88 | 6.89 | 7.45 | | | |
| 同上，64 KiB | 0.24（4.1 µs） | 0.27 | 0.36 | | | |
| 同上，1 MiB | 0.02（51 µs） | 0.03 | 0.06 | | | |

Zipf 下 32 线程时，所有返回 `Arc` 的实现都收敛到 31–35 Mops/s：热点条目的 `Arc` 引用计数落在同一缓存行上【推断】。

### 4.2 写满后的命中率【实测】

设置：
- 全集 2 万个 key，工作集 2 853 MiB；容量取 5%（142 MiB）和 20%（570 MiB）。
- 每组 100 万次请求，未命中就放入，统计后 50 万次；单线程回放。
- 表中是热点请求的命中率（扫描类负载里的一次性 key 不计）。

四种 trace：
- **zipf**：Zipf 0.99。
- **scan**：50% 是只出现一次的 key，随机交错。
- **burst**：每 10 万次里有 3 万次连续的一次性 key。
- **shift**：热点每 10 万次换一批。

Go 的 `Set` 是异步的，单线程快速回放时策略会落后。真实系统中两次 `Set` 之间至少隔一次 RPC，所以以 **Go（settled）** 为基准，快速回放只作参考。

| 缓存 | zipf 5% | zipf 20% | scan 5% | scan 20% | burst 5% | burst 20% | shift 5% | shift 20% |
|---|---|---|---|---|---|---|---|---|
| **Go，TiDB 参数（settled）** | **0.557** | **0.740** | **0.405** | **0.571** | **0.556** | **0.711** | **0.556** | **0.731** |
| Go，TiDB 参数（快速回放） | 0.514 | 0.707 | 0.336 | 0.494 | 0.138 | 0.303 | 0.515 | 0.725 |
| **草稿** | **0.558** | **0.766** | **0.437** | **0.615** | **0.554** | **0.748** | **0.553** | **0.756** |
| stretto，Go 参数（settled） | 0.553 | 0.744 | 0.395 | 0.571 | 0.559 | 0.721 | 0.559 | 0.735 |
| quick_cache | 0.657 | 0.817 | 0.577 | 0.740 | 0.650 | 0.777 | 0.649 | 0.792 |
| foyer S3-FIFO | 0.676 | 0.814 | 0.680 | 0.817 | 0.674 | 0.814 | 0.659 | 0.779 |
| foyer w-TinyLFU | 0.678 | 0.819 | 0.675 | 0.794 | 0.674 | 0.816 | 0.633 | 0.726 |
| moka | 0.675 | 0.866 | 0.752 | 0.794 | 0.663 | 0.876 | 0.667 | 0.807 |
| moka（每次插入后 `run_pending_tasks`） | 0.766 | 0.869 | 0.752 | 0.837 | 0.781 | 0.871 | 0.706 | 0.808 |
| 参考：Go，计数器 = 10× 条目数（settled） | 0.683 | 0.840 | 0.577 | 0.733 | 0.661 | 0.782 | 0.672 | 0.798 |
| stretto，不 settle（**无效**） | 0.984 | 0.995 | 0.904 | 0.911 | 0.951 | 0.942 | 0.983 | 0.995 |

解读：
- 草稿与 Go（settled）在 zipf 5%、burst、shift 5% 上相差 ≤ 0.003，其余高 0.02–0.04。淘汰次数也接近（zipf 5%：草稿 44.1 万，Go 41.3 万）。
- 用 Go 参数并 settle 的 stretto 与 Go 几乎重合，说明 Go 回放正确。"参考"行说明问题出在 TiDB 的参数：计数器给够时，ristretto 的命中率提高 0.1–0.17。
- stretto 不 settle 时，结束时常驻数据达到 2 588–2 786 MiB，而容量是 142 或 570 MiB；调用 `wait()` 之后才回到容量以内。其他实现都没有超过容量。

### 4.3 insert 可见性【实测】

做法：同一线程依次 `get`（未命中）、`set`、`get`，1 万个新 key。

| 缓存 | 空缓存：立即可见 | 写满：立即可见 | 写满：策略执行后最后 100 个仍在 |
|---|---|---|---|
| **Go ristretto** | **0.02%** | **0%** | 100/100（10 ms 后） |
| 草稿 | 100% | 100% | 100/100 |
| moka | 100% | 100% | **88/100** |
| stretto（Go 参数）/ stretto | 100% | 100% | 99/100、98/100 |
| quick_cache、foyer | 100% | 100% | 100/100 |

### 4.4 写满时的读写混合吞吐【实测】

设置：Zipf 0.99，容量 570 MiB，每组 2 s。插入速率远高于真实情况【推断】。

| 缓存 | 1 线程 Mops/s | 8 线程 | 32 线程 | 命中率 |
|---|---|---|---|---|
| 草稿 | 5.01 | 6.08 | 4.74 | 0.764 |
| 草稿 + Fx 哈希 | 6.09 | 6.06 | 4.97 | 0.763 |
| quick_cache | **22.2** | **19.1** | **16.6** | 0.82 |
| moka | 4.03 | 5.26 | 2.87 | 0.82–0.89 |
| foyer S3-FIFO | 10.1 | 4.87 | 3.80 | 0.81 |
| foyer w-TinyLFU | 8.02 | 4.14 | 3.70 | 0.82–0.84 |
| stretto | — | — | — | 无效（超出容量） |

### 4.5 复现

基准代码（Rust `bench/` 与 Go `goreplay/`）没有入库，保存在维护者本地；下面是当时的命令。

```sh
export PATH=$HOME/.cargo/bin:$PATH
cd work/cache-libs/bench && cargo build --release
./target/release/bench visibility
TRACE_DIR=traces ./target/release/bench ratio
SETTLE=1 CACHES=moka,stretto-go,stretto ./target/release/bench ratio
DUR_MS=1000 ./target/release/bench hit
./target/release/bench mixed
./target/release/bench clock
cd ../goreplay && go build -o goreplay . && ./goreplay ratio ../bench/traces
SETTLE=1 ./goreplay ratio ../bench/traces; COUNTERS=proper SETTLE=1 ./goreplay ratio ../bench/traces
./goreplay hit; ./goreplay visibility
```

局限：
- 合成 trace、单线程回放，没有用真实 TiDB 的 cop 请求分布。
- 32 线程超过了核数。
- 没有测进程 RSS，只按代价记账和常驻 key 统计。
- moka、foyer 用的是默认参数（foyer 默认 8 分片）。

## 5. 建议与各方案需要的改动

### 方案 A（推荐）：保留自研实现

要改的 spec：
- **§8 风险 1 改写**：实测 Go 在扫描污染负载下不高于草稿（5%：0.405 对 0.437；20%：0.571 对 0.615），原因是 `NumCounters` 约 2000、TinyLFU 每 2000 次访问减半。补门卫没有必要。
- **§6 决定 2**：附 §4.2 的表作为证据。
- **§4 第 1 条**："命中率与 evict 计数会不同"改为"实测接近"。
- **§4 第 3 条**：补实测数据（Go 立即可见 0.02%）。
- **§2**：补一句 TiDB 的 ristretto 参数使 TinyLFU 近乎失效（`coprocessor_cache.go:77-83`，ristretto `policy.go:376-415`）。

可选的代码优化（维护者可定）：
1. 只哈希一次（同一个 64 位哈希选分片、也用于表内查找）：约 −20 ns。
2. 命中时不读 `Instant`，改用 CLOCK 式的引用位或计数：约 −23 ns。
3. 去掉 `get` 末尾第二次 key 比较（表已按完整 key 查找）。
4. `sample()` 每次抽样都对所有分片的条目数求和，是 O(分片数)；可维护一个全局计数。只在插入速率极高时有意义。

### 方案 B（备选，负责人更看重写满后的命中率时）：quick_cache 0.7

要改的代码：
- 用 `quick_cache::sync::Cache<Bytes, Arc<CoprCacheValue>, CostWeighter, DefaultHashBuilder, EvictCounter>` 替换 `Shard`、`Slot`、`evict`、`sample`（约 250 行）。
- `Lifecycle::on_evict` 计 evict。超大条目被拒也会走 `on_evict_cold`，所以要保证分片容量大于 10 MB，否则会误计。
- **必须显式设置分片数**，例如 `min(2^k ≤ CPU×4, 容量 / (4 × admission-max-result))`。
- `close` 仍用自己的关闭标志加 `clear()`。

要改的 spec：
- §3.2、§3.3 改写为"S3-FIFO 类策略、容量按分片切分"。
- **§4 第 1 条变为"写满时命中率高于 Go"**，需要负责人认可。
- 新增一条差异："某个分片满了就淘汰，即使别的分片还有空间"（quick_cache issue #55）。
- 新依赖审批。

### 不建议的方案

- **moka**：新增 4 个 crate、97 处 `unsafe`，有未关闭的崩溃、泄漏、尾延迟 issue，8 线程命中路径只有 5 Mops/s。如果采用，spec 要写明"新条目可能事后被删"（写满时 12%），并在 `close` 和测试中调用 `run_pending_tasks()`。
- **stretto**：内存超出容量 18 倍，有后台线程，维护少。
- **foyer-memory**：新增 8 个 crate，按分片切容量，扩展性差。
- **mini-moka**：停更，没有淘汰回调，有 UAF issue。

## 附：主要引用

- Go：`tidb-v8.5.8/pkg/store/copr/coprocessor_cache.go:65-99`、`:163-178`、`:216-223`。
- ristretto v0.1.1（Go module 源码）：`cache.go:224-237`、`:256-293`、`:423-481`（L464 加内部代价）、`policy.go:135-200`（L187 拒绝）、`:313-325`、`:376-415`。
- 草稿：`coprocessor_cache.rs:88`、`:93`、`:103`、`:145`、`:289`、`:349`、`:400`、`:441`。
- Rust crate 源码：crates.io 发布的版本，行号见正文。
- crates.io API：`https://crates.io/api/v1/crates/<name>` 及 `/reverse_dependencies`。
- GitHub issue：moka #498、#543、#572、#600、#605、#609、#620；quick-cache #26、#55、#65；stretto #19、#30、#37、#57；foyer #1385；mini-moka #53。
- moka 的 README：`README.md:79-100`（对比表）、`:585`（"Upgrade TinyLFU to Window-TinyLFU"待办）。
- TiKV（commit `78aedc1c8`）：路径与行号见 §2。
## 6. 补充：TPC-H 实测（2026-12-06）

本地原型：同一个 release 二进制里同时带自研实现与 quick_cache 0.7（环境变量选择，只用于实验，未合入）。playground（1 PD、1 TiKV），TPC-H SF1，12 条能在新栈 strict 下运行的查询（Q1、3、5、6、7、8、9、10、12、13、14、19）按固定的打乱顺序执行；每次冷启动。单客户端 300 次，4 客户端各 150 次。Go v8.5.8 开 cache、同容量作参考。命中率是"单客户端 / 4 客户端"，测试之间的波动约 ±1–3 个百分点。

| 容量 | 自研 | quick_cache | Go |
|---|---|---|---|
| 16 MB | 0.6% / 1.2% | 0.5% / 1.6% | 0.5% / 1.5% |
| 64 MB | 1.6% / 4.4% | 2.4% / 5.3% | 2.3% / 5.0% |
| 256 MB | 14.5% / 22.1% | 17.5% / 22.2% | 17.8% / 21.9% |
| 1000 MB | 29.5% / 41.6% | 29.7% / 41.9% | 28.5% / 40.4% |

- 合成负载上 quick_cache 高 5–25 个百分点，真实负载上没有出现。差距最大的是 256 MB 单客户端（+3 个百分点，墙钟和 TiKV CPU 少约 7%）；1000 MB 时不发生淘汰。
- 原因：未命中主要来自准入规则（结果太小、太大或处理太快的请求不进缓存），单个条目平均 150–600 KB，淘汰策略能起作用的空间小。
- 两种实现的 TiDB CPU 相同；三种容量下 Go 的 TiDB CPU 都多 25–40%。
- 负责人据此决定保留自研实现（2026-12-06）。
