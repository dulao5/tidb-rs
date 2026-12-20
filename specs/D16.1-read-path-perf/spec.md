# D16.1 读路径性能优化（`rs-native-opt`）

| 字段 | 内容 |
| --- | --- |
| 块 ID | `D16.1` |
| 领域 / 阶段 | `D16 tidb-rs 独立优化（rs-native-opt，不对应 Go 实现）` / `P5` |
| 状态 | 草案，待评审 |
| 负责人批准 | 2026-12-20 同意（DM `661b76ea`） |
| PR 规范 | 必须打 GitHub label `rs-native-opt`，并在 PR 正文注明 `"不对应 Go 实现"` / `"not a Go port"` |
| 评审 | Lucky |
| Spec 代码基线 | `main@21ae6829`（所有 `file:line` 均按此提交核对） |
| Profile 采样基线 | `main@65754c72`（ARM64 Linux `diana-on-leon-vm`，`tc_100k`，见报告 Raft artifact `3aBcGvdsdKWm4WWWMzJxnk`） |

## 1. 背景与非目标

**为什么不做“加载时预解码（列式行 + 已解码索引键 → 行号）”？**
C4 缓存表 CPU 分解（artifact `3aBcGvdsdKWm4WWWMzJxnk`，`tc_100k` 100% 缓存命中）已证明解码本身不是 OLTP 主瓶颈：
- 在 `idx_lookup`、`range_scan`、`index_join` 上，**行解码 + 索引键解码** 合计仅占总 CPU 的 **1.0%–4.7%**（`1.7–8.7 µs/q`），Go v8.5.8 为 **0.7%–5.6%**；即便解码降为 0，Amdahl 上限仅 **1.01x–1.05x**。
- 在 10 万行 `full_scan_tbl` 上，行解码仅占 **11.1%**（`3.53 ms/q`，Go 为 `11.7%`），解码降为 0 上限仅 **1.12x**。
- 即便连带算上“已解码索引键 → 稠密行号”消除 KV 二分查找，`idx_lookup t=8` 的理论上限也仅约 **1.25x**（`range_scan` / `index_join` 仍仅 **~1.04x**），却要引入双内存格式、DDL/Collation 兼容与租约失效复杂度。

**非目标（Explicit Non-goals）**：
1. 不做缓存表加载时预解码、列式行存储或改动 `ImmutableKvCache` 现有字节布局。
2. 本块不包含 `PlanCache/Compiler`（`idx_lookup t=8` 占 `9.3%`）、`Wire IO/TLS`（`17.3%`）、`PD TSO RPC`（`8.4%`）与 `HashAgg`/`ProjectionWorker`（`full_scan_tbl t=8` 占 `29.55% + 9.49%`）。
3. 除明确列出的边界语义差异（如向量化过滤的求值顺序与 NULL 短路时机）外，不改变任何 SQL 结果、错误码、监控口径或 `SHOW` / `KILL` / `OOM` 行为。

## 2. 术语首现说明

| 术语 | 含义 |
| --- | --- |
| `rs-native-opt` | tidb-rs 独有的 Rust 侧性能优化标签与规范，不对应 Go TiDB 上游函数或行为变更。 |
| `ImmutableKvCache` | 缓存表在内存中的只读连续排序 KV 快照（`key_bytes` / `val_bytes` / `ends: Box<[(u32, u32)]>`），替代 Go 红黑树 `MemBuffer`。 |
| `ProcessInfo` / `ConnectionAliveGuard` | 会话实时进程状态快照（供 `SHOW PROCESSLIST`、`KILL`、慢/大查询与 OOM 监控读取），以及执行期向 `SqlKiller` 注册断连探测回调的 RAII 守卫。 |
| `ArcSwap` / `ArcSwapOption` | 无锁原子替换 `Arc<T>` / `Option<Arc<T>>` 的容器；写路径（`store`）涉及跨核原子操作与全局 debt 扫描，而读路径（`load`）使用线程本地槽避免 `Arc` 引用计数弹跳。 |
| `LFU` / `KeySetShard` | 统计信息缓存：主缓存为容量受限的同步 LFU（`primary`），次级为 256 分片的淘汰骨架表（`result_key_set`）。 |
| `SIEVE` | InfoSchema v2 表元数据缓存采用的驱逐算法，通过单一 `hand` 指针和每项 `visited` 位决定淘汰顺序。 |
| `N13-allow` | `scripts/check_model_mutability.py` 对 `crates/statistics/src` 等共享元数据目录允许内部可变性的行内豁免注释。 |
| `tidb-ab` / `cachebench` | 仓库现有的 RS vs Go 双跑一致性对比与缓存表压测基准（`tc_100k` 4 类负载）。 |

## 3. 总览表

| 编号 | 切片 PR | 优化项 | 现状热点 / 争用位置 | 预期收益（保守） | 对 Go 行为影响 | 风险 |
| --- | :---: | --- | --- | --- | --- | :---: |
| Item 1 | PR-2 | `ProcessInfo` / `ConnectionAliveGuard` 去跨核争用 + 减 `clock_gettime` | `idx_lookup t=8`：`4.8% (9.5 µs/q)` 原子争用 + `2.4% (4.7 µs/q)` 时钟读取 | 通用 OLTP 降 CPU `~5%–6%`（`10–12 µs/q`），`t=8` 吞吐 `+5%–7%` | 零用户可见差异（保留 `expensive_log_time` 与编译超时边界） | 中 |
| Item 2 | PR-3 | 缓存表回表 handle 排序 + 分治有序批查找 | `idx_lookup t=8`：缓存查找 `15.8% (31.0 µs/q)`（50 handle → 100 次独立二分） | `idx_lookup` 降 CPU `~7%–11%`（`14–21 µs/q`），QPS `+8%–12%` | 零差异（`keep_order` 按原索引序回填） | 低-中 |
| Item 3 | PR-4 | 缓存表全表扫描 1024 行批解码 + 向量化过滤 | `full_scan_tbl t=8`：逐行 `eval_bool` `33.15%` + 逐行 `mem_chk` `9.71%` = `42.86%` | `full_scan_tbl` 降 CPU `~35%–39%`，QPS `+1.5x–1.6x` | 结果一致；多谓词 NULL 短路/错误顺序与 `SelectionExec` 对齐 | 低-中 |
| Item 4 | PR-1 | `#658` 统计信息缓存 LFU 去全局 `Mutex` + `StatsCacheImpl` 改 `ArcSwap` | `lfu.rs:176` 全局 `Mutex`；`cache/mod.rs:314` `RwLock::read` 计数弹跳 | 消除高并发规划期统计读取串行阻塞与缓存行弹跳（`tc_100k` 收益小，多表并发显著） | 零差异（单线程淘汰序与指标完全一致） | 低 |
| Item 5 | PR-1 | `#658` Schema 缓存 SIEVE 去全局 `Mutex` + hook 移出锁外 | `sieve.rs:230` 全局 `parking_lot::Mutex` 且锁内调指标 hook | 消除高并发多表 `table_cache.get` 排他锁争用 | 零差异（写锁内驱逐逻辑不变） | 低 |

---

## 4. 优化项详细设计

### Item 1：`ProcessInfo` / `ConnectionAliveGuard` 跨核原子争用 + 每查询多次 `clock_gettime`

#### 4.1.1 现状与 Profile 占比
- **Profile 证据**（`idx_lookup t=8`，RS 总 CPU `195.8 µs/q`）：
  - `ProcessInfo / ConnectionAliveGuard` 跨核原子争用：**`4.8%`（`9.5 µs/q`）**，样本集中于 `set_process_info` / `install_connection_alive_guard` / `store_process_info_entry` 下的 `__aarch64_cas8_acq_rel`。
  - `Session / Server dispatch + clock_gettime`：`7.3%`（`14.3 µs/q`），其中仅 `clock_gettime` 占 **`2.4%`（`4.7 µs/q`）**。
- **代码根因核实（`main@21ae6829`）**：
  1. **`ProcessInfo` 每条 `COM_STMT_EXECUTE` 多次 `ArcSwapOption::store` + 克隆约 10 个 `String`**：
     - `crates/server/src/session_mgr.rs:63` 与 `crates/session/src/session.rs:133` 将共享槽定义为 `Arc<ArcSwapOption<ProcessInfo>>`。`arc-swap 1.9.3` 每次 `store` 会触发跨核原子替换与全局 debt/refcount 协调（即使无并发读线程也会争用全局原子状态）。
     - 在 `poc-server` 新栈 `COM_STMT_EXECUTE` 上，一次查询最多发生 **4 次** `process_info.store`：
       - `crates/poc/session/src/server_driver.rs:1647` → `crates/poc/session/src/lib.rs:2169-2214`（`store_process_info_entry`）；
       - `crates/session/src/session.rs:4863`（`execute_stmt_with_raw_span_inner`，二进制协议下 `text == ""`）；
       - `crates/executor/src/adapter.rs:607`（PointGet）或 `:753`（常规执行路径，写入 SQL 文本和 `max_execution_time`）；
       - `crates/server/src/conn.rs:2210`（`dispatch` 结束回切 `ComSleep`）；
       - 若 `!conn_ctrl_shares_process_info`，`sync_conn_control`（`crates/server/src/conn.rs:4222-4226`）还会额外 `store` 一次。
     - `SessionCore::set_process_info`（`crates/session/src/session.rs:2393-2505`）每次新建 `Arc<ProcessInfo>` 并克隆 **10 个 `String`**（`user`/`host`/`port`/`db`/`info`/`digest`/`redact_sql`/`session_alias`/`resource_group_name`/`stats_info`），外加 `table_ids`/`index_names` 与 `ProcessArgs.sql`（`:2401`）及 5 个 `Arc` 克隆；`store_process_info_entry`（`crates/poc/session/src/lib.rs:2195-2213`）亦克隆 7 个 `String`。
  2. **`ConnectionAliveGuard` 每查询安装/卸载 `ArcSwapOption<AliveFn>`**：
     - `crates/server/src/conn.rs:3031-3046`（`install_connection_alive_guard`，由 `conn.rs:2882` 与 `conn_stmt.rs:432` 或 `:445` 调用）每查询 `store(Some(Arc::clone(&probe)))`；`ConnectionAliveGuard::drop`（`conn.rs:74-84`）每查询 `load()` + `store(None)`。`SqlKiller::is_connection_alive` 位于 `crates/memory/src/sqlkiller.rs:77`。
  3. **单查询多次 `clock_gettime`**：
     - `conn.rs:2061-2062`：`Instant::now()` + `SystemTime::now()`（`now_sys` 在 `:2210` 复用为 `ComSleep` 时间）。
     - `conn.rs:2218`：`self.last_active = Instant::now()`（紧接 `:2208` 的 `now_instant.elapsed()` 之后，可复用）。
     - `session.rs:4782-4783`：`gostd::time::now()` + `Instant::now()`；`session.rs:4863`、`adapter.rs:607/753`、`poc/session/src/lib.rs:2188` 各再调 `SystemTime::now()`。
     - `conn_stmt.rs:333, 482` 恒传 `Some(stmt_detail)`，导致 `write_chunks_with_cancel` 在 `:3258/:3292/:3340`（direct）或 `:3401/:3457/:3513`（chunk）外加 `flush`（`:2527`）每查询再取 **4+ 次** `Instant::now()`。
- **已核实的全部读取方**：`session_mgr.rs:511, 534, 566, 590, 756`（含 `show_process_list`、`get_process_info`、`show_txn_list_inner`、`update_process_cpu_time_inner`、`get_con_attrs_inner`）、`expensive_query.rs:313, 424`（100ms ticker 与 OOM 日志；注意 `:335, 352` 会回写 `expensive_txn_log_time` / `expensive_log_time`）、`server_memory_limit.rs:165, 244`、`executor/src/show.rs:1535`、`executor/src/infoschema_reader.rs:1831`、`session.rs:2433, 2728, 2734, 4455, 4536`。

#### 4.1.2 优化方案
1. **每连接独占锁替换 `ArcSwapOption<ProcessInfo>`**：
   - 将 `ConnControl::process_info`（`session_mgr.rs:63`）与 `SessCtx::process_info`（`session.rs:133`）从 `Arc<ArcSwapOption<ProcessInfo>>` 改为 `Arc<parking_lot::Mutex<Option<Arc<ProcessInfo>>>>`（每连接独立缓存行，稳态下仅本连接单线程写，无跨核 debt 扫描；`SHOW PROCESSLIST` / 100ms ticker 为极冷读）。同步更新 `session.rs:4402-4435`（`set_process_info_slot` / `bind_conn_control` / `process_info_slot`）与 `conn.rs:4222-4226`。
   - **避免热路径重复分配与保护 `AtomicUnixTime`**：保留 `Option<Arc<ProcessInfo>>` 读接口不变。当连接持有旧 `Arc<ProcessInfo>` 且 `Arc::strong_count == 1`（无并发快照持有者）时通过 `Arc::get_mut` 原地更新可变字段并复用未变 `String`（如 `user`/`host`/`port`/`db`/`redact_sql`/`session_alias`）；若有并发读线程持有快照则回退 COW 新建。同时将 `expensive_log_time` / `expensive_txn_log_time` 改为 `Arc<AtomicUnixTime>`（或保留在 `ConnControl` 同生命周期结构中），确保即使发生 COW 复制，60s/600s 节流时间戳也不会被重置。
   - **削减冗余写入**：在 `server_driver.rs:1647`，当连接已绑定新栈 `router.is_some()` 且将走新栈执行时跳过 PoC 的 `store_process_info_entry`（仅 PoC fallback 时保留）；`conn.rs:2210` 切回 `ComSleep` 时直接原地复用身份字段。保留 `session.rs:4863` 与 `adapter.rs:607/753` 的可见性时序（避免编译期子查询不可见或将规划耗时计入 `max_execution_time`）。
2. **`ConnectionAliveGuard` 改为“一次安装 + `AtomicBool` 开关”**：
   - 在 `SqlKiller`（`sqlkiller.rs:77`）新增 `alive_probe_enabled: AtomicBool`（默认 `false`）及 helper `set_connection_alive_probe(&self, probe: Option<Arc<AliveFn>>)`（原子设置 probe 并在 `Some` 时置 `enabled = true`）。
   - `ClientConn` 在 `set_conn` / `upgrade_to_tls` / 首次 `install_connection_alive_guard` 时仅将 `probe` 写入 `is_connection_alive` **一次**；`ConnectionAliveGuard` 的进入与 `Drop` 仅执行 `alive_probe_enabled.store(true, Release)` / `store(false, Release)`（0 次 `ArcSwapOption::store`、0 次 `Arc::clone`）。
   - `SqlKiller::handle_signal`（`sqlkiller.rs:316`）与 `check_connection_alive`（`:359`）先检查 `alive_probe_enabled.load(Acquire)`，未开启时直接跳过 `is_connection_alive.load()` 和 `Instant::now()`（`:322`）。同步迁移仅有的 2 处直接写测试：`sqlkiller.rs:437` 与 `crates/session/src/tests/sbtest_results.rs:6966`。
3. **合并每查询冗余 `clock_gettime`**：
   - `conn.rs:2218` 复用 `now_instant + elapsed`（来自 `:2208`），省 1 次单调时钟读取。
   - 在 `dispatch` 入口（`conn.rs:2061-2062`）获取一次 `(now_instant, now_sys)` 锚点并通过 `QueryCtx` 复用给 `session.rs:4782-4783` 与 `:4863`；`adapter.rs:607/753` 仅在编译耗时超过 `1ms` 或 `max_execution_time > 0` 时重新取 `SystemTime::now()`，否则复用起点时间。
   - `write_chunks_with_cancel`（`conn.rs:3258-3351`、`3401-3524`）合并相邻 `stmt_detail` 计时段并在 `flush`（`:2527`）透传已有 `start` 或跳过子段重复取钟，将单查询 `clock_gettime` 从 ~8–11 次降至 **2–4 次**。

#### 4.1.3 预期收益
- `idx_lookup t=8` 预计削减 `ProcessInfo/AliveGuard` `~7–8 µs/q`（从 `9.5 µs/q` 降至 `~1.5–2.5 µs/q`）+ `clock_gettime` `~2.5–3.5 µs/q`，合计约 **`10–12 µs/q`（总 CPU `-5%` 到 `-6%`，吞吐 `+5%–7%`）**；收益覆盖全部 OLTP 负载（`point_select`、`range_scan`、`idx_lookup`、`index_join`）。

#### 4.1.4 对 Go 行为的影响
- **零用户可见差异**（需守住 3 条不变量）：
  1. `SHOW PROCESSLIST`、`INFORMATION_SCHEMA.PROCESSLIST`、`KILL QUERY/CONNECTION`、`server_memory_limit` OOM killer 字段与可见性完全不变。
  2. `expensive_query`（60s 节流）与 `expensive_txn`（600s 节流）通过共享 `Arc<AtomicUnixTime>` 保持节流语义不退化（特别注意：若误改用普通值克隆，`expensive_query.rs:335, 352` 写入会丢失导致每 100ms 刷日志）。
  3. 仅当规划耗时 `> 1ms` 或 `max_execution_time > 0` 时在 `adapter.rs:607/753` 重取 `SystemTime::now()`，因此慢编译查询仍不会把编译耗时计入 `max_execution_time`；快速 OLTP 下 `ProcessInfo.time` / `stmt_summary` 偏差 `< 1ms`（与 Go 100ms watchdog 粒度相比无影响）。
  4. **小 caveat**：`write_sql_resp_duration` 合并计时段后若把 `rs.finish`（纯内存释放，微秒级）计入，需保持 `rs.finish` 在计时段外（沿用 `conn.rs:3324-3336` 语义）以保监控精度。

#### 4.1.5 验证方法
- 单测/并发测：`parking_lot::Mutex<Option<Arc<ProcessInfo>>>` + `Arc<AtomicUnixTime>` 多线程读写压测（验证 60s/600s 节流不丢失、COW 回退不 panic）；`ConnectionAliveGuard` 开启/退出/unwind 断连探测单测（覆盖 `sqlkiller.rs:435`、`sbtest_results.rs:6961`）。
- 基准与火焰图：`cachebench`（`idx_lookup`、`range_scan`、`index_join` `t=1/t=8`）与 `sysbench oltp_point_select` 前后对比 + `perf record -e cpu-clock --call-graph fp`，确认 `__aarch64_cas8_acq_rel` 与 `clock_gettime` 样本占比显著下降。

---

### Item 2：缓存表回表 handle 排序后有序批量查找（`MemIndexLookUpReader` / `ImmutableKvCache`）

#### 4.2.1 现状与 Profile 占比
- **Profile 证据**：`idx_lookup t=8` 缓存查找占 **`15.8%`（`31.0 µs/q`）**（Go 为 `20.2% / 50.1 µs/q`）；`idx_lookup t=1` 占 **`17.2%`（`27.8 µs/q`）**。另有 `table_handles_to_kv_ranges` 约占 **`1.1%`**（artifact `3aBcGvdsdKWm4WWWMzJxnk`）。`range_scan` / `index_join` / `full_scan_tbl` 已是顺序扫切片，缓存查找仅占 `1.0%–1.9%`。
- **代码根因核实（`main@21ae6829`）**：
  1. `MemIndexLookUpReader::get_mem_rows_iter`（`crates/executor/src/mem_reader.rs:1177-1186`）对每个分区调用 `table_handles_to_kv_ranges`（`crates/store/src/distsql/request_builder.rs:708-759`），为非连续 `IntHandle` / 每个 `CommonHandle` 分配 `low`/`high`/`start_key`/`end_key` 共 **4 次堆分配/handle**（50 handle ≈ 200 次分配/查询）。
  2. 更严重的是，`CacheRangeIter::next_entry`（`mem_reader.rs:218-227`）对**每个**单 handle `KeyRange` 调用 **2 次** 全表 `[0, len)` `ImmutableKvCache::partition_point`（`crates/infoschema/src/tables/cache.rs:239-251`）：**50 个 handle 实际执行了 100 次全切片（300k 项）二分查找**（`~100 × 18.2 ≈ 1,820` 次随机缓存行比较/查询）。

#### 4.2.2 优化方案
> **为什么不直接用朴素 `step=1,2,4...` 指数/galloping 查找？** 对于 `tc_100k` 中均匀随机分布的 50 个 handle（记录键窗口 ~100k，平均间距 `d ≈ 2,000`），朴素指数查找需要约 `2 × log₂(2000) ≈ 22` 次探测，反而略多于单次 `[0, 100k)` 二分（`~16.6` 次）。因此本方案采用**“精确键单次查找（砍掉 `end_key` 二分）+ 记录键子区间裁剪 + 分治批量二分查找”**，同时兼顾随机分布与聚集分布。

1. **在 `ImmutableKvCache`（`crates/infoschema/src/tables/cache.rs`）新增只读批量查找原语**：
   - `pub fn partition_point_in(&self, lo: usize, hi: usize, target: &[u8]) -> usize`：在 `[lo, hi)` 内执行二分下界查找。
   - `pub fn lookup_sorted_exact(&self, sorted_keys: &[&[u8]], lo: usize, hi: usize, out: &mut [Option<usize>])`：
     - **分治策略**：取中间键 `mid = k_len / 2`，先检查相邻快路径（若 `lo < hi && key_at(lo) == key` 直接命中 O(1)），否则在 `[lo, hi)` 二分定位 `pos = partition_point_in(lo, hi, key)`；若 `pos < hi && key_at(pos) == key` 则记录 `res = Some(pos)`，否则 `res = None`。为避免重复键漏匹配，将 `mid` 左右连续与 `key` 相等的区间 `[dup_l, dup_r)` 统一填入 `res`，然后左半递归 `sorted_keys[..dup_l]` 于 `[lo, pos)`、右半递归 `sorted_keys[dup_r..]` 于 `[pos + (res.is_some() as usize), hi)`（`ImmutableKvCacheBuilder::push` 在 `cache.rs:97-103` 保证快照内键严格递增无重复）。
     - **比较次数上界**：对 `k=50`、`N=100k` 的均匀随机分布，理论比较数降至 `~k × log₂(N/k) ≈ 50 × 11 = 550` 次（**相比当前 `~1,820` 次减少 3.3x**），且对连续/聚集 handle 退化为接近 O(k) 顺序访问，同时严格按升序触碰 `ends` 与 `key_bytes`，对硬件预取和 cache-line 复用友好。
2. **在 `MemIndexLookUpReader::get_mem_rows_iter`（`mem_reader.rs:1159-1229`）绕开 `table_handles_to_kv_ranges`**：
   - 对每个分区 `(physical_table_id, handles)`，复用单一 `Vec<u8>` 缓冲区写入 `append_table_record_prefix`（`crates/tablecodec/src/tablecodec.rs:147`）+ `handle.encoded()`（支持 `IntHandle`、`CommonHandle`、`Handle::Partition`），将所有键连续拼入单块 `key_buf: Vec<u8>` + `spans: Vec<(u32, u32, usize)>`（`(start, end, orig_idx)`）——**零 per-handle 堆分配**。
   - 按 `key_bytes` 字典序升序排序 `spans`（`IntHandle` 经 sign-flipped 大端 `encode_int` 后与 `ImmutableKvCache` 字节序一致；**不做 `dedup()`**，重复 handle 通过上述 `[dup_l, dup_r)` 复用命中结果）。
   - 先用该分区 `[record_prefix, record_prefix_next)`（或 `[first_key, last_key]`）把查找窗口从 `300k` 裁剪到实际记录段 `~100k`；再调 `lookup_sorted_exact` 批量查找，遇到墓碑值 `v.is_empty()`（`mem_reader.rs:241`）记为 `None`（跳过）。
   - **顺序不变式**：
     - 当 `self.keep_order == false`：直接按排序后的升序输出命中索引（核实 `crates/executor/src/union_scan.rs:250-279`：缓存命中时 `get_snapshot_row` 恒返回 `None`，不触发归并比较）。
     - 当 `self.keep_order == true`：按 `orig_idx` 将命中索引回填到 `ordered: Vec<Option<usize>>`；若 `self.compare_exec.desc == true` 则逆序遍历（严格等价于 `mem_reader.rs:1190-1192` 的 `tbl_kv_ranges.reverse()` + `CacheRangeIter(reverse=true)`）。
     - 若 `self.keep_order && self.compare_exec.need_extra_sorting`：继续走 `MemTableReader::get_mem_rows` + `fallible_merge_sort` 路径（`mem_reader.rs:807-810`）。
   - **多分区（`grouped_kv_ranges`）**：以 `(pr.physical_table_id, handle)` 按分区处理或统一按 `(physical_table_id, encoded_handle)` 升序排序，`Handle::Partition(ph)` 取 `ph.partition_id`（与 `request_builder.rs:714-715` 一致）。
   - `MemRowsIterForTable` 新增轻量 `CacheIndexIter` 模式（`cache_indices: Vec<usize>` + `pos: usize`），直接复用 `cd.decode_to_chunk` 与 Item 3 的批量过滤逻辑。
3. **可选后续（不在 PR-3 首版）**：若 PR-3 实测后 `idx_lookup t=8` 缓存查找仍 `> 8%`，再评估在 `ImmutableKvCache` 加载期附带轻量 `IntHandle -> entry_idx` 开放寻址索引（约 400KB/10万行，不预解码行数据），把 `~550` 次比较再压到 50 次 O(1) 探测。

#### 4.2.3 预期收益
- `idx_lookup t=8`：消除 50% 的 `end_key` 二分 + 剩余查找比较次数再降 ~40%–65% + 消除 ~200 次/q 的 `KeyRange` 堆分配，预计回收 **`14–21 µs/q`（总 CPU `-7%` 到 `-11%`，QPS `+8%–12%`）**；`idx_lookup t=1` 同理。

#### 4.2.4 对 Go 行为的影响
- **零用户可见差异**：
  - `keep_order == true`（含 `desc` 与 `need_extra_sorting`）严格保持原索引顺序或 `compare_exec` 排序顺序。
  - `CommonHandle`、`IntHandle`（含 `i64::MIN`/`i64::MAX` 与 unsigned）、`Handle::Partition`、重复 handle 与 `v.is_empty()` 墓碑均按原语义处理。
  - 注：若存在依赖 `keep_order == false` 特定返回顺序的内部单测，需按 SQL 无序语义检查或保留 `keep_order == true` 验证。

#### 4.2.5 验证方法
- 单测：覆盖 `lookup_sorted_exact`（空、单键、首尾键、全命中、全未命中、重复键、聚集/均匀随机键、与逐个 `get()` 交叉 fuzz）；在 `crates/executor/src/union_scan/tests.rs` 新增 `keep_order=false/true`、`desc=true/false`、`CommonHandle`、`v.is_empty()` 墓碑、多分区回表测试。
- 基准与火焰图：`cachebench` `idx_lookup`（`t=1/t=8`）及 `index_join` 回归对比，确认 `partition_point` 占比明显下降且无退化。

---

### Item 3：缓存表全表扫描 1024 行批量解码 + 向量化过滤（`MemRowsIterForTable::next_batch`）

#### 4.3.1 现状与 Profile 占比
- **Profile 证据**（`full_scan_tbl t=8`，RS 总 CPU `31.77 ms/q` vs Go `55.29 ms/q`）：
  - `MemRowsIterForTable::next_batch` 逐行 `eval_bool_with_type_ctx`：**`33.15%`（`10,531 µs/q`）**，其中约 **`~14%`** 花在每行重复通过 `Constant::get_type`（`crates/expression/src/constant.rs:219`）/ `get_lazy_datum`（`:244`）→ `ParamMarker::get_user_var`（`:156`）→ `EvalContext::get_param_value` 取绑定参数 `?`（`eval_bool_with_type_ctx` 调用 `expr.eval()`，未走 `constant.rs:331` 的 `eval_int` 整数快速路径）。
  - 逐行临时 1 行 `Chunk` `self.chk.reset()` + `req.append_row(row)` 拷贝：**`9.71%`（`3,086 µs/q`）**。
  - **两项合计 `42.86%`（`13,617 µs/q`）**。

#### 4.3.2 优化方案
1. **复用批量暂存 `Chunk` 与向量化过滤状态**：
   - `MemRowsIterForTable`（`crates/executor/src/mem_reader.rs:966-972`）在 `conditions` 非空时将 `chk` 容量从 `(1, 1)`（`:816`）改为 `FILTER_BATCH_SIZE = 1024`（仅在 `!conditions.is_empty()` 时分配；无谓词时维持现状，直接解码进 `req`，`:1077-1081`）。
   - 新增复用字段：`selected: Vec<bool>`、`rpn: RpnState`、`enable_vectorized_expression: bool`（由 `UnionScanExec` 建 reader 时从 `sctx.get_session_vars().enable_vectorized_expression` 透传，遵守会话开关）。
2. **`next_batch` 批量解码 + `vectorized_filter`（`mem_reader.rs:1018-1084`）**：
   - 保持入口护栏 `if req.num_cols() != self.reader.ret_field_types.len() { return Ok(false); }`（`:1024`）及 `UnionScanExec::next_impl` 调用前提（`union_scan.rs:167-175`：无虚拟列、无 `conditions_with_vir_col`、`cursor4_add_rows.is_none()`、`req.num_cols() > 0`）。
   - 内层循环在 `req.num_rows() < batch_size` 时：
     - 计算本批最大解码行数 `let target = batch_size.saturating_sub(req.num_rows()).min(FILTER_BATCH_SIZE);`（保证即使 100% 命中也不会超出 `req` 目标行数，**无需跨批缓存溢出结果**）。
     - `self.chk.reset();` 后连续解码最多 `target` 条新格式（`is_new_format(value)`）行到 `self.chk`。
     - 若中途遇到旧格式行（`!is_new_format(value)`）或 EOF：先 flush 当前 `self.chk`（执行过滤并拷贝通过行到 `req`），旧格式行复用现有 `decode_row_data` + `old_fmt_mr` + `eval_bool_with_type_ctx` 逻辑（`:1034-1058`），保证混合格式表扫描顺序不变。
     - 调用 `vectorized_filter(eval_ctx, &self.eval_state, &mut self.rpn, self.enable_vectorized_expression, &self.reader.conditions, &mut self.chk, std::mem::take(&mut self.selected))`（`crates/expression/src/chunk_executor.rs:487-499`）。
     - 若 `self.selected` 全为 `true` 且 `req.num_rows() == 0 && self.chk.capacity() == req.capacity()`，可选 `std::mem::swap(&mut self.chk, req)` 零拷贝输出；否则仅对 `selected[i] == true` 的行调用 `req.append_row(self.chk.get_row(i))`。
3. **`Constant` 绑定参数查表自然消除 1024x**：
   - `vectorized_filter` → `vec_eval_bool_inner`（`crates/expression/src/expression.rs:919`）→ `RpnNode::Constant`（`crates/expression/src/eval/mod.rs:1471`）→ `rt::fill_constant`（`crates/expression/src/eval/rt.rs:778`）对每批 1024 行仅调用 **1 次** `expr.eval_*`（而非 10 万次），无需修改共享 `Constant` AST 节点（prepared statement 会跨执行共享 `ExprRef`，绝不可写入可变缓存到 `Constant` 本身）。

#### 4.3.3 预期收益
- `full_scan_tbl t=8`：逐行 `eval_bool`（`33.15%`）+ 逐行 `mem_chk` reset/copy（`9.71%`）合计 `42.86%` 预计压缩至 `~4%–7%`（批量 `vec_eval_bool` + 仅命中行拷贝），预计净省 **`~35%–39%` 总 CPU（`~11–12.4 ms/q`，QPS 提升约 `1.5x–1.6x`）**；同时收益覆盖带过滤条件的缓存表 `range_scan`（如 `range_scan t=8` 表达式占 `14.9%` 若有下推过滤同样受益）。

#### 4.3.4 对 Go 行为的影响
- **结果一致，但需明确 2 个与 `SelectionExec` 对齐的微细语义差异**：
  1. **多谓词 NULL 短路与报错时机**：`eval_bool_with_type_ctx`（`expression.rs:639-641`）遇到非 `is_eq_cond_from_in` 的 NULL 立即短路返回 `(false, false)`；而 `vec_eval_bool_inner`（`expression.rs:940-949`）在 `e_type == ETInt` 时会把 NULL 行留在 `sel` 中并标记 `nulls[i] = true` 继续求值后续谓词（最终 line 962 仍判为不选中）。这与 `SelectionExec`（`crates/executor/src/select.rs:528`）及 Go TiDB 向量化过滤行为完全一致；仅当多谓词中“前谓词为 NULL 且后谓词会触发运行期错误（如 `1/0` 或严格模式 cast 错）”时，错误触发与 `SelectionExec` 一致而非短路。
  2. **`TruncateAsWarning` / `IgnoreTruncate` / `SQL_MODE`**：`vectorized_filter` 复用同一个 `eval_ctx` 的 `TypeContext` 与警告处理器，警告与错误码一致；列式求值按谓词分列批量执行（行内错误先后顺序与 Go `SelectionExec` 一致）。
  3. 当 `tidb_enable_vectorized_expression = 0` 或 `!f.vectorized()` 时，自动回退 `row_based_filter`（`chunk_executor.rs:525-529`）。

#### 4.3.5 验证方法
- 单测：覆盖 `batch_size` 边界（`req.num_rows() > 0`、低选择率跨多批、0% 全过滤、100% 全命中）、新旧格式行混合、NULL 过滤、`is_eq_cond_from_in`、prepared 参数 `?`、`enable_vectorized_expression = false` 回退、`TruncateAsWarning` 警告计数一致性。
- 基准与火焰图：`cachebench` `full_scan_tbl`（`t=1/t=8`）+ `tidb-ab` 结果对比，确认 `eval_bool_with_type_ctx` 与 `mem_chk` reset 热点消失。

---

### Item 4：`#658` 全局锁 ①：统计信息缓存 LFU 全局 `Mutex`（`lfu.rs` + `cache/mod.rs`）

#### 4.4.1 现状与争用位置
- 来自 issue `#658` 全局锁审计（注：当前 `tc_100k` 单表缓存基准中计划命中 PlanCache，此锁不在缓存表 CPU 分解报告前列，但在多表并发冷规划与统计读取场景下构成全局串行点）：
  1. `crates/statistics/src/handle/cache/lfu.rs:176`：`Lfu::primary` 为全局 `std::sync::Mutex<PrimaryCache>`。每次 `Lfu::get(tid)`（`:385-405`）均加排他锁以更新 `guard.clock`、`entry.freq`、`entry.last_touch` 与 `guard.hits`/`misses`。
  2. `crates/statistics/src/handle/cache/mod.rs:314`：`StatsCacheImpl::inner` 为 `std::sync::RwLock<Arc<StatsCache>>`。每次 `StatsCacheImpl::get`（`:622-624`）先调用 `load()`（`:402-404`）获取读锁并 `Arc::clone`，导致 `RwLock` 读计数与 `Arc` 引用计数缓存行在多核间反复弹跳，而写入（`replace_inner` `:563-571`）仅在后台统计刷新或 `clear()` 时发生。

#### 4.4.2 优化方案
1. **`Lfu` 读多写少改造（`crates/statistics/src/handle/cache/lfu.rs`）**：
   - 将 `Lfu::primary` 从 `Mutex<PrimaryCache>` 改为 `RwLock<PrimaryCache>`（保留 `std::sync::RwLock` 以与同文件 `KeySet` `:23` 一致，避免新增 `crates/statistics/Cargo.toml` 依赖；若后续实测写锁饿死再评估 `parking_lot::RwLock`）。
   - 将 `PrimaryEntry::freq`、`PrimaryEntry::last_touch`（`:149-150`）改为 `AtomicU64`；将 `hits`、`misses`（`:158-159`）从 `PrimaryCache` 上移至 `Lfu` 为 `AtomicU64`；启用 `Lfu` 已存在但未使用的 `touch_seq: AtomicU64`（`:181-182, 214`）替代 `guard.clock`，`get` 与 `put` 共用 `touch_seq.fetch_add(1, Ordering::Relaxed)` 保持全局访问序。
   - **合规标记**：`scripts/check_model_mutability.py:46` 扫描整个 `crates/statistics/src`，所有新增 `RwLock` / `AtomicU64` / `ArcSwap`（含构造点）必须在同行添加 `// N13-allow: <reason>` 注释。
   - `Lfu::get(tid)`（`:385-405`）：获取 `self.primary.read()`，命中时 `Arc::clone(&entry.value)` + 原子递增 `freq`（使用 `Relaxed`；注：在极端高频单表多核下，`touch_seq`/`freq`/`hits` 仍可能发生原子缓存行弹跳，但已彻底消除阻塞与 mutex 串行；如后续有热点再按需改为采样更新或分片计数器）与更新 `last_touch`。
   - `evict_over_capacity`（`:231-255`）与 `put` / `del` / `clear` / `set_capacity` 持有写锁，读取 `e.freq.load(Relaxed)` / `e.last_touch.load(Relaxed)` 时无并发修改者，淘汰选择完全确定且无撕裂读；`metrics()`（`:350-362`）读 `primary.read()` 与 `hits`/`misses` 原子值。
2. **`StatsCacheImpl::inner` 改 `ArcSwap<StatsCache>`（`crates/statistics/src/handle/cache/mod.rs`）**：
   - 在 `crates/statistics/Cargo.toml` 增加 `arc-swap = "1"`（与 `crates/infoschema/Cargo.toml:37` 同版本），将 `StatsCacheImpl::inner`（`:314`）改为 `ArcSwap<StatsCache>`（带 `// N13-allow:`）。
   - `StatsCacheImpl::load()`（`:402`）保持 `-> Arc<StatsCache>` 签名（内部改 `self.inner.load_full()`）供冷调用方兼容；而 `StatsCacheImpl::get`（`:622`）等热读路径直接通过 `self.inner.load().get(table_id)` 借用 `Guard`，省去 `RwLock::read` 计数修改和 `Arc<StatsCache>` 引用计数弹跳；`replace_inner`（`:563`）调用 `let old = self.inner.swap(new_cache); old.close();`（仅后台低频刷新，不触发 Item 1 的高频 `store` 争用）。

#### 4.4.3 预期收益
- 彻底消除并发规划期对 `Lfu::get` 的互斥阻塞及 `StatsCacheImpl::get` 的 `RwLock`/`Arc` 缓存行弹跳；在多表高频编译（plan cache miss 或短生命周期连接）场景下降低锁等待尾延迟。

#### 4.4.4 对 Go 行为的影响
- **零用户可见差异**：
  - 单线程下 `touch_seq` 在 `get`/`put` 上与原 `guard.clock` 严格一致，驱逐顺序与 `LfuMetrics` 完全相同（兼容 `crates/statistics/tests/stats_handle_unit.rs:233, 644`）。
  - `ArcSwap::swap` + `old.close()` 与原 `std::mem::replace` + `old.close()` 拥有完全一致的生命周期与并发可见性；`Arc<Table>` 仍为只读不可变快照（N13）。

#### 4.4.5 验证方法
- 运行 `python3 scripts/check_model_mutability.py` 验证新增 `N13-allow` 全部通过。
- 在 `crates/statistics/tests/stats_handle_unit.rs` 增加多线程并发 `get` / `put` / `del` / `replace_inner` / `clear` 压测（验证无死锁、成本与指标一致、无 panic）与并发 microbench（8 线程 `Lfu::get` QPS 前后对比）。

---

### Item 5：`#658` 全局锁 ②：Schema 缓存 SIEVE 全局 `Mutex`（`crates/infoschema/src/sieve.rs`）

#### 4.5.1 现状与争用位置
- 来自 issue `#658` 全局锁审计：`crates/infoschema/src/sieve.rs:230` 将 `Sieve<K, V>::mu` 定义为全局 `parking_lot::Mutex<Inner<K, V>>`。
- 所有 `infoschema_v2.rs:1321, 1423, 1555, 1629, 1741` 的 `table_cache.get` 都进入 `Sieve::get`（`sieve.rs:322-332`），在排他锁内执行：查表 → 写 `e.visited = true` → **调用 `s.hook.on_hit()` / `on_miss()`（`:327, 330`）** → `e.value.clone()`。

#### 4.5.2 优化方案
1. **读写锁 + `AtomicBool` 惰性置位（`crates/infoschema/src/sieve.rs`）**：
   - 将 `Sieve::mu`（`:230`）从 `parking_lot::Mutex<Inner<K, V>>` 改为 `parking_lot::RwLock<Inner<K, V>>`（`parking_lot = "0.12"` 已在 `crates/infoschema/Cargo.toml:30` 中）。
   - 将 `Entry::visited`（`:46`）从 `bool` 改为 `AtomicBool`。
   - `Sieve::get`（`:322-332`）获取 `self.mu.read()`：命中时采用 **check-before-write**避免重复脏写缓存行：
     ```rust
     if !e.visited.load(Ordering::Relaxed) {
         e.visited.store(true, Ordering::Relaxed);
     }
     ```
     克隆 `V`（`Arc<Table>`）后**先释放读锁，再调用指标 hook**。
   - `contains`（`:356`）、`peek`（`:361`）、`capacity`（`:286`）、`size`（`:366`）、`len`（`:371`）同步切为 `self.mu.read()`。
   - `set`（`:291`）、`remove`（`:335`）、`purge`（`:382`）、`evict`（`:423`）继续持有写锁；`evict` 中清零使用 `e.visited.store(false, Ordering::Relaxed)`（或 `*get_mut() = false`），`set` 更新已存在键用 `store(true, Ordering::Relaxed)`。`Entry::size(&mut self)`（`:54`）仅在写锁内调用，签名不变。
2. **将 `hook` 移出 `Inner`**：
   - `crates/infoschema/Cargo.toml:37` 已依赖 `arc-swap = "1"`。定义 `struct HookSlot(Arc<dyn SieveStatusHook>);`，将 `hook: ArcSwap<HookSlot>` 移到 `Sieve` 顶层字段（`:229-231`）；`set_status_hook`（`:258`）经 `Arc::from(hook)` 包装写入，保持外部签名不变。
   - `get()` 释放 `self.mu.read()` 后执行 `self.hook.load().0.on_hit()` / `on_miss()`，彻底避免在锁内更新 Prometheus 计数器（`crates/infoschema/src/metrics.rs:25-50`）。
   - 冷写路径 `set` / `remove_entry` / `evict` / `set_capacity` 仍可在写锁内调用 `on_update_size` / `on_update_limit`（以保持 gauge 更新顺序单调一致，避免并发 `set`/`remove` 乱序覆盖最新 size）；`on_evict` 移出锁外或保持原地均可。

#### 4.5.3 预期收益
- 消除高并发多核表元数据查询在 `table_cache.get` 上的排他锁串行等待及重复命中时的 `visited` 缓存行脏写；在冷规划/DDL 刷新后多表并发 lookup 场景显著改善尾延迟。

#### 4.5.4 对 Go 行为的影响
- **零用户可见差异**：
  - SIEVE 链表（`List<K>`）、`Hand::{None, Node, Stale}`、`Purge` 保留 stale hand、每次 `Set` 最多驱逐 10 项、`SieveSize`（A3）及所有 Prometheus 指标名称/语义（`metrics.rs:3-5`）全部保持不变。
  - `evict` 在写锁下运行，`RwLock` 的 unlock-release / lock-acquire 保证 `visited` 清零与后续 `get` 之间存在 happens-before。

#### 4.5.5 验证方法
- 保留并跑通 `sieve.rs:463-557` 全部单测（含 `test_sieve_policy`、`test_purge`、`test_cache_size`）。
- 新增多线程并发 `get` + `set` + `remove` + `purge` + `set_status_hook` 压测（验证无死锁、无 panic、size 账目最终一致）及 8 线程 `table_cache.get` microbench 前后对比。

---

## 5. 切片划分与实施顺序

拆分为 **4 个独立小 PR**（均 ≤ ~400–600 行，便于 Lucky 逐个评审与独立归因 benchmark）：

| 顺序 | PR | 包含项 | 改动文件 | 预估规模 |
| :---: | :---: | --- | --- | :---: |
| 1 | PR-1 | Item 4 + Item 5（全局锁消除） | `crates/statistics/Cargo.toml`, `crates/statistics/src/handle/cache/{lfu,mod}.rs`, `crates/statistics/tests/stats_handle_unit.rs`, `crates/infoschema/src/sieve.rs` | ~250 行 |
| 2 | PR-2 | Item 1（`ProcessInfo` / `AliveGuard` / `clock_gettime`） | `crates/memory/src/sqlkiller.rs`, `crates/server/src/{conn,conn_stmt,session_mgr}.rs`, `crates/session/src/session.rs`, `crates/poc/session/src/{lib,server_driver}.rs`, `crates/executor/src/adapter.rs` | ~350–450 行 |
| 3 | PR-3 | Item 2（`ImmutableKvCache` 分治批查找） | `crates/infoschema/src/tables/cache.rs`, `crates/executor/src/mem_reader.rs`, `crates/executor/src/union_scan/tests.rs` | ~250 行 |
| 4 | PR-4 | Item 3（`MemRowsIterForTable::next_batch` 向量化过滤） | `crates/executor/src/{mem_reader,union_scan}.rs`, `crates/executor/src/union_scan/tests.rs` | ~200 行 |

> **实施顺序理由**：PR-1 最小且无跨 crate 协议改动，可先行验证 `N13-allow` 与并发锁收益；PR-2 覆盖全部 OLTP 负载且独立于缓存表执行器；PR-3 与 PR-4 都触碰 `crates/executor/src/mem_reader.rs`，按 PR-3 → PR-4 串行提交可避免合并冲突并分别拿到 `idx_lookup` 与 `full_scan_tbl` 的干净 A/B 数据。

## 6. 统一验收门禁

每个 `rs-native-opt` PR 合并前必须全部满足：
1. **标签与说明**：PR 打 GitHub label `rs-native-opt`，正文明确写明 `"不对应 Go 实现"` / `"not a Go port"`，评审人 Lucky。
2. **静态检查与门禁脚本**：仓库全部 `scripts/check_*.py` 通过（含 `python3 scripts/check_model_mutability.py`），`cargo clippy` 无新增警告。
3. **正确性与零行为回归**：对应单测/并发测全绿；`tidb-ab` / 黄金输出对比无新增差异（`SHOW PROCESSLIST`、`KILL`、`expensive_query`、`server_memory_limit`、`keep_order`、`TruncateAsWarning` 逐项验证）。
4. **性能证据**：提交 PR 前后在同机稳态下的 `cachebench`（`tc_100k` 4 负载 `t=1/t=8`）或 `sysbench` 吞吐/P95/每查询 CPU 对比表 + `perf` 火焰图（PR-1 另附 8 线程并发 microbench）；若实测无净收益则不合入。
