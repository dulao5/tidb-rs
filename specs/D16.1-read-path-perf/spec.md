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
2. Item 1–5 不包含 `PlanCache/Compiler`（点查的编译见 Item 6；`idx_lookup t=8` 占 `9.3%`）、`Wire IO/TLS`（`17.3%`）、`PD TSO RPC`（`8.4%`）与 `HashAgg`/`ProjectionWorker`（`full_scan_tbl t=8` 占 `29.55% + 9.49%`）。
3. 除 §4.3.4 明确列出的多谓词批内告警顺序（需负责人裁决，或按多谓词/可能告警场景回退逐行路径以保持零差异）外，不改变任何 SQL 结果、行序、错误码、告警数、监控口径或 `SHOW` / `KILL` / `OOM` 行为。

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
| Item 1 | PR-2 | `ProcessInfo` / `ConnectionAliveGuard` 去跨核争用 + 减 `clock_gettime` | `idx_lookup t=8`：`4.8% (9.5 µs/q)` 原子争用 + `2.4% (4.7 µs/q)` 时钟读取（VM 无快 vDSO） | 通用 OLTP 降 CPU `~4%–6%`（以实测为准，时钟收益在裸金属低于 VM） | 零用户可见差异（保留逐语句 `expensive_log_time` 重置与同事务结转） | 中 |
| Item 2 | PR-3 | 缓存表回表 handle 排序 + 分治有序批查找 | `idx_lookup t=8`：缓存查找 `15.8% (31.0 µs/q)`（50 handle → 100 次独立二分） | `idx_lookup` 降 CPU `~7%–11%`（`14–21 µs/q`），QPS `+8%–12%` | 零差异（一律按 `orig_idx` 回填，输出行序与 Go 完全一致） | 低-中 |
| Item 3 | PR-4 | 缓存表全表扫描 1024 行批解码 + 向量化过滤 | `full_scan_tbl t=8`：逐行 `eval_bool` `33.15%` + 逐行 `mem_chk` `9.71%` = `42.86%` | `full_scan_tbl` 降 CPU `~35%–39%`，QPS `+1.5x–1.6x` | 单谓词零差异；多谓词 NULL 短路与 Go `memTableReader` 一致，仅批内告警顺序需负责人裁决或回退逐行 | 低-中 |
| Item 4 | PR-1 | `#658` 统计信息缓存 LFU 64 分片无锁读快照 + `StatsCacheImpl` `ArcSwap` + 预缓存 hit/miss 指标 | `lfu.rs` 全局 `Mutex`；`cache/mod.rs` `RwLock::read` 计数弹跳；`tidb-metrics` 每次查 `MetricVec` 读锁 | 消除高并发规划期统计读取互斥阻塞（`tc_100k` 收益小，多表并发 3.7x–5.2x） | 热点项（`freq >= 16`）1/64 采样近似排序（同 Go `ristretto` TinyLFU 采样口径）；冷项淘汰序与指标口径不变 | 低 |
| Item 5 | PR-1 | `#658` Schema 缓存 SIEVE 64 分片无锁读快照 + hook 移出锁外 | `sieve.rs` 全局 `parking_lot::Mutex` 且锁内调指标 hook | 消除高并发多表 `table_cache.get` 排他锁阻塞（纯缓存查表 57–88 Mops/s） | 零语义差异（写锁内驱逐逻辑不变；`Entry::size()` 计入 `SharedSlot<V>` 属 A3 口径） | 低 |
| Item 6 | 单独 PR | 缓存点查的 EXECUTE 短编译路径（§4.6） | 点查每条语句的 `Compile` 要先建好“可能中途重来”的状态和完整的规划上下文，命中缓存时都用不上 | 见 §4.6.3（实测） | 零差异：不满足条件就走普通路径；检查、缓存键、重建都是同一个函数 | 中 |
| Item 7 | 单独 PR（切片 1–3 已实现，默认关闭） | 会话固定在线程上，重语句移到共享线程池（§4.7） | 会话每条语句在核之间移动，状态反复从别的核取：等内存 3.7 万周期/条，固定后 0.6 万 | 见 §4.7.3（原型实测） | 结果零差异；连接数不变，线程数加倍 | 高 |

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
     - 在 `tidb-server-bin` 新栈 `COM_STMT_EXECUTE` 上，一次查询最多发生 **4 次** `process_info.store`：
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
   - **避免热路径重复分配且严格保留 Go 逐语句时间戳规则**：保留 `Option<Arc<ProcessInfo>>` 读接口与现有字段类型（`expensive_log_time: AtomicUnixTime`、`expensive_txn_log_time: AtomicUnixTime`，不新增 `Arc`）。当连接持有旧 `Arc<ProcessInfo>` 且 `Arc::strong_count == 1`（无并发快照持有者）时通过 `Arc::get_mut` 原地复用未变 `String`（如 `user`/`host`/`port`/`db`/`redact_sql`/`session_alias`）并更新可变字段；若有并发读线程持有快照则回退 COW 新建。原地更新与 COW 分支**必须严格执行与 Go `session.go:1464-1481` / rs `session.rs:2433-2484` 一致的逐语句规则**：
     - `expensive_log_time`：每次 `set_process_info` **必须重置为 `AtomicUnixTime::none()`**（保证同一连接上第二条慢查询仍能被记录）；
     - `expensive_txn_log_time`：**仅当** `old.cur_txn_start_ts != 0 && old.cur_txn_start_ts == new_cur_txn_start_ts` 时保留原值，否则重置为 `AtomicUnixTime::none()`（绝不跨事务泄漏）；
     - `time`：**仅当** `old.info == sql && old.command == command` 时沿用 `old.time`，否则写新 `t`。
   - **不跳过 PoC `set_process_info_command`**：`server_driver.rs:1646-1647` 在 `try_execute_prepared_streaming` 之前调用 `set_process_info_command`（此时尚未判定是否落入 PoC fallback），因此不跳过该调用；改由 `store_process_info_entry`（`poc/session/src/lib.rs:2169-2214`）复用同一把每连接 `Mutex` + `Arc::get_mut` 原地快路径，消除其 `ArcSwapOption::store` 与 `String` 分配而不留可见性空窗。同时保留 `session.rs:4863`、`adapter.rs:607/753` 与 `conn.rs:2210` 的可见性时序。
2. **`ConnectionAliveGuard` 改为“一次安装 + `AtomicBool` 开关 + 弱引用生命周期”**：
   - 在 `SqlKiller`（`sqlkiller.rs:77`）新增 `alive_probe_enabled: AtomicBool`（默认 `false`）及 helper `set_connection_alive_probe(&self, probe: Option<Arc<AliveFn>>)`（设置 probe 并在 `Some` 时置 `enabled = true`、`None` 时置 `enabled = false`）。
   - **生命周期与无循环引用约束**：`BufferedReadConn::is_alive_probe`（`crates/server/src/buffered_read_conn.rs:391-394`）当前持有强 `Arc<BufferedReadConn>`；长期挂载到 `SqlKiller` 时必须改为持有 `Weak<BufferedReadConn>`（或仅持有底层存活标志，升级失败视作连接已关闭返回 `false`），确保不延长 TCP socket 生命周期、不阻碍 `upgrade_to_tls` 的 `into_parts`（`buffered_read_conn.rs:417`）且不形成 `Arc` 引用环。
   - `ClientConn` 在 `set_conn` / 首次 `install_connection_alive_guard` 时安装一次 probe，在 `upgrade_to_tls` 替换底层连接后调用 `set_connection_alive_probe` 刷新 probe，并在连接关闭（`close_conn` / `Drop`）时调用 `set_connection_alive_probe(None)` 显式清理。
   - `ConnectionAliveGuard` 的进入与 `Drop` 仅执行 `alive_probe_enabled.store(true, Release)` / `store(false, Release)`（0 次 `ArcSwapOption::store`、0 次 `Arc::clone`）。
   - `SqlKiller::handle_signal`（`sqlkiller.rs:316`）与 `check_connection_alive`（`:359`）先检查 `alive_probe_enabled.load(Acquire)`，未开启时直接跳过 `is_connection_alive.load()` 和 `Instant::now()`（`:322`）。同步迁移仅有的 2 处直接写测试：`sqlkiller.rs:437` 与 `crates/session/src/tests/sbtest_results.rs:6966`。
3. **合并每查询冗余 `clock_gettime`**：
   - `conn.rs:2218` 复用 `end_instant`（`command_done` 与 `last_active` 共享一次 `Instant::now()`），省 1 次单调时钟读取。
   - `ExecuteStmt`（`session.rs:4893`）仍在语句开始处（领完 admission token 且完成 SQL 解析之后，严格对齐 Go `session.go:2031`）独立读取 `(Instant::now(), SystemTime::now())` 作为 `sessVars.StartTime`，避免慢日志 `Query_time` / statement summary 重复计入解析耗时或计入排队等待；随后在同一语句内将 `stmt_sys` 复用于 `set_process_info`（`session.rs:4978`），且 `adapter.rs:607/753` 仅在编译耗时超过 `1ms` 或 `max_execution_time > 0` 时重新取 `SystemTime::now()`，否则复用 `sessVars.StartTime`。
   - `write_chunks_with_cancel`（`conn.rs:3258-3351`、`3401-3524`）合并相邻 `stmt_detail` 计时段并在 `flush`（`:2527`）透传已有 `start` 或跳过子段重复取钟，将单查询 `clock_gettime` 显著减少。

#### 4.1.3 预期收益
- `idx_lookup t=8` 预计削减 `ProcessInfo/AliveGuard` 原子争用与分配约 **`6–8 µs/q`**（从 `9.5 µs/q` 降至 `~1.5–3 µs/q`）；`clock_gettime` 4.7 µs/q（约 ~470 ns/次）反映的是当前 VM 缺少快速 vDSO 的环境特征，裸金属上单次 `clock_gettime` 仅 ~20–40 ns，因此**不对时钟收益做固定 µs 承诺**，实现时在 VM（及条件允许时的裸金属/非 VM 宿主机）以实测为准。综合预期通用 OLTP 降 CPU 约 **`~4%–6%`**，收益覆盖全部 OLTP 负载（`point_select`、`range_scan`、`idx_lookup`、`index_join`）。

#### 4.1.4 对 Go 行为的影响
- **零用户可见差异**（需守住 4 条不变量）：
  1. `SHOW PROCESSLIST`、`INFORMATION_SCHEMA.PROCESSLIST`、`KILL QUERY/CONNECTION`、`server_memory_limit` OOM killer 字段与可见性完全不变。
  2. `expensive_log_time` 逐语句重置、`expensive_txn_log_time` 仅同 `cur_txn_start_ts != 0` 结转、`time` 仅同 `(info, command)` 结转，与 Go `session.go:1464-1481` 完全一致。
  3. `sessVars.StartTime` 在 `ExecuteStmt` 入口（领完 admission token 且完成 `COM_QUERY` 解析之后，对齐 Go `session.go:2031`）独立采样，保证 `Query_time`（`now - StartTime + DurationParse`）与 statement summary 既不计入 token 排队也不重复计算解析耗时；`adapter.rs:607/753` 仅在规划耗时 `> 1ms` 或 `max_execution_time > 0` 时重取 `SystemTime::now()`，慢编译查询仍不会把编译耗时计入 `max_execution_time`，快速 OLTP 下 `ProcessInfo.time` 偏差 `< 1ms`（远小于 Go 100ms watchdog 粒度）。
  4. `write_sql_resp_duration` 合并计时段时保持 `rs.finish` 在计时段外（沿用 `conn.rs:3324-3336` 语义）。

#### 4.1.5 验证方法
- 单测/并发测：
  - 为 `set_process_info` 的 3 条结转/重置规则各补 1 个单测：（a）同一连接第二条慢查询重新触发 `expensive_log_time`；（b）`expensive_txn_log_time` 同事务保留、切事务重置；（c）`time` 仅在 `(info, command)` 同时相等时保留；外加多线程 COW + 原地更新并发压测。
  - `ConnectionAliveGuard` 开启/退出/unwind、`upgrade_to_tls` 替换 probe、`close_conn` 清理且无 `Arc` 泄漏单测（覆盖 `sqlkiller.rs:435`、`sbtest_results.rs:6961`）。
- 基准与火焰图：`cachebench`（`idx_lookup`、`range_scan`、`index_join` `t=1/t=8`）与 `sysbench oltp_point_select` 前后对比 + `perf record -e cpu-clock --call-graph fp`，确认 `__aarch64_cas8_acq_rel` 与 `clock_gettime` 样本占比下降；若有非 VM 宿主机，另测时钟收益。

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
   - **顺序不变式（仅查找有序，输出恒保持原索引序）**：
     - Go `memIndexLookUpReader.getMemRowsIter`（`mem_reader.go:744-803`）即使在 `keep_order == false` 时也按索引返回顺序发出行，仅在 `desc == true` 时逆序。因此本方案**无论 `keep_order` 真假，一律通过一次 O(k) 遍历按 `orig_idx` 将命中索引回填到 `ordered: Vec<Option<usize>>`**；当 `self.compare_exec.desc == true` 时逆序遍历 `ordered`（严格等价于 `mem_reader.rs:1190-1192` 的 `tbl_kv_ranges.reverse()` + `CacheRangeIter(reverse=true)`）。
     - 若 `self.keep_order && self.compare_exec.need_extra_sorting`：继续走 `MemTableReader::get_mem_rows` + `fallible_merge_sort` 路径（`mem_reader.rs:807-810`）。
   - **多分区（`grouped_kv_ranges`）**：以 `(pr.physical_table_id, handle)` 按分区处理或统一按 `(physical_table_id, encoded_handle)` 升序排序查找后再按 `orig_idx` 回填，`Handle::Partition(ph)` 取 `ph.partition_id`（与 `request_builder.rs:714-715` 一致）。
   - `MemRowsIterForTable` 新增轻量 `CacheIndexIter` 模式（`cache_indices: Vec<usize>` + `pos: usize`），直接复用 `cd.decode_to_chunk` 与 Item 3 的批量过滤逻辑。
3. **可选后续（不在 PR-3 首版）**：若 PR-3 实测后 `idx_lookup t=8` 缓存查找仍 `> 8%`，再评估在 `ImmutableKvCache` 加载期附带轻量 `IntHandle -> entry_idx` 开放寻址索引（约 400KB/10万行，不预解码行数据），把 `~550` 次比较再压到 50 次 O(1) 探测。

#### 4.2.3 预期收益
- `idx_lookup t=8`：消除 50% 的 `end_key` 二分 + 剩余查找比较次数再降 ~40%–65% + 消除 ~200 次/q 的 `KeyRange` 堆分配（O(k) `orig_idx` 回填仅约 50 次数组写入，开销可忽略），预计回收 **`14–21 µs/q`（总 CPU `-7%` 到 `-11%`，QPS `+8%–12%`）**；`idx_lookup t=1` 同理。

#### 4.2.4 对 Go 行为的影响
- **零用户可见差异**：
  - 无论 `keep_order` 真假（含 `desc` 与 `need_extra_sorting`），输出行序严格保持 Go `memIndexLookUpReader` 的原索引顺序（或 `compare_exec` 排序顺序），客户端与 `tidb-ab` 黄金输出逐行一致。
  - `CommonHandle`、`IntHandle`（含 `i64::MIN`/`i64::MAX` 与 unsigned）、`Handle::Partition`、重复 handle 与 `v.is_empty()` 墓碑均按原语义处理。

#### 4.2.5 验证方法
- 单测：覆盖 `lookup_sorted_exact`（空、单键、首尾键、全命中、全未命中、重复键、聚集/均匀随机键、与逐个 `get()` 交叉 fuzz）；在 `crates/executor/src/union_scan/tests.rs` 新增 `keep_order=false/true`（均校验输出行序与原索引序完全一致）、`desc=true/false`、`CommonHandle`、`v.is_empty()` 墓碑、多分区回表测试。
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
     - `flush_filtered_chunk` 按条件个数分流（采用方案 B，见下方 §4.3.4）：
       - **单条件（`conditions.len() == 1`）**：直接调用既有 `tidb_expression::chunk_executor::vectorized_filter(eval_ctx, &self.eval_state, &mut self.rpn, self.reader.enable_vectorized_expression, &self.reader.conditions, &mut self.chk, std::mem::take(&mut self.selected))`（无需修改 `crates/expression`），对 `selected[i] == true` 的行调用 `req.append_row(self.chk.get_row(i))`。
       - **多条件（`conditions.len() > 1`）**：保留 1024 行批量解码进 `self.chk`（消除逐行 `chk.reset()`），但在 `self.chk` 上按行顺序调用既有 `eval_bool_with_type_ctx(eval_ctx, &self.eval_state, &tc, &self.reader.conditions, self.chk.get_row(i))?`，通过行 `req.append_row(row)`。
     - 不做 `mem::swap(&mut self.chk, req)`，避免 `req.sel` / 列类型 / `required_rows` 边界风险；拷贝通过行开销相对求值极小。
3. **`Constant` 绑定参数查表自然消除 1024x**：
   - 单条件路径经 `vectorized_filter` → `vec_eval_bool`（`crates/expression/src/expression.rs:919`）→ `RpnNode::Constant`（`crates/expression/src/eval/mod.rs:1471`）→ `rt::fill_constant`（`crates/expression/src/eval/rt.rs:778`）对每批 1024 行仅调用 **1 次** `expr.eval_*`（而非 10 万次），无需修改共享 `Constant` AST 节点（prepared statement 会跨执行共享 `ExprRef`，绝不可写入可变缓存到 `Constant` 本身）。

#### 4.3.3 预期收益
- `full_scan_tbl t=8`：逐行 `eval_bool`（`33.15%`）+ 逐行 `mem_chk` reset/copy（`9.71%`）合计 `42.86%` 预计压缩至 `~4%–7%`（批量 `vec_eval_bool` + 仅命中行拷贝），预计净省 **`~35%–39%` 总 CPU（`~11–12.4 ms/q`，QPS 提升约 `1.5x–1.6x`）**；同时收益覆盖带单个残余过滤条件的缓存表 `range_scan`（如 `WHERE id BETWEEN ? AND ? AND k >= ?` 索引区间下推后仅剩 `k >= ?`）。

#### 4.3.4 对 Go 行为的影响
- **对照基准为 Go 缓存表逐行 `memTableReader`（`mem_reader.go:943/959` `expression.EvalBool`），而非 `SelectionExec`**：
  - **PR-4 落地采用方案 B（零行为差异，无需 `rulings.toml` 裁决）**：
    1. **单条件（`conditions.len() == 1`）走 1024 行 `vectorized_filter`**：仅 1 个合取项时不存在后续合取项，合取项优先与逐行顺序完全等价，NULL 行为、报错对象、告警集合与告警顺序在 `vec=1` 与 `vec=0`（`row_based_filter` 单过滤器按行循环）下均与 Go `memTableReader` **100% 零差异**；且完整覆盖 `full_scan_tbl`（`WHERE k >= ?`）与 `range_scan`（`WHERE id BETWEEN ? AND ? AND k >= ?`）。
    2. **多条件（`conditions.len() > 1`）保留 1024 行批量解码，求值走逐行 `eval_bool_with_type_ctx`**：若多合取项按合取项优先批求值（包括 `vec=0` 的 `row_based_filter`），当不同合取项在同一批的不同行报错（例如 `id + (i64::MAX - 1) > 0` 在第 2 行溢出、`k + i64::MAX > 0` 在第 1 行溢出）时，会改变首次返回的具体错误以及报错前积累的告警数/顺序。保持逐行 `eval_bool_with_type_ctx` 后，在 `vec=1` 与 `vec=0` 下 NULL 短路、首次报错对象、报错前告警数与告警顺序均与 Go `memTableReader` **100% 零差异**。后续项见 **`#1370`**：待 Go 完全下线、不再需要与 Go `memTableReader` 保持逐行报错/告警对齐后，将多条件也切换为向量化批处理过滤。
    3. 当 `tidb_enable_vectorized_expression = 0` 或 `!f.vectorized()` 时，单条件路径自动回退 `row_based_filter`（单过滤器按行顺序求值，零差异）。

#### 4.3.5 验证方法
- 单测：覆盖 `batch_size` 边界（`req.num_rows() > 0`、低选择率跨多批、0% 全过滤、100% 全命中）、新旧格式行混合、NULL 短路防回归（`k IS NULL` 行叠加 `CAST(c AS SIGNED) > 0` 断言 0 告警）、多条件逐行语义防回归（`[id + (i64::MAX-1) > 0, k + i64::MAX > 0]` 首次报错归属、报错前告警数、多告警合取项逐行交替顺序，同时验证 `vec=true/false`）、prepared 参数 `?`、`enable_vectorized_expression = false` 回退。
- 基准与火焰图：`cachebench` `full_scan_tbl`（`t=1/t=8`）+ `tidb-ab` 结果对比，确认 `eval_bool_with_type_ctx` 与 `mem_chk` reset 热点消失。

---

### Item 4：`#658` 全局锁 ①：统计信息缓存 LFU 全局 `Mutex`（`lfu.rs` + `cache/mod.rs`）

#### 4.4.1 现状与争用位置
- 来自 issue `#658` 全局锁审计（注：当前 `tc_100k` 单表缓存基准中计划命中 PlanCache，此锁不在缓存表 CPU 分解报告前列，但在多表并发冷规划与统计读取场景下构成全局串行点）：
  1. `crates/statistics/src/handle/cache/lfu.rs:176`：`Lfu::primary` 为全局 `std::sync::Mutex<PrimaryCache>`。每次 `Lfu::get(tid)`（`:385-405`）均加排他锁以更新 `guard.clock`、`entry.freq`、`entry.last_touch` 与 `guard.hits`/`misses`。
  2. `crates/statistics/src/handle/cache/mod.rs:314`：`StatsCacheImpl::inner` 为 `std::sync::RwLock<Arc<StatsCache>>`。每次 `StatsCacheImpl::get`（`:622-624`）先调用 `load()`（`:402-404`）获取读锁并 `Arc::clone`，导致 `RwLock` 读计数与 `Arc` 引用计数缓存行在多核间反复弹跳，而写入（`replace_inner` `:563-571`）仅在后台统计刷新或 `clear()` 时发生。

#### 4.4.2 优化方案
> **为什么放弃初版 `RwLock` 方案，改用 64 分片 `ArcSwapOption` 无锁读快照 + 均摊重建？**
> 1. 8 线程 `--profile release-checked`（ARM64 Linux）实测显示，初版朴素 `RwLock` 在 `t=8` 反而退化（`StatsCacheImpl::get [64-keys] t=8` `4.98 → 4.32 Mops/s`，`Sieve::get [64-keys] t=8` `17.87 → 5.75 Mops/s`）：根因是 `RwLock::read` 每次仍对共享状态字做跨核原子 CAS 弹跳，叠加 `tidb-metrics` 每次 `stats_cache_op_inc` 查 `MetricVec` 读锁与共享 `hits/misses/touch_seq` 原子写入。
> 2. 单一大快照在写入后若固定 2 次读即在互斥锁内全量克隆 `O(N)`，则在读写混合 churn 负载（`N = 50k`，1 写 + 3 读/轮）下会放大至 `~782 µs/iter`。采用 **64 分片快照 + 每分片均摊重建阈值 `max(2, shard.len())`** 后，单次写仅失效 1/64 分片（其余 63/64 维持无锁读），且每个分片重建成本上限缩小 64 倍并均摊为 O(1)/读，churn 负载不再触发锁内全量拷贝。

1. **`Lfu` 64 分片无锁读快照 + 分片计数 + 热点采样（`crates/statistics/src/handle/cache/lfu.rs`）**：
   - 将 `PrimaryCache` 主表拆为 64 分片 `shards: Box<[HashMap<i64, Arc<PrimaryEntry>>; 64]>`（按 Fibonacci 哈希定位分片），在 `Lfu` 上配对 `read_snaps: Box<[ArcSwapOption<HashMap<i64, Arc<PrimaryEntry>>>; 64]>`（带 `// N13-allow:`）。
   - `PrimaryEntry::freq`、`PrimaryEntry::last_touch` 改为 `AtomicU64`；`hits`、`misses` 上移至 `Lfu` 为 32 个 128 字节对齐分片计数器 `StripedCounter`（`metrics()` 求和保持精确计数）；启用 `touch_seq: AtomicU64`。
   - **合规标记**：`scripts/check_model_mutability.py:46` 扫描整个 `crates/statistics/src`，所有新增 `ArcSwapOption` / `AtomicU64` / `ArcSwap` / `thread_local!`（含构造点）必须在同行添加 `// N13-allow: <reason>` 注释。
   - **读路径（`Lfu::get(tid)`）**：先无锁读取 `read_snaps[shard].load()`；命中时调用 `touch_entry`（`freq < 16` 精确递增 `touch_seq`/`freq`/`last_touch`，`freq >= 16` 按线程本地 tick 1/64 采样更新，避免热点表跨核原子写风暴）并克隆 `Arc<Table>`。仅当该分片快照被近期写失效时回退 `primary.lock()`，累加 `reads_since_write[shard]`，并在 `reads_since_write[shard] >= max(2, shard.len())` 且 `shard.len() <= 4096` 时在锁内发布该分片快照。
   - **写路径（`put` / `del` / `evict_over_capacity` / `clear`）**：在 `primary.lock()` 内完成变更并仅失效被修改的分片快照（`clear` 失效全部 64 分片），消除发布/失效 TOCTOU 竞态。`evict_over_capacity` 仍按 `(freq, last_touch, k)` 在全部分片中选出全局最低频受害者。`put` 覆写已有键时复制旧 `Arc<PrimaryEntry>` 的 `freq`，与并发快路径 touch 竞态时可能丢失单次采样计数（对采样 LFU 排序无害）。
2. **`StatsCacheImpl::inner` 改 `ArcSwap<StatsCache>`（`crates/statistics/src/handle/cache/mod.rs`）**：
   - 在 `crates/statistics/Cargo.toml` 增加 `arc-swap = "1"`（与 `crates/infoschema/Cargo.toml:37` 同版本），将 `StatsCacheImpl::inner`（`:314`）改为 `ArcSwap<StatsCache>`（带 `// N13-allow:`）。
   - `StatsCacheImpl::load()`（`:402`）保持 `-> Arc<StatsCache>` 签名（内部改 `self.inner.load_full()`）供冷调用方兼容；而 `StatsCacheImpl::get`（`:622`）等热读路径直接通过 `self.inner.load().get(table_id)` 借用 `Guard`，省去 `RwLock::read` 计数修改和 `Arc<StatsCache>` 引用计数弹跳；`replace_inner`（`:563`）调用 `let old = self.inner.swap(new_cache); old.close();`（仅后台低频刷新，不触发 Item 1 的高频 `store` 争用）。
3. **`tidb-metrics` 预缓存统计缓存 hit/miss 计数器（`crates/metrics/src/lib.rs`）**：
   - 通过 `LazyLock<IntCounter>` 预缓存 `STATS_CACHE_HIT_COUNTER` 与 `STATS_CACHE_MISS_COUNTER`（对齐 Go `HitCounter`/`MissCounter`），消除每次 `stats_cache_op_inc("hit" | "miss")` 访问全局 `MetricVec` 读锁与标签哈希的开销；指标名称、标签与语义完全不变。

#### 4.4.3 预期收益
- 消除并发规划期对 `Lfu::get` 的互斥阻塞及 `StatsCacheImpl::get` / `MetricVec` 的跨核锁争用；在多表并发读下 `StatsCacheImpl::get [64-keys]` 达 3.7x–5.2x 吞吐提升，同时在 `N = 1k/10k/50k` 读写混合 churn 场景下维持 O(1) 均摊写读开销、无相对 `main` 的显著退化（以 8 线程读 + 单线程 churn microbench 实测验收）。

#### 4.4.4 对 Go 行为的影响
- **与 Go 语义等价（含采样说明）**：
  - 冷却/低频表（`freq < 16`）的 `touch_seq`/`freq`/`last_touch` 精确更新，单线程淘汰序与原实现一致；热点表（`freq >= 16`）采用 1/64 采样更新，会改变极高频表之间的精确单线程淘汰相对次序（与 Go 上游 `dgraph-io/ristretto` TinyLFU 采样估算口径一致，对功能正确性无影响）。
  - `LfuMetrics` 的 `hits`/`misses` 通过 32 分片精确求和保持零误差（兼容 `crates/statistics/tests/stats_handle_unit.rs`）。
  - `ArcSwap::swap` + `old.close()` 与原 `std::mem::replace` + `old.close()` 拥有完全一致的生命周期与并发可见性；`Arc<Table>` 仍为只读不可变快照（N13）。

#### 4.4.5 验证方法
- 运行 `python3 scripts/check_model_mutability.py` 验证新增 `N13-allow` 全部通过。
- 在 `crates/statistics/tests/stats_handle_unit.rs` 增加多线程并发 `get` / `put` / `del` / `replace_inner` / `clear` 压测、快照失效与精确指标单测、8 线程 `StatsCacheImpl::get` 读微基准，以及 `N = 1k/10k/50k` 读写混合 churn 基准（`put + 3*get` 交替，确认相对 `main` 无退化）。

---

### Item 5：`#658` 全局锁 ②：Schema 缓存 SIEVE 全局 `Mutex`（`crates/infoschema/src/sieve.rs`）

#### 4.5.1 现状与争用位置
- 来自 issue `#658` 全局锁审计：`crates/infoschema/src/sieve.rs:230` 将 `Sieve<K, V>::mu` 定义为全局 `parking_lot::Mutex<Inner<K, V>>`。
- 所有 `infoschema_v2.rs:1321, 1423, 1555, 1629, 1741` 的 `table_cache.get` 都进入 `Sieve::get`（`sieve.rs:322-332`），在排他锁内执行：查表 → 写 `e.visited = true` → **调用 `s.hook.on_hit()` / `on_miss()`（`:327, 330`）** → `e.value.clone()`。

#### 4.5.2 优化方案
> 同 §4.4.2，实测初版朴素 `RwLock` 在 8 核 ARM64 上 `Sieve::get` 反退化（`17.87 → 5.75 Mops/s`），故采用 **64 分片无锁 `ArcSwapOption` 读快照 + 每分片均摊重建**。

1. **64 分片无锁读快照 + `SharedSlot<V>` 共享 `visited` 位（`crates/infoschema/src/sieve.rs`）**：
   - 将每个条目拆为共享不可变值与原子访问位 `struct SharedSlot<V> { value: V, visited: AtomicBool }`，`Entry<K, V>` 持有 `slot: Arc<SharedSlot<V>>`。
   - 将 `Inner::items` 拆为 64 分片 `shards: Box<[HashMap<K, Entry<K, V>>; 64]>`（按 `RandomState` 哈希定位分片，SIEVE 全局双向链表 `ll` 与 `hand` 仍由 `mu: Mutex<Inner<K, V>>` 保护），在 `Sieve` 上配对 `read_snaps: Box<[ArcSwapOption<HashMap<K, Arc<SharedSlot<V>>>>; 64]>` 与无锁 `len: AtomicUsize`。
   - `Sieve::get(&key)`：先无锁读取 `read_snaps[shard].load()`，命中时采用 **check-before-write** 避免重复脏写缓存行：
     ```rust
     if !slot.visited.load(Ordering::Relaxed) {
         slot.visited.store(true, Ordering::Relaxed);
     }
     ```
     克隆 `V`（`Arc<Table>`）后在锁外调用指标 hook。仅当该分片快照因近期写而失效时回退 `self.mu.lock()`，累加 `reads_since_write[shard]`，并在 `reads_since_write[shard] >= max(2, shard.len())` 且 `shard.len() <= 4096` 时发布该分片快照（均摊 O(1)/读，避免 churn 负载下的锁内全量拷贝）。
   - `contains`、`peek` 同步走分片无锁快照（未发布时回退 `mu`）；`len` 直接读取 `AtomicUsize`；`set`、`remove`、`evict`、`set_capacity_and_wait_evict` 持有 `mu` 并仅失效涉及分片（`purge` 失效全部 64 分片）。`Entry::size(&mut self)` 仅在写锁内调用，签名不变。
2. **将 `hook` 移出 `Inner`**：
   - `crates/infoschema/Cargo.toml:37` 已依赖 `arc-swap = "1"`。定义 `struct HookSlot(Arc<dyn SieveStatusHook>);`，将 `hook: ArcSwap<HookSlot>` 移到 `Sieve` 顶层字段；`set_status_hook` 经 `Arc::from(hook)` 包装写入，保持外部签名不变。
   - `get()` 完全在锁外执行 `self.hook.load().0.on_hit()` / `on_miss()`，避免在持锁期间更新 Prometheus 计数器（`crates/infoschema/src/metrics.rs:25-50`）。
   - 冷写路径 `set` / `remove_entry` / `evict` / `set_capacity` 仍在写锁内调用 `on_update_size` / `on_update_limit`（以保持 gauge 更新顺序单调一致，避免并发 `set`/`remove` 乱序覆盖最新 size）。

#### 4.5.3 预期收益
- 消除高并发多核表元数据查询在 `table_cache.get` 上的排他锁串行等待及重复命中时的 `visited` 缓存行脏写；纯缓存查表（`noop-hook`）达 `57–88 Mops/s`，`metrics-hook` 较 `RwLock` 提升 `3.4x` 且在 `N = 1k/10k/50k` churn 场景下维持 `0.24–0.33 µs/iter`、无相对 `main` 的 O(N) 退化。

#### 4.5.4 对 Go 行为的影响
- **零语义差异（含 A3 容量口径说明）**：
  - SIEVE 链表（`List<K>`）、`Hand::{None, Node, Stale}`、`Purge` 保留 stale hand、每次 `Set` 最多驱逐 10 项及所有 Prometheus 指标名称/语义（`metrics.rs:3-5`）全部保持不变。
  - **A3 说明**：`Entry::size()` 新增计入 `std::mem::size_of::<SharedSlot<V>>()`（不含 16 字节 `Arc` 控制块头）；由于单条计账字节数略有增加，相同字节容量上限下可容纳的条目数会略少于改前，属于既有 A3 例外（Rust 内存布局估算替代 Go 反射 `Sizeof`）的预期口径。
  - `evict` 在写锁下运行，`visited` 通过共享 `Arc<SharedSlot<V>>` 被写锁与无锁读快照共同观测，驱逐顺序与语义不变。

#### 4.5.5 验证方法
- 保留并跑通 `sieve.rs` 全部单测（含 `test_sieve_policy`、`test_purge`、`test_cache_size`）。
- 新增快照失效线性一致性单测、多线程并发 `get` + `set` + `remove` + `purge` + `set_status_hook` 压测（验证无死锁、无 panic、size 账目最终一致）、8 线程 `Sieve::get` 读微基准，以及 `N = 1k/10k/50k` 读写混合 churn 基准（`miss + set + 3*get` 交替，确认相对 `main` 无退化）。

### Item 6：缓存点查的 EXECUTE 短编译路径

#### 4.6.1 现状
预处理的主键点查（二进制协议 EXECUTE、自动提交）第二次执行起，计划在实例级 plan cache 里，点查执行器存在预处理语句里（D05.3 spec §10）。这时编译只剩：检查参数、算缓存键、查缓存、检查权限、按参数重建计划。

但普通编译路径在这之前要准备很多只有缓存未命中才用得上的东西：规划中途停下重来的状态（等统计信息、等表结构、等子查询）、Preprocess、名字解析上下文、完整的规划上下文、PlanBuilder。Go 没有“中途重来”这套状态（它在 goroutine 里直接等），每条语句的这部分开销也小，所以 Go 不需要单独的短路径。

#### 4.6.2 做法
会话先试短路径（`Session::compile_cached_point_get`），条件不满足就把语句原样交回，走普通路径（`compile_stmt`）。

1. **不重复写规则**。参数检查、缓存键、查缓存、权限检查、按参数重建，两条路调用同一个函数 `get_cached_plan`（由 `GetPlanFromPlanCache` 拆出）；`Optimize` 之后的部分也是同一个 `finish_compile`。以后改缓存失效规则只需改一处。
2. **只认最简单的情形**，下面任何一条不满足都走普通路径：
   - 语句：二进制协议的 EXECUTE；预处理语句里存着点查执行器；schema 版本与预处理时相同；可缓存；不是 stale read、不加锁、没有子查询；参数个数一致。
   - 会话：plan cache 打开；自动提交且不在显式事务中；没有 trace、优化器调试跟踪、历史快照、外部时间戳读、`tidb_read_staleness`、`tx_read_ts`；`tidb_replica_read` 不是就近读；没有打开全局只读开关；没有事务内的临时表信息；没有被淘汰、需要重新装入的 SQL binding。
   - 缓存里的计划：是不加锁的点查，没有 SET_VAR 和资源组 hint。
3. **退回时不留痕迹**。短路径途中加的 warning 先截掉再交给普通路径，由普通路径重新加一次；出错也交给普通路径报。

#### 4.6.3 预期收益
预处理点查，每条语句的 CPU（Linux arm64，服务端 8 核，满速，同一天同一台机器轮流测 2–3 轮，各轮相差不超过 1 µs）：

| 连接数 | Go v8.5.8 | 改动前 | 改动后 | 改动前（PGO） | 改动后（PGO） |
| :---: | :---: | :---: | :---: | :---: | :---: |
| 128 | 82–83 µs | 79–80 µs | **71–72 µs** | 56–57 µs | **52 µs** |
| 16 | 99 µs | 106 µs | **96 µs** | 76 µs | **72 µs** |

128 连接的吞吐：改动前 9.6 万/s，改动后 10.5 万/s；PGO 为 12.7 万/s → 13.3 万/s。sysbench 只读混合、小 join、10 行范围查询没有变化（相差 1% 以内）。PGO 的收益较小，因为 PGO 已经把准备工作的一部分优化掉了；两次 PGO 各用自己的二进制重新采样训练。

#### 4.6.4 对 Go 行为的影响
没有用户可见的差别。语句上下文里仍然是 Execute 计划，慢日志、语句摘要、`last_plan_from_cache`、warning 都与普通路径相同。

维护上的代价：普通路径以后如果新增“对每条语句都要做”的步骤，要同时判断短路径是否需要。会话测试把两条路的结果逐项比较，漏掉时会失败（只对测试比较的项有效）。

#### 4.6.5 验证方法
- `cached_point_get_compiles_with_the_same_effects_on_both_paths`：同一串 EXECUTE 分别走两条路，比较结果和会话、语句上下文里留下的内容。
- `cached_point_get_takes_the_general_compile_path_when_something_asks_for_it`：逐条打开上面的条件，确认走普通路径。
- `cached_point_get_that_cannot_be_rebuilt_reports_its_warnings_once`：计划不能按参数重建时（例如参数为 NULL），warning 只出现一次。
- `tools/ab` 与 Go 对比 0 差异；协议字节与改动前的二进制对比 0 差异；Linux 上改动前后的每语句 CPU 和指令数。

### Item 7：会话固定在线程上（`--runtime-topology pinned`）

> 状态：设计已评审；§4.7.6 的切片 1–3 已实现（`--runtime-topology pinned`，默认关闭），切片 4、5 未做。改成默认会修改 N3 §3.1 第 2 条（数据面只有一个运行时、语句不交接，负责人 2026-11-28 确认），要等 §4.7.6 的门禁通过后由负责人决定。

#### 4.7.1 现状
tokio 的多线程运行时在“收到回复的那个线程”上唤醒会话。一条点查等两次（等客户端的命令、等 TiKV 的回复），每次都可能换一个核，会话的状态就要从别的核的缓存里重新取。

实测（预处理点查，PGO，Linux arm64，服务器 8 核）：同一个程序，8 个工作线程、128 连接与 1 个工作线程、16 连接相比，每条语句的指令数相同（约 10.7 万），L2 缓存未命中 1,690 次对 626 次，等内存的周期 3.7 万对 0.6 万，CPU 51 µs 对 37 µs。换分配器设置（大页、关闭采样、每核 arena）没有效果。

原来的 `no-steal` 解决不了：TiKV 客户端的任务全在 0 号线程上，并行算子也只能用一个线程（`docs/perf/tokio-wakeup-analysis.md` §4，当时 QPS 下降 8%–14%）。

#### 4.7.2 做法
1. **两组线程**。会话线程 N 个，只跑连接任务；共享线程池 N 个工作线程（现在的工作窃取运行时），跑 `pool.spawn` 出来的并行 worker、后台任务和重语句。N = CPU 数。代码仍然全部 `Send`，不依赖线程局部状态。
2. **每个会话线程是一个只有 1 个工作线程的 `multi_thread` 运行时**，不用 `current_thread`。同步代码里还有会阻塞线程的等待（`#1270`：统计信息同步加载、`Handle::block_on` 的几处、语句摘要和 Top SQL 的采集）。这些地方在 `multi_thread` 上已经用 `block_in_place` 包住：等待期间 tokio 换一个线程继续跑同一运行时的其他会话。`current_thread` 上则会冻住该线程的全部会话。没有别的工作线程可以窃取，所以会话仍留在原处，CPU 收益相同（§4.7.3）。
3. **客户端 socket 跟着会话走**。accept 之后把 socket 注册到会话所在的运行时，否则客户端命令仍由 accept 所在的运行时唤醒。原型第一版漏了这一步，完全没有收益。
4. **TiKV 连接按会话线程分组，不新增连接**。直接用现有的 `grpc-connection-count`（默认 4）条连接：每条归相邻的几个会话线程，8 核时正好每 2 个线程一条。共享线程池和控制面的请求轮流用这些连接。
   - 一组的收发循环和 HTTP/2 任务跑在组内第一个线程上。组内其他线程的回复要跨一次线程，但会话本身不移动；实测每 2 个线程一条与每线程一条的 CPU 相差不超过 2 µs。
   - 组内第一个线程上的长 poll 会拖慢整组的回复，所以下面第 5 点在用满 2 ms CPU 后移走长语句。`block_in_place` 期间不受影响。
5. **长语句移到共享线程池**（切片 3）。
   - **只看 CPU，不看计划**：一条命令在会话线程上累计用了 2 ms CPU（`SliceConfig::home_budget`）后，剩下的部分移到共享线程池，命令结束再回来。用每次 poll 已有的 `Instant`，不加系统调用。原设计先按计划判断、CPU 只作兜底；实测表明只靠 CPU 就够（见 §4.7.3），不用维护一份“哪些计划算重”的清单，估算不准时也不会判断错。
   - **移动的方式**（`tidb_runtime::place`）：会话线程上的外层任务把整个连接 future 交给共享线程池，自己等它的 `JoinHandle`；命令结束后 future 交回来。等待时持有一个“丢弃即中止”的守卫：外层任务被中止时，池里的任务也中止，不会变成没人管的后台任务。会话、执行器的代码不用改，只由服务器标出命令的开始和结束。
   - 任务状态（`TaskState`、Top SQL 标签、CPU 记录）在 future 里，随任务移动。
   - 并行执行器的 worker 从一开始就在共享线程池里（`ExecCtx::pool`），不受移动影响。语句路径上只有慢日志读取用了裸 `tokio::spawn`，已改。
   - **两组线程抢核**：两组共 2N 个线程抢 N 个核，CPU 用满时会话线程有 25%–49% 的时间在等核。
     - 试过两个简单的办法，都不够：共享线程池用 nice 19，p99 几乎不变；共享线程池只开 N/2 个线程，对单任务重查询没有用，而且只有重查询时吞吐低 45%。
     - 所以用内核的空闲调度类（Linux `SCHED_IDLE`），开关是 `--statement-thread-class idle`，默认 `normal`。只能和 `pinned` 一起用；系统没有这个调度类或不允许设置（容器沙箱）时，启动报错。
     - 打开后有第三组 N 个线程（`tidb-rs-idle`），只跑移走的语句和语句的并行 worker（`ExecPool::spawn`）。后台任务、PD 时间戳流、TiKV 连接留在共享线程池；etcd 续约、owner 选举、GC safe point、schema lease 在 `ControlRuntime`。它们都是普通调度类。
     - 空闲类的线程不能自己退出这个类，它新建的线程也是空闲类（`SCHED_RESET_ON_FORK` 只对实时类有效）。所以语句不能对别的运行时直接调用 `spawn_blocking`，要先在那边 `spawn` 一个任务。落盘用的句柄在 `open` 时就保存下来，那时语句可能还在会话线程上，所以保存的是语句线程池的句柄（`ExecPool::statement_runtime`），不是当前运行时的。日志轮转时压缩旧文件的线程可能是空闲类，它只用一次，没有影响。
     - 现在只有只读语句，不持有行锁。**支持写语句时，写语句不能放到空闲类**：它得不到 CPU 时会一直占着行锁，也不能及时续约。
     - 与会话共用的锁（region 缓存、schema 缓存等）：理论上空闲类线程可能在持锁时失去 CPU。下面的实测里点查 p99 没有因此变差，但没有单独构造测试。
     - **不能用的情况**：同一个 cgroup 里有别的进程占满 CPU，重查询比 `normal` 慢约 80–190 倍（§4.7.3）。独立的容器、systemd 服务各有自己的 cgroup，不受影响。
6. **关闭顺序**：停止 accept → 优雅关闭照旧等连接结束 → 中止剩下的连接任务并等它们全部析构（包括移走的） → 关共享线程池 → 关会话线程的运行时。会话线程最后关：移走的 future 和共享线程池里的任务可能还在用会话运行时的定时器和 TiKV 连接，会话运行时先关会让 `Sleep` panic（有测试复现）；反过来，连接结束后留在会话线程上的任务只用自己的运行时。
7. **命令之间重新分配连接**。只在 accept 时轮流分配，忙连接可能都落在同一个线程上。连接空闲、等下一条命令时（没有打开的事务和游标），如果本线程长时间排队而别的线程空闲，就把连接移到空闲线程，并重新注册 socket。判断条件用基准定；移动要少，否则又回到每条语句换核的问题。

#### 4.7.3 实测
原型，预处理点查和文本协议只读混合。每格为“服务器 CPU / TiKV CPU（µs/条）、吞吐”，同一次开机轮流测，每项 4 秒一轮；tidb-rs 的点查测了两轮，服务器和 TiKV 的 CPU 相差都不超过 1 µs；Go 和只读混合只有一轮。

| 负载 | Go v8.5.8 | 现在（steal） | 每线程一条连接 | 每 2 线程一条连接 |
| :--- | :---: | :---: | :---: | :---: |
| 点查 128 连接 | 73 / 43，105k/s | 49 / 36，144k/s | 40 / 41，157k/s | **40 / 39，158k/s** |
| 点查 16 连接 | 96 / 65，56k/s | 72 / 65，73k/s | 45 / 72，82k/s | **47 / 69，81k/s** |
| 只读混合 128 连接 | 168 / 57，47k/s | 103 / 47，76k/s | 100 / 55，79k/s | **94 / 53，78k/s** |
| 只读混合 16 连接 | 190 / 79，38k/s | 126 / 71，55k/s | 109 / 83，57k/s | **109 / 83，53k/s** |

- 收益要看两边之和：TiKV 的 CPU 因为批次变小而上升。
- 全部会话线程共用连接时（一组 8 个，或用共享线程池的连接），TiKV 的 CPU 不上升，但 128 连接的吞吐比现在低 5%–9%。
- 4 个线程一组在这一轮明显变差（94k/s）。**原因已查明，与分组无关**：TiKV 把每条连接分给一个 gRPC 线程（这里共 4 个），两条连接碰巧落在同一个线程上，该线程跑满（111%）。重启三次：两次落在同一线程，9.5 万/s；一次分开，15.0 万/s、41 µs。连接越少越容易碰上，上一条里共用连接时的吞吐下降很可能也是这个原因（未单独验证）。steal 和 Go 也有同样的风险。
- 会话线程用 1 个工作线程的 `multi_thread`：128 连接 41 µs（同时测的 steal 51–52 µs），16 连接 48 µs（73 µs），各两轮。`current_thread` 同时测为 44–45 µs 和 48 µs；128 连接的差别至少部分来自上面的 gRPC 线程分配，不能说明 `current_thread` 更慢。

重查询在旁边时（64 个点查连接，每线程一条连接，**没有**做上面第 5 点）：

| 旁边的查询 | 点查 p50（steal → pinned） | 点查 p99 | 重查询 p50 |
| :--- | :---: | :---: | :---: |
| 1 个聚合（10 万组） | 0.64 → 0.51 ms | 2.9 → 3.0 ms | 41 → 51 ms |
| 4 个聚合 | 2.19 → 0.76 ms | 5.9 → **8.1 ms** | 82 → 93 ms |
| 4 个窗口函数 | 1.04 → 0.46 ms | 2.3 → **4.1 ms** | 14 → 18 ms |

p99 和重查询都变差，当时据此认为第 5 点是必需的。

**后来查明，p99 变差的主要原因不是重语句留在会话线程上，而是两组线程抢核**（切片 3 的代码，点查固定速率，64 个连接，每格一轮；“移动”指 2 ms 后移走）：

| 旁边的查询（4 个连接） | 指标 | Go | steal | pinned 不移动 | pinned 移动 | pinned 移动 + 空闲调度类 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| 窗口函数，点查 4.5 万/s | 点查 p50 / p99（ms） | 0.70 / 3.1 | 0.93 / 2.9 | 0.58 / 4.9 | 0.57 / 4.8 | **0.22 / 1.1** |
| | 窗口函数 p50（ms） | 15.8 | 13.0 | 14.4 | 14.4 | 16.2 |
| 并行聚合，点查 2 万/s | 点查 p50 / p99（ms） | 2.2 / 9.6 | 2.4 / 7.1 | 1.6 / 10.3 | 1.3 / 9.4 | **0.57 / 5.2** |
| | 聚合 p50（ms） | 118 | 79 | 83 | 82 | 82 |

- 换着试过：内核时间片从 2.8 ms 缩到 0.4 ms，p99 只降 10%–15%；共享线程池调低优先级（nice 10），只降约一成；`SCHED_BATCH` 没有效果。
- CPU 没有用满时没有这个问题：旁边 1 个窗口函数（整机约 60%），点查 p99 steal 1.08 ms，pinned 0.73 ms，会话线程等核的时间只占 3%–5%。
- 只用一个任务计算的重查询（并发度 1 的聚合，4 个连接，点查 4.5 万/s，空闲调度类）必须移动：不移动 p99 4.9 ms，2 ms 后移动 2.6–3.4 ms，5 ms 后移动 3.4–4.0 ms，0.5 ms 与 2 ms 相同；steal 2.7–3.1 ms，Go 3.7 ms。该查询的 p50：steal 53–54 ms，移动 63–64 ms，Go 52 ms。
- 只读混合不受移动影响：128 连接 95 µs、8.1 万/s（steal 102 µs、7.7 万/s），p99 3.7 ms（steal 3.1 ms）；16 连接 110 µs、5.3 万/s（steal 127 µs、5.4 万/s）。
- **空闲调度类的正式代码**（没有用 PGO，服务器 8 核；64 个点查连接，旁边 4 个重查询；每格两轮）：

| 情况 | 指标 | Go | steal | pinned | pinned + idle |
| :--- | :--- | :---: | :---: | :---: | :---: |
| 窗口函数，点查 4.5 万/s | 点查 p50（ms） | 0.70 / 0.69 | 0.76 / 0.76 | 0.68 / 0.69 | **0.49 / 0.44** |
| | 点查 p99（ms） | 3.5 / 3.2 | 2.1 / 2.1 | 2.7 / 2.9 | **1.7 / 1.7** |
| | 窗口函数 p50（ms） | 20.7 / 18.6 | 19.5 / 17.5 | 23.9 / 22.0 | 21.5 / 21.3 |
| 并行聚合，点查 2 万/s | 点查 p99（ms） | 9.1 / 10.3 | 5.4 / 7.9 | 8.9 / 8.4 | **4.1 / 4.2** |
| | 聚合 p50（ms） | 123 / 123 | 87 / 87 | 96 / 96 | 104 / 103 |
| 窗口函数，点查全速 | 点查吞吐（万/s） | 6.0 / 6.0 | 6.5 / 6.4 | 7.0 / 7.0 | **9.1 / 8.9** |
| | 窗口函数 p99（ms） | 38 / 37 | 27 / 26 | 40 / 40 | 87 / 84 |
| 并行聚合，点查全速 | 点查吞吐（万/s） | 2.5 / 2.5 | 3.2 / 2.8 | 4.0 / 4.0 | **8.2 / 8.0** |
| | 聚合 p99（ms） | 210 / 212 | 116 / 117 | 144 / 142 | 367 / 363 |
| 服务器限 4 核（cgroup 配额），点查全速 | 窗口函数 p99（ms） | 87 / 87 | 76 / 79 | 83 / 86 | 177 / 168 |
| 别的 cgroup 里 8 个进程占满这 8 个核 | 窗口函数 p50（ms） | 33 / 34 | 39 / 40 | 44 / 44 | 70 / 66 |
| | 1 个聚合 p50（ms） | 94 / 96 | 81 / 89 | 108 / 106 | 175 / 169 |
| **同一个 cgroup** 里 8 个进程占满这 8 个核 | 窗口函数 p50 | 77 / 77 ms | 50 / 51 ms | 43 / 45 ms | **3.7 / 4.9 s** |
| | 1 个聚合 p50 | 0.27 / 0.27 s | 0.11 / 0.11 s | 0.13 / 0.13 s | **22 / 24 s** |

  最后四行的点查速率是 0.5 万/s，“限 4 核”一行是全速。
- 因此 §4.7.6 中“重查询 p50 不差于 steal（5% 以内）”在 CPU 用满时做不到：窗口函数慢约 25%，单任务聚合慢约 18%。这是把 CPU 优先给短语句的取舍，改默认之前由负责人决定。

**切片 2 的正式代码**（重新训练的 PGO，同一个程序换 `--runtime-topology`，每项 3 秒一轮；pinned 启动了两个进程，两个都列出；8 个会话线程、每个 TiKV store 4 条连接）。每格为“服务器 CPU / TiKV CPU（µs/条）、吞吐”：

| 负载 | Go v8.5.8 | steal | pinned |
| :--- | :---: | :---: | :---: |
| 点查 128 连接 | 74 / 46，102k/s | 50 / 41，141k/s | 40 / 41–42，153k–157k/s |
| 点查 16 连接 | 98 / 71，54k/s | 73 / 72，72k/s | 48–49 / 72–75，80k–81k/s |
| 只读混合 128 连接 | 169 / 61，47k/s | 102 / 50，77k/s | 97 / 58–59，78k–79k/s |
| 只读混合 16 连接 | 191 / 86，38k/s | 128 / 81，54k/s | 111 / 85–90，52k/s |

- 只读混合 16 连接的吞吐比 steal 低约 4%，**不满足 §4.7.6 的门禁**，原因未查。
- 两个 pinned 进程的 4 条连接在 TiKV 的 gRPC 线程上的分布不同：一个平均分在 4 个线程上（各约 62%），另一个有两条落在同一个线程上（108%，另一个线程空闲）。这一次吞吐没有变差。
- `tools/ab` 全部负载：pinned 与 steal 都是 0 差异（1,900 条语句）。
- 128 个连接执行只读混合、同时有 4 个大连接查询时停止服务器：等满 15 秒宽限期后退出，与 steal 相同，没有 panic。

#### 4.7.4 对 Go 行为的影响
- 查询结果、错误、协议没有变化。
- 每个 TiKV store 的连接数不变，仍是 `grpc-connection-count`。核数多时一条连接对应更多会话线程；要不要随核数增加连接，由 16 核以上的实测决定。
- 线程数从 N 变为 2N（打开空闲调度类时为 3N）；CPU 上限仍由核数决定。
- 会话线程上的同步等待都经过 `tidb_runtime::block_in_place`，按调用处记录次数和时长（`tidb_rs_runtime_block_in_place_seconds`）；clippy 禁止直接调用 tokio 的函数。
- `KILL`、优雅关闭、连接数统计、停顿检测、Top SQL 的 CPU 归属要在两组线程上都成立。

#### 4.7.5 备选方案
| 方案 | 不选的原因 |
| :--- | :--- |
| 修改 tokio，唤醒时回到原来的线程 | 要长期维护 tokio 分支 |
| 减少每条语句的原子操作和小对象 | 未命中分散在几十处，单处不超过 25 次/条（共 1,690），逐个改到不了目标；可以与本项叠加 |
| 每核一个进程 | CPU 相同，但缓存、统计信息、内存上限都要按进程拆开 |

#### 4.7.6 切片与门禁
1. client-rust：把连接的任务放到指定的运行时，并按会话线程选连接（只新增 API）。
2. `tidb-runtime` + `tidb-server`：`pinned` 拓扑、socket 注册、关闭顺序；默认关闭。
3. 长语句移到共享线程池，同时检查裸 `tokio::spawn`；之后单独一个 PR 设置语句线程的调度类（已实现，默认关闭）。
4. 命令之间重新分配连接。
5. 全部测试在 `pinned` 下也跑一遍（夜间，与 `no-steal` 相同）。

改成默认之前必须满足：

**功能**
- 语句已移走时：KILL QUERY、KILL CONNECTION、客户端断开、优雅关闭、`max_execution_time`，每种都有测试；KILL CONNECTION 后语句确实停止、socket 关闭。
- 同步等待（统计信息同步加载等）期间，同一会话线程的其他会话继续运行。
- TiKV store 宕机、Region 错误引起大量重试时，结果与 steal 相同。
- `tools/ab` 与 Go 对比 0 差异。

**性能**（每项至少三轮，写明波动）
- 点查和只读混合：服务器 + TiKV 的 CPU 之和不高于 steal，吞吐和 p99 不差于 steal。
- 点查与重查询混合：点查 p99 和重查询 p50 都不差于 steal（误差 5% 以内）。
- 8 个忙连接落在同一个会话线程时，吞吐不低于 steal 的 90%。
- 写负载：索引更新、悲观锁等待，不差于 steal。
- 机器：除 8 核 arm64 外，还要有 16 核以上的 x86；有条件时测 32、64 核和 NUMA。
- 集群：至少 3 个 tidb-rs 对同一组 TiKV，看 TiKV 的 CPU 之和（批次会更小）。
- 连续运行 24 小时，内存不持续增长（线程数是 2N，分配器缓存更多）。

其中多核机器、多实例集群和 24 小时测试需要机器，开始前先向负责人申请。

---

## 5. 切片划分与实施顺序

拆分为 **4 个独立小 PR**（均 ≤ ~400–600 行，便于 Lucky 逐个评审与独立归因 benchmark）：

| 顺序 | PR | 包含项 | 改动文件 | 预估规模 |
| :---: | :---: | --- | --- | :---: |
| 1 | PR-1 | Item 4 + Item 5（全局锁消除） | `crates/metrics/src/lib.rs`, `crates/statistics/Cargo.toml`, `crates/statistics/src/handle/cache/{lfu,mod}.rs`, `crates/statistics/tests/stats_handle_unit.rs`, `crates/infoschema/src/sieve.rs`, `specs/D16.1-read-path-perf/spec.md` | ~450 行 |
| 2 | PR-2 | Item 1（`ProcessInfo` / `AliveGuard` / `clock_gettime`） | `crates/memory/src/sqlkiller.rs`, `crates/server/src/{buffered_read_conn,conn,conn_stmt,session_mgr}.rs`, `crates/session/src/session.rs`, `crates/poc/session/src/lib.rs`, `crates/executor/src/adapter.rs` | ~350–450 行 |
| 3 | PR-3 | Item 2（`ImmutableKvCache` 分治批查找） | `crates/infoschema/src/tables/cache.rs`, `crates/executor/src/mem_reader.rs`, `crates/executor/src/union_scan/tests.rs` | ~250 行 |
| 4 | PR-4 | Item 3（`MemRowsIterForTable::next_batch` 向量化过滤） | `crates/executor/src/{builder,mem_reader,union_scan}.rs`, `crates/executor/src/union_scan/tests.rs`, `specs/D16.1-read-path-perf/spec.md` | ~250 行 |

> **实施顺序理由**：PR-1 最小且无跨 crate 协议改动，可先行验证 `N13-allow` 与并发锁收益；PR-2 覆盖全部 OLTP 负载且独立于缓存表执行器；PR-3 与 PR-4 都触碰 `crates/executor/src/mem_reader.rs`，按 PR-3 → PR-4 串行提交可避免合并冲突并分别拿到 `idx_lookup` 与 `full_scan_tbl` 的干净 A/B 数据。

## 6. 统一验收门禁

每个 `rs-native-opt` PR 合并前必须全部满足：
1. **标签与说明**：PR 打 GitHub label `rs-native-opt`，正文明确写明 `"不对应 Go 实现"` / `"not a Go port"`，评审人 Lucky。
2. **静态检查与门禁脚本**：仓库全部 `scripts/check_*.py` 通过（含 `python3 scripts/check_model_mutability.py`），`cargo clippy` 无新增警告。
3. **正确性与零行为回归**：对应单测/并发测全绿；`tidb-ab` / 黄金输出对比无新增差异（`SHOW PROCESSLIST`、`KILL`、`expensive_query`、`server_memory_limit`、`keep_order`、`TruncateAsWarning` 逐项验证）。
4. **性能证据**：提交 PR 前后在同机稳态下的 `cachebench`（`tc_100k` 4 负载 `t=1/t=8`）或 `sysbench` 吞吐/P95/每查询 CPU 对比表 + `perf` 火焰图（PR-1 另附 8 线程并发 microbench）；若实测无净收益则不合入。
