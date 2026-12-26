# D14.3 Part 2：Statements Summary v2（持久化）—— 规格说明

> **状态**：**Part 2（Statements Summary v2 持久化）规格草案**（2026-12-21，已完成 `pro` 模型独立自审并修正全部发现，待 Lydia 评审与 Maya 批准；Part 1 Top SQL 见 [`spec.md`](./spec.md) 并已提交 T-5 收官 PR `#1410`；Part 3 `TRACE [FORMAT=...]` / `TRACE PLAN TARGET='debug'` 排在本部分之后）。
>
> **前置依赖**：**`dulao5/tidb-rs#1410`（D14.3 Top SQL T-5）为本部分实施的硬前置**（`#1410` 移除 `crates/observe/src/stmtsummary/reader.rs` 中 `AVG_TIDB_CPU_TIME` 的 `D14.3` 边界桩并将 `scripts/stub_ratchet.tsv` 的 `observe` 降至 `1`；本部分所有实现切片基于 `#1410` 合入后的 `main` 展开）。
>
> **相关文档与裁决**：
> - `specs/D14.2-stmtsummary/spec.md`（§3 v1 语句摘要设计、列边界与测试；§7.5 / §7.8）
> - `specs/D14.3-observability-followup/spec.md`（§0.1 D14.3 整体范围与执行顺序）
> - `specs/D00.3-logging/spec.md`（`tidb-log::sink::RotatingFileSink` lumberjack 兼容轮转）
> - `D14.2 O-2` 裁决（`V2-A`）：`tidb_stmt_summary_enable_persistent = ON` 时在 v2 完成前不触碰 v1 内存 map 并在 `Open` 前报 `blocked-by:D14.3`；本部分完成后解除该边界。

---

## 0. 范围、目标与前置基础

### 0.1 范围与目标

对照 Go TiDB v8.5.8（`8b857efa2036`）与 `tidb-rs-tracker/data/func_blocks.tsv`，本部分完整实现 **Statements Summary v2（文件持久化模式，`tidb_stmt_summary_enable_persistent = true`）**：

1. **`pkg/util/stmtsummary/v2`（`func_blocks.tsv` 中全部 122 个 `D14.3` 函数，含 26 个 Go `zapcore.Encoder` 空实现接口桩建议在 tracker 归 `X`，其余 96 个 `D14.3` 函数全量收敛；另同步升级 `D14.2 O-2` 已归属 `D14.2` 的 3 个顶层代理 `Add`/`Enabled`/`EnabledInternal`，见 §1.6）**：
   - `record.go`（10 函数）：`StmtRecord` 数据模型、`NewStmtRecord`、`Add`、`Merge`、`formatSQL`、`maxSQLLength` 与 JSON Lines 序列化/反序列化（与 Go v8.5.8 `tidb-statements.log` 双向完全互通）。
   - `column.go`（6 函数）：108 列工厂（复用 v1 `reader::uncollected` 保持 6 个 `N10` RU 列在 `Open` 前报 `blocked-by:N10`，`AVG_TIDB_CPU_TIME` 在前置 `#1410` 合入后即可直接返回实采均值）。
   - `logger.go`（31 函数 = 5 核心函数 + 26 Go `zapcore.Encoder` 空桩）：`stmtLogStorage` 基于 `tidb-log::sink::RotatingFileSink` 实现无压缩 JSON Lines 落盘、大小/天数/备份数轮转与 `fsync`。
   - `stmtsummary.go`（37 函数）：`GlobalStmtSummary` / `StmtSummary` 单窗口 LRU + 淘汰桶、后台 1s `rotateLoop`（含 panic 自动恢复重启）、异步窗口落盘、`Close` 优雅刷盘、`Clear` / `ClearInternal`、`Evicted`、`GetMoreThanCntBindableStmt` 及 6 个 `Set*` 顶层代理。
   - `reader.go`（38 函数）：`MemReader`（当前内存窗口 + 淘汰聚合行）与 `HistoryReader`（文件发现、时间范围剪枝、四角色并发扫描/解析流水线、损坏行容错、非阻塞取消与安全 FD 释放）。
2. **`pkg/executor/stmtsummary.go`（10 个剩余 `D14.3` 函数）**：
   - `stmtSummaryRetrieverV2.{retrieve, close, getRuntimeStats, ensureRowsReader, initEvictedRowsReader, initSummaryRowsReader}`、`newRowsReader`、`rowsReader.{pull, close}`、`buildTimeRanges`。
   - 移除 `crates/executor/src/stmtsummary.rs::stmt_summary_v2_blocked`（`D14.3` 桩 -1）并更新原桩单测（`crates/executor/src/stmtsummary.rs:569-590`）。
3. **关联接线（保证生产与端到端闭环）**：
   - **`tidb-planner` `StatementsSummaryExtractor`**：补齐 `find_coarse_time_range` / `build_time_range` / `ExplainInfo`（复用已移植的 `ExtractHelper::extract_time_range`，捕获 `explain_tz` 并移除既有 `blocked-by:D10.11` 桩；**严格遵守 HOLD：不向 `data/block_parts.tsv` 登记 `D10.11` 分片，`build_time_range` 使用 `// glue:` 标注且不新增任何 `D10.11` 标注**），使 `WHERE summary_begin_time / summary_end_time` 谓词下推与历史文件时间范围剪枝在端到端 SQL 中真实生效。
   - **`tidb-sessionctx` 动态变量钩子**：在 `hook_state::stmt_summary` 增加 `V2Ops` 回调注册，将 6 个动态 `SetGlobal` 钩子（及 `sync_readonly_memory_globals`）在持久化模式下转发至 `GlobalStmtSummary`（`SetHistorySize` 保持 Go no-op 语义）。
   - **`tidb-executor` `infoschema_reader.rs` 本地 digest 文本解析**：`TIDB_TRX`（L4662）、`DEADLOCKS`（L4940）、`DATA_LOCK_WAITS`（L5605）通过 `v2::lookup_digest_texts` 在持久化模式下同样可从当前 v2 内存窗口解析本地 `SQL_DIGEST_TEXT`。
   - **`tidb-server-bin/src/main.rs` 启停接线**：移除 `D14.2 O-2` 启动期未移植 WARN（L1938-1943），在 `ControlRuntime` 创建后（L748 之后、`SysVarSync::start_with_guard` L932 之前）启动 `stmtsummary::v2::setup_on(&ctrl_handle, cfg)`（失败记 Go 同文 `ERROR "failed to setup statements summary"`）并同步初始全局变量；在关停阶段（`sys_vars.shutdown()` / 连接排空 / store 关闭之后，**严格早于** L1695 `ctrl_rt.shutdown_timeout`）调用 `stmtsummary::v2::close_async().await` 完成最后窗口刷盘与 `sync()`。

### 0.2 已就绪的前置基础（直接复用）

1. **配置与只读实例系统变量**：`crates/base/src/config/types_gen.rs:1260-1264` 与 `defaults_gen.rs:88-92` 已定义全部 5 个静态配置字段（`stmt_summary_enable_persistent = false`、`stmt_summary_filename = "tidb-statements.log"`、`stmt_summary_file_max_days = 3`、`stmt_summary_file_max_size = 64`、`stmt_summary_file_max_backups = 0`）；`crates/sessionctx/src/variable/session_hooks_ext.rs:261-301` 已实现对应的 5 个 `ScopeInstance` 只读 `GetGlobal` 钩子。
2. **动态全局系统变量与缓存同步**：`crates/sessionctx/src/variable/sysvar_data.rs:281-291` 与 `crates/sessionctx/src/variable/session.rs:1018-1023`（`READONLY_MEMORY_GLOBAL_SYSVARS`）已包含全部 6 个语句摘要动态变量（`tidb_enable_stmt_summary`、`tidb_stmt_summary_internal_query`、`tidb_stmt_summary_refresh_interval`、`tidb_stmt_summary_history_size`、`tidb_stmt_summary_max_stmt_count`、`tidb_stmt_summary_max_sql_length`）。
3. **Lumberjack 兼容轮转文件 Sink**：`crates/log/src/sink.rs::RotatingFileSink`（`tidb-log` rank 1 < `tidb-observe` rank 10，符合 `layers.toml` 分层规则）已实现与 Go `lumberjack` 兼容的按大小/天数/备份数轮转、本地时区备份文件名格式 `<stem>-YYYY-MM-DDTHH-MM-SS.mmm<ext>`（含同毫秒 `-<seq>` 解析器 `parse_backup_timestamp`）及 `flush() + sync_data()`。
4. **Go 兼容 RFC3339Nano 时间编解码**：`crates/base/src/gostd/time/instant.rs` 已提供 `gotime::Time::append_strict_rfc3339`（对应 `time.Time.MarshalJSON`）与 `gotime::Time::parse_strict_rfc3339`（对应 `time.Time.UnmarshalJSON`）；`crates/model/src/gotime.rs:30-50` 已有接受 JSON `null` 的反序列化范式可直接借鉴。
5. **v1 语句摘要与 `ExtractHelper::extract_time_range`**：`crates/observe/src/stmtsummary/` 已实现 `StmtDigestKey`、`StmtExecInfo`、`StmtExecLazyInfo`、`MaxEncodedPlanSizeInBytes`（L335，v2 直接复用不重复定义）、`SimpleLRUCache`、`plancodec::decode_plan`、`uncollected`（`#1410` 合入后仅含 6 个 `N10` RU 列边界）；`crates/planner/src/core/memtable_predicate_extractor.rs:639` 已实现 `ExtractHelper::extract_time_range`（L1）。
6. **`MemTableReaderExec` 异步 `retrieve` 框架与 `panic_guard`**：`crates/executor/src/memtable_reader.rs` 与 `slow_query.rs` 已建立 `async fn retrieve` + `tokio::task::spawn_blocking` 模式；`crates/base/src/panic_guard.rs` 已提供 `catch_unwind_future`（L246）、`catch_unwind_capture`（L208）与 `panic_payload_message`。

---

## 1. Go v8.5.8 全量函数盘点（132 个 `D14.3` 函数）与收敛映射

### 1.1 `pkg/util/stmtsummary/v2/record.go`（10 函数）

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `NewStmtRecord` | 168 | `tidb-observe::stmtsummary::v2::record::StmtRecord::new` | L2 | V2-1 | 初始化不可变字段、表名 CSV（保留 Go 末尾表名为空时的尾逗号行为，与 v1 `statement_summary.rs:538-549` 一致）、复用 v1 `MaxEncodedPlanSizeInBytes` 做 1 MiB 计划截断、`format_sql`、`FirstSeen`/`LastSeen`、`MinResultRows=i64::MAX`；`KeyspaceName`/`KeyspaceID` 未采集置空/0（JSON `omitempty`）；`LazyInfo` 错误处理见 §2.2 |
| `StmtRecord.Add` | 231 | `StmtRecord::add` | L2 | V2-1 | 逐字段累加单次执行统计（含 `r.is_internal = r.is_internal && info.is_internal` 与 `info.result_rows <= 0 => r.min_result_rows = 0`；未采集的 `RUDetail` 保留零值） |
| `StmtRecord.Merge` | 434 | `StmtRecord::merge` | L1 | V2-1 | 合并被淘汰记录至 `evicted.other`（与 Go `record.go:434-592` 逐字段一致：仅合并 Go 显式合并的指标，保持 `ResultRows`/`IsInternal`/`PlanInCache`/`PlanInBinding`/`StorageKV`/`StorageMPP`/`SampleSQL`/`IndexNames` 等未合并字段不变） |
| `formatSQL` | 595 | `tidb-observe::stmtsummary::v2::record::format_sql` | L1 | V2-1 | 按字节切片 `sql[..max_sql_length]` 并追加 `(len:%d)`（与 Go `record.go:595-605` 及 v1 `statement_summary.rs:942` 完全一致）；`max_sql_length == 0` 时返回 `"(len:N)"`；内存保存原始 `Vec<u8>`，JSON 序列化时按 Go `encoding/json` 逐无效字节替换为 `\uFFFD`（`tidb_parser::go_utf8_replace_per_byte`），见 §5.5 |
| `maxSQLLength` | 607 | `tidb-observe::stmtsummary::v2::record::max_sql_length` | L1 | V2-1 | 若 `GLOBAL_STMT_SUMMARY` 已初始化取其 `max_sql_length()`，否则返回 `4096` |
| `GenerateStmtExecInfo4Test` | 615 | `#[cfg(test)] generate_stmt_exec_info_for_test` | L1（测试） | V2-1 | 构造标准测试 `StmtExecInfo` |
| `mockLazyInfo.{GetOriginalSQL, GetEncodedPlan, GetBinaryPlan, GetPlanDigest}` | 704–716 | `#[cfg(test)] MockLazyInfo`（4 方法） | L1（测试） | V2-1 | 实现 `StmtExecLazyInfo` 供单测使用 |

### 1.2 `pkg/util/stmtsummary/v2/column.go`（6 函数）

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `makeColumnFactories` | 511 | `tidb-observe::stmtsummary::v2::column::make_column_factories` | L2 | V2-1 | 映射 108 列工厂；6 个 `N10` RU 列直接调用 `super::super::reader::uncollected(col)` 返回 `Err(blocked)`（零新增桩位），未知列 panic 同 Go |
| `formatBackoffTypes` | 524 | `column::format_backoff_types` | L1 | V2-1 | 按 count 降序 `type:count,...` 格式化，空 map 返回 `GoValue::Nil` |
| `avgInt` | 555 | `column::avg_int` | L1 | V2-1 | `count > 0 ? sum / count : 0` |
| `avgFloat` | 562 | `column::avg_float` | L1 | V2-1 | `count > 0 ? (sum as f64) / (count as f64) : 0.0` |
| `avgSumFloat` | 569 | `column::avg_sum_float` | L1 | V2-1 | `count > 0 ? sum / (count as f64) : 0.0`（保留以完整收敛） |
| `convertEmptyToNil` | 576 | `column::convert_empty_to_nil` | L1 | V2-1 | 空串转 `GoValue::Nil` |

### 1.3 `pkg/util/stmtsummary/v2/logger.go`（31 函数 = 5 核心 + 26 Go `zapcore.Encoder` 空桩）

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `newStmtLogStorage` | 35 | `tidb-observe::stmtsummary::v2::logger::StmtLogStorage::new` | L2 | V2-1 | 构造 `RotatingFileSink`（`compress_gzip = false`，`file_max_size == 0` 按 Go `pingcap/log` 默认 **300 MiB**，`file_max_size < 0` 对齐 Go `lumberjack.Write` 全部写入拒绝退化为 `NopSink`）；初始化失败记 Go 同文 `ERROR "failed to init logger"` 并退化为 `NopSink` |
| `stmtLogStorage.persist` | 50 | `StmtLogStorage::persist` | L1 | V2-1 | 遍历 `window.lru.values()` 在 `record.lock()` 内填 `begin`/`end` 并序列化 JSON 字节、释放 `record.lock()` 后写入 sink（避免慢盘/轮转阻塞并发 `Add`/`MemReader`）；若 `window.evicted.other.exec_count > 0` 同样处理并写入 |
| `stmtLogStorage.sync` | 69 | `StmtLogStorage::sync` | L1 | V2-1 | 调用 `sink.sync()`（`flush + sync_data`） |
| `stmtLogStorage.log` | 73 | `StmtLogStorage::log` | L1 | V2-1 | `serde_json::to_vec(record)`（失败记 Go 同文 `WARN "failed to marshal statement summary"`），经 `StmtLogEncoder::encode_entry` 追加 `\n` 写入 sink |
| `stmtLogEncoder.EncodeEntry` | 84 | `StmtLogEncoder::encode_entry` | L1 | V2-1 | 仅输出 `<json>\n`，不附加时间/级别前缀（与 `crates/log/src/slow_query_logger.rs` 同一写法） |
| `stmtLogEncoder.{Clone, AddArray..AddReflected, OpenNamespace}`（26 方法） | 90–115 | 不移植（随 V2-1 配对 tracker PR 归 `X`） | N/A (`X`) | V2-1 | 仅为满足 Go `zapcore.Encoder` 接口的空函数体，Rust 无 zap 接口（与 `slowLogEncoder` 同批 26 方法一并在 V2-1 tracker PR 归 `X`，见 §1.6） |

### 1.4 `pkg/util/stmtsummary/v2/stmtsummary.go`（37 个 `D14.3` 函数 + 升级 3 个 `D14.2` 顶层代理）

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `Setup` / `Close` | 56 / 62 | `v2::setup`, `v2::setup_on`, `v2::close`, `v2::close_async` | L2 | V2-2 | 管理全局 `GLOBAL_STMT_SUMMARY: RwLock<Option<Arc<StmtSummary>>>` 并注册/清理 `sessionctx` `V2Ops`；生产走 `setup_on(&ControlRuntime)` + `close_async().await` |
| `NewStmtSummary` | 98 | `StmtSummary::new`, `StmtSummary::new_on` | L2 | V2-2 | 校验 `cfg.filename` 非空（空则报错 `"stmtsummary: empty filename"`），初始化窗口与 `StmtLogStorage`，启动 `rotate_loop` |
| `NewStmtSummary4Test` | 137 | `#[cfg(test)] StmtSummary::new_for_test` | L1（测试） | V2-2 | `refresh_interval = 1 year`，注入 `MockStmtStorage`，不启后台循环 |
| `StmtSummary.{Enabled, SetEnabled, EnableInternalQuery, SetEnableInternalQuery, MaxStmtCount, SetMaxStmtCount, MaxSQLLength, SetMaxSQLLength, RefreshInterval, SetRefreshInterval}`（10 方法） | 157–236 | 同名 snake_case 方法 | L1 | V2-2 | 原子读写选项；`SetEnabled(false)` 调 `clear()`，`SetEnableInternalQuery(false)` 调 `clear_internal()`，`SetMaxStmtCount` 下界钳位 `>= 1` 并 `lru.set_capacity`，`SetRefreshInterval` 下界钳位 `>= 1` |
| `StmtSummary.Add` | 242 | `StmtSummary::add` | L1 | V2-2 | `closed` 为真直接返回；先算 `StmtDigestKey::init` 再加 `window_lock` 取/插 `Arc<Mutex<StmtRecord>>`，解锁后再锁 record 累加 |
| `StmtSummary.Evicted` | 274 | `StmtSummary::evicted` | L1 | V2-2 | 在 `window_lock` 内同时快照 `(count, begin)`（消除 Go L281 数据竞争），`count == 0` 返回 `None`，否则返回 `[BEGIN_TIME, END_TIME, EVICTED_COUNT]` |
| `StmtSummary.{Clear, ClearInternal}` | 288 / 296 | `StmtSummary::{clear, clear_internal}` | L1 | V2-2 | `clear_internal` 在 `window_lock` 内按 `lru.keys()` 顺序对每个 key 调用会提升 LRU 顺序的 `lru.get(k)`（照 Go `stmtsummary.go:299-303` 保持完全相同的 LRU 淘汰顺序），并对记录加 `record.lock()` 检查 `is_internal` 后删除（按 Rust 移植安全性消除 Go L301 竞态，无需裁决） |
| `StmtSummary.{Close, flush, rotate, rotateLoop}` | 308–410 | `StmtSummary::{close, close_async, flush, rotate, rotate_loop}` | L2 | V2-2 | `rotate_loop` 1s tick + panic 恢复；`rotate` 换窗后若 `lru.len() > 0 || evicted.count() > 0` 派发 blocking 落盘任务并由在途计数器跟踪；`Close` 先取消 `rotate_loop`、等待在途异步落盘完成、置 `closed=true`，再 `flush()` 并 `sync()` |
| `StmtSummary.GetMoreThanCntBindableStmt` / `GetMoreThanCntBindableStmt` | 338 / 579 | `StmtSummary::get_more_than_cnt_bindable_stmt` / `v2::get_more_than_cnt_bindable_stmt` | L1 | V2-2 | 遍历当前窗口满足 `Select/Delete/Update/Insert/Replace` 且 `auth_users` 非空且 `exec_count > cnt` 的记录（`Prepared` 时取 `normalized_sql`） |
| `newStmtWindow` / `stmtWindow.clear` | 422 / 437 | `StmtWindow::{new, clear}` | L1 | V2-2 | 绑定 `on_evict` 回调将淘汰项合并进 `evicted` |
| `newStmtEvicted` / `stmtEvicted.{add, count}` | 453–479 | `StmtEvicted::{new, add, count}` | L1 | V2-2 | `keys: HashSet<Vec<u8>>` 计数 + `other: StmtRecord`（初始 `min_latency = i64::MAX`, `first_seen = gotime::unix(i64::MAX, 0)`, `last_seen = Time::default()`, `min_result_rows = 0`） |
| `mockStmtStorage.{persist, sync}` | 491 / 497 | `#[cfg(test)] MockStmtStorage` | L1（测试） | V2-2 | 测试内存桩 |
| 6 个 `D14.3` 顶层代理：`SetEnabled`, `SetEnableInternalQuery`, `SetRefreshInterval`, `SetHistorySize`, `SetMaxStmtCount`, `SetMaxSQLLength`；以及同步升级 3 个既有 `D14.2` 代理：`Add`, `Enabled`, `EnabledInternal` | 504–575 | `v2::{add, enabled, enabled_internal, set_enabled, set_enable_internal_query, set_refresh_interval, set_history_size, set_max_stmt_count, set_max_sql_length}` | L1 | V2-2 | 按 `config.instance.stmt_summary_enable_persistent` 路由至 `GLOBAL_STMT_SUMMARY`（未初始化时为安全 no-op / `false`，保证现有 `statement_summary_tests.rs:569-590` 零破坏）或 v1 `StmtSummaryByDigestMap` |

### 1.5 `pkg/util/stmtsummary/v2/reader.go`（38 函数）

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `NewMemReader`, `MemReader.{Rows, getInstanceAddr, getTimeLocation}` | 67–158 | `reader::{MemReader, new_mem_reader}` | L1/L2 | V2-3 | 构造时校验列工厂（N10 列返回 `Err`）；`rows()` 检查时间窗口、以只读 `(begin, end)` 快照构建行（不回写修改 `record.begin`/`record.end`），过滤 digest 与权限，并按需追加 `evicted.other` 行 |
| `NewHistoryReader`, `HistoryReader.{Rows, Close, scheduleTasks}` | 181–394 | `reader::{HistoryReader, new_history_reader}` | L2 | V2-3 | 异步/blocking 四角色流水线（内部使用无第三方依赖有界 MPMC 队列，`File` 所有权直交 scan worker，详见 §4.2）；支持 `rows_async().await` 与测试同步辅助 `rows_blocking()` |
| `stmtChecker.{hasPrivilege, isDigestValid, isTimeValid, needStop}` | 403–444 | `StmtChecker`（4 方法） | L1 | V2-3 | 权限（无 `PROCESS` 仅看自身用户名）、digest 集合、时间区间重叠、`need_stop` 早停 |
| `openStmtFile`, `parseBeginTsAndReseek`, `parseEndTs`, `stmtFile.close`, `newStmtFiles`, `stmtFiles.close` | 457–600 | `reader` 文件发现与元数据解析（6 函数） | L1/L2 | V2-3 | 空文件允许 EOF（`begin = 0`）；跳过首段损坏行解析 `begin` 并 seek 回 0；`new_stmt_files` 严格照 Go `strings.HasPrefix(filepath.Join(dir, name), prefix)`（`go-bug-kept`，见 §5.1）并即时关闭不重叠文件（修复 FD 泄漏）；`parse_end_ts` 对 `prefix` 取 basename、按本地时区解析并兼容 `-<seq>` 碰撞后缀 |
| `stmtScanWorker.{run, handleFile, putErr, putLines, readlines, parse, needStop}` | 608–721 | `StmtScanWorker`（7 方法） | L1 | V2-3 | 批量 64 行读取（`MAX_LINE_SIZE = 1 GiB`，原始 `Vec<u8>`），首行损坏跳过，命中 `need_stop` 返回 EOF 早停 |
| `stmtParseWorker.{run, handleLines, putRows, parse, needStop, matchConds, buildRow, getInstanceAddr, getTimeLocation}` | 731–834 | `StmtParseWorker`（9 方法） | L1 | V2-3 | JSON 反序列化 `StmtRecord`（损坏行跳过）、`need_stop` 中断批次、匹配时间/digest/权限、按列工厂构建行 |
| `isCtxDone`, `readLine`, `readLines`, `timeRangeOverlap` | 836–862 | `reader` 4 个辅助函数 | L1 | V2-3 | 原始字节读取（非 UTF-8 损坏行不中止文件）、去 `\r\n` / `\n`、超 `1 GiB` 报 Go 同文错误、EOF 无换行尾行及部分批次语义对齐 `pkg/util/util.go:226-271` |

### 1.6 `pkg/executor/stmtsummary.go`（10 函数）与 tracker 收敛说明

| Go 函数 | 起始行 | Rust 目标位置 | 对齐级别 | 切片 | 说明 |
|---|---:|---|---|---|---|
| `stmtSummaryRetrieverV2.{retrieve, close, getRuntimeStats, ensureRowsReader, initEvictedRowsReader, initSummaryRowsReader}` | 184–274 | `tidb-executor::stmtsummary::StmtSummaryRetrieverV2` | L2 | V2-4 | 沿用 v1 在构建期捕获 `RetrieverSession` + `check_boundaries()`（在 `Open` 前拦截 6 个 `N10` 列与 `CLUSTER_*` 地址）；`retrieve` 为 `async fn` 调用 `rows_reader.read_async(1024)`；`STATEMENTS_SUMMARY_EVICTED` 仍在执行期检查 `PROCESS` 权限 |
| `newRowsReader`, `rowsReader.{pull, close}` | 290–342 | `tidb-executor::stmtsummary::RowsReader` | L2 | V2-4 | 统一 v1（`puller = None`）与 v2（`puller = Some(HistoryReader)`），`read_async` 耗尽内存行后按需从 `HistoryReader` 拉批并在 EOF 时 `close_async().await` |
| `buildTimeRanges` | 399 | `tidb-executor::stmtsummary::build_time_ranges` | L1 | V2-4 | 将 `Option<&StatementsSummaryTimeRange>` 转为 `Vec<StmtTimeRange>`（`[start_time.unix(), end_time.unix()]`） |

> **模块目录迁移与 tracker 收敛说明**：
> - `crates/observe/src/stmtsummary/v2.rs` 已存在（`D14.2 O-2` 落盘的 3 个 `D14.2` 代理）；V2-1 将其迁入 `crates/observe/src/stmtsummary/v2/mod.rs` 并删除旧 `v2.rs`（避免 E0761）。
> - `func_blocks.tsv` 中 `D14.3` 语句摘要函数总计 **132** 个（`v2/` 122 + `pkg/executor/stmtsummary.go` 10；3 个 `D14.2` 代理独立在 `D14.2`）。其中 `logger.go:90-115` 的 26 个 `stmtLogEncoder.{Clone, AddArray..AddReflected, OpenNamespace}` 均为 `{}`/`return nil` 的 Go `zapcore.Encoder` 空接口实现体，因 `s.logger.Info(string(b))` 从不传入任何 `zap.Field` 而永不被调用（`pkg/util/logutil/slow_query_logger.go:70-95` 中 `slowLogEncoder` 的同类 26 个空方法完全相同，目前仍挂在 `D00.3`）。按 Maya 确认方案：**在 V2-1 的配对 `tidb-rs-tracker` PR 中，将 `stmtLogEncoder`（26 个，`D14.3`）与 `slowLogEncoder`（26 个，`D00.3`）一并重分类为 `X`**，保持两处 encoder 分类一致；其余 **106 个 `D14.3` 函数（98 生产 + 8 测试辅助）实现 106/106（100%）`// go:` 精确收敛**，并在 V2-4 配对 tracker PR 中将 `D14.3` `stmtsummary-v2` part 登记为 `done`。

---

## 2. 持久化文件格式与 Go v8.5.8 双向互通

### 2.1 JSON Lines 行格式（`StmtRecord`，共 111 个 JSON 字段）

每行一条 UTF-8 JSON 对象（以 `\n` 结尾，无前缀、无缩进、不压缩），**必须与 Go v8.5.8 `encoding/json` 双向可读**（TiDB 滚动升级或重启切换二进制时，`tidb-rs` 必须无损读取 Go v8.5.8 写出的 `tidb-statements*.log`，Go v8.5.8 也必须无损读取 `tidb-rs` 写出的文件）。

精确字段统计（核对 `pkg/util/stmtsummary/v2/record.go:40-162` 与 `pkg/util/stmtsummary/statement_summary.go:1014-1021`）：
- **105** 个直接 `json:"..."` 字段 + **6** 个扁平化 `StmtRUSummary` 字段 = **111** 个 JSON key。
- 其中 **30** 个直接 `time.Duration` 字段 + **2** 个 `StmtRUSummary` 中的 `time.Duration` 字段（`sum_ru_wait_duration`, `max_ru_wait_duration`）= **32** 个纳秒整数 `i64` 字段。

关键序列化/反序列化约定：

| Go 类型与代表字段 | JSON 表示 | Rust 实现约定 |
|---|---|---|
| `time.Duration`（全部 32 个字段） | 整数纳秒 `i64`（如 `10000`） | 结构体直接存 `i64` 纳秒，零精度丢失且兼容负/零值 |
| 平台宽度整数：`int`（`SumErrors`, `SumWarnings`, `MaxWriteKeys`, `MaxWriteSize`, `MaxTxnRetry`）与 `uint`（`ExecRetryCount`） | 64 位整数（amd64/arm64） | 统一使用 `i64` / `u64`（不用 `i32`/`u32`） |
| `time.Time`（`FirstSeen`, `LastSeen`） | RFC3339Nano 字符串（如 `"2019-01-01T10:10:10.00000001Z"` 或带 `+09:00` 偏移）或 `null` | 存 `gotime::Time`，自定义 `serde` 模块：序列化调 `gotime::Time::append_strict_rfc3339`；反序列化接受 `Option<String>`，遇到 `null` 保持默认零值（不报错，复用 `crates/model/src/gotime.rs:30-50` 范式），非空字符串调 `gotime::Time::parse_strict_rfc3339` |
| `map[string]struct{}`（`AuthUsers`） | `{"root":{}}` 或 `null` | `BTreeMap<String, EmptyStruct>`（`struct EmptyStruct {}`），自定义 `deserialize_with` 通过 `Option<BTreeMap<...>>` 将 JSON `null` 转为空 map（注意 `#[serde(default)]` 单独使用不会接受 JSON `null`！） |
| `map[string]int`（`BackoffTypes`） | `{"txnlock":1}` 或 `null` | `BTreeMap<String, i64>`，自定义 `deserialize_with` 通过 `Option<BTreeMap<...>>` 将 JSON `null` 转为空 map |
| `[]string`（`IndexNames`） | `["a"]` 或 `null` | `Vec<String>`，自定义 `deserialize_with` 通过 `Option<Vec<String>>` 将 JSON `null` 转为空 `Vec` |
| `stmtsummary.StmtRUSummary`（嵌入结构体） | 顶层扁平化 6 字段：`sum_rru`, `sum_wru`, `sum_ru_wait_duration`, `max_rru`, `max_wru`, `max_ru_wait_duration` | `#[serde(flatten)]` 嵌套 `StmtRuSummary`（字段均带 `#[serde(default)]`） |
| `KeyspaceName`, `KeyspaceID` | `omitempty`（为空/为 0 时省略） | `#[serde(default, skip_serializing_if = "String::is_empty")]` 与 `#[serde(default, skip_serializing_if = "is_zero_u32")]` |
| 原始 SQL 文本字段（`SampleSQL`，以及需要时与之一致的字节文本） | 内存中保存原始字节 `Vec<u8>`（经 `format_sql(&[u8])` 按字节截断，与 Go `record.go:595-605` 及 v1 `statement_summary.rs:942` 完全一致）；JSON 序列化时按 Go `encoding/json` 规则将每个无效 UTF-8 字节替换为 `\uFFFD`（`tidb_parser::go_utf8_replace_per_byte`），反序列化读回 UTF-8 字节（即 `\xEF\xBF\xBD`），保证 `STATEMENTS_SUMMARY` 与 `STATEMENTS_SUMMARY_HISTORY` 的字节内容逐字节对齐 Go |
| 其余 67 个基本类型字段 | 逐字匹配 Go `record.go:41-161` 的 `json:"..."` tag | 全部加 `#[serde(default)]`，未知字段默认忽略（对齐 Go `encoding/json` 宽松反序列化） |

### 2.2 与现有 `StmtExecInfo` / `StmtExecLazyInfo` 的衔接

- `crates/observe/src/stmtsummary/statement_summary.rs:280-332` 的 `StmtExecInfo` 当前不含 `ru_detail` / `keyspace_name` / `keyspace_id`：`StmtRecord::new` 将 `keyspace_name` 置 `""`、`keyspace_id` 置 `0`（JSON `omitempty` 自动省略，与无 keyspace 集群的 Go v8.5.8 逐字节一致），`StmtRecord::add` 对 `StmtRuSummary` 保持零值（6 个 `N10` 列在读取器建表前即被 `uncollected` 拦截）。
- `StmtExecLazyInfo::get_original_sql()` 与 `get_binary_plan()` 在 Rust 中返回 `Result<String, Error>`（`D14.2` 后主路径已无未实现边界错误）：`StmtRecord::new` 对 `Ok(s)` 正常写入，对 `Err(_)` 退化为空串（与 Go `record.go:195,207` 的 `string` 签名兼容）；对 `get_encoded_plan()` 的第 3 个 panic 返回值与 Go `record.go:191` 一致直接忽略（不写 `sample_plan` 报错）。
- 1 MiB 计划上限直接复用 v1 `statement_summary::MaxEncodedPlanSizeInBytes`（`1024 * 1024`），不重复定义静态变量。

### 2.3 文件轮转与保留策略（对接 `tidb-log::sink::RotatingFileSink`）

`StmtLogStorage::new(cfg: &Config)` 构造 `ZaplogFileLogConfig` 并复用 `tidb-log::sink::RotatingFileSink`：

- `filename = cfg.filename`（由 `StmtSummary::new` 前置校验非空）。
- `compression = ""`（`compress_gzip = false`，**严禁启用 gzip**，因 Go `v2/reader.go` 直接以纯文本读取所有历史文件）。
- `max_bytes`（完全对齐 Go `pingcap/log` `InitLogger` `log.go:224-226` / `config.go:25` 与 `lumberjack.Write` `lumberjack.go:140-144`）：
  - `cfg.file_max_size > 0`：`(cfg.file_max_size as u64) * 1024 * 1024`；
  - `cfg.file_max_size == 0`：采用 Go `pingcap/log` 默认 **`300 * 1024 * 1024`（300 MiB）**（即 `RotatingFileSink::new` 的既有默认值）；
  - `cfg.file_max_size < 0`：Go `pingcap/log` 将负值直传 `lumberjack`，`lumberjack.Write` 每次写入命中 `writeLen > l.max()` 返回错误（不创建/写入文件，`zap.Logger` 丢弃错误、`Sync` 无操作）；Rust 对应退化为 `NopSink`（不写盘、不轮转、`sync()` 返回 `Ok(())`，行为与 Go 一致）。
- `max_days = cfg.file_max_days.max(0)`，`max_backups = cfg.file_max_backups.max(0)`。
- 备份文件命名：`<stem>-YYYY-MM-DDTHH-MM-SS.mmm<ext>`（本地时区，与 Go `lumberjack.go#backupTimeFormat = "2006-01-02T15-04-05.000"` 一致；若同毫秒重名 `RotatingFileSink` 会追加 `-<seq>`，`parse_end_ts` 同步兼容解析，见 §5.6）。
- **容错降级**：若 `RotatingFileSink::new_with_max_bytes` 失败（如目录无权限或目标路径是目录），记 Go 同文 `ERROR "failed to init logger"` 并退化为 `NopSink`（与 Go `logger.go:39-40` 返回 `zap.NewNop()` 一致，不阻断服务启动）。
- **单行写入与 `sync()`**：`StmtLogStorage::log` 对单条序列化成功的 JSON 附加 `\n` 后调用 `sink.write_entry`；`sync()` 调用 `sink.sync()`（`flush + sync_data`）。

---

## 3. 内存窗口状态机、并发锁序与后台轮转

### 3.1 数据结构与锁序

```text
StmtSummary
 ├─ opt_enabled: AtomicBool (true)
 ├─ opt_enable_internal_query: AtomicBool (false)
 ├─ opt_max_stmt_count: AtomicU32 (3000)
 ├─ opt_max_sql_length: AtomicU32 (4096)
 ├─ opt_refresh_interval: AtomicU32 (1800)
 ├─ window_lock: parking_lot::Mutex<Arc<StmtWindow>>
 │     StmtWindow { begin: gotime::Time, lru: SimpleLRUCache<StmtDigestKey, Arc<Mutex<StmtRecord>>>, evicted: Arc<StmtEvicted> }
 ├─ storage: Arc<dyn StmtStorage>
 ├─ closed: AtomicBool (false)
 ├─ stop_tx: watch::Sender<bool>
 ├─ rotate_handle: Mutex<Option<JoinHandle<()>>>
 └─ in_flight_persists: Arc<(AtomicUsize, tokio::sync::Notify)>（精确跟踪全部在途异步 persist）
```

**严格锁序不变式（禁止反转，杜绝死锁）**：
1. `window_lock` → `record.lock()` → `evicted.lock()`
   - `Add`：锁 `window_lock` → `lru.get`/`lru.put`（已核实 `crates/sessionctx/src/kvcache.rs::SimpleLRUCache` 非重入：`on_evict` 回调在 `window_lock` 内依次锁被淘汰项的 `record.lock()` 再锁 `evicted.lock()`，随后立即释放）→ 释放 `window_lock` → 锁目标 `record.lock()` 调 `record.add(info)`。
   - `ClearInternal`：锁 `window_lock` → 按 `lru.keys()` 顺序对每个 key 调用会提升 LRU 顺序的 `lru.get(k)`（照 Go `stmtsummary.go:299-303` 保持完全一致的 LRU 淘汰顺序，不用 peek），并在 `record.lock()` 下检查 `is_internal` 后决定是否 `lru.delete`（按 Rust 移植安全性消除 Go L301 无锁读 `IsInternal` 的竞态，无需裁决）。
   - `Evicted`：锁 `window_lock` → 读 `window.evicted.count()` 与 `window.begin` → 释放 `window_lock`（消除 Go L281 解锁后再读 `s.window.begin` 的竞态）。
   - `MemReader::rows`：锁 `window_lock` → 校验 `is_time_valid(begin, end)`，克隆 `Arc<Mutex<StmtRecord>>` 列表、`Arc<StmtEvicted>` 与 `begin` → 释放 `window_lock` → 通过带 `(begin, end)` 显式覆盖参数的只读视图（`ColumnRecordView { record, begin_override, end_override }`）调用列工厂构行，**不在读路径回写修改 `record.begin`/`record.end`**。
   - `StmtLogStorage::persist`：在 `record.lock()` 内仅设置 `begin`/`end` 并序列化为 `Vec<u8>`，释放 `record.lock()` 后再写入 `RotatingFileSink`，避免磁盘写/轮转阻塞并发 `Add` 或 `MemReader`。
   - `rotate`：锁 `window_lock` → 交换 `window` 为新 `StmtWindow::new(now, max_stmt_count)` → 释放 `window_lock` → 若旧窗口 `lru.len() > 0 || evicted.count() > 0`（兼容 `ClearInternal` 删空存活项但仍有淘汰记录的边缘场景），递增 `in_flight_persists` 并派发后台 blocking 任务执行 `storage.persist(old_window, now)`。

### 3.2 `rotateLoop`、异步 `persist` 与 Panic 恢复重启

- **运行位置**：生产路径通过 `v2::setup_on(&ctrl_handle, cfg)` 在 `ControlRuntime` 上启动 `rotate_loop`（`tokio::time::interval(Duration::from_secs(1))` + `MissedTickBehavior::Delay`）；`persist` 通过 `ctrl_handle.spawn_blocking(...)` 执行磁盘写操作，**不阻塞任何 Tokio 异步工作线程**（`check_async_blocking.py` 0 新增）。
- **Panic 恢复（对齐 Maya `#1408` 要求）**：
  - `rotate_loop` 外层使用 `tidb_base::panic_guard::catch_unwind_future` 包装：若发生 panic，记录 `tidb_base::log_error!`（`// log-skip: Rust panic-recovery guard matching Go util.Recover`，附 `r` 与 `stack trace`），递增 `tidb_metrics::panicked("stmt-summary")`（注：`"stmt-summary"` 为复用现有 `PANIC_TOTAL` 计数器的 Rust 扩展标签），并在未收到 `stop_rx` 时重启循环。
  - 异步 `persist` 任务（`spawn_blocking` 内）使用 `tidb_base::panic_guard::catch_unwind_capture`（`crates/base/src/panic_guard.rs:208`）包装，同时在闭包外挂 RAII drop guard 递减 `in_flight_persists` 并 `notify_waiters()`；捕获 panic 时记录 `log_error!` 并递增 `tidb_metrics::panicked("stmt-summary")`，保证 `close_async()` 永不挂起。
- **优雅关闭（`close_async().await` / `close()`）**：
  1. 清空 `hook_state::stmt_summary::V2`（避免关闭后延迟 `SET GLOBAL` 写入已关闭实例）。
  2. 发送 `stop_tx.send(true)` 并等待 `rotate_handle` 退出。
  3. 等待 `in_flight_persists == 0`（对齐 Go `s.closeWg.Wait()`）。
  4. 置 `closed.store(true, SeqCst)`，拦截后续 `Add`。
  5. 在 `spawn_blocking` 中执行 `flush()`（换窗并将非空窗口持久化 + 调用 `storage.sync()`，失败记 Go 同文 `ERROR "sync stmt summary failed"`）。

### 3.3 系统变量、启动顺序与本地 Digest 查找接线

- **`tidb-sessionctx::variable::hook_state::stmt_summary`**：
  - 新增 `pub trait V2Ops: Send + Sync`，提供 `set_enabled`, `set_enable_internal_query`, `set_refresh_interval`, `set_max_stmt_count`, `set_max_sql_length` 5 个方法（`set_history_size` 在 v2 下始终 no-op，无需注册）。
  - 注册全局 `pub static V2: parking_lot::RwLock<Option<Arc<dyn V2Ops>>> = parking_lot::RwLock::new(None);`；调用前先 `let ops = V2.read().clone();` 释放读锁再调方法（禁止持锁调用回调）。
  - `session_hooks_b2.rs` 中 6 个 `sg_tidb_*stmt_summary*` 钩子：当 `stmt_summary_persistent()` 为真时转发至 `V2`；转换 `i64`/`isize` 至 `u32` 时先对负值做饱和钳位（`v.clamp(1, u32::MAX as i64) as u32` / `v.max(0).min(u32::MAX as isize) as u32`），避免负值回绕。
- **`tidb-server-bin/src/main.rs` 精确启停时序（核对 `main.rs` 真实行号）**：
  - 现状：`apply_startup_global_vars`（内部调用 `sync_readonly_memory_globals`）在 **L671** 执行，早于 `ControlRuntime::new()`（**L736**，`ctrl_handle` 在 **L748**），而 `SysVarSync::start_with_guard` 在 **L932** 执行（并在 `crates/poc/domain/src/sysvar_loader.rs:376` 再次调用 `sync_readonly_memory_globals`）。
  - 接线方式：
    1. 移除 L1938-1943 的旧未移植 WARN 提示。
    2. 在 **L748（`ctrl_handle` 就绪）之后、L932（`SysVarSync::start_with_guard`）之前**，若 `tidb_cfg.instance.stmt_summary_enable_persistent` 为真，调用 `tidb_observe::stmtsummary::v2::setup_on(&ctrl_handle, ...)`；若返回 `Err(err)`，输出 Go `cmd/tidb-server/main.go:956` 同文 `ERROR "failed to setup statements summary"`（字段 `error`）。
    3. `SysVarSync::start_with_guard`（L932）的首轮同步会自动经 `sync_readonly_memory_globals` 将集群 `mysql.global_variables` 中的 6 个语句摘要动态变量写入 `GlobalStmtSummary`（无需额外加载路径；在无 etcd/单机测试模式直接调 `v2::setup` 后若需同步也可再次调用 `sync_readonly_memory_globals`）。
    4. 关停时，在 `runtime.block_on` 内部、位于 `sys_vars.shutdown()` / `topsql::close_async().await` / store 关闭之后且**严格早于 L1695 `ctrl_rt.shutdown_timeout(Duration::from_secs(5))`** 处，若 `stmt_summary_enable_persistent` 为真，调用 `tidb_observe::stmtsummary::v2::close_async().await`。
- **`v2::lookup_digest_texts`**：
  - 供 `crates/executor/src/infoschema_reader.rs` 的 `TIDB_TRX`（L4662）、`DEADLOCKS`（L4940）、`DATA_LOCK_WAITS`（L5605）调用：持久化开启时从 `GLOBAL_STMT_SUMMARY` 当前内存窗口匹配 `digest -> normalized_sql`，关闭时回落 v1 `StmtSummaryByDigestMap::lookup_digest_texts`。

---

## 4. 列工厂、历史文件读取流水线与 Executor 接线

### 4.1 `column.go` 与 `N10` 边界复用

- 108 个列定义与 Go `v2/column.go:153-509` 逐列一致。
- 对 6 个未采集的 RU 列（`AVG_REQUEST_UNIT_READ`, `MAX_REQUEST_UNIT_READ`, `AVG_REQUEST_UNIT_WRITE`, `MAX_REQUEST_UNIT_WRITE`, `AVG_QUEUED_RC_TIME`, `MAX_QUEUED_RC_TIME`），`make_column_factories` **直接调用 `super::super::reader::uncollected(col_name)`** 返回 `Err(blocked("N10", ...))`（基于 `#1410` 合入后）：
  - 不新增任何 `blocked-by` 桩位（`scripts/stub_ratchet.tsv` `observe` 保持 `1` 不变）；
  - `AVG_TIDB_CPU_TIME` 正常计算 `avg_int(record.sum_tidb_cpu, record.exec_count)`。
- `PLAN` 列解码失败时输出 Go 同文 `ERROR "decode plan in statement summary failed"`（字段 `plan`, `query`, `error`）并返回空串。

### 4.2 `HistoryReader` 四角色并发流水线（无新增依赖、非阻塞 Tokio 执行）

Go `v2/reader.go` 的 `HistoryReader` 包含 `filesCh -> scan workers (concurrent/2) -> linesCh -> parse workers (concurrent) -> rowsCh` 及 Manager/Monitor 协程，且 `concurrent = max(2, DistSQLScanConcurrency)`。

Rust 精确设计（遵循 `check_async_blocking.py`、零新 crate 依赖、零 FD/线程泄漏）：
1. **文件发现（`new_stmt_files`）**：在 `tokio::task::spawn_blocking` 中扫描 `filepath::Dir(filename)`（若目录不存在返回 `Err`，与 Go `os.ReadDir` 一致）。按 Go `reader.go:553` 的**原样前缀匹配** `strings.HasPrefix(filepath.Join(dir, name), prefix)` 筛选文件（`go-bug-kept`，见 §5.1：保持与 Go 相同的 `./x.log` 零匹配及 `tidb-statements2.log` 同前缀行为，避免改变 `STATEMENTS_SUMMARY_HISTORY` 结果集），随后调用 `open_stmt_file`：
   - 空文件遇到 `EOF` 不报错（`begin = 0, end = end`，对齐 Go `reader.go:462-468`）；
   - 打开或解析失败记 Go 同文 `WARN "failed to open or parse statements file"`（字段 `error`, `path`）并跳过；
   - 不满足 `time_range_overlap` 的文件**立刻 `drop` 关闭 FD**（修复 Go `reader.go:568-574` 的 FD 泄漏）；
   - 按 `begin` 升序排列。
2. **无第三方依赖有界 MPMC 队列（`BoundedMpmcQueue<T>`）**：
   - `std::sync::mpsc::Receiver` / `tokio::sync::mpsc::Receiver` 均 `!Sync`，且 workspace 无 `crossbeam`/`flume`。
   - 用 ~60 行基于 `parking_lot::Mutex<QueueState<T>>` + `parking_lot::Condvar` + 共享 `cancel: Arc<AtomicBool>` 实现有界 MPMC 队列（`push`、`pop`、`close`、`cancel_all`），多个 scan/parse worker 无锁竞争地并发消费且永不在持锁期间阻塞。
3. **并发度上限与 `File` 所有权**：
   - 为防止并发历史查询耗尽 Tokio blocking 线程池，将单个 `HistoryReader` 的工作线程数限制为 `workers = concurrent.clamp(2, 8)`（默认 `DistSQLScanConcurrency = 15` 时为 8，即 4 scan + 4 parse；`scan` 完成后原地转为 `parse` 保持 Go 角色切换设计）。
   - 每个 `StmtFile`（含 `std::fs::File`）直接 move 进 `files_q`，由消费它的 `scanWorker` 独占并在退出时自动关闭，**彻底消除 Go `reader.go:261` 在 `wg.Wait()` 之前关闭 `File` 的竞态**。
4. **结果交付、错误传播与非阻塞 `Drop`**：
   - `parseWorker` 将构建好的行批次通过 `rows_tx.blocking_send(rows)` 送入有界 `tokio::sync::mpsc::channel(workers)`；任一扫描 I/O 错误写入 `err_slot`（`Mutex<Option<Error>>`）并立即触发 `cancel_all()`。
   - `rows_async().await` 优先检查 `err_slot`，与 Go `reader.go:237-255` 一致。
   - **`close_async().await`**：设置 `cancel = true`、调用队列 `cancel_all()`、先 `drop(rows_rx)` 立即唤醒任何阻塞在 `blocking_send` 的 parse worker，然后 `.await` 调度任务 `JoinHandle` 退出。
   - **`Drop`**：**绝不同步 join 阻塞线程**；仅置 `cancel = true`、调用 `cancel_all()` 并自动丢弃 `rows_rx`，保证在异步线程上丢弃 `HistoryReader` 零阻塞且后台任务立刻自行退出释放全部 FD。
5. **原始字节 `read_line` / `read_lines` 语义（对齐 Go `pkg/util/util.go:226-271`）**：
   - 按原始 `Vec<u8>` 读取（不用 `BufRead::read_line(&mut String)`，避免单行非 UTF-8 损坏字节中止整个文件！）；
   - 去除行尾 `\n`（及可选 `\r`）；
   - 累计单行字节数超过 `MAX_LINE_SIZE = 1_073_741_824`（1 GiB）时返回错误 `"single line length exceeds limit: 1073741824"`；
   - 文件末尾无换行符的截断尾行按 Go `ReadLine` 返回 `EOF`（`parse_begin_ts_and_reseek` 与 `stmt_scan_worker::readlines` 遇 EOF 终止）；`read_lines` 在已读出 `>= 1` 行后遇 EOF 返回已有部分批次。

### 4.3 `StatementsSummaryExtractor` 时间范围提取（清零 `D10.11` 桩）

在 `crates/planner/src/core/memtable_predicate_extractor.rs`：
- 新增 `pub struct StatementsSummaryTimeRange { pub start_time: gotime::Time, pub end_time: gotime::Time }`，挂在 `StatementsSummaryExtractor.coarse_time_range: Option<StatementsSummaryTimeRange>`；同时新增 `explain_tz: Option<Arc<Location>>`（在 `extract()` 时捕获会话时区，沿用同文件 `SlowQueryExtractor` L1691 / `HotRegionsHistoryTableExtractor` L1355 / `ClusterLogTableExtractor` L1549 的既定模式，因为 `MemTablePredicateExtractor::explain_info` 签名中的 `&dyn PhysicalPlan` 不携带会话时区）。
- 完整实现 `find_coarse_time_range`（已有 `// go: StatementsSummaryExtractor.findCoarseTimeRange`）与 `build_time_range`（标 `// glue:`，遵守 `D10.11` HOLD 不新增 `D10.11` 标注、不登记 `D10.11` part，仅移除 L897 的既有 `blocked-by:D10.11` 桩并更新文件顶部 L10 文档注释；**后续开启 `D10.11` 时直接将此处既有 `build_time_range` 重新标注为 `// go: StatementsSummaryExtractor.buildTimeRange L1`，勿重复移植**）：
  - 调用已移植的 `self.helper.extract_time_range(ctx, schema, names, remained.clone(), "summary_begin_time", &tz)` 取 `end_time`；
  - 调用 `self.helper.extract_time_range(ctx, schema, names, remained.clone(), "summary_end_time", &tz)` 取 `start_time`；
  - **严格保留原 `remained` 谓词不丢弃**（与 Go `memtable_predicate_extractor.go:1553,1598-1599` 一致，上层 `Selection` 仍执行精确过滤，coarse range 仅做窗口与文件粗剪枝）；
  - 两者皆为 0 返回 `None`；仅一侧非 0 时按 `defaultStatementsDuration = 1h` 补齐另一侧；若 `start_time.after(&end_time)` 则置 `self.skip_request = true` 并返回空 `remained`。
- 更新 `explain_info_bytes`：当 `coarse_time_range` 非空时，按 `explain_tz`（缺省 UTC）格式化 `start_time: <YYYY-MM-DD HH:MM:SS.ffffff>, end_time: <YYYY-MM-DD HH:MM:SS.ffffff>`，与 Go `memtable_predicate_extractor.go:1575-1582` 逐字符一致（已核对 `govec` `memtable_extractor.jsonl.gz` 不含 `StatementsSummaryExtractor` 向量，0 回归风险）。

### 4.4 `stmtSummaryRetrieverV2` 与 `MemTableReaderExec`

- `crates/executor/src/memtable_reader.rs`：在 `Retriever` 枚举中新增 `StmtSummaryV2(Box<StmtSummaryRetrieverV2>)`；`retrieve` 走 `async` 路径，`close` 调用 `r.close_async().await`。
- `build_stmt_summary_retriever`：
  1. 先查 `extractor.skip_request` → `Retriever::Dummy(DummyRetriever)`（与 Go L51 一致）。
  2. 再查 `config.instance.stmt_summary_enable_persistent` → `Retriever::StmtSummaryV2(...)`（移除 `stmt_summary_v2_blocked` 桩）。
  3. 否则 → `Retriever::StmtSummary(...)`（v1 路径完全不变，零回归）。
- `StmtSummaryRetrieverV2::check_boundaries()`：构建执行器时在 `Open` 前预检 `cluster_table_instance_addr` 与非 evicted 表的 `make_column_factories`（使 6 个 `N10` RU 列在 `Open` 前报 `blocked`，允许 fallback 路由）。
- `STATEMENTS_SUMMARY_EVICTED`：保留执行期 `check_privilege(has_process_priv)`（无 `PROCESS` 权限报 `1227`，`EXPLAIN`/`LIMIT 0` 成功），调用 `stmt_summary.evicted()`，集群表经 `append_host_info_to_rows` 加 `INSTANCE` 列并 `adjust_columns`。
- `STATEMENTS_SUMMARY` / `STATEMENTS_SUMMARY_HISTORY`：
  - `MemReader::rows()` 拉取当前窗口内存行；
  - 当前表仅包装 `new_simple_rows_reader(mem_rows)`；
  - 历史表以 `DistSQLScanConcurrency` 构建 `HistoryReader` 并包装 `new_rows_reader(mem_rows, history)`，每次 `retrieve` 最多返回 `1024` 行（`DEFAULT_RETRIEVE_COUNT`）。

---

## 5. 已知 Go 行为核对、边界差异与风险点

| # | 主题 | Go v8.5.8 行为 | Rust 设计与依据 |
|---|---|---|---|
| 1 | **`newStmtFiles` 前缀匹配（`go-bug-kept`）与 `parseEndTs` / FD 泄漏修复**（`reader.go:508-521, 553, 568-574`） | Go `newStmtFiles` 用 `strings.HasPrefix(filepath.Join(dir, name), prefix)` 匹配（`Join` 清理 `./`，导致 `./tidb-statements.log` 匹配 0 个文件，而同目录 `tidb-statements2.log`/`tidb-statements.log.bak`/`tidb-statements-backup.log` 会被打开）；`parseEndTs` 未对 `prefix` 取 `filepath.Base`，配置带目录路径时其 `HasPrefix(Base(file), full_prefix+"-")` 恒为假从而返回 `end = 0` 并读入所有前缀匹配文件（包括非时间戳后缀文件）；未命中 `timeRangeOverlap` 的文件泄漏 FD。 | **按 Maya 与 Lydia 评审确认**：(a) `new_stmt_files` **有意保留 Go 行为（`go-bug-kept`，同步上游 master 时复查）**，严格按 `filepath.Join` + `prefix` 前缀匹配，确保 `./x.log` 与同前缀文件下的 `STATEMENTS_SUMMARY_HISTORY` 行集与 Go 完全一致；(b) `parse_end_ts` 保留 basename 时间戳解析以支持带目录配置下的轮转文件时间剪枝，但当 Go 自身的 `HasPrefix(Base(file), full_prefix+"-")` 不成立且时间戳解析失败时（例如 `/dir/tidb-statements-backup.log`）回退返回 `Ok(0)` 照常读取该文件（仅当 Go 自身匹配成立时返回错误跳过），避免误跳过 Go 会读入的文件；同时即时关闭不重叠文件修复 FD 泄漏。 |
| 2 | **`Evicted()` 与 `ClearInternal()` 数据竞争**（`stmtsummary.go:281, 301`） | Go `Evicted()` 解锁后再读 `s.window.begin`；`ClearInternal()` 无锁读 `record.IsInternal`（并对每个 key 调 `lru.Get` 改变 LRU 顺序）。 | 属于 Rust 移植并发安全处理，无需裁决：在 `window_lock` 内快照 `(count, begin)`，在 `clear_internal()` 内按 `lru.keys()` 顺序调用提升顺序的 `lru.get(k)`（保持与 Go 相同的 LRU 顺序）并在 `record.lock()` 下读取 `is_internal`。 |
| 3 | **6 个 `N10` RU 列** | Go 直接输出 `StmtRUSummary` 字段。 | 新栈未采集 RU（N10），与 v1 一致通过共享 `reader::uncollected_err` 在 `Open` 前报 `blocked-by:N10`，不输出假 0，不增加桩计数（前置 `#1410` 合入后 `observe` 保持 `1`）。 |
| 4 | **`StmtRecord.Merge` 省略字段**（`record.go:434-592`） | Go `Merge` 不合并 `ResultRows`、`IsInternal`、`PlanInCache`、`PlanInBinding`、`StorageKV`、`StorageMPP` 等字段。 | 按 L1 与 Go 保持一致。 |
| 5 | **`formatSQL` 字节截断与 JSON 序列化**（`record.go:595-605`） | Go 字节切片 `sql[:maxSQLLength]`（`maxSQLLength == 0` 返回 `"(len:N)"`）；内存中 `STATEMENTS_SUMMARY.QUERY_SAMPLE_TEXT` 保留截断后的原始残缺字节，写盘 `json.Marshal` 将每个无效 UTF-8 字节替换为 `\uFFFD`（`EF BF BD`），`STATEMENTS_SUMMARY_HISTORY` 读回 `\uFFFD`。 | **完全照 Go（不做裁决）**：`sample_sql` 内存以 `Vec<u8>` 存储，`format_sql(&[u8]) -> Vec<u8>` 按原始字节切片（与 v1 `statement_summary.rs:942` 相同），`STATEMENTS_SUMMARY.QUERY_SAMPLE_TEXT` 返回原始字节；JSON 序列化通过 `tidb_parser::go_utf8_replace_per_byte` 逐无效字节替换为 `\uFFFD`，与 Go 实测输出逐字节一致。 |
| 6 | **同毫秒轮转 `-<seq>` 后缀**（`crates/log/src/sink.rs:229-237`） | `RotatingFileSink::backup_path` 在同毫秒多次轮转时追加 `-<seq>`。 | `parse_end_ts` 兼容解析可选 `-<seq>`（与 `sink.rs:406-421` `parse_backup_timestamp` 一致），避免同毫秒轮转导致历史文件被误跳过丢数据。 |
| 7 | **`GlobalStmtSummary == nil` 防护** | 若 `Setup` 失败或未调用，Go `GlobalStmtSummary.Add` 会 nil-pointer panic。 | Rust `GLOBAL_STMT_SUMMARY` 为 `RwLock<Option<Arc<StmtSummary>>>`，未初始化时 `Add`/`Set*` 为安全 no-op、`Enabled`/`EnabledInternal` 返回 `false`、`MemReader` 返回空（对齐 Go `MemReader.Rows` L94 且保持现有 `statement_summary_tests.rs:569-590` 绿灯）。 |
| 8 | **`newStmtEvicted().FirstSeen` 溢出回绕（`go-bug-kept`，`#1424`）**（`stmtsummary.go:460`, `record.go:576`, `logger.go:76`） | Go `newStmtEvicted()` 将 `other.FirstSeen` 设为 `time.Unix(math.MaxInt64, 0)`，`sec + unixToInternal` 回绕为负值导致 `FirstSeen.After(now) == false`、`Merge` 永不更新 `FirstSeen`；内存表 `STATEMENTS_SUMMARY` 的淘汰聚合行（`DIGEST IS NULL`）`FIRST_SEEN` 显示 `16164-12-04 15:30:07`（UTC）；每次轮转/关停落盘 `json.Marshal` 报 `WARN "failed to marshal statement summary" [error="json: error calling MarshalJSON for type time.Time: Time.MarshalJSON: year outside of range [0,9999]"]` 并丢弃该淘汰行，`STATEMENTS_SUMMARY_HISTORY` 不可见。 | **按 Maya 确认保留 Go 行为（`go-bug-kept`，登记于 `#1424`，同步上游 `master` 时复查）**：`StmtEvicted::new` 使用显式 `wrapping_add` 的 `gotime::unix(i64::MAX, 0)`（debug 下无 panic），内存 `FIRST_SEEN`、落盘丢弃行为及 `WARN` 错误文本均与 Go v8.5.8 逐字一致，并由单测锁定。 |

---

## 6. 切片实施计划（4 个小型 PR，基于 `#1410` 合入后的 `main`）

遵循每 PR <= ~800 非测试行、模块解耦、可独立验证原则：

| 切片 | 范围与主要文件 | 预估非测试行数 | 验收标准 |
|---|---|---:|---|
| **V2-1** | `crates/observe/Cargo.toml`（加 `tidb-log`, `serde`, `serde_json`）+ 删除旧 `v2.rs` 并建立 `crates/observe/src/stmtsummary/v2/{mod.rs, record.rs, column.rs, logger.rs}` + 单测 + **配对 `tidb-rs-tracker` PR**（将 `stmtLogEncoder` 26 个空方法从 `D14.3` 与 `slowLogEncoder` 26 个空方法从 `D00.3` 一并重分类为 `X`） | ~750 | `StmtRecord` Add/Merge/JSON 双向金标准测试（含 Go v8.5.8 真实 JSON 样本、`null` 字段、多字节截断原始字节 vs JSON `\uFFFD` 对照、非 UTC 时区 `TZ=Asia/Tokyo`）、108 列工厂 + 6 个 N10 边界测试、`StmtLogStorage` 轮转/保留/`file_max_size=0`（300 MiB）与 `<0`（nop）/sync/init-fail 退化测试；`check_layers.py` & `check_stub_ratchet.py`（`observe` 保持 1）全绿 |
| **V2-2** | `crates/observe/src/stmtsummary/v2/stmtsummary.rs` + `crates/sessionctx/src/variable/{hook_state.rs, session_hooks_b2.rs}` + 单测 | ~550 | `StmtSummary` 窗口/LRU/淘汰/`Clear`/`ClearInternal`（含 LRU 顺序保持验证）/`Evicted`/`GetMoreThanCntBindableStmt`/`lookup_digest_texts`、`rotate_loop` 周期轮转 + 注入 panic 自动恢复重启测试（`catch_unwind_future` + `catch_unwind_capture` + `tidb_metrics::panicked("stmt-summary")`）、`close_async` 刷盘测试、6 个动态 sysvar 在持久化模式下的 `SET GLOBAL` 与 `sync_readonly_memory_globals` 联调测试 |
| **V2-3** | `crates/observe/src/stmtsummary/v2/reader.rs` + `crates/planner/src/core/memtable_predicate_extractor.rs`（`StatementsSummaryExtractor` 时间范围提取、`explain_tz` 与 `ExplainInfo`，移除 `D10.11` 桩）+ `scripts/stub_ratchet.tsv`（`planner -1`）+ 单测（若总非测试行超 ~800 行，则将 `StatementsSummaryExtractor` 拆为独立 `V2-3b` 小 PR） | ~780 | 覆盖 Go `reader_test.go` 全部 8 组测试（`TestTimeRangeOverlap` / `TestStmtFile` / `InvalidLine` / `TestStmtFiles` 含 `go-bug-kept` 前缀行为与绝对路径 `parse_end_ts` + `-<seq>` 后缀 / `TestStmtChecker` / `TestMemReader` / `TestHistoryReader` 多文件并发、非阻塞 `Drop` 与 `close_async` 取消 / `HistoryReaderInvalidLine` 含非 UTF-8 字节）+ `StatementsSummaryExtractor` 时间范围与 `ExplainInfo` 单测；`check_async_blocking.py` 基线不变 |
| **V2-4** | `crates/executor/src/{stmtsummary.rs, memtable_reader.rs, infoschema_reader.rs}`（移除 `stmt_summary_v2_blocked` 桩、更新旧桩单测、接入 `StmtSummaryRetrieverV2` + `v2::lookup_digest_texts`）+ `crates/server-bin/src/main.rs`（`setup_on` / `close_async` 精确启停接线）+ `scripts/stub_ratchet.tsv`（`executor -1`）+ **配对 `tidb-rs-tracker` PR**（登记 `D14.3` `stmtsummary-v2` `done`、移除已清零的 2 个桩） | ~450 | 全部 106/106 `D14.3` 函数 `converge.py` 收敛、全套 `check_*.py` + `parts.py check/scan` + `tracker.py check` 全绿、会话级集成测试 + **Live Mixed-Cluster Strict E2E（含 Go <-> Rust 持久化文件双向互读实测）** |

---

## 7. 验证计划

### 7.1 单元测试与集成测试
1. **包级单元测试（完整覆盖 Go `pkg/util/stmtsummary/v2/*_test.go` 全部 13 个 `func Test*` + `TestMain`，并覆盖 `v2/tests/table_test.go` 的关键表级场景）**：
   - `record`: `NewStmtRecord` / `Add` / `Merge` / `formatSQL`（含 `max_sql_length = 0`）/ 1 MiB 计划截断 / Go v8.5.8 原始 JSON 样本双向 round-trip（含 `AuthUsers: null`, `BackoffTypes: null`, `IndexNames: null`, `FirstSeen: null`, 非 UTC 时区 `TZ=Asia/Tokyo`, `StmtRUSummary` flatten, `KeyspaceName`/`KeyspaceID` omitempty）。
   - `column`: 全 108 列值与类型断言（含 `AVG_TIDB_CPU_TIME`、`AVG_TIKV_CPU_TIME`、`PLAN` 解码及失败日志、`BINARY_PLAN`、`PLAN_HINT`）、6 个 `N10` RU 列返回 `blocked("N10", ...)`。
   - `logger`: 写入 JSONL、超过 `max_bytes` 触发 lumberjack 命名轮转、`max_backups`/`max_days` 清理、`sync()`、非法路径降级为 nop 并记 ERROR 日志。
   - `stmtsummary`: LRU 淘汰合并进 `evicted`、`Evicted()` 返回 `[begin, end, count]`、`Clear` / `ClearInternal`（验证内部语句真实被清除）、`rotate_loop` 自动换窗落盘、**注入 panic（循环与异步 persist 两侧）后恢复并继续轮转 + `tidb_server_panic_total{type="stmt-summary"}` 递增**、`close_async()` 优雅等待在途异步落盘并刷新最后窗口、`GetMoreThanCntBindableStmt`、`SetGlobal` / `sync_readonly_memory_globals` 6 个变量联动。
   - `reader`: `timeRangeOverlap`、`openStmtFile`（含空文件、前置损坏行、相对/绝对路径与 `-<seq>` 后缀的本地时区 `parseEndTs`）、`newStmtFiles` 时间剪枝与排序、`StmtChecker` 权限/digest/时间、`MemReader` 含 `evicted.other` 过滤、`HistoryReader` 并发多文件读取、中途 `close_async()` 取消与非阻塞 `Drop` 无泄漏、损坏行与非 UTF-8 字节跳过。
2. **Executor & Session 集成测试**：
   - 持久化开启下查询 `STATEMENTS_SUMMARY`、`STATEMENTS_SUMMARY_HISTORY`、`STATEMENTS_SUMMARY_EVICTED` 及 `CLUSTER_*` 变体；
   - `WHERE summary_begin_time >= ... AND summary_end_time <= ...` 触发 `StatementsSummaryExtractor` 粗粒度时间范围下推、`EXPLAIN` 输出对齐 Go、`start > end` 走 `skip_request: true`；
   - 6 个 `N10` RU 列在 `Open` 前失败（可回退）；无 `PROCESS` 权限查 `STATEMENTS_SUMMARY_EVICTED` 报 `1227` 而 `EXPLAIN`/`LIMIT 0` 成功；
   - 持久化关闭（默认 OFF）下 v1 全套测试零回归。

### 7.2 Live Mixed-Cluster Strict E2E（独立 `tiup playground v8.5.8` + patched TiKV）
1. **持久化模式实测**：配置 `tidb_stmt_summary_enable_persistent = true`、`tidb_stmt_summary_filename = "<tmpdir>/tidb-statements.log"`、`tidb_stmt_summary_file_max_size = 1`、`tidb_stmt_summary_refresh_interval = 5`，以 `--new-stack=strict` 启动 `tidb-rs` 并行对照同配置 Go TiDB v8.5.8：
   - 执行多类只读查询（PointGet、Coprocessor 扫描、Prepared Execute、错误语句），验证当前窗口在 `STATEMENTS_SUMMARY` 可查；
   - 等待刷新周期（>5s）触发自动轮转落盘，验证磁盘生成 `tidb-statements.log`（JSONL 格式），且 `STATEMENTS_SUMMARY_HISTORY` 合并返回内存窗口 + 磁盘历史窗口；
   - 验证 `WHERE summary_begin_time / summary_end_time` 与 `WHERE digest = ...` 过滤结果与 Go v8.5.8 一致；
   - 验证 `SET GLOBAL tidb_stmt_summary_max_stmt_count = 2` 触发淘汰后 `STATEMENTS_SUMMARY_EVICTED` 与 `evicted.other` 行与 Go 一致；
   - **进程重启持久化验证**：优雅关闭 `tidb-rs`（触发 `close_async` 刷盘），重启后查询 `STATEMENTS_SUMMARY_HISTORY` 仍可完整读回重启前的全部历史记录；
   - **Go <-> Rust 磁盘文件双向互通验证**：将 Go v8.5.8 写出的 `tidb-statements*.log` 放入 `tidb-rs` 数据路径查询 `STATEMENTS_SUMMARY_HISTORY`，并将 `tidb-rs` 写出的 `tidb-statements*.log` 放入 Go v8.5.8 路径查询 `STATEMENTS_SUMMARY_HISTORY`，两边逐列对比结果一致。
2. **默认模式（OFF）零回归**：默认 `tidb_stmt_summary_enable_persistent = false` 下不创建 `tidb-statements.log`，v1 行为与现有测试完全一致。
